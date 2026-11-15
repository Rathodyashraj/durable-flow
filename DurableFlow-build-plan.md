# DurableFlow — End-to-End Build Plan

A fault-tolerant, Temporal-style durable workflow engine in Go and PostgreSQL.

**Timeline:** 17 weeks, Monday 9 November 2026 → Sunday 7 March 2027
**MVP (resume-ready) gate:** Saturday 31 January 2027
**Assumed effort:** 15–20 focused hours per week alongside BTP and coursework

---

## Table of contents

1. [What you are building](#1-what-you-are-building)
2. [Guarantees and non-goals](#2-guarantees-and-non-goals)
3. [Architecture](#3-architecture)
4. [Data model](#4-data-model)
5. [Key mechanisms](#5-key-mechanisms)
6. [Tech stack and repository layout](#6-tech-stack-and-repository-layout)
7. [Roadmap](#7-roadmap)
8. [Day 1: repository bootstrap](#8-day-1-repository-bootstrap)
9. [Core interfaces to write first](#9-core-interfaces-to-write-first)
10. [Phase 0 · Setup and spikes](#phase-0--setup-and-spikes-nov-9--15)
11. [Phase 1 · Foundations](#phase-1--foundations-nov-16--29)
12. [Phase 2 · Workflow tasks and the replay SDK](#phase-2--workflow-tasks-and-the-replay-sdk-nov-30--dec-20)
13. [Phase 3 · Timers, timeouts, retries, heartbeats, FakePay](#phase-3--timer-engine-timeouts-retries-heartbeats-fakepay-dec-21--jan-3)
14. [Phase 4 · Durable timers, signals, cancellation, sagas](#phase-4--durable-timers-signals-cancellation-sagas-jan-4--17)
15. [Phase 5 · Chaos suite and the MVP gate](#phase-5--chaos-suite-and-the-mvp-gate-jan-18--31)
16. [Phase 6 · Observability and benchmarks](#phase-6--observability-and-benchmarks-feb-1--14)
17. [Phase 7 · Scale-out, versioning, sticky cache](#phase-7--scale-out-versioning-sticky-cache-feb-15--28)
18. [Phase 8 · UI, docs, demo, ship](#phase-8--ui-docs-demo-ship-mar-1--7)
19. [Engineering practices](#19-engineering-practices)
20. [Risks and the cut list](#20-risks-and-the-cut-list)
21. [Definition of done](#21-definition-of-done)
22. [Demo script](#22-demo-script)
23. [Resume bullets](#23-resume-bullets)
24. [Interview questions to prepare](#24-interview-questions-to-prepare)

---

## 1. What you are building

Ordinary code handles long, multi-step processes badly. If a server crashes after charging a card but before generating the invoice, nothing remembers where the process stopped, and a naive retry may charge the customer twice.

DurableFlow is a **Go server plus a Go SDK** that runs multi-step workflows so that killing any worker or server never loses progress and never re-runs a completed step. Developers write ordinary-looking Go functions; the engine records every decision in PostgreSQL and replays it after a crash.

### Five core terms

| Term | Meaning |
|---|---|
| **Workflow** | Deterministic orchestration code. Decides what happens next; never touches the outside world itself. |
| **Activity** | A normal function with side effects (HTTP call, DB write, payment). May run more than once. |
| **History** | Append-only list of events for one workflow run. The source of truth. |
| **Workflow task / activity task** | Units of work the server hands to workers through task queues. |
| **Worker** | A process using the SDK that long-polls task queues and runs workflow or activity code. |

### What a developer writes

```go
func PaymentWorkflow(ctx workflow.Context, in PaymentInput) (Receipt, error) {
    ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
        StartToCloseTimeout: 10 * time.Second,
        HeartbeatTimeout:    3 * time.Second,
        RetryPolicy: &workflow.RetryPolicy{
            InitialInterval: time.Second, BackoffCoefficient: 2,
            MaximumInterval: time.Minute, MaximumAttempts: 5,
            NonRetryableErrors: []string{"CardDeclined"},
        },
    })
    saga := workflow.NewSaga()

    var hold InventoryHold
    if err := workflow.ExecuteActivity(ctx, ReserveInventory, in.Items).Get(ctx, &hold); err != nil {
        return Receipt{}, err
    }
    saga.AddCompensation(ReleaseInventory, hold.ID)

    var charge Charge
    if err := workflow.ExecuteActivity(ctx, ChargeCard, in.Payment).Get(ctx, &charge); err != nil {
        saga.Compensate(ctx)
        return Receipt{}, err
    }

    workflow.Sleep(ctx, 30*time.Second) // durable timer: survives restarts

    var inv Invoice
    err := workflow.ExecuteActivity(ctx, GenerateInvoice, charge).Get(ctx, &inv)
    return Receipt{ChargeID: charge.ID, InvoiceID: inv.ID}, err
}

func ChargeCard(ctx context.Context, p Payment) (Charge, error) {
    info := activity.GetInfo(ctx)
    key := info.WorkflowID + "/" + info.ActivityID // identical on every retry
    return fakepay.Charge(ctx, p, key)
}
```

---

## 2. Guarantees and non-goals

| What | Guarantee | Mechanism |
|---|---|---|
| Workflow progress | Each decision takes effect exactly once, logically | Event history + deterministic replay |
| Activities | At-least-once execution | Attempt-numbered leases, timeouts, retries |
| External side effects | Effectively-once, if the target honours idempotency keys | Stable key = workflow_id + activity_id |
| Timers | Fire at or after their deadline; never lost, possibly late | Durable timer rows + scheduler recovery |
| History | Append-only, gap-free event IDs | Row lock on the execution + single transaction |
| Client requests | Retried start/signal/cancel apply once | request_id dedup |

**Non-goals for v1:** multi-region, child workflows, queries, SDKs in other languages, Temporal wire compatibility, Kafka, Redis, Kubernetes. Each is a good "what I'd do next" interview answer.

---

## 3. Architecture

### 3.1 Components

```
   ┌─────────┐   ┌─────────────────┐   ┌─────────────────┐        ┌─────────┐
   │ Clients │   │ Workflow worker │   │ Activity worker │─charge─▶│ FakePay │
   │dfctl, UI│   │ replays history │   │ runs side effects│        │ (mock)  │
   └────┬────┘   └────────┬────────┘   └────────┬────────┘        └─────────┘
        │ start/signal    │ poll/respond        │ poll/heartbeat/respond
        ▼                 ▼                     ▼
   ┌──────────────────────────────────────────────────────────────────────┐
   │ dfserver (Go, 1..N replicas)                                         │
   │  ┌──────────────┐ ┌────────────────┐ ┌──────────────┐ ┌────────────┐ │
   │  │ Frontend API │▶│ History engine │◀│ Timer engine │ │  Matching  │ │
   │  │ gRPC + JSON  │ │ state machine, │ │ min-heap,    │ │ SKIP LOCKED│ │
   │  │              │ │ 1 tx / change  │ │ fenced fires │ │ long poll  │ │
   │  └──────────────┘ └───────┬────────┘ └──────┬───────┘ └─────┬──────┘ │
   └──────────────────────────┼─────────────────┼───────────────┼────────┘
                              ▼                 ▼               ▼  ▲ NOTIFY
   ┌──────────────────────────────────────────────────────────────────────┐
   │ PostgreSQL — the single source of truth                              │
   │ history_events · workflow_executions · activity_infos · timer_infos  │
   │ tasks (matching queue) · timer_tasks (every deadline) · request_dedup│
   └──────────────────────────────────────────────────────────────────────┘
```

| Component | Responsibility | Key technique |
|---|---|---|
| Frontend API | Every RPC: start, signal, cancel, describe, poll, respond | ConnectRPC: gRPC for workers, HTTP/JSON for UI and curl |
| History engine | Loads a run's mutable state, applies an input or command batch, writes the result | One transaction per state change; buffered events |
| Matching | Hands queued tasks to long-polling workers | `FOR UPDATE SKIP LOCKED` + `LISTEN/NOTIFY` |
| Timer engine | Fires every deadline: user timers, activity timeouts, workflow-task timeouts | In-memory min-heap over a durable table; lazy invalidation |
| PostgreSQL | Source of truth for history, mutable state, tasks and timers | Row locks, unique indexes, transactions |
| Workflow worker | Replays history, runs workflow code to its next block, returns commands | Event-loop replayer, non-determinism detection |
| Activity worker | Executes activities, heartbeats, reports results | Executor slots, heartbeat throttling, cancellation |
| FakePay | Mock payment provider for demo and invariants | Idempotency-key table, injectable faults |

**The core loop:** StartWorkflow → events appended → workflow task queued → worker replays and returns commands → commands become events plus activity tasks → activity result appended → next workflow task. On the server, every arrow is **one Postgres transaction**.

### 3.2 Inside `dfserver`

1. **Transport** — Connect handlers on HTTP/2. Interceptors: recover → tracing → metrics → log → auth → validation.
2. **Frontend** — maps RPCs to engines, payload size limits, request_id dedup, Connect error codes.
3. **History engine** — `ExecutionStore` loads state; pure `StateMachine` returns a `Mutation`; `Flusher` writes it in one transaction; per-run in-process mutex.
4. **Matching engine** — `QueueRegistry` of waiting pollers; `Notifier` goroutine on a dedicated connection `LISTEN`s on `df_tasks`; `Claimer` runs the SKIP LOCKED claim.
5. **Timer engine** — `LeaseManager` owns timers; per shard a `Loader` refills a min-heap every second; a `Dispatcher` pops due timers to a pool of `Firer`s. **Every fire is an ordinary history-engine update.**
6. **Persistence** — pgx pool, sqlc queries, `WithTx` retrying on SQLSTATE 40001/40P01, migrations under an advisory lock.
7. **Telemetry** — OpenTelemetry + Prometheus.

**Package rules:** `frontend` → `history`, `matching`; `timer` → `history`; everything → `persistence`. `history` never imports `matching` — it creates tasks by inserting rows. That's why replicas never need to talk to each other.

### 3.3 Inside a worker

- **Pollers + slots:** a poller acquires a slot from a semaphore *before* polling, so a busy worker never claims work it can't start.
- **Workflow task handler:** fetches history, builds or reuses a state machine, runs until blocked, responds with commands (or `RespondWorkflowTaskFailed` on non-determinism).
- **Replayer:** HistoryIterator · EventDispatcher · CoroutineScheduler · CommandCollector · DeterminismChecker.
- **Sticky cache (stretch):** LRU of live state machines keyed by run_id.
- **Activity handler:** deadline context + `ActivityInfo`, invoke, map errors (`ApplicationError{type, nonRetryable}`), respond.
- **Heartbeat batcher:** sends at ~0.8 × heartbeat timeout; cancels the activity context on `cancel_requested`.

### 3.4 Happy-path flow (one activity)

| Step | Trigger | Transaction writes | History after |
|---|---|---|---|
| T1 | Client StartWorkflowExecution | execution row, run-timeout timer, workflow task, NOTIFY | 1 Started, 2 WorkflowTaskScheduled |
| T2 | Workflow worker claims task | delete task, wft STARTED, WFT_TIMEOUT timer | 3 WorkflowTaskStarted |
| T3 | Worker responds ScheduleActivityTask | activity_info, activity task, schedule-to-close timer, NOTIFY | 4 WorkflowTaskCompleted, 5 ActivityTaskScheduled |
| T4 | Activity worker claims task | delete task, activity STARTED, start-to-close + heartbeat timers | unchanged |
| T5 | Activity worker responds Completed | delete activity_info, new workflow task, NOTIFY | 6 ActivityTaskStarted, 7 ActivityTaskCompleted, 8 WorkflowTaskScheduled |

Transactions per run ≈ **3 + 4K + 3T** (K activities, T timers). The payment workflow (K=3, T=1) needs ~18, so if Postgres sustains X tx/s, expect ~X/18 payment workflows/s.

### 3.5 Crash-recovery flow (worker dies mid-charge)

1. Worker A claims ChargeCard, attempt 1 (heartbeat timer 3 s, start-to-close 10 s).
2. A calls FakePay with key `order-1042/2`; FakePay commits; A is killed before responding.
3. Heartbeat timer fires; attempt 1 timed out.
4. Retry policy: `attempt = 2`, new task row with `visible_at = now + ~1 s`. No history event.
5. Worker B claims attempt 2, calls FakePay with the **same key** → stored charge returned, no new charge.
6. B responds; transaction appends ActivityTaskStarted(attempt 2), ActivityTaskCompleted, WorkflowTaskScheduled.
7. If A was only paused and replies later with attempt 1 → `NOT_FOUND: stale task token`.

Recovery time ≈ heartbeat timeout + backoff + poll latency.

### 3.6 Activity attempt lifecycle

```
                       same attempt succeeds
                    ┌──────────────────────────▶ COMPLETED
 SCHEDULED ─claim─▶ STARTED (attempt n) ─no retry─▶ FAILED
     ▲              lease = timeout timer
     │                 │  └──cancel requested───▶ CANCELED
     └── retryable failure/timeout: attempt n+1 after backoff
```

### 3.7 Deployment (Docker Compose)

| Container | Ports | Network | Role |
|---|---|---|---|
| envoy | 7233 RPC | app | L7 LB spreading long polls across replicas |
| dfserver ×2 | 7233, 9090 metrics | app + data | Server |
| worker ×2 | 9091 metrics | app | SDK pollers (workflow + activity) |
| fakepay | 8090 | app + data | Mock PSP, own `fakepay` DB |
| postgres | 5432 | data | `durableflow` + `fakepay` DBs |
| ui | 3000 | app | React history viewer |
| otel-collector, jaeger | 4317, 16686 | app | Traces |
| prometheus, grafana | 9092, 3001 | app (+data) | Metrics and dashboards |
| postgres-exporter | 9187 | data | DB metrics |
| toxiproxy | 8474 | app + data | Chaos profile only |

Workers live only on `app-net`, so they **cannot** reach Postgres — the architecture enforces that they go through the API.

---

## 4. Data model

Nine tables. Immutable history vs. mutable state.

```sql
CREATE TABLE workflow_executions (
  run_id           UUID PRIMARY KEY,
  namespace        TEXT NOT NULL DEFAULT 'default',
  workflow_id      TEXT NOT NULL,
  workflow_type    TEXT NOT NULL,
  task_queue       TEXT NOT NULL,
  status           TEXT NOT NULL,          -- RUNNING | COMPLETED | FAILED | CANCELED | TERMINATED | TIMED_OUT
  next_event_id    BIGINT NOT NULL,
  db_version       BIGINT NOT NULL,
  wft_state        TEXT NOT NULL,          -- NONE | SCHEDULED | STARTED
  wft_scheduled_id BIGINT,
  wft_started_id   BIGINT,
  wft_attempt      INT NOT NULL DEFAULT 1,
  cancel_requested BOOLEAN NOT NULL DEFAULT false,
  input BYTEA, result BYTEA, failure BYTEA,
  start_request_id TEXT,
  started_at       TIMESTAMPTZ NOT NULL,
  closed_at        TIMESTAMPTZ
);
CREATE UNIQUE INDEX one_open_run ON workflow_executions (namespace, workflow_id)
  WHERE status = 'RUNNING';

CREATE TABLE history_events (
  run_id     UUID   NOT NULL,
  event_id   BIGINT NOT NULL,
  event_type TEXT   NOT NULL,
  attrs      BYTEA  NOT NULL,              -- protobuf
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (run_id, event_id)
);

CREATE TABLE buffered_events (
  run_id UUID NOT NULL, seq BIGSERIAL, event_type TEXT NOT NULL, attrs BYTEA NOT NULL,
  PRIMARY KEY (run_id, seq)
);

CREATE TABLE activity_infos (
  run_id             UUID   NOT NULL,
  scheduled_event_id BIGINT NOT NULL,
  activity_id        TEXT   NOT NULL,
  activity_type      TEXT   NOT NULL,
  task_queue         TEXT   NOT NULL,
  state              TEXT   NOT NULL,      -- SCHEDULED | STARTED | CANCEL_REQUESTED
  attempt            INT    NOT NULL DEFAULT 1,
  retry_policy       JSONB  NOT NULL,
  input              BYTEA,
  schedule_to_close_deadline TIMESTAMPTZ,
  start_to_close_timeout     INTERVAL NOT NULL,
  heartbeat_timeout          INTERVAL,
  started_at         TIMESTAMPTZ,
  last_heartbeat_at  TIMESTAMPTZ,
  heartbeat_details  BYTEA,
  last_failure       BYTEA,
  PRIMARY KEY (run_id, scheduled_event_id)
);

CREATE TABLE timer_infos (
  run_id UUID NOT NULL, timer_id TEXT NOT NULL,
  started_event_id BIGINT NOT NULL, fire_at TIMESTAMPTZ NOT NULL,
  PRIMARY KEY (run_id, timer_id)
);

CREATE TABLE tasks (
  task_id            BIGSERIAL PRIMARY KEY,
  task_queue         TEXT     NOT NULL,
  kind               SMALLINT NOT NULL,    -- 1 workflow, 2 activity
  run_id             UUID     NOT NULL,
  scheduled_event_id BIGINT   NOT NULL,
  attempt            INT      NOT NULL,
  visible_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX tasks_ready ON tasks (task_queue, kind, visible_at, task_id);

CREATE TABLE timer_tasks (
  timer_task_id BIGSERIAL PRIMARY KEY,
  shard_id      INT      NOT NULL,
  fire_at       TIMESTAMPTZ NOT NULL,
  kind          SMALLINT NOT NULL,         -- USER_TIMER | ACT_START_TO_CLOSE | ACT_HEARTBEAT |
                                           -- ACT_SCHEDULE_TO_CLOSE | WFT_TIMEOUT | RUN_TIMEOUT
  run_id        UUID     NOT NULL,
  ref_id        BIGINT   NOT NULL,
  ref_attempt   INT      NOT NULL,
  ref_text      TEXT
);
CREATE INDEX timer_tasks_due ON timer_tasks (shard_id, fire_at);

CREATE TABLE request_dedup (
  run_id UUID NOT NULL, request_id TEXT NOT NULL, PRIMARY KEY (run_id, request_id)
);

CREATE TABLE shard_leases (                -- stretch
  shard_id INT PRIMARY KEY, owner TEXT, range_id BIGINT NOT NULL, expires_at TIMESTAMPTZ
);
```

**Design notes**

- Retry backoff needs no timer row: a retried task is inserted with a future `visible_at`.
- Tasks are deleted when claimed; the lease lives in `activity_infos` (state, attempt) plus its timeout timer.
- `ActivityTaskStarted` is written only when the activity finishes, so retries add zero history events.
- Lock order: a transaction that needs the execution row locks it before any child row.
- Heartbeats skip the execution lock: one conditional `UPDATE activity_infos ... WHERE attempt = $a AND state = 'STARTED'`.
- `tasks` churns hard — tune autovacuum for it.

---

## 5. Key mechanisms

### 5.1 The one-transaction rule

Every state change appends history, updates mutable state, and inserts follow-up tasks and timers **in one Postgres transaction**. Tasks live in the same database as history, so a crash can never leave an event without the task that advances it (the dual-write bug).

### 5.2 Deterministic replay

Every workflow API call takes the next value of a per-run sequence counter (activity ID "1", "2", ...). The SDK processes history one workflow task at a time:

```text
replay(history):
  sm := newStateMachine(); start workflow goroutine (paused)
  for each batch B in history, split at WorkflowTaskStarted:
      for each input event e in B:          // completions, timer fired, signals
          sm.apply(e)                       // resolves futures, queues signals
      cmds := sm.runUntilBlocked()          // workflow code runs, emits commands
      if B is already in history:
          expected := command events after B's WorkflowTaskCompleted
          if cmds != expected (type + seq id): NonDeterminismError
  return cmds from the final, new batch
```

**Determinism rules for workflow code**

| Never | Use instead |
|---|---|
| `time.Now()` | `workflow.Now(ctx)` |
| `time.Sleep`, `time.After` | `workflow.Sleep`, `workflow.NewTimer` |
| `go func()` | `workflow.Go` (stretch) |
| `rand`, `uuid.New()` | `workflow.SideEffect` |
| Ranging over a map | Sort keys first |
| Network, files, DB | An activity |

### 5.3 Leases and fencing

A lease is the attempt number plus a timeout timer. The task token `{run_id, scheduled_event_id, attempt, kind}` is HMAC-signed. Completions apply only if the activity is still STARTED with the same attempt; otherwise `NOT_FOUND`.

| Timeout | Measures | On expiry |
|---|---|---|
| Start-to-close | One attempt | Retry policy |
| Heartbeat | Time since last heartbeat | Retry policy |
| Schedule-to-close | All attempts | Final failure |
| Workflow task (10 s) | Worker processing a workflow task | Reschedule |
| Workflow run | Whole run | WorkflowExecutionTimedOut |

### 5.4 Retry policy

```text
delay = min(Initial × Coefficient^(attempt−1), Maximum) × uniform(0.8, 1.2)
stop when attempt == MaximumAttempts, error is non-retryable, or now + delay > schedule_to_close
```

### 5.5 Durable timers

All deadlines are `timer_tasks` rows. The scheduler keeps only the next ~5 s in a min-heap. Each fire is one transaction that checks the timer still matches (attempt / started event ID) — **lazy invalidation**: cancelled timers just no-op when they fire. Postgres `now()` is the only clock deadlines are compared against.

### 5.6 Buffered events

Inputs arriving while a workflow task is STARTED go to `buffered_events`. On completion: append WorkflowTaskCompleted, command events, then flush the buffer; if anything flushed, schedule a new workflow task. A "complete workflow" command arriving with buffered signals is rejected in favour of a new workflow task.

### 5.7 Idempotency at every layer

| Layer | Duplicate source | Defence |
|---|---|---|
| StartWorkflow | Client retry | `start_request_id` + `one_open_run` |
| Signal / cancel | Client retry | `request_dedup` |
| Workflow task completion | Timed-out worker answers late | `wft_started_id` check |
| Activity completion | Zombie worker | Attempt fencing |
| External side effect | Success but reply lost | Idempotency key |

### 5.8 Sagas and the pivot rule

Compensations run last-in-first-out, each an idempotent activity retried until success. **Pivot rule:** before the charge succeeds, roll back (release inventory); after it succeeds, roll forward (keep retrying the invoice).

### 5.9 Versioning

```go
v := workflow.GetVersion(ctx, "add-fraud-check", workflow.DefaultVersion, 1)
if v == 1 { /* new step */ }
```
New runs record a MarkerRecorded; old histories have none → DefaultVersion → skip → still deterministic.

---

## 6. Tech stack and repository layout

| Concern | Choice |
|---|---|
| Language | Go (latest stable) |
| RPC | ConnectRPC + buf (gRPC and HTTP/JSON from one definition) |
| Database | PostgreSQL 17 |
| DB access | pgx v5 + sqlc |
| Migrations | goose |
| Observability | OpenTelemetry, Prometheus, Grafana, Jaeger |
| Tests | go test, Testcontainers, goleak, Toxiproxy |
| UI | React + TypeScript + Vite |
| Deploy | Docker Compose |

Deliberately absent: Kafka, Redis, Kubernetes.

```text
durableflow/
├── api/proto/durableflow/v1/   service.proto, history.proto, command.proto, common.proto
├── cmd/
│   ├── dfserver/               server
│   ├── dfctl/                  CLI: start, signal, cancel, describe, history
│   ├── fakepay/                idempotent mock payment provider
│   └── dfbench/                load generator + invariant checker
├── internal/
│   ├── frontend/               RPC handlers, validation
│   ├── history/                engine (DB glue)
│   │   └── state/              MutableState, Mutation, pure state machine
│   ├── matching/               task claim, long-poll notifier
│   ├── timer/                  heap, fire logic, leases
│   ├── persistence/            pgx + sqlc, migrations/, queries/
│   ├── failpoint/              chaos-only crash points
│   ├── clock/                  real + fake clocks
│   └── telemetry/
├── sdk/
│   ├── client/  worker/  workflow/  activity/
├── examples/                   payment_saga, loan_approval
├── test/                       e2e, chaos, replay_golden
├── spikes/                     throwaway Phase 0 experiments
├── ui/
├── deploy/                     docker-compose.yml, grafana/, prometheus.yml
└── docs/                       design.md, adr/, benchmarks/
```

> `internal/history/state` exists to avoid an import cycle: both `persistence` and the `history` engine import it.

---

## 7. Roadmap

```mermaid
gantt
    title DurableFlow build plan
    dateFormat  YYYY-MM-DD
    axisFormat  %b %d
    section Build
    Setup + spikes            :p0, 2026-11-09, 7d
    Foundations               :p1, 2026-11-16, 14d
    Replay SDK + tasks        :p2, 2026-11-30, 21d
    Retries + timeouts        :p3, 2026-12-21, 14d
    Timers, signals, sagas    :p4, 2027-01-04, 14d
    Chaos + invariants        :p5, 2027-01-18, 14d
    MVP gate                  :milestone, 2027-01-31, 0d
    section Depth
    Observability + bench     :p6, 2027-02-01, 14d
    Scale-out + versioning    :p7, 2027-02-15, 14d
    Ship UI, docs, video      :p8, 2027-03-01, 7d
```

| Phase | Dates | Delivers | Done when |
|---|---|---|---|
| 0 · Setup + spikes | Nov 9 – 15 | Repo, CI, Compose, two spikes | Spikes' tests pass in CI |
| 1 · Foundations | Nov 16 – 29 | Schema, persistence, StartWorkflow, history API, dfctl | `dfctl history` shows a started run |
| 2 · Replay SDK + tasks | Nov 30 – Dec 20 | SDK, replayer, workflow + activity tasks, worker | 3-step workflow completes; golden replay in CI |
| 3 · Retries + timeouts | Dec 21 – Jan 3 | Timer engine, fencing, retries, heartbeats, FakePay | `kill -9` mid-charge → one charge |
| 4 · Timers, signals, sagas | Jan 4 – 17 | Sleep, Selector, signals, cancellation, compensation | Timer survives a server restart |
| 5 · Chaos + invariants | Jan 18 – 31 | Failpoints, chaos runner, `dfbench verify` | 3 × 30-min chaos runs pass → **MVP** |
| 6 · Observability + bench | Feb 1 – 14 | Traces, metrics, dashboards, report | p50/p95/p99 report with hardware |
| 7 · Scale-out + versioning | Feb 15 – 28 | 2 replicas, GetVersion, sticky cache | Replica kill under load loses nothing |
| 8 · Ship | Mar 1 – 7 | UI, design doc, README, video | Public repo, video, real numbers |

If Dec 21 – Jan 3 is lost to travel, shift everything after it by one week (MVP → Feb 7).

### Weekly rhythm

- **Monday:** turn this week's checklist items into GitHub issues.
- **During the week:** one small PR per issue, tests in the same PR.
- **Sunday (30 min):** `DEVLOG.md` entry (shipped, broke, numbers), tick boxes, write one paragraph explaining a mechanism you built — these become interview answers.

---

## 8. Day 1: repository bootstrap

### Create the repo and install tools

```bash
mkdir durableflow && cd durableflow && git init
go mod init github.com/<your-username>/durableflow

mkdir -p api/proto/durableflow/v1 \
  cmd/{dfserver,dfctl,fakepay,dfbench} \
  internal/{frontend,history/state,matching,timer,persistence/{migrations,queries},telemetry,failpoint,clock} \
  sdk/{client,worker,workflow,activity} \
  examples/{payment_saga,loan_approval} test/{e2e,chaos,replay_golden} spikes \
  deploy docs/{adr,benchmarks} ui

go install github.com/bufbuild/buf/cmd/buf@latest
go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
go install connectrpc.com/connect/cmd/protoc-gen-connect-go@latest
go install github.com/sqlc-dev/sqlc/cmd/sqlc@latest
go install github.com/pressly/goose/v3/cmd/goose@latest

go get github.com/jackc/pgx/v5 connectrpc.com/connect google.golang.org/protobuf \
  github.com/google/uuid github.com/spf13/cobra golang.org/x/sync \
  github.com/testcontainers/testcontainers-go \
  github.com/testcontainers/testcontainers-go/modules/postgres go.uber.org/goleak
```

Also add `.gitignore`, a licence (MIT or Apache-2.0), `README.md`, `DEVLOG.md`, and `docs/adr/000-template.md` (Context · Decision · Alternatives · Consequences).

### `deploy/docker-compose.yml` (Phase 0)

```yaml
services:
  postgres:
    image: postgres:17
    environment:
      POSTGRES_USER: df
      POSTGRES_PASSWORD: df
      POSTGRES_DB: durableflow
    ports: ["5432:5432"]
    volumes: ["pgdata:/var/lib/postgresql/data"]
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U df"]
      interval: 2s
      retries: 30
volumes:
  pgdata: {}
```

### `Makefile`

```makefile
DB_URL ?= postgres://df:df@localhost:5432/durableflow?sslmode=disable

up:       ; docker compose -f deploy/docker-compose.yml up -d --wait
down:     ; docker compose -f deploy/docker-compose.yml down
gen:      ; buf generate && sqlc generate
migrate:  ; goose -dir internal/persistence/migrations postgres "$(DB_URL)" up
test:     ; go test -race ./...
e2e:      ; go test -race -tags e2e ./test/e2e/...
chaos:    ; go run ./test/chaos --minutes 30
lint:     ; golangci-lint run ./... && buf lint
```

### Code generation config

```yaml
# buf.yaml
version: v2
modules:
  - path: api/proto
lint:
  use: [STANDARD]
breaking:
  use: [FILE]
```

```yaml
# buf.gen.yaml
version: v2
plugins:
  - local: protoc-gen-go
    out: gen
    opt: paths=source_relative
  - local: protoc-gen-connect-go
    out: gen
    opt: paths=source_relative
```

```yaml
# sqlc.yaml
version: "2"
sql:
  - engine: postgresql
    schema: internal/persistence/migrations
    queries: internal/persistence/queries
    gen:
      go:
        package: db
        out: internal/persistence/db
        sql_package: pgx/v5
```

### CI — `.github/workflows/ci.yml`

```yaml
name: ci
on: [push, pull_request]
jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-go@v5
        with: { go-version: stable }
      - uses: bufbuild/buf-action@v1
        with: { lint: true, format: false, breaking: false }
      - run: go test -race ./...
      - uses: golangci/golangci-lint-action@v6
```

Check each action's README for its current major version. Also run `make gen` in CI and fail if generated files differ from what's committed. Serve the RPC port as HTTP/2 without TLS (h2c) locally — recent Go versions support this via `http.Server` protocol settings; older Connect examples use `golang.org/x/net/http2/h2c`.

---

## 9. Core interfaces to write first

### 9.1 Clock

```go
// internal/clock/clock.go
type Clock interface {
    Now() time.Time
    After(d time.Duration) <-chan time.Time
}

type Real struct{}

func (Real) Now() time.Time                         { return time.Now() }
func (Real) After(d time.Duration) <-chan time.Time { return time.After(d) }
// clock.Fake (tests) holds a time you move with Advance(d).
```

### 9.2 Store

```go
// internal/persistence/store.go
type Store interface {
    WithTx(ctx context.Context, fn func(Tx) error) error // retries 40001 / 40P01
}

type Tx interface {
    CreateExecution(ctx context.Context, row *state.ExecutionRow) error
    LockExecution(ctx context.Context, runID uuid.UUID) (*state.MutableState, error) // FOR UPDATE
    SaveMutation(ctx context.Context, m *state.Mutation) error
    ClaimTask(ctx context.Context, queue string, kind TaskKind) (*Task, error)
    LoadDueTimers(ctx context.Context, shards []int32, before time.Time) ([]state.TimerTask, error)
    History(ctx context.Context, runID uuid.UUID, fromEventID int64, limit int) ([]*dfv1.HistoryEvent, error)
}
```

### 9.3 Mutation and the pure state machine

```go
// internal/history/state/mutation.go
type Mutation struct {
    RunID           uuid.UUID
    NewEvents       []*dfv1.HistoryEvent
    Buffered        []*dfv1.HistoryEvent
    Execution       *ExecutionRow
    ActivityUpserts []ActivityInfo
    ActivityDeletes []int64
    TimerUpserts    []TimerInfo
    TimerDeletes    []string
    NewTasks        []Task
    NewTimerTasks   []TimerTask
    FiredTimerTask  int64
}

// internal/history/state/statemachine.go — pure, no I/O; jitter passed in.
func (ms *MutableState) StartWorkflow(now time.Time, req *StartRequest) (*Mutation, error)
func (ms *MutableState) WorkflowTaskStarted(now time.Time, identity string) (*Mutation, error)
func (ms *MutableState) WorkflowTaskCompleted(now time.Time, tok TaskToken, cmds []*dfv1.Command) (*Mutation, error)
func (ms *MutableState) ActivityStarted(now time.Time, schedID int64, attempt int32) (*Mutation, error)
func (ms *MutableState) ActivityCompleted(now time.Time, tok TaskToken, result *dfv1.Payload) (*Mutation, error)
func (ms *MutableState) ActivityFailed(now time.Time, tok TaskToken, f *Failure, jitter float64) (*Mutation, error)
func (ms *MutableState) TimerFired(now time.Time, t TimerTask, jitter float64) (*Mutation, error)
func (ms *MutableState) Signal(now time.Time, name string, in *dfv1.Payload, requestID string) (*Mutation, error)
```

```go
// internal/history/engine.go
func (e *Engine) update(ctx context.Context, runID uuid.UUID,
    apply func(*state.MutableState) (*state.Mutation, error)) error {
    return e.store.WithTx(ctx, func(tx persistence.Tx) error {
        ms, err := tx.LockExecution(ctx, runID)
        if err != nil {
            return err
        }
        m, err := apply(ms)
        if err != nil {
            return err
        }
        return tx.SaveMutation(ctx, m)
    })
}
```

### 9.4 SDK public surface

```go
type Future interface {
    Get(ctx Context, valuePtr any) error
    IsReady() bool
}

func ExecuteActivity(ctx Context, activity any, args ...any) Future
func Sleep(ctx Context, d time.Duration) error
func NewTimer(ctx Context, d time.Duration) Future
func Now(ctx Context) time.Time
func SideEffect(ctx Context, fn func() any) EncodedValue
func GetVersion(ctx Context, changeID string, min, max Version) Version
func GetSignalChannel(ctx Context, name string) ReceiveChannel
func NewSelector(ctx Context) Selector
func WithActivityOptions(ctx Context, o ActivityOptions) Context
```

`workflow.Context` is deliberately **not** a `context.Context`.

### 9.5 The coroutine

```go
// sdk/workflow/internal/coroutine.go
var errEvicted = errors.New("workflow evicted")

type coroutine struct {
    resume, yielded chan struct{}
    done, evicted   bool
    panicVal        any
}

func newCoroutine(fn func()) *coroutine {
    c := &coroutine{resume: make(chan struct{}), yielded: make(chan struct{})}
    go func() {
        defer func() {
            if r := recover(); r != nil && r != errEvicted {
                c.panicVal = r
            }
            c.done = true
            c.yielded <- struct{}{}
        }()
        <-c.resume
        fn()
    }()
    return c
}

func (c *coroutine) runUntilBlocked() { c.resume <- struct{}{}; <-c.yielded }

func (c *coroutine) yield() {
    c.yielded <- struct{}{}
    <-c.resume
    if c.evicted {
        panic(errEvicted)
    }
}

func (c *coroutine) evict() {
    if !c.done {
        c.evicted = true
        c.runUntilBlocked()
    }
}

func (f *future) Get(ctx Context, valuePtr any) error {
    for !f.ready {
        stateOf(ctx).co.yield()
    }
    if f.err != nil {
        return f.err
    }
    return stateOf(ctx).converter.FromPayload(f.value, valuePtr)
}
```

Only one goroutine runs at a time (dispatcher or workflow), so no locks are needed inside the state machine.

---

## Phase 0 · Setup and spikes (Nov 9 – 15)

**Goal:** working toolchain, plus proof that SKIP LOCKED claiming and goroutine-based pausing work before you build on them.

**Read first (~4 h):** Temporal docs on event history, workflow tasks and determinism (concepts only); Postgres docs on `FOR UPDATE SKIP LOCKED`, `LISTEN/NOTIFY`, isolation levels; Go goroutines, channels, `context`.

**Tasks**
- [ ] Bootstrap repo, Makefile, Compose, CI (section 8); `make up && make test` passes.
- [ ] **Spike A** (`spikes/skiplocked`): 10,000 rows, 20 goroutines claim-and-delete, record who got what.
- [ ] **Spike B** (`spikes/coroutine`): the coroutine from 9.5; a fake workflow awaiting two futures; resolve, resume, then evict.
- [ ] ADR-001 "PostgreSQL is the only store", ADR-002 "Replay-based execution".

**Tests:** every row claimed exactly once (print claims/s); futures resume in order; `goleak.VerifyNone(t)` after eviction; workflow panic captured, not propagated.

**Done when:** CI green with both spikes; you can explain in two sentences why SKIP LOCKED never hands one row to two transactions.

**Traps:** `DELETE ... RETURNING` outside the claim transaction; running without `-race`.

---

## Phase 1 · Foundations (Nov 16 – 29)

**Goal:** start a run, persist its first events in one transaction, show its history.

```proto
// api/proto/durableflow/v1/history.proto
syntax = "proto3";
package durableflow.v1;
option go_package = "github.com/<your-username>/durableflow/gen/durableflow/v1;dfv1";

import "google/protobuf/duration.proto";
import "google/protobuf/timestamp.proto";
import "durableflow/v1/common.proto";

message HistoryEvent {
  int64 event_id = 1;
  google.protobuf.Timestamp event_time = 2;
  oneof attributes {
    WorkflowExecutionStarted   workflow_execution_started   = 10;
    WorkflowTaskScheduled      workflow_task_scheduled      = 11;
    WorkflowTaskStarted        workflow_task_started        = 12;
    WorkflowTaskCompleted      workflow_task_completed      = 13;
    ActivityTaskScheduled      activity_task_scheduled      = 20;
    ActivityTaskStarted        activity_task_started        = 21;
    ActivityTaskCompleted      activity_task_completed      = 22;
    ActivityTaskFailed         activity_task_failed         = 23;
    TimerStarted               timer_started                = 30;
    TimerFired                 timer_fired                  = 31;
    WorkflowExecutionSignaled  workflow_execution_signaled  = 40;
    MarkerRecorded             marker_recorded              = 50;
    WorkflowExecutionCompleted workflow_execution_completed = 60;
    WorkflowExecutionFailed    workflow_execution_failed    = 61;
  }
}

message WorkflowExecutionStarted {
  string workflow_type = 1;
  string task_queue = 2;
  Payload input = 3;
  google.protobuf.Duration run_timeout = 4;
  map<string, string> header = 5;
}
```

**Tasks**
- [ ] Protos: `common.proto`, `history.proto`, `command.proto` (oneof per command), `service.proto` (Start, Describe, GetHistory). `make gen`.
- [ ] Migration `0001_init.sql` (section 4) with a working `-- +goose Down`.
- [ ] sqlc queries: insert/lock execution, insert events (`:copyfrom`), update execution, insert task, insert timer task, history page, find open run.
- [ ] `persistence.Store` on `pgxpool`: `WithTx` retries ≤5× on 40001/40P01; map 23505 on `one_open_run` → `ErrAlreadyStarted`; convert sqlc rows to state types at the boundary.
- [ ] `state.MutableState` + pure `StartWorkflow`.
- [ ] Engine: Start (dedup by `start_request_id`), Describe, GetHistory (paged by event_id).
- [ ] Frontend validation: workflow_id 1–255 chars, payload size limit.
- [ ] `cmd/dfserver`: env config, pgx pool, migrations under advisory lock, HTTP/2, graceful SIGTERM.
- [ ] `cmd/dfctl` (cobra): `start`, `describe`, `history`.

**Tests:** StartWorkflow emits exactly events 1–2, one task, one timer; same request_id → same run_id; different request_id while open → `ALREADY_EXISTS`; history pages in order; migrations up/down/up.

**Done when:** `dfctl start --type PaymentWorkflow --id order-1 --queue payments` then `dfctl history order-1` prints WorkflowExecutionStarted and WorkflowTaskScheduled.

**Traps:** event IDs assigned outside the locked tx; sqlc types leaking into `state`; `TIMESTAMP` instead of `TIMESTAMPTZ`.

---

## Phase 2 · Workflow tasks and the replay SDK (Nov 30 – Dec 20)

**Goal:** a real workflow end to end, with replay correctness locked in by tests.

### Week 1 (Nov 30 – Dec 6): SDK against an in-memory fake
- [ ] `sdk/workflow`: Context, sequence counter, futures, `ExecuteActivity`, return → Complete/Fail.
- [ ] Replayer (5.2): iterator split at WorkflowTaskStarted, dispatcher by seq ID, run-until-blocked, determinism checker.
- [ ] `test/fake`: in-memory server, history in a slice, activities inline.
- [ ] Golden histories as `protojson` in `test/replay_golden/` + replay test.

### Week 2 (Dec 7 – 13): server dispatch
- [ ] Matching: SKIP LOCKED claim; long poll with `QueueRegistry`, `Notifier` (`LISTEN df_tasks` on a dedicated connection), 1-s re-check.
- [ ] Claim appends WorkflowTaskStarted + WFT_TIMEOUT timer row (fires from Phase 3); poll response carries full history.
- [ ] RespondWorkflowTaskCompleted: validate token; apply ScheduleActivityTask, Complete, Fail; flush buffered events; schedule next workflow task.
- [ ] Activity claim (STARTED, no timers yet) + RespondActivityTaskCompleted/Failed (failures final until Phase 3).

### Week 3 (Dec 14 – 20): worker and end to end
- [ ] `sdk/worker`: registry validating signatures at startup; pollers; slot semaphore; workflow handler (full replay each time); activity handler.
- [ ] `sdk/client`: StartWorkflow, GetResult.
- [ ] `examples/payment_saga`: Reserve → Charge → Invoice (logging activities).
- [ ] Compose: multi-stage Dockerfiles for `dfserver` and `worker`.
- [ ] Parallel activities (two `ExecuteActivity` before either `Get`).

**Tests:** golden histories replay; reordered workflow → NonDeterminismError; table tests per command and buffered events; 20 pollers × 1,000 tasks, each once; wake within ~50 ms of insert, ~1 s with notifier off; e2e event-type sequence matches; `goleak` everywhere.

**Done when:** e2e and golden replays green in CI; non-determinism test fails as intended.

**Traps:** completions applied out of history order; not evicting the coroutine after each task; long polls ignoring deadlines; ranging over maps in the SDK.

---

## Phase 3 · Timer engine, timeouts, retries, heartbeats, FakePay (Dec 21 – Jan 3)

**Goal:** survive worker death without lost work or double charges.

```go
// internal/history/state/retry.go
func NextRetryDelay(p RetryPolicy, attempt int32, jitter float64) time.Duration {
    d := float64(p.InitialInterval) * math.Pow(p.BackoffCoefficient, float64(attempt-1))
    if limit := float64(p.MaximumInterval); limit > 0 && d > limit {
        d = limit
    }
    return time.Duration(d * (0.8 + 0.4*jitter))
}
```

```go
// internal/timer/scheduler.go
func (s *Scheduler) runShard(ctx context.Context, shard int32) {
    h := &timerHeap{}
    reload := time.NewTicker(time.Second)
    defer reload.Stop()
    for {
        var next <-chan time.Time
        if h.Len() > 0 {
            next = s.clock.After(h.Peek().FireAt.Sub(s.clock.Now()))
        }
        select {
        case <-ctx.Done():
            return
        case <-reload.C:
            s.load(ctx, shard, h)
        case <-s.wake[shard]:
            s.load(ctx, shard, h)
        case <-next:
            for h.Len() > 0 && !h.Peek().FireAt.After(s.clock.Now()) {
                s.fireCh <- heap.Pop(h).(TimerTask)
            }
        }
    }
}
```

**Tasks**
- [ ] Timer engine v1: `pg_try_advisory_lock` on a dedicated connection; loader, min-heap, dispatcher, 8 firers; `LISTEN df_timers` wake-ups.
- [ ] Fire per kind with lazy invalidation: WFT_TIMEOUT, ACT_START_TO_CLOSE, ACT_HEARTBEAT (re-arm if alive), ACT_SCHEDULE_TO_CLOSE, RUN_TIMEOUT.
- [ ] Retry policy; retry = new task row (`attempt+1`, future `visible_at`), never a history event.
- [ ] HMAC-signed task tokens with key ID; stale → `NOT_FOUND`.
- [ ] Heartbeat RPC as one conditional `UPDATE` returning `cancel_requested`; SDK batcher at 0.8 × timeout.
- [ ] Lazy ActivityTaskStarted with final attempt count.
- [ ] `cmd/fakepay`: `charges(idempotency_key PK, ...)`, `POST /charges` with `Idempotency-Key`, 409 on amount mismatch, `GET /charges?key=`; faults: latency, error rate, drop-after-commit.
- [ ] ChargeCard sends `workflow_id + "/" + activity_id`.
- [ ] Inject `Clock` into scheduler, engine, SDK.

**Tests:** retry-delay table (cap, jitter bounds); fake-clock fires; stale timer no-ops; timers fire after restart; silent worker → attempt 2; late attempt-1 completion → `NOT_FOUND`; FakePay same key → one row, different amount → 409; e2e: kill worker during ChargeCard with drop-after-commit → completes with exactly one charge.

**Done when:** that e2e passes and DEVLOG records recovery time at heartbeat timeouts of 1 s, 3 s, 10 s.

**Traps:** server clock instead of Postgres `now()`; heartbeats locking the execution row; a history event per retry.

---

## Phase 4 · Durable timers, signals, cancellation, sagas (Jan 4 – 17)

**Goal:** workflows that wait for hours, for a human, or whichever comes first — and clean up when cancelled.

### Week 1 (Jan 4 – 10)
- [ ] StartTimer/CancelTimer; TimerStarted/Fired/Canceled; `timer_infos`; USER_TIMER timer tasks.
- [ ] SDK `Sleep`, `NewTimer`.
- [ ] `SignalWorkflowExecution` with `request_dedup`; event or buffered event.
- [ ] SDK `GetSignalChannel` (`Receive`, `ReceiveAsync`); early signals queue in arrival order.
- [ ] `Selector` (`AddFuture`, `AddReceive`, `Select`) choosing by history order — never Go's random `select`.

### Week 2 (Jan 11 – 17)
- [ ] `RequestCancelWorkflowExecution` → CancelRequested → workflow context done → RequestCancelActivityTask.
- [ ] Activities learn of cancellation via heartbeat → RespondActivityTaskCanceled.
- [ ] `NewDisconnectedContext`; CancelWorkflowExecution command; `TerminateWorkflowExecution` RPC.
- [ ] `Saga`: `AddCompensation`, `Compensate` (LIFO, disconnected ctx, retried until success).
- [ ] `dfctl signal | cancel | terminate`.
- [ ] `examples/loan_approval`: verify → credit → wait for `manager_approval` signal or 48-h timer (30 s via env) → open account or decline.
- [ ] `payment_saga`: add Sleep(30 s) and the pivot rule.

**Tests:** Selector replay for signal-before-timer and timer-before-signal; duplicate signal request_id → one event; cancel during heartbeating activity → LIFO compensations → CANCELED; timer across server restart fires on startup; signal during in-flight task is buffered and blocks completion.

**Done when:** loan example works for approved, declined and timed-out paths; restart test passes.

**Traps:** CancelTimer vs TimerFired race (lazy invalidation handles it); compensations on the cancelled context; signal order not tied to history.

---

## Phase 5 · Chaos suite and the MVP gate (Jan 18 – 31)

**Goal:** prove, not claim, that nothing is lost or duplicated.

```go
// internal/failpoint/failpoint.go
//go:build !chaos

package failpoint

func Inject(string) {}
```

```go
// internal/failpoint/failpoint_chaos.go
//go:build chaos

package failpoint

// DF_FAILPOINTS="after_claim_commit=0.05,after_complete_commit=0.02"
func Inject(name string) {
    if p, ok := probs[name]; ok && rand.Float64() < p {
        log.Printf("failpoint %s: exiting", name)
        os.Exit(137)
    }
}
```

Inject after claim commit, after completion commit, after timer fire, and inside `WithTx` between statements.

### Week 1 (Jan 18 – 24): build the harness
- [ ] Failpoints + `chaos` build tag images.
- [ ] `test/chaos` runner: every N s `docker kill -s KILL` a random worker or server, restart; occasionally `docker pause` Postgres for 10 s.
- [ ] Toxiproxy (Compose `chaos` profile): server → Postgres, worker → server; latency and resets.
- [ ] `dfbench load`: open-loop `payment_saga` starts at a fixed rate.
- [ ] `dfbench verify`: invariants below, pass/fail table + JSON.

### Invariants

```sql
-- 1. no history gaps (zero rows)
SELECT run_id FROM history_events GROUP BY run_id HAVING count(*) <> max(event_id);
-- 2. nothing still running long after chaos stopped (zero rows)
SELECT workflow_id FROM workflow_executions WHERE status = 'RUNNING' AND started_at < $1;
```
3. FakePay: ≤1 charge per key; exactly 1 per completed payment workflow.
4. No TimerFired before its deadline; report lateness p50/p99.
5. Every final history replays cleanly through the SDK.
6. No activity has two completion events (decode in Go).

### Week 2 (Jan 25 – 31): run, fix, ship MVP
- [ ] 30-min chaos runs; for each failure write a regression test first, then fix.
- [ ] README: pitch, architecture diagram, five-command quickstart, demo and chaos instructions.
- [ ] Demo video v1.
- [ ] Update resume bullets with first real numbers.

**Done when (MVP gate):** three consecutive 30-min chaos runs pass all invariants; README quickstart works on a fresh clone; demo v1 recorded.

**Traps:** tuning chaos down until it passes; verifying without a grace period.

---

## Phase 6 · Observability and benchmarks (Feb 1 – 14)

**Goal:** one trace follows a payment across crashes; one report states honest numbers.

### Week 1 (Feb 1 – 7)
- [ ] `otelconnect` interceptor; spans per engine update, per workflow task, per activity attempt.
- [ ] `traceparent` stored in WorkflowExecutionStarted header, copied into every task.
- [ ] Compose: otel-collector, jaeger, prometheus, grafana, postgres-exporter.
- [ ] Metrics: `df_task_dispatch_latency_seconds{queue,kind}`, `df_timer_lateness_seconds`, `df_workflow_tasks_total{outcome}`, `df_activity_attempts_total{outcome}`, `df_poll_wait_seconds`, `df_replay_duration_seconds`, ready-task backlog per queue.
- [ ] Grafana dashboards as JSON: Server, Matching, Timers, Postgres, Chaos run.

### Week 2 (Feb 8 – 14)
- [ ] `dfbench load` sweep at fixed arrival rates (25, 50, 100, 200 … wf/s) until p99 or backlog runs away.
- [ ] HdrHistogram; CSV per run; plotting script.
- [ ] One-change experiments: pool size, batching, autovacuum on `tasks`, `synchronous_commit = off` (measure, then explain why you reject it).
- [ ] `docs/benchmarks/2027-02.md`: hardware, Postgres settings, load model, run length, results, conclusions.

**Metrics to report**

| Metric | How |
|---|---|
| State transitions/s | Committed history tx/s |
| Workflow starts/s | Open-loop dfbench |
| Dispatch latency p50/p95/p99 | Scheduled → task received |
| End-to-end latency | Start → closed |
| Recovery time after kill -9 | Kill → next attempt starts |
| Timer lateness p99 | Fired − fire_at |
| Replay cost vs history length | µs/event, 10 → 10,000 events |
| Throughput vs workers/replicas | Sweep 1, 2, 4, 8 |

**Done when:** report committed with p50/p95/p99 at ≥3 load levels and one measured optimisation; dashboard screenshot in README.

**Traps:** closed-loop load; benchmarking a `-race` build or a laptop on battery saver; numbers without hardware.

---

## Phase 7 · Scale-out, versioning, sticky cache (Feb 15 – 28)

**Goal:** replicas can die, code can change mid-flight, long histories stay fast.

### Week 1 (Feb 15 – 21)
- [ ] Envoy → two `dfserver` replicas: HTTP/2 upstreams, health checks, route timeout > 60-s long poll.
- [ ] Timer-ownership failover via the advisory lock.
- [ ] Add "kill server replica" to the chaos runner.
- [ ] Stretch: 16 shards with `shard_leases` + `range_id` fencing (every timer tx updates the lease row `WHERE range_id = $r`; zero rows → abort).

### Week 2 (Feb 22 – 28)
- [ ] `GetVersion` + MarkerRecorded; old golden history replayed against new code in CI.
- [ ] Sticky cache: LRU by run_id with state machine + last applied event_id; apply only new events when history continues exactly, else evict and full replay.
- [ ] Long-history example (500-activity loop) to measure replay cost with/without cache.

**Tests:** replica-kill chaos run passes `verify`; versioning golden test; differential test (cache on/off → identical commands).

**Done when:** replica-kill run passes, versioning test in CI, before/after replay-cost chart in DEVLOG.

**Traps:** advisory lock on a pooled connection; envoy default timeouts; trusting the cache without checking event_id continuity.

### Scaling path beyond this project (interview material)

| Stage | Topology | Bottleneck | Next step |
|---|---|---|---|
| v1 | 1 server, 1 PG | PG commits/s | Add stateless replicas |
| v1.5 | N servers, advisory-lock timer owner | Single timer owner; WAL | Shard timers; batch writes |
| v2a | 16 shards with fenced leases | PG CPU / writes | Cache mutable state at owner |
| v2b | Owner-routed history + in-memory state | Forwarding, membership | Multiple PG clusters |
| v3 | Shards across PG clusters | Cross-shard features | — |

---

## Phase 8 · UI, docs, demo, ship (Mar 1 – 7)

**Goal:** make the work land in a recruiter's one minute.

- [ ] React + TypeScript (Vite) UI: run list with status filter, history timeline with attempts/failures, pending activities with attempt and last heartbeat, signal/cancel/terminate buttons. Three screens.
- [ ] `docs/design.md`: problem, guarantees, diagrams, one-transaction rule, replay, fencing, timers, failure matrix, benchmarks, what's next.
- [ ] ADRs: Postgres only, replay model, lazy ActivityTaskStarted, timer ownership, ConnectRPC.
- [ ] README top: one-sentence pitch, demo GIF/video link, three headline numbers, five-command quickstart.
- [ ] Final 3–4 minute demo video.
- [ ] Blog post: "What I learned building a durable execution engine in Go".
- [ ] Tag `v1.0.0` with release notes.

**Done when:** a friend can clone, run the quickstart and the demo without asking you anything; resume bullets carry real, reproducible numbers.

---

## 19. Engineering practices

**Git:** trunk-based, short branches named after issues (`12-claim-activity-task`), conventional commits (`feat(matching): long-poll wakeups via LISTEN/NOTIFY`), protected `main` with required CI.

**Tests:**
- Pure state machine → fast table tests, no DB.
- Integration tests on Testcontainers Postgres, one schema/DB per test for parallelism.
- Golden histories regenerated only behind an `-update` flag.
- CI under ~5 minutes; chaos suite runs nightly.

**Time and randomness:** only `clock.Real` reads `time.Now()`; tests advance a fake clock, never `time.Sleep`. Server-side randomness from injected seeded sources.

**Code quality:** golangci-lint with `errcheck`, `govet`, `staticcheck`, `ineffassign`, `gocritic`, plus an import rule (`history` never imports `matching`). Wrap errors with context; sentinel errors for every case mapped to a status code.

**Writing:** an ADR per decision that took >1 hour; a weekly DEVLOG entry with numbers.

---

## 20. Risks and the cut list

| Risk | Early warning | Response |
|---|---|---|
| Replay SDK takes >3 weeks | Golden replays failing on Dec 20 | Ship sequential + parallel futures; move Selector edge cases to Phase 4 |
| Flaky timing tests | Random CI failures | All time through the fake clock; no sleeps |
| Low Postgres throughput | Benchmarks below hopes | Report honestly; explain bottleneck and measured fix |
| Deep bug found late in chaos | Unexplained failing invariant by Jan 28 | Freeze features; move MVP a week rather than ship unproven |
| BTP / exam crunch | Two weekly goals missed in a row | Cut from the list below, top first |

**Cut list (in order):**
1. Hierarchical timing wheel (keep the heap)
2. Shard leases with fencing (keep advisory-lock owner)
3. Sticky cache
4. React UI (demo with `dfctl` + Jaeger)
5. Toxiproxy network faults (keep kills + Postgres pause)

**Never cut:** replay/determinism tests, attempt fencing, idempotency keys, the invariant checker, the MVP chaos run.

### Failure-mode matrix

| Failure | Detection | Recovery | Data impact |
|---|---|---|---|
| Activity worker crash | Heartbeat / start-to-close timer | Next attempt elsewhere | None (idempotency key) |
| Workflow worker crash | WFT_TIMEOUT | Reschedule + full replay | None |
| Server replica crash | Envoy health check | Other replicas serve; SDK re-polls | None |
| Timer owner crash | Lock released / lease expiry | Another replica loads overdue timers | Timers late, never lost |
| Postgres restart | RPC errors | Clients retry with backoff | None committed lost |
| Network partition | RPC timeouts | Retries + timeouts | Duplicates absorbed by fencing |
| Zombie worker | — | Stale token rejected | None |
| Non-deterministic deploy | NonDeterminismError | Task retried; run waits safely | None until fix |
| Lost NOTIFY | — | 1-s re-check | ≤1 s latency |

---

## 21. Definition of done

### MVP — 31 January 2027
- [ ] Sequential + parallel activities, durable Sleep, signals with Selector, cancellation, saga compensation
- [ ] Attempt-fenced leases, heartbeat + start-to-close timeouts, jittered exponential retries
- [ ] One transaction per state change (history + tasks + timers)
- [ ] Golden replay + non-determinism tests in CI
- [ ] FakePay with idempotency keys and drop-after-commit
- [ ] Three consecutive 30-min chaos runs pass all six invariants
- [ ] README quickstart works on a fresh clone; demo v1 recorded

### Final — 7 March 2027
- [ ] Everything in the MVP
- [ ] OTel traces across worker crashes; Prometheus metrics; committed Grafana dashboards
- [ ] Benchmark report (hardware, method, p50/p95/p99 at ≥3 loads, one measured optimisation)
- [ ] Two replicas behind envoy; replica-kill chaos run passes
- [ ] Versioning with old-history replay test; sticky cache with before/after measurement
- [ ] UI, design doc, ADRs, final video, blog post, `v1.0.0`
- [ ] Resume bullets updated with measured numbers

---

## 22. Demo script

1. `docker compose up`: two servers, two workers, Postgres, FakePay, Prometheus, Grafana, UI.
2. Start PaymentWorkflow (reserve → charge → sleep 30 s → invoice); open its history in the UI.
3. Set FakePay to drop-after-commit; during ChargeCard, `docker kill -s KILL worker-1`. Attempt 2 runs on worker-2; FakePay returns the stored charge; ledger shows **one** charge.
4. During the 30-s sleep, kill both servers, wait 45 s, restart. The timer fires on recovery — late, not lost — and the lateness metric shows it.
5. Start a second order and cancel it: compensations release inventory and refund.
6. Show the Jaeger trace spanning both workers, then the chaos summary: [N]/[N] completed, 0 duplicate charges.

---

## 23. Resume bullets

Fill brackets only with numbers you have measured.

**DurableFlow — Fault-Tolerant Workflow Execution Engine** | Go, PostgreSQL, gRPC, OpenTelemetry, Docker

- Built a Temporal-style durable execution engine in Go with event-sourced workflow history and a deterministic-replay SDK, sustaining [X] state transitions/s at [Y] ms p99 task-dispatch latency.
- Designed a PostgreSQL-backed task queue (`SKIP LOCKED`, `LISTEN/NOTIFY`) that commits history, tasks and timers in a single transaction, eliminating dual-write inconsistencies without Kafka or Redis.
- Implemented attempt-fenced activity leases, heartbeat timeouts, jittered exponential-backoff retries and durable timers; a 30-minute chaos run with `kill -9` every [K] s completed [N]/[N] workflows with 0 lost state and 0 duplicate payment charges.
- Added saga compensations, signals, cancellation and workflow versioning, with replay-based determinism tests in CI and OpenTelemetry traces that follow a workflow across worker crashes.

---

## 24. Interview questions to prepare

| Question | Core of a good answer |
|---|---|
| Why can't you guarantee exactly-once activity execution? | The server can't tell "died before doing it" from "did it, died before reporting". Only an idempotent target gives effectively-once effects. |
| A worker finishes after its timeout fired and a retry started. What happens? | Its token carries the old attempt, so the completion is rejected; the side effect is deduped by idempotency key. |
| Why must workflow code be deterministic? What breaks with `time.Now()`? | Replay must regenerate the same commands; a different time can take a different branch and mismatch history. |
| Why Postgres for the queue instead of Kafka/Redis? | History and tasks commit together — no dual write. Cost: a lower throughput ceiling, which you measured. |
| How does SKIP LOCKED behave under load? | Pollers skip locked rows instead of blocking. Watch for dead-tuple bloat from delete churn. |
| How do you change a workflow with 10,000 runs in flight? | GetVersion markers + replaying old histories in CI. |
| How would you scale past one Postgres? | Shard by run_id, shard ownership with fencing tokens, partitioned task queues. |
| History grows forever in a long loop. Fix? | Continue-as-new: close the run and start a fresh one carrying state forward. |
| How fast do you detect a dead worker, and at what cost? | Heartbeat timeout; shorter = faster recovery but more RPCs and false timeouts under GC pauses. |
| What is the pivot step in a saga? | Before it succeeds, compensate backward; after it, retry forward — never refund a successful payment because an email failed. |
