# DurableFlow design

DurableFlow runs long-lived business processes — "charge the card, wait 30
seconds, send the invoice; if anything fails before the charge, release the
inventory" — so that crashes, restarts and network faults never lose progress
and never repeat a completed step. Developers write ordinary Go functions; the
engine records every decision in PostgreSQL and replays it after a failure.

This document explains how, and how we know it works.

## 1. Guarantees

| What | Guarantee | How |
|---|---|---|
| Workflow code | Runs to completion exactly once, logically | Event-sourced history + deterministic replay |
| State changes | Atomic: history, mutable state, tasks and timers together | One Postgres transaction per change |
| Activities | At least once, fenced per attempt | Attempt-numbered leases, HMAC task tokens |
| Side effects | Exactly once where the callee honours idempotency keys | Key fixed before the first attempt |
| Timers | Fire after their deadline, late if the server was down, never lost | Rows in `timer_tasks`, database clock |
| Signals, starts | Applied once per request ID | `request_dedup`, start `request_id` |

Non-goals: exactly-once execution of arbitrary side effects (impossible without
the callee's help), multi-region, sub-millisecond latency.

## 2. Architecture

```mermaid
flowchart LR
  subgraph clients[Clients]
    starter[starter / dfctl / UI]
  end
  subgraph workers[Workers: your code]
    w1[worker 1]
    w2[worker 2]
  end
  envoy[Envoy]
  subgraph servers[dfserver replicas: stateless]
    s1[frontend · history · matching · timers]
    s2[frontend · history · matching · timers]
  end
  pg[(PostgreSQL:\nhistory, state,\ntasks, timers)]
  starter -->|ConnectRPC| envoy
  w1 -->|long poll / respond| envoy
  w2 -->|long poll / respond| envoy
  envoy --> s1 & s2
  s1 & s2 -->|one transaction per change| pg
```

- **Workers never touch the database.** Everything they learn arrives in a
  task; everything they decide leaves as a response.
- **Servers hold nothing Postgres cannot rebuild**, so any replica can be
  killed at any instant. One replica owns the timers (advisory lock,
  [ADR-004](adr/004-timer-ownership.md)).
- **Postgres is the only store** ([ADR-001](adr/001-postgres-is-the-only-store.md)).

### Inside dfserver

| Component | Job |
|---|---|
| Frontend | ConnectRPC API (gRPC, gRPC-Web, JSON), validation, token checks |
| History engine | The only code that changes a run: lock → pure state machine → one transaction |
| Matching | Task queues as tables, claimed with `FOR UPDATE SKIP LOCKED`; long polls woken by `LISTEN/NOTIFY`, re-checked every second |
| Timer engine | Per-shard min-heap of upcoming timers; every fire is an ordinary history update |

## 3. The one-transaction rule

Every state change of a run is one Postgres transaction that:

1. locks the run (`SELECT … FOR UPDATE` on `workflow_executions`);
2. runs a **pure** state-machine function on the loaded state;
3. writes the resulting mutation: new history events, updated mutable state,
   activity/timer rows, new task rows, new timer rows, and `NOTIFY`s.

There is no outbox and no reconciler because there is nothing to reconcile: a
crash before commit leaves no trace, a crash after commit leaves a complete
step. The chaos suite injects a crash *between* the history and task writes
(`mid_tx`) to prove it.

```mermaid
sequenceDiagram
  participant W as Worker
  participant S as dfserver
  participant P as Postgres
  W->>S: RespondActivityTaskCompleted(token, result)
  S->>P: BEGIN; lock run; check token (attempt)
  Note over S: pure state machine → mutation
  S->>P: INSERT history events; UPDATE run;<br/>DELETE activity row; INSERT workflow task; NOTIFY
  S->>P: COMMIT
  S-->>W: OK
```

## 4. Replay

Workflow code runs as a coroutine. At each workflow task the SDK replays the
history: inputs (activity results, timer fires, signals) resolve futures, the
code runs until it blocks, and the commands it produces must match the
command events recorded after that task completed. The last task's commands
are new and go to the server. A mismatch is a `NonDeterminismError`: the task
fails and the run waits for a fix — it never silently diverges.

- Golden histories in `test/replay_golden` are replayed against today's code in
  CI; a non-deterministic change fails the build.
- `GetVersion` lets code change while runs are in flight
  ([ADR-006](adr/006-sticky-cache-and-versioning.md)).
- The sticky cache keeps paused workflows in memory and replays only new
  events when history continues exactly: up to 500× less replay CPU on long
  runs; any doubt falls back to a full replay.

## 5. Leases and fencing

An activity attempt's lease is `(state = STARTED, attempt = n)` in
`activity_infos` plus its start-to-close and heartbeat timers. The worker's
task token is HMAC-signed and names the run, the scheduled event and the
attempt. A completion applies only if the activity is still STARTED with that
attempt; otherwise the server answers `NOT_FOUND` and the worker drops it.

So when a worker is paused, not dead — a GC pause, a network partition — and
its attempt times out, its late reply cannot overwrite attempt 2's. The
history records only the final attempt ([ADR-003](adr/003-lazy-activity-task-started.md)).

## 6. Timers

Deadlines are rows in `timer_tasks`, compared only against Postgres `now()`.
The owner keeps a per-shard min-heap of the next window, refilled every
second and on `NOTIFY`. A fire claims its row in the same transaction that
applies it, so a duplicate fire is a no-op and a fire for an attempt that has
since moved on is invalidated lazily.

## 7. Sagas and the pivot rule

`payment_saga` reserves inventory, charges the card, waits, invoices.
Compensations run last-in-first-out with unlimited retries in a disconnected
context. **Before** the charge succeeds, failures roll back; **after** it,
failures roll forward (the invoice is retried until it works). The charge's
idempotency key is fixed before the first attempt, so a compensation can
refund a charge whose outcome was never heard — the bug the chaos suite found
(see the DEVLOG).

## 8. Failure matrix

| Failure | Detection | Recovery | Data impact | Proven by |
|---|---|---|---|---|
| Activity worker crash | Heartbeat / start-to-close timer | Next attempt elsewhere | None (idempotency key) | `TestKillWorkerMidChargeChargesOnce`, chaos |
| Workflow worker crash | Workflow-task timeout | Reschedule + full replay | None | `TestWorkflowTaskTimeoutReschedules`, chaos |
| Server replica crash | Envoy health check (1 s) | Other replica serves; SDK re-polls | None | `TestTimerOwnerFailover`, replica chaos |
| Timer owner crash | Lock released with the session | Another replica loads overdue timers | Timers late, never lost | `TestTimerSurvivesServerRestart` |
| Postgres pause/restart | RPC errors, timeouts | Clients retry with backoff (all RPCs idempotent) | None committed lost | chaos (10-s pauses) |
| Network faults | Timeouts, resets | Retries + fencing | Duplicates absorbed | chaos (Toxiproxy) |
| Zombie worker | — | Stale token rejected | None | `TestZombieCompletionIsRejected` |
| Non-deterministic deploy | `NonDeterminismError` | Task fails; run waits | None until fixed | golden replay tests |
| Lost NOTIFY | — | 1-s re-check | ≤ 1 s latency | matching tests |
| Reply lost after charge | Retries run out | Refund by key | Money returned | `TestChargeInDoubtIsRefunded` |

## 9. How we know: the chaos suite

`make chaos` runs 30 minutes of open-loop load while killing workers and
servers, pausing Postgres, injecting network faults and crashing dfserver at
failpoints, then waits for every run to close and checks six invariants: no
history gaps; every acknowledged start exists and closed; at most one charge
per key and exactly one per completed payment (and none kept by a failed one);
no early timers; every history replays; at most one outcome per activity. The
checker itself is tested by corrupting data six ways and expecting each to be
caught.

## 10. What's next

| Stage | Change | Removes |
|---|---|---|
| Fenced shard leases | `shard_leases.range_id`; timer transactions fail for a stale owner | Single timer owner, lock-overlap edge case |
| Batched writes | Group commits for workflow-task completions | Commit latency per task |
| Owner-routed history | Cache mutable state at the shard owner | Read amplification on Postgres |
| Multiple Postgres clusters | Shards across clusters | One database's write ceiling |
