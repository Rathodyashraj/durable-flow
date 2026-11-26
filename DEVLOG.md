# DEVLOG

Weekly entries: what shipped, what broke, numbers.

## 2026-11-16 — Phase 0 (setup and spikes)

**Shipped**
- Repo layout, Makefile, Compose (Postgres 17), buf/sqlc/golangci-lint config, CI.
- Spike B (`spikes/coroutine`): workflow code paused at `Future.Get` and resumed
  by a dispatcher via two unbuffered channels. Futures resume in code order
  regardless of resolution order; eviction unwinds a blocked workflow (defers
  run, goroutine exits, goleak clean); workflow panics are captured.
- Spike A (`spikes/skiplocked`): 20 goroutines claim-and-delete 10,000 rows
  with `FOR UPDATE SKIP LOCKED`; test asserts every row claimed exactly once,
  plus lock-skip and rollback-release behaviour.
- ADR-001 (Postgres is the only store), ADR-002 (replay-based execution).

**Numbers**
- Spike A: 10,000 rows, 20 workers (all got work) → 508 ms, **19,691 claims/s** (laptop, Testcontainers postgres:17, -race build; not a benchmark).

**Why SKIP LOCKED never hands one row to two transactions:** the claim's
`SELECT ... FOR UPDATE` takes a row lock before returning the row, and a second
transaction reaching a locked row skips it instead of waiting, so it can only
ever return a row it has locked itself. Because the delete happens in the same
transaction, the row disappears for everyone at commit — or, if the claimer
crashes, the rollback releases the lock and the row is claimable again.

## 2026-11-19 — Phase 1 (foundations)

**Shipped**
- Protos (`common`, `history`, `command`, `service`): the full event and command
  set is defined up front so later phases add behaviour, not field numbers.
  `buf lint` clean; `make gen-check` in CI fails on stale generated code.
- Migration `0001_init.sql`: all nine tables, `one_open_run` partial unique
  index, aggressive autovacuum on `tasks`/`timer_tasks`, working Down.
- `persistence`: `WithTx` (READ COMMITTED, retries 40001/40P01 up to 5× with
  jittered backoff; connection failures and commit-unknown → `ErrUnavailable`),
  `SaveMutation` (execution + events via COPY + tasks + timers + NOTIFY, all in
  the caller's transaction), sqlc rows converted to `state` types at the
  boundary (no `pgtype` leaks). Migrations run under a goose Postgres session
  advisory lock.
- `state`: pure `StartWorkflow` returning a `Mutation`; event IDs assigned by a
  builder from the locked row's `next_event_id`.
- History engine: Start (dedup by `start_request_id`, including the race where
  two retries of one request insert concurrently), Describe, paged GetHistory.
- Frontend: validation (IDs 1–255 bytes UTF-8, 256 KB per payload, timeouts),
  domain errors → Connect codes, opaque page tokens, request logging.
- `dfserver`: `DF_*` env config, DB wait-with-backoff, migrations at startup,
  h2c + HTTP/1.1 on one port, `/healthz` + `/readyz`, graceful SIGTERM.
- `dfctl start | describe | history` (table and `--json`; JSON payloads shown
  as JSON).

**Done-when, verified by hand and by `cmd/dfctl` test**
`dfctl start --type PaymentWorkflow --id order-1 --queue payments` then
`dfctl history order-1` prints 1 WorkflowExecutionStarted, 2 WorkflowTaskScheduled.

**Deviations from the plan (on purpose)**
- Durations stored as `BIGINT` milliseconds, not `INTERVAL`; retry policy as
  protobuf bytes, not JSONB — simpler, lossless conversion at the Go boundary.
- `CreateExecution` folded into `SaveMutation` (`Mutation.CreateExecution`), so
  there is exactly one write path.
- Event timestamps and deadlines use the database clock (`now()` read inside
  the transaction), never the server clock.
- `ClaimTask` / `LoadDueTimers` join the `Tx` interface in Phases 2/3 when they
  have callers; `SaveMutation` rejects activity/timer/buffered parts until then
  instead of silently dropping them.

**Broke / learned**
- Protobuf refuses to marshal invalid UTF-8 in `string` fields, so that case
  can't even reach the server over the binary protocol (the check stays for JSON).
- `pkill -f` matching your own shell command is a fun way to kill your shell.

**How DurableFlow makes StartWorkflow idempotent:** the client sends a
request ID; inside the start transaction the engine first looks for a run with
that request ID and returns it if found. If two retries race, both miss, both
insert, and the `one_open_run` unique index lets exactly one commit; the loser
gets 23505, re-reads by request ID in a fresh transaction, and returns the
winner's run instead of an error. A *different* request ID for an open
workflow ID is a genuine conflict and returns ALREADY_EXISTS.

## 2026-11-19 — Phase 2a (replay SDK against an in-memory fake)

**Shipped**
- `sdk/internal/core`: coroutine (from Spike B, plus a fix: a workflow that
  blocks again inside a `defer` during eviction would have leaked its
  goroutine), per-run state machine, `ExecuteActivity` with a per-run sequence
  counter, futures, registry with signature validation, error ↔ Failure
  conversion, and the replayer.
- Replayer: history split at decision points (a WorkflowTaskStarted followed
  by WorkflowTaskCompleted, or the last event); timed-out/failed workflow
  tasks are skipped; inputs applied strictly in history order; commands
  checked against recorded command events by type + ID; the coroutine is
  always evicted before returning.
- Public API: `sdk/workflow`, `sdk/activity`, `sdk/converter` (JSON),
  `sdk/worker.Replayer` (replay histories from code or `dfctl history --json`).
- `sdk/testsuite`: in-memory fake server writing server-shaped history, full
  replay every task, activities inline with retry policy, three delivery
  orders (in order, reversed, one at a time).
- `test/replay_golden`: 5 golden histories (sequential, parallel ×2 delivery
  orders, saga-style compensation, retries) replayed in CI and checked to be
  exactly what the SDK records today.

**Tests that matter**
- Every prefix of a real history replays to exactly the commands recorded
  for that task, under all three delivery orders.
- Reordered, renamed, removed and inserted steps are all caught as
  NonDeterminismError with the offending event ID; a benign edit still replays.
- Parallel activities: same result whatever order completions arrive in.
- Retries add no history events: one ActivityTaskStarted with the final
  attempt and the last failure.

**Broke / learned**
- `fmt.Errorf("...: %w", err)` in a workflow became an outer ApplicationError
  of type `*fmt.wrapError`, so `errors.As` matched it instead of the real
  `CardDeclined` cause. Added `Failure.generic`: plain Go errors now decode as
  transparent wrappers.
- Closures are named `Foo.func7.6` by the runtime, so "starts with func" was
  not enough to detect anonymous functions.

**How replay catches a non-deterministic deploy:** every workflow API call
takes the next per-run sequence number and emits a command. When a worker
replays a history, after each recorded WorkflowTaskCompleted it compares the
commands the code just produced with the command events the server stored,
one for one, by type and ID. Reordering two activities changes which type
gets ID "1"; deleting one makes the code complete early while history still
has a scheduled activity. Either way the task fails with NonDeterminismError
and the run simply waits — nothing in history is changed.

## 2026-11-19 — Phases 2b, 2c, 3, 4 (dispatch, worker, timeouts, timers, signals, sagas)

**Shipped**
- Server state machine for everything through Phase 4, pure and table-tested:
  workflow tasks (start/complete/fail/timeout with backoff), all commands,
  activity claim/complete/fail/cancel, retries, every timer kind, signals,
  cancel requests, terminate. Inputs that arrive while a workflow task is in
  flight are buffered and flushed after the command events; a close command
  with unseen inputs is rejected (UnhandledCommand) so the workflow re-runs
  with them.
- Persistence: children locked after the execution row (lock order), full
  SaveMutation, SKIP LOCKED claim inside the caller's transaction, fenced
  one-statement heartbeat, request dedup, due-timer load and claim.
- Matching: long polls woken by LISTEN/NOTIFY on a dedicated connection,
  1-s re-check, stale tasks dropped in the claim transaction.
- Timer engine: advisory-lock leader on a dedicated connection, per-shard
  min-heap over a 5-s window, firer pool, NOTIFY wake-ups, lazy invalidation;
  the fire transaction consumes the timer row only if it is still due by
  Postgres now().
- HMAC-SHA256 task tokens with key IDs (rotation), attempt fencing.
- SDK: client, worker (pollers + slots, heartbeat batcher at 0.8×timeout,
  cancellation via heartbeat), timers/Sleep, signal channels, deterministic
  Selector, WithCancel, NewDisconnectedContext, Saga (LIFO compensations).
- FakePay with idempotency keys, 409 on mismatch, decline card, and faults
  (latency, errors, drop-after-commit, hang-after-commit).
- Examples: payment_saga (pivot rule: roll back before the charge, roll
  forward after it, refund+release on user cancel) and loan_approval.
- `dfctl signal | cancel | terminate`; Dockerfile + Compose (workers on the
  app network only, so they cannot reach Postgres).

**Numbers (laptop, -race build, Testcontainers Postgres)**
- Matching: 1,000 tasks to 20 pollers, each exactly once, in ~0.4 s.
  Wake-up after insert: 8 ms with NOTIFY, ~0.7 s on the 1-s re-check alone.
- **kill -9 mid-charge → exactly one charge.** ChargeCard completed on
  attempt 2 this long after the kill: 2.0 s at heartbeat timeout 1 s, 5.1 s at
  3 s (≈ heartbeat timeout + ~1 s backoff + poll). 10 s not measured yet.
- Durable timer during a 4-s server outage fired 2.1 s late on restart — late,
  not lost.

**Broke / learned**
- `errors.Join` hides causes from `errors.Unwrap`; the saga's joined error
  lost `CardDeclined` until ToFailure followed multi-error unwrapping.
- A FakePay "hang after commit" that ignored client disconnects made
  `httptest.Server.Close` wait the full hang: 60 s per test.
- Two SQL statements in one prepared `Exec` → SQLSTATE 42601.
- Known simplification: every workflow-task retry writes its
  Scheduled/Started/Failed events (with backoff up to 1 min) instead of
  Temporal-style transient tasks. Revisit if a bad deploy bloats history.

**How DurableFlow recovers when a worker dies mid-charge:** the claim set the
activity to STARTED at attempt 1 and armed a heartbeat timer. FakePay
committed the charge under key `order-1042/2`; then the worker was killed.
No heartbeats arrive, so the timer fires, finds attempt 1 still current and
silent, and — in one transaction — bumps the attempt to 2 and queues a task
row visible after the backoff; no history event is written. Worker 2 claims
attempt 2 and calls FakePay with the same key, which returns the stored
charge. If worker 1 had only been paused, its late reply would carry the
attempt-1 token and be rejected as stale.

## 2026-11-20 — Phase 5 (chaos suite and invariant checker)

**Built**
- `internal/failpoint`: `Inject(name)` is empty in normal builds; with
  `-tags chaos` and `DF_FAILPOINTS` it `os.Exit(137)`s with a probability per
  hit. Sites: after a task claim commits (`after_claim_commit`), after a worker
  completion commits (`after_complete_commit`), after a timer fire commits
  (`after_timer_fire`), and between history and task writes inside a
  transaction (`mid_tx`).
- `dfbench load` (open-loop starts at a fixed rate: payments with 10 % declined
  cards, loans approved/rejected by signal or timed out by a durable timer;
  starts and signals reuse request IDs across retries) and `dfbench verify`
  (the six invariants, a pass/fail table and JSON).
- `test/chaos`: a separate Compose project with Toxiproxy on
  server→Postgres and worker→server; SIGKILLs a random worker or dfserver
  (~every 15 s, Poisson), pauses Postgres 10 s (~every 3 min), injects
  latency 100–500 ms and connection resets, plus dfserver's own failpoints.
  Then it heals the stack (failpoints off), waits for every run to close (≤ 4
  min grace) and verifies. One runner per stack (flock).
- `TestVerifyPassesThenCatchesEachViolation`: a real load passes, then six
  hand-made corruptions (gap, stuck run, missing start, refunded completed
  payment, early timer, foreign activity type, duplicate completion) are each
  caught by the right invariant. A checker that cannot fail proves nothing.

**Found by building the chaos suite (regression test first, then fix)**
- *A payment could fail while keeping the customer's money.* If every
  ChargeCard attempt commits at FakePay but loses its reply, the five retries
  run out and the saga released inventory but never refunded. Reproduced
  deterministically (`drop_after_commit` on every reply) in
  `TestChargeInDoubtIsRefunded`. Fix: the charge's idempotency key is fixed
  before the first attempt (`<workflow>/charge`) and a `RefundCharge(key)`
  compensation, registered *before* the charge, looks the charge up by key and
  refunds it if it exists (a no-op for a declined card).
- A per-hit failpoint on `after_timer_fire` at 0.002 turned into a crash loop:
  after each crash the new owner fires the whole overdue backlog, so crashes
  breed crashes. Rates are now 0.0005 everywhere; the system must make
  progress for the run to mean anything.
- Failpoints stayed armed during the grace period, so dfserver kept crashing
  itself while draining. Healing now recreates it with failpoints off.

**Process mistakes (mine), and what changed**
- An interrupted runner (`go run` parent killed, compiled child orphaned)
  kept starting workflows and killing containers inside the *next* run's
  stack: that run saw ~7 wf/s and doubled chaos. Even so every safety
  invariant held, and after the backlog drained all six passed on 3,576
  workflows. Added the runner lock.
- The laptop suspended once and later shut down on battery mid-run. Gate runs
  now run under `systemd-inhibit`; they also need mains power.

**Numbers so far (laptop, 12 cores, Docker, not -race)**
- 3-min run at 5 wf/s: 900/900 workflows, all six invariants pass, under 12
  kills, 2 Postgres pauses, 6 network faults and 25 failpoint crashes.
- Under the full fault mix the stack sustains ~2.8 wf/s (≈17 workflow
  tasks/s): each transaction makes several Postgres round trips through
  Toxiproxy, latency toxics are active ~40 % of the time, and the server
  restarts every ~20 s. Offered load for the gate is therefore 2 wf/s; chaos
  intensity is unchanged.
- Without chaos a 5,000-workflow backlog drained in ~4 min.
- **Gate attempt on the MVP snapshot (images frozen at the start):** all
  three 30-min runs passed all six invariants — 3,595, 3,052 and 1,657
  workflows; 0 lost, 0 duplicate charges, 0 early timers, every history
  replayed. But it is not a clean gate. In runs 2 and 3 the runner sent
  SIGKILL at the instant dfserver was exiting at a failpoint; the kill failed
  ("zombie"), Docker then treated dfserver as manually stopped and skipped its
  restart policy, and the runner only restarted targets after a *successful*
  kill. dfserver stayed down 6 min (run 2) and 18 min (run 3), so run 3 had
  only ~12 min of active chaos. The system came through intact — timers due in
  the outage fired up to 18 min late, none was lost — but that is not the
  30-min chaos the gate asks for. Fixed: the runner restarts the target
  whatever the kill returned, and dfserver runs with `init: true` so it is
  never PID 1. Also fixed: restart counts are read before healing (healing
  recreates dfserver and reset Docker's counter to 0).
- **Gate on the final code (fixed runner): in progress** — results go here.

## 2026-11-20 — Phase 6, week 1 (observability)

- OpenTelemetry: `otelconnect` on server and client (long polls excluded);
  spans for every history transaction (`history.<op>`), every workflow task
  and every activity attempt. The start's `traceparent` is stored on the
  execution row (migration 0003) and sent with every task, so the worker's
  spans and the server's timer-fire spans (which no RPC caused) join the
  run's trace. Verified on a real kill-mid-charge run in Jaeger: one trace
  across the starter, dfserver and both worker processes — attempt 1, the
  timeouts, attempt 3 on the restarted worker, the durable timer, the
  invoice. (Attempt 2's span is missing: its worker was SIGKILLed before
  exporting. That is the honest picture of a crash.)
- Metrics (Prometheus via the OTel exporter): dispatch latency, poll wait,
  timer lateness, update-transaction duration, transitions, workflow-task and
  activity-attempt outcomes, ready-task backlog (0 for drained queues, not
  "no data"), SDK replay time and sticky-cache hits.
- `make up-obs`: Jaeger, Prometheus, Grafana (5 dashboards generated by
  `deploy/grafana/gen_dashboards.py`), postgres-exporter, image renderer.
- Benchmarks (week 2) wait for the chaos gate to finish and for mains power:
  numbers from a CPU-contended laptop on battery would be fiction.

## 2026-11-20 — Phase 7 (scale-out, versioning, sticky cache)

**Versioning.** `workflow.GetVersion(ctx, changeID, min, max)` records a
`Version/<changeID>` marker on new runs and returns `DefaultVersion` when
replaying a task that ran before the change. Markers are written *after*
their task's WorkflowTaskCompleted, so the replayer pre-scans history for
them. Golden test: the old `sequential.json` replays against the new code
(old path); the new history replays (new path); an unguarded insert and a
rollback to old code are both caught as non-determinism; deleting the old
branch too early fails the task loudly (`WorkflowPanic`, the run waits)
instead of diverging.

**Sticky cache.** Workers keep up to 1,000 runs' workflow state alive between
tasks (LRU). The next task continues the cached execution only if the history
extends exactly what was replayed *and* the next event is the
WorkflowTaskCompleted of the task we answered (if our task timed out, our
commands were discarded); our last commands are then re-matched against the
recorded command events. Anything else is a miss → full replay; even an
error on the cached path falls back to full replay, so the cache can cost time
but never change an outcome. Entries are taken out while in use, so two tasks
for one run never share state.
- Differential test: every golden history, every task — cached commands equal
  full-replay commands; also on a 500-activity run (501 tasks).
- Two workers sharing one long run (`TestLongHistoryTwoWorkersStickyCache`):
  cached executions catch up on the other worker's decisions; result and
  history identical with the cache on and off.

**Replay cost** (draft: measured while the chaos gate ran; re-measure clean):

![replay cost](docs/img/replay-cost.png)

| Activities | Events | One full replay | All tasks, no cache | All tasks, cache | |
|---:|---:|---:|---:|---:|---:|
| 100 | 605 | 0.43 ms | 35 ms | 0.8 ms | 45× |
| 500 | 3,005 | 2.4 ms | 803 ms | 4.9 ms | 164× |
| 1,600 | 9,605 | 6.6 ms | 6.8 s | 13.5 ms | 502× |

Full replay is ~0.7 µs/event (linear); without a cache a run's total replay
work is quadratic. Honest caveat: end to end through the server, a 120-activity
run took the same wall time with and without the cache (8.9 s) — each task is
bound by Postgres commit round trips, not replay CPU. The cache matters for
long histories and busy workers, not for short runs.

**Scale-out.** `deploy/docker-compose.scale.yml`: two dfserver replicas behind
Envoy (h2c upstreams, `/readyz` health checks every 1 s, route timeout 90 s >
the 60 s long poll and the SDK's 70 s, retries on connect failure/reset —
safe because every RPC is idempotent). Killing the timer-owning replica with
20 payments waiting on durable timers: the other replica took the advisory
lock and all 20 completed with exactly one charge each. Failover is bounded by
the 2 s lock retry (measured 0.04 s when the retry was imminent).
`TestTimerOwnerFailover` checks it in CI. The chaos runner takes
`--replicas 2` (Envoy in the chaos stack, replica kills); that run is next,
after the gate.

**Open finding.** Once, during heavy CPU starvation right after both replicas
started, the second replica acquired timer ownership ~3.5 s before the first
was killed, and the first never logged losing it. Not reproduced since (40 s
watches after simultaneous restarts, failovers). It cannot break correctness —
every fire claims its timer row inside the transaction that applies it, so a
timer fired by two owners applies once — but it is exactly why the plan's
stretch item exists: per-shard leases with `range_id` fencing make a stale
owner's writes fail instead of relying on one lock holder.

**Not done:** the 16-shard `shard_leases` stretch (cut list #2).
