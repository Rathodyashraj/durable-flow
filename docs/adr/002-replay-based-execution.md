# ADR-002: Replay-based workflow execution

- **Status:** Accepted
- **Date:** 2026-11-16

## Context

Workflows may run for seconds or for days, and the worker process running
one can die at any moment. We need to resume a workflow exactly where it
stopped, on any worker, without re-running steps that already completed —
while letting developers write ordinary sequential Go code rather than an
explicit state machine.

## Decision

Workflow progress is reconstructed by **deterministic replay of the event
history**:

- The server stores an append-only history per run. It never interprets
  workflow logic or payloads; history is the entire server–SDK contract.
- On each workflow task the SDK re-executes the workflow function from the
  start, feeding it recorded results (activity completions, timer fires,
  signals) from history instead of performing them again. When the code
  reaches a point history has no answer for, it emits new *commands*
  (schedule activity, start timer, complete workflow) and yields.
- Workflow code runs on a goroutine that is paused and resumed through a
  coroutine hand-off (two unbuffered channels), so only one goroutine runs at
  a time and the state machine needs no locks. Paused workflows are unwound
  with a sentinel panic on eviction so their goroutines never leak (proven in
  `spikes/coroutine`).
- Every workflow API call takes the next value of a per-run sequence counter;
  during replay the produced commands are compared (type + sequence ID) with
  the recorded ones, and any mismatch raises a `NonDeterminismError`, which
  fails the workflow task safely instead of corrupting the run.
- Workflow code must therefore be deterministic: `workflow.Now`,
  `workflow.Sleep`, `workflow.SideEffect`, and activities replace wall-clock
  time, real sleeps, randomness and I/O.

## Alternatives

- **Checkpointing the workflow's in-memory state.** Go can't serialise a
  goroutine's stack, so this would force developers into explicit state
  machines or a DSL.
- **Explicit state machines / DSL (e.g. Step Functions-style JSON).**
  Trivially resumable, but loses the "ordinary Go code" developer experience
  that is the point of the project.
- **Re-running steps with idempotency only.** Simpler, but every step would
  need to be idempotent and fast to re-execute, and branching decisions could
  change between runs.

## Consequences

- **Easier:** developers write plain Go; recovery after any crash is the same
  code path as normal execution (replay), so it is exercised constantly.
- **Harder:** the SDK is the hardest code in the project (Phase 2 gets three
  weeks). Determinism rules must be documented and enforced by tests.
- **Watch for:** replay cost growing with history length (mitigated later by
  a sticky cache and, beyond v1, continue-as-new); code changes to running
  workflows (handled by `GetVersion` markers and golden-history replay tests
  in CI); map iteration and other hidden non-determinism inside the SDK
  itself.
