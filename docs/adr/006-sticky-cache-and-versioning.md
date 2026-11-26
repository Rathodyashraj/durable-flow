# ADR-006: Sticky cache that can only save time; versioning by markers

- **Status:** Accepted
- **Date:** 2026-11-20

## Context

Replay makes every workflow task re-run the workflow from the first event: a
run with N steps costs O(N²) worker CPU in total. And because replay must
reproduce history, workflow code cannot simply change while runs are in
flight.

## Decision

**Sticky cache.** A worker keeps up to 1,000 runs' paused workflow state
(LRU). It continues a cached run only when the new history extends exactly what
it replayed *and* the next event is the `WorkflowTaskCompleted` of the task it
answered; its last commands are re-matched against the recorded command
events. Anything else — a timeout, a gap, an error on the cached path — falls
back to a full replay. The server is unchanged and still sends full history.

**Versioning.** `GetVersion(ctx, changeID, min, max)` records a
`Version/<changeID>` marker the first time a new run passes a change point;
replays of tasks that ran before the change find no marker and get
`DefaultVersion`. Markers are pre-scanned from history because each is written
after its task completes.

## Alternatives

- **Server-side sticky queues** (send only new events to the worker that has
  the run): saves bandwidth too, but needs per-worker queues and failover
  logic in matching.
- **Workflow-type versioning** (new type name per change): simple, but every
  in-flight run must finish on the old type.

## Consequences

- Measured: 1,600-activity run, 6.8 s of replay CPU without the cache, 13.5 ms
  with it. Short runs see no difference end to end (commit latency dominates).
- A differential test checks cached and full replay give identical commands on
  every task of every golden history.
- Old branches behind `GetVersion` can be deleted once no run needs them;
  deleting too early fails the task loudly rather than diverging.
