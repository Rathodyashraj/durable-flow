# ADR-003: ActivityTaskStarted is written lazily, with the outcome

- **Status:** Accepted
- **Date:** 2026-11-19

## Context

An activity can be attempted many times: a worker crashes, a heartbeat stops,
a call fails and is retried with backoff. If every attempt appended
`ActivityTaskStarted` (and every failure `ActivityTaskFailed`) to history, a
flaky dependency would grow history without bound, and every one of those
events would be replayed by workflow code that does not care about attempts —
it only waits for the final result.

## Decision

History records only what the workflow can observe: `ActivityTaskScheduled`
when the command is accepted, and **one** outcome (`Completed`, `Failed`,
`TimedOut` or `Canceled`) when the activity is finished for good. The final
attempt's `ActivityTaskStarted` (attempt number, worker identity, last
failure) is appended in the same transaction as that outcome.

Everything about attempts in between lives in the `activity_infos` row:
`(state, attempt)` is the lease, timers fence it, and a retry is a new task row
with a future `visible_at` — never a history event.

## Alternatives

- **Write every attempt to history** (simple, fully visible). Unbounded
  history growth and slower replay under exactly the conditions — a failing
  dependency — where you least want it.
- **Write Started eagerly but not failures.** Still one event per attempt.

## Consequences

- History length depends on the workflow's logic, not on infrastructure
  weather. The chaos verifier relies on it: an activity with two outcome events
  is a bug (invariant 6).
- Attempt progress is visible through `Describe` (pending activities: attempt,
  worker, last heartbeat, last failure) and the UI, not in history.
- A run's history alone cannot tell you how many attempts failed before the
  last one, only the final attempt number and the last failure.
