# ADR-001: PostgreSQL is the only store

- **Status:** Accepted
- **Date:** 2026-11-16

## Context

A durable workflow engine has to keep several kinds of state consistent with
each other: the append-only event history of every run, the run's mutable
state (pending activities, timers, workflow-task status), the queue of tasks
waiting for workers, and every deadline that must eventually fire.

If these live in different systems — say history in a database and tasks in
Kafka or Redis — every state change becomes a *dual write*. A crash between
the two writes leaves an event with no task to advance it (a run that hangs
forever) or a task with no event (work that happens but isn't recorded).
Fixing that needs an outbox, a reconciler, or distributed transactions, each
of which is a project of its own.

## Decision

PostgreSQL is the single source of truth for history, mutable state, task
queues, timers and request deduplication. Every state change — append events,
update mutable state, insert follow-up tasks and timer rows — commits in **one
Postgres transaction**.

- Task queues are tables claimed with `SELECT ... FOR UPDATE SKIP LOCKED`.
- Long-poll wake-ups use `LISTEN/NOTIFY` as a latency hint only; pollers also
  re-check every second, so a lost notification costs at most ~1 s.
- Timers are rows in `timer_tasks`; the server keeps only a short in-memory
  window and Postgres `now()` is the only clock deadlines are compared against.
- Servers hold no state Postgres cannot rebuild, so any replica can be killed
  at any instant.

## Alternatives

- **Kafka for task queues.** High throughput, but reintroduces the dual write
  and adds a cluster to operate. Partition-level ordering doesn't map cleanly
  onto per-queue competing consumers.
- **Redis for queues/timers.** Fast, but durability depends on AOF settings,
  and it is still a second system to keep consistent with history.
- **Cassandra/other wide-column store (as Temporal supports).** Scales
  further, but lacks the multi-row transactions this design leans on, forcing
  more complex conditional-write protocols.

## Consequences

- **Easier:** correctness. The one-transaction rule makes whole classes of
  inconsistency impossible rather than unlikely. Tests need only one
  dependency (Testcontainers Postgres).
- **Harder:** throughput has a ceiling set by Postgres commits/s (~18
  transactions per payment workflow). We will measure that ceiling honestly
  in Phase 6 instead of hiding it.
- **Watch for:** dead-tuple bloat on the high-churn `tasks` and `timer_tasks`
  tables (tune autovacuum), connection-pool sizing, and keeping LISTEN on a
  dedicated, non-pooled connection.
- The scaling path (more replicas → sharded timer ownership → multiple
  Postgres clusters) is documented in the architecture; v1 stays on one
  database.
