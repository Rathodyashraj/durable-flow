# ADR-004: One timer owner per cluster, elected with an advisory lock

- **Status:** Accepted (v1); revisit with sharded leases
- **Date:** 2026-11-19

## Context

Durable timers (user timers, activity and workflow-task timeouts, run
timeouts) are rows in `timer_tasks`. Something has to load due rows and fire
them. With several dfserver replicas, which one?

## Decision

The replica holding `pg_try_advisory_lock(0x0df71e7)` owns all timers. The
lock is taken on a **dedicated** connection (a pooled connection could be
handed to another goroutine or returned to the pool, silently moving or
releasing a session lock). The owner pings the connection every 2 s and stops
firing if the ping fails; when it dies, Postgres drops the session and the lock,
and another replica takes it on its next 2-s try.

Correctness does not depend on there being exactly one owner. Every fire is an
ordinary history transaction that first claims (deletes) its `timer_tasks` row
where `fire_at <= now()`; a timer fired by two owners applies once. Timers that
no longer match their activity attempt are invalidated lazily when they fire.

## Alternatives

- **Every replica fires everything** (with the claim as the only guard):
  correct, but N× the reads and contention.
- **Shard leases with fencing** (`shard_leases.range_id`, every timer
  transaction updates the lease row `WHERE range_id = $r`): scales timer firing
  across replicas and makes a stale owner's writes fail. More moving parts;
  planned as the next step.
- **External coordinator** (etcd, ZooKeeper): another system to run.

## Consequences

- Failover takes at most ~2 s plus loading the overdue backlog; timers are
  late, never lost (a timer due during a 4-s outage fired 2.1 s late).
- One owner caps timer throughput at what one process can fire.
- Observed once under heavy CPU starvation: a second replica acquired the lock
  while the first had not noticed losing it (~3.5 s overlap). Harmless because
  of the claim, but it is the reason fenced shard leases are the next step.
