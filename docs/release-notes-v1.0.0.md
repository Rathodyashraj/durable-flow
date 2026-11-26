# DurableFlow v1.0.0

First release: a durable workflow engine in Go on PostgreSQL.

## Highlights

- Workflows as Go functions: activities (sequential and parallel), durable
  `Sleep` and timers, signals with a deterministic `Selector`, cancellation
  scopes, disconnected contexts, saga compensation, `GetVersion`.
- Activities: attempt-fenced leases, heartbeat / start-to-close /
  schedule-to-close timeouts, jittered exponential retries, cancellation via
  heartbeat.
- One Postgres transaction per state change (history, state, tasks, timers).
- Two or more stateless server replicas behind Envoy; timer ownership fails
  over via an advisory lock.
- Worker sticky cache (identical results, up to 500× less replay CPU on long
  histories).
- OpenTelemetry traces that follow a workflow across worker crashes;
  Prometheus metrics; Grafana dashboards.
- Web UI: runs, history timeline, pending activities, signal / cancel /
  terminate. `dfctl` for the same from a terminal.
- Chaos suite (`make chaos`) with a six-invariant checker.

## Upgrading

New installation; migrations 0001–0004 apply automatically at server start
(`DF_MIGRATE=true`, under an advisory lock).

## Known limitations

- One timer owner per cluster (fenced shard leases are planned).
- Workflow-task retries write their events to history (no transient tasks).
- The default task-token key is for development; set `DF_TOKEN_KEYS`.
