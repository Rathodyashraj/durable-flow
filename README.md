# DurableFlow

**Write a business process as a plain Go function; DurableFlow finishes it
exactly once, through worker crashes, server restarts and network faults.**
A Temporal-style durable workflow engine on Go and PostgreSQL — nothing else.

- **Chaos-tested:** 30-minute runs that SIGKILL workers and servers, pause
  Postgres and inject network faults pass six invariants — no lost workflow,
  no duplicate charge, no early timer, every history replays
  (GATE_RESULT).
- **`kill -9` a worker mid-payment → exactly one charge**; the next attempt
  starts 2.0 s later (1-s heartbeat timeout) and reuses the idempotency key.
- **Up to 500× less replay CPU** on long histories with the worker's sticky
  cache, verified identical to full replay on every workflow task.

![A payment's history in the DurableFlow UI: the charge's first worker was killed; attempt 2 ran elsewhere; the durable timer fired late during a server outage](docs/img/ui-run.png)

## Quickstart

Needs Docker and Go 1.27+.

```bash
git clone https://github.com/Rathodyashraj/durable-flow && cd durable-flow
make up                                                      # Postgres, dfserver, FakePay, a worker, the UI
go run ./examples/payment_saga/starter --id order-1 --wait 5s # reserve → charge → wait 5 s → invoice
go run ./cmd/dfctl history order-1                           # or open http://localhost:8080
curl -s localhost:8090/charges                               # FakePay's ledger: one charge
```

The four-minute demo (two servers behind Envoy, a worker killed mid-charge,
both servers killed during a durable sleep, a cancelled order) runs itself:

```bash
scripts/demo.sh
```

## More to try

Kill the worker in the middle of a charge and watch it recover:

```bash
curl -s -XPOST localhost:8090/admin/faults -d '{"hang_after_commit_ms":60000}'
go run ./examples/payment_saga/starter --id order-2 --wait 1s --async
docker compose -f deploy/docker-compose.yml kill -s KILL worker     # charge committed, reply never sent
curl -s -XPOST localhost:8090/admin/faults -d '{}'
docker compose -f deploy/docker-compose.yml start worker            # attempt 2 reuses the idempotency key
go run ./cmd/dfctl describe order-2 && curl -s 'localhost:8090/charges?key=order-2/charge'
```

Signals, timers and cancellation (loan approval):

```bash
go run ./examples/loan_approval/worker &
go run ./cmd/dfctl start --type LoanWorkflow --id loan-1 --queue loans \
  --input '{"id":"loan-1","applicant":"Ada","wait_for":60000000000}'
go run ./cmd/dfctl signal loan-1 manager_approval --input '{"approved":true,"by":"grace"}'
go run ./cmd/dfctl cancel order-3      # a payment in its wait: refund + release, closes CANCELED
```

The API answers HTTP/JSON too:

```bash
curl -s -H 'Content-Type: application/json' \
  -d '{"execution":{"workflowId":"order-1"}}' \
  localhost:7233/durableflow.v1.WorkflowService/GetWorkflowExecutionHistory
```

## Chaos testing

`make chaos` proves the guarantees under failure instead of claiming them. It
starts a separate Compose project (`deploy/docker-compose.chaos.yml`, ports
25432/27233/28090/28474, so it can run next to the dev stack) and then for
30 minutes:

- runs open-loop load from `dfbench`: payments (10 % declined cards) and loan
  approvals (approved / rejected by signal, or timed out by a durable timer);
- `SIGKILL`s a random payment worker, the loan worker or `dfserver` about
  every 15 s, and starts it again 0–5 s later;
- pauses Postgres for 10 s about every 3 minutes;
- injects Toxiproxy latency (100–500 ms) and connection resets on the
  server→Postgres and worker→server links;
- crashes `dfserver` from inside, at failpoints compiled in with
  `-tags chaos`: right after a task claim commits, after a completion
  commits, after a timer fires, and in the middle of a transaction.

Then it stops the chaos, waits for every run to close (up to a 4-minute
grace period), and checks six invariants:

| # | Invariant |
|---|---|
| 1 | No history gaps: event IDs are exactly 1..n in every run |
| 2 | Every acknowledged start exists, and nothing is still running after the grace period |
| 3 | FakePay: ≤ 1 charge per key and per payment; a completed payment holds exactly one charge; a payment that did not complete holds no money |
| 4 | No timer fires before its deadline (lateness p50/p99 reported) |
| 5 | Every closed history replays through the SDK without non-determinism |
| 6 | No activity has two outcome events |

```bash
make chaos-short                      # 3 minutes
make chaos                            # 30 minutes; report in chaos-results/<time>/report.json
go run ./test/chaos --help            # rates, durations, --toxics=false, --down
```

`dfbench` also works on its own against any stack:

```bash
go run ./cmd/dfbench load --rate 5 --duration 1m --prefix run1 --manifest run1.jsonl
go run ./cmd/dfbench verify --prefix run1 --manifest run1.jsonl --json run1-report.json
```

## Scale-out, versioning, sticky cache

```bash
# Two dfserver replicas behind Envoy; kill either one and work continues
docker compose -f deploy/docker-compose.yml -f deploy/docker-compose.scale.yml up -d --build
docker kill durableflow-dfserver-1          # the other replica takes over timers within ~2 s
```

Change workflow code while runs are in flight:

```go
if workflow.GetVersion(ctx, "add-fraud-check", workflow.DefaultVersion, 1) == 1 {
    // new step: new runs record version 1; old runs replay the old path
}
```

Workers keep recently used workflows in memory (`worker.Options.StickyCacheSize`,
default 1,000) and replay only new events when the history continues exactly
from the cached state; otherwise they replay in full. See
[DEVLOG](DEVLOG.md) for the replay-cost chart.

## Observability

`make up-obs` adds Jaeger (http://localhost:16686), Prometheus
(http://localhost:9092) and Grafana (http://localhost:3001, dashboards for the
server, matching, timers, Postgres and chaos runs). One trace follows a
workflow from its start through every workflow task, activity attempt and
timer, across worker crashes.

## Development

Requirements: Go (see `go.mod`), Docker with Compose v2.

```bash
make tools   # install pinned buf, protoc plugins, sqlc, goose, golangci-lint
make up      # start Postgres 17
make gen     # regenerate protobuf + sqlc code (commit the result)
make test    # go test -race ./...
make lint
```

Tests that need Postgres start a throwaway container via Testcontainers, or use
`DF_TEST_DB_URL` if set. Without Docker they are skipped locally; CI sets
`DF_REQUIRE_DOCKER=1` so they fail instead.

## Layout

| Path | Contents |
|---|---|
| `api/proto/` | Protobuf API (ConnectRPC: gRPC + HTTP/JSON) |
| `cmd/` | `dfserver`, `dfctl`, `fakepay`, `dfbench` |
| `internal/` | History, matching and timer engines; persistence; `bench` (load + invariants); `failpoint` |
| `sdk/` | Go SDK: client, worker, workflow, activity |
| `examples/` | `payment_saga` (saga + pivot rule), `loan_approval` (signals + timers) |
| `test/` | `e2e` (real server + worker + FakePay, incl. kill -9), `replay_golden`, `chaos` (runner) |
| `ui/` | Web UI (React + TypeScript): runs, history timeline, pending activities, actions |
| `deploy/` | Dockerfile, Compose (default, scale-out, chaos, observability), Envoy, Grafana |
| `scripts/` | `demo.sh` |
| `spikes/` | Throwaway Phase 0 experiments |
| `docs/adr/` | Architecture decision records |

## Documentation

- [Design](docs/design.md): guarantees, architecture, the one-transaction
  rule, replay, fencing, timers, failure matrix.
- [Architecture decisions](docs/adr/): Postgres only, replay, lazy
  `ActivityTaskStarted`, timer ownership, ConnectRPC, sticky cache and
  versioning.
- [DEVLOG](DEVLOG.md): what was built each phase, what broke, measured numbers.
- [Benchmarks](docs/benchmarks/).

## License

MIT
