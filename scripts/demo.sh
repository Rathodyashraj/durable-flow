#!/usr/bin/env bash
# DurableFlow demo (about 4 minutes): kill a worker mid-charge, kill both
# servers during a durable sleep, cancel an order. Run from the repo root.
#
#   scripts/demo.sh            # pauses between steps; press Enter to continue
#   DEMO_PAUSE=0 scripts/demo.sh
set -euo pipefail
cd "$(dirname "$0")/.."

COMPOSE="docker compose -f deploy/docker-compose.yml -f deploy/docker-compose.scale.yml"
DFCTL="go run ./cmd/dfctl"
FAKEPAY=http://localhost:8090
ORDER="order-$(date +%s)"

say()   { printf '\n\033[1m%s\033[0m\n' "$*"; }
pause() { if [ "${DEMO_PAUSE:-1}" != 0 ]; then read -r -p "  (Enter to continue) " _; fi; }
until_ok() { local t=$1; shift; for _ in $(seq 1 "$t"); do if "$@" >/dev/null 2>&1; then return 0; fi; sleep 1; done; return 1; }
charge_for() { curl -s "$FAKEPAY/charges?key=$1/charge"; }
status_of() { $DFCTL describe "$1" | awk '/^Status:/ {print $2}'; }

say "1. Two servers behind Envoy, two payment workers, Postgres, FakePay, the UI"
$COMPOSE --profile ui up -d --build --scale worker=2 >/dev/null
until_ok 120 curl -sf localhost:7233/readyz
echo "  UI: http://localhost:8080"
pause

say "2. Start a payment: reserve → charge → durable 30-s sleep → invoice"
curl -s -XPOST $FAKEPAY/admin/faults -d '{"hang_after_commit_ms":15000}' >/dev/null
go run ./examples/payment_saga/starter --id "$ORDER" --wait 30s --async
echo "  FakePay will commit the charge, then hang before replying."
until_ok 60 sh -c "curl -s '$FAKEPAY/charges?key=$ORDER/charge' | grep -q '\"id\"'"
echo "  Charge committed: $(charge_for "$ORDER")"
# The worker running ChargeCard: its identity is "pid@hostname", and a
# container's hostname is its ID.
HOST=$($DFCTL describe "$ORDER" --json | python3 -c 'import json,sys; d=json.load(sys.stdin); print([a for a in d.get("pendingActivities",[]) if a["activityType"]=="ChargeCard"][0]["lastWorkerIdentity"].split("@")[1])')
VICTIM=$(docker ps --filter "id=$HOST" --format '{{.Names}}')
say "3. kill -9 a worker while it waits for FakePay's reply ($VICTIM)"
docker kill -s KILL "$VICTIM" >/dev/null || true
curl -s -XPOST $FAKEPAY/admin/faults -d '{}' >/dev/null
echo "  No heartbeats arrive; after the 3-s heartbeat timeout the server retries"
echo "  ChargeCard on the other worker with the same idempotency key…"
until_ok 60 sh -c "$DFCTL history '$ORDER' | grep -q 'ActivityTaskCompleted.*ch_'"
$DFCTL history "$ORDER" | grep -E 'ActivityTaskStarted|ActivityTaskCompleted' | grep -E 'attempt=|ch_' | cut -c1-150
echo "  FakePay ledger for $ORDER: $(curl -s $FAKEPAY/charges | grep -o "\"idempotency_key\":\"$ORDER/charge\"" | wc -l) charge"
docker start "$VICTIM" >/dev/null
pause

say "4. The workflow is now in its durable 30-s sleep. Kill both servers for 45 s."
docker kill -s KILL durableflow-dfserver-1 durableflow-dfserver-2 >/dev/null
for i in 45 30 15; do echo "  servers down… ${i}s"; sleep 15; done
docker start durableflow-dfserver-1 durableflow-dfserver-2 >/dev/null
until_ok 60 curl -sf localhost:7233/readyz
until_ok 60 sh -c "[ \"\$($DFCTL describe '$ORDER' | awk '/^Status:/ {print \$2}')\" = COMPLETED ]"
echo "  $ORDER: $(status_of "$ORDER")"
$DFCTL history "$ORDER" | grep -E 'TimerStarted|TimerFired' | cut -c1-110
echo "  The timer fired late — the servers were down when it was due — but it fired."
pause

say "5. Start another order and cancel it during its sleep: compensations run in reverse"
ORDER2="$ORDER-cancel"
go run ./examples/payment_saga/starter --id "$ORDER2" --wait 5m --async
until_ok 60 sh -c "$DFCTL history '$ORDER2' | grep -q TimerStarted"
$DFCTL cancel "$ORDER2"
until_ok 60 sh -c "[ \"\$($DFCTL describe '$ORDER2' | awk '/^Status:/ {print \$2}')\" = CANCELED ]"
$DFCTL history "$ORDER2" | grep -E 'ActivityTaskScheduled' | grep -oE 'activityType=[A-Za-z]+' | tr '\n' ' '; echo
echo "  Charge for $ORDER2: $(charge_for "$ORDER2")"
pause

say "6. Summary"
echo "  $ORDER: $(status_of "$ORDER"), one charge, survived a worker kill and a 45-s outage of both servers."
echo "  $ORDER2: $(status_of "$ORDER2"), charge refunded, inventory released."
echo "  Open http://localhost:8080 for the timelines. Chaos results: make chaos."
