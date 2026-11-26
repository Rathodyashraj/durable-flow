#!/usr/bin/env bash
# Reproducible benchmark: open-loop dfbench sweeps against the Compose stack
# (non-race images), one configuration change at a time, each on a fresh
# database. Results: docs/benchmarks/<date>/*.csv plus hardware.txt.
#
#   scripts/bench.sh                 # everything (~35 min)
#   STEP=2m RATES=10,25,50,100 scripts/bench.sh baseline
set -euo pipefail
cd "$(dirname "$0")/.."

STEP=${STEP:-1m}
DRAIN=${DRAIN:-1m}
RATES=${RATES:-10,25,50,100,200}
OUT=${OUT:-docs/benchmarks/$(date +%Y-%m-%d)}
COMPOSE="docker compose -f deploy/docker-compose.yml"
mkdir -p "$OUT"

hardware() {
  {
    echo "date: $(date -Is)"
    echo "cpu: $(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2 | xargs) ($(nproc) threads)"
    echo "memory: $(free -h | awk '/Mem:/ {print $2}')"
    echo "kernel: $(uname -r)"
    echo "power: $(cat /sys/class/power_supply/A*/online 2>/dev/null | head -1 | sed 's/1/mains/;s/0/battery/') ($(powerprofilesctl get 2>/dev/null || echo unknown) profile)"
    echo "disk: $(df -h /var/lib/docker 2>/dev/null | awk 'NR==2 {print $1}')"
    echo "docker: $(docker version --format '{{.Server.Version}}')"
    echo "postgres: postgres:17 defaults (shared_buffers 128MB), one container"
    echo "go: $(go version | cut -d' ' -f3)"
  } > "$OUT/hardware.txt"
  cat "$OUT/hardware.txt"
}

# fresh <worker replicas> [extra env...]: a clean stack with that configuration
# (EXTRA_COMPOSE adds "-f file" overrides).
fresh() {
  local workers=$1; shift
  $COMPOSE down -v >/dev/null 2>&1 || true
  env "$@" $COMPOSE ${EXTRA_COMPOSE:-} up -d --build --scale worker="$workers" >/dev/null
  until curl -sf localhost:7233/readyz >/dev/null; do sleep 1; done
  sleep 3
}

sweep() { # sweep <name> [dfbench flags...]
  local name=$1; shift
  echo "== $name"
  go run ./cmd/dfbench sweep --step "$STEP" --drain "$DRAIN" --out "$OUT/$name.csv" "$@"
}

what=${1:-all}
hardware
if [[ $what == all || $what == baseline ]]; then
  fresh 2
  sweep baseline --rates "$RATES"
fi
if [[ $what == all || $what == pollers ]]; then
  fresh 2 WORKFLOW_POLLERS=8 ACTIVITY_POLLERS=16
  sweep pollers-8-16 --rates "$RATES"
fi
if [[ $what == all || $what == async-commit ]]; then
  # Measured to explain why we do NOT use it (see the override file).
  EXTRA_COMPOSE="-f deploy/docker-compose.bench-async-commit.yml" fresh 2 WORKFLOW_POLLERS=8 ACTIVITY_POLLERS=16
  sweep async-commit --rates "$RATES"
fi
if [[ $what == all || $what == workers ]]; then
  for n in 1 2 4; do
    fresh "$n" WORKFLOW_POLLERS=8 ACTIVITY_POLLERS=16
    sweep "workers-$n" --rates "${WORKER_RATE:-50}"
  done
fi
$COMPOSE down -v >/dev/null 2>&1 || true
echo "results in $OUT"
