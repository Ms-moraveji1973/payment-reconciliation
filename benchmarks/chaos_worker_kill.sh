#!/usr/bin/env bash
set -euo pipefail

# Chaos test: kill the Redis Streams worker mid-load and verify XCLAIM recovery
# with zero lost payments and zero double-credits.

COMPOSE_CMD="docker compose -f docker-compose.yml -f docker-compose.bench.yml"
HOST_URL="${BENCH_HOST_URL:-http://127.0.0.1:8000}"
USERS="${CHAOS_USERS:-25}"
SPAWN_RATE="${CHAOS_SPAWN_RATE:-10}"
DURATION="${CHAOS_DURATION:-45s}"
RESULTS_PREFIX="${CHAOS_CSV_PREFIX:-benchmarks/results/chaos}"

mkdir -p "$(dirname "$RESULTS_PREFIX")"

echo "[chaos] Resetting/verifying 400k baseline seed and flushing Redis..."
./venv/bin/python benchmarks/seed.py --reset --orders 400000
docker exec redis_caching_docker redis-cli FLUSHDB

echo "[chaos] Restarting app services for clean startup state..."
$COMPOSE_CMD up -d
$COMPOSE_CMD restart backend outbox-relay worker

echo "[chaos] Starting Locust EndToEndPaymentUser in background (${USERS} users, ${DURATION})..."
./venv/bin/locust -f benchmarks/locustfile.py EndToEndPaymentUser \
  --headless \
  -H "$HOST_URL" \
  -u "$USERS" \
  -r "$SPAWN_RATE" \
  -t "$DURATION" \
  --csv "$RESULTS_PREFIX" \
  --only-summary &
LOCUST_PID=$!

cleanup() {
  if kill -0 "$LOCUST_PID" 2>/dev/null; then
    kill "$LOCUST_PID" 2>/dev/null || true
  fi
}
trap cleanup EXIT

sleep 12
echo "[chaos] Pre-kill Redis stream telemetry:"
docker exec redis_caching_docker redis-cli XLEN pending_orders_queue
docker exec redis_caching_docker redis-cli XPENDING pending_orders_queue orders_processors

echo "[chaos] Killing payment_worker_docker (SIGKILL) mid-flight..."
docker kill payment_worker_docker

sleep 10
echo "[chaos] While worker is down (API + Outbox Relay stay active):"
docker exec redis_caching_docker redis-cli XLEN pending_orders_queue
docker exec redis_caching_docker redis-cli XPENDING pending_orders_queue orders_processors

echo "[chaos] Restarting worker container to trigger XCLAIM recovery..."
$COMPOSE_CMD start worker

wait "$LOCUST_PID"
echo "[chaos] Load finished. Waiting up to 25s for outbox + PEL recovery to drain..."
for i in $(seq 1 25); do
  OUTBOX_PENDING=$(docker exec postgres_docker psql -U "${POSTGRES_USER:-muhammad}" -d "${POSTGRES_DB:-payment}" -tAc \
    "SELECT COUNT(*) FROM outbox_order_event WHERE status IN ('PENDING', 'PROCESSING');")
  PEL_COUNT=$(docker exec redis_caching_docker redis-cli --raw XPENDING pending_orders_queue orders_processors | head -n 1 || echo "0")
  echo "[chaos] Drain check ${i}/25 -> outbox_pending=${OUTBOX_PENDING}, redis_pel=${PEL_COUNT}"
  if [[ "$OUTBOX_PENDING" == "0" && "$PEL_COUNT" == "0" ]]; then
    break
  fi
  sleep 1
done

echo "[chaos] Recent worker recovery logs:"
docker logs payment_worker_docker --tail 25 | grep -E "Claimed|starting|processed|Duplicate" || true

if [[ -f "benchmarks/audit.py" ]]; then
  echo "[chaos] Running post-load financial integrity audit..."
  ./venv/bin/python benchmarks/audit.py
else
  echo "[chaos] benchmarks/audit.py not created yet (Phase 4). Run audit after Phase 4."
fi
