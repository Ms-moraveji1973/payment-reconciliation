# Load Testing & Financial Integrity Benchmarks

Reproducible Locust benchmarks, database seeding, and post-load invariant audits for the Payment Reconciliation Platform under explicit container resource caps.

---

## 1. Test Environment & Resource Budget

All benchmarks run against [`docker-compose.bench.yml`](../docker-compose.bench.yml) (layered on [`docker-compose.yml`](../docker-compose.yml)), capping the entire 6-service stack at **4.00 CPUs and 4,096 MiB RAM**:

| Service | CPU Limit | Memory Limit | Notes |
| :--- | :---: | :---: | :--- |
| `postgres` | `1.50` | `1536m` | Isolated `postgres_bench_data` volume |
| `backend` | `1.00` | `768m` | 1 Uvicorn worker; `pool_size=10`, `max_overflow=10` |
| `worker` | `0.50` | `512m` | Redis Streams consumer (`orders_processors`) |
| `redis` | `0.50` | `512m` | Lua amount probing + Redis Streams |
| `outbox-relay` | `0.25` | `512m` | Dedicated async relay (`batch_size=200`, `poll_interval=0.5s`) |
| `nginx` | `0.25` | `256m` | Reverse proxy (`limit_req` `10r/m`, `burst=5` on `/`) |

- **Target separation:** Locust targets `http://127.0.0.1:8000` directly to measure API, PostgreSQL, and Redis capacity without tripping Nginx's single-IP `10r/m` rate limit on port `80`.
- **Configuration:** `UNIQUE_AMOUNT_WINDOW=5000` (updated from the initial `500` default during bottleneck analysis).
- **Zero constraint relaxation:** All row locks (`SELECT ... FOR UPDATE`), partial unique indexes (`idx_pending_price`), composite constraints (`uq_sms_amount_inventory_date_time`), and `sms_transaction_id` uniqueness remained enabled in every run.

---

## 2. Database Seed Baseline

Populated via [`benchmarks/seed.py`](./seed.py) using chunked PostgreSQL `generate_series` followed by `VACUUM ANALYZE` (`26.14s` total):

| Table | Rows | Total Size | Heap | Indexes |
| :--- | :---: | :---: | :---: | :---: |
| `users` | `2,000` | `520 kB` | `296 kB` | `192 kB` |
| `orders` | `400,000` | `36 MB` | `23 MB` | `13 MB` |
| `payment_intent` | `400,000` | `76 MB` | `35 MB` | `41 MB` |
| `sms_transactions` | `300,000` | `70 MB` | `43 MB` | `27 MB` |
| `outbox_order_event` | `320,000` | `59 MB` | `52 MB` | `7056 kB` |

- `payment_intent` baseline distribution: `300,000 PAID`, `80,000 EXPIRED`, `20,000 FAILED`, `0 PENDING`.

---

## 3. Bottlenecks Identified & Fixes Applied

1. **Login-spike `QueuePool` exhaustion (`HTTP 500`):**
   - **Before:** `POST /users/login` held a PostgreSQL session open across CPU-bound `bcrypt` verification (`run_in_threadpool`), exhausting the 20-connection pool (`pool_size=10 + max_overflow=10`) under concurrent logins and causing `34.21%` login failures (`36` `TimeoutError` `500`s, `16` client timeouts) plus cascading `500`s on order and webhook endpoints.
   - **Fix:** Refactored `AuthService.login` into two short-lived Units of Work around `verify_password` using an in-memory `UserAuthDTO`. Eliminated `QueuePool` `500`s completely (`0%` failures across subsequent runs). Remaining CPU ceiling on `1.00 CPU` for `bcrypt(12)` is `~2.37 logins/s` (`100` simultaneous burst test inside container: `30` completed `200 OK` under `40s`, `70` client-side timeouts, `0` server `500`s).
2. **Async lazy-load crash on order lookup (`GET /orders/get-order/{id}`):**
   - **Before:** `127/127` (`100%`) `HTTP 500` (`MissingGreenlet`) when FastAPI serialized `OrderResponseSchema.payment_intent`.
   - **Fix:** Added `joinedload(Order.payment_intent)` to `get_order_service`, dropping errors to `0%` (`p50 = 22 ms` in E2E).
3. **Outbox relay throughput cap & bulk error update bug:**
   - **Before:** `APScheduler` in FastAPI `lifespan` ran once per minute (`limit_s=100`, ~`1.67 msg/s` max), `error_stmt` in `process_outbox_updates` lacked a `WHERE` clause, and `outbox_order_event` lacked a partial index for expired `PROCESSING` locks.
   - **Fix:** Moved relay to standalone `app.outbox_relay` (`batch_size=200`, `0.5s` poll with immediate backlog drain), added `MessageQueue.enqueue_batch` (`pipeline(transaction=False)`), scoped error updates via `WHERE id = :event_id` (`dml_strategy="core_only"`), and added `idx_outbox_processing_locked_at`.

---

## 4. Measured Results

### Summary Table

| Run | Workload & Ramp | Requests | RPS | Failures | `p50` | `p95` | `p99` | Audit (`audit.py`) |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **Initial Mixed (Before)** | All 4 classes, `100` users, `30/s` ramp, `WINDOW=500` | `6,532` | `77.87` | `18.40%` (`500`s + `409`s) | `400 ms` | `4,900 ms` | `21,000 ms` | `PASS` (`780/780` settled) |
| **E2E Baseline (After)** | `EndToEndPaymentUser`, `30` users, `3/s` ramp, `WINDOW=5000` | `7,322` | `135.2` | `0.00%` | `38 ms` | `410 ms` | `1,500 ms` | `PASS` (`5,003/5,003` cumulative) |
| **Combined Stress (After)** | `CollisionStorm` + `DuplicateWebhook (8x)` + `EndToEnd`, `30` users, `4/s` ramp | `20,413` | `225.1` | `0.00%` | `180 ms` | `470 ms` | `770 ms` | `PASS` (`2,925/2,925` settled) |

### Combined Stress Endpoint Breakdown (`20,413` Requests, `0%` Failures)

| Endpoint | Requests | Fails | `p50` | `p95` | `p99` | RPS | Notes |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| `POST /orders/create-order [collision]` | `3,874` | `0` | `180 ms` | `450 ms` | `700 ms` | `41.9` | Single hot base amount (`1,500,000`) |
| `POST /orders/create-order [dup-setup]` | `1,473` | `0` | `210 ms` | `490 ms` | `870 ms` | `16.1` | Order setup for duplicate waves |
| `POST /orders/create-order [e2e]` | `1,454` | `0` | `210 ms` | `520 ms` | `860 ms` | `14.9` | Distributed across 10 base amounts |
| `POST /orders/transaction [duplicate-storm]` | `11,784` | `0` | `180 ms` | `470 ms` | `740 ms` | `132.7` | `1,473` waves × `8` identical concurrent copies (`1`×`200`, `7`×`400`) |
| `POST /orders/transaction [e2e]` | `1,451` | `0` | `140 ms` | `410 ms` | `680 ms` | `15.4` | Valid Persian SMS webhook ingestion |
| `GET /orders/get-order/{id} [e2e]` | `347` | `0` | `81 ms` | `270 ms` | `600 ms` | `4.1` | Eager-loaded order status check |
| `POST /users/login` | `30` | `0` | `12,000 ms` | `15,000 ms` | `16,000 ms` | — | Initial `4/s` ramp vs `~2.4/s` `bcrypt` ceiling |

- **Post-load audit (`benchmarks/audit.py`) after Combined Stress:** `Total orders=406,817`, `pg_pending=3,892`, `redis_pending=3,892`, `duplicate_pending_groups=0`, `dup_sms_links=0`, `dup_paid_orders=0`, `paid_without_sms=0`, `status_mismatch=0`, `bench_sms=2,925 == bench_paid=2,925`, `pending_or_processing=0`, `pel=0`, `dlq=0`.
- **Container memory footprint (`docker stats --no-stream` post-run):** `backend` `94.77 MiB`, `outbox-relay` `54.86 MiB`, `worker` `55.99 MiB`, `postgres` `230.5 MiB`, `redis` `13.66 MiB`, `nginx` `6.38 MiB` (~`456 MiB` total).

### Redis Outage Fallback (`RedisFallbackStressUser` + `EXPLAIN ANALYZE`)

- Stopping `redis` mid-stack triggered `get_unique_amount_from_postgres`, creating `91` new `PENDING` orders (`3,892 -> 3,983`) with zero `500` or `409` errors in backend logs.
- `EXPLAIN ANALYZE` on the live `406,908`-row `payment_intent` table (`3,983` `PENDING`):
  - **Planning Time:** `2.662 ms`
  - **Execution Time:** `8.033 ms` (`Index Scan` via `ix_payment_intent_status` + `Hash Anti Join` on `generate_series(5000)` + `top-N heapsort` using `25 kB` memory; no `Seq Scan`).

---

## 5. Reproducing the Benchmarks

```bash
# 1. Start the resource-capped stack (auto-runs alembic upgrade head via migrate service)
docker compose -f docker-compose.yml -f docker-compose.bench.yml up -d --build

# 2. Seed 400k historical orders + 2,000 benchmark users + VACUUM ANALYZE
./venv/bin/python benchmarks/seed.py --reset --orders 400000
docker exec redis_caching_docker redis-cli FLUSHDB
docker compose -f docker-compose.yml -f docker-compose.bench.yml restart backend outbox-relay worker

# 3. Run combined stress test (or launch Web UI on :8089 with --class-picker)
./venv/bin/locust -f benchmarks/locustfile.py \
  CollisionStormUser DuplicateWebhookStormUser EndToEndPaymentUser \
  --headless -H http://127.0.0.1:8000 -u 30 -r 4 -t 90s \
  --csv benchmarks/results/combined --only-summary

# 4. Verify financial & queue invariants
./venv/bin/python benchmarks/audit.py

# 5. Optional: Redis outage fallback stress test
docker compose -f docker-compose.yml -f docker-compose.bench.yml stop redis
./venv/bin/locust -f benchmarks/locustfile.py RedisFallbackStressUser \
  --headless -H http://127.0.0.1:8000 -u 25 -r 3 -t 30s --only-summary
./venv/bin/python benchmarks/audit.py --skip-redis --wait-seconds 0
docker compose -f docker-compose.yml -f docker-compose.bench.yml start redis

# 6. Optional: Worker SIGKILL chaos recovery script (XCLAIM verification)
./benchmarks/chaos_worker_kill.sh
```
