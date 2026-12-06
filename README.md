# Automated Card-to-Card Payment Reconciliation System

<p align="center">
  <img src="https://img.shields.io/badge/Python-3.11%2B-3776AB?style=flat-square&logo=python&logoColor=white" alt="Python">
  <img src="https://img.shields.io/badge/FastAPI-005571?style=flat-square&logo=fastapi" alt="FastAPI">
  <img src="https://img.shields.io/badge/PostgreSQL-316192?style=flat-square&logo=postgresql&logoColor=white" alt="PostgreSQL">
  <img src="https://img.shields.io/badge/Redis-DC382D?style=flat-square&logo=redis&logoColor=white" alt="Redis">
  <img src="https://img.shields.io/badge/Docker-2496ED?style=flat-square&logo=docker&logoColor=white" alt="Docker">
</p>

> Event-driven backend service that automates manual card-to-card payment matching without relying on traditional payment gateways.

---

## Overview

In payment flows that rely on manual peer-to-peer card transfers, verifying deposits typically requires human receipt review, which is slow and error-prone under concurrent traffic.

For each checkout request, the service reserves a unique payable amount within a bounded offset window above the base price. When a bank deposit SMS webhook arrives, the transaction is deduplicated, relayed asynchronously via a transactional outbox and Redis Streams, and matched to the pending payment intent without manual intervention.

---

## System Flow

<p align="center">
  <img src="./docs/payment_flow.jpeg" width="1000" alt="Payment Reconciliation Flow">
</p>

---

## Architecture & Data Flow

```mermaid
graph TD
    User[Client] -->|1. POST /orders/create-order| API[FastAPI API]
    API -->|2. Lua Coprime Probe SADD| RedisSet[(Redis: pending_amounts)]
    API -->|3. Save Order + PaymentIntent| DB[(PostgreSQL)]

    User -->|4. Exact Card-to-Card Transfer| Bank[Bank System]
    Bank -->|5. Deposit SMS| Forwarder[SMS Forwarder]
    Forwarder -->|6. POST /orders/transaction| API

    API -->|7. Commit SMSTransaction + OutBoxOrderEvent| DB
    DB -->|8. FOR UPDATE SKIP LOCKED Batch Claim| Relay[Outbox Relay]
    Relay -->|9. Pipelined XADD| Stream((Redis Streams))

    Stream -->|10. XREADGROUP / XCLAIM| Worker[Stream Worker]
    Worker -->|11. SELECT FOR UPDATE & Mark PAID| DB
    Worker -->|12. SREM + XACK| Stream
```

---

## Core Implementation

### 1. Unique Amount Allocation & Concurrency Control

To prevent two active `PENDING` orders from receiving the same payable amount under concurrent requests, allocation combines an atomic Redis layer with a PostgreSQL safety net:

- **Redis Lua Probing:** `RedisScripts.acquire_amount` picks a random start offset and a coprime stride (`gcd(stride, window) == 1`) and executes `ACQUIRE_AMOUNT_LUA` (`SADD` on `pending_amounts`) atomically inside Redis. Settled or failed orders release amounts via `SREM`.
- **PostgreSQL Fallback & Partial Unique Index:** If Redis is unreachable or a window is exhausted, `get_unique_amount_from_postgres` falls back to `generate_series` with `NOT EXISTS`, wrapped in `session.begin_nested()` savepoint retries against the partial unique index:

```sql
CREATE UNIQUE INDEX idx_pending_price
ON payment_intent (exact_amount)
WHERE status = 'PENDING';
```

### 2. Webhook Deduplication & Transactional Outbox

Bank SMS forwarders can retry or duplicate notifications across unstable mobile networks.

- **Composite Deduplication:** `POST /orders/transaction` parses the deposit SMS and persists `SMSTransaction` under a 4-field unique constraint (`uq_sms_amount_inventory_date_time`) in the same database transaction as `OutBoxOrderEvent`:

```python
__table_args__ = (
    UniqueConstraint(
        "sms_amount",
        "sms_inventory",
        "sms_date",
        "sms_time",
        name="uq_sms_amount_inventory_date_time",
    ),
)
```

- **Dedicated Outbox Relay:** `app.outbox_relay` claims batches via `CTE + FOR UPDATE SKIP LOCKED` with 5-minute `locked_at` leases (`idx_outbox_processing_locked_at`), routes malformed payloads to the dead-letter stream, and publishes valid batches to Redis Streams in a single pipelined RTT (`MessageQueue.enqueue_batch`).

### 3. Stream Processing, Recovery & Dead-Letter Replay

- **Idempotent Settlement:** The stream worker (`app.worker`) locks the matching non-expired `PaymentIntent` with `SELECT ... FOR UPDATE`, links `sms_transaction_id` (`unique=True`), and skips Redis release on duplicate deliveries.
- **Fault Tolerance & Admin Tooling:** Idle messages in the consumer group PEL are reclaimed via `XCLAIM` after `6,000 ms`. Messages exceeding `max_retries` move to `pending_orders_queue:dead` and can be inspected via `/admin/dlq-dashboard` or replayed atomically via `/admin/replay-dlq/{message_id}` using a Redis transaction (`pipeline(transaction=True)`).

### 4. Authentication & Session Management

- **Two-UoW Login Flow:** `AuthService.login` decouples PostgreSQL reads/writes from CPU-bound `bcrypt` verification using an in-memory `UserAuthDTO`, preventing `QueuePool` exhaustion during concurrent login bursts.
- **Single-Use Refresh Rotation & Replay Detection:** Refresh tokens carry a `jti` and `family_id` in PostgreSQL. Reuse of a revoked token outside a 30-second Redis grace period (`token_in_grace_period`) invalidates the entire token family.

```text
Client
 │
 ├── Refresh Request #1 ──▶ Atomic DB Revoke + Issue New Pair ──▶ Cache in Redis (30s TTL)
 │
 └── Refresh Request #2 (within 30s retry window) ──▶ Return Cached Token Pair
     Refresh Request #2 (after 30s / stolen reuse) ──▶ Revoke Entire Token Family
```

---

## Tech Stack

| Technology | Role | Key Usage |
| :--- | :--- | :--- |
| FastAPI | HTTP API | Async endpoints, lifespan sync, OAuth2 Bearer auth |
| PostgreSQL | Primary Store | Partial unique indexes, `SKIP LOCKED`, `SELECT FOR UPDATE`, savepoints |
| SQLAlchemy | Async ORM / Core | `AsyncSession`, `joinedload`, Core bulk updates |
| Redis | State & Broker | Lua coprime probing, Redis Streams, 30s refresh grace period |
| Alembic | Migrations | Schema & partial-index versioning |
| Pytest / Locust | Verification | Unit, live PostgreSQL/Redis integration, and load/chaos testing |
| Docker / Nginx | Runtime | Multi-service Compose stack behind rate-limiting reverse proxy |

---

## Load Testing & Reliability Verification

Benchmarked under explicit Docker resource caps (**4.00 CPUs / 4,096 MiB RAM** across all 6 services) against a **400,000-row** historical PostgreSQL dataset using Locust and a post-load financial invariant audit:

- **Combined Stress (`CollisionStorm` + `8x DuplicateWebhook` + `EndToEnd`):** `20,413` requests, `225.1 RPS`, **`0.00%` failures** (`p50=180ms`, `p95=470ms`, `p99=770ms`) on a single `1.00 CPU` FastAPI container.
- **Post-Load Financial Audit:** `0` duplicate `PENDING` amounts, `0` double-credits, `2,925/2,925` webhook-to-`PAID` parity, `0` pending PEL/DLQ entries.
- **Bottlenecks Resolved:** Eliminated `34.21%` login-spike `QueuePool` timeouts by splitting `AuthService.login` into two short Units of Work around `bcrypt`, replaced `APScheduler` with a dedicated pipelined `OutboxRelay`, and added eager loading on order lookups.

See [`benchmarks/README.md`](./benchmarks/README.md) for resource limits, `EXPLAIN ANALYZE` plans, and reproduction steps.

---

## Getting Started

### Environment Variables

Create a `.env` file based on `.env-sample`:

```env
POSTGRES_USER=your_postgres_user
POSTGRES_PASSWORD=your_postgres_password
POSTGRES_DB=your_database_name
DATABASE_URL=postgresql+asyncpg://user:password@localhost:5432/dbname

REDIS_HOST=your_redis_host
REDIS_PORT=your_redis_port

TOKEN_VERIFICATION=your_webhook_bearer_token
SECRET_ACCESS_KEY=your_access_secret
SECRET_REFRESH_KEY=your_refresh_secret
```

### Run with Docker

```bash
docker compose up --build -d
docker compose exec backend alembic upgrade head
```

---

## Roadmap

- [ ] Support multiple bank SMS parser formats
- [ ] Automatic expired `PaymentIntent` cleanup job (`PENDING` -> `EXPIRED` + Redis release)
- [ ] Administrative UI for DLQ inspection and manual order confirmation
- [ ] Prometheus metrics and OpenTelemetry tracing
