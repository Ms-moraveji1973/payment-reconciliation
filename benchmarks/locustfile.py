"""Locust load and fault-injection scenarios for the payment reconciliation platform.

Available user classes (select via CLI class arguments or Locust Web UI):
  - CollisionStormUser: Hammers POST /orders/create-order on hot base amounts to
    stress Redis Lua coprime probing and idx_pending_price contention.
  - RedisFallbackStressUser: Hammers POST /orders/create-order while Redis is
    stopped/degraded to stress PostgreSQL generate_series fallback and savepoint retries.
  - DuplicateWebhookStormUser: Creates an order and fires N identical concurrent
    copies of the same bank SMS webhook to verify 4-field deduplication and idempotency.
  - EndToEndPaymentUser: Executes full order -> SMS webhook -> settlement polling
    cycles alongside live Redis stream telemetry.
"""

from __future__ import annotations

import itertools
import os
import random
import threading
import time
from pathlib import Path

import gevent
import redis
from dotenv import dotenv_values
from locust import HttpUser, between, events, task

_ENV_FILE = Path(".env")
_ENV_VALUES = dotenv_values(_ENV_FILE) if _ENV_FILE.exists() else {}

TOKEN_VERIFICATION = str(
    os.getenv("TOKEN_VERIFICATION")
    or _ENV_VALUES.get("TOKEN_VERIFICATION", "")
)
BENCH_USER_COUNT = int(os.getenv("BENCH_USER_COUNT", "2000"))
BENCH_USER_PASSWORD = os.getenv("BENCH_USER_PASSWORD", "BenchPassword123!")
BENCH_REDIS_HOST = os.getenv("BENCH_REDIS_HOST", "127.0.0.1")
BENCH_REDIS_PORT = int(os.getenv("BENCH_REDIS_PORT", "6380"))
BENCH_REDIS_DB = int(os.getenv("BENCH_REDIS_DB", "0"))
BENCH_COLLISION_AMOUNTS = [
    int(v.strip())
    for v in os.getenv("BENCH_COLLISION_AMOUNTS", "1500000").split(",")
    if v.strip()
]
BENCH_E2E_AMOUNTS = [
    100_000,
    250_000,
    500_000,
    750_000,
    1_000_000,
    1_500_000,
    2_000_000,
    3_500_000,
    5_000_000,
    10_000_000,
]
DUPLICATE_FANOUT = int(os.getenv("BENCH_DUPLICATE_FANOUT", "8"))

_USER_COUNTER = itertools.count(1)
_TX_COUNTER = itertools.count(1)
_RUN_INVENTORY_BASE = 500_000_000 + ((int(time.time()) % 100_000) * 1_000_000)
_LOCK = threading.Lock()
_ACTIVE_EXACT_AMOUNTS: set[int] = set()
_MONITOR_GREENLET: gevent.Greenlet | None = None
_MONITOR_STOP = False


def _next_user_credentials() -> tuple[str, str]:
    with _LOCK:
        idx = ((next(_USER_COUNTER) - 1) % BENCH_USER_COUNT) + 1
    return f"bench_user_{idx:05d}", BENCH_USER_PASSWORD


def _next_sms_metadata() -> tuple[int, str, str]:
    """Generate unique SMS (inventory, date, time) tuple within bench namespace."""
    with _LOCK:
        seq = next(_TX_COUNTER)
    inventory = _RUN_INVENTORY_BASE + seq
    minute_of_day = seq % (24 * 60)
    hh_mm = f"{minute_of_day // 60:02d}:{minute_of_day % 60:02d}"
    return inventory, "1405.09.15", hh_mm


def _build_sms_payload(exact_amount: int, inventory: int, sms_date: str, sms_time: str) -> dict:
    content = (
        f"{exact_amount:,} ریال به حساب شما نشست.\n"
        f"موجودی: {inventory:,} ریال\n"
        f"{sms_time}\n"
        f"{sms_date}"
    )
    return {
        "from_number": "+989990000001",
        "content": content,
        "timestamp": int(time.time()),
    }


def _redis_telemetry_loop() -> None:
    """Periodically print Redis stream depth, PEL count, and pending_amounts size."""
    client = redis.Redis(
        host=BENCH_REDIS_HOST,
        port=BENCH_REDIS_PORT,
        db=BENCH_REDIS_DB,
        decode_responses=True,
        socket_timeout=1.5,
    )
    peak_stream = 0
    peak_pel = 0
    try:
        while not _MONITOR_STOP:
            try:
                stream_len = client.xlen("pending_orders_queue")
                dlq_len = client.xlen("pending_orders_queue:dead")
                pending_set = client.scard("pending_amounts")
                try:
                    pel_info = client.xpending("pending_orders_queue", "orders_processors")
                    pel_count = pel_info["pending"] if isinstance(pel_info, dict) else 0
                except redis.ResponseError:
                    pel_count = 0

                peak_stream = max(peak_stream, stream_len)
                peak_pel = max(peak_pel, pel_count)
                print(
                    f"[telemetry] stream_len={stream_len} (peak={peak_stream}) "
                    f"pel={pel_count} (peak={peak_pel}) dlq={dlq_len} "
                    f"pending_amounts={pending_set}"
                )
            except redis.RedisError as exc:
                print(f"[telemetry] redis unavailable: {exc}")

            gevent.sleep(2.0)
    finally:
        client.close()


@events.test_start.add_listener
def _on_test_start(environment, **kwargs) -> None:
    global _MONITOR_GREENLET, _MONITOR_STOP
    _MONITOR_STOP = False
    if os.getenv("BENCH_DISABLE_TELEMETRY", "0") != "1":
        _MONITOR_GREENLET = gevent.spawn(_redis_telemetry_loop)


@events.test_stop.add_listener
def _on_test_stop(environment, **kwargs) -> None:
    global _MONITOR_GREENLET, _MONITOR_STOP
    _MONITOR_STOP = True
    if _MONITOR_GREENLET is not None:
        _MONITOR_GREENLET.join(timeout=3.0)
        _MONITOR_GREENLET = None


class AuthenticatedPaymentUser(HttpUser):
    """Base Locust user handling JWT login and bearer session refresh."""

    abstract = True

    def on_start(self) -> None:
        self.username, self.password = _next_user_credentials()
        self.access_token: str | None = None
        self._login()

    def _login(self) -> None:
        with self.client.post(
            "/users/login",
            data={"username": self.username, "password": self.password},
            name="/users/login",
            catch_response=True,
        ) as resp:
            if resp.status_code != 200:
                resp.failure(f"Login failed ({resp.status_code}): {resp.text[:200]}")
                return
            self.access_token = resp.json().get("access_token")
            if not self.access_token:
                resp.failure("Missing access_token in login response")

    def _auth_headers(self) -> dict[str, str]:
        if not self.access_token:
            self._login()
        return {"Authorization": f"Bearer {self.access_token}"}

    def _create_order(self, base_amount: int, request_name: str) -> tuple[int, int] | None:
        with self.client.post(
            "/orders/create-order",
            json={"amount": base_amount},
            headers=self._auth_headers(),
            name=request_name,
            catch_response=True,
        ) as resp:
            if resp.status_code == 401:
                self._login()
                resp.failure("Access token rejected (401); re-authenticated")
                return None
            if resp.status_code != 201:
                resp.failure(f"create-order HTTP {resp.status_code}: {resp.text[:200]}")
                return None

            body = resp.json()
            order_id = body.get("id")
            intent = body.get("payment_intent") or {}
            exact_amount = intent.get("exact_amount")
            if not order_id or not exact_amount:
                resp.failure("Malformed order response payload")
                return None
            return int(order_id), int(exact_amount)


class CollisionStormUser(AuthenticatedPaymentUser):
    """Scenario 1: Concurrent order creation on hot base amounts."""

    wait_time = between(0.01, 0.05)

    @task
    def create_hot_order(self) -> None:
        base_amount = random.choice(BENCH_COLLISION_AMOUNTS)
        result = self._create_order(base_amount, "/orders/create-order [collision]")
        if result is None:
            return
        _, exact_amount = result
        with _LOCK:
            if exact_amount in _ACTIVE_EXACT_AMOUNTS:
                events.request.fire(
                    request_type="INVARIANT",
                    name="collision_storm_unique_exact_amount",
                    response_time=0,
                    response_length=0,
                    exception=AssertionError(f"Duplicate active exact_amount allocated: {exact_amount}"),
                )
            _ACTIVE_EXACT_AMOUNTS.add(exact_amount)


class RedisFallbackStressUser(AuthenticatedPaymentUser):
    """Scenario 2: Concurrent PostgreSQL generate_series fallback during Redis outage."""

    wait_time = between(0.02, 0.08)

    @task
    def create_order_during_redis_outage(self) -> None:
        base_amount = random.choice([3_500_000, 5_000_000])
        self._create_order(base_amount, "/orders/create-order [pg-fallback]")


class DuplicateWebhookStormUser(AuthenticatedPaymentUser):
    """Scenario 3: Simultaneous identical webhook copies testing idempotency."""

    wait_time = between(0.05, 0.15)

    def _send_webhook_copy(self, payload: dict, outcomes: list[tuple[int, str]]) -> None:
        headers = {"Authorization": f"Bearer {TOKEN_VERIFICATION}"}
        with self.client.post(
            "/orders/transaction",
            json=payload,
            headers=headers,
            name="/orders/transaction [duplicate-storm]",
            catch_response=True,
        ) as resp:
            if resp.status_code == 200:
                outcomes.append((200, "accepted"))
                resp.success()
            elif resp.status_code == 400 and "already exists" in resp.text:
                outcomes.append((400, "duplicate_rejected"))
                resp.success()
            else:
                outcomes.append((resp.status_code, resp.text[:120]))
                resp.failure(f"Unexpected duplicate-storm status {resp.status_code}: {resp.text[:160]}")

    @task
    def blast_duplicate_webhooks(self) -> None:
        if not TOKEN_VERIFICATION:
            raise RuntimeError("TOKEN_VERIFICATION must be set in environment or .env")

        base_amount = random.choice(BENCH_E2E_AMOUNTS)
        created = self._create_order(base_amount, "/orders/create-order [dup-setup]")
        if created is None:
            return
        _, exact_amount = created

        inventory, sms_date, sms_time = _next_sms_metadata()
        payload = _build_sms_payload(exact_amount, inventory, sms_date, sms_time)

        outcomes: list[tuple[int, str]] = []
        greenlets = [
            gevent.spawn(self._send_webhook_copy, payload, outcomes)
            for _ in range(DUPLICATE_FANOUT)
        ]
        gevent.joinall(greenlets)

        accepted_count = sum(1 for code, _ in outcomes if code == 200)
        if accepted_count != 1:
            events.request.fire(
                request_type="INVARIANT",
                name="duplicate_webhook_exactly_one_accepted",
                response_time=0,
                response_length=0,
                exception=AssertionError(
                    f"Expected exactly 1 accepted webhook out of {DUPLICATE_FANOUT}, "
                    f"got {accepted_count}: {outcomes}"
                ),
            )


class EndToEndPaymentUser(AuthenticatedPaymentUser):
    """Scenario 4: Full order -> bank SMS webhook -> settlement polling lifecycle."""

    wait_time = between(0.05, 0.2)

    @task
    def complete_payment_flow(self) -> None:
        if not TOKEN_VERIFICATION:
            raise RuntimeError("TOKEN_VERIFICATION must be set in environment or .env")

        base_amount = random.choice(BENCH_E2E_AMOUNTS)
        created = self._create_order(base_amount, "/orders/create-order [e2e]")
        if created is None:
            return
        order_id, exact_amount = created

        delay_max = float(os.getenv("BENCH_TRANSFER_DELAY_MAX", "0.15"))
        if delay_max > 0:
            gevent.sleep(random.uniform(0.02, delay_max))

        inventory, sms_date, sms_time = _next_sms_metadata()
        payload = _build_sms_payload(exact_amount, inventory, sms_date, sms_time)
        with self.client.post(
            "/orders/transaction",
            json=payload,
            headers={"Authorization": f"Bearer {TOKEN_VERIFICATION}"},
            name="/orders/transaction [e2e]",
            catch_response=True,
        ) as resp:
            if resp.status_code != 200:
                resp.failure(f"Webhook failed ({resp.status_code}): {resp.text[:200]}")
                return

        if random.random() < 0.25:
            with self.client.get(
                f"/orders/get-order/{order_id}",
                headers=self._auth_headers(),
                name="/orders/get-order/{id} [e2e]",
                catch_response=True,
            ) as get_resp:
                if get_resp.status_code != 200:
                    get_resp.failure(f"get-order HTTP {get_resp.status_code}")
