"""Post-load financial and concurrency integrity audit for the benchmark stack.

Connects directly to PostgreSQL and Redis after a Locust or chaos test run,
waits briefly for async outbox/stream queues to drain, verifies all financial
invariants, and exits with 0 (PASS) or 1 (FAIL).
"""

from __future__ import annotations

import argparse
import asyncio
import os
import sys
import time
from dataclasses import dataclass
from pathlib import Path

import asyncpg
import redis.asyncio as aioredis
from dotenv import dotenv_values


@dataclass
class CheckResult:
    name: str
    passed: bool
    detail: str


def load_config(args: argparse.Namespace) -> dict[str, str | int]:
    env_file = Path(".env")
    env_vals = dotenv_values(env_file) if env_file.exists() else {}
    return {
        "pg_host": args.pg_host or str(env_vals.get("BENCH_PG_HOST", "127.0.0.1")),
        "pg_port": int(args.pg_port or env_vals.get("BENCH_PG_PORT", 5433)),
        "pg_user": str(os.getenv("POSTGRES_USER") or env_vals.get("POSTGRES_USER", "muhammad")),
        "pg_password": str(os.getenv("POSTGRES_PASSWORD") or env_vals.get("POSTGRES_PASSWORD", "")),
        "pg_database": str(os.getenv("POSTGRES_DB") or env_vals.get("POSTGRES_DB", "payment")),
        "redis_host": args.redis_host or str(env_vals.get("BENCH_REDIS_HOST", "127.0.0.1")),
        "redis_port": int(args.redis_port or env_vals.get("BENCH_REDIS_PORT", 6380)),
        "redis_db": int(args.redis_db or env_vals.get("BENCH_REDIS_DB", 0)),
    }


async def wait_for_drain(
    conn: asyncpg.Connection,
    redis_client: aioredis.Redis | None,
    timeout_seconds: int,
) -> None:
    if timeout_seconds <= 0:
        return

    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        outbox_pending = await conn.fetchval(
            "SELECT COUNT(*) FROM outbox_order_event WHERE status IN ('PENDING', 'PROCESSING');"
        )
        pel_count = 0
        if redis_client is not None:
            try:
                pel_info = await redis_client.xpending("pending_orders_queue", "orders_processors")
                pel_count = pel_info["pending"] if isinstance(pel_info, dict) else 0
            except Exception:
                pel_count = 0

        if outbox_pending == 0 and pel_count == 0:
            return
        await asyncio.sleep(0.5)


async def run_audit(args: argparse.Namespace) -> int:
    cfg = load_config(args)
    conn = await asyncpg.connect(
        host=cfg["pg_host"],
        port=cfg["pg_port"],
        user=cfg["pg_user"],
        password=cfg["pg_password"],
        database=cfg["pg_database"],
    )

    redis_client: aioredis.Redis | None = None
    if not args.skip_redis:
        redis_client = aioredis.Redis(
            host=cfg["redis_host"],
            port=cfg["redis_port"],
            db=cfg["redis_db"],
            decode_responses=True,
        )

    results: list[CheckResult] = []
    try:
        await wait_for_drain(conn, redis_client, args.wait_seconds)

        # 1. Zero duplicate active/PENDING exact amounts
        dup_pending = await conn.fetchval(
            """
            SELECT COUNT(*) FROM (
                SELECT exact_amount
                FROM payment_intent
                WHERE status = 'PENDING'
                GROUP BY exact_amount
                HAVING COUNT(*) > 1
            ) t;
            """
        )
        results.append(
            CheckResult(
                name="zero_duplicate_pending_amounts",
                passed=(dup_pending == 0),
                detail=f"duplicate_pending_groups={dup_pending}",
            )
        )

        # 2. Zero double-credit or order/intent status divergence
        dup_sms_links = await conn.fetchval(
            """
            SELECT COUNT(*) FROM (
                SELECT sms_transaction_id
                FROM payment_intent
                WHERE sms_transaction_id IS NOT NULL
                GROUP BY sms_transaction_id
                HAVING COUNT(*) > 1
            ) t;
            """
        )
        dup_paid_orders = await conn.fetchval(
            """
            SELECT COUNT(*) FROM (
                SELECT order_id
                FROM payment_intent
                WHERE status = 'PAID'
                GROUP BY order_id
                HAVING COUNT(*) > 1
            ) t;
            """
        )
        paid_without_sms = await conn.fetchval(
            "SELECT COUNT(*) FROM payment_intent WHERE status = 'PAID' AND sms_transaction_id IS NULL;"
        )
        status_mismatch = await conn.fetchval(
            """
            SELECT COUNT(*)
            FROM payment_intent pi
            JOIN orders o ON o.id = pi.order_id
            WHERE o.status <> pi.status;
            """
        )
        no_double_credit = (
            dup_sms_links == 0
            and dup_paid_orders == 0
            and paid_without_sms == 0
            and status_mismatch == 0
        )
        results.append(
            CheckResult(
                name="zero_double_credit_and_status_sync",
                passed=no_double_credit,
                detail=(
                    f"dup_sms_links={dup_sms_links}, dup_paid_orders={dup_paid_orders}, "
                    f"paid_without_sms={paid_without_sms}, status_mismatch={status_mismatch}"
                ),
            )
        )

        # 3. Benchmark SMS transaction <-> PAID payment_intent 1-to-1 parity
        bench_sms_count = await conn.fetchval(
            """
            SELECT COUNT(*)
            FROM sms_transactions
            WHERE NOT COALESCE((webhook_payload->>'seeded')::boolean, false);
            """
        )
        bench_paid_count = await conn.fetchval(
            """
            SELECT COUNT(*)
            FROM payment_intent pi
            JOIN sms_transactions s ON s.id = pi.sms_transaction_id
            WHERE pi.status = 'PAID'
              AND NOT COALESCE((s.webhook_payload->>'seeded')::boolean, false);
            """
        )
        unmatched_bench_sms = await conn.fetchval(
            """
            SELECT COUNT(*)
            FROM sms_transactions s
            LEFT JOIN payment_intent pi ON pi.sms_transaction_id = s.id
            WHERE NOT COALESCE((s.webhook_payload->>'seeded')::boolean, false)
              AND pi.id IS NULL;
            """
        )
        parity_ok = (bench_sms_count == bench_paid_count) and (unmatched_bench_sms == 0)
        results.append(
            CheckResult(
                name="webhook_to_paid_parity",
                passed=parity_ok,
                detail=(
                    f"bench_sms={bench_sms_count}, bench_paid={bench_paid_count}, "
                    f"unmatched_sms={unmatched_bench_sms}"
                ),
            )
        )

        # 4. Outbox drain, zero leaked locks, zero benchmark failed outbox rows
        outbox_remaining = await conn.fetchval(
            "SELECT COUNT(*) FROM outbox_order_event WHERE status IN ('PENDING', 'PROCESSING');"
        )
        outbox_bench_failed = await conn.fetchval(
            """
            SELECT COUNT(*)
            FROM outbox_order_event
            WHERE status = 'FAILED'
              AND COALESCE(data->>'trace_id', '') NOT LIKE 'seed_tx_%';
            """
        )
        published_with_lock = await conn.fetchval(
            "SELECT COUNT(*) FROM outbox_order_event WHERE status = 'PUBLISHED' AND locked_at IS NOT NULL;"
        )
        outbox_ok = (
            outbox_remaining == 0
            and outbox_bench_failed == 0
            and published_with_lock == 0
        )
        results.append(
            CheckResult(
                name="outbox_clean_and_drained",
                passed=outbox_ok,
                detail=(
                    f"pending_or_processing={outbox_remaining}, "
                    f"bench_failed={outbox_bench_failed}, stale_locked_published={published_with_lock}"
                ),
            )
        )

        # 5. Redis Streams PEL, DLQ, and pending_amounts parity (unless --skip-redis)
        pg_pending_count = await conn.fetchval(
            "SELECT COUNT(*) FROM payment_intent WHERE status = 'PENDING';"
        )
        if redis_client is not None:
            dlq_len = await redis_client.xlen("pending_orders_queue:dead")
            stream_len = await redis_client.xlen("pending_orders_queue")
            redis_pending_count = await redis_client.scard("pending_amounts")
            try:
                pel_info = await redis_client.xpending("pending_orders_queue", "orders_processors")
                pel_count = pel_info["pending"] if isinstance(pel_info, dict) else 0
            except Exception:
                pel_count = 0

            redis_ok = (dlq_len == 0) and (pel_count == 0) and (pg_pending_count == redis_pending_count)
            results.append(
                CheckResult(
                    name="redis_streams_and_pending_set_parity",
                    passed=redis_ok,
                    detail=(
                        f"stream_len={stream_len}, pel={pel_count}, dlq={dlq_len}, "
                        f"pg_pending={pg_pending_count}, redis_pending={redis_pending_count}"
                    ),
                )
            )
        else:
            results.append(
                CheckResult(
                    name="redis_streams_and_pending_set_parity",
                    passed=True,
                    detail=f"skipped (--skip-redis); pg_pending={pg_pending_count}",
                )
            )

        # Summary stats
        total_orders = await conn.fetchval("SELECT COUNT(*) FROM orders;")
        total_paid = await conn.fetchval("SELECT COUNT(*) FROM payment_intent WHERE status = 'PAID';")
        print("\n=== Post-Load Financial Integrity Audit ===")
        print(f"Total orders={total_orders:,}, total_paid={total_paid:,}, pg_pending={pg_pending_count:,}")
        print("-" * 72)

        all_passed = True
        for res in results:
            tag = "PASS" if res.passed else "FAIL"
            if not res.passed:
                all_passed = False
            print(f"[{tag}] {res.name:<38} | {res.detail}")

        print("-" * 72)
        print(f"FINAL AUDIT VERDICT: {'PASS' if all_passed else 'FAIL'}")
        return 0 if all_passed else 1

    finally:
        await conn.close()
        if redis_client is not None:
            await redis_client.aclose()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Audit PostgreSQL and Redis invariants after load test.")
    parser.add_argument("--wait-seconds", type=int, default=25, help="Max seconds to wait for queue drain (default: 25)")
    parser.add_argument("--skip-redis", action="store_true", help="Skip Redis checks (for Redis outage fallback runs)")
    parser.add_argument("--pg-host", type=str, default=None)
    parser.add_argument("--pg-port", type=int, default=None)
    parser.add_argument("--redis-host", type=str, default=None)
    parser.add_argument("--redis-port", type=int, default=None)
    parser.add_argument("--redis-db", type=int, default=None)
    return parser.parse_args()


if __name__ == "__main__":
    sys.exit(asyncio.run(run_audit(parse_args())))
