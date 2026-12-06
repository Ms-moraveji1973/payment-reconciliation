"""Realistic, idempotent PostgreSQL benchmark seeder using generate_series.

Populates realistic historical records across users, orders, payment_intent,
sms_transactions, and outbox_order_event, then runs VACUUM ANALYZE and reports
table and index footprint so the query planner reflects production-like scale.
"""

from __future__ import annotations

import argparse
import asyncio
import os
import time
from pathlib import Path

import asyncpg
from dotenv import dotenv_values
from passlib.context import CryptContext

DEFAULT_BENCH_PASSWORD = "BenchPassword123!"
BASE_AMOUNTS = [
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

CHUNK_SQL = """
WITH seq AS (
    SELECT
        g AS local_idx,
        (:offset::bigint + g) AS global_idx,
        (
            CASE
                WHEN g <= :paid_count::bigint THEN 'PAID'
                WHEN g <= (:paid_count::bigint + :expired_count::bigint) THEN 'EXPIRED'
                ELSE 'FAILED'
            END
        )::orderstatus AS ord_status,
        (:base_amounts::bigint[])[1 + ((:offset::bigint + g) % :base_len::bigint)] AS base_amt,
        1 + (((:offset::bigint + g) * 7919::bigint) % :amount_window::bigint) AS amt_offset,
        NOW() - ((((:offset::bigint + g) % 129600)::text || ' minutes')::interval) AS created_ts,
        (:user_ids::int[])[1 + (((:offset::bigint + g) * 2654435761::bigint) % :user_count::bigint)] AS uid
    FROM generate_series(1::bigint, :chunk_size::bigint) AS g
),
ins_orders AS (
    INSERT INTO orders (user_id, status, amount, created_at)
    SELECT uid, ord_status, base_amt, created_ts
    FROM seq
    ORDER BY local_idx
    RETURNING id, status, amount, created_at
),
numbered_orders AS (
    SELECT
        id AS order_id,
        status,
        amount AS base_amt,
        created_at,
        ROW_NUMBER() OVER (ORDER BY id) AS rn
    FROM ins_orders
),
joined_seq AS (
    SELECT
        no.order_id,
        no.status,
        no.base_amt,
        s.base_amt + s.amt_offset AS exact_amt,
        no.created_at,
        s.global_idx,
        s.local_idx
    FROM numbered_orders no
    JOIN seq s ON s.local_idx = no.rn
),
ins_sms AS (
    INSERT INTO sms_transactions (sms_amount, sms_inventory, sms_date, sms_time, webhook_payload)
    SELECT
        exact_amt,
        50_000_000::bigint + global_idx,
        '1405.' || LPAD((1 + (global_idx % 3))::text, 2, '0') || '.' || LPAD((1 + (global_idx % 28))::text, 2, '0'),
        LPAD(((global_idx / 60) % 24)::text, 2, '0') || ':' || LPAD((global_idx % 60)::text, 2, '0'),
        jsonb_build_object(
            'from_number', '+989120000000',
            'seeded', true,
            'seq', global_idx
        )
    FROM joined_seq
    WHERE status = 'PAID'::orderstatus
    ORDER BY local_idx
    RETURNING id AS sms_id
),
numbered_sms AS (
    SELECT sms_id, ROW_NUMBER() OVER (ORDER BY sms_id) AS sms_rn
    FROM ins_sms
),
paid_orders AS (
    SELECT
        js.*,
        ROW_NUMBER() OVER (ORDER BY js.local_idx) AS paid_rn
    FROM joined_seq js
    WHERE js.status = 'PAID'::orderstatus
),
non_paid_orders AS (
    SELECT *
    FROM joined_seq
    WHERE status <> 'PAID'::orderstatus
),
ins_pi_paid AS (
    INSERT INTO payment_intent (
        order_id, status, base_amount, exact_amount, created_at, expired_at, sms_transaction_id
    )
    SELECT
        po.order_id,
        po.status,
        po.base_amt,
        po.exact_amt,
        po.created_at,
        po.created_at + INTERVAL '2 day',
        ns.sms_id
    FROM paid_orders po
    JOIN numbered_sms ns ON ns.sms_rn = po.paid_rn
),
ins_pi_other AS (
    INSERT INTO payment_intent (
        order_id, status, base_amount, exact_amount, created_at, expired_at, sms_transaction_id
    )
    SELECT
        npo.order_id,
        npo.status,
        npo.base_amt,
        npo.exact_amt,
        npo.created_at,
        npo.created_at + INTERVAL '2 day',
        NULL
    FROM non_paid_orders npo
)
INSERT INTO outbox_order_event (status, data, created_at, retry_count, locked_at, last_error)
SELECT
    CASE
        WHEN po.order_id IS NOT NULL THEN 'PUBLISHED'::eventstatus
        ELSE 'FAILED'::eventstatus
    END,
    jsonb_build_object(
        'transaction_id', COALESCE(ns.sms_id, js.global_idx),
        'trace_id', 'seed_tx_' || js.global_idx::text,
        'amount', js.exact_amt,
        'type', 'payment'
    ),
    js.created_at,
    CASE WHEN js.status = 'FAILED'::orderstatus THEN 5 ELSE 0 END,
    NULL,
    CASE WHEN js.status = 'FAILED'::orderstatus THEN 'Seeded historical failed event' ELSE NULL END
FROM joined_seq js
LEFT JOIN paid_orders po ON po.order_id = js.order_id
LEFT JOIN numbered_sms ns ON ns.sms_rn = po.paid_rn
WHERE js.status IN ('PAID'::orderstatus, 'FAILED'::orderstatus);
"""


def load_db_config(args: argparse.Namespace) -> dict[str, str | int]:
    env_file = Path(".env")
    env_vals = dotenv_values(env_file) if env_file.exists() else {}
    return {
        "host": args.host or str(env_vals.get("BENCH_PG_HOST", "127.0.0.1")),
        "port": int(args.port or env_vals.get("BENCH_PG_PORT", 5433)),
        "user": str(os.getenv("POSTGRES_USER") or env_vals.get("POSTGRES_USER", "muhammad")),
        "password": str(os.getenv("POSTGRES_PASSWORD") or env_vals.get("POSTGRES_PASSWORD", "")),
        "database": str(os.getenv("POSTGRES_DB") or env_vals.get("POSTGRES_DB", "payment")),
    }


async def ensure_users(conn: asyncpg.Connection, target_users: int) -> list[int]:
    pwd_context = CryptContext(schemes=["bcrypt"], deprecated="auto")
    password_hash = pwd_context.hash(DEFAULT_BENCH_PASSWORD)

    await conn.execute(
        """
        INSERT INTO users (username, hashed_password, name, telegram_id, admin, is_active)
        SELECT
            'bench_user_' || LPAD(g::text, 5, '0'),
            $1,
            'Benchmark User ' || g::text,
            NULL,
            false,
            true
        FROM generate_series(1, $2) AS g
        ON CONFLICT (username) DO NOTHING;
        """,
        password_hash,
        target_users,
    )

    rows = await conn.fetch(
        """
        SELECT id
        FROM users
        WHERE username LIKE 'bench_user_%'
        ORDER BY id
        LIMIT $1;
        """,
        target_users,
    )
    return [row["id"] for row in rows]


async def print_storage_stats(conn: asyncpg.Connection) -> None:
    tables = [
        "users",
        "orders",
        "payment_intent",
        "sms_transactions",
        "outbox_order_event",
    ]
    print("\n=== Table Counts & Storage Footprint ===")
    print(f"{'Table':<22} {'Rows':>10} {'Total':>10} {'Heap':>10} {'Indexes':>10}")
    print("-" * 66)
    for table in tables:
        row = await conn.fetchrow(
            f"""
            SELECT
                (SELECT COUNT(*) FROM {table}) AS row_count,
                pg_size_pretty(pg_total_relation_size('{table}')) AS total_size,
                pg_size_pretty(pg_relation_size('{table}')) AS heap_size,
                pg_size_pretty(pg_indexes_size('{table}')) AS index_size
            """
        )
        print(
            f"{table:<22} {row['row_count']:>10,} {row['total_size']:>10} "
            f"{row['heap_size']:>10} {row['index_size']:>10}"
        )

    status_rows = await conn.fetch(
        """
        SELECT status::text AS status, COUNT(*) AS cnt
        FROM payment_intent
        GROUP BY status
        ORDER BY status;
        """
    )
    print("\n=== PaymentIntent Status Distribution ===")
    for r in status_rows:
        print(f"  {r['status']:<10}: {r['cnt']:,}")


async def seed_database(args: argparse.Namespace) -> None:
    cfg = load_db_config(args)
    started = time.perf_counter()

    conn = await asyncpg.connect(
        host=cfg["host"],
        port=cfg["port"],
        user=cfg["user"],
        password=cfg["password"],
        database=cfg["database"],
    )

    try:
        if args.reset:
            print("Resetting benchmark tables (TRUNCATE ... RESTART IDENTITY CASCADE)...")
            await conn.execute(
                "TRUNCATE TABLE payment_intent, orders, outbox_order_event, "
                "sms_transactions, refresh_tokens, users RESTART IDENTITY CASCADE;"
            )

        user_ids = await ensure_users(conn, args.users)
        print(f"Ensured {len(user_ids):,} benchmark users (password: {DEFAULT_BENCH_PASSWORD}).")

        existing_orders = await conn.fetchval("SELECT COUNT(*) FROM orders;")
        if existing_orders >= args.orders and not args.reset:
            print(
                f"Database already has {existing_orders:,} orders (>= target {args.orders:,}); "
                "skipping bulk insert (use --reset to rebuild)."
            )
        else:
            remaining = args.orders - existing_orders
            chunk_size = args.chunk_size
            offset = existing_orders
            inserted = 0

            # asyncpg uses $1..$N positional parameters, so map named placeholders cleanly
            sql = CHUNK_SQL
            param_names = [
                "offset",
                "paid_count",
                "expired_count",
                "base_amounts",
                "base_len",
                "amount_window",
                "user_ids",
                "user_count",
                "chunk_size",
            ]
            for idx, name in enumerate(param_names, start=1):
                sql = sql.replace(f":{name}", f"${idx}")

            while inserted < remaining:
                current_chunk = min(chunk_size, remaining - inserted)
                paid_count = int(current_chunk * 0.75)
                expired_count = int(current_chunk * 0.20)

                async with conn.transaction():
                    await conn.execute(
                        sql,
                        offset,
                        paid_count,
                        expired_count,
                        BASE_AMOUNTS,
                        len(BASE_AMOUNTS),
                        5000,
                        user_ids,
                        len(user_ids),
                        current_chunk,
                    )

                inserted += current_chunk
                offset += current_chunk
                elapsed = time.perf_counter() - started
                print(
                    f"Seeded chunk: {inserted:,}/{remaining:,} orders "
                    f"({elapsed:.1f}s elapsed)"
                )

        print("Running VACUUM ANALYZE on all seeded tables...")
        for table in ("users", "orders", "payment_intent", "sms_transactions", "outbox_order_event"):
            await conn.execute(f"VACUUM ANALYZE {table};")

        await print_storage_stats(conn)
        total_elapsed = time.perf_counter() - started
        print(f"\nSeed completed in {total_elapsed:.2f}s.")
    finally:
        await conn.close()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Seed PostgreSQL with realistic historical payment data.")
    parser.add_argument("--orders", type=int, default=400_000, help="Target historical order count (default: 400000)")
    parser.add_argument("--users", type=int, default=2_000, help="Number of benchmark user accounts (default: 2000)")
    parser.add_argument("--chunk-size", type=int, default=50_000, help="Rows per SQL CTE batch (default: 50000)")
    parser.add_argument("--host", type=str, default=None, help="PostgreSQL host (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=None, help="PostgreSQL port (default: 5433)")
    parser.add_argument("--reset", action="store_true", help="Truncate all tables before seeding")
    return parser.parse_args()


if __name__ == "__main__":
    asyncio.run(seed_database(parse_args()))
