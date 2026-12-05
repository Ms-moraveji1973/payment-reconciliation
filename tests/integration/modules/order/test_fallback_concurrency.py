import asyncio
import pytest
from unittest.mock import AsyncMock
from redis.exceptions import RedisError
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import get_settings
from app.db.redis_script import RedisScripts
from app.modules.order.service import create_order_service, OrderStatus
from app.modules.order.models import Order, PaymentIntent
from app.modules.users.models import User


def _make_failing_redis_scripts(message: str = "Redis connection lost") -> tuple[AsyncMock, AsyncMock]:
    failing_redis = AsyncMock()
    failing_scripts = AsyncMock()
    failing_scripts.pending_key = get_settings().REDIS_PENDING_AMOUNTS_KEY
    failing_scripts.acquire_amount.side_effect = RedisError(message)
    return failing_redis, failing_scripts


@pytest.mark.asyncio
async def test_fallback_postgres_allocation_real_db(db_session, test_engine):
    """
    Validates that when Redis is unavailable, create_order_service uses PostgreSQL
    generate_series to allocate a valid unique exact_amount and saves the order.
    """
    user = User(telegram_id=12345678, name="Test Fallback User", is_active=True)
    db_session.add(user)
    await db_session.flush()

    failing_redis, failing_scripts = _make_failing_redis_scripts("Redis connection lost")

    base_amount = 1520000
    order = await create_order_service(
        user=user,
        amount=base_amount,
        session=db_session,
        redis_client=failing_redis,
        redis_scripts=failing_scripts,
    )
    await db_session.commit()

    assert order is not None
    assert order.id is not None
    assert order.amount == base_amount
    assert order.payment_intent is not None
    assert order.payment_intent.status == OrderStatus.PENDING
    assert order.payment_intent.base_amount == base_amount
    assert base_amount + 1 <= order.payment_intent.exact_amount <= base_amount + get_settings().UNIQUE_AMOUNT_WINDOW

    failing_scripts.release_amount.assert_not_called()


@pytest.mark.asyncio
async def test_fallback_postgres_high_concurrency_no_collisions(db_session, test_engine):
    """
    Concurrently executes 25 orders with the identical base_amount during a Redis outage.
    Verifies that every order obtains a strictly unique exact_amount from PostgreSQL.
    """
    user = User(telegram_id=99988877, name="Concurrent User", is_active=True)
    db_session.add(user)
    await db_session.commit()

    base_amount = 1520000
    concurrency_count = 25

    session_factory = async_sessionmaker(
        bind=test_engine,
        class_=AsyncSession,
        expire_on_commit=False,
    )

    failing_redis, failing_scripts = _make_failing_redis_scripts("Connection refused")

    async def create_single_order():
        async with session_factory() as session:
            order = await create_order_service(
                user=user,
                amount=base_amount,
                session=session,
                redis_client=failing_redis,
                redis_scripts=failing_scripts,
                max_retries=5,
            )
            assert order is not None
            await session.commit()
            return order.payment_intent.exact_amount

    tasks = [create_single_order() for _ in range(concurrency_count)]
    exact_amounts = await asyncio.gather(*tasks)

    assert len(exact_amounts) == concurrency_count
    assert len(set(exact_amounts)) == concurrency_count

    async with session_factory() as verify_session:
        stmt = select(PaymentIntent.exact_amount).where(
            PaymentIntent.status == OrderStatus.PENDING,
            PaymentIntent.base_amount == base_amount,
        )
        result = await verify_session.execute(stmt)
        stored_amounts = result.scalars().all()

        assert len(stored_amounts) == concurrency_count
        assert len(set(stored_amounts)) == concurrency_count


@pytest.mark.asyncio
async def test_fallback_postgres_savepoint_rollback_and_retry(db_session, test_engine, mocker):
    """
    Simulates a race condition collision on the PostgreSQL partial unique index and
    verifies savepoint rollback + retry on the next free amount.
    """
    user = User(telegram_id=55544433, name="Retry User", is_active=True)
    db_session.add(user)
    await db_session.flush()

    existing_order = Order(user_id=user.id, amount=1520000)
    existing_intent = PaymentIntent(
        order=existing_order,
        status=OrderStatus.PENDING,
        base_amount=1520000,
        exact_amount=1520010,
    )
    db_session.add(existing_order)
    db_session.add(existing_intent)
    await db_session.commit()

    failing_redis, failing_scripts = _make_failing_redis_scripts("Redis unavailable")

    from app.modules.order import service

    real_pg_func = service.get_unique_amount_from_postgres
    call_counter = 0

    async def mock_pg_with_forced_collision(session, base_amount, window=None):
        nonlocal call_counter
        call_counter += 1
        if call_counter == 1:
            return 1520010
        return await real_pg_func(session, base_amount, window)

    mocker.patch(
        "app.modules.order.service.get_unique_amount_from_postgres",
        side_effect=mock_pg_with_forced_collision,
    )

    session_factory = async_sessionmaker(
        bind=test_engine,
        class_=AsyncSession,
        expire_on_commit=False,
    )

    async with session_factory() as session:
        new_order = await create_order_service(
            user=user,
            amount=1520000,
            session=session,
            redis_client=failing_redis,
            redis_scripts=failing_scripts,
            max_retries=3,
        )
        await session.commit()

        assert new_order is not None
        assert new_order.payment_intent.exact_amount != 1520010
        assert call_counter == 2


@pytest.mark.asyncio
async def test_redis_lua_dynamic_allocation_real_redis_and_postgres(db_session, test_engine, real_redis):
    """
    Verifies real Redis Lua Coprime-Stride allocation with concurrent orders across
    dynamic/large BIGINT amounts and full release back to Redis.
    """
    user = User(telegram_id=77766655, name="Lua Concurrency User", is_active=True)
    db_session.add(user)
    await db_session.commit()

    redis_scripts = RedisScripts(real_redis)
    base_amount = 3_500_000_000  # Exceeds INT4 to verify BIGINT end-to-end
    concurrency_count = 20

    session_factory = async_sessionmaker(
        bind=test_engine,
        class_=AsyncSession,
        expire_on_commit=False,
    )

    async def create_single_order():
        async with session_factory() as session:
            order = await create_order_service(
                user=user,
                amount=base_amount,
                session=session,
                redis_client=real_redis,
                redis_scripts=redis_scripts,
            )
            assert order is not None
            await session.commit()
            return order.payment_intent.exact_amount

    exact_amounts = await asyncio.gather(*[create_single_order() for _ in range(concurrency_count)])
    assert len(exact_amounts) == concurrency_count
    assert len(set(exact_amounts)) == concurrency_count
    assert await real_redis.scard(redis_scripts.pending_key) == concurrency_count

    for amt in exact_amounts:
        assert base_amount + 1 <= amt <= base_amount + get_settings().UNIQUE_AMOUNT_WINDOW
        assert await redis_scripts.release_amount(amt) is True

    assert await real_redis.scard(redis_scripts.pending_key) == 0
