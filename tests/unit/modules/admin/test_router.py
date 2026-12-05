"""Unit tests for Admin Router error handling and commit-first Redis release."""

import pytest
from unittest.mock import AsyncMock
from fastapi import HTTPException, status
from redis.exceptions import RedisError

from app.modules.admin.router import confirm_payment
from app.modules.order.exceptions import PaymentIntentNotFoundError
from app.modules.users.models import User
from app.modules.order.models import Order, PaymentIntent, OrderStatus


@pytest.mark.asyncio
async def test_confirm_payment_success_releases_redis_after_commit(
    mocker, mock_session, fake_redis, fake_redis_scripts
):
    admin_user = User(id=1, username="admin", admin=True)
    fake_order = Order(id=10, user_id=2, status=OrderStatus.PENDING, amount=1500000)
    fake_payment = PaymentIntent(
        id=20,
        order_id=10,
        status=OrderStatus.PENDING,
        base_amount=1500000,
        exact_amount=1500010,
        order=fake_order,
    )
    await fake_redis.sadd(fake_redis_scripts.pending_key, "1500010")

    mocker.patch(
        "app.modules.admin.router.handle_pending_payment",
        new_callable=AsyncMock,
        return_value=fake_payment,
    )

    result = await confirm_payment(
        order_id=10,
        payment_id=20,
        session=mock_session,
        current_user=admin_user,
        redis_scripts=fake_redis_scripts,
    )

    assert result == fake_payment
    mock_session.commit.assert_awaited_once()
    assert not await fake_redis.sismember(fake_redis_scripts.pending_key, "1500010")


@pytest.mark.asyncio
async def test_confirm_payment_commit_failure_does_not_release_redis(
    mocker, mock_session, fake_redis, fake_redis_scripts
):
    admin_user = User(id=1, username="admin", admin=True)
    fake_order = Order(id=10, user_id=2, status=OrderStatus.PENDING, amount=1500000)
    fake_payment = PaymentIntent(
        id=20,
        order_id=10,
        status=OrderStatus.PENDING,
        base_amount=1500000,
        exact_amount=1500010,
        order=fake_order,
    )
    await fake_redis.sadd(fake_redis_scripts.pending_key, "1500010")

    mocker.patch(
        "app.modules.admin.router.handle_pending_payment",
        new_callable=AsyncMock,
        return_value=fake_payment,
    )
    mock_session.commit.side_effect = RuntimeError("Commit failed")

    with pytest.raises(HTTPException) as exc_info:
        await confirm_payment(
            order_id=10,
            payment_id=20,
            session=mock_session,
            current_user=admin_user,
            redis_scripts=fake_redis_scripts,
        )

    assert exc_info.value.status_code == status.HTTP_500_INTERNAL_SERVER_ERROR
    mock_session.rollback.assert_awaited_once()
    assert await fake_redis.sismember(fake_redis_scripts.pending_key, "1500010")


@pytest.mark.asyncio
async def test_confirm_payment_redis_error_after_commit_still_succeeds(
    mocker, mock_session, fake_redis_scripts
):
    admin_user = User(id=1, username="admin", admin=True)
    fake_order = Order(id=10, user_id=2, status=OrderStatus.PENDING, amount=1500000)
    fake_payment = PaymentIntent(
        id=20,
        order_id=10,
        status=OrderStatus.PENDING,
        base_amount=1500000,
        exact_amount=1500010,
        order=fake_order,
    )

    mocker.patch(
        "app.modules.admin.router.handle_pending_payment",
        new_callable=AsyncMock,
        return_value=fake_payment,
    )
    mocker.patch.object(fake_redis_scripts, "release_amount", side_effect=RedisError("Redis down"))

    result = await confirm_payment(
        order_id=10,
        payment_id=20,
        session=mock_session,
        current_user=admin_user,
        redis_scripts=fake_redis_scripts,
    )

    assert result == fake_payment
    mock_session.commit.assert_awaited_once()


@pytest.mark.asyncio
async def test_confirm_payment_not_found(mocker, mock_session, fake_redis_scripts):
    admin_user = User(id=1, username="admin", admin=True)
    mocker.patch(
        "app.modules.admin.router.handle_pending_payment",
        new_callable=AsyncMock,
        side_effect=PaymentIntentNotFoundError("Payment intent 99 for order 99 not found"),
    )

    with pytest.raises(HTTPException) as exc_info:
        await confirm_payment(
            order_id=99,
            payment_id=99,
            session=mock_session,
            current_user=admin_user,
            redis_scripts=fake_redis_scripts,
        )

    assert exc_info.value.status_code == status.HTTP_404_NOT_FOUND
    assert "not found" in exc_info.value.detail
    mock_session.rollback.assert_awaited_once()


@pytest.mark.asyncio
async def test_confirm_payment_unexpected_error(mocker, mock_session, fake_redis_scripts):
    admin_user = User(id=1, username="admin", admin=True)
    mocker.patch(
        "app.modules.admin.router.handle_pending_payment",
        new_callable=AsyncMock,
        side_effect=RuntimeError("Database connection dropped"),
    )

    with pytest.raises(HTTPException) as exc_info:
        await confirm_payment(
            order_id=10,
            payment_id=20,
            session=mock_session,
            current_user=admin_user,
            redis_scripts=fake_redis_scripts,
        )

    assert exc_info.value.status_code == status.HTTP_500_INTERNAL_SERVER_ERROR
    mock_session.rollback.assert_awaited_once()
