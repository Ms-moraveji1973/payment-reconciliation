import pytest
from unittest.mock import AsyncMock, MagicMock
from redis.exceptions import RedisError

from app.modules.order.handlers import handle_payment
from app.modules.order.exceptions import (
    IgnoreAndAckMessage,
    CriticalRejectMessage,
    PaymentIntentNotFoundError,
    DuplicatePaymentIntentError,
)
from app.modules.order.queue_manager import Message


@pytest.mark.asyncio
async def test_handle_payment_success(mocker, fake_redis, fake_redis_scripts):
    mock_process = mocker.patch("app.modules.order.handlers.process_pending_payment", new_callable=AsyncMock)
    mock_payment = MagicMock()
    mock_process.return_value = (mock_payment, True)

    mock_session = AsyncMock()
    mock_session_local = MagicMock()
    mock_session_local.return_value.__aenter__.return_value = mock_session
    mock_session_local.return_value.__aexit__ = AsyncMock()
    mocker.patch("app.modules.order.handlers.SessionLocal", mock_session_local)

    await fake_redis.sadd(fake_redis_scripts.pending_key, "1520000")

    fake_message = Message(
        id="100-0",
        stream="pending_orders_queue",
        data={"amount": 1520000, "transaction_id": 42, "type": "payment"},
    )

    result = await handle_payment(fake_message, fake_redis_scripts)

    assert result is True
    mock_process.assert_awaited_once_with(1520000, 42, mock_session)
    mock_session.commit.assert_awaited_once()
    assert not await fake_redis.sismember(fake_redis_scripts.pending_key, "1520000")


@pytest.mark.asyncio
async def test_handle_payment_duplicate_sms_skips_redis_release(mocker, fake_redis, fake_redis_scripts):
    mock_process = mocker.patch("app.modules.order.handlers.process_pending_payment", new_callable=AsyncMock)
    mock_payment = MagicMock()
    mock_process.return_value = (mock_payment, False)

    mock_session = AsyncMock()
    mock_session_local = MagicMock()
    mock_session_local.return_value.__aenter__.return_value = mock_session
    mock_session_local.return_value.__aexit__ = AsyncMock()
    mocker.patch("app.modules.order.handlers.SessionLocal", mock_session_local)

    await fake_redis.sadd(fake_redis_scripts.pending_key, "1520000")

    fake_message = Message(
        id="100-1",
        stream="pending_orders_queue",
        data={"amount": 1520000, "transaction_id": 42, "type": "payment"},
    )

    result = await handle_payment(fake_message, fake_redis_scripts)

    assert result is True
    mock_process.assert_awaited_once_with(1520000, 42, mock_session)
    mock_session.commit.assert_awaited_once()
    assert await fake_redis.sismember(fake_redis_scripts.pending_key, "1520000")


@pytest.mark.asyncio
async def test_handle_payment_redis_release_error_does_not_fail_committed_payment(
    mocker, fake_redis_scripts
):
    mock_process = mocker.patch("app.modules.order.handlers.process_pending_payment", new_callable=AsyncMock)
    mock_process.return_value = (MagicMock(), True)

    mock_session = AsyncMock()
    mock_session_local = MagicMock()
    mock_session_local.return_value.__aenter__.return_value = mock_session
    mock_session_local.return_value.__aexit__ = AsyncMock()
    mocker.patch("app.modules.order.handlers.SessionLocal", mock_session_local)

    mocker.patch.object(fake_redis_scripts, "release_amount", side_effect=RedisError("Redis unavailable"))

    fake_message = Message(
        id="100-2",
        stream="pending_orders_queue",
        data={"amount": 1520000, "transaction_id": 43, "type": "payment"},
    )

    result = await handle_payment(fake_message, fake_redis_scripts)

    assert result is True
    mock_session.commit.assert_awaited_once()


@pytest.mark.asyncio
async def test_handle_payment_no_result_found(mocker, fake_redis_scripts):
    mocker.patch(
        "app.modules.order.handlers.process_pending_payment",
        side_effect=PaymentIntentNotFoundError("not found in DB"),
    )
    mock_session = AsyncMock()
    mock_session_local = MagicMock()
    mock_session_local.return_value.__aenter__.return_value = mock_session
    mock_session_local.return_value.__aexit__ = AsyncMock(return_value=False)
    mocker.patch("app.modules.order.handlers.SessionLocal", mock_session_local)

    fake_message = Message(
        id="101-0",
        stream="pending_orders_queue",
        data={"amount": 1520000, "transaction_id": 42},
    )

    with pytest.raises(IgnoreAndAckMessage, match="not found in DB"):
        await handle_payment(fake_message, fake_redis_scripts)

    mock_session.rollback.assert_awaited_once()


@pytest.mark.asyncio
async def test_handle_payment_multiple_results_found(mocker, fake_redis_scripts):
    mocker.patch(
        "app.modules.order.handlers.process_pending_payment",
        side_effect=DuplicatePaymentIntentError("Duplicate amounts"),
    )
    mock_session = AsyncMock()
    mock_session_local = MagicMock()
    mock_session_local.return_value.__aenter__.return_value = mock_session
    mock_session_local.return_value.__aexit__ = AsyncMock(return_value=False)
    mocker.patch("app.modules.order.handlers.SessionLocal", mock_session_local)

    fake_message = Message(
        id="102-0",
        stream="pending_orders_queue",
        data={"amount": 1520000, "transaction_id": 42},
    )

    with pytest.raises(CriticalRejectMessage, match="Duplicate amounts found"):
        await handle_payment(fake_message, fake_redis_scripts)

    mock_session.rollback.assert_awaited_once()


@pytest.mark.asyncio
async def test_handle_payment_unexpected_exception(mocker, fake_redis_scripts):
    mocker.patch(
        "app.modules.order.handlers.process_pending_payment",
        side_effect=RuntimeError("Database connection lost"),
    )
    mock_session = AsyncMock()
    mock_session_local = MagicMock()
    mock_session_local.return_value.__aenter__.return_value = mock_session
    mock_session_local.return_value.__aexit__ = AsyncMock(return_value=False)
    mocker.patch("app.modules.order.handlers.SessionLocal", mock_session_local)

    fake_message = Message(
        id="103-0",
        stream="pending_orders_queue",
        data={"amount": 1520000, "transaction_id": 42},
    )

    with pytest.raises(CriticalRejectMessage, match="Unexpected error"):
        await handle_payment(fake_message, fake_redis_scripts)

    mock_session.rollback.assert_awaited_once()
