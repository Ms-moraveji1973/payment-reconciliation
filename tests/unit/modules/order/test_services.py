import asyncio
import math
import pytest
from unittest.mock import AsyncMock, MagicMock
from pydantic import ValidationError
from sqlalchemy.exc import IntegrityError, NoResultFound, MultipleResultsFound
from redis.exceptions import RedisError

from app.core.config import get_settings
from app.core.exceptions import DatabaseError
from app.db.redis_script import _pick_probe_params
from app.modules.order.schema import OrderSchema
from app.modules.order.service import (
    AmountSource,
    OrderStatus,
    create_order_service,
    create_outbox_event_service,
    create_transaction_service,
    delete_order_service,
    get_all_orders,
    get_order_service,
    get_pending_orders,
    get_unique_amount,
    get_unique_amount_from_postgres,
    handle_transaction_service,
    parse_sms_transaction,
    process_pending_payment,
)
from app.modules.order.exceptions import (
    DuplicateOutboxEventError,
    DuplicatePaymentIntentError,
    DuplicateSMSTransactionError,
    DuplicateUniqueAmountError,
    InvalidSMSDataError,
    OrderCannotBeDeletedError,
    OrderNotFoundError,
    PaymentIntentNotFoundError,
)


@pytest.mark.parametrize("window", [1, 2, 3, 10, 500, 1000])
def test_pick_probe_params_coprime_stride(window):
    for _ in range(25):
        start, stride = _pick_probe_params(window)
        assert 0 <= start < window
        assert 1 <= stride <= max(1, window - 1)
        assert math.gcd(stride, window) == 1


def test_order_schema_dynamic_bounds():
    settings = get_settings()
    valid_min = OrderSchema(amount=settings.MIN_ORDER_AMOUNT)
    valid_large = OrderSchema(amount=500_000_000)
    assert valid_min.amount == settings.MIN_ORDER_AMOUNT
    assert valid_large.amount == 500_000_000

    with pytest.raises(ValidationError):
        OrderSchema(amount=settings.MIN_ORDER_AMOUNT - 1)

    with pytest.raises(ValidationError):
        OrderSchema(amount=settings.MAX_ORDER_AMOUNT + 1)


@pytest.mark.asyncio
async def test_get_unique_amount_concurrency(fake_redis, fake_redis_scripts, mock_session, mocker):
    mocker.patch("app.modules.order.service.get_unique_amount_from_postgres", return_value=None)

    base_amount = 1_500_000
    window = 30
    tasks = [
        get_unique_amount(mock_session, fake_redis, fake_redis_scripts, base_amount=base_amount, window=window)
        for _ in range(50)
    ]
    results = await asyncio.gather(*tasks)

    successful_amounts = [amount for amount in results if amount is not None]
    failed_requests = [amount for amount in results if amount is None]

    assert len(successful_amounts) == 30
    assert len(failed_requests) == 20
    assert len(set(successful_amounts)) == 30
    assert all(base_amount + 1 <= int(a) <= base_amount + window for a in successful_amounts)
    assert all(a.source == AmountSource.REDIS for a in successful_amounts)
    assert await fake_redis.scard(fake_redis_scripts.pending_key) == 30


@pytest.mark.asyncio
async def test_get_unique_amount_overlapping_base_amounts_no_collision(fake_redis, fake_redis_scripts, mock_session, mocker):
    mocker.patch("app.modules.order.service.get_unique_amount_from_postgres", return_value=None)

    tasks = [
        get_unique_amount(mock_session, fake_redis, fake_redis_scripts, base_amount=1_000_000, window=50)
        for _ in range(30)
    ] + [
        get_unique_amount(mock_session, fake_redis, fake_redis_scripts, base_amount=1_000_020, window=50)
        for _ in range(30)
    ]
    results = await asyncio.gather(*tasks)
    successful = [int(r) for r in results if r is not None]
    assert len(successful) == 60
    assert len(set(successful)) == 60


@pytest.mark.asyncio
async def test_get_unique_amount_fallback_on_redis_error(fake_redis, fake_redis_scripts, mock_session, mocker):
    mocker.patch.object(fake_redis_scripts, "acquire_amount", side_effect=RedisError("Redis down"))
    mock_unique_amount = mocker.patch(
        "app.modules.order.service.get_unique_amount_from_postgres",
        return_value=2_500_042,
    )

    amount = await get_unique_amount(
        mock_session,
        fake_redis,
        fake_redis_scripts,
        base_amount=2_500_000,
        window=500,
    )

    assert amount == 2_500_042
    assert amount.source == AmountSource.POSTGRES
    mock_unique_amount.assert_awaited_once_with(mock_session, base_amount=2_500_000, window=500)


@pytest.mark.asyncio
async def test_get_unique_amount_fallback_when_redis_window_exhausted(
    fake_redis, fake_redis_scripts, mock_session, mocker
):
    mocker.patch.object(fake_redis_scripts, "acquire_amount", return_value=None)
    mock_unique_amount = mocker.patch(
        "app.modules.order.service.get_unique_amount_from_postgres",
        return_value=1_500_010,
    )

    amount = await get_unique_amount(
        mock_session,
        fake_redis,
        fake_redis_scripts,
        base_amount=1_500_000,
        window=500,
    )

    assert amount == 1_500_010
    assert amount.source == AmountSource.POSTGRES
    mock_unique_amount.assert_awaited_once_with(mock_session, base_amount=1_500_000, window=500)


@pytest.mark.asyncio
async def test_create_order_success(fake_redis, fake_redis_scripts, mock_session, fake_user_data):
    base_amount = 2_000_000
    order = await create_order_service(fake_user_data, base_amount, mock_session, fake_redis, fake_redis_scripts)

    assert order is not None
    assert order.user_id == fake_user_data.id
    assert order.amount == base_amount
    assert order.payment_intent.status == OrderStatus.PENDING
    assert order.payment_intent.base_amount == base_amount
    assert base_amount + 1 <= order.payment_intent.exact_amount <= base_amount + get_settings().UNIQUE_AMOUNT_WINDOW
    assert getattr(order, "_allocation_source") == AmountSource.REDIS
    assert await fake_redis.sismember(fake_redis_scripts.pending_key, str(order.payment_intent.exact_amount))


@pytest.mark.asyncio
async def test_create_order_price_collision_self_heals_and_retries(
    fake_redis, fake_redis_scripts, mock_session, fake_user_data, mocker
):
    attempts = 0

    async def fake_acquire_with_sadd(base_amount, window=None):
        nonlocal attempts
        attempts += 1
        val = 2_000_001 if attempts == 1 else 2_000_002
        await fake_redis.sadd(fake_redis_scripts.pending_key, str(val))
        return val

    mocker.patch.object(fake_redis_scripts, "acquire_amount", side_effect=fake_acquire_with_sadd)
    mock_session.flush = AsyncMock(
        side_effect=[
            IntegrityError("stmt", "params", Exception('duplicate key value violates unique constraint "idx_pending_price"')),
            None,
        ]
    )

    order = await create_order_service(fake_user_data, 2_000_000, mock_session, fake_redis, fake_redis_scripts)

    assert order is not None
    assert order.payment_intent.exact_amount == 2_000_002
    # Colliding 2_000_001 remains in pending_amounts (self-healing)
    assert await fake_redis.sismember(fake_redis_scripts.pending_key, "2000001")
    assert await fake_redis.sismember(fake_redis_scripts.pending_key, "2000002")


@pytest.mark.asyncio
async def test_create_order_price_collision_exhausted_raises_duplicate(
    fake_redis, fake_redis_scripts, mock_session, fake_user_data, mocker
):
    mock_session.flush = AsyncMock(
        side_effect=IntegrityError(
            "stmt",
            "params",
            Exception('duplicate key value violates unique constraint "idx_pending_price"'),
        )
    )

    with pytest.raises(DuplicateUniqueAmountError, match=r"Duplicate unique amount"):
        await create_order_service(
            fake_user_data,
            1_510_000,
            mock_session,
            fake_redis,
            fake_redis_scripts,
            max_retries=2,
        )


@pytest.mark.asyncio
async def test_create_order_non_collision_integrity_error_releases_redis(
    fake_redis, fake_redis_scripts, mock_session, fake_user_data
):
    mock_session.flush = AsyncMock(
        side_effect=IntegrityError("stmt", "params", Exception("foreign key violation on user_id"))
    )

    with pytest.raises(DatabaseError, match=r"Database integrity error occurred"):
        await create_order_service(fake_user_data, 1_510_000, mock_session, fake_redis, fake_redis_scripts)

    assert await fake_redis.scard(fake_redis_scripts.pending_key) == 0


@pytest.mark.asyncio
async def test_create_order_no_free_amount(fake_redis, fake_redis_scripts, mock_session, fake_user_data, mocker):
    mocker.patch("app.modules.order.service.get_unique_amount", return_value=None)
    order = await create_order_service(fake_user_data, 1_510_000, mock_session, fake_redis, fake_redis_scripts)
    assert order is None


@pytest.mark.parametrize(
    "sms, expected_type",
    [
        pytest.param("", type(None), id="none_type_test"),
        pytest.param(
            "بلو \nواریز پول\nمحمد عزیز\n1760021ریال به حساب شما نشست.\nموجودی: ۱۲۴۱۲۴۲۲۱۰ ریال\n۱۱:۴۸\n۱۴۰۵.۰۳.۱۲",
            dict,
            id="dict_type_test",
        ),
    ],
)
def test_parse_sms_transaction(sms, expected_type):
    parse_sms = parse_sms_transaction(sms)
    assert isinstance(parse_sms, expected_type)


@pytest.mark.asyncio
async def test_processing_pending_payment(mock_session, amount=1219518):
    existing_result = MagicMock()
    existing_result.scalar_one_or_none.return_value = None

    payment_result = MagicMock()
    payment_result.scalar_one.side_effect = NoResultFound("stmt", "params", Exception("DB constraint violated"))

    mock_session.execute.side_effect = [existing_result, payment_result]

    with pytest.raises(PaymentIntentNotFoundError, match="Payment intent for amount 1219518 not found"):
        await process_pending_payment(amount, sms_transaction_id=99, session=mock_session)


@pytest.mark.asyncio
async def test_handle_transaction(mocker, mock_session, fake_redis):
    fake_sms_data = {"trace_id": "398xmm38b3jx-12382"}
    mocker_create_tra = mocker.patch("app.modules.order.service.create_transaction_service", new_callable=AsyncMock)
    fake_transaction = MagicMock()
    fake_transaction.id = 131
    fake_transaction.sms_amount = 2319512
    fake_transaction.trace_id = fake_sms_data["trace_id"]
    mocker_create_tra.return_value = fake_transaction

    transaction_data = {
        "transaction_id": fake_transaction.id,
        "trace_id": fake_transaction.trace_id,
        "amount": fake_transaction.sms_amount,
        "type": "payment",
    }

    mocker_outbox = mocker.patch("app.modules.order.service.create_outbox_event_service", new_callable=AsyncMock)
    mocker_outbox_instance = MagicMock()
    mocker_outbox_instance.data = transaction_data
    mocker_outbox.return_value = mocker_outbox_instance

    handle_transaction = await handle_transaction_service(fake_sms_data, mock_session, fake_redis)

    assert handle_transaction["status"] == "accepted"
    assert handle_transaction["transaction_id"] == 131

    mocker_outbox.assert_awaited_once_with(mock_session, transaction_data)
    mock_session.commit.assert_awaited_once()


@pytest.mark.asyncio
async def test_get_pending_orders(mock_session, limit=1):
    fake_payment = MagicMock()
    fake_payment.id = 12
    fake_payment.status = "PENDING"

    fake_order = MagicMock()
    fake_order.id = 16
    fake_order.amount = 2319512
    fake_order.status = "PENDING"
    fake_order.created_at = "2026/08/1"
    fake_order.user = "luis hamilton"

    fake_payment.order = fake_order

    mock_result = MagicMock()
    mock_session.execute.return_value = mock_result
    mock_result.scalars.return_value.all.return_value = [fake_payment]
    pendign_orders = await get_pending_orders(mock_session, limit, 0)

    assert pendign_orders["next_cursor"] == 12
    assert len(pendign_orders["orders"]) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "sms_data, expected",
    [
        pytest.param(
            {
                "sms_amount": None,
                "sms_time": 2341,
                "sms_date": "sakldjfa",
                "sms_inventory": 2312,
                "webhook_payload": "alsdkfjasldfj",
            },
            pytest.raises(InvalidSMSDataError, match="error_missing_fields"),
            id="none_amount",
        ),
        pytest.param(
            {
                "sms_amount": 2341,
                "sms_time": None,
                "sms_date": "sakldjfa",
                "sms_inventory": 2312,
                "webhook_payload": "alsdkfjasldfj",
            },
            pytest.raises(InvalidSMSDataError, match="error_missing_fields"),
            id="none_payload",
        ),
    ],
)
async def test_create_transaction_service(mock_session, sms_data, expected):
    with expected:
        await create_transaction_service(sms_data, mock_session)

    mock_session.add.assert_not_called()


@pytest.mark.asyncio
async def test_get_order_service_found(mock_session):
    fake_order = MagicMock()
    fake_order.id = 10
    fake_order.user_id = 1

    mock_result = MagicMock()
    mock_result.scalars.return_value.first.return_value = fake_order
    mock_session.execute.return_value = mock_result

    order = await get_order_service(order_id=10, user_id=1, session=mock_session)
    assert order == fake_order


@pytest.mark.asyncio
async def test_get_order_service_not_found(mock_session):
    mock_result = MagicMock()
    mock_result.scalars.return_value.first.return_value = None
    mock_session.execute.return_value = mock_result

    order = await get_order_service(order_id=999, user_id=1, session=mock_session)
    assert order is None


@pytest.mark.asyncio
async def test_get_all_orders(mock_session, fake_user_data):
    fake_order1 = MagicMock()
    fake_order2 = MagicMock()

    mock_result = MagicMock()
    mock_result.scalars.return_value.all.return_value = [fake_order1, fake_order2]
    mock_session.execute.return_value = mock_result

    orders = await get_all_orders(fake_user_data, mock_session)
    assert len(orders) == 2
    assert orders == [fake_order1, fake_order2]


@pytest.mark.asyncio
async def test_get_unique_amount_from_postgres_with_base_amount(mock_session):
    mock_result = MagicMock()
    mock_result.scalar_one_or_none.return_value = 1510042
    mock_session.execute.return_value = mock_result

    amount = await get_unique_amount_from_postgres(mock_session, base_amount=1510000, window=200)
    assert amount == 1510042
    mock_session.execute.assert_awaited_once()
    call_params = mock_session.execute.await_args[0][1]
    assert call_params == {"start_val": 1510001, "end_val": 1510200}


@pytest.mark.asyncio
async def test_get_unique_amount_from_postgres_bigint(mock_session):
    large_base = 3_500_000_000
    mock_result = MagicMock()
    mock_result.scalar_one_or_none.return_value = large_base + 77
    mock_session.execute.return_value = mock_result

    amount = await get_unique_amount_from_postgres(mock_session, base_amount=large_base, window=500)
    assert amount == large_base + 77
    compiled_sql = str(mock_session.execute.await_args[0][0].text)
    assert "AS bigint" in compiled_sql


@pytest.mark.asyncio
async def test_create_order_fallback_postgres_success(
    fake_redis, fake_redis_scripts, mock_session, fake_user_data, mocker
):
    mocker.patch.object(fake_redis_scripts, "acquire_amount", side_effect=RedisError("Redis unavailable"))
    release_spy = mocker.spy(fake_redis_scripts, "release_amount")

    mocker.patch(
        "app.modules.order.service.get_unique_amount_from_postgres",
        return_value=1510025,
    )

    order = await create_order_service(fake_user_data, 1510000, mock_session, fake_redis, fake_redis_scripts)

    assert order is not None
    assert order.payment_intent.exact_amount == 1510025
    assert order.amount == 1510000
    assert getattr(order, "_allocation_source") == AmountSource.POSTGRES
    release_spy.assert_not_called()


@pytest.mark.asyncio
async def test_create_order_fallback_postgres_collision_and_retry(
    fake_redis, fake_redis_scripts, mock_session, fake_user_data, mocker
):
    mocker.patch.object(fake_redis_scripts, "acquire_amount", side_effect=RedisError("Redis unavailable"))
    release_spy = mocker.spy(fake_redis_scripts, "release_amount")

    mock_postgres = mocker.patch(
        "app.modules.order.service.get_unique_amount_from_postgres",
        side_effect=[1510001, 1510002],
    )
    mock_session.flush = AsyncMock(
        side_effect=[
            IntegrityError("stmt", "params", Exception('unique constraint "idx_pending_price"')),
            None,
        ]
    )

    order = await create_order_service(
        fake_user_data,
        1510000,
        mock_session,
        fake_redis,
        fake_redis_scripts,
        max_retries=3,
    )

    assert order is not None
    assert order.payment_intent.exact_amount == 1510002
    assert mock_postgres.call_count == 2
    release_spy.assert_not_called()


@pytest.mark.asyncio
async def test_create_order_fallback_postgres_exhausted_retries(
    fake_redis, fake_redis_scripts, mock_session, fake_user_data, mocker
):
    mocker.patch.object(fake_redis_scripts, "acquire_amount", side_effect=RedisError("Redis unavailable"))
    release_spy = mocker.spy(fake_redis_scripts, "release_amount")

    mocker.patch(
        "app.modules.order.service.get_unique_amount_from_postgres",
        side_effect=[1510001, 1510002, 1510003],
    )
    mock_session.flush = AsyncMock(
        side_effect=IntegrityError("stmt", "params", Exception('unique constraint "idx_pending_price"'))
    )

    with pytest.raises(DuplicateUniqueAmountError, match=r"Duplicate unique amount"):
        await create_order_service(
            fake_user_data,
            1510000,
            mock_session,
            fake_redis,
            fake_redis_scripts,
            max_retries=3,
        )

    release_spy.assert_not_called()


@pytest.mark.asyncio
async def test_process_pending_payment_multiple_results_found(mock_session):
    existing_result = MagicMock()
    existing_result.scalar_one_or_none.return_value = None

    payment_result = MagicMock()
    payment_result.scalar_one.side_effect = MultipleResultsFound("Duplicate rows")

    mock_session.execute.side_effect = [existing_result, payment_result]

    with pytest.raises(DuplicatePaymentIntentError, match="Multiple payment intents found"):
        await process_pending_payment(1520000, sms_transaction_id=99, session=mock_session)


@pytest.mark.asyncio
async def test_process_pending_payment_success(mock_session):
    payment = MagicMock()
    payment.status = OrderStatus.PENDING
    payment.is_expired = False
    payment.order = MagicMock()
    payment.order.status = OrderStatus.PENDING

    existing_result = MagicMock()
    existing_result.scalar_one_or_none.return_value = None

    payment_result = MagicMock()
    payment_result.scalar_one.return_value = payment

    mock_session.execute.side_effect = [existing_result, payment_result]

    result_payment, is_new = await process_pending_payment(1520000, sms_transaction_id=77, session=mock_session)
    assert is_new is True
    assert result_payment.status == OrderStatus.PAID
    assert result_payment.order.status == OrderStatus.PAID
    assert result_payment.sms_transaction_id == 77
    mock_session.flush.assert_awaited_once()


@pytest.mark.asyncio
async def test_process_pending_payment_missing_transaction_id(mock_session):
    with pytest.raises(InvalidSMSDataError, match="transaction_id is required"):
        await process_pending_payment(1520000, sms_transaction_id=None, session=mock_session)

    with pytest.raises(InvalidSMSDataError, match="transaction_id is required"):
        await process_pending_payment(1520000, sms_transaction_id=0, session=mock_session)


@pytest.mark.asyncio
async def test_process_pending_payment_already_processed_idempotent(mock_session):
    already_processed = MagicMock()
    already_processed.order_id = 456

    existing_result = MagicMock()
    existing_result.scalar_one_or_none.return_value = already_processed
    mock_session.execute.return_value = existing_result

    result_payment, is_new = await process_pending_payment(1520000, sms_transaction_id=88, session=mock_session)
    assert is_new is False
    assert result_payment == already_processed
    mock_session.flush.assert_not_called()


@pytest.mark.asyncio
async def test_create_outbox_event_service_success(mock_session):
    data = {"amount": 1500000, "trace_id": "tx_xyz"}
    event = await create_outbox_event_service(mock_session, data)

    mock_session.add.assert_called_once()
    mock_session.flush.assert_awaited_once()
    assert event.data == data


@pytest.mark.asyncio
async def test_create_outbox_event_service_missing_data(mock_session):
    with pytest.raises(InvalidSMSDataError, match="error_missing"):
        await create_outbox_event_service(mock_session, {})


@pytest.mark.asyncio
async def test_create_outbox_event_service_integrity_error(mock_session):
    mock_session.flush.side_effect = IntegrityError("stmt", "params", Exception("DB constraint violated"))
    with pytest.raises(DuplicateOutboxEventError, match="error_duplicate_event"):
        await create_outbox_event_service(mock_session, {"amount": 100})


@pytest.mark.asyncio
async def test_create_transaction_service_success(mock_session):
    valid_sms_data = {
        "sms_amount": 1500000,
        "sms_inventory": 25000000,
        "sms_date": "1405.03.12",
        "sms_time": "12:30",
        "webhook_payload": "valid raw content",
    }
    tx = await create_transaction_service(valid_sms_data, mock_session)

    mock_session.add.assert_called_once()
    mock_session.flush.assert_awaited_once()
    assert tx.sms_amount == 1500000
    assert tx.sms_date == "1405.03.12"


@pytest.mark.asyncio
async def test_create_transaction_service_duplicate_integrity_error(mock_session):
    mock_session.flush.side_effect = IntegrityError("stmt", "params", Exception("Duplicate SMS constraint"))
    valid_sms_data = {
        "sms_amount": 1500000,
        "sms_inventory": 25000000,
        "sms_date": "1405.03.12",
        "sms_time": "12:30",
        "webhook_payload": "valid raw content",
    }
    with pytest.raises(DuplicateSMSTransactionError, match="error_duplicate_transaction"):
        await create_transaction_service(valid_sms_data, mock_session)


@pytest.mark.asyncio
async def test_process_pending_payment_expired_moves_to_reviewed(mock_session):
    payment = MagicMock()
    payment.status = OrderStatus.PENDING
    payment.is_expired = True
    payment.order = MagicMock()
    payment.order.status = OrderStatus.PENDING

    existing_result = MagicMock()
    existing_result.scalar_one_or_none.return_value = None

    payment_result = MagicMock()
    payment_result.scalar_one.return_value = payment

    mock_session.execute.side_effect = [existing_result, payment_result]

    result_payment, is_new = await process_pending_payment(1520000, sms_transaction_id=88, session=mock_session)
    assert is_new is True
    assert result_payment.status == OrderStatus.REVIEWED
    assert result_payment.order.status == OrderStatus.REVIEWED
    assert result_payment.sms_transaction_id == 88
    mock_session.flush.assert_awaited_once()


@pytest.mark.asyncio
async def test_delete_order_service_pending_cancels_and_attaches_released_amount(mock_session):
    order = MagicMock()
    order.status = OrderStatus.PENDING
    payment = MagicMock()
    payment.status = OrderStatus.PENDING
    payment.exact_amount = 1520000
    payment.order = order

    result = MagicMock()
    result.scalar_one_or_none.return_value = payment
    mock_session.execute.return_value = result

    cancelled_order = await delete_order_service(order_id=10, user_id=2, session=mock_session)
    assert cancelled_order is order
    assert payment.status == OrderStatus.FAILED
    assert order.status == OrderStatus.FAILED
    assert getattr(cancelled_order, "_released_amount") == 1520000
    mock_session.flush.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [OrderStatus.PAID, OrderStatus.REVIEWED, OrderStatus.EXPIRED])
async def test_delete_order_service_disallowed_status_raises_conflict(mock_session, status):
    payment = MagicMock()
    payment.status = status
    payment.order = MagicMock()

    result = MagicMock()
    result.scalar_one_or_none.return_value = payment
    mock_session.execute.return_value = result

    with pytest.raises(OrderCannotBeDeletedError):
        await delete_order_service(order_id=10, user_id=2, session=mock_session)
    mock_session.flush.assert_not_awaited()


@pytest.mark.asyncio
async def test_delete_order_service_not_found_raises(mock_session):
    result = MagicMock()
    result.scalar_one_or_none.return_value = None
    mock_session.execute.return_value = result

    with pytest.raises(OrderNotFoundError, match="Order not found"):
        await delete_order_service(order_id=10, user_id=2, session=mock_session)
    mock_session.flush.assert_not_awaited()
