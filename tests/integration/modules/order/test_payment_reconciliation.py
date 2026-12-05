import pytest
from functools import partial

from app.db.redis_script import RedisScripts
from app.worker import Worker
from app.modules.order.handlers import handle_payment
from app.modules.order.models import Order, PaymentIntent, OrderStatus, SMSTransaction
from app.modules.order.queue_manager import MessageQueue, ConsumerGroup
from app.modules.users.models import User
from app.core.config import get_settings


@pytest.mark.asyncio
async def test_payment_reconciliation_workflow_success(db_session, real_redis):
    """
    Integration Test: Payment Reconciliation Workflow (Happy Path)
    Flow: Redis Streams -> Worker Consumer -> Payment Handler -> PostgreSQL & Redis SREM Release
    """
    reserved_amount = 1520005
    base_amount = 1520000

    user = User(
        telegram_id=987654321,
        name="Integration User",
        is_active=True,
    )
    db_session.add(user)
    await db_session.flush()

    order = Order(
        user_id=user.id,
        amount=base_amount,
        status=OrderStatus.PENDING,
    )
    db_session.add(order)
    await db_session.flush()

    payment_intent = PaymentIntent(
        order_id=order.id,
        status=OrderStatus.PENDING,
        base_amount=base_amount,
        exact_amount=reserved_amount,
    )
    db_session.add(payment_intent)

    sms_tx = SMSTransaction(
        sms_amount=reserved_amount,
        sms_inventory=50000000,
        sms_date="1405.03.12",
        sms_time="11:45",
        webhook_payload={"raw": "واریز پول به حساب شما نشست"},
    )
    db_session.add(sms_tx)
    await db_session.commit()
    sms_tx_id = sms_tx.id

    redis_scripts = RedisScripts(real_redis)
    await real_redis.sadd(redis_scripts.pending_key, str(reserved_amount))

    queue = MessageQueue(real_redis, stream_name="pending_orders_queue")
    await queue.enqueue({
        "amount": reserved_amount,
        "transaction_id": sms_tx_id,
        "trace_id": "tx_rec_integ_999",
        "type": "payment",
    })

    group_name = "integration_reconcile_group"
    worker_id = "reconciler_worker_1"
    worker = Worker(queue=queue, group_name=group_name, worker_id=worker_id)
    worker.consumer = await ConsumerGroup.create(
        queue=queue,
        group_name=group_name,
        consumer_name=worker_id,
    )
    dependencies_handler = partial(handle_payment, redis_scripts=redis_scripts)
    worker.register_handler("payment", dependencies_handler)

    await worker._process_batch()

    await db_session.refresh(payment_intent)
    await db_session.refresh(order)
    assert payment_intent.status == OrderStatus.PAID
    assert order.status == OrderStatus.PAID
    assert payment_intent.sms_transaction_id == sms_tx_id

    assert not await real_redis.sismember(redis_scripts.pending_key, str(reserved_amount))

    pending_info = await worker.consumer.get_pending_summary()
    assert pending_info["count"] == 0


@pytest.mark.asyncio
async def test_payment_reconciliation_idempotent_duplicate_sms(db_session, real_redis):
    """
    Integration Test: Idempotent Replay Handling
    Flow: Duplicate payment message for already processed SMS -> Skip release & ACK
    """
    reserved_amount = 1530005
    base_amount = 1530000

    user = User(telegram_id=987654322, name="Idempotent User", is_active=True)
    db_session.add(user)
    await db_session.flush()

    order = Order(user_id=user.id, amount=base_amount, status=OrderStatus.PENDING)
    db_session.add(order)
    await db_session.flush()

    payment_intent = PaymentIntent(
        order_id=order.id,
        status=OrderStatus.PENDING,
        base_amount=base_amount,
        exact_amount=reserved_amount,
    )
    db_session.add(payment_intent)

    sms_tx = SMSTransaction(
        sms_amount=reserved_amount,
        sms_inventory=60000000,
        sms_date="1405.03.12",
        sms_time="12:00",
        webhook_payload={"raw": "واریز پول مجدد"},
    )
    db_session.add(sms_tx)
    await db_session.commit()
    sms_tx_id = sms_tx.id

    redis_scripts = RedisScripts(real_redis)
    await real_redis.sadd(redis_scripts.pending_key, str(reserved_amount))

    queue = MessageQueue(real_redis, stream_name="pending_orders_queue")
    worker = Worker(queue=queue, group_name="integration_idempotent_group", worker_id="idempotent_worker_1")
    worker.consumer = await ConsumerGroup.create(
        queue=queue,
        group_name="integration_idempotent_group",
        consumer_name="idempotent_worker_1",
    )
    dependencies_handler = partial(handle_payment, redis_scripts=redis_scripts)
    worker.register_handler("payment", dependencies_handler)

    await queue.enqueue({
        "amount": reserved_amount,
        "transaction_id": sms_tx_id,
        "trace_id": "tx_first_attempt",
        "type": "payment",
    })
    await worker._process_batch()

    await db_session.refresh(payment_intent)
    assert payment_intent.status == OrderStatus.PAID
    assert payment_intent.sms_transaction_id == sms_tx_id
    assert not await real_redis.sismember(redis_scripts.pending_key, str(reserved_amount))

    await queue.enqueue({
        "amount": reserved_amount,
        "transaction_id": sms_tx_id,
        "trace_id": "tx_duplicate_replay",
        "type": "payment",
    })
    await worker._process_batch()

    await db_session.refresh(payment_intent)
    assert payment_intent.status == OrderStatus.PAID
    assert payment_intent.sms_transaction_id == sms_tx_id
    assert not await real_redis.sismember(redis_scripts.pending_key, str(reserved_amount))

    pending_info = await worker.consumer.get_pending_summary()
    assert pending_info["count"] == 0


@pytest.mark.asyncio
async def test_payment_reconciliation_missing_transaction_id_fails(db_session, real_redis):
    """
    Integration Test: Missing transaction_id Error Flow
    Flow: Stream message missing transaction_id -> Handler Critical Reject -> DB Rollback
    """
    reserved_amount = 1540005
    base_amount = 1540000

    user = User(telegram_id=987654323, name="Missing Tx User", is_active=True)
    db_session.add(user)
    await db_session.flush()

    order = Order(user_id=user.id, amount=base_amount, status=OrderStatus.PENDING)
    db_session.add(order)
    await db_session.flush()

    payment_intent = PaymentIntent(
        order_id=order.id,
        status=OrderStatus.PENDING,
        base_amount=base_amount,
        exact_amount=reserved_amount,
    )
    db_session.add(payment_intent)
    await db_session.commit()

    redis_scripts = RedisScripts(real_redis)
    await real_redis.sadd(redis_scripts.pending_key, str(reserved_amount))

    queue = MessageQueue(real_redis, stream_name="pending_orders_queue")
    worker = Worker(queue=queue, group_name="integration_missing_tx_group", worker_id="missing_tx_worker_1")
    worker.consumer = await ConsumerGroup.create(
        queue=queue,
        group_name="integration_missing_tx_group",
        consumer_name="missing_tx_worker_1",
    )
    dependencies_handler = partial(handle_payment, redis_scripts=redis_scripts)
    worker.register_handler("payment", dependencies_handler)

    await queue.enqueue({
        "amount": reserved_amount,
        "trace_id": "tx_missing_tx_id",
        "type": "payment",
    })

    await worker._process_batch()

    await db_session.refresh(payment_intent)
    await db_session.refresh(order)
    assert payment_intent.status == OrderStatus.PENDING
    assert order.status == OrderStatus.PENDING
    assert payment_intent.sms_transaction_id is None
    assert await real_redis.sismember(redis_scripts.pending_key, str(reserved_amount))
