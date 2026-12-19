from datetime import datetime, timedelta, timezone
from typing import Any

import redis.asyncio as redis
from redis.exceptions import RedisError
from sqlalchemy import bindparam, select, update, text
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.logger import log
from app.db.database import get_session
from .exceptions import InvalidOutboxPayload
from .models import EventStatus, OutBoxOrderEvent
from .queue_manager import MessageQueue
from app.core.config import get_settings

MAX_OUTBOX_RETRIES = 5
LOCK_TIMEOUT_MINUTES = 5


async def claim_process_events(
    session: AsyncSession,
    limit_s: int = 100,
) -> list[dict[str, Any]]:
    now = datetime.now(timezone.utc)
    stale_lock = now - timedelta(minutes=LOCK_TIMEOUT_MINUTES)

    async with session.begin():
        cte_query = (
            select(OutBoxOrderEvent.id)
            .where(
                (OutBoxOrderEvent.status == EventStatus.PENDING)
                | (
                    (OutBoxOrderEvent.status == EventStatus.PROCESSING)
                    & (OutBoxOrderEvent.locked_at < stale_lock)
                )
            )
            .order_by(OutBoxOrderEvent.created_at.asc())
            .limit(limit_s)
            .with_for_update(skip_locked=True)
            .cte("claimed_cte")
        )

        stmt = (
            update(OutBoxOrderEvent)
            .where(OutBoxOrderEvent.id == cte_query.c.id)
            .values(
                status=EventStatus.PROCESSING,
                locked_at=now,
            )
            .returning(
                OutBoxOrderEvent.id,
                OutBoxOrderEvent.data,
                OutBoxOrderEvent.retry_count,
            )
        )

        result = await session.execute(stmt)
        return [dict(row._mapping) for row in result.all()]


def validate_event_data(data: object) -> dict[str, Any]:
    if not isinstance(data, dict):
        raise InvalidOutboxPayload("Payload must be a dictionary")

    if "amount" not in data:
        raise InvalidOutboxPayload("Missing amount")

    amount = data["amount"]

    if isinstance(amount, bool) or not isinstance(amount, (int, float)):
        raise InvalidOutboxPayload("Amount must be numeric")

    if amount <= 0:
        raise InvalidOutboxPayload("Amount must be positive")

    return data


async def process_single_outbox_event(
    queue: MessageQueue,
    event: dict[str, Any],
) -> dict[str, Any]:
    event_id = event["id"]
    data = event["data"]
    retry_count = event["retry_count"] or 0

    try:
        validated_data = validate_event_data(data)
    except InvalidOutboxPayload as exc:
        try:
            await queue.enqueue_dead_letter(
                data=data,
                event_id=event_id,
                reason=str(exc),
            )
        except RedisError as redis_exc:
            log.error(
                "Failed to enqueue dead letter event",
                event_id=event_id,
                error=str(redis_exc),
            )
            attempts = retry_count + 1
            if attempts >= MAX_OUTBOX_RETRIES:
                return {
                    "id": event_id,
                    "status": EventStatus.FAILED,
                    "retry_count": attempts,
                    "last_error": f"DLQ Redis error after max retries: {redis_exc}",
                }
            return {
                "id": event_id,
                "status": EventStatus.PENDING,
                "retry_count": attempts,
                "last_error": f"Validation failed ({exc}) + DLQ Redis error: {redis_exc}",
            }

        return {
            "id": event_id,
            "status": EventStatus.FAILED,
            "retry_count": retry_count,
            "last_error": str(exc),
        }

    try:
        await queue.enqueue(validated_data)
    except RedisError as exc:
        attempts = retry_count + 1
        if attempts >= MAX_OUTBOX_RETRIES:
            log.critical(
                f"Outbox event {event_id} exceeded max retries ({MAX_OUTBOX_RETRIES}). Moving to FAILED.",
                event_id=event_id,
                error=str(exc),
            )
            return {
                "id": event_id,
                "status": EventStatus.FAILED,
                "retry_count": attempts,
                "last_error": f"Max retries ({MAX_OUTBOX_RETRIES}) reached. Last error: {exc}",
            }

        return {
            "id": event_id,
            "status": EventStatus.PENDING,
            "retry_count": attempts,
            "last_error": str(exc),
        }

    return {
        "id": event_id,
        "status": EventStatus.PUBLISHED,
        "retry_count": retry_count,
        "last_error": None,
    }


async def process_outbox_updates(
    session: AsyncSession,
    updates: list[dict[str, Any]],
) -> None:
    if not updates:
        return

    published_ids = [
        item["id"]
        for item in updates
        if item["status"] == EventStatus.PUBLISHED
    ]
    error_updates = [
        item
        for item in updates
        if item["status"] != EventStatus.PUBLISHED
    ]

    async with session.begin():
        if published_ids:
            publish_stmt = (
                update(OutBoxOrderEvent)
                .where(OutBoxOrderEvent.id.in_(published_ids))
                .values(
                    status=EventStatus.PUBLISHED,
                    locked_at=None,
                    last_error=None,
                )
            )
            await session.execute(publish_stmt)

        if error_updates:
            error_params = [
                {
                    "event_id": item["id"],
                    "status": item["status"],
                    "retry_count": item["retry_count"],
                    "last_error": item["last_error"],
                }
                for item in error_updates
            ]
            error_stmt = (
                update(OutBoxOrderEvent)
                .where(OutBoxOrderEvent.id == bindparam("event_id"))
                .values(
                    status=bindparam("status"),
                    retry_count=bindparam("retry_count"),
                    last_error=bindparam("last_error"),
                    locked_at=None,
                )
            )
            await session.execute(error_stmt, error_params, execution_options={"dml_strategy": "core_only"})

def _build_redis_failure_update(
    event_id: int,
    retry_count: int,
    error : Exception | str
) -> dict[str, Any]:
    attempts = retry_count + 1
    if attempts >= MAX_OUTBOX_RETRIES:
        log.critical(
            f"Outbox event {event_id} exceeded max retries ({MAX_OUTBOX_RETRIES}). Moving to FAILED.",
            event_id=event_id,
            error=str(error),
        )
        return {
            "id": event_id,
            "status": EventStatus.FAILED,
            "retry_count": attempts,
            "last_error": f"Max retries ({MAX_OUTBOX_RETRIES}) reached. Last error: {error}",
        }
    return {
        "id": event_id,
        "status": EventStatus.PENDING,
        "retry_count": attempts,
        "last_error": str(error),
    }


async def _handle_invalid_outbox_event(
    queue: MessageQueue,
    event_id: int,
    data: Any,
    retry_count: int,
    exc: InvalidOutboxPayload,
) -> dict[str, Any]:
    """Route malformed outbox payload to DLQ and return DB status update."""
    try:
        await queue.enqueue_dead_letter(
            data=data,
            event_id=event_id,
            reason=str(exc),
        )
    except RedisError as redis_exc:
        log.error(
            "Failed to enqueue dead letter event",
            event_id=event_id,
            error=str(redis_exc),
        )
        attempts = retry_count + 1
        if attempts >= MAX_OUTBOX_RETRIES:
            return {
                "id": event_id,
                "status": EventStatus.FAILED,
                "retry_count": attempts,
                "last_error": f"DLQ Redis error after max retries: {redis_exc}",
            }
        return {
            "id": event_id,
            "status": EventStatus.PENDING,
            "retry_count": attempts,
            "last_error": f"Validation failed ({exc}) + DLQ Redis error: {redis_exc}",
        }

    return {
        "id": event_id,
        "status": EventStatus.FAILED,
        "retry_count": retry_count,
        "last_error": str(exc),
    }


async def process_outbox_event(redis_client: redis.Redis, batch_size: int = 200,) -> int:
    async with get_session() as session:
        events = await claim_process_events(session, limit_s=batch_size)

    if not events:
        return 0

    queue = MessageQueue(redis_client)
    updates: list[dict[str, Any]] = []
    valid_events: list[dict[str, Any]] = []
    valid_payloads: list[dict[str, Any]] = []

    for event in events:
        event_id = event["id"]
        data = event["data"]
        retry_count = event["retry_count"] or 0
        try:
            validated = validate_event_data(data)
        except InvalidOutboxPayload as exc:
            updates.append(
                await _handle_invalid_outbox_event(queue, event_id, data, retry_count, exc)
            )
        else:
            valid_events.append(event)
            valid_payloads.append(validated)
        # result = await process_single_outbox_event(queue, event)
        # updates.append(result)

    if valid_events:
        try:
            results = await queue.enqueue_batch(valid_payloads)
        except RedisError as exc:
            for event in valid_events:
                updates.append(
                    _build_redis_failure_update(event["id"], event["retry_count"] or 0, exc)
                )
        else:
            for event, result in zip(valid_events, results):
                retry_count = event["retry_count"] or 0
                if isinstance(result, Exception):
                    updates.append(_build_redis_failure_update(event["id"], retry_count, result))
                else:
                    updates.append(
                        {
                            "id": event["id"],
                            "status": EventStatus.PUBLISHED,
                            "retry_count": retry_count,
                            "last_error": None,
                        }
                    )
    async with get_session() as session:
        await process_outbox_updates(session, updates)

    return len(events)


async def expire_stale_payment_intents(
    redis_client: redis.Redis,
    batch_size: int = 500,
) -> int:
    """Expire overdue PENDING payment intents and release their Redis reservations."""
    stmt = text(
        """
        WITH expired_cte AS (
            SELECT id, order_id, exact_amount
            FROM payment_intent
            WHERE status = 'PENDING'
              AND expired_at <= NOW()
            ORDER BY expired_at ASC
            LIMIT :batch_size
            FOR UPDATE SKIP LOCKED
        ),
        upd_pi AS (
            UPDATE payment_intent pi
            SET status = 'EXPIRED'
            FROM expired_cte e
            WHERE pi.id = e.id
            RETURNING pi.id, pi.order_id, pi.exact_amount
        ),
        upd_orders AS (
            UPDATE orders o
            SET status = 'EXPIRED'
            FROM upd_pi u
            WHERE o.id = u.order_id
        )
        SELECT exact_amount FROM upd_pi;
        """
    )

    async with get_session() as session:
        async with session.begin():
            result = await session.execute(stmt, {"batch_size": batch_size})
            expired_amounts = [str(row[0]) for row in result.all()]

    if not expired_amounts:
        return 0

    pending_key = get_settings().REDIS_PENDING_AMOUNTS_KEY
    try:
        await redis_client.srem(pending_key, *expired_amounts)
    except RedisError as exc:
        log.warning(
            "Failed to release expired amounts from Redis after commit",
            count=len(expired_amounts),
            error=str(exc),
        )

    log.info("Expired stale payment intents", count=len(expired_amounts))
    return len(expired_amounts)