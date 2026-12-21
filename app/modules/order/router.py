from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, status
from sqlalchemy.ext.asyncio import AsyncSession
import redis.asyncio as redis
from fastapi.concurrency import run_in_threadpool

# internal
from app.db.database import get_db
from app.modules.users.models import User
from app.modules.users.security import get_current_user
from app.db.redis_db import get_redis, get_redis_scripts
from app.db.redis_script import RedisScripts
from app.core.logger import log
from .schema import (OrderResponseSchema,
                        OrderSchema,
                        SmsWebhookPayload,
                        SmsWebhookPayloadResponse,
                    )

from .service import (
    create_order_service,
    get_all_orders,
    get_order_service,
    parse_sms_transaction,
    handle_transaction_service,
    AmountSource,
    _safe_release_redis_amount,
    delete_order_service
)
from .exceptions import (
    DuplicateUniqueAmountError,
    OrderNotFoundError,
    DuplicateSMSTransactionError,
    InvalidSMSDataError,
    DuplicateOutboxEventError,
    OrderCannotBeDeletedError
)

from app.modules.users.security import oauth2_scheme
from app.core.config import get_settings
import hmac

config = get_settings()

router = APIRouter(prefix="/orders", tags=["orders"])

@router.post("/create-order", response_model=OrderResponseSchema, status_code=status.HTTP_201_CREATED)
async def create_order(
    order_data: OrderSchema,
    current_user: Annotated[User, Depends(get_current_user)],
    session: AsyncSession = Depends(get_db),
    redis_client: redis.Redis = Depends(get_redis),
    redis_scripts: RedisScripts = Depends(get_redis_scripts),
):
    created_order = None
    try:
        created_order = await create_order_service(
            current_user, order_data.amount, session, redis_client, redis_scripts
        )
        if not created_order:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="No free amount is available")

        await session.commit()
        await session.refresh(created_order, attribute_names=["payment_intent"])
        return created_order

    except HTTPException:
        raise
    except DuplicateUniqueAmountError:
        await session.rollback()
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="Duplicate unique amount")
    except Exception:
        await session.rollback()
        if created_order is not None and created_order.payment_intent is not None:
            source = getattr(created_order, "_allocation_source", AmountSource.POSTGRES)
            await _safe_release_redis_amount(
                redis_scripts,
                created_order.payment_intent.exact_amount,
                source,
            )
        log.exception("Failed to create order")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Internal Server Error",
        )

@router.get("/get-order/{order_id}",response_model=OrderResponseSchema,status_code=status.HTTP_200_OK)
async def get_order(current_user: Annotated[User, Depends(get_current_user)],order_id:int,session:AsyncSession = Depends(get_db)):
    order = await get_order_service(order_id,current_user.id,session)
    if not order:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND,detail="Order not found")
    return order



@router.get("/all-orders",response_model=list[OrderResponseSchema],status_code=status.HTTP_200_OK)
async def get_orders(current_user: Annotated[User, Depends(get_current_user)], session:AsyncSession = Depends(get_db)):
    orders = await get_all_orders(current_user, session)
    if not orders:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND,detail="There is no orders")
    return orders




@router.post("/transaction", response_model=SmsWebhookPayloadResponse, status_code=status.HTTP_200_OK)
async def receive_transaction(sms_transaction:SmsWebhookPayload, token:Annotated[str, Depends(oauth2_scheme)], session:AsyncSession = Depends(get_db), redis_client: redis.Redis = Depends(get_redis)):
    if hmac.compare_digest(token.encode("utf-8"), config.TOKEN_VERIFICATION.encode("utf-8")):
        request_log = log.bind(payload=sms_transaction.model_dump())
        request_log.info("transaction")
        content = sms_transaction.content
        if not content:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="The content is required")
        sms_data = await run_in_threadpool(parse_sms_transaction,content)
        if not sms_data :
            request_log.warning("missing_content")
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="The sms format isn't valid")
        try:
            result = await handle_transaction_service(sms_data, session, redis_client)
            return result
        except DuplicateSMSTransactionError:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="The transaction data already exists")
        except InvalidSMSDataError:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="The transaction data is incomplete")
        except DuplicateOutboxEventError:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="The event data already exists")
        except Exception:
            log.exception("Internal Error")
            raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail="Internal Error")
    else:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="The TOKEN is invalid")



@router.delete("/delete-order/{order_id}", response_model=OrderResponseSchema, status_code=status.HTTP_200_OK)
async def delete_order(
    order_id: int,
    current_user: Annotated[User, Depends(get_current_user)],
    session: AsyncSession = Depends(get_db),
    redis_scripts: RedisScripts = Depends(get_redis_scripts),
):
    try:
        cancelled_order = await delete_order_service(order_id, current_user.id, session)
        released_amount = getattr(cancelled_order, "_released_amount", None)
        await session.commit()
        await session.refresh(cancelled_order, attribute_names=["payment_intent"])
    except OrderNotFoundError as exc:
        await session.rollback()
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc))
    except OrderCannotBeDeletedError as exc:
        await session.rollback()
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc))
    except Exception:
        await session.rollback()
        log.exception("Failed to cancel order", order_id=order_id, user_id=current_user.id)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Internal Server Error",
        )

    if released_amount is not None:
        await _safe_release_redis_amount(redis_scripts, released_amount, AmountSource.REDIS)

    return cancelled_order