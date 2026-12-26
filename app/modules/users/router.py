from typing import Annotated
from fastapi import APIRouter, Depends, status, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.exc import IntegrityError
from datetime import datetime, timedelta, timezone
from fastapi.security import OAuth2PasswordRequestForm
from jwt.exceptions import (DecodeError, InvalidSignatureError, ExpiredSignatureError, InvalidTokenError)
import redis.asyncio as redis

from .exceptions import (
    UserAlreadyExistsError,
    UsernameAlreadyExistsError,
    RefreshTokenAlreadyExistsError,
    InvalidCredentialsError,
    RefreshTokenConflictError
)

from .schema import (UserTelegramSchema, UserTelegramResponseSchema,
                     UserRegisterSchema, UserResponseSchema,
                     CursorResponse, CursorParams,
                     TokenResponse,
                     RefreshTokenRequest
                     )

from .service import (create_telegram_user_service,
                      register_user_service,
                      get_all_users,
                      get_user_by_username,
                      create_refresh_token_record_service,
                      validate_and_revoke_refresh_token_service,
                      get_refresh_token,
                      revoke_refresh_token,
                      revoke_family_token,
                      AuthService,
                      get_user_by_id
                      )

from .security import (create_access_token,
                       authenticate_user,
                       get_current_user,
                       generate_refresh_token_string,
                       create_refresh_token,
                       decode_refresh_token
                       )

from .models import User
from redis.exceptions import RedisError
from app.db.redis_db import (
    get_redis,
    add_token_to_grace_period,
    token_in_grace_period,
    refresh_rotation_lock,
)
from app.core.config import get_settings
from app.db.database import get_db, get_session_factory, SessionFactory
from app.core.logger import log


router = APIRouter(prefix="/users", tags=["users"])

@router.post("/telegram",response_model=UserTelegramResponseSchema,status_code=status.HTTP_201_CREATED)
async def create_telegram_user(user : UserTelegramSchema, session : AsyncSession = Depends(get_db)):
    try :
        new_user = await create_telegram_user_service(user,session)
        await session.commit()
        await session.refresh(new_user)
        return new_user
    except UserAlreadyExistsError:
        await session.rollback()
        raise HTTPException(status_code=status.HTTP_409_CONFLICT,detail="User already exists")


@router.post("/register",response_model=UserResponseSchema,status_code=status.HTTP_201_CREATED)
async def register_user(user : UserRegisterSchema, session : AsyncSession = Depends(get_db)):
    try :
        new_user = await register_user_service(user.username, user.password, user.name, session)
        await session.commit()
        return new_user
    except UsernameAlreadyExistsError:
        await session.rollback()
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="Username already exists")


def get_auth_service(session_factory: Annotated[SessionFactory, Depends(get_session_factory)]) -> AuthService:
    return AuthService(session_factory=session_factory)


@router.post("/login", response_model=TokenResponse, status_code=status.HTTP_200_OK)
async def login_user(
    form_data: Annotated[OAuth2PasswordRequestForm, Depends()],
    auth_service: Annotated[AuthService, Depends(get_auth_service)],
):
    try:
        return await auth_service.login(form_data.username, form_data.password)
    except InvalidCredentialsError:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Incorrect username or password",
            headers={"WWW-Authenticate": "Bearer"},
        )
    except RefreshTokenConflictError:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Refresh token already exists",
        )

@router.get("/me", response_model=UserResponseSchema,status_code=status.HTTP_200_OK)
async def read_users_me(
   current_user: Annotated[User, Depends(get_current_user)],
):
    return current_user


@router.post("/refresh", response_model=TokenResponse)
async def refresh_token(
    rf_token: RefreshTokenRequest,
    session: AsyncSession = Depends(get_db),
    redis_client: redis.Redis = Depends(get_redis),
):
    if rf_token.refresh_token is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Refresh Token missing",
        )

    try:
        payload = decode_refresh_token(rf_token.refresh_token)
    except ExpiredSignatureError:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Refresh token has expired",
        )
    except DecodeError:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid token in decoding refresh token",
        )
    except InvalidTokenError:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid refresh token",
        )
    except Exception as e:
        log.error(str(e))
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Error processing token",
        )

    if payload.get("type") != "refresh":
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid token type",
        )

    jti: str | None = payload.get("jti")
    sub: str | None = payload.get("sub")
    if jti is None or sub is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid token in payload",
        )

    try:
        grace_period_result = await token_in_grace_period(redis_client, jti)
        if grace_period_result:
            return grace_period_result
    except RedisError as exc:
        log.warning("Redis unavailable while checking grace period", error=str(exc))

    try:
        async with refresh_rotation_lock(redis_client, jti) as acquired:
            if not acquired:
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail="Token refresh already in progress, please retry",
                )

            grace_period_result = await token_in_grace_period(redis_client, jti)
            if grace_period_result:
                return grace_period_result

            rt_record = await validate_and_revoke_refresh_token_service(session, jti)
            if rt_record is None:
                get_rt_record = await get_refresh_token(session, jti)
                if get_rt_record is None:
                    raise HTTPException(
                        status_code=status.HTTP_401_UNAUTHORIZED,
                        detail="Invalid token",
                    )

                if get_rt_record.is_revoked:
                    await revoke_family_token(session, get_rt_record.family_id)
                    await session.commit()
                    raise HTTPException(
                        status_code=status.HTTP_401_UNAUTHORIZED,
                        detail="Token Expired",
                    )

                if get_rt_record.expires_at < datetime.now(timezone.utc):
                    await revoke_refresh_token(session, jti)
                    await session.commit()
                    raise HTTPException(
                        status_code=status.HTTP_401_UNAUTHORIZED,
                        detail="Refresh token expired",
                    )

                raise HTTPException(
                    status_code=status.HTTP_401_UNAUTHORIZED,
                    detail="Invalid token",
                )

            try:
                token_user_id = int(sub)
            except (TypeError, ValueError):
                await revoke_family_token(session, rt_record.family_id)
                await session.commit()
                raise HTTPException(
                    status_code=status.HTTP_401_UNAUTHORIZED,
                    detail="Invalid token payload",
                )

            user = await get_user_by_id(token_user_id, session)
            if user is None or not user.is_active:
                await revoke_family_token(session, rt_record.family_id)
                await session.commit()
                raise HTTPException(
                    status_code=status.HTTP_401_UNAUTHORIZED,
                    detail="User not found or inactive",
                )

            if user.id != rt_record.user_id:
                raise HTTPException(
                    status_code=status.HTTP_403_FORBIDDEN,
                    detail="Invalid token",
                )

            subject = str(user.id)
            new_jti = generate_refresh_token_string()
            new_rt_expires_delta = timedelta(days=get_settings().REFRESH_TOKEN_EXPIRE_DAYS)
            new_rt_expires_date = datetime.now(timezone.utc) + new_rt_expires_delta
            create_new_rt_token = create_refresh_token(subject, new_jti, new_rt_expires_delta)
            create_new_rt_record = await create_refresh_token_record_service(
                session, user.id, new_jti, new_rt_expires_date, rt_record.family_id
            )
            new_at_expires_delta = timedelta(minutes=get_settings().ACCESS_TOKEN_EXPIRE_MINUTES)
            create_new_access_token = create_access_token(
                data={"sub": subject}, expires_delta=new_at_expires_delta
            )
            if not create_new_rt_record:
                await session.rollback()
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail="Refresh Token Conflict",
                )

            await session.commit()
            await session.refresh(create_new_rt_record)

            try:
                await add_token_to_grace_period(
                    redis_client, jti, create_new_access_token, create_new_rt_token
                )
            except RedisError as exc:
                log.warning("Failed to store refresh grace period", error=str(exc))

            return {
                "access_token": create_new_access_token,
                "refresh_token": create_new_rt_token,
                "token_type": "bearer",
            }
    except RedisError as exc:
        log.error("Redis unavailable during refresh rotation", error=str(exc))
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Authentication service temporarily unavailable",
        )


@router.get("/get-users",response_model=CursorResponse[UserTelegramResponseSchema],status_code=status.HTTP_200_OK)
async def get_users(current_admin : Annotated[User, Depends(get_current_user)], params: CursorParams = Depends(), session:AsyncSession = Depends(get_db)):
    users,next_cursor,has_more = await get_all_users(params.cursor,params.limit,session)
    return CursorResponse(
        items=users,
        next_cursor=next_cursor,
        has_more=has_more,
    )