"""Unit tests for Users Router error handling."""

import asyncio
import uuid
from datetime import datetime, timedelta, timezone
import pytest
from unittest.mock import AsyncMock, MagicMock
from fakeredis.aioredis import FakeRedis
from fastapi import HTTPException, status
from redis.exceptions import RedisError

from app.modules.users.models import RefreshToken, User
from app.modules.users.router import (
    create_telegram_user,
    register_user,
    login_user,
    refresh_token,
)
from app.modules.users.schema import (
    UserTelegramSchema,
    UserRegisterSchema,
    RefreshTokenRequest,
)
from app.modules.users.security import create_refresh_token
from app.modules.users.exceptions import (
    UserAlreadyExistsError,
    UsernameAlreadyExistsError,
    InvalidCredentialsError,
    RefreshTokenConflictError,
)


@pytest.mark.asyncio
async def test_create_telegram_user_duplicate_conflict(mocker, mock_session):
    user_schema = UserTelegramSchema(telegram_id=123456, username="tele_user", name="Tele")
    mocker.patch(
        "app.modules.users.router.create_telegram_user_service",
        new_callable=AsyncMock,
        side_effect=UserAlreadyExistsError("User already exists")
    )

    with pytest.raises(HTTPException) as exc_info:
        await create_telegram_user(user=user_schema, session=mock_session)

    assert exc_info.value.status_code == status.HTTP_409_CONFLICT
    assert exc_info.value.detail == "User already exists"
    mock_session.rollback.assert_awaited_once()


@pytest.mark.asyncio
async def test_register_user_duplicate_username_conflict(mocker, mock_session):
    register_schema = UserRegisterSchema(username="taken_user", password="secret_password", name="Taken")
    mocker.patch(
        "app.modules.users.router.register_user_service",
        new_callable=AsyncMock,
        side_effect=UsernameAlreadyExistsError("Username already exists")
    )

    with pytest.raises(HTTPException) as exc_info:
        await register_user(user=register_schema, session=mock_session)

    assert exc_info.value.status_code == status.HTTP_409_CONFLICT
    assert exc_info.value.detail == "Username already exists"
    mock_session.rollback.assert_awaited_once()


@pytest.mark.asyncio
async def test_login_user_refresh_token_conflict():
    form_data = MagicMock()
    form_data.username = "test_login"
    form_data.password = "secret"

    mock_auth_service = MagicMock()
    mock_auth_service.login = AsyncMock(side_effect=RefreshTokenConflictError("Refresh token conflict"))

    with pytest.raises(HTTPException) as exc_info:
        await login_user(form_data=form_data, auth_service=mock_auth_service)

    assert exc_info.value.status_code == status.HTTP_409_CONFLICT
    assert exc_info.value.detail == "Refresh token already exists"
    mock_auth_service.login.assert_awaited_once_with("test_login", "secret")


@pytest.mark.asyncio
async def test_login_user_invalid_credentials():
    form_data = MagicMock()
    form_data.username = "test_login"
    form_data.password = "wrong_secret"

    mock_auth_service = MagicMock()
    mock_auth_service.login = AsyncMock(side_effect=InvalidCredentialsError("Invalid credentials"))

    with pytest.raises(HTTPException) as exc_info:
        await login_user(form_data=form_data, auth_service=mock_auth_service)

    assert exc_info.value.status_code == status.HTTP_401_UNAUTHORIZED
    assert exc_info.value.detail == "Incorrect username or password"
    mock_auth_service.login.assert_awaited_once_with("test_login", "wrong_secret")


class LockFakeRedis(FakeRedis):
    async def eval(self, script, numkeys, *keys_and_args):
        key, lock_token = keys_and_args[0], keys_and_args[1]
        if await self.get(key) == lock_token:
            return await self.delete(key)
        return 0


@pytest.mark.asyncio
async def test_refresh_token_concurrent_requests_do_not_revoke_family(mocker, mock_session):
    redis_client = LockFakeRedis(decode_responses=True)
    family_id = uuid.uuid4()
    raw_token = create_refresh_token(sub="1", jti="concurrent_jti_1")
    req = RefreshTokenRequest(refresh_token=raw_token)

    revoked_record = RefreshToken(
        id=10,
        user_id=1,
        token_hash="concurrent_jti_1",
        expires_at=datetime.now(timezone.utc) + timedelta(days=7),
        is_revoked=True,
        family_id=family_id,
    )

    rotation_calls = 0

    async def fake_validate_and_revoke(session, jti):
        nonlocal rotation_calls
        rotation_calls += 1
        await asyncio.sleep(0.1)
        return revoked_record if rotation_calls == 1 else None

    mocker.patch("app.modules.users.router.validate_and_revoke_refresh_token_service", side_effect=fake_validate_and_revoke)
    mocker.patch("app.modules.users.router.get_user_by_id", new_callable=AsyncMock, return_value=User(id=1, is_active=True))
    mocker.patch("app.modules.users.router.create_refresh_token_record_service", new_callable=AsyncMock, return_value=MagicMock())
    mocker.patch("app.modules.users.router.create_refresh_token", return_value="new_rt_token")
    mocker.patch("app.modules.users.router.create_access_token", return_value="new_at_token")
    mock_revoke_family = mocker.patch("app.modules.users.router.revoke_family_token", new_callable=AsyncMock)

    res_a, res_b = await asyncio.gather(
        refresh_token(req, session=mock_session, redis_client=redis_client),
        refresh_token(req, session=mock_session, redis_client=redis_client),
    )

    assert res_a == res_b
    assert res_a["access_token"] == "new_at_token"
    assert res_a["refresh_token"] == "new_rt_token"
    assert rotation_calls == 1
    mock_revoke_family.assert_not_awaited()
    assert await redis_client.get("auth:rt:lock:concurrent_jti_1") is None
    await redis_client.aclose()


@pytest.mark.asyncio
async def test_refresh_token_reuse_outside_grace_period_revokes_family(mocker, mock_session):
    redis_client = LockFakeRedis(decode_responses=True)
    family_id = uuid.uuid4()
    raw_token = create_refresh_token(sub="1", jti="reused_jti_1")
    req = RefreshTokenRequest(refresh_token=raw_token)

    revoked_record = RefreshToken(
        id=11,
        user_id=1,
        token_hash="reused_jti_1",
        expires_at=datetime.now(timezone.utc) + timedelta(days=7),
        is_revoked=True,
        family_id=family_id,
    )

    mocker.patch("app.modules.users.router.validate_and_revoke_refresh_token_service", new_callable=AsyncMock, return_value=None)
    mocker.patch("app.modules.users.router.get_refresh_token", new_callable=AsyncMock, return_value=revoked_record)
    mock_revoke_family = mocker.patch("app.modules.users.router.revoke_family_token", new_callable=AsyncMock)

    with pytest.raises(HTTPException) as exc_info:
        await refresh_token(req, session=mock_session, redis_client=redis_client)

    assert exc_info.value.status_code == status.HTTP_401_UNAUTHORIZED
    mock_revoke_family.assert_awaited_once_with(mock_session, family_id)
    mock_session.commit.assert_awaited_once()
    await redis_client.aclose()


@pytest.mark.asyncio
async def test_refresh_token_redis_unavailable_returns_503(mock_session):
    raw_token = create_refresh_token(sub="1", jti="jti_redis_down")
    req = RefreshTokenRequest(refresh_token=raw_token)
    broken_redis = AsyncMock()
    broken_redis.get.side_effect = RedisError("connection refused")
    broken_redis.set.side_effect = RedisError("connection refused")

    with pytest.raises(HTTPException) as exc_info:
        await refresh_token(req, session=mock_session, redis_client=broken_redis)

    assert exc_info.value.status_code == status.HTTP_503_SERVICE_UNAVAILABLE
