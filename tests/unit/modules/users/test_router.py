"""Unit tests for Users Router error handling."""

import pytest
from unittest.mock import AsyncMock, MagicMock
from fastapi import HTTPException, status

from app.modules.users.router import (
    create_telegram_user,
    register_user,
    login_user,
)
from app.modules.users.schema import (
    UserTelegramSchema,
    UserRegisterSchema,
)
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
