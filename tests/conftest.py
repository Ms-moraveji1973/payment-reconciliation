from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, MagicMock

import fakeredis.aioredis
import pytest
import pytest_asyncio

import app.modules.order.models  # noqa: F401
from app.core.config import get_settings
from app.db.redis_script import _pick_probe_params
from app.modules.users.models import User


class FakeRedisScripts:
    """In-memory FakeRedis implementation matching RedisScripts' Lua behavior."""

    def __init__(self, client: fakeredis.aioredis.FakeRedis, pending_key: str | None = None) -> None:
        self.client = client
        self.pending_key = pending_key or get_settings().REDIS_PENDING_AMOUNTS_KEY

    async def acquire_amount(self, base_amount: int, window: int | None = None) -> int | None:
        effective_window = window or get_settings().UNIQUE_AMOUNT_WINDOW
        start, stride = _pick_probe_params(effective_window)

        for i in range(effective_window):
            offset = ((start + i * stride) % effective_window) + 1
            candidate = base_amount + offset
            if await self.client.sadd(self.pending_key, str(candidate)) == 1:
                return candidate
        return None

    async def release_amount(self, amount: int) -> bool:
        removed = await self.client.srem(self.pending_key, str(amount))
        return bool(removed)


@pytest_asyncio.fixture
async def fake_redis():
    client = fakeredis.aioredis.FakeRedis(decode_responses=True)

    yield client

    await client.flushall()
    await client.aclose()


@pytest.fixture
def fake_redis_scripts(fake_redis):
    return FakeRedisScripts(fake_redis)


@pytest.fixture
def mock_session():
    session = AsyncMock()
    session.add = MagicMock()

    @asynccontextmanager
    async def fake_nested():
        yield

    session.begin_nested = MagicMock(side_effect=fake_nested)
    return session


@pytest.fixture
def fake_user_data():
    return User(
        id=1241,
        telegram_id=182614114,
        name="mohammad reza",
        is_active=True,
    )
