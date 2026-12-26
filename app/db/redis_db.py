import asyncio
import json
import secrets
from contextlib import asynccontextmanager
import redis.asyncio as redis
from fastapi import Request
from app.core.config import get_settings

config = get_settings()

RELEASE_LOCK_LUA = """
if redis.call("GET", KEYS[1]) == ARGV[1] then
    return redis.call("DEL", KEYS[1])
end
return 0
"""


def _grace_key(jti: str) -> str:
    return f"auth:rt:grace:{jti}"


def _lock_key(jti: str) -> str:
    return f"auth:rt:lock:{jti}"


async def get_redis(request: Request):
    return request.app.state.redis


async def get_redis_scripts(request: Request):
    return request.app.state.redis_scripts


async def add_token_to_grace_period(
    redis_client: redis.Redis,
    jti: str,
    access_token: str,
    refresh_token: str,
    ttl_seconds: int = 30,
) -> None:
    payload = {
        "access_token": access_token,
        "refresh_token": refresh_token,
        "token_type": "bearer",
    }
    await redis_client.set(name=_grace_key(jti), value=json.dumps(payload), ex=ttl_seconds)


async def token_in_grace_period(redis_client: redis.Redis, jti: str) -> dict | None:
    result = await redis_client.get(_grace_key(jti))
    if result:
        return json.loads(result)
    return None


@asynccontextmanager
async def refresh_rotation_lock(
    redis_client: redis.Redis,
    jti: str,
    ttl_seconds: int = 10,
    max_wait_seconds: float = 3.0,
):
    key = _lock_key(jti)
    lock_token = secrets.token_urlsafe(16)
    deadline = asyncio.get_running_loop().time() + max_wait_seconds
    acquired = False

    while asyncio.get_running_loop().time() < deadline:
        acquired = bool(await redis_client.set(key, lock_token, nx=True, ex=ttl_seconds))
        if acquired:
            break
        await asyncio.sleep(0.05)

    try:
        yield acquired
    finally:
        if acquired:
            try:
                await redis_client.eval(RELEASE_LOCK_LUA, 1, key, lock_token)
            except Exception:
                pass


'''class AmountSeeder:
    all_amount_key = "amounts"
    def __init__(self, redis_client: redis.Redis):
        self.redis = redis_client

    async def is_exist_range_amount(self, start:int, end:int, batch: int = 10000):
        if await self.redis.exists(self.all_amount_key):
            print("--------- It's already existed ---------")
            return
        print('----------- created new amount range set ------------')
        amount_range = [str(i) for i in range(start, end+1)]
        for i in range(0, len(amount_range), batch):
            batch_range = amount_range[i: i+batch]
            await self.redis.sadd(self.all_amount_key, *batch_range)
'''


async def test_async_redis_connection():
    try:
        client = redis.Redis(host=config.REDIS_HOST,port=config.REDIS_PORT,db=0)
        print(f"Ping : {await client.ping()}")
        await client.aclose()
        return True
    except Exception as e:
        print(f"Redis connection test failed: {e}")
        return False
