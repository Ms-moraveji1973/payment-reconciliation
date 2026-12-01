import redis.asyncio as redis

ACQUIRE_AMOUNT_LUA = """
local amount = redis.call('SPOP', KEYS[1])
if not amount then
    return nil
end
redis.call('SADD', KEYS[2], amount)
return amount
"""

RELEASE_AMOUNT_LUA = """
local moved = redis.call('SMOVE', KEYS[1], KEYS[2], ARGV[1])
if moved == 1 then
    redis.call('SADD', KEYS[3], ARGV[1])
end
return moved
"""


class RedisScripts:
    def __init__(self, client: redis.Redis) -> None:
        self._acquire_amount = client.register_script(ACQUIRE_AMOUNT_LUA)
        self._release_amount = client.register_script(RELEASE_AMOUNT_LUA)
        
    async def acquire_amount(
        self,
        free_key: str = "free_amounts",
        pending_key: str = "pending_orders",
    ) -> int | None:
        raw = await self._acquire_amount(keys=[free_key, pending_key])
        return int(raw) if raw is not None else None

    async def release_amount(
        self,
        amount: int,
        pending_key: str = "pending_orders",
        amounts_key: str = "amounts",
        free_key: str = "free_amounts",
    ) -> bool:
        moved = await self._release_amount(
            keys=[pending_key, amounts_key, free_key],
            args=[str(amount)],
        )
        return bool(moved)