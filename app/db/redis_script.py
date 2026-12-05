import redis.asyncio as redis
import math
import secrets
from app.core.config import get_settings


ACQUIRE_AMOUNT_LUA_OLD = """
local amount = redis.call('SPOP', KEYS[1])
if not amount then
    return nil
end
redis.call('SADD', KEYS[2], amount)
return amount
"""

RELEASE_AMOUNT_LUA = """
return redis.call("SREM", KEYS[1], ARGV[1])
"""

ACQUIRE_AMOUNT_LUA = """
local pending_key = KEYS[1]
local base_amount = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local start = tonumber(ARGV[3])
local stride = tonumber(ARGV[4])

for i = 0, window - 1 do
    local offset = ((start + i * stride) % window) + 1
    local candidate = base_amount + offset
    local member = string.format("%.0f", candidate)
    if redis.call("SADD", pending_key, member) == 1 then
        return member
    end
end

return nil
"""



def _pick_probe_params(window: int) -> tuple[int, int]:
    if window <= 0:
        raise ValueError("window must be positive")

    start = secrets.randbelow(window)
    if window <= 2:
        return start, 1

    while True:
        stride = secrets.randbelow(window - 2) + 2
        if math.gcd(stride, window) == 1:
            return start, stride



class RedisScripts:
    def __init__(self, client: redis.Redis, pending_key: str | None = None) -> None:
        self.pending_key = pending_key or get_settings().REDIS_PENDING_AMOUNTS_KEY
        # self._acquire_amount = client.register_script(ACQUIRE_AMOUNT_LUA_OLD)
        self._release_amount = client.register_script(RELEASE_AMOUNT_LUA)
        self._acquire_amount = client.register_script(ACQUIRE_AMOUNT_LUA)

    async def acquire_amount(
        self,
        base_amount: int,
        window: int | None = None,
    ) -> int | None:
        effective_window = window or get_settings().UNIQUE_AMOUNT_WINDOW
        start, stride = _pick_probe_params(effective_window)

        raw = await self._acquire_amount(
            keys=[self.pending_key],
            args=[str(base_amount), str(effective_window), str(start), str(stride)],
        )
        return int(raw) if raw is not None else None

    async def release_amount(self, amount: int) -> bool:
        removed = await self._release_amount(
            keys=[self.pending_key],
            args=[str(amount)],
        )
        return bool(removed)