import time

from loguru import logger

from app.core.config import get_settings
from app.db.redis import redis

settings = get_settings()


class RateLimiter:

    def __init__(self):
        self._lua_check = """
            local key = KEYS[1]
            local limit = tonumber(ARGV[1])
            local window = tonumber(ARGV[2])
            local now = tonumber(ARGV[3])

            redis.call('ZREMRANGEBYSCORE', key, 0, now - window)

            local count = redis.call('ZCARD', key)
            if count >= limit then
                return 0
            end

            redis.call('ZADD', key, now, now .. '-' .. count)
            redis.call('EXPIRE', key, math.ceil(window))
            return 1
        """

    async def check_rate(self, key: str, limit: int, window: int) -> bool:
        try:
            now = time.time()
            result = await redis.eval(
                self._lua_check, 1, key, limit, window, now
            )
            return bool(result)
        except Exception:
            return True

    async def check_global(self) -> bool:
        return await self.check_rate(
            "rate:global",
            settings.GLOBAL_RATE_LIMIT,
            settings.RATE_WINDOW_SECONDS,
        )

    async def check_account(self, account_id: int) -> bool:
        return await self.check_rate(
            f"rate:account:{account_id}",
            settings.ACCOUNT_RATE_LIMIT,
            settings.RATE_WINDOW_SECONDS,
        )

    async def check_group(self, group_id: int) -> bool:
        return await self.check_rate(
            f"rate:group:{group_id}",
            settings.GROUP_RATE_LIMIT,
            settings.RATE_WINDOW_SECONDS,
        )

    async def check_all(self, account_id: int, group_id: int) -> dict:
        if not await self.check_global():
            return {"allowed": False, "reason": "Global rate limit"}
        if not await self.check_account(account_id):
            return {"allowed": False, "reason": f"Account {account_id} rate limit"}
        if not await self.check_group(group_id):
            return {"allowed": False, "reason": f"Group {group_id} rate limit"}
        return {"allowed": True, "reason": ""}


rate_limiter = RateLimiter()
