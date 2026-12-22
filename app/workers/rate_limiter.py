import secrets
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
            local member = ARGV[4]

            redis.call('ZREMRANGEBYSCORE', key, 0, now - window)

            local count = redis.call('ZCARD', key)
            if count >= limit then
                return 0
            end

            redis.call('ZADD', key, now, member)
            redis.call('EXPIRE', key, math.ceil(window))
            return 1
        """
        # 原子检查全局/账号/群组三级限流，全部通过后才统一扣减，避免单层拒绝误扣其他层配额。
        self._lua_check_all = """
            local window = tonumber(ARGV[4])
            local now = tonumber(ARGV[5])
            local member = ARGV[6]

            for i = 1, 3 do
                local key = KEYS[i]
                local limit = tonumber(ARGV[i])
                redis.call('ZREMRANGEBYSCORE', key, 0, now - window)
                if redis.call('ZCARD', key) >= limit then
                    return i
                end
            end

            local ttl = math.ceil(window)
            for i = 1, 3 do
                redis.call('ZADD', KEYS[i], now, member)
                redis.call('EXPIRE', KEYS[i], ttl)
            end
            return 0
        """

    async def check_rate(self, key: str, limit: int, window: int) -> bool:
        try:
            now = time.time()
            member = f"{now}-{secrets.token_hex(6)}"
            result = await redis.eval(
                self._lua_check, 1, key, limit, window, now, member
            )
            return bool(result)
        except Exception as exc:
            logger.warning(f"RateLimiter check_rate fallback allow ({key}): {exc}")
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

    async def check_all_detailed(self, account_id: int, group_id: int) -> dict:
        try:
            now = time.time()
            member = f"{now}-{secrets.token_hex(6)}"
            blocked_level = await redis.eval(
                self._lua_check_all,
                3,
                "rate:global",
                f"rate:account:{account_id}",
                f"rate:group:{group_id}",
                settings.GLOBAL_RATE_LIMIT,
                settings.ACCOUNT_RATE_LIMIT,
                settings.GROUP_RATE_LIMIT,
                settings.RATE_WINDOW_SECONDS,
                now,
                member,
            )
        except Exception as exc:
            logger.warning(f"RateLimiter check_all fallback allow: {exc}")
            return {"allowed": True, "reason": "", "level": None}

        if blocked_level == 1:
            return {"allowed": False, "reason": "Global rate limit", "level": "global"}
        if blocked_level == 2:
            return {
                "allowed": False,
                "reason": f"Account {account_id} rate limit",
                "level": "account",
            }
        if blocked_level == 3:
            return {
                "allowed": False,
                "reason": f"Group {group_id} rate limit",
                "level": "group",
            }
        return {"allowed": True, "reason": "", "level": None}

    async def check_all(self, account_id: int, group_id: int) -> dict:
        detailed = await self.check_all_detailed(account_id, group_id)
        return {"allowed": detailed["allowed"], "reason": detailed["reason"]}

    @staticmethod
    def infer_level(result: dict) -> str | None:
        if result.get("level"):
            return str(result["level"])
        reason = str(result.get("reason") or "")
        if reason.startswith("Global rate limit"):
            return "global"
        if reason.startswith("Group "):
            return "group"
        if reason.startswith("Account "):
            return "account"
        return None


rate_limiter = RateLimiter()
