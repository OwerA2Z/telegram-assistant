from contextlib import contextmanager
from contextvars import ContextVar
import secrets
import time
from typing import Any

from loguru import logger

from app.core.config import get_settings
from app.db.redis import redis
from app.schemas.system_setting import RateLimitConfigValues
from app.services.system_setting_service import SystemSettingService

settings = get_settings()

# 任务级隔离的 db_factory 绑定（CR-01：保持执行器原二参 check_all 调用不变，兼容既有测试替身）
_rate_limit_db_factory_var: ContextVar[Any] = ContextVar("rate_limit_db_factory", default=None)


@contextmanager
def bind_rate_limit_db_factory(db_factory: Any):
    token = _rate_limit_db_factory_var.set(db_factory)
    try:
        yield
    finally:
        _rate_limit_db_factory_var.reset(token)


class RateLimiter:

    def __init__(self, db_factory: Any = None):
        self._db_factory: Any = db_factory
        self._lua_check = """
            local key = KEYS[1]
            local limit = tonumber(ARGV[1])
            local window = tonumber(ARGV[2])
            local now = tonumber(ARGV[3])
            local member = ARGV[4]

            if limit <= 0 then
                return 1
            end

            local ttl = math.ceil(window)
            redis.call('ZREMRANGEBYSCORE', key, 0, now - window)

            local count = redis.call('ZCARD', key)
            if count >= limit then
                if count > 0 then
                    redis.call('EXPIRE', key, ttl)
                end
                return 0
            end

            redis.call('ZADD', key, now, member)
            redis.call('EXPIRE', key, ttl)
            return 1
        """
        # 原子检查全局/账号/群组三级限流：
        # 1. 仅处理 limit > 0 的启用层（limit <= 0 表示该层不限制，零读写）；
        # 2. 拒绝路径同样完成所有启用层 ZREMRANGEBYSCORE 与有效计数 EXPIRE 保活，保留首个拒绝层且零扣额（CR-03）；
        # 3. 全部启用层通过后才统一扣减配额。
        self._lua_check_all = """
            local window = tonumber(ARGV[4])
            local now = tonumber(ARGV[5])
            local member = ARGV[6]
            local ttl = math.ceil(window)
            local blocked = 0

            for i = 1, 3 do
                local limit = tonumber(ARGV[i])
                if limit > 0 then
                    local key = KEYS[i]
                    redis.call('ZREMRANGEBYSCORE', key, 0, now - window)
                    local count = redis.call('ZCARD', key)
                    if count > 0 then
                        redis.call('EXPIRE', key, ttl)
                    end
                    if blocked == 0 and count >= limit then
                        blocked = i
                    end
                end
            end

            if blocked > 0 then
                return blocked
            end

            for i = 1, 3 do
                local limit = tonumber(ARGV[i])
                if limit > 0 then
                    redis.call('ZADD', KEYS[i], now, member)
                    redis.call('EXPIRE', KEYS[i], ttl)
                end
            end
            return 0
        """

    def set_db_factory(self, db_factory: Any) -> None:
        self._db_factory = db_factory

    @staticmethod
    def bind_db_factory(db_factory: Any):
        return bind_rate_limit_db_factory(db_factory)

    def _resolve_db_factory(self, db_factory: Any = None) -> Any:
        if db_factory is not None:
            return db_factory
        ctx_factory = _rate_limit_db_factory_var.get()
        if ctx_factory is not None:
            return ctx_factory
        return self._db_factory

    async def _get_effective_config(self, db_factory: Any = None) -> RateLimitConfigValues:
        resolved_factory = self._resolve_db_factory(db_factory)
        return await SystemSettingService.get_cached_rate_limit_config(resolved_factory)

    async def check_rate(self, key: str, limit: int, window: int) -> bool:
        if limit <= 0:
            return True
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

    async def check_global(self, *, db_factory: Any = None) -> bool:
        cfg = await self._get_effective_config(db_factory)
        if not cfg.enabled or cfg.global_limit <= 0:
            return True
        return await self.check_rate(
            "rate:global",
            cfg.global_limit,
            cfg.window_seconds,
        )

    async def check_account(self, account_id: int, *, db_factory: Any = None) -> bool:
        cfg = await self._get_effective_config(db_factory)
        if not cfg.enabled or cfg.account_limit <= 0:
            return True
        return await self.check_rate(
            f"rate:account:{account_id}",
            cfg.account_limit,
            cfg.window_seconds,
        )

    async def check_group(self, group_id: int, *, db_factory: Any = None) -> bool:
        cfg = await self._get_effective_config(db_factory)
        if not cfg.enabled or cfg.group_limit <= 0:
            return True
        return await self.check_rate(
            f"rate:group:{group_id}",
            cfg.group_limit,
            cfg.window_seconds,
        )

    async def check_all_detailed(
        self, account_id: int, group_id: int, *, db_factory: Any = None
    ) -> dict:
        cfg = await self._get_effective_config(db_factory)
        if not cfg.enabled or (
            cfg.global_limit <= 0 and cfg.account_limit <= 0 and cfg.group_limit <= 0
        ):
            return {"allowed": True, "reason": "", "level": None}

        try:
            now = time.time()
            member = f"{now}-{secrets.token_hex(6)}"
            blocked_level = await redis.eval(
                self._lua_check_all,
                3,
                "rate:global",
                f"rate:account:{account_id}",
                f"rate:group:{group_id}",
                cfg.global_limit,
                cfg.account_limit,
                cfg.group_limit,
                cfg.window_seconds,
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

    async def check_all(
        self, account_id: int, group_id: int, *, db_factory: Any = None
    ) -> dict:
        detailed = await self.check_all_detailed(
            account_id, group_id, db_factory=db_factory
        )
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
