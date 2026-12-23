import re
import time
from typing import Any
from weakref import WeakKeyDictionary

from loguru import logger
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.models.system_setting import SystemSetting
from app.schemas.system_setting import (
    RateLimitConfigValues,
    RateLimitSettingsOut,
    RateLimitSettingsUpdate,
    TelegramTaskQueueSettingsOut,
    TelegramTaskQueueSettingsUpdate,
)

# 统一安全正默认值与边界（全链路唯一事实源，与 PUT 强校验边界完全一致）
SAFE_RATE_LIMIT_ENABLED = True
SAFE_RATE_LIMIT_GLOBAL = 30
SAFE_RATE_LIMIT_ACCOUNT = 10
SAFE_RATE_LIMIT_GROUP = 5
SAFE_RATE_LIMIT_WINDOW = 60

RATE_LIMIT_MIN = 0
RATE_LIMIT_MAX = 100000
RATE_WINDOW_MIN = 1
RATE_WINDOW_MAX = 86400

RATE_LIMIT_CACHE_TTL_SECONDS = 3.0

_INT_TEXT_RE = re.compile(r"^[+-]?\d+$")
_TRUE_STRINGS = frozenset({"true", "1", "yes", "on"})
_FALSE_STRINGS = frozenset({"false", "0", "no", "off"})

# 进程内引擎级弱引用缓存（缓存 DB 覆盖快照 overrides 而非内存 env 对象）+ 全局代次守卫
_rate_limit_cache: WeakKeyDictionary[object, tuple[dict[str, Any], float]] = WeakKeyDictionary()
_rate_limit_fallback_cache: dict[int, tuple[dict[str, Any], float]] = {}
_rate_limit_cache_epoch: int = 0


def normalize_rate_limit_bool(raw: Any, *, fallback: bool, source: str) -> bool:
    if isinstance(raw, bool):
        return raw
    if isinstance(raw, str):
        cleaned = raw.strip().lower()
        if cleaned in _TRUE_STRINGS:
            return True
        if cleaned in _FALSE_STRINGS:
            return False
    logger.warning(
        f"Invalid rate limit bool from {source}: {raw!r}, falling back to {fallback}"
    )
    return fallback


def _parse_strict_int(raw: Any) -> int | None:
    if isinstance(raw, bool):
        return None
    if isinstance(raw, int):
        return raw
    if isinstance(raw, str):
        cleaned = raw.strip()
        if _INT_TEXT_RE.match(cleaned):
            return int(cleaned)
    return None


def normalize_rate_limit_value(raw: Any, *, fallback: int, source: str) -> int:
    parsed = _parse_strict_int(raw)
    if parsed is None:
        logger.warning(
            f"Invalid rate limit integer from {source}: {raw!r}, falling back to {fallback}"
        )
        return fallback
    if parsed == 0:
        # 显式 0 表示该层不限制，完整保留
        return 0
    if parsed < RATE_LIMIT_MIN:
        logger.warning(
            f"Negative rate limit from {source}: {parsed}, falling back to safe default {fallback}"
        )
        return fallback
    if parsed > RATE_LIMIT_MAX:
        logger.warning(
            f"Rate limit from {source} exceeds max ({parsed} > {RATE_LIMIT_MAX}), clamping to {RATE_LIMIT_MAX}"
        )
        return RATE_LIMIT_MAX
    return parsed


def normalize_rate_window_seconds(raw: Any, *, fallback: int, source: str) -> int:
    parsed = _parse_strict_int(raw)
    if parsed is None:
        logger.warning(
            f"Invalid rate window integer from {source}: {raw!r}, falling back to {fallback}"
        )
        return fallback
    if parsed < RATE_WINDOW_MIN:
        logger.warning(
            f"Non-positive rate window from {source}: {parsed}, falling back to safe default {fallback}"
        )
        return fallback
    if parsed > RATE_WINDOW_MAX:
        logger.warning(
            f"Rate window from {source} exceeds max ({parsed} > {RATE_WINDOW_MAX}), clamping to {RATE_WINDOW_MAX}"
        )
        return RATE_WINDOW_MAX
    return parsed


def normalize_rate_limit_from_env(env_cfg: Any) -> RateLimitConfigValues:
    return RateLimitConfigValues(
        enabled=SAFE_RATE_LIMIT_ENABLED,
        global_limit=normalize_rate_limit_value(
            getattr(env_cfg, "GLOBAL_RATE_LIMIT", SAFE_RATE_LIMIT_GLOBAL),
            fallback=SAFE_RATE_LIMIT_GLOBAL,
            source="env.GLOBAL_RATE_LIMIT",
        ),
        account_limit=normalize_rate_limit_value(
            getattr(env_cfg, "ACCOUNT_RATE_LIMIT", SAFE_RATE_LIMIT_ACCOUNT),
            fallback=SAFE_RATE_LIMIT_ACCOUNT,
            source="env.ACCOUNT_RATE_LIMIT",
        ),
        group_limit=normalize_rate_limit_value(
            getattr(env_cfg, "GROUP_RATE_LIMIT", SAFE_RATE_LIMIT_GROUP),
            fallback=SAFE_RATE_LIMIT_GROUP,
            source="env.GROUP_RATE_LIMIT",
        ),
        window_seconds=normalize_rate_window_seconds(
            getattr(env_cfg, "RATE_WINDOW_SECONDS", SAFE_RATE_LIMIT_WINDOW),
            fallback=SAFE_RATE_LIMIT_WINDOW,
            source="env.RATE_WINDOW_SECONDS",
        ),
    )


def _resolve_cache_key(db_factory: Any) -> object:
    kw = getattr(db_factory, "kw", None)
    if isinstance(kw, dict) and kw.get("bind") is not None:
        return kw["bind"]
    bind = getattr(db_factory, "bind", None)
    if bind is not None:
        return bind
    return db_factory


class SystemSettingService:
    TELEGRAM_TASK_QUEUE_DELAY_MIN = "telegram_task_queue_delay_min"
    TELEGRAM_TASK_QUEUE_DELAY_MAX = "telegram_task_queue_delay_max"

    RATE_LIMIT_ENABLED = "rate_limit_enabled"
    RATE_LIMIT_GLOBAL = "rate_limit_global"
    RATE_LIMIT_ACCOUNT = "rate_limit_account"
    RATE_LIMIT_GROUP = "rate_limit_group"
    RATE_LIMIT_WINDOW_SECONDS = "rate_limit_window_seconds"

    QUEUE_DEFAULTS = {
        TELEGRAM_TASK_QUEUE_DELAY_MIN: ("0", "同账号任务排队时的最小随机等待秒数"),
        TELEGRAM_TASK_QUEUE_DELAY_MAX: ("0", "同账号任务排队时的最大随机等待秒数"),
    }
    # 兼容外部对 DEFAULTS 的既有引用（仅包含队列延迟两项）
    DEFAULTS = QUEUE_DEFAULTS

    RATE_LIMIT_KEYS = (
        RATE_LIMIT_ENABLED,
        RATE_LIMIT_GLOBAL,
        RATE_LIMIT_ACCOUNT,
        RATE_LIMIT_GROUP,
        RATE_LIMIT_WINDOW_SECONDS,
    )

    RATE_LIMIT_DESCRIPTIONS = {
        RATE_LIMIT_ENABLED: "发送限流总开关（true=开启，false=全局关闭限流）",
        RATE_LIMIT_GLOBAL: "全局滑窗发送上限（条，0表示不限制）",
        RATE_LIMIT_ACCOUNT: "单账号滑窗发送上限（条，0表示不限制）",
        RATE_LIMIT_GROUP: "单群组滑窗发送上限（条，0表示不限制）",
        RATE_LIMIT_WINDOW_SECONDS: "发送限流滑动统计窗口（秒，>=1）",
    }

    @staticmethod
    async def ensure_telegram_task_queue_defaults(db: AsyncSession) -> None:
        for key, (value, description) in SystemSettingService.QUEUE_DEFAULTS.items():
            setting = await db.get(SystemSetting, key)
            if not setting:
                db.add(SystemSetting(key=key, value=value, description=description))
        await db.flush()

    @staticmethod
    async def ensure_rate_limit_defaults(db: AsyncSession) -> None:
        env_defaults = normalize_rate_limit_from_env(get_settings())
        default_values = {
            SystemSettingService.RATE_LIMIT_ENABLED: "true" if env_defaults.enabled else "false",
            SystemSettingService.RATE_LIMIT_GLOBAL: str(env_defaults.global_limit),
            SystemSettingService.RATE_LIMIT_ACCOUNT: str(env_defaults.account_limit),
            SystemSettingService.RATE_LIMIT_GROUP: str(env_defaults.group_limit),
            SystemSettingService.RATE_LIMIT_WINDOW_SECONDS: str(env_defaults.window_seconds),
        }
        for key in SystemSettingService.RATE_LIMIT_KEYS:
            setting = await db.get(SystemSetting, key)
            if not setting:
                db.add(
                    SystemSetting(
                        key=key,
                        value=default_values[key],
                        description=SystemSettingService.RATE_LIMIT_DESCRIPTIONS[key],
                    )
                )
        await db.flush()

    @staticmethod
    async def ensure_defaults(db: AsyncSession) -> None:
        """启动初始化组合入口（仅由 prepare_database() 调用）。"""
        await SystemSettingService.ensure_telegram_task_queue_defaults(db)
        await SystemSettingService.ensure_rate_limit_defaults(db)

    @staticmethod
    def _to_float(value: str | None) -> float:
        try:
            return max(float(value or 0), 0)
        except (TypeError, ValueError):
            return 0

    @staticmethod
    async def get_telegram_task_queue_settings(
        db: AsyncSession,
    ) -> TelegramTaskQueueSettingsOut:
        await SystemSettingService.ensure_telegram_task_queue_defaults(db)
        values = {}
        for key, (default, _) in SystemSettingService.QUEUE_DEFAULTS.items():
            setting = await db.get(SystemSetting, key)
            values[key] = SystemSettingService._to_float(setting.value if setting else default)
        minimum = values[SystemSettingService.TELEGRAM_TASK_QUEUE_DELAY_MIN]
        maximum = max(values[SystemSettingService.TELEGRAM_TASK_QUEUE_DELAY_MAX], minimum)
        return TelegramTaskQueueSettingsOut(
            queue_delay_min=minimum,
            queue_delay_max=maximum,
        )

    @staticmethod
    async def update_telegram_task_queue_settings(
        db: AsyncSession,
        payload: TelegramTaskQueueSettingsUpdate,
    ) -> TelegramTaskQueueSettingsOut:
        await SystemSettingService.ensure_telegram_task_queue_defaults(db)
        values = {
            SystemSettingService.TELEGRAM_TASK_QUEUE_DELAY_MIN: str(payload.queue_delay_min),
            SystemSettingService.TELEGRAM_TASK_QUEUE_DELAY_MAX: str(payload.queue_delay_max),
        }
        result = await db.execute(
            select(SystemSetting).where(SystemSetting.key.in_(tuple(values)))
        )
        existing = {item.key: item for item in result.scalars().all()}
        for key, value in values.items():
            existing[key].value = value
        await db.flush()
        return TelegramTaskQueueSettingsOut(
            queue_delay_min=payload.queue_delay_min,
            queue_delay_max=payload.queue_delay_max,
        )

    @staticmethod
    async def get_rate_limit_overrides(db: AsyncSession) -> dict[str, Any]:
        """严格纯只读（零 add / 零 flush），空表返回 {} 以保留既有测试对 get_settings() 的 monkeypatch。"""
        result = await db.execute(
            select(SystemSetting.key, SystemSetting.value).where(
                SystemSetting.key.in_(SystemSettingService.RATE_LIMIT_KEYS)
            )
        )
        rows = {key: value for key, value in result.all()}
        if not rows:
            return {}

        env_defaults = normalize_rate_limit_from_env(get_settings())
        overrides: dict[str, Any] = {}

        if SystemSettingService.RATE_LIMIT_ENABLED in rows:
            overrides["rate_limit_enabled"] = normalize_rate_limit_bool(
                rows[SystemSettingService.RATE_LIMIT_ENABLED],
                fallback=env_defaults.enabled,
                source=f"db.{SystemSettingService.RATE_LIMIT_ENABLED}",
            )
        if SystemSettingService.RATE_LIMIT_GLOBAL in rows:
            overrides["global_rate_limit"] = normalize_rate_limit_value(
                rows[SystemSettingService.RATE_LIMIT_GLOBAL],
                fallback=env_defaults.global_limit,
                source=f"db.{SystemSettingService.RATE_LIMIT_GLOBAL}",
            )
        if SystemSettingService.RATE_LIMIT_ACCOUNT in rows:
            overrides["account_rate_limit"] = normalize_rate_limit_value(
                rows[SystemSettingService.RATE_LIMIT_ACCOUNT],
                fallback=env_defaults.account_limit,
                source=f"db.{SystemSettingService.RATE_LIMIT_ACCOUNT}",
            )
        if SystemSettingService.RATE_LIMIT_GROUP in rows:
            overrides["group_rate_limit"] = normalize_rate_limit_value(
                rows[SystemSettingService.RATE_LIMIT_GROUP],
                fallback=env_defaults.group_limit,
                source=f"db.{SystemSettingService.RATE_LIMIT_GROUP}",
            )
        if SystemSettingService.RATE_LIMIT_WINDOW_SECONDS in rows:
            overrides["rate_window_seconds"] = normalize_rate_window_seconds(
                rows[SystemSettingService.RATE_LIMIT_WINDOW_SECONDS],
                fallback=env_defaults.window_seconds,
                source=f"db.{SystemSettingService.RATE_LIMIT_WINDOW_SECONDS}",
            )
        return overrides

    @staticmethod
    async def get_rate_limit_settings(db: AsyncSession) -> RateLimitSettingsOut:
        """严格纯只读（零 add / 零 flush）。"""
        env_defaults = normalize_rate_limit_from_env(get_settings())
        overrides = await SystemSettingService.get_rate_limit_overrides(db)
        return RateLimitSettingsOut(
            enabled=overrides.get("rate_limit_enabled", env_defaults.enabled),
            global_limit=overrides.get("global_rate_limit", env_defaults.global_limit),
            account_limit=overrides.get("account_rate_limit", env_defaults.account_limit),
            group_limit=overrides.get("group_rate_limit", env_defaults.group_limit),
            window_seconds=overrides.get("rate_window_seconds", env_defaults.window_seconds),
            env_defaults=env_defaults,
        )

    @staticmethod
    async def update_rate_limit_settings(
        db: AsyncSession,
        payload: RateLimitSettingsUpdate,
    ) -> RateLimitSettingsOut:
        """按固定键序加锁整组更新 5 键（绝不在此处清缓存，由调用方在 db.commit() 成功后失效）。"""
        await SystemSettingService.ensure_rate_limit_defaults(db)
        # 按固定键序显式锁定并逐键执行 UPDATE（PostgreSQL 行锁防并发混值/死锁，SQLite 自动忽略 FOR UPDATE）
        await db.execute(
            select(SystemSetting.key)
            .where(SystemSetting.key.in_(SystemSettingService.RATE_LIMIT_KEYS))
            .order_by(SystemSetting.key)
            .with_for_update()
        )
        ordered_values = (
            (SystemSettingService.RATE_LIMIT_ENABLED, "true" if payload.enabled else "false"),
            (SystemSettingService.RATE_LIMIT_GLOBAL, str(payload.global_limit)),
            (SystemSettingService.RATE_LIMIT_ACCOUNT, str(payload.account_limit)),
            (SystemSettingService.RATE_LIMIT_GROUP, str(payload.group_limit)),
            (SystemSettingService.RATE_LIMIT_WINDOW_SECONDS, str(payload.window_seconds)),
        )
        for key, value in ordered_values:
            await db.execute(
                update(SystemSetting)
                .where(SystemSetting.key == key)
                .values(value=value)
            )
        await db.flush()
        env_defaults = normalize_rate_limit_from_env(get_settings())
        return RateLimitSettingsOut(
            enabled=payload.enabled,
            global_limit=payload.global_limit,
            account_limit=payload.account_limit,
            group_limit=payload.group_limit,
            window_seconds=payload.window_seconds,
            env_defaults=env_defaults,
        )

    @staticmethod
    def invalidate_rate_limit_cache() -> None:
        global _rate_limit_cache_epoch
        _rate_limit_cache_epoch += 1
        _rate_limit_cache.clear()
        _rate_limit_fallback_cache.clear()

    @staticmethod
    def _build_rate_limit_config(overrides: dict[str, Any]) -> RateLimitConfigValues:
        if len(overrides) == len(SystemSettingService.RATE_LIMIT_KEYS):
            return RateLimitConfigValues(
                enabled=overrides["rate_limit_enabled"],
                global_limit=overrides["global_rate_limit"],
                account_limit=overrides["account_rate_limit"],
                group_limit=overrides["group_rate_limit"],
                window_seconds=overrides["rate_window_seconds"],
            )
        env_defaults = normalize_rate_limit_from_env(get_settings())
        return RateLimitConfigValues(
            enabled=overrides.get("rate_limit_enabled", env_defaults.enabled),
            global_limit=overrides.get("global_rate_limit", env_defaults.global_limit),
            account_limit=overrides.get("account_rate_limit", env_defaults.account_limit),
            group_limit=overrides.get("group_rate_limit", env_defaults.group_limit),
            window_seconds=overrides.get("rate_window_seconds", env_defaults.window_seconds),
        )

    @staticmethod
    async def get_cached_rate_limit_config(db_factory: Any = None) -> RateLimitConfigValues:
        if db_factory is None:
            return normalize_rate_limit_from_env(get_settings())

        cache_key = _resolve_cache_key(db_factory)
        now = time.monotonic()

        cached: tuple[dict[str, Any], float] | None = None
        try:
            cached = _rate_limit_cache.get(cache_key)
        except TypeError:
            cached = _rate_limit_fallback_cache.get(id(cache_key))

        if cached is not None and now < cached[1]:
            return SystemSettingService._build_rate_limit_config(cached[0])

        observed_epoch = _rate_limit_cache_epoch
        try:
            async with db_factory() as db:
                overrides = await SystemSettingService.get_rate_limit_overrides(db)
            config = SystemSettingService._build_rate_limit_config(overrides)
        except Exception as exc:
            logger.warning(
                f"Failed to load rate limit settings from DB, falling back to env defaults: {exc}"
            )
            return normalize_rate_limit_from_env(get_settings())

        # 代次守卫：仅当读取期间未发生 invalidate_rate_limit_cache() 时才允许回填缓存
        if _rate_limit_cache_epoch == observed_epoch:
            expire_at = time.monotonic() + RATE_LIMIT_CACHE_TTL_SECONDS
            try:
                _rate_limit_cache[cache_key] = (overrides, expire_at)
            except TypeError:
                _rate_limit_fallback_cache[id(cache_key)] = (overrides, expire_at)

        return config
