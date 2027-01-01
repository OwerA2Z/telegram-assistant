from dataclasses import dataclass
import math
import re
import time
from typing import Any, Literal, Optional
from weakref import WeakKeyDictionary
from zoneinfo import ZoneInfo

from loguru import logger
from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.models.system_setting import SystemSetting
from app.schemas.system_setting import (
    ALLOWED_LOG_LEVELS,
    AiDiagnosisEnvDefaults,
    AiDiagnosisSettingsOut,
    AiDiagnosisSettingsPatch,
    AiDiagnosisSettingsUpdate,
    AppGeneralEnvDefaults,
    AppGeneralSettingsOut,
    AppGeneralSettingsUpdate,
    LoggingConfigValues,
    LoggingSettingsOut,
    LoggingSettingsUpdate,
    PlaybookEngineConfigValues,
    PlaybookEngineSettingsOut,
    PlaybookEngineSettingsUpdate,
    PublicSystemSettingsOut,
    RateLimitConfigValues,
    RateLimitSettingsOut,
    RateLimitSettingsUpdate,
    TelegramTaskQueueSettingsOut,
    TelegramTaskQueueSettingsUpdate,
    WorkerConfigValues,
    WorkerSettingsOut,
    WorkerSettingsUpdate,
)
from app.services.dify_client import normalize_dify_base_url
from app.services.session_store import decrypt_secret, encrypt_secret

# ── 统一安全默认值与边界（全链路唯一事实源，与 PUT 强校验边界一致） ──

SAFE_RATE_LIMIT_ENABLED = True
SAFE_RATE_LIMIT_GLOBAL = 30
SAFE_RATE_LIMIT_ACCOUNT = 15
SAFE_RATE_LIMIT_GROUP = 5
SAFE_RATE_LIMIT_WINDOW = 60

RATE_LIMIT_MIN = 0
RATE_LIMIT_MAX = 100000
RATE_WINDOW_MIN = 1
RATE_WINDOW_MAX = 86400

SAFE_APP_NAME = "凡人修仙助手"
SAFE_APP_TIMEZONE = "Asia/Shanghai"
SAFE_TELEGRAM_API_ID = 0

SAFE_QUEUE_LOCK_TTL = 180
SAFE_QUEUE_RUNNING_LEASE = 180
SAFE_QUEUE_HEARTBEAT_INTERVAL = 30
SAFE_QUEUE_POLL_INTERVAL = 1.0
SAFE_QUEUE_MAX_CONCURRENCY = 20
SAFE_QUEUE_SHUTDOWN_TIMEOUT = 30.0
SAFE_QUEUE_MAX_PENDING_PER_ACCOUNT = 50
SAFE_FLOOD_WAIT_MAX_SLEEP = 60
SAFE_RATE_LIMIT_MAX_DEFERRALS = 6

SAFE_PLAYBOOK_POLL_INTERVAL = 2.0
SAFE_PLAYBOOK_HEARTBEAT_INTERVAL = 15
SAFE_PLAYBOOK_RUNNING_LEASE = 90
SAFE_PLAYBOOK_DRAIN_TIMEOUT = 30.0
SAFE_REGEX_TEST_TIMEOUT = 1.5
SAFE_PLAYBOOK_MEMBER_DELAY_SCALE = 1.0
SAFE_PLAYBOOK_MEMBER_DELAY_MAX_SECONDS = 0.0

PLAYBOOK_MEMBER_DELAY_SCALE_MIN = 0.0
PLAYBOOK_MEMBER_DELAY_SCALE_MAX = 5.0
PLAYBOOK_MEMBER_DELAY_MAX_SECONDS_MIN = 0.0
PLAYBOOK_MEMBER_DELAY_MAX_SECONDS_MAX = 60.0

SAFE_LOG_LEVEL = "INFO"
SAFE_LOG_RETENTION_DAYS = 30

SAFE_DIFY_ENABLED = False
SAFE_DIFY_BASE_URL = ""
SAFE_DIFY_TIMEOUT_SECONDS = 45
SAFE_DIFY_MAX_LOGS = 30
SAFE_DIFY_MAX_CHARS = 24000

SETTINGS_CACHE_TTL_SECONDS = 3.0
RATE_LIMIT_CACHE_TTL_SECONDS = SETTINGS_CACHE_TTL_SECONDS

_INT_TEXT_RE = re.compile(r"^[+-]?\d+$")
_TRUE_STRINGS = frozenset({"true", "1", "yes", "on"})
_FALSE_STRINGS = frozenset({"false", "0", "no", "off"})

# 进程内引擎级弱引用缓存（缓存 DB 覆盖快照 overrides 而非内存 env 对象）+ 全局代次守卫
_rate_limit_cache: WeakKeyDictionary[object, tuple[dict[str, Any], float]] = WeakKeyDictionary()
_rate_limit_fallback_cache: dict[int, tuple[dict[str, Any], float]] = {}
_rate_limit_cache_epoch: int = 0

_app_general_cache: WeakKeyDictionary[object, tuple[dict[str, Any], float]] = WeakKeyDictionary()
_app_general_fallback_cache: dict[int, tuple[dict[str, Any], float]] = {}
_app_general_cache_epoch: int = 0

_worker_cache: WeakKeyDictionary[object, tuple[dict[str, Any], float]] = WeakKeyDictionary()
_worker_fallback_cache: dict[int, tuple[dict[str, Any], float]] = {}
_worker_cache_epoch: int = 0

_playbook_engine_cache: WeakKeyDictionary[object, tuple[dict[str, Any], float]] = WeakKeyDictionary()
_playbook_engine_fallback_cache: dict[int, tuple[dict[str, Any], float]] = {}
_playbook_engine_cache_epoch: int = 0

_logging_cache: WeakKeyDictionary[object, tuple[dict[str, Any], float]] = WeakKeyDictionary()
_logging_fallback_cache: dict[int, tuple[dict[str, Any], float]] = {}
_logging_cache_epoch: int = 0

_ai_diagnosis_cache: WeakKeyDictionary[object, tuple[dict[str, Any], float]] = WeakKeyDictionary()
_ai_diagnosis_fallback_cache: dict[int, tuple[dict[str, Any], float]] = {}
_ai_diagnosis_cache_epoch: int = 0


@dataclass(frozen=True)
class RuntimeAiDiagnosisConfig:
    enabled: bool
    base_url: str
    api_key: str
    timeout_seconds: int | float
    max_logs: int
    max_chars: int
    api_key_decrypt_error: bool = False
    config_load_error: bool = False
    source: Literal["db", "env"] = "env"

    @property
    def is_configured(self) -> bool:
        if self.config_load_error or self.api_key_decrypt_error:
            return False
        return bool(normalize_dify_base_url(self.base_url) and (self.api_key or "").strip())


class TelegramApiCredentialError(ValueError):
    """Telegram API 凭据缺失或已清空禁用。"""


class TelegramApiDecryptError(TelegramApiCredentialError):
    """数据库中的 TELEGRAM_API_HASH 密文无法解密（Fail-Closed，绝不回退 Env）。"""


def mask_secret_value(secret: str) -> str:
    if not secret:
        return ""
    if len(secret) <= 8:
        return "****"
    return f"{secret[:4]}****{secret[-4:]}"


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


def _parse_strict_float(raw: Any) -> float | None:
    if isinstance(raw, bool):
        return None
    if isinstance(raw, (int, float)):
        val = float(raw)
        return val if math.isfinite(val) else None
    if isinstance(raw, str):
        cleaned = raw.strip()
        if not cleaned:
            return None
        try:
            val = float(cleaned)
        except ValueError:
            return None
        return val if math.isfinite(val) else None
    return None


def _normalize_bounded_int(
    raw: Any,
    *,
    min_value: int,
    max_value: int,
    fallback: int,
    source: str,
) -> int:
    parsed = _parse_strict_int(raw)
    if parsed is None:
        logger.warning(f"Invalid integer from {source}: {raw!r}, falling back to {fallback}")
        return fallback
    if parsed < min_value:
        logger.warning(
            f"Integer from {source} below min ({parsed} < {min_value}), falling back to {fallback}"
        )
        return fallback
    if parsed > max_value:
        logger.warning(
            f"Integer from {source} exceeds max ({parsed} > {max_value}), clamping to {max_value}"
        )
        return max_value
    return parsed


def _normalize_bounded_float(
    raw: Any,
    *,
    min_value: float,
    max_value: float,
    fallback: float,
    source: str,
) -> float:
    parsed = _parse_strict_float(raw)
    if parsed is None:
        logger.warning(f"Invalid float from {source}: {raw!r}, falling back to {fallback}")
        return fallback
    if parsed < min_value:
        logger.warning(
            f"Float from {source} below min ({parsed} < {min_value}), falling back to {fallback}"
        )
        return fallback
    if parsed > max_value:
        logger.warning(
            f"Float from {source} exceeds max ({parsed} > {max_value}), clamping to {max_value}"
        )
        return max_value
    return parsed


def normalize_rate_limit_value(raw: Any, *, fallback: int, source: str) -> int:
    parsed = _parse_strict_int(raw)
    if parsed is None:
        logger.warning(
            f"Invalid rate limit integer from {source}: {raw!r}, falling back to {fallback}"
        )
        return fallback
    if parsed == 0:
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


def normalize_app_name(raw: Any, *, fallback: str = SAFE_APP_NAME, source: str) -> str:
    if isinstance(raw, str):
        cleaned = raw.strip()
        if 1 <= len(cleaned) <= 60:
            return cleaned
    logger.warning(f"Invalid app_name from {source}, falling back to default")
    return fallback


def normalize_app_timezone(raw: Any, *, fallback: str = SAFE_APP_TIMEZONE, source: str) -> str:
    if isinstance(raw, str):
        cleaned = raw.strip()
        if 1 <= len(cleaned) <= 64:
            try:
                ZoneInfo(cleaned)
                return cleaned
            except Exception:
                pass
    logger.warning(f"Invalid app_timezone from {source}: {raw!r}, falling back to {fallback}")
    return fallback


def normalize_telegram_api_id(raw: Any, *, fallback: int = SAFE_TELEGRAM_API_ID, source: str) -> int:
    return _normalize_bounded_int(
        raw, min_value=0, max_value=2147483647, fallback=fallback, source=source
    )


def normalize_app_general_env_defaults(env_cfg: Any) -> AppGeneralEnvDefaults:
    env_hash = (getattr(env_cfg, "TELEGRAM_API_HASH", "") or "").strip()
    return AppGeneralEnvDefaults(
        app_name=normalize_app_name(
            getattr(env_cfg, "APP_NAME", SAFE_APP_NAME),
            fallback=SAFE_APP_NAME,
            source="env.APP_NAME",
        ),
        app_timezone=normalize_app_timezone(
            getattr(env_cfg, "APP_TIMEZONE", SAFE_APP_TIMEZONE),
            fallback=SAFE_APP_TIMEZONE,
            source="env.APP_TIMEZONE",
        ),
        telegram_api_id=normalize_telegram_api_id(
            getattr(env_cfg, "TELEGRAM_API_ID", SAFE_TELEGRAM_API_ID),
            fallback=SAFE_TELEGRAM_API_ID,
            source="env.TELEGRAM_API_ID",
        ),
        telegram_api_hash_configured=bool(env_hash),
    )


def _enforce_worker_lease_invariants(values: dict[str, Any]) -> WorkerConfigValues:
    hb = int(values["queue_heartbeat_interval_seconds"])
    min_required = hb * 3
    lock_ttl = max(int(values["queue_lock_ttl_seconds"]), min_required)
    running_lease = max(int(values["queue_running_lease_seconds"]), min_required)
    lock_ttl = min(lock_ttl, 3600)
    running_lease = min(running_lease, 3600)
    return WorkerConfigValues(
        queue_lock_ttl_seconds=lock_ttl,
        queue_running_lease_seconds=running_lease,
        queue_heartbeat_interval_seconds=hb,
        queue_poll_interval_seconds=float(values["queue_poll_interval_seconds"]),
        queue_max_concurrency=int(values["queue_max_concurrency"]),
        queue_shutdown_timeout_seconds=float(values["queue_shutdown_timeout_seconds"]),
        queue_max_pending_per_account=int(values["queue_max_pending_per_account"]),
        flood_wait_max_sleep_seconds=int(values["flood_wait_max_sleep_seconds"]),
        rate_limit_max_deferrals=int(values["rate_limit_max_deferrals"]),
    )


def normalize_worker_from_env(env_cfg: Any) -> WorkerConfigValues:
    raw = {
        "queue_lock_ttl_seconds": _normalize_bounded_int(
            getattr(env_cfg, "QUEUE_LOCK_TTL_SECONDS", SAFE_QUEUE_LOCK_TTL),
            min_value=15,
            max_value=3600,
            fallback=SAFE_QUEUE_LOCK_TTL,
            source="env.QUEUE_LOCK_TTL_SECONDS",
        ),
        "queue_running_lease_seconds": _normalize_bounded_int(
            getattr(env_cfg, "QUEUE_RUNNING_LEASE_SECONDS", SAFE_QUEUE_RUNNING_LEASE),
            min_value=15,
            max_value=3600,
            fallback=SAFE_QUEUE_RUNNING_LEASE,
            source="env.QUEUE_RUNNING_LEASE_SECONDS",
        ),
        "queue_heartbeat_interval_seconds": _normalize_bounded_int(
            getattr(env_cfg, "QUEUE_HEARTBEAT_INTERVAL_SECONDS", SAFE_QUEUE_HEARTBEAT_INTERVAL),
            min_value=5,
            max_value=600,
            fallback=SAFE_QUEUE_HEARTBEAT_INTERVAL,
            source="env.QUEUE_HEARTBEAT_INTERVAL_SECONDS",
        ),
        "queue_poll_interval_seconds": _normalize_bounded_float(
            getattr(env_cfg, "QUEUE_POLL_INTERVAL_SECONDS", SAFE_QUEUE_POLL_INTERVAL),
            min_value=0.2,
            max_value=60.0,
            fallback=SAFE_QUEUE_POLL_INTERVAL,
            source="env.QUEUE_POLL_INTERVAL_SECONDS",
        ),
        "queue_max_concurrency": _normalize_bounded_int(
            getattr(env_cfg, "QUEUE_MAX_CONCURRENCY", SAFE_QUEUE_MAX_CONCURRENCY),
            min_value=1,
            max_value=200,
            fallback=SAFE_QUEUE_MAX_CONCURRENCY,
            source="env.QUEUE_MAX_CONCURRENCY",
        ),
        "queue_shutdown_timeout_seconds": _normalize_bounded_float(
            getattr(env_cfg, "QUEUE_SHUTDOWN_TIMEOUT_SECONDS", SAFE_QUEUE_SHUTDOWN_TIMEOUT),
            min_value=1.0,
            max_value=600.0,
            fallback=SAFE_QUEUE_SHUTDOWN_TIMEOUT,
            source="env.QUEUE_SHUTDOWN_TIMEOUT_SECONDS",
        ),
        "queue_max_pending_per_account": _normalize_bounded_int(
            getattr(env_cfg, "QUEUE_MAX_PENDING_PER_ACCOUNT", SAFE_QUEUE_MAX_PENDING_PER_ACCOUNT),
            min_value=0,
            max_value=1000,
            fallback=SAFE_QUEUE_MAX_PENDING_PER_ACCOUNT,
            source="env.QUEUE_MAX_PENDING_PER_ACCOUNT",
        ),
        "flood_wait_max_sleep_seconds": _normalize_bounded_int(
            getattr(env_cfg, "FLOOD_WAIT_MAX_SLEEP_SECONDS", SAFE_FLOOD_WAIT_MAX_SLEEP),
            min_value=0,
            max_value=3600,
            fallback=SAFE_FLOOD_WAIT_MAX_SLEEP,
            source="env.FLOOD_WAIT_MAX_SLEEP_SECONDS",
        ),
        "rate_limit_max_deferrals": _normalize_bounded_int(
            getattr(env_cfg, "RATE_LIMIT_MAX_DEFERRALS", SAFE_RATE_LIMIT_MAX_DEFERRALS),
            min_value=0,
            max_value=100,
            fallback=SAFE_RATE_LIMIT_MAX_DEFERRALS,
            source="env.RATE_LIMIT_MAX_DEFERRALS",
        ),
    }
    return _enforce_worker_lease_invariants(raw)


def _normalize_strict_range_float(
    raw: Any,
    *,
    min_value: float,
    max_value: float,
    fallback: float,
    source: str,
) -> float:
    """严格区间浮点归一化（仅用于新错峰键）：任一侧越界均回退 fallback，不做 clamp。"""
    parsed = _parse_strict_float(raw)
    if parsed is None:
        logger.warning(f"Invalid float from {source}: {raw!r}, falling back to {fallback}")
        return fallback
    if parsed < min_value or parsed > max_value:
        logger.warning(
            f"Float from {source} out of range ({parsed} not in [{min_value}, {max_value}]), falling back to {fallback}"
        )
        return fallback
    return parsed


def normalize_playbook_member_delay_scale(
    raw: Any,
    *,
    fallback: float = SAFE_PLAYBOOK_MEMBER_DELAY_SCALE,
    source: str,
) -> float:
    return _normalize_strict_range_float(
        raw,
        min_value=PLAYBOOK_MEMBER_DELAY_SCALE_MIN,
        max_value=PLAYBOOK_MEMBER_DELAY_SCALE_MAX,
        fallback=fallback,
        source=source,
    )


def normalize_playbook_member_delay_max_seconds(
    raw: Any,
    *,
    fallback: float = SAFE_PLAYBOOK_MEMBER_DELAY_MAX_SECONDS,
    source: str,
) -> float:
    return _normalize_strict_range_float(
        raw,
        min_value=PLAYBOOK_MEMBER_DELAY_MAX_SECONDS_MIN,
        max_value=PLAYBOOK_MEMBER_DELAY_MAX_SECONDS_MAX,
        fallback=fallback,
        source=source,
    )


def apply_member_delay_policy(
    delay_range: Optional[list[float]],
    *,
    scale: float = SAFE_PLAYBOOK_MEMBER_DELAY_SCALE,
    max_seconds: float = SAFE_PLAYBOOK_MEMBER_DELAY_MAX_SECONDS,
) -> Optional[list[float]]:
    if not isinstance(delay_range, (list, tuple)) or len(delay_range) != 2:
        return None
    raw_scale = float(scale)
    eff_scale = max(0.0, raw_scale) if math.isfinite(raw_scale) else SAFE_PLAYBOOK_MEMBER_DELAY_SCALE
    lo = max(0.0, float(delay_range[0]) * eff_scale)
    hi = max(lo, float(delay_range[1]) * eff_scale)
    raw_cap = float(max_seconds)
    cap = raw_cap if math.isfinite(raw_cap) else SAFE_PLAYBOOK_MEMBER_DELAY_MAX_SECONDS
    if cap > 0.0:
        lo = min(lo, cap)
        hi = min(hi, cap)
    return [round(lo, 3), round(hi, 3)]


def _enforce_playbook_lease_invariants(values: dict[str, Any]) -> PlaybookEngineConfigValues:
    hb = int(values["playbook_heartbeat_interval_seconds"])
    min_required = hb * 3
    lease = min(max(int(values["playbook_running_lease_seconds"]), min_required), 3600)
    return PlaybookEngineConfigValues(
        playbook_poll_interval_seconds=float(values["playbook_poll_interval_seconds"]),
        playbook_heartbeat_interval_seconds=hb,
        playbook_running_lease_seconds=lease,
        playbook_drain_timeout_seconds=float(values["playbook_drain_timeout_seconds"]),
        regex_test_timeout_seconds=float(values["regex_test_timeout_seconds"]),
        playbook_member_delay_scale=float(
            values.get("playbook_member_delay_scale", SAFE_PLAYBOOK_MEMBER_DELAY_SCALE)
        ),
        playbook_member_delay_max_seconds=float(
            values.get(
                "playbook_member_delay_max_seconds", SAFE_PLAYBOOK_MEMBER_DELAY_MAX_SECONDS
            )
        ),
    )


def normalize_playbook_engine_from_env(env_cfg: Any) -> PlaybookEngineConfigValues:
    raw = {
        "playbook_poll_interval_seconds": _normalize_bounded_float(
            getattr(env_cfg, "PLAYBOOK_POLL_INTERVAL_SECONDS", SAFE_PLAYBOOK_POLL_INTERVAL),
            min_value=0.2,
            max_value=60.0,
            fallback=SAFE_PLAYBOOK_POLL_INTERVAL,
            source="env.PLAYBOOK_POLL_INTERVAL_SECONDS",
        ),
        "playbook_heartbeat_interval_seconds": _normalize_bounded_int(
            getattr(
                env_cfg, "PLAYBOOK_HEARTBEAT_INTERVAL_SECONDS", SAFE_PLAYBOOK_HEARTBEAT_INTERVAL
            ),
            min_value=5,
            max_value=600,
            fallback=SAFE_PLAYBOOK_HEARTBEAT_INTERVAL,
            source="env.PLAYBOOK_HEARTBEAT_INTERVAL_SECONDS",
        ),
        "playbook_running_lease_seconds": _normalize_bounded_int(
            getattr(env_cfg, "PLAYBOOK_RUNNING_LEASE_SECONDS", SAFE_PLAYBOOK_RUNNING_LEASE),
            min_value=15,
            max_value=3600,
            fallback=SAFE_PLAYBOOK_RUNNING_LEASE,
            source="env.PLAYBOOK_RUNNING_LEASE_SECONDS",
        ),
        "playbook_drain_timeout_seconds": _normalize_bounded_float(
            getattr(env_cfg, "PLAYBOOK_DRAIN_TIMEOUT_SECONDS", SAFE_PLAYBOOK_DRAIN_TIMEOUT),
            min_value=1.0,
            max_value=600.0,
            fallback=SAFE_PLAYBOOK_DRAIN_TIMEOUT,
            source="env.PLAYBOOK_DRAIN_TIMEOUT_SECONDS",
        ),
        "regex_test_timeout_seconds": _normalize_bounded_float(
            getattr(env_cfg, "REGEX_TEST_TIMEOUT_SECONDS", SAFE_REGEX_TEST_TIMEOUT),
            min_value=0.2,
            max_value=30.0,
            fallback=SAFE_REGEX_TEST_TIMEOUT,
            source="env.REGEX_TEST_TIMEOUT_SECONDS",
        ),
        "playbook_member_delay_scale": normalize_playbook_member_delay_scale(
            getattr(env_cfg, "PLAYBOOK_MEMBER_DELAY_SCALE", SAFE_PLAYBOOK_MEMBER_DELAY_SCALE),
            fallback=SAFE_PLAYBOOK_MEMBER_DELAY_SCALE,
            source="env.PLAYBOOK_MEMBER_DELAY_SCALE",
        ),
        "playbook_member_delay_max_seconds": normalize_playbook_member_delay_max_seconds(
            getattr(
                env_cfg,
                "PLAYBOOK_MEMBER_DELAY_MAX_SECONDS",
                SAFE_PLAYBOOK_MEMBER_DELAY_MAX_SECONDS,
            ),
            fallback=SAFE_PLAYBOOK_MEMBER_DELAY_MAX_SECONDS,
            source="env.PLAYBOOK_MEMBER_DELAY_MAX_SECONDS",
        ),
    }
    return _enforce_playbook_lease_invariants(raw)


def normalize_log_level(raw: Any, *, fallback: str = SAFE_LOG_LEVEL, source: str) -> str:
    if isinstance(raw, str):
        cleaned = raw.strip().upper()
        if cleaned in ALLOWED_LOG_LEVELS:
            return cleaned
    logger.warning(f"Invalid log_level from {source}: {raw!r}, falling back to {fallback}")
    return fallback


def normalize_logging_from_env(env_cfg: Any) -> LoggingConfigValues:
    return LoggingConfigValues(
        log_level=normalize_log_level(
            getattr(env_cfg, "LOG_LEVEL", SAFE_LOG_LEVEL),
            fallback=SAFE_LOG_LEVEL,
            source="env.LOG_LEVEL",
        ),
        log_retention_days=_normalize_bounded_int(
            getattr(env_cfg, "LOG_RETENTION_DAYS", SAFE_LOG_RETENTION_DAYS),
            min_value=1,
            max_value=365,
            fallback=SAFE_LOG_RETENTION_DAYS,
            source="env.LOG_RETENTION_DAYS",
        ),
    )


def _normalize_bool_value(raw: Any, *, fallback: bool, source: str) -> bool:
    if isinstance(raw, bool):
        return raw
    if isinstance(raw, str):
        cleaned = raw.strip().lower()
        if cleaned in _TRUE_STRINGS:
            return True
        if cleaned in _FALSE_STRINGS:
            return False
    logger.warning(f"Invalid bool from {source}: {raw!r}, falling back to {fallback}")
    return fallback


def normalize_ai_diagnosis_env_defaults(env_cfg: Any) -> AiDiagnosisEnvDefaults:
    raw_url = getattr(env_cfg, "DIFY_BASE_URL", SAFE_DIFY_BASE_URL)
    normalized_url = normalize_dify_base_url(raw_url) or ""
    raw_key = (getattr(env_cfg, "DIFY_API_KEY", "") or "").strip()
    return AiDiagnosisEnvDefaults(
        dify_enabled=_normalize_bool_value(
            getattr(env_cfg, "DIFY_ENABLED", SAFE_DIFY_ENABLED),
            fallback=SAFE_DIFY_ENABLED,
            source="env.DIFY_ENABLED",
        ),
        dify_base_url=normalized_url,
        has_api_key=bool(raw_key),
        dify_timeout_seconds=_normalize_bounded_int(
            getattr(env_cfg, "DIFY_TIMEOUT_SECONDS", SAFE_DIFY_TIMEOUT_SECONDS),
            min_value=5,
            max_value=120,
            fallback=SAFE_DIFY_TIMEOUT_SECONDS,
            source="env.DIFY_TIMEOUT_SECONDS",
        ),
        dify_max_logs=_normalize_bounded_int(
            getattr(env_cfg, "DIFY_MAX_LOGS", SAFE_DIFY_MAX_LOGS),
            min_value=1,
            max_value=100,
            fallback=SAFE_DIFY_MAX_LOGS,
            source="env.DIFY_MAX_LOGS",
        ),
        dify_max_chars=_normalize_bounded_int(
            getattr(env_cfg, "DIFY_MAX_CHARS", SAFE_DIFY_MAX_CHARS),
            min_value=4000,
            max_value=60000,
            fallback=SAFE_DIFY_MAX_CHARS,
            source="env.DIFY_MAX_CHARS",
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


def _cache_get(
    weak_cache: WeakKeyDictionary[object, tuple[dict[str, Any], float]],
    fallback_cache: dict[int, tuple[dict[str, Any], float]],
    cache_key: object,
) -> dict[str, Any] | None:
    now = time.monotonic()
    try:
        cached = weak_cache.get(cache_key)
    except TypeError:
        cached = fallback_cache.get(id(cache_key))
    if cached is not None and now < cached[1]:
        return cached[0]
    return None


def _cache_set(
    weak_cache: WeakKeyDictionary[object, tuple[dict[str, Any], float]],
    fallback_cache: dict[int, tuple[dict[str, Any], float]],
    cache_key: object,
    value: dict[str, Any],
) -> None:
    expire_at = time.monotonic() + SETTINGS_CACHE_TTL_SECONDS
    try:
        weak_cache[cache_key] = (value, expire_at)
    except TypeError:
        fallback_cache[id(cache_key)] = (value, expire_at)


class SystemSettingService:
    # ── Queue delay ──
    TELEGRAM_TASK_QUEUE_DELAY_MIN = "telegram_task_queue_delay_min"
    TELEGRAM_TASK_QUEUE_DELAY_MAX = "telegram_task_queue_delay_max"

    # ── Rate limit ──
    RATE_LIMIT_ENABLED = "rate_limit_enabled"
    RATE_LIMIT_GLOBAL = "rate_limit_global"
    RATE_LIMIT_ACCOUNT = "rate_limit_account"
    RATE_LIMIT_GROUP = "rate_limit_group"
    RATE_LIMIT_WINDOW_SECONDS = "rate_limit_window_seconds"

    # ── App general & Telegram API ──
    APP_NAME = "app_name"
    APP_TIMEZONE = "app_timezone"
    TELEGRAM_API_ID = "telegram_api_id"
    TELEGRAM_API_HASH = "telegram_api_hash"

    # ── Worker ──
    QUEUE_LOCK_TTL_SECONDS = "queue_lock_ttl_seconds"
    QUEUE_RUNNING_LEASE_SECONDS = "queue_running_lease_seconds"
    QUEUE_HEARTBEAT_INTERVAL_SECONDS = "queue_heartbeat_interval_seconds"
    QUEUE_POLL_INTERVAL_SECONDS = "queue_poll_interval_seconds"
    QUEUE_MAX_CONCURRENCY = "queue_max_concurrency"
    QUEUE_SHUTDOWN_TIMEOUT_SECONDS = "queue_shutdown_timeout_seconds"
    QUEUE_MAX_PENDING_PER_ACCOUNT = "queue_max_pending_per_account"
    FLOOD_WAIT_MAX_SLEEP_SECONDS = "flood_wait_max_sleep_seconds"
    RATE_LIMIT_MAX_DEFERRALS = "rate_limit_max_deferrals"

    # ── Playbook Engine ──
    PLAYBOOK_POLL_INTERVAL_SECONDS = "playbook_poll_interval_seconds"
    PLAYBOOK_HEARTBEAT_INTERVAL_SECONDS = "playbook_heartbeat_interval_seconds"
    PLAYBOOK_RUNNING_LEASE_SECONDS = "playbook_running_lease_seconds"
    PLAYBOOK_DRAIN_TIMEOUT_SECONDS = "playbook_drain_timeout_seconds"
    REGEX_TEST_TIMEOUT_SECONDS = "regex_test_timeout_seconds"
    PLAYBOOK_MEMBER_DELAY_SCALE = "playbook_member_delay_scale"
    PLAYBOOK_MEMBER_DELAY_MAX_SECONDS = "playbook_member_delay_max_seconds"

    # ── Logging ──
    LOG_LEVEL = "log_level"
    LOG_RETENTION_DAYS = "log_retention_days"

    # ── AI Diagnosis (Dify Workflow) ──
    DIFY_ENABLED = "dify_enabled"
    DIFY_BASE_URL = "dify_base_url"
    DIFY_API_KEY = "dify_api_key"
    DIFY_TIMEOUT_SECONDS = "dify_timeout_seconds"
    DIFY_MAX_LOGS = "dify_max_logs"
    DIFY_MAX_CHARS = "dify_max_chars"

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

    APP_GENERAL_KEYS = (
        APP_NAME,
        APP_TIMEZONE,
        TELEGRAM_API_ID,
        TELEGRAM_API_HASH,
    )
    APP_GENERAL_DESCRIPTIONS = {
        APP_NAME: "应用展示名称（用于前端标题栏与登录页）",
        APP_TIMEZONE: "应用与定时调度默认 IANA 时区",
        TELEGRAM_API_ID: "Telegram 客户端全局 API ID（0 表示未配置/禁用）",
        TELEGRAM_API_HASH: "Telegram 客户端全局 API Hash（Fernet 加密存储，空串表示已清空禁用）",
    }

    WORKER_KEYS = (
        QUEUE_LOCK_TTL_SECONDS,
        QUEUE_RUNNING_LEASE_SECONDS,
        QUEUE_HEARTBEAT_INTERVAL_SECONDS,
        QUEUE_POLL_INTERVAL_SECONDS,
        QUEUE_MAX_CONCURRENCY,
        QUEUE_SHUTDOWN_TIMEOUT_SECONDS,
        QUEUE_MAX_PENDING_PER_ACCOUNT,
        FLOOD_WAIT_MAX_SLEEP_SECONDS,
        RATE_LIMIT_MAX_DEFERRALS,
    )
    WORKER_DESCRIPTIONS = {
        QUEUE_LOCK_TTL_SECONDS: "账号发信 Redis 分布式锁 TTL（秒，>= 心跳间隔 * 3）",
        QUEUE_RUNNING_LEASE_SECONDS: "队列任务运行租期（秒，>= 心跳间隔 * 3）",
        QUEUE_HEARTBEAT_INTERVAL_SECONDS: "队列任务心跳续租间隔（秒）",
        QUEUE_POLL_INTERVAL_SECONDS: "任务队列轮询间隔（秒）",
        QUEUE_MAX_CONCURRENCY: "队列最大并发执行任务数",
        QUEUE_SHUTDOWN_TIMEOUT_SECONDS: "队列 Worker 停机排空超时（秒）",
        QUEUE_MAX_PENDING_PER_ACCOUNT: "单账号待执行队列上限（条，0表示不限制）",
        FLOOD_WAIT_MAX_SLEEP_SECONDS: "遇到 Telegram FloodWait 自动等待重试上限（秒）",
        RATE_LIMIT_MAX_DEFERRALS: "触发群/全局限流时单任务最大顺延次数",
    }

    PLAYBOOK_ENGINE_KEYS = (
        PLAYBOOK_POLL_INTERVAL_SECONDS,
        PLAYBOOK_HEARTBEAT_INTERVAL_SECONDS,
        PLAYBOOK_RUNNING_LEASE_SECONDS,
        PLAYBOOK_DRAIN_TIMEOUT_SECONDS,
        REGEX_TEST_TIMEOUT_SECONDS,
        PLAYBOOK_MEMBER_DELAY_SCALE,
        PLAYBOOK_MEMBER_DELAY_MAX_SECONDS,
    )
    PLAYBOOK_ENGINE_DESCRIPTIONS = {
        PLAYBOOK_POLL_INTERVAL_SECONDS: "剧本引擎巡检与自愈基础间隔（秒）",
        PLAYBOOK_HEARTBEAT_INTERVAL_SECONDS: "剧本运行心跳续租间隔（秒）",
        PLAYBOOK_RUNNING_LEASE_SECONDS: "剧本运行僵死判定租期（秒，>= 心跳间隔 * 3）",
        PLAYBOOK_DRAIN_TIMEOUT_SECONDS: "剧本独占启动前等待同账号日常队列排空超时（秒）",
        REGEX_TEST_TIMEOUT_SECONDS: "剧本正则在线测试子进程超时（秒）",
        PLAYBOOK_MEMBER_DELAY_SCALE: "协同剧本多账号错峰发言全局倍率（0~5，1.0=按模板原值，0=无间隔）",
        PLAYBOOK_MEMBER_DELAY_MAX_SECONDS: "协同剧本多账号错峰发言单次上限（秒，0~60，0=不限制）",
    }

    LOGGING_KEYS = (
        LOG_LEVEL,
        LOG_RETENTION_DAYS,
    )
    LOGGING_DESCRIPTIONS = {
        LOG_LEVEL: "应用运行日志输出级别（DEBUG/INFO/WARNING/ERROR）",
        LOG_RETENTION_DAYS: "本地滚动日志文件保留天数（1~365）",
    }

    AI_DIAGNOSIS_KEYS = (
        DIFY_ENABLED,
        DIFY_BASE_URL,
        DIFY_API_KEY,
        DIFY_TIMEOUT_SECONDS,
        DIFY_MAX_LOGS,
        DIFY_MAX_CHARS,
    )
    AI_DIAGNOSIS_DESCRIPTIONS = {
        DIFY_ENABLED: "是否启用发送日志 Dify Workflow AI 失败诊断（true/false）",
        DIFY_BASE_URL: "Dify API Base URL（仅允许 http/https，归一化至 /v1）",
        DIFY_API_KEY: "Dify Workflow App API Key（Fernet 加密存储，空串表示已清空）",
        DIFY_TIMEOUT_SECONDS: "AI 诊断单次外呼超时时间（秒，5~120）",
        DIFY_MAX_LOGS: "单次 AI 诊断最多纳入日志条数（1~100）",
        DIFY_MAX_CHARS: "单次 AI 诊断脱敏载荷最大字符预算（4000~60000）",
    }

    # ── 分组独立幂等种子（仅对 DB 缺失键写入，已存在键含显式清空态绝不覆写） ──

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
    async def ensure_app_general_defaults(db: AsyncSession) -> None:
        cfg = get_settings()
        env_defaults = normalize_app_general_env_defaults(cfg)
        raw_env_hash = (cfg.TELEGRAM_API_HASH or "").strip()

        for key in SystemSettingService.APP_GENERAL_KEYS:
            setting = await db.get(SystemSetting, key)
            if setting is not None:
                # 已存在键（包含管理员显式清空为 "" / "0" 的禁用态）绝不覆写
                continue
            if key == SystemSettingService.APP_NAME:
                val = env_defaults.app_name
            elif key == SystemSettingService.APP_TIMEZONE:
                val = env_defaults.app_timezone
            elif key == SystemSettingService.TELEGRAM_API_ID:
                val = str(env_defaults.telegram_api_id)
            else:
                val = encrypt_secret(raw_env_hash) if raw_env_hash else ""
            db.add(
                SystemSetting(
                    key=key,
                    value=val,
                    description=SystemSettingService.APP_GENERAL_DESCRIPTIONS[key],
                )
            )
        await db.flush()

    @staticmethod
    async def ensure_worker_defaults(db: AsyncSession) -> None:
        env_defaults = normalize_worker_from_env(get_settings())
        default_values = {
            SystemSettingService.QUEUE_LOCK_TTL_SECONDS: str(env_defaults.queue_lock_ttl_seconds),
            SystemSettingService.QUEUE_RUNNING_LEASE_SECONDS: str(
                env_defaults.queue_running_lease_seconds
            ),
            SystemSettingService.QUEUE_HEARTBEAT_INTERVAL_SECONDS: str(
                env_defaults.queue_heartbeat_interval_seconds
            ),
            SystemSettingService.QUEUE_POLL_INTERVAL_SECONDS: str(
                env_defaults.queue_poll_interval_seconds
            ),
            SystemSettingService.QUEUE_MAX_CONCURRENCY: str(env_defaults.queue_max_concurrency),
            SystemSettingService.QUEUE_SHUTDOWN_TIMEOUT_SECONDS: str(
                env_defaults.queue_shutdown_timeout_seconds
            ),
            SystemSettingService.QUEUE_MAX_PENDING_PER_ACCOUNT: str(
                env_defaults.queue_max_pending_per_account
            ),
            SystemSettingService.FLOOD_WAIT_MAX_SLEEP_SECONDS: str(
                env_defaults.flood_wait_max_sleep_seconds
            ),
            SystemSettingService.RATE_LIMIT_MAX_DEFERRALS: str(
                env_defaults.rate_limit_max_deferrals
            ),
        }
        for key in SystemSettingService.WORKER_KEYS:
            setting = await db.get(SystemSetting, key)
            if not setting:
                db.add(
                    SystemSetting(
                        key=key,
                        value=default_values[key],
                        description=SystemSettingService.WORKER_DESCRIPTIONS[key],
                    )
                )
        await db.flush()

    @staticmethod
    async def ensure_playbook_engine_defaults(db: AsyncSession) -> None:
        env_defaults = normalize_playbook_engine_from_env(get_settings())
        default_values = {
            SystemSettingService.PLAYBOOK_POLL_INTERVAL_SECONDS: str(
                env_defaults.playbook_poll_interval_seconds
            ),
            SystemSettingService.PLAYBOOK_HEARTBEAT_INTERVAL_SECONDS: str(
                env_defaults.playbook_heartbeat_interval_seconds
            ),
            SystemSettingService.PLAYBOOK_RUNNING_LEASE_SECONDS: str(
                env_defaults.playbook_running_lease_seconds
            ),
            SystemSettingService.PLAYBOOK_DRAIN_TIMEOUT_SECONDS: str(
                env_defaults.playbook_drain_timeout_seconds
            ),
            SystemSettingService.REGEX_TEST_TIMEOUT_SECONDS: str(
                env_defaults.regex_test_timeout_seconds
            ),
            SystemSettingService.PLAYBOOK_MEMBER_DELAY_SCALE: str(
                env_defaults.playbook_member_delay_scale
            ),
            SystemSettingService.PLAYBOOK_MEMBER_DELAY_MAX_SECONDS: str(
                env_defaults.playbook_member_delay_max_seconds
            ),
        }
        for key in SystemSettingService.PLAYBOOK_ENGINE_KEYS:
            setting = await db.get(SystemSetting, key)
            if not setting:
                db.add(
                    SystemSetting(
                        key=key,
                        value=default_values[key],
                        description=SystemSettingService.PLAYBOOK_ENGINE_DESCRIPTIONS[key],
                    )
                )
        await db.flush()

    @staticmethod
    async def ensure_logging_defaults(db: AsyncSession) -> None:
        env_defaults = normalize_logging_from_env(get_settings())
        default_values = {
            SystemSettingService.LOG_LEVEL: env_defaults.log_level,
            SystemSettingService.LOG_RETENTION_DAYS: str(env_defaults.log_retention_days),
        }
        for key in SystemSettingService.LOGGING_KEYS:
            setting = await db.get(SystemSetting, key)
            if not setting:
                db.add(
                    SystemSetting(
                        key=key,
                        value=default_values[key],
                        description=SystemSettingService.LOGGING_DESCRIPTIONS[key],
                    )
                )
        await db.flush()

    @staticmethod
    async def ensure_defaults(db: AsyncSession) -> None:
        """启动初始化组合入口（仅由 prepare_database() 调用）。"""
        await SystemSettingService.ensure_telegram_task_queue_defaults(db)
        await SystemSettingService.ensure_rate_limit_defaults(db)
        await SystemSettingService.ensure_app_general_defaults(db)
        await SystemSettingService.ensure_worker_defaults(db)
        await SystemSettingService.ensure_playbook_engine_defaults(db)
        await SystemSettingService.ensure_logging_defaults(db)

    # ── Queue Delay ──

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

    # ── Rate Limit ──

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
        cached = _cache_get(_rate_limit_cache, _rate_limit_fallback_cache, cache_key)
        if cached is not None:
            return SystemSettingService._build_rate_limit_config(cached)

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

        if _rate_limit_cache_epoch == observed_epoch:
            _cache_set(_rate_limit_cache, _rate_limit_fallback_cache, cache_key, overrides)

        return config

    # ── App General & Telegram API (CR-04 三态解析) ──

    @staticmethod
    async def get_app_general_overrides(db: AsyncSession) -> dict[str, Any]:
        """严格纯只读（零 add / 零 flush）。精确保留 DB 键存在性以区分缺键与显式清空态。"""
        result = await db.execute(
            select(SystemSetting.key, SystemSetting.value).where(
                SystemSetting.key.in_(SystemSettingService.APP_GENERAL_KEYS)
            )
        )
        rows = {key: value for key, value in result.all()}
        if not rows:
            return {}

        env_defaults = normalize_app_general_env_defaults(get_settings())
        overrides: dict[str, Any] = {}

        if SystemSettingService.APP_NAME in rows:
            overrides["app_name"] = normalize_app_name(
                rows[SystemSettingService.APP_NAME],
                fallback=env_defaults.app_name,
                source=f"db.{SystemSettingService.APP_NAME}",
            )
        if SystemSettingService.APP_TIMEZONE in rows:
            overrides["app_timezone"] = normalize_app_timezone(
                rows[SystemSettingService.APP_TIMEZONE],
                fallback=env_defaults.app_timezone,
                source=f"db.{SystemSettingService.APP_TIMEZONE}",
            )
        if SystemSettingService.TELEGRAM_API_ID in rows:
            overrides["telegram_api_id"] = normalize_telegram_api_id(
                rows[SystemSettingService.TELEGRAM_API_ID],
                fallback=0,
                source=f"db.{SystemSettingService.TELEGRAM_API_ID}",
            )
        if SystemSettingService.TELEGRAM_API_HASH in rows:
            # 保留原始 DB 值（"" 表示显式清空禁用态；非空表示 Fernet 密文）
            overrides["telegram_api_hash_raw"] = rows[SystemSettingService.TELEGRAM_API_HASH] or ""
        return overrides

    @staticmethod
    async def get_public_settings(db: AsyncSession) -> PublicSystemSettingsOut:
        """严格纯只读，仅返回非敏感展示名称。"""
        env_defaults = normalize_app_general_env_defaults(get_settings())
        overrides = await SystemSettingService.get_app_general_overrides(db)
        return PublicSystemSettingsOut(
            app_name=overrides.get("app_name", env_defaults.app_name),
        )

    @staticmethod
    async def get_app_general_settings(db: AsyncSession) -> AppGeneralSettingsOut:
        """严格纯只读，telegram_api_hash 永不返回明文。"""
        cfg = get_settings()
        env_defaults = normalize_app_general_env_defaults(cfg)
        overrides = await SystemSettingService.get_app_general_overrides(db)

        app_name = overrides.get("app_name", env_defaults.app_name)
        app_timezone = overrides.get("app_timezone", env_defaults.app_timezone)
        telegram_api_id = overrides.get("telegram_api_id", env_defaults.telegram_api_id)

        if "telegram_api_hash_raw" in overrides:
            raw_db_hash = overrides["telegram_api_hash_raw"]
            if not raw_db_hash:
                # 显式清空禁用态，绝不回退 Env
                hash_configured = False
                hash_masked = ""
            else:
                try:
                    plain = decrypt_secret(raw_db_hash)
                    hash_configured = bool(plain)
                    hash_masked = mask_secret_value(plain) if plain else ""
                except Exception:
                    # 解密失败绝不回退 Env，也不暴露密文
                    hash_configured = True
                    hash_masked = "[密文无法解密，请重新保存]"
        else:
            # DB 缺键（未种子测试库）回退 Env 展示脱敏值
            env_hash = (cfg.TELEGRAM_API_HASH or "").strip()
            hash_configured = bool(env_hash)
            hash_masked = mask_secret_value(env_hash) if env_hash else ""

        return AppGeneralSettingsOut(
            app_name=app_name,
            app_timezone=app_timezone,
            telegram_api_id=telegram_api_id,
            telegram_api_hash_configured=hash_configured,
            telegram_api_hash_masked=hash_masked,
            env_defaults=env_defaults,
            restart_required_fields=["app_timezone"],
        )

    @staticmethod
    async def update_app_general_settings_with_audit(
        db: AsyncSession,
        payload: AppGeneralSettingsUpdate,
        *,
        operator: str = "admin",
    ) -> tuple[AppGeneralSettingsOut, str]:
        """
        按固定键序加锁更新基础设置与 Telegram API，并返回脱敏审计摘要。
        CR-CODE-03：绝不在此处（commit 之前）输出成功审计日志、清缓存或改全局镜像，
        统一由调用方在 await db.commit() 成功后触发。
        """
        await SystemSettingService.ensure_app_general_defaults(db)
        await db.execute(
            select(SystemSetting.key)
            .where(SystemSetting.key.in_(SystemSettingService.APP_GENERAL_KEYS))
            .order_by(SystemSetting.key)
            .with_for_update()
        )

        hash_audit_state = "unchanged"
        new_hash_db_value: str | None = None

        if payload.clear_telegram_api_hash:
            new_hash_db_value = ""
            hash_audit_state = "cleared"
        elif payload.restore_telegram_api_hash_from_env:
            env_hash = (get_settings().TELEGRAM_API_HASH or "").strip()
            if not env_hash:
                raise ValueError(
                    "当前环境变量未配置 TELEGRAM_API_HASH，无法从环境变量恢复（原有数据库配置已保留）"
                )
            new_hash_db_value = encrypt_secret(env_hash)
            hash_audit_state = f"restored_from_env(masked={mask_secret_value(env_hash)})"
        elif payload.telegram_api_hash is not None:
            new_hash_db_value = encrypt_secret(payload.telegram_api_hash)
            hash_audit_state = f"updated(masked={mask_secret_value(payload.telegram_api_hash)})"

        ordered_updates: list[tuple[str, str]] = [
            (SystemSettingService.APP_NAME, payload.app_name),
            (SystemSettingService.APP_TIMEZONE, payload.app_timezone),
            (SystemSettingService.TELEGRAM_API_ID, str(payload.telegram_api_id)),
        ]
        if new_hash_db_value is not None:
            ordered_updates.append((SystemSettingService.TELEGRAM_API_HASH, new_hash_db_value))

        for key, value in ordered_updates:
            await db.execute(
                update(SystemSetting)
                .where(SystemSetting.key == key)
                .values(value=value)
            )
        await db.flush()

        audit_message = (
            f"Admin '{operator}' updated app-general settings: "
            f"app_name={payload.app_name!r}, app_timezone={payload.app_timezone!r}, "
            f"telegram_api_id={payload.telegram_api_id}, telegram_api_hash={hash_audit_state}"
        )
        result = await SystemSettingService.get_app_general_settings(db)
        return result, audit_message

    @staticmethod
    async def update_app_general_settings(
        db: AsyncSession,
        payload: AppGeneralSettingsUpdate,
        *,
        operator: str = "admin",
    ) -> AppGeneralSettingsOut:
        result, _ = await SystemSettingService.update_app_general_settings_with_audit(
            db, payload, operator=operator
        )
        return result

    @staticmethod
    def invalidate_app_general_cache() -> None:
        global _app_general_cache_epoch
        _app_general_cache_epoch += 1
        _app_general_cache.clear()
        _app_general_fallback_cache.clear()

    @staticmethod
    async def get_cached_telegram_api_config(db_factory: Any = None) -> tuple[int, str]:
        """
        CR-04 三态解析（供 TelethonManager 运行期使用）：
        - DB 缺键（未种子测试库）：回退 Env；
        - DB 键存在且为清空态（"0" / ""）：返回 0 / ""，绝不回退 Env；
        - DB 键存在且为非空密文但解密失败：抛 TelegramApiDecryptError（Fail-Closed），绝不回退 Env。
        """
        cfg = get_settings()
        env_id = normalize_telegram_api_id(
            getattr(cfg, "TELEGRAM_API_ID", 0), fallback=0, source="env.TELEGRAM_API_ID"
        )
        env_hash = (getattr(cfg, "TELEGRAM_API_HASH", "") or "").strip()

        if db_factory is None:
            return env_id, env_hash

        cache_key = _resolve_cache_key(db_factory)
        overrides = _cache_get(_app_general_cache, _app_general_fallback_cache, cache_key)
        if overrides is None:
            observed_epoch = _app_general_cache_epoch
            async with db_factory() as db:
                overrides = await SystemSettingService.get_app_general_overrides(db)
            if _app_general_cache_epoch == observed_epoch:
                _cache_set(_app_general_cache, _app_general_fallback_cache, cache_key, overrides)

        api_id = overrides["telegram_api_id"] if "telegram_api_id" in overrides else env_id

        if "telegram_api_hash_raw" not in overrides:
            api_hash = env_hash
        else:
            raw_db_hash = overrides["telegram_api_hash_raw"]
            if not raw_db_hash:
                # 显式清空禁用态，绝不回退 Env
                api_hash = ""
            else:
                try:
                    api_hash = decrypt_secret(raw_db_hash)
                except Exception as exc:
                    raise TelegramApiDecryptError(
                        "数据库中的 TELEGRAM_API_HASH 无法解密，请检查加密密钥配置或在系统设置中重新保存"
                    ) from exc

        return api_id, api_hash

    # ── Worker Settings ──

    @staticmethod
    async def get_worker_overrides(db: AsyncSession) -> dict[str, Any]:
        """严格纯只读（零 add / 零 flush），空表返回 {}。"""
        result = await db.execute(
            select(SystemSetting.key, SystemSetting.value).where(
                SystemSetting.key.in_(SystemSettingService.WORKER_KEYS)
            )
        )
        rows = {key: value for key, value in result.all()}
        if not rows:
            return {}

        env_defaults = normalize_worker_from_env(get_settings())
        overrides: dict[str, Any] = {}

        if SystemSettingService.QUEUE_LOCK_TTL_SECONDS in rows:
            overrides["queue_lock_ttl_seconds"] = _normalize_bounded_int(
                rows[SystemSettingService.QUEUE_LOCK_TTL_SECONDS],
                min_value=15,
                max_value=3600,
                fallback=env_defaults.queue_lock_ttl_seconds,
                source=f"db.{SystemSettingService.QUEUE_LOCK_TTL_SECONDS}",
            )
        if SystemSettingService.QUEUE_RUNNING_LEASE_SECONDS in rows:
            overrides["queue_running_lease_seconds"] = _normalize_bounded_int(
                rows[SystemSettingService.QUEUE_RUNNING_LEASE_SECONDS],
                min_value=15,
                max_value=3600,
                fallback=env_defaults.queue_running_lease_seconds,
                source=f"db.{SystemSettingService.QUEUE_RUNNING_LEASE_SECONDS}",
            )
        if SystemSettingService.QUEUE_HEARTBEAT_INTERVAL_SECONDS in rows:
            overrides["queue_heartbeat_interval_seconds"] = _normalize_bounded_int(
                rows[SystemSettingService.QUEUE_HEARTBEAT_INTERVAL_SECONDS],
                min_value=5,
                max_value=600,
                fallback=env_defaults.queue_heartbeat_interval_seconds,
                source=f"db.{SystemSettingService.QUEUE_HEARTBEAT_INTERVAL_SECONDS}",
            )
        if SystemSettingService.QUEUE_POLL_INTERVAL_SECONDS in rows:
            overrides["queue_poll_interval_seconds"] = _normalize_bounded_float(
                rows[SystemSettingService.QUEUE_POLL_INTERVAL_SECONDS],
                min_value=0.2,
                max_value=60.0,
                fallback=env_defaults.queue_poll_interval_seconds,
                source=f"db.{SystemSettingService.QUEUE_POLL_INTERVAL_SECONDS}",
            )
        if SystemSettingService.QUEUE_MAX_CONCURRENCY in rows:
            overrides["queue_max_concurrency"] = _normalize_bounded_int(
                rows[SystemSettingService.QUEUE_MAX_CONCURRENCY],
                min_value=1,
                max_value=200,
                fallback=env_defaults.queue_max_concurrency,
                source=f"db.{SystemSettingService.QUEUE_MAX_CONCURRENCY}",
            )
        if SystemSettingService.QUEUE_SHUTDOWN_TIMEOUT_SECONDS in rows:
            overrides["queue_shutdown_timeout_seconds"] = _normalize_bounded_float(
                rows[SystemSettingService.QUEUE_SHUTDOWN_TIMEOUT_SECONDS],
                min_value=1.0,
                max_value=600.0,
                fallback=env_defaults.queue_shutdown_timeout_seconds,
                source=f"db.{SystemSettingService.QUEUE_SHUTDOWN_TIMEOUT_SECONDS}",
            )
        if SystemSettingService.QUEUE_MAX_PENDING_PER_ACCOUNT in rows:
            overrides["queue_max_pending_per_account"] = _normalize_bounded_int(
                rows[SystemSettingService.QUEUE_MAX_PENDING_PER_ACCOUNT],
                min_value=0,
                max_value=1000,
                fallback=env_defaults.queue_max_pending_per_account,
                source=f"db.{SystemSettingService.QUEUE_MAX_PENDING_PER_ACCOUNT}",
            )
        if SystemSettingService.FLOOD_WAIT_MAX_SLEEP_SECONDS in rows:
            overrides["flood_wait_max_sleep_seconds"] = _normalize_bounded_int(
                rows[SystemSettingService.FLOOD_WAIT_MAX_SLEEP_SECONDS],
                min_value=0,
                max_value=3600,
                fallback=env_defaults.flood_wait_max_sleep_seconds,
                source=f"db.{SystemSettingService.FLOOD_WAIT_MAX_SLEEP_SECONDS}",
            )
        if SystemSettingService.RATE_LIMIT_MAX_DEFERRALS in rows:
            overrides["rate_limit_max_deferrals"] = _normalize_bounded_int(
                rows[SystemSettingService.RATE_LIMIT_MAX_DEFERRALS],
                min_value=0,
                max_value=100,
                fallback=env_defaults.rate_limit_max_deferrals,
                source=f"db.{SystemSettingService.RATE_LIMIT_MAX_DEFERRALS}",
            )
        return overrides

    @staticmethod
    def _build_worker_config(overrides: dict[str, Any]) -> WorkerConfigValues:
        env_defaults = normalize_worker_from_env(get_settings())
        merged = {
            "queue_lock_ttl_seconds": overrides.get(
                "queue_lock_ttl_seconds", env_defaults.queue_lock_ttl_seconds
            ),
            "queue_running_lease_seconds": overrides.get(
                "queue_running_lease_seconds", env_defaults.queue_running_lease_seconds
            ),
            "queue_heartbeat_interval_seconds": overrides.get(
                "queue_heartbeat_interval_seconds", env_defaults.queue_heartbeat_interval_seconds
            ),
            "queue_poll_interval_seconds": overrides.get(
                "queue_poll_interval_seconds", env_defaults.queue_poll_interval_seconds
            ),
            "queue_max_concurrency": overrides.get(
                "queue_max_concurrency", env_defaults.queue_max_concurrency
            ),
            "queue_shutdown_timeout_seconds": overrides.get(
                "queue_shutdown_timeout_seconds", env_defaults.queue_shutdown_timeout_seconds
            ),
            "queue_max_pending_per_account": overrides.get(
                "queue_max_pending_per_account", env_defaults.queue_max_pending_per_account
            ),
            "flood_wait_max_sleep_seconds": overrides.get(
                "flood_wait_max_sleep_seconds", env_defaults.flood_wait_max_sleep_seconds
            ),
            "rate_limit_max_deferrals": overrides.get(
                "rate_limit_max_deferrals", env_defaults.rate_limit_max_deferrals
            ),
        }
        return _enforce_worker_lease_invariants(merged)

    @staticmethod
    async def get_worker_settings(db: AsyncSession) -> WorkerSettingsOut:
        """严格纯只读（零 add / 零 flush）。"""
        env_defaults = normalize_worker_from_env(get_settings())
        overrides = await SystemSettingService.get_worker_overrides(db)
        cfg = SystemSettingService._build_worker_config(overrides)
        return WorkerSettingsOut(**cfg.model_dump(), env_defaults=env_defaults)

    @staticmethod
    async def update_worker_settings(
        db: AsyncSession,
        payload: WorkerSettingsUpdate,
    ) -> WorkerSettingsOut:
        await SystemSettingService.ensure_worker_defaults(db)
        await db.execute(
            select(SystemSetting.key)
            .where(SystemSetting.key.in_(SystemSettingService.WORKER_KEYS))
            .order_by(SystemSetting.key)
            .with_for_update()
        )
        ordered_values: list[tuple[str, str]] = [
            (SystemSettingService.QUEUE_LOCK_TTL_SECONDS, str(payload.queue_lock_ttl_seconds)),
            (
                SystemSettingService.QUEUE_RUNNING_LEASE_SECONDS,
                str(payload.queue_running_lease_seconds),
            ),
            (
                SystemSettingService.QUEUE_HEARTBEAT_INTERVAL_SECONDS,
                str(payload.queue_heartbeat_interval_seconds),
            ),
            (
                SystemSettingService.QUEUE_POLL_INTERVAL_SECONDS,
                str(payload.queue_poll_interval_seconds),
            ),
            (SystemSettingService.QUEUE_MAX_CONCURRENCY, str(payload.queue_max_concurrency)),
            (
                SystemSettingService.QUEUE_SHUTDOWN_TIMEOUT_SECONDS,
                str(payload.queue_shutdown_timeout_seconds),
            ),
            (
                SystemSettingService.FLOOD_WAIT_MAX_SLEEP_SECONDS,
                str(payload.flood_wait_max_sleep_seconds),
            ),
            (SystemSettingService.RATE_LIMIT_MAX_DEFERRALS, str(payload.rate_limit_max_deferrals)),
        ]
        if payload.queue_max_pending_per_account is not None:
            ordered_values.append(
                (
                    SystemSettingService.QUEUE_MAX_PENDING_PER_ACCOUNT,
                    str(payload.queue_max_pending_per_account),
                )
            )
        ordered_values.sort(key=lambda pair: pair[0])
        for key, value in ordered_values:
            await db.execute(
                update(SystemSetting)
                .where(SystemSetting.key == key)
                .values(value=value)
            )
        await db.flush()
        return await SystemSettingService.get_worker_settings(db)

    @staticmethod
    def invalidate_worker_cache() -> None:
        global _worker_cache_epoch
        _worker_cache_epoch += 1
        _worker_cache.clear()
        _worker_fallback_cache.clear()

    @staticmethod
    async def get_cached_worker_overrides(db_factory: Any = None) -> dict[str, Any]:
        """返回纯 DB 覆盖字典（空表返 {}），供执行器保留空表时对模块常量的 monkeypatch 兼容。"""
        if db_factory is None:
            return {}
        cache_key = _resolve_cache_key(db_factory)
        cached = _cache_get(_worker_cache, _worker_fallback_cache, cache_key)
        if cached is not None:
            return cached

        observed_epoch = _worker_cache_epoch
        try:
            async with db_factory() as db:
                overrides = await SystemSettingService.get_worker_overrides(db)
        except Exception as exc:
            logger.warning(f"Failed to load worker settings from DB, falling back: {exc}")
            return {}

        if _worker_cache_epoch == observed_epoch:
            _cache_set(_worker_cache, _worker_fallback_cache, cache_key, overrides)
        return overrides

    @staticmethod
    async def get_cached_worker_config(db_factory: Any = None) -> WorkerConfigValues:
        overrides = await SystemSettingService.get_cached_worker_overrides(db_factory)
        return SystemSettingService._build_worker_config(overrides)

    # ── Playbook Engine Settings ──

    @staticmethod
    async def get_playbook_engine_overrides(db: AsyncSession) -> dict[str, Any]:
        """严格纯只读（零 add / 零 flush），空表返回 {}。"""
        result = await db.execute(
            select(SystemSetting.key, SystemSetting.value).where(
                SystemSetting.key.in_(SystemSettingService.PLAYBOOK_ENGINE_KEYS)
            )
        )
        rows = {key: value for key, value in result.all()}
        if not rows:
            return {}

        env_defaults = normalize_playbook_engine_from_env(get_settings())
        overrides: dict[str, Any] = {}

        if SystemSettingService.PLAYBOOK_POLL_INTERVAL_SECONDS in rows:
            overrides["playbook_poll_interval_seconds"] = _normalize_bounded_float(
                rows[SystemSettingService.PLAYBOOK_POLL_INTERVAL_SECONDS],
                min_value=0.2,
                max_value=60.0,
                fallback=env_defaults.playbook_poll_interval_seconds,
                source=f"db.{SystemSettingService.PLAYBOOK_POLL_INTERVAL_SECONDS}",
            )
        if SystemSettingService.PLAYBOOK_HEARTBEAT_INTERVAL_SECONDS in rows:
            overrides["playbook_heartbeat_interval_seconds"] = _normalize_bounded_int(
                rows[SystemSettingService.PLAYBOOK_HEARTBEAT_INTERVAL_SECONDS],
                min_value=5,
                max_value=600,
                fallback=env_defaults.playbook_heartbeat_interval_seconds,
                source=f"db.{SystemSettingService.PLAYBOOK_HEARTBEAT_INTERVAL_SECONDS}",
            )
        if SystemSettingService.PLAYBOOK_RUNNING_LEASE_SECONDS in rows:
            overrides["playbook_running_lease_seconds"] = _normalize_bounded_int(
                rows[SystemSettingService.PLAYBOOK_RUNNING_LEASE_SECONDS],
                min_value=15,
                max_value=3600,
                fallback=env_defaults.playbook_running_lease_seconds,
                source=f"db.{SystemSettingService.PLAYBOOK_RUNNING_LEASE_SECONDS}",
            )
        if SystemSettingService.PLAYBOOK_DRAIN_TIMEOUT_SECONDS in rows:
            overrides["playbook_drain_timeout_seconds"] = _normalize_bounded_float(
                rows[SystemSettingService.PLAYBOOK_DRAIN_TIMEOUT_SECONDS],
                min_value=1.0,
                max_value=600.0,
                fallback=env_defaults.playbook_drain_timeout_seconds,
                source=f"db.{SystemSettingService.PLAYBOOK_DRAIN_TIMEOUT_SECONDS}",
            )
        if SystemSettingService.REGEX_TEST_TIMEOUT_SECONDS in rows:
            overrides["regex_test_timeout_seconds"] = _normalize_bounded_float(
                rows[SystemSettingService.REGEX_TEST_TIMEOUT_SECONDS],
                min_value=0.2,
                max_value=30.0,
                fallback=env_defaults.regex_test_timeout_seconds,
                source=f"db.{SystemSettingService.REGEX_TEST_TIMEOUT_SECONDS}",
            )
        if SystemSettingService.PLAYBOOK_MEMBER_DELAY_SCALE in rows:
            overrides["playbook_member_delay_scale"] = normalize_playbook_member_delay_scale(
                rows[SystemSettingService.PLAYBOOK_MEMBER_DELAY_SCALE],
                fallback=env_defaults.playbook_member_delay_scale,
                source=f"db.{SystemSettingService.PLAYBOOK_MEMBER_DELAY_SCALE}",
            )
        if SystemSettingService.PLAYBOOK_MEMBER_DELAY_MAX_SECONDS in rows:
            overrides["playbook_member_delay_max_seconds"] = (
                normalize_playbook_member_delay_max_seconds(
                    rows[SystemSettingService.PLAYBOOK_MEMBER_DELAY_MAX_SECONDS],
                    fallback=env_defaults.playbook_member_delay_max_seconds,
                    source=f"db.{SystemSettingService.PLAYBOOK_MEMBER_DELAY_MAX_SECONDS}",
                )
            )
        return overrides

    @staticmethod
    def _build_playbook_engine_config(overrides: dict[str, Any]) -> PlaybookEngineConfigValues:
        env_defaults = normalize_playbook_engine_from_env(get_settings())
        merged = {
            "playbook_poll_interval_seconds": overrides.get(
                "playbook_poll_interval_seconds", env_defaults.playbook_poll_interval_seconds
            ),
            "playbook_heartbeat_interval_seconds": overrides.get(
                "playbook_heartbeat_interval_seconds",
                env_defaults.playbook_heartbeat_interval_seconds,
            ),
            "playbook_running_lease_seconds": overrides.get(
                "playbook_running_lease_seconds", env_defaults.playbook_running_lease_seconds
            ),
            "playbook_drain_timeout_seconds": overrides.get(
                "playbook_drain_timeout_seconds", env_defaults.playbook_drain_timeout_seconds
            ),
            "regex_test_timeout_seconds": overrides.get(
                "regex_test_timeout_seconds", env_defaults.regex_test_timeout_seconds
            ),
            "playbook_member_delay_scale": overrides.get(
                "playbook_member_delay_scale", env_defaults.playbook_member_delay_scale
            ),
            "playbook_member_delay_max_seconds": overrides.get(
                "playbook_member_delay_max_seconds",
                env_defaults.playbook_member_delay_max_seconds,
            ),
        }
        return _enforce_playbook_lease_invariants(merged)

    @staticmethod
    async def get_playbook_engine_settings(db: AsyncSession) -> PlaybookEngineSettingsOut:
        """严格纯只读（零 add / 零 flush）。"""
        env_defaults = normalize_playbook_engine_from_env(get_settings())
        overrides = await SystemSettingService.get_playbook_engine_overrides(db)
        cfg = SystemSettingService._build_playbook_engine_config(overrides)
        return PlaybookEngineSettingsOut(**cfg.model_dump(), env_defaults=env_defaults)

    @staticmethod
    async def update_playbook_engine_settings(
        db: AsyncSession,
        payload: PlaybookEngineSettingsUpdate,
    ) -> PlaybookEngineSettingsOut:
        await SystemSettingService.ensure_playbook_engine_defaults(db)
        await db.execute(
            select(SystemSetting.key)
            .where(SystemSetting.key.in_(SystemSettingService.PLAYBOOK_ENGINE_KEYS))
            .order_by(SystemSetting.key)
            .with_for_update()
        )
        ordered_values: list[tuple[str, str]] = [
            (
                SystemSettingService.PLAYBOOK_POLL_INTERVAL_SECONDS,
                str(payload.playbook_poll_interval_seconds),
            ),
            (
                SystemSettingService.PLAYBOOK_HEARTBEAT_INTERVAL_SECONDS,
                str(payload.playbook_heartbeat_interval_seconds),
            ),
            (
                SystemSettingService.PLAYBOOK_RUNNING_LEASE_SECONDS,
                str(payload.playbook_running_lease_seconds),
            ),
            (
                SystemSettingService.PLAYBOOK_DRAIN_TIMEOUT_SECONDS,
                str(payload.playbook_drain_timeout_seconds),
            ),
            (
                SystemSettingService.REGEX_TEST_TIMEOUT_SECONDS,
                str(payload.regex_test_timeout_seconds),
            ),
        ]
        if payload.playbook_member_delay_scale is not None:
            ordered_values.append(
                (
                    SystemSettingService.PLAYBOOK_MEMBER_DELAY_SCALE,
                    str(payload.playbook_member_delay_scale),
                )
            )
        if payload.playbook_member_delay_max_seconds is not None:
            ordered_values.append(
                (
                    SystemSettingService.PLAYBOOK_MEMBER_DELAY_MAX_SECONDS,
                    str(payload.playbook_member_delay_max_seconds),
                )
            )
        ordered_values.sort(key=lambda pair: pair[0])
        for key, value in ordered_values:
            await db.execute(
                update(SystemSetting)
                .where(SystemSetting.key == key)
                .values(value=value)
            )
        await db.flush()
        return await SystemSettingService.get_playbook_engine_settings(db)

    @staticmethod
    def invalidate_playbook_engine_cache() -> None:
        global _playbook_engine_cache_epoch
        _playbook_engine_cache_epoch += 1
        _playbook_engine_cache.clear()
        _playbook_engine_fallback_cache.clear()

    @staticmethod
    async def get_cached_playbook_engine_overrides(db_factory: Any = None) -> dict[str, Any]:
        if db_factory is None:
            return {}
        cache_key = _resolve_cache_key(db_factory)
        cached = _cache_get(_playbook_engine_cache, _playbook_engine_fallback_cache, cache_key)
        if cached is not None:
            return cached

        observed_epoch = _playbook_engine_cache_epoch
        try:
            async with db_factory() as db:
                overrides = await SystemSettingService.get_playbook_engine_overrides(db)
        except Exception as exc:
            logger.warning(f"Failed to load playbook engine settings from DB, falling back: {exc}")
            return {}

        if _playbook_engine_cache_epoch == observed_epoch:
            _cache_set(
                _playbook_engine_cache, _playbook_engine_fallback_cache, cache_key, overrides
            )
        return overrides

    @staticmethod
    async def get_cached_playbook_engine_config(
        db_factory: Any = None,
    ) -> PlaybookEngineConfigValues:
        overrides = await SystemSettingService.get_cached_playbook_engine_overrides(db_factory)
        return SystemSettingService._build_playbook_engine_config(overrides)

    # ── Logging Settings ──

    @staticmethod
    async def get_logging_overrides(db: AsyncSession) -> dict[str, Any]:
        """严格纯只读（零 add / 零 flush），空表返回 {}。"""
        result = await db.execute(
            select(SystemSetting.key, SystemSetting.value).where(
                SystemSetting.key.in_(SystemSettingService.LOGGING_KEYS)
            )
        )
        rows = {key: value for key, value in result.all()}
        if not rows:
            return {}

        env_defaults = normalize_logging_from_env(get_settings())
        overrides: dict[str, Any] = {}
        if SystemSettingService.LOG_LEVEL in rows:
            overrides["log_level"] = normalize_log_level(
                rows[SystemSettingService.LOG_LEVEL],
                fallback=env_defaults.log_level,
                source=f"db.{SystemSettingService.LOG_LEVEL}",
            )
        if SystemSettingService.LOG_RETENTION_DAYS in rows:
            overrides["log_retention_days"] = _normalize_bounded_int(
                rows[SystemSettingService.LOG_RETENTION_DAYS],
                min_value=1,
                max_value=365,
                fallback=env_defaults.log_retention_days,
                source=f"db.{SystemSettingService.LOG_RETENTION_DAYS}",
            )
        return overrides

    @staticmethod
    async def get_logging_settings(db: AsyncSession) -> LoggingSettingsOut:
        """严格纯只读（零 add / 零 flush）。"""
        env_defaults = normalize_logging_from_env(get_settings())
        overrides = await SystemSettingService.get_logging_overrides(db)
        return LoggingSettingsOut(
            log_level=overrides.get("log_level", env_defaults.log_level),
            log_retention_days=overrides.get(
                "log_retention_days", env_defaults.log_retention_days
            ),
            env_defaults=env_defaults,
        )

    @staticmethod
    async def update_logging_settings(
        db: AsyncSession,
        payload: LoggingSettingsUpdate,
    ) -> LoggingSettingsOut:
        await SystemSettingService.ensure_logging_defaults(db)
        await db.execute(
            select(SystemSetting.key)
            .where(SystemSetting.key.in_(SystemSettingService.LOGGING_KEYS))
            .order_by(SystemSetting.key)
            .with_for_update()
        )
        ordered_values = (
            (SystemSettingService.LOG_LEVEL, payload.log_level),
            (SystemSettingService.LOG_RETENTION_DAYS, str(payload.log_retention_days)),
        )
        for key, value in ordered_values:
            await db.execute(
                update(SystemSetting)
                .where(SystemSetting.key == key)
                .values(value=value)
            )
        await db.flush()
        env_defaults = normalize_logging_from_env(get_settings())
        return LoggingSettingsOut(
            log_level=payload.log_level,
            log_retention_days=payload.log_retention_days,
            env_defaults=env_defaults,
        )

    @staticmethod
    def invalidate_logging_cache() -> None:
        global _logging_cache_epoch
        _logging_cache_epoch += 1
        _logging_cache.clear()
        _logging_fallback_cache.clear()

    # ── AI Diagnosis (Dify Workflow，惰性落库 + 三态加密托管) ──

    @staticmethod
    async def _ensure_ai_diagnosis_rows_for_write(
        db: AsyncSession, *, env_cfg: Any = None
    ) -> None:
        """
        仅在管理员首次写入 AI 诊断配置时调用（不进 ensure_defaults，保持 D1 惰性落库）。
        使用方言兼容的 ON CONFLICT DO NOTHING 幂等补齐缺失键，防止并发首写主键冲突。
        """
        cfg = env_cfg if env_cfg is not None else get_settings()
        env_defaults = normalize_ai_diagnosis_env_defaults(cfg)
        raw_env_key = (getattr(cfg, "DIFY_API_KEY", "") or "").strip()

        seed_rows = [
            {
                "key": SystemSettingService.DIFY_ENABLED,
                "value": "true" if env_defaults.dify_enabled else "false",
                "description": SystemSettingService.AI_DIAGNOSIS_DESCRIPTIONS[
                    SystemSettingService.DIFY_ENABLED
                ],
            },
            {
                "key": SystemSettingService.DIFY_BASE_URL,
                "value": env_defaults.dify_base_url,
                "description": SystemSettingService.AI_DIAGNOSIS_DESCRIPTIONS[
                    SystemSettingService.DIFY_BASE_URL
                ],
            },
            {
                "key": SystemSettingService.DIFY_API_KEY,
                "value": encrypt_secret(raw_env_key) if raw_env_key else "",
                "description": SystemSettingService.AI_DIAGNOSIS_DESCRIPTIONS[
                    SystemSettingService.DIFY_API_KEY
                ],
            },
            {
                "key": SystemSettingService.DIFY_TIMEOUT_SECONDS,
                "value": str(env_defaults.dify_timeout_seconds),
                "description": SystemSettingService.AI_DIAGNOSIS_DESCRIPTIONS[
                    SystemSettingService.DIFY_TIMEOUT_SECONDS
                ],
            },
            {
                "key": SystemSettingService.DIFY_MAX_LOGS,
                "value": str(env_defaults.dify_max_logs),
                "description": SystemSettingService.AI_DIAGNOSIS_DESCRIPTIONS[
                    SystemSettingService.DIFY_MAX_LOGS
                ],
            },
            {
                "key": SystemSettingService.DIFY_MAX_CHARS,
                "value": str(env_defaults.dify_max_chars),
                "description": SystemSettingService.AI_DIAGNOSIS_DESCRIPTIONS[
                    SystemSettingService.DIFY_MAX_CHARS
                ],
            },
        ]

        bind = db.get_bind()
        dialect_name = bind.dialect.name if bind is not None else ""
        if dialect_name == "postgresql":
            stmt = (
                pg_insert(SystemSetting)
                .values(seed_rows)
                .on_conflict_do_nothing(index_elements=["key"])
            )
            await db.execute(stmt)
        elif dialect_name == "sqlite":
            stmt = (
                sqlite_insert(SystemSetting)
                .values(seed_rows)
                .on_conflict_do_nothing(index_elements=["key"])
            )
            await db.execute(stmt)
        else:
            for row in seed_rows:
                existing = await db.get(SystemSetting, row["key"])
                if existing is None:
                    db.add(SystemSetting(**row))
        await db.flush()

    @staticmethod
    async def get_ai_diagnosis_overrides(
        db: AsyncSession, *, env_cfg: Any = None
    ) -> dict[str, Any]:
        """严格纯只读（零 add / 零 flush）。空表返回 {} 以保持 .env 兜底及既有测试兼容。"""
        result = await db.execute(
            select(SystemSetting.key, SystemSetting.value).where(
                SystemSetting.key.in_(SystemSettingService.AI_DIAGNOSIS_KEYS)
            )
        )
        rows = {key: value for key, value in result.all()}
        if not rows:
            return {}

        cfg = env_cfg if env_cfg is not None else get_settings()
        env_defaults = normalize_ai_diagnosis_env_defaults(cfg)
        overrides: dict[str, Any] = {}

        if SystemSettingService.DIFY_ENABLED in rows:
            overrides["dify_enabled"] = _normalize_bool_value(
                rows[SystemSettingService.DIFY_ENABLED],
                fallback=env_defaults.dify_enabled,
                source=f"db.{SystemSettingService.DIFY_ENABLED}",
            )
        if SystemSettingService.DIFY_BASE_URL in rows:
            raw_url = (rows[SystemSettingService.DIFY_BASE_URL] or "").strip()
            if not raw_url:
                overrides["dify_base_url"] = ""
            else:
                normalized = normalize_dify_base_url(raw_url)
                if normalized is None:
                    logger.warning(
                        f"Invalid or blocked dify_base_url in db.{SystemSettingService.DIFY_BASE_URL}, treating as unconfigured"
                    )
                    overrides["dify_base_url"] = ""
                else:
                    overrides["dify_base_url"] = normalized
        if SystemSettingService.DIFY_API_KEY in rows:
            # 保留原始 DB 值（"" 表示显式清空，非空表示 Fernet 密文）
            overrides["dify_api_key_raw"] = rows[SystemSettingService.DIFY_API_KEY] or ""
        if SystemSettingService.DIFY_TIMEOUT_SECONDS in rows:
            overrides["dify_timeout_seconds"] = _normalize_bounded_int(
                rows[SystemSettingService.DIFY_TIMEOUT_SECONDS],
                min_value=5,
                max_value=120,
                fallback=env_defaults.dify_timeout_seconds,
                source=f"db.{SystemSettingService.DIFY_TIMEOUT_SECONDS}",
            )
        if SystemSettingService.DIFY_MAX_LOGS in rows:
            overrides["dify_max_logs"] = _normalize_bounded_int(
                rows[SystemSettingService.DIFY_MAX_LOGS],
                min_value=1,
                max_value=100,
                fallback=env_defaults.dify_max_logs,
                source=f"db.{SystemSettingService.DIFY_MAX_LOGS}",
            )
        if SystemSettingService.DIFY_MAX_CHARS in rows:
            overrides["dify_max_chars"] = _normalize_bounded_int(
                rows[SystemSettingService.DIFY_MAX_CHARS],
                min_value=4000,
                max_value=60000,
                fallback=env_defaults.dify_max_chars,
                source=f"db.{SystemSettingService.DIFY_MAX_CHARS}",
            )
        return overrides

    @staticmethod
    def _build_runtime_ai_diagnosis_config(
        overrides: dict[str, Any], *, env_cfg: Any = None
    ) -> RuntimeAiDiagnosisConfig:
        cfg = env_cfg if env_cfg is not None else get_settings()
        env_defaults = normalize_ai_diagnosis_env_defaults(cfg)
        source: Literal["db", "env"] = "db" if overrides else "env"

        enabled = overrides.get("dify_enabled", env_defaults.dify_enabled)
        base_url = overrides.get("dify_base_url", env_defaults.dify_base_url)
        if "dify_timeout_seconds" in overrides:
            timeout_seconds: int | float = overrides["dify_timeout_seconds"]
        else:
            raw_env_timeout = getattr(cfg, "DIFY_TIMEOUT_SECONDS", env_defaults.dify_timeout_seconds)
            if (
                isinstance(raw_env_timeout, float)
                and math.isfinite(raw_env_timeout)
                and 0 < raw_env_timeout <= 120
            ):
                timeout_seconds = raw_env_timeout
            else:
                timeout_seconds = env_defaults.dify_timeout_seconds
        max_logs = overrides.get("dify_max_logs", env_defaults.dify_max_logs)
        max_chars = overrides.get("dify_max_chars", env_defaults.dify_max_chars)

        decrypt_error = False
        if "dify_api_key_raw" not in overrides:
            api_key = (getattr(cfg, "DIFY_API_KEY", "") or "").strip()
        else:
            raw_db_key = overrides["dify_api_key_raw"]
            if not raw_db_key:
                # 显式清空态，绝不回退 .env
                api_key = ""
            else:
                try:
                    api_key = decrypt_secret(raw_db_key)
                except Exception:
                    # Fail-Closed：密文损坏时绝不回退 .env，也不泄露密文
                    logger.warning(
                        "Failed to decrypt dify_api_key from system_settings (Fail-Closed)"
                    )
                    api_key = ""
                    decrypt_error = True

        return RuntimeAiDiagnosisConfig(
            enabled=enabled,
            base_url=base_url,
            api_key=api_key,
            timeout_seconds=timeout_seconds,
            max_logs=max_logs,
            max_chars=max_chars,
            api_key_decrypt_error=decrypt_error,
            source=source,
        )

    @staticmethod
    async def get_ai_diagnosis_settings(
        db: AsyncSession, *, env_cfg: Any = None
    ) -> AiDiagnosisSettingsOut:
        """严格纯只读，dify_api_key 永不返回明文。"""
        cfg = env_cfg if env_cfg is not None else get_settings()
        env_defaults = normalize_ai_diagnosis_env_defaults(cfg)
        overrides = await SystemSettingService.get_ai_diagnosis_overrides(db, env_cfg=cfg)
        runtime = SystemSettingService._build_runtime_ai_diagnosis_config(
            overrides, env_cfg=cfg
        )

        if runtime.api_key_decrypt_error:
            has_api_key = True
            api_key_masked = "[密文无法解密，请重新保存]"
        else:
            has_api_key = bool(runtime.api_key)
            api_key_masked = mask_secret_value(runtime.api_key) if runtime.api_key else ""

        return AiDiagnosisSettingsOut(
            dify_enabled=runtime.enabled,
            dify_base_url=runtime.base_url,
            has_api_key=has_api_key,
            api_key_masked=api_key_masked,
            api_key_decrypt_error=runtime.api_key_decrypt_error,
            configured=runtime.is_configured,
            dify_timeout_seconds=runtime.timeout_seconds,
            dify_max_logs=runtime.max_logs,
            dify_max_chars=runtime.max_chars,
            source=runtime.source,
            env_defaults=env_defaults,
        )

    @staticmethod
    async def update_ai_diagnosis_settings_with_audit(
        db: AsyncSession,
        payload: AiDiagnosisSettingsUpdate,
        *,
        operator: str = "admin",
        env_cfg: Any = None,
    ) -> tuple[AiDiagnosisSettingsOut, str]:
        """
        按固定键序加锁更新 AI 诊断配置并返回脱敏审计摘要。
        严格禁止在 commit() 之前记录审计日志或失效缓存，统一由路由层在 commit() 成功后触发。
        """
        cfg = env_cfg if env_cfg is not None else get_settings()
        key_audit_state = "unchanged"
        new_key_db_value: str | None = None

        if payload.clear_api_key:
            new_key_db_value = ""
            key_audit_state = "cleared"
        elif payload.restore_api_key_from_env:
            env_key = (getattr(cfg, "DIFY_API_KEY", "") or "").strip()
            if not env_key:
                raise ValueError(
                    "当前环境变量未配置 DIFY_API_KEY，无法从环境变量恢复（原有数据库配置已保留）"
                )
            new_key_db_value = encrypt_secret(env_key)
            key_audit_state = f"restored_from_env(masked={mask_secret_value(env_key)})"
        elif payload.dify_api_key is not None:
            new_key_db_value = encrypt_secret(payload.dify_api_key)
            key_audit_state = f"updated(masked={mask_secret_value(payload.dify_api_key)})"

        await SystemSettingService._ensure_ai_diagnosis_rows_for_write(db, env_cfg=cfg)
        await db.execute(
            select(SystemSetting.key)
            .where(SystemSetting.key.in_(SystemSettingService.AI_DIAGNOSIS_KEYS))
            .order_by(SystemSetting.key)
            .with_for_update()
        )

        ordered_updates: list[tuple[str, str]] = [
            (SystemSettingService.DIFY_BASE_URL, payload.dify_base_url),
            (SystemSettingService.DIFY_ENABLED, "true" if payload.dify_enabled else "false"),
            (SystemSettingService.DIFY_MAX_CHARS, str(payload.dify_max_chars)),
            (SystemSettingService.DIFY_MAX_LOGS, str(payload.dify_max_logs)),
            (SystemSettingService.DIFY_TIMEOUT_SECONDS, str(payload.dify_timeout_seconds)),
        ]
        if new_key_db_value is not None:
            ordered_updates.append((SystemSettingService.DIFY_API_KEY, new_key_db_value))
        ordered_updates.sort(key=lambda item: item[0])

        for key, value in ordered_updates:
            await db.execute(
                update(SystemSetting)
                .where(SystemSetting.key == key)
                .values(value=value)
            )
        await db.flush()

        audit_message = (
            f"Admin '{operator}' updated ai-diagnosis settings: "
            f"dify_enabled={payload.dify_enabled}, dify_base_url={payload.dify_base_url!r}, "
            f"dify_api_key={key_audit_state}, dify_timeout_seconds={payload.dify_timeout_seconds}, "
            f"dify_max_logs={payload.dify_max_logs}, dify_max_chars={payload.dify_max_chars}"
        )
        result = await SystemSettingService.get_ai_diagnosis_settings(db, env_cfg=cfg)
        return result, audit_message

    @staticmethod
    async def patch_ai_diagnosis_settings_with_audit(
        db: AsyncSession,
        payload: AiDiagnosisSettingsPatch,
        *,
        operator: str = "admin",
        env_cfg: Any = None,
    ) -> tuple[AiDiagnosisSettingsOut, str]:
        """
        CR-03：按固定键序加锁并仅变更显式传入的目标字段（开关、清空密钥、恢复密钥、参数保存互不覆写），
        严格禁止在 commit() 之前记录审计日志或失效缓存。
        """
        cfg = env_cfg if env_cfg is not None else get_settings()
        key_audit_state: str | None = None
        new_key_db_value: str | None = None

        if payload.clear_api_key:
            new_key_db_value = ""
            key_audit_state = "cleared"
        elif payload.restore_api_key_from_env:
            env_key = (getattr(cfg, "DIFY_API_KEY", "") or "").strip()
            if not env_key:
                raise ValueError(
                    "当前环境变量未配置 DIFY_API_KEY，无法从环境变量恢复（原有数据库配置已保留）"
                )
            new_key_db_value = encrypt_secret(env_key)
            key_audit_state = f"restored_from_env(masked={mask_secret_value(env_key)})"
        elif payload.dify_api_key is not None:
            new_key_db_value = encrypt_secret(payload.dify_api_key)
            key_audit_state = f"updated(masked={mask_secret_value(payload.dify_api_key)})"

        await SystemSettingService._ensure_ai_diagnosis_rows_for_write(db, env_cfg=cfg)
        await db.execute(
            select(SystemSetting.key)
            .where(SystemSetting.key.in_(SystemSettingService.AI_DIAGNOSIS_KEYS))
            .order_by(SystemSetting.key)
            .with_for_update()
        )

        ordered_updates: list[tuple[str, str]] = []
        audit_parts: list[str] = []

        if payload.dify_enabled is not None:
            ordered_updates.append(
                (SystemSettingService.DIFY_ENABLED, "true" if payload.dify_enabled else "false")
            )
            audit_parts.append(f"dify_enabled={payload.dify_enabled}")
        if payload.dify_base_url is not None:
            ordered_updates.append((SystemSettingService.DIFY_BASE_URL, payload.dify_base_url))
            audit_parts.append(f"dify_base_url={payload.dify_base_url!r}")
        if new_key_db_value is not None:
            ordered_updates.append((SystemSettingService.DIFY_API_KEY, new_key_db_value))
            audit_parts.append(f"dify_api_key={key_audit_state}")
        if payload.dify_timeout_seconds is not None:
            ordered_updates.append(
                (SystemSettingService.DIFY_TIMEOUT_SECONDS, str(payload.dify_timeout_seconds))
            )
            audit_parts.append(f"dify_timeout_seconds={payload.dify_timeout_seconds}")
        if payload.dify_max_logs is not None:
            ordered_updates.append(
                (SystemSettingService.DIFY_MAX_LOGS, str(payload.dify_max_logs))
            )
            audit_parts.append(f"dify_max_logs={payload.dify_max_logs}")
        if payload.dify_max_chars is not None:
            ordered_updates.append(
                (SystemSettingService.DIFY_MAX_CHARS, str(payload.dify_max_chars))
            )
            audit_parts.append(f"dify_max_chars={payload.dify_max_chars}")

        ordered_updates.sort(key=lambda item: item[0])
        for key, value in ordered_updates:
            await db.execute(
                update(SystemSetting)
                .where(SystemSetting.key == key)
                .values(value=value)
            )
        await db.flush()

        audit_message = (
            f"Admin '{operator}' patched ai-diagnosis settings: " + ", ".join(audit_parts)
        )
        result = await SystemSettingService.get_ai_diagnosis_settings(db, env_cfg=cfg)
        return result, audit_message

    @staticmethod
    def invalidate_ai_diagnosis_cache() -> None:
        global _ai_diagnosis_cache_epoch
        _ai_diagnosis_cache_epoch += 1
        _ai_diagnosis_cache.clear()
        _ai_diagnosis_fallback_cache.clear()

    @staticmethod
    async def get_cached_ai_diagnosis_config(
        db_factory: Any = None,
        *,
        env_cfg: Any = None,
    ) -> RuntimeAiDiagnosisConfig:
        """
        运行时读取 AI 诊断配置（短事务零持锁 + 3s 进程内缓存 + epoch 守卫 + .env 兜底）：
        - 仅成功确认 DB 缺键时回退 env_cfg；
        - CR-01：DB 配置查询异常时严格 Fail-Closed 返回不可用快照且不写入缓存，绝不误回退旧 .env 密钥与地址。
        """
        if db_factory is None:
            return SystemSettingService._build_runtime_ai_diagnosis_config({}, env_cfg=env_cfg)

        cache_key = _resolve_cache_key(db_factory)
        cached = _cache_get(_ai_diagnosis_cache, _ai_diagnosis_fallback_cache, cache_key)
        if cached is not None:
            return SystemSettingService._build_runtime_ai_diagnosis_config(
                cached, env_cfg=env_cfg
            )

        observed_epoch = _ai_diagnosis_cache_epoch
        try:
            async with db_factory() as db:
                overrides = await SystemSettingService.get_ai_diagnosis_overrides(
                    db, env_cfg=env_cfg
                )
        except Exception as exc:
            logger.warning(
                f"Failed to load ai-diagnosis settings from DB (Fail-Closed): {type(exc).__name__}"
            )
            env_defaults = normalize_ai_diagnosis_env_defaults(
                env_cfg if env_cfg is not None else get_settings()
            )
            return RuntimeAiDiagnosisConfig(
                enabled=False,
                base_url="",
                api_key="",
                timeout_seconds=env_defaults.dify_timeout_seconds,
                max_logs=env_defaults.dify_max_logs,
                max_chars=env_defaults.dify_max_chars,
                api_key_decrypt_error=False,
                config_load_error=True,
                source="db",
            )

        if _ai_diagnosis_cache_epoch == observed_epoch:
            _cache_set(_ai_diagnosis_cache, _ai_diagnosis_fallback_cache, cache_key, overrides)

        return SystemSettingService._build_runtime_ai_diagnosis_config(
            overrides, env_cfg=env_cfg
        )

    @staticmethod
    def invalidate_all_caches() -> None:
        SystemSettingService.invalidate_rate_limit_cache()
        SystemSettingService.invalidate_app_general_cache()
        SystemSettingService.invalidate_worker_cache()
        SystemSettingService.invalidate_playbook_engine_cache()
        SystemSettingService.invalidate_logging_cache()
        SystemSettingService.invalidate_ai_diagnosis_cache()
