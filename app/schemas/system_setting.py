import math
from typing import Literal, Optional
from zoneinfo import ZoneInfo

from pydantic import BaseModel, Field, StrictBool, StrictInt, field_validator, model_validator
from pydantic_core import PydanticCustomError

from app.services.dify_client import validate_and_normalize_dify_base_url


class TelegramTaskQueueSettingsUpdate(BaseModel):
    queue_delay_min: float = Field(default=0, ge=0, le=86400)
    queue_delay_max: float = Field(default=0, ge=0, le=86400)

    @model_validator(mode="after")
    def normalize_range(self):
        if self.queue_delay_max < self.queue_delay_min:
            self.queue_delay_max = self.queue_delay_min
        return self


class TelegramTaskQueueSettingsOut(BaseModel):
    queue_delay_min: float
    queue_delay_max: float


class RateLimitConfigValues(BaseModel):
    enabled: bool = True
    global_limit: int = Field(default=30, ge=0, le=100000)
    account_limit: int = Field(default=15, ge=0, le=100000)
    group_limit: int = Field(default=5, ge=0, le=100000)
    window_seconds: int = Field(default=60, ge=1, le=86400)


class RateLimitSettingsUpdate(BaseModel):
    enabled: StrictBool
    global_limit: StrictInt = Field(ge=0, le=100000)
    account_limit: StrictInt = Field(ge=0, le=100000)
    group_limit: StrictInt = Field(ge=0, le=100000)
    window_seconds: StrictInt = Field(ge=1, le=86400)


class RateLimitSettingsOut(RateLimitConfigValues):
    env_defaults: RateLimitConfigValues


# ── App General & Telegram API ──────────────────────────────────

class PublicSystemSettingsOut(BaseModel):
    app_name: str


class AppGeneralEnvDefaults(BaseModel):
    app_name: str
    app_timezone: str
    telegram_api_id: int
    telegram_api_hash_configured: bool


class AppGeneralSettingsOut(BaseModel):
    app_name: str
    app_timezone: str
    telegram_api_id: int
    telegram_api_hash_configured: bool
    telegram_api_hash_masked: str
    env_defaults: AppGeneralEnvDefaults
    restart_required_fields: list[str] = Field(default_factory=lambda: ["app_timezone"])


class AppGeneralSettingsUpdate(BaseModel):
    app_name: str
    app_timezone: str
    telegram_api_id: StrictInt = Field(ge=0, le=2147483647)
    telegram_api_hash: Optional[str] = None
    clear_telegram_api_hash: StrictBool = False
    restore_telegram_api_hash_from_env: StrictBool = False

    @field_validator("app_name")
    @classmethod
    def validate_app_name(cls, v: str) -> str:
        if not isinstance(v, str):
            raise ValueError("应用名称必须为字符串")
        cleaned = v.strip()
        if not cleaned or len(cleaned) > 60:
            raise ValueError("应用名称长度必须在 1 ~ 60 个字符之间")
        return cleaned

    @field_validator("app_timezone")
    @classmethod
    def validate_app_timezone(cls, v: str) -> str:
        if not isinstance(v, str):
            raise ValueError("应用时区必须为字符串")
        cleaned = v.strip()
        if not cleaned or len(cleaned) > 64:
            raise ValueError("应用时区长度必须在 1 ~ 64 个字符之间")
        try:
            ZoneInfo(cleaned)
        except Exception:
            raise ValueError(f"无效的 IANA 时区名称：{cleaned}")
        return cleaned

    @field_validator("telegram_api_hash", mode="before")
    @classmethod
    def validate_telegram_api_hash(cls, v):
        if v is None:
            return None
        if not isinstance(v, str):
            raise PydanticCustomError(
                "telegram_api_hash_invalid",
                "TELEGRAM_API_HASH 格式非法（需为 16 ~ 128 位可见 ASCII 字符串）",
            )
        if v == "":
            # 留空表示保持原值不变
            return None
        if len(v) < 16 or len(v) > 128 or any(ord(ch) < 0x21 or ord(ch) > 0x7E for ch in v):
            # 严禁在错误文案中回显原始敏感输入
            raise PydanticCustomError(
                "telegram_api_hash_invalid",
                "TELEGRAM_API_HASH 格式非法（需为 16 ~ 128 位不含空白字符的可见 ASCII 字符串）",
            )
        return v

    @model_validator(mode="after")
    def validate_api_hash_actions_exclusive(self):
        actions = sum(
            [
                self.telegram_api_hash is not None,
                bool(self.clear_telegram_api_hash),
                bool(self.restore_telegram_api_hash_from_env),
            ]
        )
        if actions > 1:
            raise PydanticCustomError(
                "telegram_api_hash_conflict",
                "设置新 TELEGRAM_API_HASH、清空与从环境变量恢复三项操作互斥，不能同时指定",
            )
        return self


# ── Worker & Queue ──────────────────────────────────────────────

def _validate_strict_finite_float(v, *, field_label: str) -> float:
    if isinstance(v, bool) or not isinstance(v, (int, float)):
        raise ValueError(f"{field_label} 必须为数值")
    val = float(v)
    if not math.isfinite(val):
        raise ValueError(f"{field_label} 必须为有限数值")
    return val


class WorkerConfigValues(BaseModel):
    queue_lock_ttl_seconds: int = Field(default=180, ge=15, le=3600)
    queue_running_lease_seconds: int = Field(default=180, ge=15, le=3600)
    queue_heartbeat_interval_seconds: int = Field(default=30, ge=5, le=600)
    queue_poll_interval_seconds: float = Field(default=1.0, ge=0.2, le=60.0)
    queue_max_concurrency: int = Field(default=20, ge=1, le=200)
    queue_shutdown_timeout_seconds: float = Field(default=30.0, ge=1.0, le=600.0)
    queue_max_pending_per_account: int = Field(default=50, ge=0, le=1000)
    flood_wait_max_sleep_seconds: int = Field(default=60, ge=0, le=3600)
    rate_limit_max_deferrals: int = Field(default=6, ge=0, le=100)


class WorkerSettingsUpdate(BaseModel):
    queue_lock_ttl_seconds: StrictInt = Field(ge=15, le=3600)
    queue_running_lease_seconds: StrictInt = Field(ge=15, le=3600)
    queue_heartbeat_interval_seconds: StrictInt = Field(ge=5, le=600)
    queue_poll_interval_seconds: float = Field(ge=0.2, le=60.0)
    queue_max_concurrency: StrictInt = Field(ge=1, le=200)
    queue_shutdown_timeout_seconds: float = Field(ge=1.0, le=600.0)
    queue_max_pending_per_account: Optional[StrictInt] = Field(default=None, ge=0, le=1000)
    flood_wait_max_sleep_seconds: StrictInt = Field(ge=0, le=3600)
    rate_limit_max_deferrals: StrictInt = Field(ge=0, le=100)

    @field_validator("queue_poll_interval_seconds", mode="before")
    @classmethod
    def check_poll_float(cls, v):
        return _validate_strict_finite_float(v, field_label="队列轮询间隔")

    @field_validator("queue_shutdown_timeout_seconds", mode="before")
    @classmethod
    def check_shutdown_float(cls, v):
        return _validate_strict_finite_float(v, field_label="关停排空超时")

    @model_validator(mode="after")
    def validate_lease_constraints(self):
        min_required = self.queue_heartbeat_interval_seconds * 3
        if self.queue_lock_ttl_seconds < min_required:
            raise ValueError(
                f"账号锁 TTL（{self.queue_lock_ttl_seconds}s）必须至少为心跳间隔（{self.queue_heartbeat_interval_seconds}s）的 3 倍（>= {min_required}s）"
            )
        if self.queue_running_lease_seconds < min_required:
            raise ValueError(
                f"任务运行租期（{self.queue_running_lease_seconds}s）必须至少为心跳间隔（{self.queue_heartbeat_interval_seconds}s）的 3 倍（>= {min_required}s）"
            )
        return self


class WorkerSettingsOut(WorkerConfigValues):
    env_defaults: WorkerConfigValues


# ── Playbook Engine ─────────────────────────────────────────────

class PlaybookEngineConfigValues(BaseModel):
    playbook_poll_interval_seconds: float = Field(default=2.0, ge=0.2, le=60.0)
    playbook_heartbeat_interval_seconds: int = Field(default=15, ge=5, le=600)
    playbook_running_lease_seconds: int = Field(default=90, ge=15, le=3600)
    playbook_drain_timeout_seconds: float = Field(default=30.0, ge=1.0, le=600.0)
    regex_test_timeout_seconds: float = Field(default=1.5, ge=0.2, le=30.0)
    playbook_member_delay_scale: float = Field(default=1.0, ge=0.0, le=5.0)
    playbook_member_delay_max_seconds: float = Field(default=0.0, ge=0.0, le=60.0)


class PlaybookEngineSettingsUpdate(BaseModel):
    playbook_poll_interval_seconds: float = Field(ge=0.2, le=60.0)
    playbook_heartbeat_interval_seconds: StrictInt = Field(ge=5, le=600)
    playbook_running_lease_seconds: StrictInt = Field(ge=15, le=3600)
    playbook_drain_timeout_seconds: float = Field(ge=1.0, le=600.0)
    regex_test_timeout_seconds: float = Field(ge=0.2, le=30.0)
    playbook_member_delay_scale: Optional[float] = Field(default=None, ge=0.0, le=5.0)
    playbook_member_delay_max_seconds: Optional[float] = Field(default=None, ge=0.0, le=60.0)

    @field_validator("playbook_poll_interval_seconds", mode="before")
    @classmethod
    def check_pb_poll(cls, v):
        return _validate_strict_finite_float(v, field_label="剧本巡检间隔")

    @field_validator("playbook_drain_timeout_seconds", mode="before")
    @classmethod
    def check_pb_drain(cls, v):
        return _validate_strict_finite_float(v, field_label="剧本排空超时")

    @field_validator("regex_test_timeout_seconds", mode="before")
    @classmethod
    def check_regex_timeout(cls, v):
        return _validate_strict_finite_float(v, field_label="正则测试超时")

    @field_validator("playbook_member_delay_scale", mode="before")
    @classmethod
    def check_member_delay_scale(cls, v):
        if v is None:
            return None
        return _validate_strict_finite_float(v, field_label="多账号错峰间隔倍率")

    @field_validator("playbook_member_delay_max_seconds", mode="before")
    @classmethod
    def check_member_delay_max_seconds(cls, v):
        if v is None:
            return None
        return _validate_strict_finite_float(v, field_label="多账号错峰单次上限")

    @model_validator(mode="after")
    def validate_playbook_lease(self):
        min_required = self.playbook_heartbeat_interval_seconds * 3
        if self.playbook_running_lease_seconds < min_required:
            raise ValueError(
                f"剧本运行租期（{self.playbook_running_lease_seconds}s）必须至少为心跳间隔（{self.playbook_heartbeat_interval_seconds}s）的 3 倍（>= {min_required}s）"
            )
        return self


class PlaybookEngineSettingsOut(PlaybookEngineConfigValues):
    env_defaults: PlaybookEngineConfigValues


# ── Logging ─────────────────────────────────────────────────────

ALLOWED_LOG_LEVELS = frozenset({"DEBUG", "INFO", "WARNING", "ERROR"})


class LoggingConfigValues(BaseModel):
    log_level: str = "INFO"
    log_retention_days: int = Field(default=30, ge=1, le=365)


class LoggingSettingsUpdate(BaseModel):
    log_level: str
    log_retention_days: StrictInt = Field(ge=1, le=365)

    @field_validator("log_level")
    @classmethod
    def validate_log_level(cls, v: str) -> str:
        if not isinstance(v, str):
            raise ValueError("日志级别必须为字符串")
        normalized = v.strip().upper()
        if normalized not in ALLOWED_LOG_LEVELS:
            raise ValueError("日志级别仅支持 DEBUG、INFO、WARNING、ERROR")
        return normalized


class LoggingSettingsOut(LoggingConfigValues):
    env_defaults: LoggingConfigValues


# ── AI Diagnosis (Dify Workflow) ─────────────────────────────────


class AiDiagnosisEnvDefaults(BaseModel):
    dify_enabled: bool = False
    dify_base_url: str = ""
    has_api_key: bool = False
    dify_timeout_seconds: int = Field(default=45, ge=5, le=120)
    dify_max_logs: int = Field(default=30, ge=1, le=100)
    dify_max_chars: int = Field(default=24000, ge=4000, le=60000)


class AiDiagnosisSettingsOut(BaseModel):
    dify_enabled: bool
    dify_base_url: str
    has_api_key: bool
    api_key_masked: str
    api_key_decrypt_error: bool = False
    configured: bool
    dify_timeout_seconds: int = Field(ge=5, le=120)
    dify_max_logs: int = Field(ge=1, le=100)
    dify_max_chars: int = Field(ge=4000, le=60000)
    source: Literal["db", "env"]
    env_defaults: AiDiagnosisEnvDefaults


def _validate_dify_base_url_value(v, *, allow_empty: bool = True) -> str:
    if v is None:
        return ""
    if not isinstance(v, str):
        raise ValueError("Dify Base URL 必须为字符串")
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in v):
        raise ValueError("Dify Base URL 不能包含控制字符或换行符")
    cleaned = v.strip()
    if not cleaned:
        if allow_empty:
            return ""
        raise ValueError("Dify Base URL 不能为空")
    normalized, err = validate_and_normalize_dify_base_url(v)
    if not normalized:
        raise ValueError(err or "Dify Base URL 格式非法或目标地址被安全策略禁止")
    return normalized


def _validate_dify_api_key_value(v) -> Optional[str]:
    if v is None:
        return None
    if not isinstance(v, str):
        raise PydanticCustomError(
            "dify_api_key_invalid",
            "DIFY_API_KEY 格式非法（需为 8 ~ 256 位不含空白字符的可见 ASCII 字符串）",
        )
    if v == "":
        # 留空表示保持原密钥不变
        return None
    if len(v) < 8 or len(v) > 256 or any(ord(ch) < 0x21 or ord(ch) > 0x7E for ch in v):
        # 严禁在错误文案中回显原始敏感输入
        raise PydanticCustomError(
            "dify_api_key_invalid",
            "DIFY_API_KEY 格式非法（需为 8 ~ 256 位不含空白字符的可见 ASCII 字符串）",
        )
    return v


class AiDiagnosisSettingsUpdate(BaseModel):
    dify_enabled: StrictBool
    dify_base_url: str = ""
    dify_api_key: Optional[str] = None
    clear_api_key: StrictBool = False
    restore_api_key_from_env: StrictBool = False
    dify_timeout_seconds: StrictInt = Field(ge=5, le=120)
    dify_max_logs: StrictInt = Field(ge=1, le=100)
    dify_max_chars: StrictInt = Field(ge=4000, le=60000)

    @field_validator("dify_base_url", mode="before")
    @classmethod
    def validate_dify_base_url(cls, v):
        return _validate_dify_base_url_value(v, allow_empty=True)

    @field_validator("dify_api_key", mode="before")
    @classmethod
    def validate_dify_api_key(cls, v):
        return _validate_dify_api_key_value(v)

    @model_validator(mode="after")
    def validate_api_key_actions_exclusive(self):
        actions = sum(
            [
                self.dify_api_key is not None,
                bool(self.clear_api_key),
                bool(self.restore_api_key_from_env),
            ]
        )
        if actions > 1:
            raise PydanticCustomError(
                "dify_api_key_conflict",
                "设置新 DIFY_API_KEY、清空密钥与从环境变量恢复三项操作互斥，不能同时指定",
            )
        return self


class AiDiagnosisSettingsPatch(BaseModel):
    """CR-03：局部更新契约，仅修改显式传入的目标字段，避免多页签并发提交时用过期基线覆盖其他字段。"""

    dify_enabled: Optional[StrictBool] = None
    dify_base_url: Optional[str] = None
    dify_api_key: Optional[str] = None
    clear_api_key: StrictBool = False
    restore_api_key_from_env: StrictBool = False
    dify_timeout_seconds: Optional[StrictInt] = Field(default=None, ge=5, le=120)
    dify_max_logs: Optional[StrictInt] = Field(default=None, ge=1, le=100)
    dify_max_chars: Optional[StrictInt] = Field(default=None, ge=4000, le=60000)

    @field_validator("dify_base_url", mode="before")
    @classmethod
    def validate_optional_dify_base_url(cls, v):
        if v is None:
            return None
        return _validate_dify_base_url_value(v, allow_empty=True)

    @field_validator("dify_api_key", mode="before")
    @classmethod
    def validate_optional_dify_api_key(cls, v):
        return _validate_dify_api_key_value(v)

    @model_validator(mode="after")
    def validate_patch_actions(self):
        key_actions = sum(
            [
                self.dify_api_key is not None,
                bool(self.clear_api_key),
                bool(self.restore_api_key_from_env),
            ]
        )
        if key_actions > 1:
            raise PydanticCustomError(
                "dify_api_key_conflict",
                "设置新 DIFY_API_KEY、清空密钥与从环境变量恢复三项操作互斥，不能同时指定",
            )
        has_any_field = any(
            [
                self.dify_enabled is not None,
                self.dify_base_url is not None,
                self.dify_api_key is not None,
                bool(self.clear_api_key),
                bool(self.restore_api_key_from_env),
                self.dify_timeout_seconds is not None,
                self.dify_max_logs is not None,
                self.dify_max_chars is not None,
            ]
        )
        if not has_any_field:
            raise ValueError("至少需要指定一项待更新的 AI 诊断配置字段")
        return self


class AiDiagnosisTestRequest(BaseModel):
    dify_base_url: Optional[str] = None
    dify_api_key: Optional[str] = None
    timeout_seconds: Optional[StrictInt] = Field(default=None, ge=5, le=120)

    @field_validator("dify_base_url", mode="before")
    @classmethod
    def normalize_optional_base_url(cls, v):
        if v is None:
            return None
        if not isinstance(v, str):
            raise ValueError("Dify Base URL 必须为字符串")
        if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in v):
            raise ValueError("Dify Base URL 不能包含控制字符或换行符")
        return v.strip()

    @field_validator("dify_api_key", mode="before")
    @classmethod
    def validate_optional_api_key(cls, v):
        return _validate_dify_api_key_value(v)


class AiDiagnosisTestResultOut(BaseModel):
    ok: bool
    http_status: Optional[int] = None
    elapsed_ms: int = 0
    normalized_base_url: str = ""
    message: str
    error_code: Optional[str] = None
