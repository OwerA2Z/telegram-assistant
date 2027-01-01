from functools import lru_cache

from pydantic import ValidationInfo, field_validator
from pydantic_settings import BaseSettings

_BLANK_FALLBACK_FIELDS = (
    # int / float / bool fields (excluding SECRET_KEY & SESSION_ENCRYPT_KEY)
    "DEBUG",
    "API_PORT",
    "SKIP_STARTUP_DB_PREPARE",
    "TELEGRAM_API_ID",
    "GLOBAL_RATE_LIMIT",
    "ACCOUNT_RATE_LIMIT",
    "GROUP_RATE_LIMIT",
    "RATE_WINDOW_SECONDS",
    "QUEUE_LOCK_TTL_SECONDS",
    "QUEUE_RUNNING_LEASE_SECONDS",
    "QUEUE_HEARTBEAT_INTERVAL_SECONDS",
    "QUEUE_POLL_INTERVAL_SECONDS",
    "QUEUE_MAX_CONCURRENCY",
    "QUEUE_SHUTDOWN_TIMEOUT_SECONDS",
    "QUEUE_MAX_PENDING_PER_ACCOUNT",
    "FLOOD_WAIT_MAX_SLEEP_SECONDS",
    "RATE_LIMIT_MAX_DEFERRALS",
    "PLAYBOOK_POLL_INTERVAL_SECONDS",
    "PLAYBOOK_HEARTBEAT_INTERVAL_SECONDS",
    "PLAYBOOK_RUNNING_LEASE_SECONDS",
    "PLAYBOOK_DRAIN_TIMEOUT_SECONDS",
    "REGEX_TEST_TIMEOUT_SECONDS",
    "PLAYBOOK_MEMBER_DELAY_SCALE",
    "PLAYBOOK_MEMBER_DELAY_MAX_SECONDS",
    "LOG_RETENTION_DAYS",
    "SYSTEM_UPDATE_ENABLED",
    "SYSTEM_UPDATE_DRAIN_TIMEOUT_SECONDS",
    "DIFY_ENABLED",
    "DIFY_TIMEOUT_SECONDS",
    "DIFY_MAX_LOGS",
    "DIFY_MAX_CHARS",
    # non-secret critical string fields
    "APP_NAME",
    "APP_TIMEZONE",
    "API_HOST",
    "CORS_ORIGINS",
    "DATABASE_URL",
    "DATABASE_URL_SYNC",
    "REDIS_URL",
    "LOG_LEVEL",
    "ADMIN_USERNAME",
    "ADMIN_PASSWORD",
    "SYSTEM_UPDATE_SOCKET_PATH",
    "SYSTEM_UPDATE_CHANNEL",
    "SYSTEM_UPDATE_BRANCH",
    "DIFY_BASE_URL",
)


class Settings(BaseSettings):
    # ── App ──────────────────────────
    APP_NAME: str = "凡人修仙助手"
    DEBUG: bool = False
    # 严格保留原始字节（严禁 strip），以区分省略缺省、显式空串与含空格自定义密钥
    SECRET_KEY: str = "change-me-in-production"
    # Deprecated: kept for backward-compatible env parsing only
    API_HOST: str = "0.0.0.0"
    # Deprecated: kept for backward-compatible env parsing only
    API_PORT: int = 8000
    CORS_ORIGINS: str = "*"
    SKIP_STARTUP_DB_PREPARE: bool = False
    APP_TIMEZONE: str = "Asia/Shanghai"

    # ── Database ──────────────────────
    DATABASE_URL: str = "postgresql+asyncpg://telegram:telegram_secret@postgres:5432/telegram_auto"
    # Deprecated: kept for backward-compatible env parsing only
    DATABASE_URL_SYNC: str = "postgresql://telegram:telegram_secret@postgres:5432/telegram_auto"

    # ── Redis ─────────────────────────
    REDIS_URL: str = "redis://redis:6379/0"

    # ── Telegram API ──────────────────
    TELEGRAM_API_ID: int = 0
    TELEGRAM_API_HASH: str = ""

    # ── Encryption & Secrets Persistence ──
    # 严格保留原始字节（严禁 strip）
    SESSION_ENCRYPT_KEY: str = ""
    SECRETS_FILE_PATH: str = ""

    # ── Rate Limiting ─────────────────
    GLOBAL_RATE_LIMIT: int = 30
    ACCOUNT_RATE_LIMIT: int = 15
    GROUP_RATE_LIMIT: int = 5
    RATE_WINDOW_SECONDS: int = 60

    # ── Task Queue & Worker ───────────
    QUEUE_LOCK_TTL_SECONDS: int = 180
    QUEUE_RUNNING_LEASE_SECONDS: int = 180
    QUEUE_HEARTBEAT_INTERVAL_SECONDS: int = 30
    QUEUE_POLL_INTERVAL_SECONDS: float = 1.0
    QUEUE_MAX_CONCURRENCY: int = 20
    QUEUE_SHUTDOWN_TIMEOUT_SECONDS: float = 30.0
    QUEUE_MAX_PENDING_PER_ACCOUNT: int = 50
    FLOOD_WAIT_MAX_SLEEP_SECONDS: int = 60
    RATE_LIMIT_MAX_DEFERRALS: int = 6

    # ── Playbook Engine ───────────────
    PLAYBOOK_POLL_INTERVAL_SECONDS: float = 2.0
    PLAYBOOK_HEARTBEAT_INTERVAL_SECONDS: int = 15
    PLAYBOOK_RUNNING_LEASE_SECONDS: int = 90
    PLAYBOOK_DRAIN_TIMEOUT_SECONDS: float = 30.0
    REGEX_TEST_TIMEOUT_SECONDS: float = 1.5
    PLAYBOOK_MEMBER_DELAY_SCALE: float = 1.0
    PLAYBOOK_MEMBER_DELAY_MAX_SECONDS: float = 0.0

    # ── Logging ───────────────────────
    LOG_LEVEL: str = "INFO"
    LOG_RETENTION_DAYS: int = 30

    # ── Admin Auth ────────────────────
    ADMIN_USERNAME: str = "admin"
    ADMIN_PASSWORD: str = "admin123"

    # ── Online System Update (R09) ────
    SYSTEM_UPDATE_ENABLED: bool = False
    SYSTEM_UPDATE_ALLOWED_USERS: str = ""
    SYSTEM_UPDATE_SOCKET_PATH: str = "/var/run/telegram-updater/updater.sock"
    SYSTEM_UPDATE_URL: str = ""
    SYSTEM_UPDATE_TOKEN: str = ""
    SYSTEM_UPDATE_CHANNEL: str = "tag"
    SYSTEM_UPDATE_BRANCH: str = "main"
    SYSTEM_UPDATE_DRAIN_TIMEOUT_SECONDS: int = 60

    # ── AI Log Diagnosis (Dify Workflow Sidecar) ──
    DIFY_ENABLED: bool = False
    DIFY_BASE_URL: str = ""
    DIFY_API_KEY: str = ""
    DIFY_TIMEOUT_SECONDS: int = 45
    DIFY_MAX_LOGS: int = 30
    DIFY_MAX_CHARS: int = 24000

    model_config = {"env_file": ".env", "env_file_encoding": "utf-8", "extra": "ignore"}

    @field_validator(*_BLANK_FALLBACK_FIELDS, mode="before")
    @classmethod
    def _fallback_blank_env_to_default(cls, v, info: ValidationInfo):
        if isinstance(v, str) and v.strip() == "":
            field = cls.model_fields.get(info.field_name or "")
            if field is not None:
                return field.default
        return v

    @field_validator("SYSTEM_UPDATE_CHANNEL")
    @classmethod
    def validate_update_channel(cls, v: str) -> str:
        normalized = (v or "").strip().lower()
        if normalized not in ("tag", "branch"):
            raise ValueError("SYSTEM_UPDATE_CHANNEL 仅支持 'tag' 或 'branch'")
        return normalized

    @field_validator("SYSTEM_UPDATE_DRAIN_TIMEOUT_SECONDS")
    @classmethod
    def validate_drain_timeout(cls, v: int) -> int:
        if v < 5 or v > 600:
            raise ValueError("SYSTEM_UPDATE_DRAIN_TIMEOUT_SECONDS 必须在 5 ~ 600 之间")
        return v

    @field_validator("DIFY_TIMEOUT_SECONDS")
    @classmethod
    def validate_dify_timeout(cls, v: int) -> int:
        if v < 5 or v > 120:
            raise ValueError("DIFY_TIMEOUT_SECONDS 必须在 5 ~ 120 之间")
        return v

    @field_validator("DIFY_MAX_LOGS")
    @classmethod
    def validate_dify_max_logs(cls, v: int) -> int:
        if v < 1 or v > 100:
            raise ValueError("DIFY_MAX_LOGS 必须在 1 ~ 100 之间")
        return v

    @field_validator("DIFY_MAX_CHARS")
    @classmethod
    def validate_dify_max_chars(cls, v: int) -> int:
        if v < 4000 or v > 60000:
            raise ValueError("DIFY_MAX_CHARS 必须在 4000 ~ 60000 之间")
        return v

    @property
    def cors_origins_list(self) -> list[str]:
        origins = [origin.strip() for origin in self.CORS_ORIGINS.split(",") if origin.strip()]
        return origins or ["*"]

    @field_validator("TELEGRAM_API_ID", mode="before")
    @classmethod
    def parse_api_id(cls, v):
        if isinstance(v, str):
            stripped = v.strip()
            if not stripped or not stripped.isdigit():
                return 0
            return int(stripped)
        return v


@lru_cache
def get_settings() -> Settings:
    return Settings()
