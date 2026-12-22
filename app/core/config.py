from functools import lru_cache

from pydantic import field_validator
from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    # ── App ──────────────────────────
    APP_NAME: str = "凡人修仙助手"
    DEBUG: bool = False
    SECRET_KEY: str = "change-me-in-production"
    API_HOST: str = "0.0.0.0"
    API_PORT: int = 8000
    CORS_ORIGINS: str = "*"
    SKIP_STARTUP_DB_PREPARE: bool = False
    APP_TIMEZONE: str = "Asia/Shanghai"

    # ── Database ──────────────────────
    DATABASE_URL: str = "postgresql+asyncpg://telegram:telegram_secret@postgres:5432/telegram_auto"
    DATABASE_URL_SYNC: str = "postgresql://telegram:telegram_secret@postgres:5432/telegram_auto"

    # ── Redis ─────────────────────────
    REDIS_URL: str = "redis://redis:6379/0"

    # ── Telegram API ──────────────────
    TELEGRAM_API_ID: int = 0
    TELEGRAM_API_HASH: str = ""

    # ── Encryption ────────────────────
    SESSION_ENCRYPT_KEY: str = ""

    # ── Rate Limiting ─────────────────
    GLOBAL_RATE_LIMIT: int = 30
    ACCOUNT_RATE_LIMIT: int = 10
    GROUP_RATE_LIMIT: int = 5
    RATE_WINDOW_SECONDS: int = 60

    # ── Task Queue & Worker ───────────
    QUEUE_LOCK_TTL_SECONDS: int = 180
    QUEUE_RUNNING_LEASE_SECONDS: int = 180
    QUEUE_HEARTBEAT_INTERVAL_SECONDS: int = 30
    QUEUE_POLL_INTERVAL_SECONDS: float = 1.0
    QUEUE_MAX_CONCURRENCY: int = 20
    QUEUE_SHUTDOWN_TIMEOUT_SECONDS: float = 30.0
    FLOOD_WAIT_MAX_SLEEP_SECONDS: int = 60
    RATE_LIMIT_MAX_DEFERRALS: int = 6

    # ── Playbook Engine ───────────────
    PLAYBOOK_POLL_INTERVAL_SECONDS: float = 2.0
    PLAYBOOK_HEARTBEAT_INTERVAL_SECONDS: int = 15
    PLAYBOOK_RUNNING_LEASE_SECONDS: int = 90
    PLAYBOOK_DRAIN_TIMEOUT_SECONDS: float = 15.0
    REGEX_TEST_TIMEOUT_SECONDS: float = 1.5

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
    SYSTEM_UPDATE_BRANCH: str = "main"
    SYSTEM_UPDATE_DRAIN_TIMEOUT_SECONDS: int = 60

    model_config = {"env_file": ".env", "env_file_encoding": "utf-8", "extra": "ignore"}

    @field_validator("SYSTEM_UPDATE_DRAIN_TIMEOUT_SECONDS")
    @classmethod
    def validate_drain_timeout(cls, v: int) -> int:
        if v < 5 or v > 600:
            raise ValueError("SYSTEM_UPDATE_DRAIN_TIMEOUT_SECONDS 必须在 5 ~ 600 之间")
        return v

    @property
    def cors_origins_list(self) -> list[str]:
        origins = [origin.strip() for origin in self.CORS_ORIGINS.split(",") if origin.strip()]
        return origins or ["*"]

    @field_validator("TELEGRAM_API_ID", mode="before")
    @classmethod
    def parse_api_id(cls, v):
        if isinstance(v, str) and not v.isdigit():
            return 0
        return v


@lru_cache
def get_settings() -> Settings:
    return Settings()
