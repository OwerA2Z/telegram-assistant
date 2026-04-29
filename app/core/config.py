from functools import lru_cache

from pydantic import field_validator
from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    # ── App ──────────────────────────
    APP_NAME: str = "Telegram Assistant"
    DEBUG: bool = False
    SECRET_KEY: str = "change-me-in-production"
    API_HOST: str = "0.0.0.0"
    API_PORT: int = 8000

    # ── Database ──────────────────────
    DATABASE_URL: str = "postgresql+asyncpg://telegram:telegram_secret@postgres:5432/telegram_auto"
    DATABASE_URL_SYNC: str = "postgresql://telegram:telegram_secret@postgres:5432/telegram_auto"

    # ── Redis ─────────────────────────
    REDIS_URL: str = "redis://redis:6379/0"

    # ── Telegram API ──────────────────
    # 仅保留给历史版本做启动迁移使用，运行期的用户发送账号已改为读取数据库中的 accounts.api_id/api_hash。
    TELEGRAM_API_ID: int = 0
    TELEGRAM_API_HASH: str = ""

    # ── Bot ───────────────────────────
    # 仅保留给历史版本做启动迁移使用，运行期的 Bot 发送与自动回复已改为读取数据库中的 accounts.bot_token。
    BOT_TOKEN: str = ""

    # ── Encryption ────────────────────
    SESSION_ENCRYPT_KEY: str = ""

    # ── Rate Limiting ─────────────────
    GLOBAL_RATE_LIMIT: int = 30
    ACCOUNT_RATE_LIMIT: int = 10
    GROUP_RATE_LIMIT: int = 5
    RATE_WINDOW_SECONDS: int = 60

    # ── Logging ───────────────────────
    LOG_LEVEL: str = "INFO"
    LOG_RETENTION_DAYS: int = 30

    # ── Admin Auth ────────────────────
    ADMIN_USERNAME: str = "admin"
    ADMIN_PASSWORD: str = "admin123"

    model_config = {"env_file": ".env", "env_file_encoding": "utf-8", "extra": "ignore"}

    @field_validator("TELEGRAM_API_ID", mode="before")
    @classmethod
    def parse_api_id(cls, v):
        if isinstance(v, str) and not v.isdigit():
            return 0
        return v


@lru_cache
def get_settings() -> Settings:
    return Settings()
