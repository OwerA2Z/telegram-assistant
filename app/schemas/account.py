from datetime import datetime
from typing import Any, Optional

from pydantic import BaseModel, Field, field_validator


def normalize_telegram_username(value: Optional[str]) -> Optional[str]:
    """规范化 Telegram 用户名：去除首尾空白与前导 @，空值归一为 None；保留大小写用于展示。"""
    if value is None:
        return None
    cleaned = str(value).strip().lstrip("@").strip()
    return cleaned or None


class AccountLockOut(BaseModel):
    id: int
    account_id: int
    account_name: Optional[str] = None
    lock_mode: str
    holder_type: str
    holder_id: int
    lock_token: str
    acquired_at: datetime
    expires_at: datetime

    model_config = {"from_attributes": True}


class AccountCreate(BaseModel):
    account_type: str = Field(default="user", pattern="^user$")
    name: str = Field(default="")
    username: Optional[str] = Field(default=None, max_length=120)
    phone: Optional[str] = None
    api_id: int = Field(default=0)
    api_hash: str = Field(default="")
    tags: list[str] = Field(default_factory=list)
    custom_vars: dict[str, str] = Field(default_factory=dict)

    @field_validator("username", mode="before")
    @classmethod
    def _normalize_username(cls, value: Any) -> Any:
        if isinstance(value, str):
            return normalize_telegram_username(value)
        return value


class AccountUpdate(BaseModel):
    name: Optional[str] = None
    username: Optional[str] = Field(default=None, max_length=120)
    phone: Optional[str] = None
    api_id: Optional[int] = None
    api_hash: Optional[str] = None
    is_active: Optional[bool] = None
    tags: Optional[list[str]] = None
    custom_vars: Optional[dict[str, str]] = None

    @field_validator("username", mode="before")
    @classmethod
    def _normalize_username(cls, value: Any) -> Any:
        if isinstance(value, str):
            return normalize_telegram_username(value)
        return value


class AccountOut(BaseModel):
    id: int
    account_type: str
    name: str
    username: Optional[str] = None
    phone: Optional[str] = None
    status: str
    is_active: bool
    risk_paused: bool = False
    risk_paused_reason: Optional[str] = None
    risk_paused_at: Optional[datetime] = None
    tags: list[str] = Field(default_factory=list)
    custom_vars: dict[str, str] = Field(default_factory=dict)
    active_lock: Optional[AccountLockOut] = None
    created_at: Optional[datetime] = None
    updated_at: Optional[datetime] = None

    model_config = {"from_attributes": True}


class VerifyCodeRequest(BaseModel):
    code: str
    password: str = ""


class AccountListResponse(BaseModel):
    items: list[AccountOut]
    total: int
