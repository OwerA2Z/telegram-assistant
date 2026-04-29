from datetime import datetime
from typing import Optional

from pydantic import BaseModel, Field


class AccountCreate(BaseModel):
    account_type: str = Field(default="user", pattern="^(user|bot)$")
    name: str = Field(default="")
    phone: Optional[str] = None
    bot_token: Optional[str] = None
    api_id: int = Field(default=0)
    api_hash: str = Field(default="")


class AccountUpdate(BaseModel):
    name: Optional[str] = None
    phone: Optional[str] = None
    bot_token: Optional[str] = None
    api_id: Optional[int] = None
    api_hash: Optional[str] = None
    is_active: Optional[bool] = None


class AccountProfileUpdate(BaseModel):
    name: Optional[str] = None
    phone: Optional[str] = None
    is_active: Optional[bool] = None


class AccountSecretUpdate(BaseModel):
    api_id: Optional[int] = None
    api_hash: Optional[str] = None
    bot_token: Optional[str] = None


class AccountOut(BaseModel):
    id: int
    account_type: str
    name: str
    phone: Optional[str] = None
    api_id: int = 0
    api_hash_configured: bool = False
    bot_token_configured: bool = False
    status: str
    is_active: bool
    created_at: Optional[datetime] = None
    updated_at: Optional[datetime] = None

    model_config = {"from_attributes": True}


class VerifyCodeRequest(BaseModel):
    code: str
    password: str = ""


class AccountListResponse(BaseModel):
    items: list[AccountOut]
    total: int
