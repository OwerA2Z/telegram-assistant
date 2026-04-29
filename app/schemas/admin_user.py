from datetime import datetime
from typing import Optional

from pydantic import BaseModel, Field


class AdminUserCreate(BaseModel):
    username: str = Field(min_length=3, max_length=120)
    password: str = Field(min_length=6, max_length=128)


class AdminUserPasswordUpdate(BaseModel):
    password: str = Field(min_length=6, max_length=128)


class AdminUserStatusUpdate(BaseModel):
    is_active: bool


class AdminUserOut(BaseModel):
    id: int
    username: str
    is_active: bool
    last_login_at: Optional[datetime] = None
    created_at: Optional[datetime] = None
    updated_at: Optional[datetime] = None

    model_config = {"from_attributes": True}


class AdminUserListResponse(BaseModel):
    items: list[AdminUserOut]
    total: int
