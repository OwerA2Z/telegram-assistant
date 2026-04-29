from datetime import datetime
from typing import Optional

from pydantic import BaseModel, Field


class GroupCreate(BaseModel):
    name: str
    chat_id: Optional[int] = None
    username: Optional[str] = None
    invite_link: Optional[str] = None


class GroupUpdate(BaseModel):
    name: Optional[str] = None
    chat_id: Optional[int] = None
    username: Optional[str] = None
    invite_link: Optional[str] = None
    can_send: Optional[bool] = None
    is_active: Optional[bool] = None


class GroupOut(BaseModel):
    id: int
    name: str
    chat_id: Optional[int] = None
    username: Optional[str] = None
    invite_link: Optional[str] = None
    can_send: bool
    is_active: bool
    last_sent_at: Optional[datetime] = None
    created_at: Optional[datetime] = None
    updated_at: Optional[datetime] = None

    model_config = {"from_attributes": True}


class GroupListResponse(BaseModel):
    items: list[GroupOut]
    total: int


class GroupValidateRequest(BaseModel):
    account_id: int = Field(ge=1)


class GroupValidateResponse(BaseModel):
    account_id: int
    group_id: int
    can_send: bool
    message: str
