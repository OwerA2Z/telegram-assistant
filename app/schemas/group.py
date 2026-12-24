from datetime import datetime
from typing import Optional

from pydantic import BaseModel, Field, StrictInt, field_validator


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


class GroupTelegramDialogsRequest(BaseModel):
    account_id: StrictInt = Field(ge=1)
    limit: StrictInt = Field(default=200, ge=1, le=500)


class GroupTelegramDialogItem(BaseModel):
    chat_id: int
    title: str
    username: Optional[str] = None
    chat_type: str = "group"
    is_forum: bool = False
    can_send_hint: bool = True
    already_imported: bool = False
    existing_group_id: Optional[int] = None
    existing_group_name: Optional[str] = None


class GroupTelegramDialogsResponse(BaseModel):
    account_id: int
    items: list[GroupTelegramDialogItem]
    total: int
    truncated: bool = False


class GroupImportItem(BaseModel):
    chat_id: StrictInt
    name: str = Field(min_length=1, max_length=200)
    username: Optional[str] = None
    invite_link: Optional[str] = None

    @field_validator("name")
    @classmethod
    def _strip_name(cls, v: str) -> str:
        cleaned = v.strip()
        if not cleaned:
            raise ValueError("群组名称不能为空")
        return cleaned

    @field_validator("username", "invite_link")
    @classmethod
    def _strip_optional(cls, v: Optional[str]) -> Optional[str]:
        if v is None:
            return None
        cleaned = v.strip()
        return cleaned or None


class GroupBatchImportRequest(BaseModel):
    items: list[GroupImportItem] = Field(min_length=1, max_length=200)


class GroupBatchImportResponse(BaseModel):
    created: list[GroupOut]
    created_count: int
    skipped_count: int
    skipped_chat_ids: list[int]
