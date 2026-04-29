from datetime import datetime
from typing import Optional

from pydantic import BaseModel, Field


class BotReplyRuleCreate(BaseModel):
    name: str = Field(default="")
    keyword: str
    match_type: str = Field(default="contains", pattern="^(exact|contains|regex)$")
    reply_text: str
    chat_type: str = Field(default="both", pattern="^(group|private|both)$")
    priority: int = Field(default=0)
    is_active: bool = True


class BotReplyRuleUpdate(BaseModel):
    name: Optional[str] = None
    keyword: Optional[str] = None
    match_type: Optional[str] = None
    reply_text: Optional[str] = None
    chat_type: Optional[str] = None
    priority: Optional[int] = None
    is_active: Optional[bool] = None


class BotReplyRuleOut(BaseModel):
    id: int
    name: str
    keyword: str
    match_type: str
    reply_text: str
    chat_type: str
    priority: int
    is_active: bool
    created_at: Optional[datetime] = None
    updated_at: Optional[datetime] = None

    model_config = {"from_attributes": True}


class BotReplyRuleListResponse(BaseModel):
    items: list[BotReplyRuleOut]
    total: int
