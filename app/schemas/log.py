from datetime import datetime
from typing import Any, Optional

from pydantic import BaseModel, Field


class MessageLogOut(BaseModel):
    id: int
    task_id: Optional[int] = None
    task_name: Optional[str] = None
    task_set_id: Optional[int] = None
    task_set_name: Optional[str] = None
    account_id: Optional[int] = None
    account_name: Optional[str] = None
    group_id: Optional[int] = None
    group_name: Optional[str] = None
    playbook_run_id: Optional[int] = None
    message_content: Optional[str] = None
    telegram_message_id: Optional[int] = None
    bot_reply_text: Optional[str] = None
    bot_reply_msg_id: Optional[int] = None
    extracted_vars: Optional[dict[str, Any]] = None
    status: str
    error_message: Optional[str] = None
    execution_time_ms: Optional[float] = None
    executed_at: Optional[datetime] = None
    created_at: Optional[datetime] = None

    model_config = {"from_attributes": True}


class MessageLogListResponse(BaseModel):
    items: list[MessageLogOut]
    total: int


class MessageLogBatchDeleteRequest(BaseModel):
    ids: list[int] = Field(min_length=1, max_length=500)
