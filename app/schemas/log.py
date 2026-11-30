from datetime import datetime
from typing import Optional

from pydantic import BaseModel, Field


class MessageLogOut(BaseModel):
    id: int
    task_id: Optional[int] = None
    task_name: Optional[str] = None
    account_id: Optional[int] = None
    account_name: Optional[str] = None
    group_id: Optional[int] = None
    group_name: Optional[str] = None
    message_content: Optional[str] = None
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
