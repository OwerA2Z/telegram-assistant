from datetime import datetime
from typing import Optional

from pydantic import BaseModel, Field


class TaskMessageItem(BaseModel):
    content: str = Field(min_length=1)
    delay_after_min: float = Field(default=0, ge=0)
    delay_after_max: float = Field(default=0, ge=0)


class TaskMessageOut(TaskMessageItem):
    id: Optional[int] = None
    sort_order: int = 0


class TaskCreate(BaseModel):
    name: str
    trigger_type: str = Field(default="interval", pattern="^(interval|cron|date)$")
    trigger_config: str = Field(default="{}")
    message_content: str = Field(default="")
    messages: list[TaskMessageItem] = Field(default_factory=list)
    account_id: Optional[int] = None
    group_id: Optional[int] = None
    send_strategy: str = Field(default="fixed")
    random_delay_min: float = Field(default=1.0, ge=0)
    random_delay_max: float = Field(default=10.0, ge=0)
    start_time: Optional[datetime] = None
    end_time: Optional[datetime] = None
    max_retries: int = Field(default=3, ge=0)
    is_active: bool = True


class TaskUpdate(BaseModel):
    name: Optional[str] = None
    trigger_type: Optional[str] = None
    trigger_config: Optional[str] = None
    message_content: Optional[str] = None
    messages: Optional[list[TaskMessageItem]] = None
    account_id: Optional[int] = None
    group_id: Optional[int] = None
    send_strategy: Optional[str] = None
    random_delay_min: Optional[float] = None
    random_delay_max: Optional[float] = None
    start_time: Optional[datetime] = None
    end_time: Optional[datetime] = None
    max_retries: Optional[int] = None
    is_active: Optional[bool] = None
    status: Optional[str] = None


class TaskOut(BaseModel):
    id: int
    name: str
    trigger_type: str
    trigger_config: str
    message_content: str
    account_id: Optional[int] = None
    group_id: Optional[int] = None
    send_strategy: str
    random_delay_min: float
    random_delay_max: float
    status: str
    is_active: bool
    start_time: Optional[datetime] = None
    end_time: Optional[datetime] = None
    last_run_at: Optional[datetime] = None
    next_run_at: Optional[datetime] = None
    next_send_window_start: Optional[datetime] = None
    next_send_window_end: Optional[datetime] = None
    max_retries: int
    retry_count: int
    message_count: int = 0
    messages: list[TaskMessageOut] = Field(default_factory=list)
    created_at: Optional[datetime] = None
    updated_at: Optional[datetime] = None

    model_config = {"from_attributes": True}


class TaskListResponse(BaseModel):
    items: list[TaskOut]
    total: int


class TaskBatchDeleteRequest(BaseModel):
    ids: list[int] = Field(min_length=1, max_length=200)


class TaskTestSendRequest(BaseModel):
    account_id: int = Field(ge=1)
    group_id: int = Field(ge=1)
    message_content: Optional[str] = None
    messages: list[TaskMessageItem] = Field(default_factory=list)
    max_retries: int = Field(default=1, ge=0, le=10)


class TaskExecuteResponse(BaseModel):
    success: bool
    message: str
    task_id: Optional[int] = None
    log_id: Optional[int] = None
    queue_id: Optional[int] = None


class TaskQueueItemOut(BaseModel):
    id: int
    task_id: Optional[int] = None
    task_name: str
    account_id: Optional[int] = None
    account_name: Optional[str] = None
    group_id: Optional[int] = None
    group_name: Optional[str] = None
    status: str
    available_at: datetime
    attempts: int
    max_attempts: int
    last_error: Optional[str] = None
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    created_at: Optional[datetime] = None


class TaskQueueListResponse(BaseModel):
    items: list[TaskQueueItemOut]
    total: int
