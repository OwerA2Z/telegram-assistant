from datetime import datetime
from typing import Any, Literal, Optional

from pydantic import BaseModel, Field, field_validator, model_validator


class AccountSelectorSchema(BaseModel):
    mode: Literal["explicit", "by_tags"] = "by_tags"
    account_ids: list[int] = Field(default_factory=list)
    required_tags: list[str] = Field(default_factory=list)
    exclude_tags: list[str] = Field(default_factory=list)
    only_active: bool = True
    only_idle: bool = False
    limit: Optional[int] = Field(default=None, ge=1)
    selection_order: Optional[Literal["id_asc", "id_desc", "random"]] = None


class TaskMessageItem(BaseModel):
    content: str = Field(min_length=1)
    delay_after_min: float = Field(default=0, ge=0)
    delay_after_max: float = Field(default=0, ge=0)


class TaskMessageOut(TaskMessageItem):
    id: Optional[int] = None
    sort_order: int = 0


def _validate_hhmm(value: Optional[str]) -> Optional[str]:
    if value is None or value == "":
        return None
    import re

    cleaned = value.strip()
    if not re.fullmatch(r"([01]\d|2[0-3]):([0-5]\d)", cleaned):
        raise ValueError("时间格式必须为 HH:MM（00:00 ~ 23:59）")
    return cleaned


class TaskCreate(BaseModel):
    code: Optional[str] = Field(default=None, max_length=100)
    name: str
    trigger_type: str = Field(default="interval", pattern="^(interval|cron|date)$")
    trigger_config: Optional[str] = Field(default=None)
    message_content: str = Field(default="")
    messages: list[TaskMessageItem] = Field(default_factory=list)
    account_id: Optional[int] = None
    account_selector: Optional[AccountSelectorSchema] = None
    group_id: Optional[int] = None
    send_strategy: str = Field(default="fixed", pattern="^(fixed|all|random|round_robin)$")
    random_delay_min: float = Field(default=1.0, ge=0)
    random_delay_max: float = Field(default=10.0, ge=0)
    stagger_min_seconds: float = Field(default=0.0, ge=0)
    stagger_max_seconds: float = Field(default=0.0, ge=0)
    conflict_policy: str = Field(default="block_when_busy", pattern="^(block_when_busy|ignore_busy)$")
    skip_duplicate_enqueue: bool = True
    daily_window_start: Optional[str] = None
    daily_window_end: Optional[str] = None
    capture_reply: bool = False
    bot_identifier: Optional[str] = Field(default=None, max_length=120)
    pause_keywords: Optional[str] = None
    normalize_dot_prefix: bool = False
    start_time: Optional[datetime] = None
    end_time: Optional[datetime] = None
    max_retries: int = Field(default=3, ge=0)
    is_active: bool = True

    @field_validator("daily_window_start", "daily_window_end")
    @classmethod
    def check_hhmm(cls, v: Optional[str]) -> Optional[str]:
        return _validate_hhmm(v)

    @model_validator(mode="after")
    def preserve_explicit_null_trigger_config(self) -> "TaskCreate":
        # 区分“省略 trigger_config”（兼容默认 3600s）与“显式传 trigger_config: null”（交由 Service 严格拒绝）
        if (
            self.trigger_type == "interval"
            and "trigger_config" in self.model_fields_set
            and self.trigger_config is None
        ):
            self.trigger_config = ""
        return self


class TaskUpdate(BaseModel):
    code: Optional[str] = Field(default=None, max_length=100)
    name: Optional[str] = None
    trigger_type: Optional[str] = Field(default=None, pattern="^(interval|cron|date)$")
    trigger_config: Optional[str] = None
    message_content: Optional[str] = None
    messages: Optional[list[TaskMessageItem]] = None
    account_id: Optional[int] = None
    account_selector: Optional[AccountSelectorSchema] = None
    group_id: Optional[int] = None
    send_strategy: Optional[str] = Field(default=None, pattern="^(fixed|all|random|round_robin)$")
    random_delay_min: Optional[float] = Field(default=None, ge=0)
    random_delay_max: Optional[float] = Field(default=None, ge=0)
    stagger_min_seconds: Optional[float] = Field(default=None, ge=0)
    stagger_max_seconds: Optional[float] = Field(default=None, ge=0)
    conflict_policy: Optional[str] = Field(default=None, pattern="^(block_when_busy|ignore_busy)$")
    skip_duplicate_enqueue: Optional[bool] = None
    daily_window_start: Optional[str] = None
    daily_window_end: Optional[str] = None
    capture_reply: Optional[bool] = None
    bot_identifier: Optional[str] = Field(default=None, max_length=120)
    pause_keywords: Optional[str] = None
    normalize_dot_prefix: Optional[bool] = None
    start_time: Optional[datetime] = None
    end_time: Optional[datetime] = None
    max_retries: Optional[int] = Field(default=None, ge=0)
    is_active: Optional[bool] = None
    status: Optional[str] = None

    @field_validator("daily_window_start", "daily_window_end")
    @classmethod
    def check_hhmm(cls, v: Optional[str]) -> Optional[str]:
        return _validate_hhmm(v)

    @model_validator(mode="after")
    def preserve_explicit_null_trigger_config(self) -> "TaskCreate":
        # 区分“省略 trigger_config”（兼容默认 3600s）与“显式传 trigger_config: null”（交由 Service 严格拒绝）
        if (
            self.trigger_type == "interval"
            and "trigger_config" in self.model_fields_set
            and self.trigger_config is None
        ):
            self.trigger_config = ""
        return self


class TaskOut(BaseModel):
    id: int
    code: Optional[str] = None
    task_set_id: Optional[int] = None
    task_set_name: Optional[str] = None
    task_set_item_id: Optional[int] = None
    task_set_item_name: Optional[str] = None
    is_managed: bool = False
    name: str
    trigger_type: str
    trigger_config: str
    message_content: str
    account_id: Optional[int] = None
    account_selector: Optional[dict[str, Any]] = None
    group_id: Optional[int] = None
    send_strategy: str
    random_delay_min: float
    random_delay_max: float
    stagger_min_seconds: float = 0.0
    stagger_max_seconds: float = 0.0
    conflict_policy: str = "block_when_busy"
    skip_duplicate_enqueue: bool = True
    daily_window_start: Optional[str] = None
    daily_window_end: Optional[str] = None
    capture_reply: bool = False
    bot_identifier: Optional[str] = None
    pause_keywords: Optional[str] = None
    normalize_dot_prefix: bool = False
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


class TaskStatsOut(BaseModel):
    total: int = 0
    active_total: int = 0
    manual_total: int = 0
    manual_active: int = 0
    managed_total: int = 0
    managed_active: int = 0
    task_sets_total: int = 0
    task_sets_active: int = 0


class TaskBatchDeleteRequest(BaseModel):
    ids: list[int] = Field(min_length=1, max_length=200)


class TaskTestSendRequest(BaseModel):
    account_id: int = Field(ge=1)
    group_id: int = Field(ge=1)
    message_content: Optional[str] = None
    messages: list[TaskMessageItem] = Field(default_factory=list)
    max_retries: int = Field(default=1, ge=0, le=10)
    normalize_dot_prefix: bool = False


class TaskExecuteResponse(BaseModel):
    success: bool
    message: str
    task_id: Optional[int] = None
    log_id: Optional[int] = None
    queue_id: Optional[int] = None
    queue_ids: list[int] = Field(default_factory=list)
    enqueued_count: int = 0
    skipped_count: int = 0
    waiting_count: int = 0


class TaskQueueItemOut(BaseModel):
    id: int
    task_id: Optional[int] = None
    task_name: str
    managed_task_set_id: Optional[int] = None
    task_set_name: Optional[str] = None
    is_managed: bool = False
    account_id: Optional[int] = None
    account_name: Optional[str] = None
    group_id: Optional[int] = None
    group_name: Optional[str] = None
    status: str
    conflict_policy: str = "block_when_busy"
    rate_limit_deferrals: int = 0
    waiting_for_playbook: bool = False
    lock_holder_id: Optional[int] = None
    lock_playbook_name: Optional[str] = None
    waiting_reason: Optional[str] = None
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
