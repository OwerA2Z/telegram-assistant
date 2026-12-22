from __future__ import annotations

from datetime import datetime
from typing import Any, Optional

from pydantic import BaseModel, Field


class TaskSetItemMessageInput(BaseModel):
    content: str = Field(min_length=1)
    delay_after_min: float = Field(default=0.0, ge=0)
    delay_after_max: float = Field(default=0.0, ge=0)


class TaskSetItemInput(BaseModel):
    id: Optional[int] = None
    sort_order: Optional[int] = None
    name: str = Field(min_length=1, max_length=200)
    default_trigger_type: str = Field(default="interval", pattern="^(interval|cron|date)$")
    default_trigger_config: dict[str, Any] | str = Field(default_factory=lambda: {"seconds": 1800})
    default_daily_window_start: Optional[str] = None
    default_daily_window_end: Optional[str] = None
    message_content: str = Field(default="")
    messages: list[TaskSetItemMessageInput] = Field(default_factory=list)
    send_strategy: str = Field(default="fixed", pattern="^(fixed|all|random|round_robin)$")
    random_delay_min: float = Field(default=1.0, ge=0)
    random_delay_max: float = Field(default=10.0, ge=0)
    conflict_policy: str = Field(
        default="block_when_busy", pattern="^(block_when_busy|ignore_busy)$"
    )
    skip_duplicate_enqueue: bool = True
    capture_reply: bool = False
    bot_identifier: Optional[str] = Field(default=None, max_length=120)
    pause_keywords: Optional[str] = None
    normalize_dot_prefix: bool = True
    max_retries: int = Field(default=3, ge=0)
    is_active: bool = True


class TaskSetAccountBindingInput(BaseModel):
    account_id: int = Field(ge=1)
    is_active: bool = True
    offset_minutes: int = Field(default=0, ge=-720, le=720)


class TaskSetAccountBindingUpdate(BaseModel):
    is_active: Optional[bool] = None
    offset_minutes: Optional[int] = Field(default=None, ge=-720, le=720)


class TaskSetOverrideInput(BaseModel):
    task_set_item_id: Optional[int] = None
    item_index: Optional[int] = None
    account_id: int = Field(ge=1)
    enabled: Optional[bool] = None
    trigger_type: Optional[str] = Field(default=None, pattern="^(interval|cron|date)$")
    trigger_config: Optional[dict[str, Any] | str] = None
    daily_window_start: Optional[str] = None
    daily_window_end: Optional[str] = None


class TaskSetCreateRequest(BaseModel):
    name: str = Field(min_length=1, max_length=200)
    code: Optional[str] = Field(default=None, max_length=100)
    description: str = Field(default="")
    group_id: int = Field(ge=1)
    is_active: bool = True
    items: list[TaskSetItemInput] = Field(default_factory=list)
    accounts: list[TaskSetAccountBindingInput] = Field(default_factory=list)
    overrides: list[TaskSetOverrideInput] = Field(default_factory=list)


class TaskSetUpdateRequest(BaseModel):
    name: Optional[str] = Field(default=None, min_length=1, max_length=200)
    code: Optional[str] = Field(default=None, max_length=100)
    description: Optional[str] = None
    group_id: Optional[int] = Field(default=None, ge=1)
    is_active: Optional[bool] = None


class TaskSetStatusRequest(BaseModel):
    is_active: bool


class TaskSetItemsReplaceRequest(BaseModel):
    items: list[TaskSetItemInput] = Field(default_factory=list)


class TaskSetAccountsReplaceRequest(BaseModel):
    accounts: list[TaskSetAccountBindingInput] = Field(default_factory=list)


class TaskSetOverridesReplaceRequest(BaseModel):
    overrides: list[TaskSetOverrideInput] = Field(default_factory=list)


class TaskSetPreviewRequest(BaseModel):
    task_set_id: Optional[int] = None
    is_active: bool = True
    group_id: Optional[int] = None
    items: list[TaskSetItemInput] = Field(default_factory=list)
    accounts: list[TaskSetAccountBindingInput] = Field(default_factory=list)
    overrides: list[TaskSetOverrideInput] = Field(default_factory=list)


class TaskSetItemOut(BaseModel):
    id: int
    task_set_id: int
    sort_order: int
    name: str
    default_trigger_type: str
    default_trigger_config: dict[str, Any]
    default_daily_window_start: Optional[str] = None
    default_daily_window_end: Optional[str] = None
    message_content: str
    messages: list[TaskSetItemMessageInput] = Field(default_factory=list)
    send_strategy: str
    random_delay_min: float
    random_delay_max: float
    conflict_policy: str
    skip_duplicate_enqueue: bool
    capture_reply: bool
    bot_identifier: Optional[str] = None
    pause_keywords: Optional[str] = None
    normalize_dot_prefix: bool
    max_retries: int
    is_active: bool
    created_at: Optional[datetime] = None
    updated_at: Optional[datetime] = None


class TaskSetBindingOut(BaseModel):
    id: Optional[int] = None
    task_set_id: Optional[int] = None
    account_id: int
    account_name: str = ""
    account_phone: Optional[str] = None
    account_status: str = ""
    account_is_active: bool = True
    account_logged_in: bool = False
    account_tags: list[str] = Field(default_factory=list)
    account_risk_paused: bool = False
    account_risk_paused_reason: Optional[str] = None
    is_active: bool = True
    offset_minutes: int = 0
    risk_paused: bool = False
    risk_paused_reason: Optional[str] = None
    risk_paused_at: Optional[datetime] = None


class TaskSetOverrideOut(BaseModel):
    id: int
    task_set_id: int
    task_set_item_id: int
    account_id: int
    enabled: Optional[bool] = None
    trigger_type: Optional[str] = None
    trigger_config: Optional[dict[str, Any]] = None
    daily_window_start: Optional[str] = None
    daily_window_end: Optional[str] = None


class TaskSetMatrixCellOut(BaseModel):
    account_id: int
    account_name: str = ""
    task_set_item_id: Optional[int] = None
    item_index: int = 0
    item_name: str = ""
    derived_task_id: Optional[int] = None
    derived_task_status: Optional[str] = None
    derived_retry_count: int = 0
    derived_max_retries: int = 3
    managed_version: int = 0
    desired_enabled: bool = True
    effective_enabled: bool = True
    source_mode: str = "inherited"
    is_time_overridden: bool = False
    is_window_overridden: bool = False
    is_enabled_overridden: bool = False
    applied_offset_minutes: int = 0
    effective_trigger_type: str = "interval"
    effective_trigger_config: dict[str, Any] = Field(default_factory=dict)
    effective_daily_window_start: Optional[str] = None
    effective_daily_window_end: Optional[str] = None
    cross_day_shift: int = 0
    is_expired_date: bool = False
    next_run_at: Optional[datetime] = None
    next_send_window_start: Optional[datetime] = None
    next_send_window_end: Optional[datetime] = None
    block_reason: Optional[str] = None
    warnings: list[str] = Field(default_factory=list)


class TaskSetSummaryOut(BaseModel):
    id: int
    code: Optional[str] = None
    name: str
    description: str = ""
    group_id: int
    group_name: str = ""
    is_active: bool
    item_count: int = 0
    account_count: int = 0
    active_derived_count: int = 0
    unlogged_account_count: int = 0
    risk_paused_account_count: int = 0
    circuit_broken_task_count: int = 0
    created_at: Optional[datetime] = None
    updated_at: Optional[datetime] = None


class TaskSetDetailOut(TaskSetSummaryOut):
    items: list[TaskSetItemOut] = Field(default_factory=list)
    bindings: list[TaskSetBindingOut] = Field(default_factory=list)
    overrides: list[TaskSetOverrideOut] = Field(default_factory=list)
    matrix: list[TaskSetMatrixCellOut] = Field(default_factory=list)


class TaskSetListResponse(BaseModel):
    items: list[TaskSetSummaryOut]
    total: int


class TaskSetPreviewResponse(BaseModel):
    bindings: list[TaskSetBindingOut] = Field(default_factory=list)
    matrix: list[TaskSetMatrixCellOut] = Field(default_factory=list)
