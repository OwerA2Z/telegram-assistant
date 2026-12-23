from datetime import datetime
from typing import Any, Literal, Optional

from pydantic import BaseModel, Field, StrictInt, field_validator, model_validator

from app.schemas.task import _validate_hhmm

ConditionOp = Literal[
    "eq",
    "ne",
    "in",
    "not_in",
    "contains",
    "not_contains",
    "regex",
    "exists",
    "not_exists",
    "gt",
    "gte",
    "lt",
    "lte",
]


class PlaybookAccountSelectorSchema(BaseModel):
    mode: Literal["explicit", "by_tags", "by_task_set"] = "by_tags"
    task_set_id: Optional[StrictInt] = Field(default=None, ge=1)
    account_ids: list[int] = Field(default_factory=list)
    required_tags: list[str] = Field(default_factory=list)
    exclude_tags: list[str] = Field(default_factory=list)
    only_active: bool = True
    only_idle: bool = False
    limit: Optional[int] = Field(default=None, ge=1)
    selection_order: Optional[Literal["id_asc", "id_desc", "random"]] = None

    @field_validator("task_set_id", mode="before")
    @classmethod
    def validate_task_set_id_strict_int(cls, v: Any) -> Any:
        if v is None:
            return None
        # CR-02：在 Pydantic 宽松转换前拦截所有非 int 原始值（字符串/浮点数/布尔值）
        if type(v) is not int:
            raise ValueError("task_set_id 必须为正整数（严禁字符串、浮点数或布尔值）")
        if v < 1:
            raise ValueError("task_set_id 必须为 >= 1 的正整数")
        return v

    @model_validator(mode="after")
    def validate_task_set_mode(self) -> "PlaybookAccountSelectorSchema":
        if self.mode == "by_task_set":
            if self.task_set_id is None:
                raise ValueError("by_task_set 模式必须指定正整数 task_set_id")
            if self.account_ids:
                raise ValueError("by_task_set 模式禁止同时指定 account_ids")
            if self.required_tags:
                raise ValueError("by_task_set 模式禁止同时指定 required_tags")
        else:
            if self.task_set_id is not None:
                raise ValueError(f"mode='{self.mode}' 不允许携带 task_set_id")
        return self


class PlaybookRoleConfig(BaseModel):
    selector: PlaybookAccountSelectorSchema
    min_count: int = Field(default=1, ge=1)


class StepConditionSchema(BaseModel):
    var: Optional[str] = None
    op: Optional[ConditionOp] = None
    value: Optional[Any] = None
    all: Optional[list["StepConditionSchema"]] = None
    any: Optional[list["StepConditionSchema"]] = None


StepConditionSchema.model_rebuild()


class MapVarRuleSchema(BaseModel):
    match_type: Literal["contains", "equals", "regex"] = "contains"
    patterns: list[str] = Field(min_length=1)
    value: str = Field(min_length=1, max_length=200)


class WaitReplyConfig(BaseModel):
    timeout_seconds: float = Field(default=15.0, gt=0, le=300)
    poll_interval_seconds: float = Field(default=1.0, ge=0.1, le=30)
    extract_vars: dict[str, str] = Field(default_factory=dict)
    required_vars: list[str] = Field(default_factory=list)
    success_keywords: list[str] = Field(default_factory=list)
    failure_keywords: list[str] = Field(default_factory=list)
    human_verify_keywords: Optional[list[str]] = None
    match_contains: Optional[str] = None
    reply_match_mode: Literal["any", "direct_only", "direct_or_mention"] = "any"
    ownership_match: Optional[str] = None
    allow_broadcast_keywords: list[str] = Field(default_factory=list)
    keep_reply_for_wait: bool = False


class PlaybookStepSchema(BaseModel):
    id: str = Field(min_length=1, max_length=100)
    type: Literal["send_command", "wait", "map_var", "loop"]
    when: Optional[StepConditionSchema] = None
    on_error: Literal["abort", "continue"] = "abort"

    # send_command fields（CR-01/04/05：目标四选一互斥，取消 "all" 保留字）
    target_role: Optional[str] = None
    target_roles: Optional[list[str]] = None
    target_scope: Optional[Literal["all_roles"]] = None
    target_group: Optional[str] = None
    execution_mode: Literal["single", "sequential"] = "single"
    command: Optional[str] = None
    delay_between_members: Optional[list[float]] = None
    wait_reply: Optional[WaitReplyConfig] = None
    min_success: Optional[int] = Field(default=None, ge=1)
    require_all_targets: bool = False
    save_success_accounts_to: Optional[str] = None
    append_success_accounts_to: Optional[str] = None

    # 通用公告时间窗起算与批次截止约束（CR-05）
    start_window_name: Optional[str] = None
    start_window_seconds: Optional[float] = Field(default=None, gt=0, le=3600)
    start_window_when: Optional[StepConditionSchema] = None
    deadline_window: Optional[str] = None
    batch_timeout_seconds: Optional[float] = Field(default=None, gt=0, le=3600)
    on_deadline_exceeded: Literal["fail", "skip_remaining"] = "fail"

    # wait fields（CR-01/02/05：默认严格保持旧行为 cursor_mode="latest" / ignore_replies_to_others=False / on_timeout="continue"）
    mode: Literal["fixed", "bot_keyword_or_timeout"] = "fixed"
    duration_seconds: float = Field(default=5.0, ge=0, le=86400)
    observer_role: Optional[str] = None
    poll_interval_seconds: float = Field(default=15.0, ge=0.1, le=300)
    keywords: list[str] = Field(default_factory=list)
    cursor_mode: Literal["latest", "continue"] = "latest"
    ignore_replies_to_others: bool = False
    ownership_match: Optional[str] = None
    early_exit_require_ownership: bool = False
    match_contains: Optional[str] = None
    extract_vars: dict[str, str] = Field(default_factory=dict)
    required_vars: list[str] = Field(default_factory=list)
    failure_keywords: list[str] = Field(default_factory=list)
    early_exit_keywords: list[str] = Field(default_factory=list)
    early_exit_exclude_keywords: list[str] = Field(default_factory=list)
    early_exit_var: Optional[str] = None
    on_timeout: Literal["continue", "fail"] = "continue"

    # map_var fields
    source_var: Optional[str] = None
    target_var: Optional[str] = None
    rules: list[MapVarRuleSchema] = Field(default_factory=list)
    default_value: Optional[str] = None
    on_unmatched: Literal["use_default", "fail", "skip"] = "use_default"

    # loop fields
    max_iterations: int = Field(default=1, ge=1)
    iterations_var: Optional[str] = None
    index_var: str = Field(default="loop_index", min_length=1, max_length=60)
    start_index: int = Field(default=1, ge=0, le=1000)
    reset_vars: list[str] = Field(default_factory=list)
    reset_windows: list[str] = Field(default_factory=list)
    break_when: Optional[StepConditionSchema] = None
    steps: list["PlaybookStepSchema"] = Field(default_factory=list)

    @field_validator("id")
    @classmethod
    def check_id_not_blank(cls, v: str) -> str:
        cleaned = v.strip()
        if not cleaned:
            raise ValueError("步骤 id 不能为空白字符串")
        return cleaned

    @model_validator(mode="after")
    def validate_step_fields(self) -> "PlaybookStepSchema":
        if self.type == "send_command":
            if not self.command or not self.command.strip():
                raise ValueError(f"步骤 {self.id}: send_command 必须指定 command")
            if self.delay_between_members is not None:
                if len(self.delay_between_members) != 2:
                    raise ValueError(f"步骤 {self.id}: delay_between_members 需为 [min, max] 两个数字")
                if self.delay_between_members[0] < 0 or self.delay_between_members[1] < self.delay_between_members[0]:
                    raise ValueError(f"步骤 {self.id}: delay_between_members 范围无效")
        elif self.type == "wait":
            if self.mode == "bot_keyword_or_timeout" and not self.observer_role:
                raise ValueError(f"步骤 {self.id}: bot_keyword_or_timeout 模式必须指定 observer_role")
        return self


PlaybookStepSchema.model_rebuild()


class PlaybookCapacityCheck(BaseModel):
    estimated_peak_group_messages: Optional[int] = None
    estimated_peak_account_messages: Optional[int] = None
    rate_limit_enabled: bool = True
    group_rate_limit: int
    global_rate_limit: int
    account_rate_limit: int
    rate_window_seconds: int
    count_unknown_roles: list[str] = Field(default_factory=list)
    is_sufficient: bool = True
    suggested_min_group_limit: Optional[int] = None
    suggested_min_global_limit: Optional[int] = None
    suggested_min_account_limit: Optional[int] = None
    warning: Optional[str] = None


class PlaybookQuotaStatus(BaseModel):
    quota_period: Literal["none", "daily", "weekly"] = "none"
    quota_max_runs: Optional[int] = None
    quota_reset_time: str = "00:00"
    quota_week_start_day: int = 1
    used_count: int = 0
    completed_count: int = 0
    active_count: int = 0
    remaining_count: Optional[int] = None
    is_exhausted: bool = False
    window_start: Optional[datetime] = None
    window_end: Optional[datetime] = None
    next_reset_at: Optional[datetime] = None
    timezone: str = "Asia/Shanghai"


def _reject_bool_int(v: Any, field_label: str) -> Any:
    if v is None:
        return None
    if isinstance(v, bool):
        raise ValueError(f"{field_label} 不能为布尔值")
    return v


class PlaybookCreate(BaseModel):
    code: str = Field(min_length=1, max_length=100)
    name: str = Field(min_length=1, max_length=200)
    description: str = Field(default="")
    group_id: Optional[int] = None
    bot_identifier: Optional[str] = Field(default=None, max_length=120)
    trigger_type: Literal["manual", "interval", "cron", "date"] = "manual"
    trigger_config: str | dict[str, Any] = Field(default="{}")
    daily_window_start: Optional[str] = None
    daily_window_end: Optional[str] = None
    quota_period: Literal["none", "daily", "weekly"] = "none"
    quota_max_runs: Optional[int] = Field(default=None, ge=1, le=10000)
    quota_reset_time: str = Field(default="00:00")
    quota_week_start_day: int = Field(default=1, ge=1, le=7)
    is_active: bool = True
    exclusive_lock: bool = True
    max_lock_ttl_seconds: int = Field(default=600, ge=30, le=86400)
    cancel_queued_conflict_tasks: bool = False
    normalize_dot_prefix: bool = True
    human_verify_keywords: list[str] = Field(default_factory=lambda: ["自证", "验证码", "举报机器人"])
    vars: dict[str, Any] = Field(default_factory=dict)
    roles: dict[str, PlaybookRoleConfig] = Field(default_factory=dict)
    steps: list[PlaybookStepSchema] = Field(default_factory=list)
    on_failure_steps: list[PlaybookStepSchema] = Field(default_factory=list)

    @field_validator("code")
    @classmethod
    def check_code_not_blank(cls, v: str) -> str:
        cleaned = v.strip()
        if not cleaned:
            raise ValueError("剧本 code 不能为空白字符串")
        return cleaned

    @field_validator("daily_window_start", "daily_window_end")
    @classmethod
    def check_hhmm(cls, v: Optional[str]) -> Optional[str]:
        return _validate_hhmm(v)

    @field_validator("quota_reset_time")
    @classmethod
    def check_quota_reset_time(cls, v: Optional[str]) -> str:
        validated = _validate_hhmm(v)
        return validated or "00:00"

    @field_validator("quota_max_runs", mode="before")
    @classmethod
    def check_quota_max_runs_not_bool(cls, v: Any) -> Any:
        return _reject_bool_int(v, "quota_max_runs")

    @field_validator("quota_week_start_day", mode="before")
    @classmethod
    def check_quota_week_start_day_not_bool(cls, v: Any) -> Any:
        return _reject_bool_int(v, "quota_week_start_day")

    @model_validator(mode="after")
    def validate_quota_fields(self) -> "PlaybookCreate":
        if self.quota_period in ("daily", "weekly") and self.quota_max_runs is None:
            raise ValueError("启用按日或按周周期配额时必须填写周期最大执行次数")
        return self


class PlaybookUpdate(BaseModel):
    code: Optional[str] = Field(default=None, min_length=1, max_length=100)
    name: Optional[str] = Field(default=None, min_length=1, max_length=200)
    description: Optional[str] = None
    group_id: Optional[int] = None
    bot_identifier: Optional[str] = Field(default=None, max_length=120)
    trigger_type: Optional[Literal["manual", "interval", "cron", "date"]] = None
    trigger_config: Optional[str | dict[str, Any]] = None
    daily_window_start: Optional[str] = None
    daily_window_end: Optional[str] = None
    quota_period: Optional[Literal["none", "daily", "weekly"]] = None
    quota_max_runs: Optional[int] = Field(default=None, ge=1, le=10000)
    quota_reset_time: Optional[str] = None
    quota_week_start_day: Optional[int] = Field(default=None, ge=1, le=7)
    is_active: Optional[bool] = None
    exclusive_lock: Optional[bool] = None
    max_lock_ttl_seconds: Optional[int] = Field(default=None, ge=30, le=86400)
    cancel_queued_conflict_tasks: Optional[bool] = None
    normalize_dot_prefix: Optional[bool] = None
    human_verify_keywords: Optional[list[str]] = None
    vars: Optional[dict[str, Any]] = None
    roles: Optional[dict[str, PlaybookRoleConfig]] = None
    steps: Optional[list[PlaybookStepSchema]] = None
    on_failure_steps: Optional[list[PlaybookStepSchema]] = None

    @field_validator("code")
    @classmethod
    def check_code_not_blank(cls, v: Optional[str]) -> Optional[str]:
        if v is None:
            return None
        cleaned = v.strip()
        if not cleaned:
            raise ValueError("剧本 code 不能为空白字符串")
        return cleaned

    @field_validator("daily_window_start", "daily_window_end")
    @classmethod
    def check_hhmm(cls, v: Optional[str]) -> Optional[str]:
        return _validate_hhmm(v)

    @field_validator("quota_reset_time")
    @classmethod
    def check_quota_reset_time(cls, v: Optional[str]) -> Optional[str]:
        if v is None:
            return None
        validated = _validate_hhmm(v)
        return validated or "00:00"

    @field_validator("quota_max_runs", mode="before")
    @classmethod
    def check_quota_max_runs_not_bool(cls, v: Any) -> Any:
        return _reject_bool_int(v, "quota_max_runs")

    @field_validator("quota_week_start_day", mode="before")
    @classmethod
    def check_quota_week_start_day_not_bool(cls, v: Any) -> Any:
        return _reject_bool_int(v, "quota_week_start_day")


class PlaybookOut(BaseModel):
    id: int
    code: str
    name: str
    description: str = ""
    group_id: Optional[int] = None
    group_name: Optional[str] = None
    bot_identifier: Optional[str] = None
    trigger_type: str
    trigger_config: str
    daily_window_start: Optional[str] = None
    daily_window_end: Optional[str] = None
    quota_period: str = "none"
    quota_max_runs: Optional[int] = None
    quota_reset_time: str = "00:00"
    quota_week_start_day: int = 1
    quota_status: Optional[PlaybookQuotaStatus] = None
    next_run_at: Optional[datetime] = None
    active_run_id: Optional[int] = None
    last_run_status: Optional[str] = None
    last_schedule_status: Optional[str] = None
    last_schedule_message: Optional[str] = None
    last_schedule_checked_at: Optional[datetime] = None
    app_timezone: Optional[str] = None
    is_active: bool
    exclusive_lock: bool
    max_lock_ttl_seconds: int
    cancel_queued_conflict_tasks: bool
    normalize_dot_prefix: bool
    human_verify_keywords: list[str] = Field(default_factory=list)
    vars: dict[str, Any] = Field(default_factory=dict)
    roles: dict[str, Any] = Field(default_factory=dict)
    steps: list[dict[str, Any]] = Field(default_factory=list)
    on_failure_steps: list[dict[str, Any]] = Field(default_factory=list)
    capacity_check: Optional[PlaybookCapacityCheck] = None
    last_run_at: Optional[datetime] = None
    created_at: Optional[datetime] = None
    updated_at: Optional[datetime] = None


class PlaybookListResponse(BaseModel):
    items: list[PlaybookOut]
    total: int
    app_timezone: str = "Asia/Shanghai"


class PlaybookRunStepOut(BaseModel):
    id: int
    run_id: int
    step_index: int
    step_id: str
    step_type: str
    phase: str
    role_name: Optional[str] = None
    account_id: Optional[int] = None
    account_name: Optional[str] = None
    rendered_command: Optional[str] = None
    telegram_message_id: Optional[int] = None
    bot_reply_text: Optional[str] = None
    bot_reply_msg_id: Optional[int] = None
    extracted_vars: dict[str, Any] = Field(default_factory=dict)
    status: str
    error_message: Optional[str] = None
    duration_ms: Optional[float] = None
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None


class PlaybookRunOut(BaseModel):
    id: int
    playbook_id: Optional[int] = None
    playbook_name: Optional[str] = None
    playbook_code: Optional[str] = None
    status: str
    trigger_source: str = "manual"
    ignore_quota_check: bool = False
    current_step_index: int
    resolved_roles: dict[str, list[int]] = Field(default_factory=dict)
    context_vars: dict[str, Any] = Field(default_factory=dict)
    error_message: Optional[str] = None
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    heartbeat_at: Optional[datetime] = None
    created_at: Optional[datetime] = None


class PlaybookRunDetailOut(PlaybookRunOut):
    steps: list[PlaybookRunStepOut] = Field(default_factory=list)


class PlaybookRunListResponse(BaseModel):
    items: list[PlaybookRunOut]
    total: int


class PlaybookStatsOut(BaseModel):
    total_playbooks: int = 0
    active_playbooks: int = 0
    scheduled_playbooks: int = 0
    active_scheduled_playbooks: int = 0
    quota_enabled_playbooks: int = 0
    quota_exhausted_playbooks: int = 0
    running_runs: int = 0
    today_completed_runs: int = 0
    today_failed_runs: int = 0
    today_total_runs: int = 0
    recent_runs: list[PlaybookRunOut] = Field(default_factory=list)
    app_timezone: str = "Asia/Shanghai"


class PlaybookRunNowRequest(BaseModel):
    vars: Optional[dict[str, Any]] = None
    ignore_rate_limit_check: bool = False
    ignore_quota_check: bool = False


class TestRegexRequest(BaseModel):
    sample_text: str = Field(default="", max_length=4000)
    extract_vars: dict[str, str] = Field(default_factory=dict)
    required_vars: list[str] = Field(default_factory=list)
    success_keywords: list[str] = Field(default_factory=list)
    failure_keywords: list[str] = Field(default_factory=list)
    human_verify_keywords: list[str] = Field(default_factory=lambda: ["自证", "验证码", "举报机器人"])


class TestRegexResponse(BaseModel):
    matched_status: str
    extracted_vars: dict[str, str] = Field(default_factory=dict)
    missing_required_vars: list[str] = Field(default_factory=list)
    matched_keywords: list[str] = Field(default_factory=list)
    errors: list[str] = Field(default_factory=list)
