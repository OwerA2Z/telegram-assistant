from datetime import datetime
from typing import Any, Literal, Optional

from pydantic import BaseModel, Field, field_validator, model_validator

from app.schemas.task import AccountSelectorSchema, _validate_hhmm


class PlaybookRoleConfig(BaseModel):
    selector: AccountSelectorSchema
    min_count: int = Field(default=1, ge=1)


class WaitReplyConfig(BaseModel):
    timeout_seconds: float = Field(default=15.0, gt=0, le=300)
    poll_interval_seconds: float = Field(default=1.0, ge=0.1, le=30)
    extract_vars: dict[str, str] = Field(default_factory=dict)
    required_vars: list[str] = Field(default_factory=list)
    success_keywords: list[str] = Field(default_factory=list)
    failure_keywords: list[str] = Field(default_factory=list)
    human_verify_keywords: Optional[list[str]] = None
    match_contains: Optional[str] = None


class PlaybookStepSchema(BaseModel):
    id: str = Field(min_length=1, max_length=100)
    type: Literal["send_command", "wait"]
    # send_command fields
    target_role: Optional[str] = None
    execution_mode: Literal["single", "sequential"] = "single"
    command: Optional[str] = None
    delay_between_members: Optional[list[float]] = None
    wait_reply: Optional[WaitReplyConfig] = None
    min_success: Optional[int] = Field(default=None, ge=1)
    on_error: Literal["abort", "continue"] = "abort"
    # wait fields
    mode: Literal["fixed", "bot_keyword_or_timeout"] = "fixed"
    duration_seconds: float = Field(default=5.0, ge=0, le=86400)
    observer_role: Optional[str] = None
    poll_interval_seconds: float = Field(default=15.0, ge=0.1, le=300)
    keywords: list[str] = Field(default_factory=list)

    @model_validator(mode="after")
    def validate_step_fields(self) -> "PlaybookStepSchema":
        if self.type == "send_command":
            if not self.target_role:
                raise ValueError(f"步骤 {self.id}: send_command 必须指定 target_role")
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
    last_run_at: Optional[datetime] = None
    created_at: Optional[datetime] = None
    updated_at: Optional[datetime] = None


class PlaybookListResponse(BaseModel):
    items: list[PlaybookOut]
    total: int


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


class PlaybookRunNowRequest(BaseModel):
    vars: Optional[dict[str, Any]] = None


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
