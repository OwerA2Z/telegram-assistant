from typing import Any, Literal, Optional

from pydantic import BaseModel, ConfigDict, Field, field_validator

from app.schemas.output_template import OutputTemplateMountPointLiteral
from app.schemas.playbook import PlaybookRoleConfig, PlaybookStepSchema
from app.schemas.task import AccountSelectorSchema, TaskMessageItem, _validate_hhmm


class CommandSetDefaults(BaseModel):
    group_id: Optional[int] = None
    group_name: Optional[str] = None
    bot_identifier: Optional[str] = None
    normalize_dot_prefix: Optional[bool] = None
    human_verify_keywords: Optional[list[str]] = None


class CommandSetTaskItem(BaseModel):
    id: Optional[int] = None
    legacy_task_id: Optional[int] = None
    legacy_source_fingerprint: Optional[str] = None
    code: str = Field(min_length=1, max_length=100)
    name: str = Field(min_length=1, max_length=200)
    group_id: Optional[int] = None
    group_name: Optional[str] = None
    account_id: Optional[int] = None
    account_selector: Optional[AccountSelectorSchema] = None
    trigger_type: Literal["interval", "cron", "date"] = "interval"
    trigger_config: Optional[dict[str, Any] | str] = None
    daily_window_start: Optional[str] = None
    daily_window_end: Optional[str] = None
    stagger_min_seconds: float = Field(default=0.0, ge=0)
    stagger_max_seconds: float = Field(default=0.0, ge=0)
    conflict_policy: Literal["block_when_busy", "ignore_busy"] = "block_when_busy"
    skip_duplicate_enqueue: bool = True
    send_strategy: Literal["fixed", "all", "random", "round_robin"] = "all"
    random_delay_min: float = Field(default=0.0, ge=0)
    random_delay_max: float = Field(default=0.0, ge=0)
    max_retries: int = Field(default=3, ge=0)
    capture_reply: bool = False
    bot_identifier: Optional[str] = None
    pause_keywords: Optional[str] = None
    normalize_dot_prefix: Optional[bool] = None
    status: Optional[Literal["active", "paused", "completed", "failed"]] = None
    is_active: bool = True
    message_content: str = ""
    messages: list[TaskMessageItem] = Field(default_factory=list)

    @field_validator("code")
    @classmethod
    def check_code_not_blank(cls, v: str) -> str:
        cleaned = v.strip()
        if not cleaned:
            raise ValueError("code 不能为空白字符串")
        return cleaned

    @field_validator("daily_window_start", "daily_window_end")
    @classmethod
    def check_hhmm(cls, v: Optional[str]) -> Optional[str]:
        return _validate_hhmm(v)


class CommandSetOutputTemplateMount(BaseModel):
    template_code: str = Field(min_length=1, max_length=100)
    mount_point: OutputTemplateMountPointLiteral
    enabled: bool = True

    @field_validator("template_code")
    @classmethod
    def check_template_code_not_blank(cls, v: str) -> str:
        cleaned = v.strip()
        if not cleaned:
            raise ValueError("template_code 不能为空白字符串")
        return cleaned


class CommandSetPlaybookItem(BaseModel):
    code: str = Field(min_length=1, max_length=100)
    name: str = Field(min_length=1, max_length=200)
    description: str = ""
    group_id: Optional[int] = None
    group_name: Optional[str] = None
    bot_identifier: Optional[str] = None
    trigger_type: Literal["manual", "interval", "cron", "date"] = "manual"
    trigger_config: dict[str, Any] | str = Field(default_factory=dict)
    daily_window_start: Optional[str] = None
    daily_window_end: Optional[str] = None
    schedule_run_count: Optional[int] = Field(default=None, ge=1, le=50)
    schedule_run_interval_seconds: Optional[int] = Field(default=None, ge=5, le=86400)
    schedule_continue_on_error: Optional[bool] = None
    quota_period: Literal["none", "daily", "weekly"] = "none"
    quota_max_runs: Optional[int] = Field(default=None, ge=1, le=10000)
    quota_reset_time: str = "00:00"
    quota_week_start_day: int = Field(default=1, ge=1, le=7)
    is_active: bool = True
    exclusive_lock: bool = True
    max_lock_ttl_seconds: int = Field(default=600, ge=30, le=86400)
    cancel_queued_conflict_tasks: bool = False
    normalize_dot_prefix: Optional[bool] = None
    human_verify_keywords: Optional[list[str]] = None
    vars: dict[str, Any] = Field(default_factory=dict)
    roles: dict[str, PlaybookRoleConfig] = Field(default_factory=dict)
    steps: list[PlaybookStepSchema] = Field(default_factory=list)
    on_failure_steps: list[PlaybookStepSchema] = Field(default_factory=list)
    # Optional=None：旧版 JSON 省略该字段更新已有剧本时保留原挂载；显式传 [] 时才清空挂载
    output_template_mounts: Optional[list[CommandSetOutputTemplateMount]] = None

    @field_validator("code")
    @classmethod
    def check_code_not_blank(cls, v: str) -> str:
        cleaned = v.strip()
        if not cleaned:
            raise ValueError("code 不能为空白字符串")
        return cleaned

    @field_validator("daily_window_start", "daily_window_end")
    @classmethod
    def check_hhmm(cls, v: Optional[str]) -> Optional[str]:
        return _validate_hhmm(v)

    @field_validator("schedule_run_count", mode="before")
    @classmethod
    def check_schedule_run_count(cls, v: Any) -> Optional[int]:
        if v is None:
            return None
        if type(v) is not int:
            raise ValueError("schedule_run_count 必须为整数（严禁布尔值、浮点数或数字字符串）")
        if v < 1 or v > 50:
            raise ValueError("schedule_run_count 必须在 1..50 之间")
        return v

    @field_validator("schedule_run_interval_seconds", mode="before")
    @classmethod
    def check_schedule_run_interval_seconds(cls, v: Any) -> Optional[int]:
        if v is None:
            return None
        if type(v) is not int:
            raise ValueError(
                "schedule_run_interval_seconds 必须为整数（严禁布尔值、浮点数或数字字符串）"
            )
        if v < 5 or v > 86400:
            raise ValueError("schedule_run_interval_seconds 必须在 5..86400 之间")
        return v

    @field_validator("schedule_continue_on_error", mode="before")
    @classmethod
    def check_schedule_continue_on_error(cls, v: Any) -> Optional[bool]:
        if v is None:
            return None
        if type(v) is not bool:
            raise ValueError("schedule_continue_on_error 必须为布尔值")
        return v

    @field_validator("quota_reset_time")
    @classmethod
    def check_quota_reset_time(cls, v: Optional[str]) -> str:
        validated = _validate_hhmm(v)
        return validated or "00:00"


class CommandSetBundleV1(BaseModel):
    # CR-05：严格拒绝 {bundle, dry_run} 包装体，必须以 schema_version 为根键
    model_config = ConfigDict(extra="forbid")

    schema_version: Literal["1.0"]
    pack_name: str = Field(default="command-set", max_length=200)
    defaults: CommandSetDefaults = Field(default_factory=CommandSetDefaults)
    tasks: list[CommandSetTaskItem] = Field(default_factory=list)
    playbooks: list[CommandSetPlaybookItem] = Field(default_factory=list)


CommandSetConflictMode = Literal["preserve", "skip", "overwrite"]


class CommandSetDiffItem(BaseModel):
    resource_type: Literal["task", "playbook"]
    code: str
    name: str
    action: Literal["create", "update", "skip"]
    id: Optional[int] = None
    preserved_fields: list[str] = Field(default_factory=list)


class CommandSetImportResult(BaseModel):
    dry_run: bool
    conflict_mode: CommandSetConflictMode = "preserve"
    pack_name: str
    tasks_created: int = 0
    tasks_updated: int = 0
    tasks_skipped: int = 0
    playbooks_created: int = 0
    playbooks_updated: int = 0
    playbooks_skipped: int = 0
    items: list[CommandSetDiffItem] = Field(default_factory=list)
    warnings: list[str] = Field(default_factory=list)
