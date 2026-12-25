from datetime import datetime
from typing import Literal, Optional

from pydantic import BaseModel, Field, StrictInt, field_validator, model_validator


def _ensure_strict_positive_int(value, *, field_name: str, allow_none: bool = False):
    if value is None:
        if allow_none:
            return None
        raise ValueError(f"{field_name} 不能为空")
    if type(value) is not int:
        raise ValueError(f"{field_name} 必须为正整数")
    if value <= 0:
        raise ValueError(f"{field_name} 必须大于 0")
    return value


def _ensure_strict_int_range(
    value,
    *,
    field_name: str,
    min_value: int,
    max_value: int,
    allow_none: bool = False,
):
    if value is None:
        if allow_none:
            return None
        raise ValueError(f"{field_name} 不能为空")
    if type(value) is not int:
        raise ValueError(f"{field_name} 必须为整数")
    if value < min_value or value > max_value:
        raise ValueError(f"{field_name} 须在 {min_value}~{max_value} 范围内")
    return value


class TranscriptCaptureRuleCreate(BaseModel):
    name: str = Field(..., min_length=1, max_length=120)
    account_id: StrictInt
    group_id: StrictInt
    bot_identifier: Optional[str] = Field(default=None, max_length=255)
    keywords_text: Optional[str] = Field(default=None, max_length=4000)
    context_before_count: StrictInt = Field(default=10, ge=0, le=50)
    context_after_seconds: StrictInt = Field(default=600, ge=60, le=3600)
    interval_seconds: StrictInt = Field(default=60, ge=30, le=86400)
    retention_days: StrictInt = Field(default=30, ge=0, le=3650)
    is_active: bool = True

    @field_validator("name")
    @classmethod
    def _validate_name(cls, v: str) -> str:
        cleaned = (v or "").strip()
        if not cleaned:
            raise ValueError("规则名称不能为空")
        return cleaned

    @field_validator("account_id", mode="before")
    @classmethod
    def _validate_account_id(cls, v):
        return _ensure_strict_positive_int(v, field_name="account_id")

    @field_validator("group_id", mode="before")
    @classmethod
    def _validate_group_id(cls, v):
        return _ensure_strict_positive_int(v, field_name="group_id")

    @field_validator("context_before_count", mode="before")
    @classmethod
    def _validate_context_before(cls, v):
        return _ensure_strict_int_range(
            v, field_name="context_before_count", min_value=0, max_value=50
        )

    @field_validator("context_after_seconds", mode="before")
    @classmethod
    def _validate_context_after(cls, v):
        return _ensure_strict_int_range(
            v, field_name="context_after_seconds", min_value=60, max_value=3600
        )

    @field_validator("interval_seconds", mode="before")
    @classmethod
    def _validate_interval(cls, v):
        return _ensure_strict_int_range(
            v, field_name="interval_seconds", min_value=30, max_value=86400
        )

    @field_validator("retention_days", mode="before")
    @classmethod
    def _validate_retention(cls, v):
        return _ensure_strict_int_range(
            v, field_name="retention_days", min_value=0, max_value=3650
        )

    @field_validator("bot_identifier", "keywords_text")
    @classmethod
    def _normalize_optional_text(cls, v: Optional[str]) -> Optional[str]:
        if v is None:
            return None
        cleaned = v.strip()
        return cleaned or None


class TranscriptCaptureRuleUpdate(BaseModel):
    name: Optional[str] = Field(default=None, min_length=1, max_length=120)
    account_id: Optional[StrictInt] = None
    group_id: Optional[StrictInt] = None
    bot_identifier: Optional[str] = Field(default=None, max_length=255)
    keywords_text: Optional[str] = Field(default=None, max_length=4000)
    context_before_count: Optional[StrictInt] = Field(default=None, ge=0, le=50)
    context_after_seconds: Optional[StrictInt] = Field(default=None, ge=60, le=3600)
    interval_seconds: Optional[StrictInt] = Field(default=None, ge=30, le=86400)
    retention_days: Optional[StrictInt] = Field(default=None, ge=0, le=3650)
    is_active: Optional[bool] = None

    @field_validator("name")
    @classmethod
    def _validate_name(cls, v: Optional[str]) -> Optional[str]:
        if v is None:
            return None
        cleaned = v.strip()
        if not cleaned:
            raise ValueError("规则名称不能为空")
        return cleaned

    @field_validator("account_id", mode="before")
    @classmethod
    def _validate_account_id(cls, v):
        return _ensure_strict_positive_int(v, field_name="account_id", allow_none=True)

    @field_validator("group_id", mode="before")
    @classmethod
    def _validate_group_id(cls, v):
        return _ensure_strict_positive_int(v, field_name="group_id", allow_none=True)

    @field_validator("context_before_count", mode="before")
    @classmethod
    def _validate_context_before(cls, v):
        return _ensure_strict_int_range(
            v,
            field_name="context_before_count",
            min_value=0,
            max_value=50,
            allow_none=True,
        )

    @field_validator("context_after_seconds", mode="before")
    @classmethod
    def _validate_context_after(cls, v):
        return _ensure_strict_int_range(
            v,
            field_name="context_after_seconds",
            min_value=60,
            max_value=3600,
            allow_none=True,
        )

    @field_validator("interval_seconds", mode="before")
    @classmethod
    def _validate_interval(cls, v):
        return _ensure_strict_int_range(
            v,
            field_name="interval_seconds",
            min_value=30,
            max_value=86400,
            allow_none=True,
        )

    @field_validator("retention_days", mode="before")
    @classmethod
    def _validate_retention(cls, v):
        return _ensure_strict_int_range(
            v,
            field_name="retention_days",
            min_value=0,
            max_value=3650,
            allow_none=True,
        )

    @field_validator("bot_identifier", "keywords_text")
    @classmethod
    def _normalize_optional_text(cls, v: Optional[str]) -> Optional[str]:
        if v is None:
            return None
        cleaned = v.strip()
        return cleaned or None


class TranscriptBackfillRequest(BaseModel):
    mode: Literal["hours", "count"] = "hours"
    hours: Optional[StrictInt] = Field(default=None, ge=1, le=168)
    limit: Optional[StrictInt] = Field(default=None, ge=10, le=2000)

    @field_validator("hours", mode="before")
    @classmethod
    def _validate_hours(cls, v):
        return _ensure_strict_int_range(
            v, field_name="hours", min_value=1, max_value=168, allow_none=True
        )

    @field_validator("limit", mode="before")
    @classmethod
    def _validate_limit(cls, v):
        return _ensure_strict_int_range(
            v, field_name="limit", min_value=10, max_value=2000, allow_none=True
        )

    @model_validator(mode="after")
    def _validate_mode_params(self):
        if self.mode == "hours":
            if self.hours is None:
                self.hours = 24
        elif self.mode == "count":
            if self.limit is None:
                self.limit = 200
        return self


class TranscriptClearRequest(BaseModel):
    rule_id: Optional[StrictInt] = None
    keyword: Optional[str] = Field(default=None, max_length=200)
    bot_only: Optional[bool] = None
    start_time: Optional[datetime] = None
    end_time: Optional[datetime] = None
    confirm_all: bool = False

    @field_validator("rule_id", mode="before")
    @classmethod
    def _validate_rule_id(cls, v):
        return _ensure_strict_positive_int(v, field_name="rule_id", allow_none=True)

    @model_validator(mode="after")
    def _validate_scope(self):
        if self.rule_id is None and not self.confirm_all:
            raise ValueError("未指定 rule_id 时必须显式传入 confirm_all=true")
        return self


class TranscriptCaptureRuleOut(BaseModel):
    id: int
    name: str
    account_id: Optional[int] = None
    account_name: Optional[str] = None
    account_is_active: Optional[bool] = None
    account_risk_paused: Optional[bool] = None
    group_id: Optional[int] = None
    group_name: Optional[str] = None
    group_name_snapshot: Optional[str] = None
    group_is_active: Optional[bool] = None
    bot_identifier: Optional[str] = None
    keywords_text: Optional[str] = None
    context_before_count: int
    context_after_seconds: int
    interval_seconds: int
    retention_days: int
    is_active: bool
    last_message_id: Optional[int] = None
    window_active_until: Optional[datetime] = None
    cooldown_until: Optional[datetime] = None
    last_run_at: Optional[datetime] = None
    last_success_at: Optional[datetime] = None
    last_status: str
    last_error: Optional[str] = None
    total_captured: int
    message_count: int = 0
    created_at: Optional[datetime] = None
    updated_at: Optional[datetime] = None


class TranscriptCaptureRuleListResponse(BaseModel):
    items: list[TranscriptCaptureRuleOut]
    total: int
    app_timezone: str


class TranscriptMessageOut(BaseModel):
    id: int
    rule_id: int
    rule_name: Optional[str] = None
    group_id: Optional[int] = None
    chat_id: Optional[int] = None
    telegram_message_id: int
    topic_id: Optional[int] = None
    reply_to_msg_id: Optional[int] = None
    reply_to_top_id: Optional[int] = None
    reply_preview: Optional[str] = None
    reply_sender_name: Optional[str] = None
    sender_id: Optional[int] = None
    sender_username: Optional[str] = None
    sender_name: Optional[str] = None
    is_bot_message: bool
    text_content: str
    media_type: Optional[str] = None
    match_reason: str
    message_date: datetime
    edit_date: Optional[datetime] = None
    created_at: Optional[datetime] = None


class TranscriptMessageListResponse(BaseModel):
    items: list[TranscriptMessageOut]
    total: int
    app_timezone: str


class TranscriptCaptureRunResult(BaseModel):
    rule_id: int
    mode: str
    status: str
    message: str
    fetched_count: int = 0
    matched_count: int = 0
    inserted_count: int = 0
    updated_count: int = 0
    last_message_id: Optional[int] = None
    partial: bool = False
    truncated: bool = False
    flood_wait_seconds: Optional[int] = None
    cooldown_until: Optional[datetime] = None
