from typing import Annotated, Literal, Optional

from pydantic import BaseModel, Field, field_validator

LogStatusLiteral = Literal["success", "failed", "pending"]
DiagnoseModeLiteral = Literal["selected_ids", "filter_failed", "filter_all", "filter_status"]
DiagnoseStatusLiteral = Literal["ok", "disabled", "degraded"]
DegradedCodeLiteral = Literal[
    "ai_disabled",
    "invalid_config",
    "timeout",
    "network_error",
    "upstream_http_error",
    "workflow_failed",
    "invalid_json_output",
]
ConfidenceLiteral = Literal["high", "medium", "low"]
PriorityLiteral = Literal["P0", "P1", "P2"]


class AiStatusOut(BaseModel):
    enabled: bool
    configured: bool
    provider: Literal["dify"] = "dify"
    timeout_seconds: int
    max_logs: int
    max_chars: int


class LogDiagnoseRequest(BaseModel):
    log_ids: Optional[list[Annotated[int, Field(ge=1)]]] = Field(
        default=None, min_length=1, max_length=100
    )
    status: Optional[LogStatusLiteral] = None
    task_id: Optional[int] = Field(default=None, ge=1)
    account_id: Optional[int] = Field(default=None, ge=1)
    playbook_run_id: Optional[int] = Field(default=None, ge=1)
    include_context_logs: bool = False
    user_question: Optional[str] = Field(default=None, max_length=300)

    @field_validator("status", mode="before")
    @classmethod
    def _normalize_status(cls, value):
        if isinstance(value, str):
            cleaned = value.strip().lower()
            return cleaned or None
        return value

    @field_validator("user_question", mode="before")
    @classmethod
    def _normalize_user_question(cls, value):
        if isinstance(value, str):
            cleaned = value.strip()
            return cleaned or None
        return value


class LogDiagnoseInputStats(BaseModel):
    mode: DiagnoseModeLiteral
    requested_count: int
    included_count: int
    failed_count: int
    char_count: int
    max_logs: int
    max_chars: int
    truncated: bool = False
    truncation_reason: Optional[str] = None


class RootCauseCategory(BaseModel):
    category: str
    label: str
    confidence: ConfidenceLiteral = "medium"
    evidence_log_ids: list[int] = Field(default_factory=list)
    explanation: str = ""


class SuspectedTrigger(BaseModel):
    target: str
    check_item: str
    evidence_log_ids: list[int] = Field(default_factory=list)


class ActionableSuggestion(BaseModel):
    priority: PriorityLiteral = "P1"
    action: str
    expected_effect: str = ""


class LogDiagnosisResult(BaseModel):
    summary: str
    root_cause_categories: list[RootCauseCategory] = Field(default_factory=list)
    suspected_triggers: list[SuspectedTrigger] = Field(default_factory=list)
    actionable_suggestions: list[ActionableSuggestion] = Field(default_factory=list)
    uncertainties: list[str] = Field(default_factory=list)


class LogDiagnoseResponseData(BaseModel):
    status: DiagnoseStatusLiteral
    degraded_code: Optional[DegradedCodeLiteral] = None
    degraded_message: Optional[str] = None
    elapsed_ms: int = 0
    workflow_run_id: Optional[str] = None
    input_stats: Optional[LogDiagnoseInputStats] = None
    result: Optional[LogDiagnosisResult] = None
    raw_output_preview: Optional[str] = None
