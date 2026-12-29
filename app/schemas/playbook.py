from datetime import datetime
import math
import re
from typing import Any, Literal, Optional

from pydantic import BaseModel, Field, StrictInt, field_validator, model_serializer, model_validator

from app.schemas.task import _validate_hhmm
from app.services.constraint_solver import (
    MAX_CONSTRAINT_RULES,
    MAX_PERMUTATION_SLOTS,
    MIN_PERMUTATION_SLOTS,
    RELATION_OPS,
    SINGLE_SLOT_OPS,
    SLOT_OPS,
)
from app.services.regex_matcher import RegexValidationError, validate_regex_pattern

DEFAULT_PRE_SEND_DELAY_SECONDS = 1.5
DEFAULT_RETRY_DELAY_UNIT = "minutes"
DEFAULT_RETRY_DELAY_BUFFER_SECONDS = 30.0
DEFAULT_RETRY_DEFAULT_DELAY_SECONDS = 150.0
DEFAULT_RETRY_MAX_DELAY_SECONDS = 600.0

STEP_TOP_LEVEL_MISPLACED_RETRY_KEYS = frozenset(
    {
        "retry_keywords",
        "retry_delay_regex",
        "retry_delay_unit",
        "retry_delay_buffer_seconds",
        "retry_default_delay_seconds",
        "retry_max_delay_seconds",
        "max_retry_attempts",
    }
)
STEP_TOP_LEVEL_MISPLACED_QUOTA_KEYS = frozenset(
    {
        "quota_exhausted_keywords",
        "quota_exhausted_regex",
        "quota_exhausted_scope",
    }
)
WAIT_REPLY_MISPLACED_PRE_SEND_KEYS = frozenset(
    {"pre_send_command", "pre_send_delay_seconds"}
)
ASSIGN_TARGETS_EXCLUSIVE_KEYS = frozenset(
    {
        "target_extract_regex",
        "expected_targets_min",
        "account_attr_key",
        "allow_multi_attr",
        "unconfigured_policy",
        "counter_map",
        "overflow_policy",
        "output_var",
    }
)
BIND_GROUP_EXCLUSIVE_KEYS = frozenset(
    {
        "extract_regex",
        "match_mode",
        "output_group",
        "min_matched",
        "max_matched",
        "fallback_policy",
    }
)
SOLVE_PERMUTATION_EXCLUSIVE_KEYS = frozenset(
    {
        "slots",
        "entities",
        "query_entity",
        "constraint_rules",
        "tie_breaker",
        "on_unsatisfiable",
        "entity_costs",
        "exclude_slots_var",
    }
)
ASSIGN_OUTPUT_VAR_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,59}$")
MAX_COUNTER_MAP_ENTRIES = 50


def _validate_strict_int(
    v: Any, *, field_name: str, min_val: int, max_val: int
) -> Optional[int]:
    if v is None:
        return None
    if type(v) is not int:
        raise ValueError(f"{field_name} 必须为整数（严禁布尔值、浮点数或数字字符串）")
    if v < min_val or v > max_val:
        raise ValueError(f"{field_name} 必须在 {min_val}..{max_val} 之间")
    return v


def _validate_strict_finite_number(
    v: Any, *, field_name: str, min_val: float, max_val: float
) -> Optional[float]:
    if v is None:
        return None
    if type(v) not in (int, float):
        raise ValueError(f"{field_name} 必须为有限数字（严禁布尔值或数字字符串）")
    fv = float(v)
    if not math.isfinite(fv):
        raise ValueError(f"{field_name} 必须为有限数字（禁止 NaN/Inf）")
    if fv < min_val or fv > max_val:
        raise ValueError(f"{field_name} 必须在 {min_val}..{max_val} 之间")
    return fv


def _validate_strict_str_list(v: Any, *, field_name: str) -> list[str]:
    if v is None:
        return []
    if not isinstance(v, list):
        raise ValueError(f"{field_name} 必须为字符串列表")
    for item in v:
        if type(item) is not str:
            raise ValueError(f"{field_name} 中的每一项必须为字符串")
    return v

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


OutputTemplateMountPointLiteral = Literal[
    "before_first_send", "before_steps", "after_steps"
]


class PlaybookOutputTemplateMountSchema(BaseModel):
    template_id: StrictInt = Field(ge=1)
    mount_point: OutputTemplateMountPointLiteral
    enabled: bool = True

    @field_validator("template_id", mode="before")
    @classmethod
    def check_template_id_strict(cls, v: Any) -> int:
        if type(v) is not int or v < 1:
            raise ValueError("template_id 必须为正整数（严禁字符串、浮点数或布尔值）")
        return v


class PlaybookOutputTemplateMountOut(BaseModel):
    template_id: int
    mount_point: str
    enabled: bool = True
    template_code: Optional[str] = None
    template_name: Optional[str] = None
    template_type: Optional[str] = None
    template_active: Optional[bool] = None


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


class PermutationConstraintRuleSchema(BaseModel):
    match_type: Literal["contains", "regex"] = "regex"
    pattern: str = Field(min_length=1, max_length=200)
    op: Literal[
        "at",
        "not_at",
        "in_slots",
        "not_in_slots",
        "relative_offset",
        "before",
        "after",
        "adjacent",
        "not_adjacent",
    ]
    entity: str = Field(min_length=1, max_length=60)
    slots: Optional[list[str]] = None
    ref_entity: Optional[str] = None
    offset: Optional[int] = None

    @field_validator("pattern", "entity", mode="before")
    @classmethod
    def validate_rule_required_str(cls, v: Any, info: Any) -> str:
        if type(v) is not str or not v.strip():
            raise ValueError(f"{info.field_name} 必须为非空字符串")
        return v

    @field_validator("ref_entity", mode="before")
    @classmethod
    def validate_rule_ref_entity(cls, v: Any) -> Optional[str]:
        if v is None:
            return None
        if type(v) is not str or not v.strip():
            raise ValueError("ref_entity 必须为非空字符串")
        return v.strip()

    @field_validator("slots", mode="before")
    @classmethod
    def validate_rule_slots(cls, v: Any) -> Optional[list[str]]:
        if v is None:
            return None
        items = _validate_strict_str_list(v, field_name="slots")
        cleaned = [x.strip() for x in items]
        if any(not x for x in cleaned):
            raise ValueError("constraint_rules.slots 不允许包含空白字符串")
        return cleaned

    @field_validator("offset", mode="before")
    @classmethod
    def validate_rule_offset(cls, v: Any) -> Optional[int]:
        if v is None:
            return None
        if type(v) is not int:
            raise ValueError("offset 必须为整数（严禁布尔值、浮点数或数字字符串）")
        return v

    @model_validator(mode="after")
    def validate_rule_semantics(self) -> "PermutationConstraintRuleSchema":
        if self.match_type == "regex":
            try:
                validate_regex_pattern(self.pattern)
                re.compile(self.pattern)
            except (RegexValidationError, re.error) as exc:
                raise ValueError(f"constraint_rules.pattern 正则无效: {exc}") from exc
        self.entity = self.entity.strip()
        return self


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
    # 可选占用/可重试延迟重试配置（以 None 区分未填与显式填值，严禁静默丢弃）
    retry_keywords: list[str] = Field(default_factory=list)
    retry_delay_regex: Optional[str] = None
    retry_delay_unit: Optional[Literal["minutes", "seconds"]] = None
    retry_delay_buffer_seconds: Optional[float] = None
    retry_default_delay_seconds: Optional[float] = None
    retry_max_delay_seconds: Optional[float] = None
    max_retry_attempts: Optional[int] = None
    # 可选 Bot 次数已满识别与次日零点冷却配置（默认关闭，保持旧剧本 100% 兼容）
    quota_exhausted_keywords: list[str] = Field(default_factory=list)
    quota_exhausted_regex: Optional[str] = None
    quota_exhausted_scope: Optional[Literal["playbook", "account"]] = None

    @model_validator(mode="before")
    @classmethod
    def reject_misplaced_pre_send_keys(cls, data: Any) -> Any:
        if isinstance(data, dict):
            bad = sorted(k for k in WAIT_REPLY_MISPLACED_PRE_SEND_KEYS if k in data)
            if bad:
                raise ValueError(
                    f"wait_reply 中禁止配置步骤级前置唤醒字段 {', '.join(bad)}，请移至 send_command 步骤顶层"
                )
        return data

    @field_validator("quota_exhausted_keywords", mode="before")
    @classmethod
    def validate_quota_exhausted_keywords_raw(cls, v: Any) -> list[str]:
        return _validate_strict_str_list(v, field_name="quota_exhausted_keywords")

    @field_validator("quota_exhausted_regex", mode="before")
    @classmethod
    def validate_quota_exhausted_regex_raw(cls, v: Any) -> Any:
        if v is None:
            return None
        if type(v) is not str:
            raise ValueError("quota_exhausted_regex 必须为字符串")
        return v

    @field_validator("quota_exhausted_scope", mode="before")
    @classmethod
    def validate_quota_exhausted_scope_raw(cls, v: Any) -> Any:
        if v is None:
            return None
        if type(v) is not str or v not in ("playbook", "account"):
            raise ValueError("quota_exhausted_scope 必须为 'playbook' 或 'account'")
        return v

    @field_validator("retry_keywords", mode="before")
    @classmethod
    def validate_retry_keywords_raw(cls, v: Any) -> list[str]:
        return _validate_strict_str_list(v, field_name="retry_keywords")

    @field_validator("retry_delay_regex", mode="before")
    @classmethod
    def validate_retry_delay_regex_raw(cls, v: Any) -> Any:
        if v is None:
            return None
        if type(v) is not str:
            raise ValueError("retry_delay_regex 必须为字符串")
        return v

    @field_validator("max_retry_attempts", mode="before")
    @classmethod
    def validate_max_retry_attempts_raw(cls, v: Any) -> Optional[int]:
        return _validate_strict_int(v, field_name="max_retry_attempts", min_val=0, max_val=10)

    @field_validator("retry_delay_buffer_seconds", mode="before")
    @classmethod
    def validate_retry_buffer_raw(cls, v: Any) -> Optional[float]:
        return _validate_strict_finite_number(
            v, field_name="retry_delay_buffer_seconds", min_val=0.0, max_val=600.0
        )

    @field_validator("retry_default_delay_seconds", mode="before")
    @classmethod
    def validate_retry_default_raw(cls, v: Any) -> Optional[float]:
        return _validate_strict_finite_number(
            v, field_name="retry_default_delay_seconds", min_val=1.0, max_val=3600.0
        )

    @field_validator("retry_max_delay_seconds", mode="before")
    @classmethod
    def validate_retry_max_raw(cls, v: Any) -> Optional[float]:
        return _validate_strict_finite_number(
            v, field_name="retry_max_delay_seconds", min_val=1.0, max_val=3600.0
        )

    @model_validator(mode="after")
    def validate_retry_consistency(self) -> "WaitReplyConfig":
        raw_kws = self.retry_keywords or []
        clean_kws = [k.strip() for k in raw_kws if k.strip()]
        if raw_kws and len(clean_kws) != len(raw_kws):
            raise ValueError("retry_keywords 不允许包含空白字符串")
        attempts = self.max_retry_attempts
        has_delay_fields = any(
            x is not None
            for x in (
                self.retry_delay_regex,
                self.retry_delay_unit,
                self.retry_delay_buffer_seconds,
                self.retry_default_delay_seconds,
                self.retry_max_delay_seconds,
            )
        )
        enabled_by_kws = len(clean_kws) > 0
        enabled_by_attempts = attempts is not None and attempts > 0

        if enabled_by_kws and not enabled_by_attempts:
            raise ValueError("配置 retry_keywords 时必须设置 max_retry_attempts >= 1")
        if enabled_by_attempts and not enabled_by_kws:
            raise ValueError("设置 max_retry_attempts >= 1 时必须至少配置 1 个 retry_keywords")
        if not enabled_by_kws and not enabled_by_attempts and has_delay_fields:
            raise ValueError(
                "未启用占用重试（retry_keywords / max_retry_attempts）时禁止残留 retry_delay_* 参数"
            )

        if self.retry_delay_regex is not None:
            if not self.retry_delay_regex.strip():
                raise ValueError("retry_delay_regex 不能为空白字符串")
            try:
                validate_regex_pattern(self.retry_delay_regex)
            except RegexValidationError as exc:
                raise ValueError(f"retry_delay_regex 无效: {exc}") from exc

        if enabled_by_kws and enabled_by_attempts:
            eff_default = (
                self.retry_default_delay_seconds
                if self.retry_default_delay_seconds is not None
                else DEFAULT_RETRY_DEFAULT_DELAY_SECONDS
            )
            eff_max = (
                self.retry_max_delay_seconds
                if self.retry_max_delay_seconds is not None
                else DEFAULT_RETRY_MAX_DELAY_SECONDS
            )
            if eff_max < eff_default:
                raise ValueError(
                    f"retry_max_delay_seconds({eff_max}) 不能小于 retry_default_delay_seconds({eff_default})"
                )

        raw_q_kws = self.quota_exhausted_keywords or []
        clean_q_kws = [k.strip() for k in raw_q_kws if k.strip()]
        if raw_q_kws and len(clean_q_kws) != len(raw_q_kws):
            raise ValueError("quota_exhausted_keywords 不允许包含空白字符串")
        has_q_regex = False
        if self.quota_exhausted_regex is not None:
            if not self.quota_exhausted_regex.strip():
                raise ValueError("quota_exhausted_regex 不能为空白字符串")
            try:
                validate_regex_pattern(self.quota_exhausted_regex)
            except RegexValidationError as exc:
                raise ValueError(f"quota_exhausted_regex 无效: {exc}") from exc
            has_q_regex = True
        if not clean_q_kws and not has_q_regex and self.quota_exhausted_scope is not None:
            raise ValueError(
                "未配置次数已满关键词或正则（quota_exhausted_keywords / quota_exhausted_regex）时禁止残留 quota_exhausted_scope"
            )
        return self


class PlaybookStepSchema(BaseModel):
    id: str = Field(min_length=1, max_length=100)
    type: Literal[
        "send_command",
        "wait",
        "map_var",
        "loop",
        "assign_targets",
        "bind_group",
        "solve_permutation",
    ]
    when: Optional[StepConditionSchema] = None
    on_error: Literal["abort", "continue"] = "abort"

    # send_command / assign_targets 共享目标池字段（四选一互斥，取消 "all" 保留字）
    target_role: Optional[str] = None
    target_roles: Optional[list[str]] = None
    target_scope: Optional[Literal["all_roles"]] = None
    target_group: Optional[str] = None
    execution_mode: Literal["single", "sequential"] = "single"
    pre_send_command: Optional[str] = None
    pre_send_delay_seconds: Optional[float] = None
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

    # map_var / assign_targets 共享输入变量字段（source_var 跨原语复用，保持 map_var 100% 兼容）
    source_var: Optional[str] = None
    target_var: Optional[str] = None
    rules: list[MapVarRuleSchema] = Field(default_factory=list)
    default_value: Optional[str] = None
    on_unmatched: Literal["use_default", "fail", "skip"] = "use_default"

    # assign_targets 8 个专用字段（默认全部为 None，避免 model_dump 污染旧步骤）
    target_extract_regex: Optional[str] = None
    expected_targets_min: Optional[int] = None
    account_attr_key: Optional[str] = None
    allow_multi_attr: Optional[bool] = None
    unconfigured_policy: Optional[Literal["fallback_neutral", "fail"]] = None
    counter_map: Optional[dict[str, list[str]]] = None
    overflow_policy: Optional[Literal["weakest_first", "round_robin", "fixed_first"]] = None
    output_var: Optional[str] = None

    # bind_group 6 个专用字段（默认全部为 None，非 bind_group 序列化自动剥离）
    extract_regex: Optional[str] = None
    match_mode: Optional[Literal["username_or_name", "username_only"]] = None
    output_group: Optional[str] = None
    min_matched: Optional[int] = None
    max_matched: Optional[int] = None
    fallback_policy: Optional[Literal["fail", "keep_first"]] = None

    # solve_permutation 8 个专用字段（默认全部为 None，非 solve_permutation 序列化自动剥离）
    slots: Optional[list[str]] = None
    entities: Optional[list[str]] = None
    query_entity: Optional[str] = None
    constraint_rules: Optional[list[PermutationConstraintRuleSchema]] = None
    tie_breaker: Optional[Literal["highest_frequency", "first_slot"]] = None
    on_unsatisfiable: Optional[Literal["use_default", "fail"]] = None
    entity_costs: Optional[dict[str, float]] = None
    exclude_slots_var: Optional[str] = None

    # loop fields
    max_iterations: int = Field(default=1, ge=1)
    iterations_var: Optional[str] = None
    index_var: str = Field(default="loop_index", min_length=1, max_length=60)
    start_index: int = Field(default=1, ge=0, le=1000)
    reset_vars: list[str] = Field(default_factory=list)
    reset_windows: list[str] = Field(default_factory=list)
    break_when: Optional[StepConditionSchema] = None
    steps: list["PlaybookStepSchema"] = Field(default_factory=list)

    @model_validator(mode="before")
    @classmethod
    def reject_misplaced_top_level_retry_keys(cls, data: Any) -> Any:
        if isinstance(data, dict):
            sid = str(data.get("id") or "unknown")
            bad = sorted(k for k in STEP_TOP_LEVEL_MISPLACED_RETRY_KEYS if k in data)
            if bad:
                raise ValueError(
                    f"步骤 {sid}: 占用重试字段 {', '.join(bad)} 必须配置在 wait_reply 对象内，禁止放在步骤顶层"
                )
            bad_quota = sorted(k for k in STEP_TOP_LEVEL_MISPLACED_QUOTA_KEYS if k in data)
            if bad_quota:
                raise ValueError(
                    f"步骤 {sid}: 次数已满识别字段 {', '.join(bad_quota)} 必须配置在 wait_reply 对象内，禁止放在步骤顶层"
                )
            raw_type = data.get("type")
            if raw_type != "assign_targets":
                bad_assign = sorted(k for k in ASSIGN_TARGETS_EXCLUSIVE_KEYS if k in data)
                if bad_assign:
                    raise ValueError(
                        f"步骤 {sid}: 非 assign_targets 步骤不允许配置 {', '.join(bad_assign)}"
                    )
            if raw_type != "bind_group":
                bad_bind = sorted(k for k in BIND_GROUP_EXCLUSIVE_KEYS if k in data)
                if bad_bind:
                    raise ValueError(
                        f"步骤 {sid}: 非 bind_group 步骤不允许配置 {', '.join(bad_bind)}"
                    )
            if raw_type != "solve_permutation":
                bad_solve = sorted(k for k in SOLVE_PERMUTATION_EXCLUSIVE_KEYS if k in data)
                if bad_solve:
                    raise ValueError(
                        f"步骤 {sid}: 非 solve_permutation 步骤不允许配置 {', '.join(bad_solve)}"
                    )
        return data

    @field_validator("min_matched", "max_matched", mode="before")
    @classmethod
    def validate_bind_matched_raw(cls, v: Any, info: Any) -> Optional[int]:
        return _validate_strict_int(v, field_name=str(info.field_name), min_val=1, max_val=50)

    @field_validator("extract_regex", "output_group", "query_entity", "exclude_slots_var", mode="before")
    @classmethod
    def validate_new_primitive_str_raw(cls, v: Any, info: Any) -> Optional[str]:
        if v is None:
            return None
        if type(v) is not str:
            raise ValueError(f"{info.field_name} 必须为字符串")
        return v

    @field_validator("entity_costs", mode="before")
    @classmethod
    def validate_entity_costs_raw(cls, v: Any) -> Optional[dict[str, float]]:
        if v is None:
            return None
        if not isinstance(v, dict) or len(v) == 0:
            raise ValueError("entity_costs 必须为非空字典")
        normalized: dict[str, float] = {}
        for raw_k, raw_v in v.items():
            if type(raw_k) is not str or not raw_k.strip():
                raise ValueError("entity_costs 的键必须为非空字符串")
            ck = raw_k.strip()
            if ck in normalized:
                raise ValueError(f"entity_costs 包含重复实体键 '{ck}'")
            if type(raw_v) not in (int, float):
                raise ValueError(f"entity_costs['{ck}'] 必须为有限非负数字（严禁布尔值或字符串）")
            fv = float(raw_v)
            if not math.isfinite(fv) or fv < 0.0:
                raise ValueError(f"entity_costs['{ck}'] 必须为有限非负数字")
            normalized[ck] = fv
        return normalized

    @field_validator("slots", "entities", mode="before")
    @classmethod
    def validate_permutation_lists_raw(cls, v: Any, info: Any) -> Optional[list[str]]:
        if v is None:
            return None
        return _validate_strict_str_list(v, field_name=str(info.field_name))

    @field_validator("expected_targets_min", mode="before")
    @classmethod
    def validate_expected_targets_min_raw(cls, v: Any) -> Optional[int]:
        return _validate_strict_int(
            v, field_name="expected_targets_min", min_val=1, max_val=50
        )

    @field_validator("allow_multi_attr", mode="before")
    @classmethod
    def validate_allow_multi_attr_raw(cls, v: Any) -> Optional[bool]:
        if v is None:
            return None
        if type(v) is not bool:
            raise ValueError("allow_multi_attr 必须为布尔值")
        return v

    @field_validator("target_extract_regex", "account_attr_key", "output_var", mode="before")
    @classmethod
    def validate_assign_str_fields_raw(cls, v: Any, info: Any) -> Optional[str]:
        if v is None:
            return None
        if type(v) is not str:
            raise ValueError(f"{info.field_name} 必须为字符串")
        return v

    @field_validator("counter_map", mode="before")
    @classmethod
    def validate_counter_map_raw(cls, v: Any) -> Optional[dict[str, list[str]]]:
        if v is None:
            return None
        if not isinstance(v, dict):
            raise ValueError("counter_map 必须为非空字典")
        if len(v) == 0 or len(v) > MAX_COUNTER_MAP_ENTRIES:
            raise ValueError(f"counter_map 键数量必须在 1..{MAX_COUNTER_MAP_ENTRIES} 之间")
        normalized: dict[str, list[str]] = {}
        for k, vals in v.items():
            if type(k) is not str or not k.strip():
                raise ValueError("counter_map 的键必须为非空字符串")
            if not isinstance(vals, list) or len(vals) > MAX_COUNTER_MAP_ENTRIES:
                raise ValueError(
                    f"counter_map['{k}'] 必须为长度 <= {MAX_COUNTER_MAP_ENTRIES} 的字符串列表"
                )
            cleaned_vals: list[str] = []
            for item in vals:
                if type(item) is not str or not item.strip():
                    raise ValueError(f"counter_map['{k}'] 中的每一项必须为非空字符串")
                cleaned_vals.append(item.strip())
            normalized[k.strip()] = cleaned_vals
        return normalized

    @field_validator("pre_send_command", mode="before")
    @classmethod
    def validate_pre_send_command_raw(cls, v: Any) -> Any:
        if v is None:
            return None
        if type(v) is not str:
            raise ValueError("pre_send_command 必须为字符串")
        cleaned = v.strip()
        if not cleaned:
            raise ValueError("pre_send_command 不能为空白字符串")
        if len(cleaned) > 200:
            raise ValueError("pre_send_command 长度不能超过 200 字符")
        return cleaned

    @field_validator("pre_send_delay_seconds", mode="before")
    @classmethod
    def validate_pre_send_delay_raw(cls, v: Any) -> Optional[float]:
        return _validate_strict_finite_number(
            v, field_name="pre_send_delay_seconds", min_val=0.0, max_val=30.0
        )

    @field_validator("id")
    @classmethod
    def check_id_not_blank(cls, v: str) -> str:
        cleaned = v.strip()
        if not cleaned:
            raise ValueError("步骤 id 不能为空白字符串")
        return cleaned

    @model_validator(mode="after")
    def validate_step_fields(self) -> "PlaybookStepSchema":
        if self.type != "assign_targets":
            bad_assign = sorted(
                k
                for k in ASSIGN_TARGETS_EXCLUSIVE_KEYS
                if getattr(self, k) is not None or k in self.model_fields_set
            )
            if bad_assign:
                raise ValueError(
                    f"步骤 {self.id}: 非 assign_targets 步骤不允许配置 {', '.join(bad_assign)}"
                )
        if self.type != "bind_group":
            bad_bind = sorted(
                k
                for k in BIND_GROUP_EXCLUSIVE_KEYS
                if getattr(self, k) is not None or k in self.model_fields_set
            )
            if bad_bind:
                raise ValueError(
                    f"步骤 {self.id}: 非 bind_group 步骤不允许配置 {', '.join(bad_bind)}"
                )
        if self.type != "solve_permutation":
            bad_solve = sorted(
                k
                for k in SOLVE_PERMUTATION_EXCLUSIVE_KEYS
                if getattr(self, k) is not None or k in self.model_fields_set
            )
            if bad_solve:
                raise ValueError(
                    f"步骤 {self.id}: 非 solve_permutation 步骤不允许配置 {', '.join(bad_solve)}"
                )

        if self.type == "send_command":
            if not self.command or not self.command.strip():
                raise ValueError(f"步骤 {self.id}: send_command 必须指定 command")
            if self.pre_send_delay_seconds is not None and not self.pre_send_command:
                raise ValueError(
                    f"步骤 {self.id}: 配置 pre_send_delay_seconds 时必须同时配置 pre_send_command"
                )
            if self.delay_between_members is not None:
                if len(self.delay_between_members) != 2:
                    raise ValueError(f"步骤 {self.id}: delay_between_members 需为 [min, max] 两个数字")
                if self.delay_between_members[0] < 0 or self.delay_between_members[1] < self.delay_between_members[0]:
                    raise ValueError(f"步骤 {self.id}: delay_between_members 范围无效")
        else:
            if self.pre_send_command is not None or self.pre_send_delay_seconds is not None:
                raise ValueError(
                    f"步骤 {self.id}: 非 send_command 步骤不允许配置 pre_send_command / pre_send_delay_seconds"
                )
            if self.wait_reply is not None:
                raise ValueError(f"步骤 {self.id}: 非 send_command 步骤不允许配置 wait_reply")
            if self.type == "wait":
                if self.mode == "bot_keyword_or_timeout" and not self.observer_role:
                    raise ValueError(f"步骤 {self.id}: bot_keyword_or_timeout 模式必须指定 observer_role")
            elif self.type == "assign_targets":
                if self.command is not None:
                    raise ValueError(f"步骤 {self.id}: assign_targets 不允许配置 command")
                if self.rules:
                    raise ValueError(f"步骤 {self.id}: assign_targets 不允许配置 rules")
                if not self.source_var or not self.source_var.strip():
                    raise ValueError(f"步骤 {self.id}: assign_targets 必须指定非空 source_var")
                if not self.account_attr_key or not self.account_attr_key.strip():
                    raise ValueError(f"步骤 {self.id}: assign_targets 必须指定非空 account_attr_key")
                if not self.output_var or not ASSIGN_OUTPUT_VAR_RE.match(self.output_var.strip()):
                    raise ValueError(
                        f"步骤 {self.id}: assign_targets output_var 必须匹配 [A-Za-z_][A-Za-z0-9_]{{0,59}}"
                    )
                if not self.target_extract_regex or not self.target_extract_regex.strip():
                    raise ValueError(
                        f"步骤 {self.id}: assign_targets 必须指定非空 target_extract_regex"
                    )
                try:
                    validate_regex_pattern(self.target_extract_regex)
                    compiled = re.compile(self.target_extract_regex)
                except (RegexValidationError, re.error) as exc:
                    raise ValueError(
                        f"步骤 {self.id}: target_extract_regex 无效: {exc}"
                    ) from exc
                if "target" not in compiled.groupindex or "attr" not in compiled.groupindex:
                    raise ValueError(
                        f"步骤 {self.id}: target_extract_regex 必须同时包含命名捕获组 (?P<target>...) 与 (?P<attr>...)"
                    )
                if not self.counter_map:
                    raise ValueError(f"步骤 {self.id}: assign_targets 必须指定非空 counter_map")
            elif self.type == "bind_group":
                if self.command is not None:
                    raise ValueError(f"步骤 {self.id}: bind_group 不允许配置 command")
                if self.rules:
                    raise ValueError(f"步骤 {self.id}: bind_group 不允许配置 rules")
                if self.target_var is not None or self.default_value is not None:
                    raise ValueError(
                        f"步骤 {self.id}: bind_group 不允许配置 target_var / default_value"
                    )
                if (
                    self.save_success_accounts_to is not None
                    or self.append_success_accounts_to is not None
                ):
                    raise ValueError(
                        f"步骤 {self.id}: bind_group 不允许配置 save_success_accounts_to / append_success_accounts_to"
                    )
                if not self.source_var or not self.source_var.strip():
                    raise ValueError(f"步骤 {self.id}: bind_group 必须指定非空 source_var")
                if not self.output_group or not ASSIGN_OUTPUT_VAR_RE.match(
                    self.output_group.strip()
                ):
                    raise ValueError(
                        f"步骤 {self.id}: bind_group output_group 必须匹配 [A-Za-z_][A-Za-z0-9_]{{0,59}}"
                    )
                norm_tg = (self.target_group or "").strip()
                norm_og = self.output_group.strip()
                if norm_tg and norm_tg == norm_og:
                    raise ValueError(
                        f"步骤 {self.id}: bind_group 禁止 target_group 与 output_group 同名自引用 '{norm_og}'"
                    )
                if self.extract_regex is not None:
                    if not self.extract_regex.strip():
                        raise ValueError(f"步骤 {self.id}: extract_regex 不能为空白字符串")
                    try:
                        validate_regex_pattern(self.extract_regex)
                        re.compile(self.extract_regex)
                    except (RegexValidationError, re.error) as exc:
                        raise ValueError(
                            f"步骤 {self.id}: extract_regex 无效: {exc}"
                        ) from exc
                eff_min = self.min_matched if self.min_matched is not None else 1
                if self.max_matched is not None and self.max_matched < eff_min:
                    raise ValueError(
                        f"步骤 {self.id}: max_matched({self.max_matched}) 不能小于 min_matched({eff_min})"
                    )
            elif self.type == "solve_permutation":
                if self.command is not None:
                    raise ValueError(f"步骤 {self.id}: solve_permutation 不允许配置 command")
                if self.rules:
                    raise ValueError(f"步骤 {self.id}: solve_permutation 不允许配置 rules")
                if any(
                    x is not None and x != [] and x != ""
                    for x in (
                        self.target_role,
                        self.target_roles,
                        self.target_scope,
                        self.target_group,
                        self.save_success_accounts_to,
                        self.append_success_accounts_to,
                    )
                ):
                    raise ValueError(
                        f"步骤 {self.id}: solve_permutation 不允许配置目标池或名单保存字段"
                    )
                if not self.source_var or not self.source_var.strip():
                    raise ValueError(
                        f"步骤 {self.id}: solve_permutation 必须指定非空 source_var"
                    )
                if not self.target_var or not ASSIGN_OUTPUT_VAR_RE.match(
                    self.target_var.strip()
                ):
                    raise ValueError(
                        f"步骤 {self.id}: solve_permutation target_var 必须匹配 [A-Za-z_][A-Za-z0-9_]{{0,59}}"
                    )
                raw_slots = self.slots or []
                clean_slots = [s.strip() for s in raw_slots if s.strip()]
                if (
                    len(raw_slots) != len(clean_slots)
                    or not (MIN_PERMUTATION_SLOTS <= len(clean_slots) <= MAX_PERMUTATION_SLOTS)
                    or len(set(clean_slots)) != len(clean_slots)
                ):
                    raise ValueError(
                        f"步骤 {self.id}: slots 必须为 {MIN_PERMUTATION_SLOTS}..{MAX_PERMUTATION_SLOTS} 个去重非空字符串"
                    )
                raw_entities = self.entities or []
                clean_entities = [e.strip() for e in raw_entities if e.strip()]
                if (
                    len(raw_entities) != len(clean_entities)
                    or len(clean_entities) != len(clean_slots)
                    or len(set(clean_entities)) != len(clean_entities)
                ):
                    raise ValueError(
                        f"步骤 {self.id}: entities 必须为与 slots 等长的去重非空字符串列表"
                    )
                slot_set = set(clean_slots)
                entity_set = set(clean_entities)
                if not self.query_entity or self.query_entity.strip() not in entity_set:
                    raise ValueError(
                        f"步骤 {self.id}: query_entity 必须属于 entities"
                    )
                c_rules = self.constraint_rules or []
                if not (1 <= len(c_rules) <= MAX_CONSTRAINT_RULES):
                    raise ValueError(
                        f"步骤 {self.id}: constraint_rules 数量必须在 1..{MAX_CONSTRAINT_RULES} 之间"
                    )
                n_slots = len(clean_slots)
                for r_idx, rule in enumerate(c_rules):
                    if rule.entity not in entity_set:
                        raise ValueError(
                            f"步骤 {self.id} 约束规则 #{r_idx + 1}: entity '{rule.entity}' 不在 entities 中"
                        )
                    if rule.op in SLOT_OPS:
                        if rule.ref_entity is not None or rule.offset is not None:
                            raise ValueError(
                                f"步骤 {self.id} 约束规则 #{r_idx + 1}: 谓词 '{rule.op}' 不允许配置 ref_entity / offset"
                            )
                        r_slots = rule.slots or []
                        if not r_slots:
                            raise ValueError(
                                f"步骤 {self.id} 约束规则 #{r_idx + 1}: 谓词 '{rule.op}' 必须配置非空 slots"
                            )
                        if rule.op in SINGLE_SLOT_OPS and len(r_slots) != 1:
                            raise ValueError(
                                f"步骤 {self.id} 约束规则 #{r_idx + 1}: 谓词 '{rule.op}' 的 slots 长度必须为 1"
                            )
                        if len(set(r_slots)) != len(r_slots) or any(
                            rs not in slot_set for rs in r_slots
                        ):
                            raise ValueError(
                                f"步骤 {self.id} 约束规则 #{r_idx + 1}: slots 必须去重且全部属于步骤 slots"
                            )
                    elif rule.op in RELATION_OPS:
                        if rule.slots is not None:
                            raise ValueError(
                                f"步骤 {self.id} 约束规则 #{r_idx + 1}: 谓词 '{rule.op}' 不允许配置 slots"
                            )
                        if not rule.ref_entity or rule.ref_entity not in entity_set:
                            raise ValueError(
                                f"步骤 {self.id} 约束规则 #{r_idx + 1}: 谓词 '{rule.op}' 必须指定属于 entities 的 ref_entity"
                            )
                        if rule.ref_entity == rule.entity:
                            raise ValueError(
                                f"步骤 {self.id} 约束规则 #{r_idx + 1}: ref_entity 不能与 entity 相同"
                            )
                        if rule.op == "relative_offset":
                            if (
                                rule.offset is None
                                or rule.offset == 0
                                or abs(rule.offset) >= n_slots
                            ):
                                raise ValueError(
                                    f"步骤 {self.id} 约束规则 #{r_idx + 1}: relative_offset 的 offset 必须为非零整数且在 {-(n_slots - 1)}..{n_slots - 1} 之间"
                                )
                        elif rule.offset is not None:
                            raise ValueError(
                                f"步骤 {self.id} 约束规则 #{r_idx + 1}: 谓词 '{rule.op}' 不允许配置 offset"
                            )
                if self.entity_costs is not None:
                    for ec_ent in self.entity_costs:
                        if ec_ent not in entity_set:
                            raise ValueError(
                                f"步骤 {self.id}: entity_costs 中的实体 '{ec_ent}' 不在 entities 中"
                            )
                if self.exclude_slots_var is not None:
                    ex_var = self.exclude_slots_var.strip()
                    if not ex_var or not ASSIGN_OUTPUT_VAR_RE.match(ex_var):
                        raise ValueError(
                            f"步骤 {self.id}: solve_permutation exclude_slots_var 必须匹配 [A-Za-z_][A-Za-z0-9_]{{0,59}}"
                        )
                    if ex_var == self.target_var.strip():
                        raise ValueError(
                            f"步骤 {self.id}: exclude_slots_var 不能与 target_var 同名 '{ex_var}'"
                        )
                if self.default_value is not None:
                    dv = self.default_value.strip()
                    if "{{" not in dv and "}}" not in dv and dv not in slot_set:
                        raise ValueError(
                            f"步骤 {self.id}: solve_permutation 静态 default_value '{dv}' 必须属于 slots"
                        )
        return self

    @model_serializer(mode="wrap")
    def _serialize_step(self, handler: Any) -> Any:
        data = handler(self)
        if isinstance(data, dict):
            if self.type != "assign_targets":
                for k in ASSIGN_TARGETS_EXCLUSIVE_KEYS:
                    if k not in self.model_fields_set and data.get(k) is None:
                        data.pop(k, None)
            if self.type != "bind_group":
                for k in BIND_GROUP_EXCLUSIVE_KEYS:
                    if k not in self.model_fields_set and data.get(k) is None:
                        data.pop(k, None)
            if self.type != "solve_permutation":
                for k in SOLVE_PERMUTATION_EXCLUSIVE_KEYS:
                    if k not in self.model_fields_set and data.get(k) is None:
                        data.pop(k, None)
        return data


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
    external_cooldown_active: bool = False
    cooldown_until: Optional[datetime] = None
    cooldown_reason: Optional[str] = None
    cooldown_triggered_account_id: Optional[int] = None
    cooled_account_count: int = 0
    cooled_account_ids: list[int] = Field(default_factory=list)


class ClearQuotaCooldownRequest(BaseModel):
    account_id: Optional[StrictInt] = Field(default=None, ge=1)

    @field_validator("account_id", mode="before")
    @classmethod
    def validate_account_id_strict_int(cls, v: Any) -> Optional[int]:
        if v is None:
            return None
        if type(v) is not int:
            raise ValueError("account_id 必须为正整数（严禁字符串、浮点数或布尔值）")
        if v < 1:
            raise ValueError("account_id 必须为 >= 1 的正整数")
        return v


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
    schedule_run_count: int = Field(default=1, ge=1, le=50)
    schedule_run_interval_seconds: int = Field(default=60, ge=5, le=86400)
    schedule_continue_on_error: bool = False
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
    output_template_mounts: list[PlaybookOutputTemplateMountSchema] = Field(default_factory=list)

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

    @field_validator("schedule_run_count", mode="before")
    @classmethod
    def check_schedule_run_count_strict(cls, v: Any) -> int:
        if type(v) is not int:
            raise ValueError("schedule_run_count 必须为整数（严禁布尔值、浮点数、空值或数字字符串）")
        if v < 1 or v > 50:
            raise ValueError("schedule_run_count 必须在 1..50 之间")
        return v

    @field_validator("schedule_run_interval_seconds", mode="before")
    @classmethod
    def check_schedule_run_interval_strict(cls, v: Any) -> int:
        if type(v) is not int:
            raise ValueError(
                "schedule_run_interval_seconds 必须为整数（严禁布尔值、浮点数、空值或数字字符串）"
            )
        if v < 5 or v > 86400:
            raise ValueError("schedule_run_interval_seconds 必须在 5..86400 之间")
        return v

    @field_validator("schedule_continue_on_error", mode="before")
    @classmethod
    def check_schedule_continue_on_error_strict(cls, v: Any) -> bool:
        if type(v) is not bool:
            raise ValueError("schedule_continue_on_error 必须为布尔值")
        return v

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
    schedule_run_count: Optional[int] = Field(default=None, ge=1, le=50)
    schedule_run_interval_seconds: Optional[int] = Field(default=None, ge=5, le=86400)
    schedule_continue_on_error: Optional[bool] = None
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
    output_template_mounts: Optional[list[PlaybookOutputTemplateMountSchema]] = None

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

    @field_validator("schedule_run_count", mode="before")
    @classmethod
    def check_update_schedule_run_count_strict(cls, v: Any) -> int:
        if type(v) is not int:
            raise ValueError("schedule_run_count 必须为整数（严禁布尔值、浮点数、空值或数字字符串）")
        if v < 1 or v > 50:
            raise ValueError("schedule_run_count 必须在 1..50 之间")
        return v

    @field_validator("schedule_run_interval_seconds", mode="before")
    @classmethod
    def check_update_schedule_run_interval_strict(cls, v: Any) -> int:
        if type(v) is not int:
            raise ValueError(
                "schedule_run_interval_seconds 必须为整数（严禁布尔值、浮点数、空值或数字字符串）"
            )
        if v < 5 or v > 86400:
            raise ValueError("schedule_run_interval_seconds 必须在 5..86400 之间")
        return v

    @field_validator("schedule_continue_on_error", mode="before")
    @classmethod
    def check_update_schedule_continue_on_error_strict(cls, v: Any) -> bool:
        if type(v) is not bool:
            raise ValueError("schedule_continue_on_error 必须为布尔值")
        return v

    @field_validator("quota_week_start_day", mode="before")
    @classmethod
    def check_quota_week_start_day_not_bool(cls, v: Any) -> Any:
        return _reject_bool_int(v, "quota_week_start_day")


class PlaybookManualBatchSummary(BaseModel):
    id: int
    status: str
    trigger_source: str = "manual"
    total_rounds: int
    executed_rounds: int = 0
    completed_rounds: int = 0
    failed_rounds: int = 0
    current_round: int = 0
    interval_seconds: int = 0
    continue_on_error: bool = False
    current_run_id: Optional[int] = None
    next_round_at: Optional[datetime] = None
    stop_reason: Optional[str] = None
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None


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
    schedule_run_count: int = 1
    schedule_run_interval_seconds: int = 60
    schedule_continue_on_error: bool = False
    quota_period: str = "none"
    quota_max_runs: Optional[int] = None
    quota_reset_time: str = "00:00"
    quota_week_start_day: int = 1
    quota_status: Optional[PlaybookQuotaStatus] = None
    next_run_at: Optional[datetime] = None
    active_run_id: Optional[int] = None
    active_manual_batch: Optional[PlaybookManualBatchSummary] = None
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
    output_template_mounts: list[PlaybookOutputTemplateMountOut] = Field(default_factory=list)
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
    manual_batch_id: Optional[int] = None
    batch_round_index: Optional[int] = None
    batch_total_rounds: Optional[int] = None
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


class PlaybookManualBatchOut(PlaybookManualBatchSummary):
    playbook_id: Optional[int] = None
    playbook_name: Optional[str] = None
    playbook_code: Optional[str] = None
    ignore_rate_limit_check: bool = False
    ignore_quota_check: bool = False
    heartbeat_at: Optional[datetime] = None
    created_at: Optional[datetime] = None


class PlaybookManualBatchDetailOut(PlaybookManualBatchOut):
    runs: list[PlaybookRunOut] = Field(default_factory=list)


class PlaybookManualBatchListResponse(BaseModel):
    items: list[PlaybookManualBatchOut]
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
    loop_count: StrictInt = Field(default=1, ge=1, le=50)
    interval_seconds: StrictInt = Field(default=60, ge=5, le=86400)
    continue_on_error: bool = False

    @field_validator("loop_count", mode="before")
    @classmethod
    def check_loop_count_strict(cls, v: Any) -> int:
        val = _validate_strict_int(v, field_name="loop_count", min_val=1, max_val=50)
        return 1 if val is None else val

    @field_validator("interval_seconds", mode="before")
    @classmethod
    def check_interval_seconds_strict(cls, v: Any) -> int:
        val = _validate_strict_int(
            v, field_name="interval_seconds", min_val=5, max_val=86400
        )
        return 60 if val is None else val


class TestRegexRequest(BaseModel):
    sample_text: str = Field(default="", max_length=4000)
    extract_vars: dict[str, str] = Field(default_factory=dict)
    required_vars: list[str] = Field(default_factory=list)
    success_keywords: list[str] = Field(default_factory=list)
    failure_keywords: list[str] = Field(default_factory=list)
    human_verify_keywords: list[str] = Field(default_factory=lambda: ["自证", "验证码", "举报机器人"])
    quota_exhausted_keywords: list[str] = Field(default_factory=list)
    quota_exhausted_regex: Optional[str] = None
    retry_keywords: list[str] = Field(default_factory=list)
    retry_delay_regex: Optional[str] = None
    retry_delay_unit: Literal["minutes", "seconds"] = DEFAULT_RETRY_DELAY_UNIT
    retry_delay_buffer_seconds: float = DEFAULT_RETRY_DELAY_BUFFER_SECONDS
    retry_default_delay_seconds: float = DEFAULT_RETRY_DEFAULT_DELAY_SECONDS
    retry_max_delay_seconds: float = DEFAULT_RETRY_MAX_DELAY_SECONDS

    @field_validator("quota_exhausted_keywords", mode="before")
    @classmethod
    def validate_test_quota_keywords(cls, v: Any) -> list[str]:
        raw = _validate_strict_str_list(v, field_name="quota_exhausted_keywords")
        if any(not item.strip() for item in raw):
            raise ValueError("quota_exhausted_keywords 不允许包含空白字符串")
        return raw

    @field_validator("quota_exhausted_regex", mode="before")
    @classmethod
    def validate_test_quota_regex(cls, v: Any) -> Any:
        if v is None:
            return None
        if type(v) is not str:
            raise ValueError("quota_exhausted_regex 必须为字符串")
        if not v.strip():
            raise ValueError("quota_exhausted_regex 不能为空白字符串")
        return v

    @field_validator("retry_keywords", mode="before")
    @classmethod
    def validate_test_retry_keywords(cls, v: Any) -> list[str]:
        return _validate_strict_str_list(v, field_name="retry_keywords")

    @field_validator("retry_delay_regex", mode="before")
    @classmethod
    def validate_test_retry_regex(cls, v: Any) -> Any:
        if v is None:
            return None
        if type(v) is not str:
            raise ValueError("retry_delay_regex 必须为字符串")
        return v

    @field_validator("retry_delay_buffer_seconds", mode="before")
    @classmethod
    def validate_test_retry_buffer(cls, v: Any) -> float:
        res = _validate_strict_finite_number(
            v, field_name="retry_delay_buffer_seconds", min_val=0.0, max_val=600.0
        )
        return DEFAULT_RETRY_DELAY_BUFFER_SECONDS if res is None else res

    @field_validator("retry_default_delay_seconds", mode="before")
    @classmethod
    def validate_test_retry_default(cls, v: Any) -> float:
        res = _validate_strict_finite_number(
            v, field_name="retry_default_delay_seconds", min_val=1.0, max_val=3600.0
        )
        return DEFAULT_RETRY_DEFAULT_DELAY_SECONDS if res is None else res

    @field_validator("retry_max_delay_seconds", mode="before")
    @classmethod
    def validate_test_retry_max(cls, v: Any) -> float:
        res = _validate_strict_finite_number(
            v, field_name="retry_max_delay_seconds", min_val=1.0, max_val=3600.0
        )
        return DEFAULT_RETRY_MAX_DELAY_SECONDS if res is None else res

    @model_validator(mode="after")
    def validate_test_retry_bounds(self) -> "TestRegexRequest":
        if self.retry_max_delay_seconds < self.retry_default_delay_seconds:
            raise ValueError(
                f"retry_max_delay_seconds({self.retry_max_delay_seconds}) 不能小于 retry_default_delay_seconds({self.retry_default_delay_seconds})"
            )
        return self


class TestRegexResponse(BaseModel):
    matched_status: str
    extracted_vars: dict[str, str] = Field(default_factory=dict)
    missing_required_vars: list[str] = Field(default_factory=list)
    matched_keywords: list[str] = Field(default_factory=list)
    matched_quota_regex: Optional[str] = None
    errors: list[str] = Field(default_factory=list)
    retry_delay_seconds: Optional[float] = None
    parsed_retry_delay_value: Optional[int] = None
