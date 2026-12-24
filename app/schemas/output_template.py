from datetime import datetime
from typing import Any, Literal, Optional

from pydantic import BaseModel, Field, StrictInt, field_validator, model_validator

from app.schemas.playbook import (
    DEFAULT_PRE_SEND_DELAY_SECONDS,
    OutputTemplateMountPointLiteral,
    PlaybookOutputTemplateMountOut,
    PlaybookOutputTemplateMountSchema,
    PlaybookStepSchema,
    _validate_strict_finite_number,
)

OutputTemplateTypeLiteral = Literal["pre_send_warmup", "step_snippet"]


def validate_template_mount_compatibility(
    template_type: str, mount_point: str
) -> None:
    if template_type == "pre_send_warmup" and mount_point != "before_first_send":
        raise ValueError("前置唤醒模板仅支持挂载在“首条发信前（before_first_send）”")
    if template_type == "step_snippet" and mount_point not in (
        "before_steps",
        "after_steps",
    ):
        raise ValueError(
            "通用步骤片段模板仅支持挂载在“主流程前（before_steps）”或“主流程后（after_steps）”"
        )


def validate_output_template_config(
    template_type: str, config: Any
) -> dict[str, Any]:
    if not isinstance(config, dict):
        raise ValueError("模板配置 config 必须为 JSON 对象")

    if template_type == "pre_send_warmup":
        raw_cmd = config.get("pre_send_command")
        if type(raw_cmd) is not str:
            raise ValueError("前置唤醒命令 pre_send_command 必须为字符串")
        cleaned_cmd = raw_cmd.strip()
        if not cleaned_cmd:
            raise ValueError("前置唤醒命令 pre_send_command 不能为空")
        if len(cleaned_cmd) > 200:
            raise ValueError("前置唤醒命令 pre_send_command 长度不能超过 200 字符")
        raw_delay = config.get("pre_send_delay_seconds", DEFAULT_PRE_SEND_DELAY_SECONDS)
        delay = _validate_strict_finite_number(
            raw_delay,
            field_name="pre_send_delay_seconds",
            min_val=0.0,
            max_val=30.0,
        )
        return {
            "pre_send_command": cleaned_cmd,
            "pre_send_delay_seconds": (
                DEFAULT_PRE_SEND_DELAY_SECONDS if delay is None else delay
            ),
        }

    if template_type == "step_snippet":
        raw_steps = config.get("steps")
        if not isinstance(raw_steps, list) or not (1 <= len(raw_steps) <= 10):
            raise ValueError("通用步骤片段模板必须包含 1~10 条步骤")
        normalized_steps: list[dict[str, Any]] = []
        seen_ids: set[str] = set()
        for idx, item in enumerate(raw_steps):
            if not isinstance(item, dict):
                raise ValueError(f"第 {idx + 1} 条片段步骤必须为 JSON 对象")
            step_type = item.get("type")
            if step_type not in ("send_command", "wait"):
                raise ValueError(
                    f"第 {idx + 1} 条片段步骤类型无效：通用步骤片段仅支持 send_command 或 wait"
                )
            validated = PlaybookStepSchema.model_validate(item)
            if validated.id in seen_ids:
                raise ValueError(f"片段内存在重复的步骤 ID：{validated.id}")
            seen_ids.add(validated.id)
            normalized_steps.append(validated.model_dump(exclude_none=True))
        return {"steps": normalized_steps}

    raise ValueError(f"不支持的模板类型：{template_type}")


class OutputTemplateCreate(BaseModel):
    code: str = Field(min_length=1, max_length=100)
    name: str = Field(min_length=1, max_length=200)
    description: str = Field(default="")
    template_type: OutputTemplateTypeLiteral
    default_mount_point: OutputTemplateMountPointLiteral
    config: dict[str, Any] = Field(default_factory=dict)
    is_active: bool = True

    @field_validator("code", "name")
    @classmethod
    def strip_required(cls, v: str) -> str:
        cleaned = v.strip()
        if not cleaned:
            raise ValueError("字段不能为空白字符串")
        return cleaned

    @model_validator(mode="after")
    def validate_semantics(self) -> "OutputTemplateCreate":
        validate_template_mount_compatibility(
            self.template_type, self.default_mount_point
        )
        self.config = validate_output_template_config(self.template_type, self.config)
        return self


class OutputTemplateUpdate(BaseModel):
    code: Optional[str] = Field(default=None, min_length=1, max_length=100)
    name: Optional[str] = Field(default=None, min_length=1, max_length=200)
    description: Optional[str] = None
    template_type: Optional[OutputTemplateTypeLiteral] = None
    default_mount_point: Optional[OutputTemplateMountPointLiteral] = None
    config: Optional[dict[str, Any]] = None
    is_active: Optional[bool] = None

    @field_validator("code", "name")
    @classmethod
    def strip_optional_non_blank(cls, v: Optional[str]) -> Optional[str]:
        if v is None:
            return None
        cleaned = v.strip()
        if not cleaned:
            raise ValueError("字段不能为空白字符串")
        return cleaned


class OutputTemplateReferenceItem(BaseModel):
    id: int
    code: str
    name: str


class OutputTemplateOut(BaseModel):
    id: int
    code: str
    name: str
    description: str = ""
    template_type: str
    default_mount_point: str
    config: dict[str, Any] = Field(default_factory=dict)
    is_preset: bool = False
    is_active: bool = True
    referencing_playbook_count: int = 0
    referencing_playbooks: list[OutputTemplateReferenceItem] = Field(default_factory=list)
    created_at: Optional[datetime] = None
    updated_at: Optional[datetime] = None


class OutputTemplateListResponse(BaseModel):
    items: list[OutputTemplateOut]
    total: int


class OutputTemplateRestorePresetsResponse(BaseModel):
    restored: list[OutputTemplateOut]
    restored_count: int
    skipped_codes: list[str]
