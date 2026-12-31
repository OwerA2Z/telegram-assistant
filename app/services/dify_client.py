from __future__ import annotations

import asyncio
from dataclasses import dataclass
import ipaddress
import json
import re
import socket
import time
from typing import Any, Iterable, Optional
from urllib.parse import urlsplit

import httpx

from app.core.config import Settings
from app.schemas.ai import (
    ActionableSuggestion,
    DegradedCodeLiteral,
    LogDiagnosisResult,
    RootCauseCategory,
    SuspectedTrigger,
)
from app.services.ai_sanitizer import sanitize_preview_text, sanitize_text

_CODE_FENCE_RE = re.compile(r"```(?:json)?\s*([\s\S]*?)```", re.IGNORECASE)
_STRUCTURED_KEYS = frozenset(
    {
        "summary",
        "root_cause_categories",
        "suspected_triggers",
        "actionable_suggestions",
        "uncertainties",
    }
)
_PREFERRED_OUTPUT_KEYS = ("result", "json_output", "output", "text", "answer")
_HOSTNAME_LABEL_RE = re.compile(r"^[a-z0-9](?:[a-z0-9_-]{0,61}[a-z0-9])?$")
_BLOCKED_METADATA_HOSTS = frozenset(
    {
        "metadata.google.internal",
        "metadata.goog",
        "metadata.azure.internal",
        "metadata.tencentyun.com",
        "metadata.aliyun.internal",
        "instance-data",
        "instance-data.ec2.internal",
    }
)
_BLOCKED_METADATA_IPS = frozenset(
    {
        ipaddress.ip_address("100.100.100.200"),
        ipaddress.ip_address("fd00:ec2::254"),
    }
)
_MAX_CONNECTION_TEST_TIMEOUT_SECONDS = 10.0


@dataclass
class DifyDiagnosisOutcome:
    status: str  # "ok" | "degraded"
    elapsed_ms: int
    workflow_run_id: Optional[str] = None
    result: Optional[LogDiagnosisResult] = None
    degraded_code: Optional[DegradedCodeLiteral] = None
    degraded_message: Optional[str] = None
    raw_output_preview: Optional[str] = None


@dataclass
class DifyConnectionTestOutcome:
    ok: bool
    http_status: Optional[int]
    elapsed_ms: int
    normalized_base_url: str
    message: str
    error_code: Optional[str] = None


def _parse_static_ip(host_for_ip: str) -> Optional[ipaddress.IPv4Address | ipaddress.IPv6Address]:
    """纯静态解析 IP 字面量（含 IPv4 映射 IPv6 与数字/八进制/十六进制 IPv4 简写），绝不触发 DNS 解析。"""
    try:
        ip = ipaddress.ip_address(host_for_ip)
    except ValueError:
        try:
            packed = socket.inet_aton(host_for_ip)
            ip = ipaddress.IPv4Address(packed)
        except OSError:
            return None
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        return ip.ipv4_mapped
    return ip


def _is_valid_non_ip_hostname(normalized_hostname: str) -> bool:
    """校验已剥离单根点的非 IP 主机名（支持标准域名、localhost、host.docker.internal 及 Docker 服务名，拒绝空标签/双点/非法字符）。"""
    if (
        not normalized_hostname
        or len(normalized_hostname) > 253
        or normalized_hostname.startswith(".")
        or normalized_hostname.endswith(".")
    ):
        return False
    labels = normalized_hostname.split(".")
    for label in labels:
        if not label or len(label) > 63:
            return False
        if not _HOSTNAME_LABEL_RE.match(label):
            return False
    return True


def validate_and_normalize_dify_base_url(
    raw_url: Optional[str],
) -> tuple[Optional[str], Optional[str]]:
    """
    静态校验并归一化 Dify Base URL：
    - 仅允许 http/https，在原始输入先拒绝控制字符/换行符，再拒绝空白、嵌入式凭据、查询参数与锚点；
    - 先拒绝多余尾点，再对单根点统一规范化后分类校验静态 IP 字面量与规范非 IP 主机名/标签；
    - 静态拦截云平台元数据主机名/IP、链路本地地址（169.254.0.0/16、fe80::/10）、0.0.0.0/:: 及组播地址（含 IPv4 映射 IPv6 与单根点形态）；
    - 放行公网域名/FQDN/IP、localhost、127.0.0.1、::1、host.docker.internal 及 Docker 服务名/私有内网；
    - 自动去除尾斜杠并补齐 /v1。
    """
    if not raw_url or not isinstance(raw_url, str):
        return None, "Dify Base URL 不能为空"
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in raw_url):
        return None, "Dify Base URL 不能包含控制字符或换行符"
    cleaned = raw_url.strip()
    if not cleaned:
        return None, "Dify Base URL 不能为空"
    if any(ch.isspace() for ch in cleaned):
        return None, "Dify Base URL 不能包含空白字符"

    try:
        parsed = urlsplit(cleaned)
    except ValueError:
        return None, "Dify Base URL 格式非法"

    scheme = (parsed.scheme or "").lower()
    if scheme not in ("http", "https"):
        return None, "Dify Base URL 仅支持 http:// 或 https:// 协议"
    if parsed.username is not None or parsed.password is not None:
        return None, "Dify Base URL 禁止包含嵌入式用户名或密码凭据"
    if parsed.query or parsed.fragment:
        return None, "Dify Base URL 不能包含查询参数或锚点（? / #）"
    if not parsed.netloc or not parsed.hostname:
        return None, "Dify Base URL 缺少合法主机名"

    try:
        port = parsed.port
    except ValueError:
        return None, "Dify Base URL 端口号非法（需为 1 ~ 65535）"
    if port is not None and (port < 1 or port > 65535):
        return None, "Dify Base URL 端口号非法（需为 1 ~ 65535）"

    raw_hostname = parsed.hostname.strip()
    if not raw_hostname:
        return None, "Dify Base URL 缺少合法主机名"

    host_lower = raw_hostname.lower()
    # CR-05：先拒绝多余尾点，再对单根点统一规范化后执行静态 IP 分类与元数据域名校验
    if host_lower == "." or host_lower.endswith(".."):
        return None, "Dify Base URL 主机名格式非法"
    normalized_host = host_lower[:-1] if host_lower.endswith(".") else host_lower
    if not normalized_host:
        return None, "Dify Base URL 缺少合法主机名"

    host_for_ip = normalized_host.split("%", 1)[0]
    static_ip = _parse_static_ip(host_for_ip)
    if static_ip is not None:
        if static_ip.is_unspecified:
            return None, "Dify Base URL 禁止指向未指定地址（0.0.0.0 / ::）"
        if static_ip.is_link_local:
            return None, "Dify Base URL 禁止指向链路本地或云元数据地址（169.254.0.0/16 / fe80::/10）"
        if static_ip in _BLOCKED_METADATA_IPS:
            return None, "Dify Base URL 禁止指向云平台元数据服务地址"
        if static_ip.is_multicast:
            return None, "Dify Base URL 禁止指向组播地址"
    else:
        if "[" in parsed.netloc or "]" in parsed.netloc:
            return None, "Dify Base URL IPv6 地址格式非法"
        if not _is_valid_non_ip_hostname(normalized_host):
            return None, "Dify Base URL 主机名格式非法"
        if normalized_host in _BLOCKED_METADATA_HOSTS:
            return None, "Dify Base URL 禁止指向云平台元数据服务地址"

    host_part = f"[{raw_hostname}]" if ":" in raw_hostname else raw_hostname
    host_port = f"{host_part}:{port}" if port is not None else host_part
    path = (parsed.path or "").rstrip("/")
    if not path.endswith("/v1"):
        path = f"{path}/v1"
    return f"{scheme}://{host_port}{path}", None


def normalize_dify_base_url(raw_url: Optional[str]) -> Optional[str]:
    """仅允许通过静态安全校验的 http/https 地址，去除尾斜杠并归一化 /v1 前缀。"""
    normalized, _ = validate_and_normalize_dify_base_url(raw_url)
    return normalized


def is_dify_configured(settings_obj: Settings) -> bool:
    api_key = (getattr(settings_obj, "DIFY_API_KEY", "") or "").strip()
    base_url = normalize_dify_base_url(getattr(settings_obj, "DIFY_BASE_URL", ""))
    return bool(api_key and base_url)


def _coerce_int_list(raw: Any) -> list[int]:
    if raw is None:
        return []
    items = raw if isinstance(raw, list) else [raw]
    result: list[int] = []
    for item in items:
        if isinstance(item, bool):
            continue
        if isinstance(item, int) and item >= 1:
            result.append(item)
        elif isinstance(item, str):
            stripped = item.strip().lstrip("#")
            if stripped.isdigit() and int(stripped) >= 1:
                result.append(int(stripped))
    return list(dict.fromkeys(result))


def _coerce_confidence(raw: Any) -> str:
    val = str(raw or "").strip().lower()
    if val in ("high", "高"):
        return "high"
    if val in ("low", "低"):
        return "low"
    return "medium"


def _coerce_priority(raw: Any) -> str:
    val = str(raw or "").strip().upper()
    if val in ("P0", "HIGH", "高", "紧急"):
        return "P0"
    if val in ("P2", "LOW", "低"):
        return "P2"
    return "P1"


def _normalize_diagnosis_dict(raw: dict[str, Any]) -> Optional[LogDiagnosisResult]:
    if not isinstance(raw, dict):
        return None
    if not (set(raw.keys()) & _STRUCTURED_KEYS):
        return None

    summary_raw = raw.get("summary")
    summary = str(summary_raw).strip() if summary_raw is not None else ""

    # 1. root_cause_categories
    categories_raw = raw.get("root_cause_categories")
    if isinstance(categories_raw, (str, dict)):
        categories_list = [categories_raw]
    elif isinstance(categories_raw, list):
        categories_list = categories_raw
    else:
        categories_list = []

    root_causes: list[RootCauseCategory] = []
    for idx, item in enumerate(categories_list):
        if isinstance(item, str):
            text = item.strip()
            if text:
                root_causes.append(
                    RootCauseCategory(
                        category=f"category_{idx + 1}",
                        label=text[:80],
                        confidence="medium",
                        evidence_log_ids=[],
                        explanation=text,
                    )
                )
        elif isinstance(item, dict):
            label = str(item.get("label") or item.get("category") or "").strip()
            category = str(item.get("category") or label or f"category_{idx + 1}").strip()
            explanation = str(item.get("explanation") or item.get("reason") or "").strip()
            if label or explanation:
                root_causes.append(
                    RootCauseCategory(
                        category=category[:80],
                        label=(label or category)[:120],
                        confidence=_coerce_confidence(item.get("confidence")),
                        evidence_log_ids=_coerce_int_list(item.get("evidence_log_ids")),
                        explanation=explanation,
                    )
                )

    # 2. suspected_triggers
    triggers_raw = raw.get("suspected_triggers")
    if isinstance(triggers_raw, (str, dict)):
        triggers_list = [triggers_raw]
    elif isinstance(triggers_raw, list):
        triggers_list = triggers_raw
    else:
        triggers_list = []

    triggers: list[SuspectedTrigger] = []
    for item in triggers_list:
        if isinstance(item, str):
            text = item.strip()
            if text:
                triggers.append(
                    SuspectedTrigger(
                        target="疑似配置项",
                        check_item=text,
                        evidence_log_ids=[],
                    )
                )
        elif isinstance(item, dict):
            target = str(item.get("target") or item.get("component") or "疑似配置项").strip()
            check_item = str(
                item.get("check_item") or item.get("description") or item.get("detail") or ""
            ).strip()
            if check_item or (target and target != "疑似配置项"):
                triggers.append(
                    SuspectedTrigger(
                        target=target,
                        check_item=check_item or target,
                        evidence_log_ids=_coerce_int_list(item.get("evidence_log_ids")),
                    )
                )

    # 3. actionable_suggestions
    suggestions_raw = raw.get("actionable_suggestions")
    if isinstance(suggestions_raw, (str, dict)):
        suggestions_list = [suggestions_raw]
    elif isinstance(suggestions_raw, list):
        suggestions_list = suggestions_raw
    else:
        suggestions_list = []

    suggestions: list[ActionableSuggestion] = []
    for item in suggestions_list:
        if isinstance(item, str):
            text = item.strip()
            if text:
                suggestions.append(
                    ActionableSuggestion(
                        priority="P1",
                        action=text,
                        expected_effect="",
                    )
                )
        elif isinstance(item, dict):
            action = str(item.get("action") or item.get("suggestion") or item.get("step") or "").strip()
            expected_effect = str(item.get("expected_effect") or item.get("effect") or "").strip()
            if action:
                suggestions.append(
                    ActionableSuggestion(
                        priority=_coerce_priority(item.get("priority")),
                        action=action,
                        expected_effect=expected_effect,
                    )
                )

    # 4. uncertainties
    uncertainties_raw = raw.get("uncertainties")
    if isinstance(uncertainties_raw, str):
        uncertainties_list = [uncertainties_raw]
    elif isinstance(uncertainties_raw, list):
        uncertainties_list = uncertainties_raw
    else:
        uncertainties_list = []

    uncertainties = [str(item).strip() for item in uncertainties_list if str(item or "").strip()]

    # 至少须有非空 summary 或有效根因/建议
    if not summary and not root_causes and not suggestions:
        return None
    if not summary:
        summary = (
            root_causes[0].label
            if root_causes
            else suggestions[0].action[:120]
        )

    return LogDiagnosisResult(
        summary=summary,
        root_cause_categories=root_causes,
        suspected_triggers=triggers,
        actionable_suggestions=suggestions,
        uncertainties=uncertainties,
    )


def _try_parse_json_object_from_text(text: str) -> Optional[dict[str, Any]]:
    cleaned = text.strip()
    if not cleaned:
        return None

    # 层级 1：直接解析整段 JSON
    try:
        parsed = json.loads(cleaned)
        if isinstance(parsed, dict):
            return parsed
    except json.JSONDecodeError:
        pass

    # 层级 2：提取 Markdown 代码围栏中的 JSON
    for match in _CODE_FENCE_RE.finditer(cleaned):
        fenced = (match.group(1) or "").strip()
        if not fenced:
            continue
        try:
            parsed = json.loads(fenced)
            if isinstance(parsed, dict):
                return parsed
        except json.JSONDecodeError:
            continue

    # 层级 3：截取首个 '{' 至末尾 '}'
    first_brace = cleaned.find("{")
    last_brace = cleaned.rfind("}")
    if first_brace != -1 and last_brace > first_brace:
        candidate = cleaned[first_brace : last_brace + 1]
        try:
            parsed = json.loads(candidate)
            if isinstance(parsed, dict):
                return parsed
        except json.JSONDecodeError:
            pass

    return None


def parse_dify_workflow_outputs(outputs: Any) -> tuple[Optional[LogDiagnosisResult], Optional[str]]:
    """多层提取与宽松规范化 Dify Workflow outputs，返回 (解析结果, 原始文本用于降级预览)。"""
    if outputs is None:
        return None, None

    # 形态 1：outputs 本身即是 5 段结构化对象
    if isinstance(outputs, dict) and (set(outputs.keys()) & _STRUCTURED_KEYS):
        normalized = _normalize_diagnosis_dict(outputs)
        if normalized is not None:
            return normalized, None

    candidate: Any = outputs
    if isinstance(outputs, dict):
        picked = False
        for key in _PREFERRED_OUTPUT_KEYS:
            if key in outputs and outputs[key] is not None:
                candidate = outputs[key]
                picked = True
                break
        if not picked and len(outputs) == 1:
            candidate = next(iter(outputs.values()))

    if isinstance(candidate, dict):
        normalized = _normalize_diagnosis_dict(candidate)
        if normalized is not None:
            return normalized, None
        return None, json.dumps(candidate, ensure_ascii=False)

    if isinstance(candidate, str):
        parsed_obj = _try_parse_json_object_from_text(candidate)
        if parsed_obj is not None:
            normalized = _normalize_diagnosis_dict(parsed_obj)
            if normalized is not None:
                return normalized, None
        return None, candidate

    return None, json.dumps(candidate, ensure_ascii=False, default=str)


def _sanitize_diagnosis_result(
    result: LogDiagnosisResult,
    *,
    extra_secrets: Iterable[str] = (),
) -> LogDiagnosisResult:
    """防止上游响应意外回显后端 DIFY_API_KEY / DIFY_BASE_URL 或凭据并透传至前端。"""
    def _clean(text: str) -> str:
        return sanitize_text(text, extra_secrets=extra_secrets) or ""

    return LogDiagnosisResult(
        summary=_clean(result.summary),
        root_cause_categories=[
            RootCauseCategory(
                category=_clean(item.category),
                label=_clean(item.label),
                confidence=item.confidence,
                evidence_log_ids=item.evidence_log_ids,
                explanation=_clean(item.explanation),
            )
            for item in result.root_cause_categories
        ],
        suspected_triggers=[
            SuspectedTrigger(
                target=_clean(item.target),
                check_item=_clean(item.check_item),
                evidence_log_ids=item.evidence_log_ids,
            )
            for item in result.suspected_triggers
        ],
        actionable_suggestions=[
            ActionableSuggestion(
                priority=item.priority,
                action=_clean(item.action),
                expected_effect=_clean(item.expected_effect),
            )
            for item in result.actionable_suggestions
        ],
        uncertainties=[_clean(item) for item in result.uncertainties if _clean(item)],
    )


class DifyClient:
    """最小外挂旁路 Dify Workflow HTTP 客户端（仅使用内置 httpx，零核心链路侵入）。"""

    async def run_log_diagnosis(
        self,
        *,
        base_url: str,
        api_key: str,
        timeout_seconds: float,
        admin_user_id: int,
        logs_payload: str,
        scope_summary: str,
        user_question: str = "",
    ) -> DifyDiagnosisOutcome:
        started = time.monotonic()
        normalized_base = normalize_dify_base_url(base_url)
        cleaned_key = (api_key or "").strip()
        base_netloc = urlsplit(normalized_base).netloc if normalized_base else ""
        extra_secrets = [s for s in (cleaned_key, base_url, normalized_base, base_netloc) if s]
        deadline_seconds = float(timeout_seconds)

        if not normalized_base or not cleaned_key:
            return DifyDiagnosisOutcome(
                status="degraded",
                elapsed_ms=0,
                degraded_code="invalid_config",
                degraded_message="Dify 服务配置不完整或地址协议非法（仅支持 http/https），请检查 DIFY_BASE_URL 与 DIFY_API_KEY",
            )

        endpoint = f"{normalized_base}/workflows/run"
        request_body = {
            "inputs": {
                "logs_payload": logs_payload,
                "scope_summary": scope_summary,
                "user_question": user_question,
            },
            "response_mode": "blocking",
            "user": f"tg-assistant-admin-{admin_user_id}",
        }
        headers = {
            "Authorization": f"Bearer {cleaned_key}",
            "Content-Type": "application/json",
        }

        try:
            async with asyncio.timeout(deadline_seconds):
                async with httpx.AsyncClient(
                    timeout=httpx.Timeout(deadline_seconds),
                    trust_env=False,
                    follow_redirects=False,
                ) as client:
                    resp = await client.post(endpoint, json=request_body, headers=headers)
        except (httpx.TimeoutException, asyncio.TimeoutError, TimeoutError):
            elapsed_ms = int((time.monotonic() - started) * 1000)
            return DifyDiagnosisOutcome(
                status="degraded",
                elapsed_ms=elapsed_ms,
                degraded_code="timeout",
                degraded_message=f"Dify 诊断请求超时（超过 {timeout_seconds} 秒），请稍后重试或适当调整超时配置",
            )
        except httpx.HTTPError:
            elapsed_ms = int((time.monotonic() - started) * 1000)
            return DifyDiagnosisOutcome(
                status="degraded",
                elapsed_ms=elapsed_ms,
                degraded_code="network_error",
                degraded_message="无法连接到 Dify 服务，请确认 Dify 容器/服务正在运行且网络可达",
            )

        elapsed_ms = int((time.monotonic() - started) * 1000)

        if 300 <= resp.status_code < 400:
            return DifyDiagnosisOutcome(
                status="degraded",
                elapsed_ms=elapsed_ms,
                degraded_code="upstream_http_error",
                degraded_message=(
                    f"Dify 服务返回重定向（HTTP {resp.status_code}），出于安全策略已禁止自动跳转，请核对 Dify Base URL"
                ),
            )

        if resp.status_code >= 400:
            if resp.status_code in (401, 403):
                msg = f"Dify 鉴权失败（HTTP {resp.status_code}），请检查后端 DIFY_API_KEY 配置"
            elif resp.status_code == 429:
                msg = "Dify 上游触发限流（HTTP 429），请稍后重试"
            else:
                msg = f"Dify 服务返回异常状态（HTTP {resp.status_code}），请检查 Dify Workflow 状态与日志"
            return DifyDiagnosisOutcome(
                status="degraded",
                elapsed_ms=elapsed_ms,
                degraded_code="upstream_http_error",
                degraded_message=msg,
                raw_output_preview=sanitize_preview_text(
                    resp.text,
                    max_len=500,
                    extra_secrets=extra_secrets,
                ),
            )

        try:
            body = resp.json()
        except ValueError:
            return DifyDiagnosisOutcome(
                status="degraded",
                elapsed_ms=elapsed_ms,
                degraded_code="invalid_json_output",
                degraded_message="Dify 响应体不是合法 JSON，请检查 DIFY_BASE_URL 是否指向正确的 Dify API 入口",
                raw_output_preview=sanitize_preview_text(
                    resp.text,
                    max_len=500,
                    extra_secrets=extra_secrets,
                ),
            )

        if not isinstance(body, dict):
            return DifyDiagnosisOutcome(
                status="degraded",
                elapsed_ms=elapsed_ms,
                degraded_code="invalid_json_output",
                degraded_message="Dify 响应结构不符合预期，请检查 Workflow 配置",
                raw_output_preview=sanitize_preview_text(
                    str(body),
                    max_len=500,
                    extra_secrets=extra_secrets,
                ),
            )

        data = body.get("data") if isinstance(body.get("data"), dict) else {}
        workflow_run_id = body.get("workflow_run_id") or data.get("id")
        workflow_run_id_str = (
            sanitize_preview_text(
                str(workflow_run_id),
                max_len=128,
                extra_secrets=extra_secrets,
            )
            if workflow_run_id
            else None
        )

        wf_status = str(data.get("status") or "").strip().lower()
        if wf_status in ("failed", "stopped"):
            err_hint = sanitize_preview_text(
                str(data.get("error") or ""),
                max_len=200,
                extra_secrets=extra_secrets,
            )
            return DifyDiagnosisOutcome(
                status="degraded",
                elapsed_ms=elapsed_ms,
                workflow_run_id=workflow_run_id_str,
                degraded_code="workflow_failed",
                degraded_message=(
                    f"Dify Workflow 执行失败：{err_hint}"
                    if err_hint
                    else "Dify Workflow 执行失败，请在 Dify 控制台检查节点日志"
                ),
            )

        parsed_result, raw_candidate = parse_dify_workflow_outputs(data.get("outputs"))
        if parsed_result is None:
            return DifyDiagnosisOutcome(
                status="degraded",
                elapsed_ms=elapsed_ms,
                workflow_run_id=workflow_run_id_str,
                degraded_code="invalid_json_output",
                degraded_message="Dify 输出无法解析为预期 5 段诊断 JSON，请检查 Workflow Prompt 与输出节点配置",
                raw_output_preview=sanitize_preview_text(
                    raw_candidate if raw_candidate is not None else resp.text,
                    max_len=500,
                    extra_secrets=extra_secrets,
                ),
            )

        return DifyDiagnosisOutcome(
            status="ok",
            elapsed_ms=elapsed_ms,
            workflow_run_id=workflow_run_id_str,
            result=_sanitize_diagnosis_result(parsed_result, extra_secrets=extra_secrets),
        )

    async def test_connection(
        self,
        *,
        base_url: str,
        api_key: str,
        timeout_seconds: float = _MAX_CONNECTION_TEST_TIMEOUT_SECONDS,
    ) -> DifyConnectionTestOutcome:
        """只读探测 Dify 应用元信息（GET /parameters），零 LLM Token 消耗，显式禁重定向与超时硬上限 10s。"""
        normalized_base, url_err = validate_and_normalize_dify_base_url(base_url)
        if not normalized_base:
            return DifyConnectionTestOutcome(
                ok=False,
                http_status=None,
                elapsed_ms=0,
                normalized_base_url="",
                message=url_err or "Dify Base URL 格式非法或被安全策略禁止",
                error_code="invalid_config",
            )

        cleaned_key = (api_key or "").strip()
        if not cleaned_key:
            return DifyConnectionTestOutcome(
                ok=False,
                http_status=None,
                elapsed_ms=0,
                normalized_base_url=normalized_base,
                message="未检测到可用的 Dify API Key，请先输入密钥或保存后再测试连通性",
                error_code="invalid_config",
            )

        probe_timeout = min(
            max(float(timeout_seconds), 1.0),
            _MAX_CONNECTION_TEST_TIMEOUT_SECONDS,
        )
        endpoint = f"{normalized_base}/parameters"
        headers = {"Authorization": f"Bearer {cleaned_key}"}
        started = time.monotonic()

        try:
            async with asyncio.timeout(probe_timeout):
                async with httpx.AsyncClient(
                    timeout=httpx.Timeout(probe_timeout),
                    trust_env=False,
                    follow_redirects=False,
                ) as client:
                    resp = await client.get(endpoint, headers=headers)
        except (httpx.TimeoutException, asyncio.TimeoutError, TimeoutError):
            elapsed_ms = int((time.monotonic() - started) * 1000)
            return DifyConnectionTestOutcome(
                ok=False,
                http_status=None,
                elapsed_ms=elapsed_ms,
                normalized_base_url=normalized_base,
                message=f"连接 Dify 超时（超过 {probe_timeout:g} 秒），请检查地址、端口与网络连通性",
                error_code="timeout",
            )
        except httpx.HTTPError:
            elapsed_ms = int((time.monotonic() - started) * 1000)
            return DifyConnectionTestOutcome(
                ok=False,
                http_status=None,
                elapsed_ms=elapsed_ms,
                normalized_base_url=normalized_base,
                message="无法连接到 Dify 服务，请确认 Base URL、端口与容器网络可达",
                error_code="network_error",
            )

        elapsed_ms = int((time.monotonic() - started) * 1000)

        if 300 <= resp.status_code < 400:
            return DifyConnectionTestOutcome(
                ok=False,
                http_status=resp.status_code,
                elapsed_ms=elapsed_ms,
                normalized_base_url=normalized_base,
                message=(
                    f"目标地址返回重定向（HTTP {resp.status_code}），出于安全策略已禁止自动跳转，请填写最终直连 API 地址"
                ),
                error_code="redirect_blocked",
            )

        if resp.status_code in (401, 403):
            return DifyConnectionTestOutcome(
                ok=False,
                http_status=resp.status_code,
                elapsed_ms=elapsed_ms,
                normalized_base_url=normalized_base,
                message=f"Dify 鉴权失败（HTTP {resp.status_code}），请核对 Workflow App API Key 是否有效",
                error_code="auth_failed",
            )

        if resp.status_code == 404:
            return DifyConnectionTestOutcome(
                ok=False,
                http_status=404,
                elapsed_ms=elapsed_ms,
                normalized_base_url=normalized_base,
                message="Dify 接口返回 404，请确认 Base URL 是否指向 Dify API 入口（如 https://api.dify.ai/v1）",
                error_code="upstream_http_error",
            )

        if resp.status_code >= 400:
            return DifyConnectionTestOutcome(
                ok=False,
                http_status=resp.status_code,
                elapsed_ms=elapsed_ms,
                normalized_base_url=normalized_base,
                message=f"Dify 服务返回异常状态（HTTP {resp.status_code}），请检查 Dify 服务状态与 Workflow 发布状态",
                error_code="upstream_http_error",
            )

        try:
            body = resp.json()
        except ValueError:
            body = None
        if not isinstance(body, dict):
            return DifyConnectionTestOutcome(
                ok=False,
                http_status=resp.status_code,
                elapsed_ms=elapsed_ms,
                normalized_base_url=normalized_base,
                message="目标地址返回 200 但响应非预期 Dify JSON，请确认 Base URL 是否指向正确的 Dify API",
                error_code="invalid_response",
            )

        return DifyConnectionTestOutcome(
            ok=True,
            http_status=resp.status_code,
            elapsed_ms=elapsed_ms,
            normalized_base_url=normalized_base,
            message="连接 Dify 成功，API Key 鉴权通过且应用接口可访问",
            error_code=None,
        )


dify_client = DifyClient()
