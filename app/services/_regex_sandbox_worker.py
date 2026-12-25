"""
纯标准库正则沙箱子进程 worker（零 app.* / 零三方依赖）。

设计目标：
- 由父进程通过 `sys.executable -I -S <本脚本>` 启动，完全跳过 site-packages 与 app.* 模块加载；
- 启动就绪后立即向 stdout 输出 `READY\n` 握手行，父进程收到后再开始计算正则执行超时预算；
- 通过二进制 UTF-8/ASCII JSON 经 stdin/stdout 通信，避免环境变量与区域编码干扰；
- 同时作为正则校验、回复判定、延迟解析与命名捕获组提取的纯标准库核心实现，由
  `app/services/regex_matcher.py` 原样重导出以保证 100% 向后兼容。
"""

import json
import re
import sys
import unicodedata
from typing import Any, Optional

MAX_REGEX_LENGTH = 300
MAX_SAMPLE_TEXT_LENGTH = 2000

# 静态检测明显灾难性回溯（嵌套量词，如 (a+)+, (a*)+, ([^x]+)*, (\w+){2,}）
_NESTED_QUANTIFIER_RE = re.compile(
    r"\((?:[^()\\]|\\.)*[+*](?:[^()\\]|\\.)*\)\s*(?:[+*]|\{\s*\d+\s*,)"
)

READY_MARKER = b"READY"


class RegexValidationError(ValueError):
    """正则校验失败或存在高危回溯风险。"""


def validate_regex_pattern(pattern: str, *, allow_unsafe_nested: bool = False) -> None:
    if not isinstance(pattern, str) or not pattern:
        raise RegexValidationError("正则表达式不能为空")
    if len(pattern) > MAX_REGEX_LENGTH:
        raise RegexValidationError(f"正则表达式长度超出上限（最大 {MAX_REGEX_LENGTH} 字符）")
    if not allow_unsafe_nested and _NESTED_QUANTIFIER_RE.search(pattern):
        raise RegexValidationError("检测到高危嵌套量词正则，存在 ReDoS 回溯风险，已拒绝")
    try:
        re.compile(pattern)
    except re.error as exc:
        raise RegexValidationError(f"正则语法错误: {exc}") from exc


def _normalize_keywords(keywords: Optional[list[str] | str]) -> list[str]:
    if not keywords:
        return []
    if isinstance(keywords, str):
        return [item.strip() for item in re.split(r"[,，\n]+", keywords) if item.strip()]
    return [str(item).strip() for item in keywords if str(item).strip()]


def evaluate_reply_text(
    sample_text: str,
    *,
    extract_vars: Optional[dict[str, str]] = None,
    required_vars: Optional[list[str]] = None,
    success_keywords: Optional[list[str]] = None,
    failure_keywords: Optional[list[str]] = None,
    human_verify_keywords: Optional[list[str]] = None,
    quota_exhausted_keywords: Optional[list[str]] = None,
    quota_exhausted_regex: Optional[str] = None,
    retry_keywords: Optional[list[str]] = None,
    allow_unsafe_nested: bool = False,
) -> dict[str, Any]:
    """
    按既定优先级判定 Bot 回复：
    1. human_verify_keywords -> human_verify（绝对最高优先级）
    2. quota_exhausted_keywords / quota_exhausted_regex -> quota_exhausted（不提取变量，防上下文污染）
    3. retry_keywords -> retry（不提取变量，防上下文污染）
    4. failure_keywords -> failure
    5. extract_vars + required_vars -> extract_failed（缺必填变量）
    6. success_keywords -> success / no_match（未配置则视为 success）
    """
    text = (sample_text or "")[:MAX_SAMPLE_TEXT_LENGTH]
    hv_kws = _normalize_keywords(human_verify_keywords)
    quota_kws = _normalize_keywords(quota_exhausted_keywords)
    retry_kws = _normalize_keywords(retry_keywords)
    fail_kws = _normalize_keywords(failure_keywords)
    succ_kws = _normalize_keywords(success_keywords)
    extract_map = dict(extract_vars or {})
    req_vars = [str(v) for v in (required_vars or []) if str(v)]

    extracted: dict[str, str] = {}
    errors: list[str] = []
    matched_keywords: list[str] = []

    # 1. 反挂机关键词最高优先级
    for kw in hv_kws:
        if kw in text:
            matched_keywords.append(kw)
    if matched_keywords:
        return {
            "matched_status": "human_verify",
            "extracted_vars": {},
            "missing_required_vars": [],
            "matched_keywords": matched_keywords,
            "matched_quota_regex": None,
            "errors": [],
        }

    # 2. Bot 当日/周期次数已满判定（次于 P1 反挂机，高于 retry / failure / success；严禁发布提取变量）
    for kw in quota_kws:
        if kw in text:
            matched_keywords.append(kw)
    if matched_keywords:
        return {
            "matched_status": "quota_exhausted",
            "extracted_vars": {},
            "missing_required_vars": [],
            "matched_keywords": matched_keywords,
            "matched_quota_regex": None,
            "errors": [],
        }
    if quota_exhausted_regex is not None:
        q_pat = str(quota_exhausted_regex)
        if not q_pat.strip():
            return {
                "matched_status": "error",
                "extracted_vars": {},
                "missing_required_vars": [v for v in req_vars],
                "matched_keywords": [],
                "matched_quota_regex": None,
                "errors": ["quota_exhausted_regex: 正则表达式不能为空白字符串"],
            }
        try:
            validate_regex_pattern(q_pat, allow_unsafe_nested=allow_unsafe_nested)
        except RegexValidationError as exc:
            return {
                "matched_status": "error",
                "extracted_vars": {},
                "missing_required_vars": [v for v in req_vars],
                "matched_keywords": [],
                "matched_quota_regex": None,
                "errors": [f"quota_exhausted_regex: {exc}"],
            }
        q_match = re.search(q_pat, text)
        if q_match:
            return {
                "matched_status": "quota_exhausted",
                "extracted_vars": {},
                "missing_required_vars": [],
                "matched_keywords": [],
                "matched_quota_regex": q_match.group(0),
                "errors": [],
            }

    # 3. 占用/可重试提示关键词（次于次数已满，高于宽泛失败词；严禁发布提取变量）
    for kw in retry_kws:
        if kw in text:
            matched_keywords.append(kw)
    if matched_keywords:
        return {
            "matched_status": "retry",
            "extracted_vars": {},
            "missing_required_vars": [],
            "matched_keywords": matched_keywords,
            "matched_quota_regex": None,
            "errors": [],
        }

    # 4. 失败关键词
    for kw in fail_kws:
        if kw in text:
            matched_keywords.append(kw)
    if matched_keywords:
        return {
            "matched_status": "failure",
            "extracted_vars": {},
            "missing_required_vars": [],
            "matched_keywords": matched_keywords,
            "matched_quota_regex": None,
            "errors": [],
        }

    # 5. 正则提取变量
    for var_name, pattern in extract_map.items():
        try:
            validate_regex_pattern(pattern, allow_unsafe_nested=allow_unsafe_nested)
        except RegexValidationError as exc:
            errors.append(f"{var_name}: {exc}")
            continue
        match = re.search(pattern, text)
        if match:
            if match.lastindex and match.lastindex >= 1:
                val = match.group(1)
            else:
                val = match.group(0)
            # CR-C03：拒绝空串/纯空白捕获满足 required_vars
            if val is not None and val.strip():
                extracted[var_name] = val.strip()

    if errors:
        return {
            "matched_status": "error",
            "extracted_vars": extracted,
            "missing_required_vars": [v for v in req_vars if v not in extracted],
            "matched_keywords": [],
            "matched_quota_regex": None,
            "errors": errors,
        }

    missing_required = [v for v in req_vars if v not in extracted]
    if missing_required:
        return {
            "matched_status": "extract_failed",
            "extracted_vars": extracted,
            "missing_required_vars": missing_required,
            "matched_keywords": [],
            "matched_quota_regex": None,
            "errors": [],
        }

    # 6. 成功关键词
    if succ_kws:
        for kw in succ_kws:
            if kw in text:
                matched_keywords.append(kw)
        if matched_keywords:
            return {
                "matched_status": "success",
                "extracted_vars": extracted,
                "missing_required_vars": [],
                "matched_keywords": matched_keywords,
                "matched_quota_regex": None,
                "errors": [],
            }
        return {
            "matched_status": "no_match",
            "extracted_vars": extracted,
            "missing_required_vars": [],
            "matched_keywords": [],
            "matched_quota_regex": None,
            "errors": [],
        }

    return {
        "matched_status": "success",
        "extracted_vars": extracted,
        "missing_required_vars": [],
        "matched_keywords": [],
        "matched_quota_regex": None,
        "errors": [],
    }


def compute_retry_delay_seconds(
    reply_text: str,
    *,
    retry_delay_regex: Optional[str] = None,
    retry_delay_unit: str = "minutes",
    buffer_seconds: float = 30.0,
    default_delay_seconds: float = 150.0,
    max_delay_seconds: float = 600.0,
    allow_unsafe_nested: bool = False,
) -> tuple[float, Optional[int]]:
    """
    从命中 retry_keywords 的 Bot 回复中解析延迟等待秒数（纯同步核心，供子进程沙箱与单测调用）。
    - 依据 match.re.groups 判断是否声明捕获组：声明了捕获组则严取 group(1)（None 直接走兜底，不回退 group(0)）；
    - 仅接受纯数字正整数，先消除前导零（全零走兜底，有效数字 >9 位直接防溢出钳位至 max_delay_seconds）；
    - 解析失败或未配正则时回退 default_delay_seconds，并最终钳位到 [1.0, max_delay_seconds]。
    """
    text = (reply_text or "")[:MAX_SAMPLE_TEXT_LENGTH]
    unit_mult = 60.0 if retry_delay_unit == "minutes" else 1.0
    eff_buf = max(0.0, float(buffer_seconds))
    eff_def = max(1.0, float(default_delay_seconds))
    eff_max = max(eff_def, float(max_delay_seconds))
    fallback = min(max(eff_def, 1.0), eff_max)

    if not retry_delay_regex or not str(retry_delay_regex).strip():
        return fallback, None

    pattern = str(retry_delay_regex)
    validate_regex_pattern(pattern, allow_unsafe_nested=allow_unsafe_nested)
    match = re.search(pattern, text)
    if not match:
        return fallback, None

    if match.re.groups >= 1:
        raw = match.group(1)
    else:
        raw = match.group(0)
    if raw is None:
        return fallback, None

    cleaned = raw.strip()
    if not cleaned:
        return fallback, None

    ascii_digits: list[str] = []
    for ch in cleaned:
        try:
            d = unicodedata.decimal(ch)
        except ValueError:
            return fallback, None
        ascii_digits.append(str(d))

    normalized = "".join(ascii_digits).lstrip("0")
    if not normalized:
        # 全零（含 ASCII "0"、全角 "０" 等 Unicode 十进制零）统一走兜底
        return fallback, None
    if len(normalized) > 9:
        # 有效位数超过 9 位必远超 3600s 上限，先防浮点溢出直接钳位
        return eff_max, None

    val = int(normalized)
    computed = val * unit_mult + eff_buf
    return min(max(computed, 1.0), eff_max), val


def _handle_sandbox_request(request: dict[str, Any]) -> dict[str, Any]:
    """按 op 分发沙箱任务，返回结构化 JSON 响应字典。"""
    op = request.get("op")
    payload = request.get("payload")
    if not isinstance(payload, dict):
        return {"ok": False, "error": "沙箱请求缺少有效 payload"}

    if op == "retry_delay":
        delay_secs, parsed_val = compute_retry_delay_seconds(
            payload["reply_text"],
            retry_delay_regex=payload.get("retry_delay_regex"),
            retry_delay_unit=payload.get("retry_delay_unit", "minutes"),
            buffer_seconds=payload.get("buffer_seconds", 30.0),
            default_delay_seconds=payload.get("default_delay_seconds", 150.0),
            max_delay_seconds=payload.get("max_delay_seconds", 600.0),
            allow_unsafe_nested=payload.get("allow_unsafe_nested", False),
        )
        return {"ok": True, "delay_seconds": delay_secs, "parsed_value": parsed_val}

    if op == "match":
        pattern = payload["pattern"]
        validate_regex_pattern(
            pattern, allow_unsafe_nested=payload.get("allow_unsafe_nested", False)
        )
        match = re.search(pattern, payload["text"])
        return {"ok": True, "matched": match.group(0) if match else None}

    if op == "finditer_named_groups":
        pattern = payload["pattern"]
        required_groups = tuple(payload.get("required_groups") or ())
        max_matches = int(payload.get("max_matches", 200))
        validate_regex_pattern(
            pattern, allow_unsafe_nested=payload.get("allow_unsafe_nested", False)
        )
        compiled = re.compile(pattern)
        missing_groups = [g for g in required_groups if g not in compiled.groupindex]
        if missing_groups:
            return {
                "ok": False,
                "error": f"正则缺少必需命名捕获组: {', '.join(missing_groups)}",
            }
        items: list[dict[str, str]] = []
        for match in compiled.finditer(payload["text"]):
            row = {g: (match.group(g) or "").strip() for g in required_groups}
            items.append(row)
            if len(items) >= max_matches:
                break
        return {"ok": True, "items": items}

    if op == "batch_search_patterns":
        text = payload["text"]
        patterns = list(payload.get("patterns") or [])
        allow_unsafe_nested = bool(payload.get("allow_unsafe_nested", False))
        hits: list[bool] = []
        for pat in patterns:
            validate_regex_pattern(pat, allow_unsafe_nested=allow_unsafe_nested)
            compiled = re.compile(pat)
            hits.append(compiled.search(text) is not None)
        return {"ok": True, "hits": hits}

    if op == "finditer_single_group":
        pattern = payload["pattern"]
        preferred_group = str(payload.get("preferred_group") or "handle")
        max_matches = int(payload.get("max_matches", 100))
        validate_regex_pattern(
            pattern, allow_unsafe_nested=payload.get("allow_unsafe_nested", False)
        )
        compiled = re.compile(pattern)
        has_preferred = preferred_group in compiled.groupindex
        single_items: list[str] = []
        for match in compiled.finditer(payload["text"]):
            if has_preferred:
                raw_val = match.group(preferred_group)
            elif compiled.groups >= 1:
                raw_val = match.group(1)
            else:
                raw_val = match.group(0)
            cleaned = (raw_val or "").strip()
            if cleaned:
                single_items.append(cleaned)
                if len(single_items) >= max_matches:
                    break
        return {"ok": True, "items": single_items}

    if op == "test_regex":
        res = evaluate_reply_text(
            payload["sample_text"],
            extract_vars=payload.get("extract_vars"),
            required_vars=payload.get("required_vars"),
            success_keywords=payload.get("success_keywords"),
            failure_keywords=payload.get("failure_keywords"),
            human_verify_keywords=payload.get("human_verify_keywords"),
            quota_exhausted_keywords=payload.get("quota_exhausted_keywords"),
            quota_exhausted_regex=payload.get("quota_exhausted_regex"),
            retry_keywords=payload.get("retry_keywords"),
            allow_unsafe_nested=payload.get("allow_unsafe_nested", False),
        )
        res["retry_delay_seconds"] = None
        res["parsed_retry_delay_value"] = None
        if res.get("matched_status") == "retry":
            delay_secs, parsed_val = compute_retry_delay_seconds(
                payload["sample_text"],
                retry_delay_regex=payload.get("retry_delay_regex"),
                retry_delay_unit=payload.get("retry_delay_unit", "minutes"),
                buffer_seconds=payload.get("retry_delay_buffer_seconds", 30.0),
                default_delay_seconds=payload.get("retry_default_delay_seconds", 150.0),
                max_delay_seconds=payload.get("retry_max_delay_seconds", 600.0),
                allow_unsafe_nested=payload.get("allow_unsafe_nested", False),
            )
            res["retry_delay_seconds"] = delay_secs
            res["parsed_retry_delay_value"] = parsed_val
        return {"ok": True, "result": res}

    return {"ok": False, "error": f"不支持的沙箱操作: {op}"}


def main() -> int:
    # 先发送 READY 握手行并立刻刷新，确保父进程仅在解释器就绪后才开始计算正则执行超时
    stdout_buf = sys.stdout.buffer
    stdout_buf.write(READY_MARKER + b"\n")
    stdout_buf.flush()

    raw_input = sys.stdin.buffer.read()
    if not raw_input.strip():
        response: dict[str, Any] = {"ok": False, "error": "沙箱请求为空"}
    else:
        try:
            request = json.loads(raw_input.decode("utf-8"))
            if not isinstance(request, dict):
                response = {"ok": False, "error": "沙箱请求格式无效"}
            else:
                response = _handle_sandbox_request(request)
        except Exception as exc:
            response = {"ok": False, "error": str(exc)}

    stdout_buf.write(json.dumps(response, ensure_ascii=True).encode("ascii") + b"\n")
    stdout_buf.flush()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
