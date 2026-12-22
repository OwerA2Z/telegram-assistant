import asyncio
import multiprocessing
import re
from typing import Any, Optional

from app.core.config import get_settings

MAX_REGEX_LENGTH = 300
MAX_SAMPLE_TEXT_LENGTH = 2000

# 静态检测明显灾难性回溯（嵌套量词，如 (a+)+, (a*)+, ([^x]+)*, (\w+){2,}）
_NESTED_QUANTIFIER_RE = re.compile(
    r"\((?:[^()\\]|\\.)*[+*](?:[^()\\]|\\.)*\)\s*(?:[+*]|\{\s*\d+\s*,)"
)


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
    allow_unsafe_nested: bool = False,
) -> dict[str, Any]:
    """
    按既定优先级判定 Bot 回复：
    1. human_verify_keywords -> human_verify
    2. failure_keywords -> failure
    3. extract_vars + required_vars -> extract_failed（缺必填变量）
    4. success_keywords -> success / no_match（未配置则视为 success）
    """
    text = (sample_text or "")[:MAX_SAMPLE_TEXT_LENGTH]
    hv_kws = _normalize_keywords(human_verify_keywords)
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
            "errors": [],
        }

    # 2. 失败关键词
    for kw in fail_kws:
        if kw in text:
            matched_keywords.append(kw)
    if matched_keywords:
        return {
            "matched_status": "failure",
            "extracted_vars": {},
            "missing_required_vars": [],
            "matched_keywords": matched_keywords,
            "errors": [],
        }

    # 3. 正则提取变量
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
            "errors": errors,
        }

    missing_required = [v for v in req_vars if v not in extracted]
    if missing_required:
        return {
            "matched_status": "extract_failed",
            "extracted_vars": extracted,
            "missing_required_vars": missing_required,
            "matched_keywords": [],
            "errors": [],
        }

    # 4. 成功关键词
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
                "errors": [],
            }
        return {
            "matched_status": "no_match",
            "extracted_vars": extracted,
            "missing_required_vars": [],
            "matched_keywords": [],
            "errors": [],
        }

    return {
        "matched_status": "success",
        "extracted_vars": extracted,
        "missing_required_vars": [],
        "matched_keywords": [],
        "errors": [],
    }


def _subprocess_worker(payload: dict[str, Any], result_queue: Any) -> None:
    try:
        res = evaluate_reply_text(
            payload["sample_text"],
            extract_vars=payload.get("extract_vars"),
            required_vars=payload.get("required_vars"),
            success_keywords=payload.get("success_keywords"),
            failure_keywords=payload.get("failure_keywords"),
            human_verify_keywords=payload.get("human_verify_keywords"),
            allow_unsafe_nested=payload.get("allow_unsafe_nested", False),
        )
        result_queue.put({"ok": True, "result": res})
    except Exception as exc:
        result_queue.put({"ok": False, "error": str(exc)})


async def test_regex_in_subprocess(
    sample_text: str,
    *,
    extract_vars: Optional[dict[str, str]] = None,
    required_vars: Optional[list[str]] = None,
    success_keywords: Optional[list[str]] = None,
    failure_keywords: Optional[list[str]] = None,
    human_verify_keywords: Optional[list[str]] = None,
    timeout_seconds: Optional[float] = None,
    allow_unsafe_nested: bool = False,
) -> dict[str, Any]:
    """在独立可强杀子进程执行正则测试，防止恶意回溯阻塞主事件循环。"""
    timeout = (
        timeout_seconds
        if timeout_seconds is not None
        else get_settings().REGEX_TEST_TIMEOUT_SECONDS
    )
    # 先快速做静态预检（若未显式放行），常规非法语法无需起子进程
    extract_map = dict(extract_vars or {})
    pre_errors: list[str] = []
    for var_name, pattern in extract_map.items():
        try:
            validate_regex_pattern(pattern, allow_unsafe_nested=allow_unsafe_nested)
        except RegexValidationError as exc:
            pre_errors.append(f"{var_name}: {exc}")
    if pre_errors:
        return {
            "matched_status": "error",
            "extracted_vars": {},
            "missing_required_vars": [v for v in (required_vars or [])],
            "matched_keywords": [],
            "errors": pre_errors,
        }

    ctx = multiprocessing.get_context("spawn")
    queue = ctx.Queue(maxsize=1)
    payload = {
        "sample_text": (sample_text or "")[:MAX_SAMPLE_TEXT_LENGTH],
        "extract_vars": extract_map,
        "required_vars": list(required_vars or []),
        "success_keywords": list(success_keywords or []),
        "failure_keywords": list(failure_keywords or []),
        "human_verify_keywords": list(human_verify_keywords or []),
        "allow_unsafe_nested": allow_unsafe_nested,
    }
    proc = ctx.Process(target=_subprocess_worker, args=(payload, queue), daemon=True)
    proc.start()

    loop = asyncio.get_running_loop()
    deadline = loop.time() + max(timeout, 0.05)

    try:
        while proc.is_alive():
            if loop.time() >= deadline:
                proc.terminate()
                await asyncio.to_thread(proc.join, 0.5)
                if proc.is_alive():
                    proc.kill()
                    await asyncio.to_thread(proc.join, 0.5)
                return {
                    "matched_status": "timeout",
                    "extracted_vars": {},
                    "missing_required_vars": [v for v in (required_vars or [])],
                    "matched_keywords": [],
                    "errors": [f"正则匹配超时（>{timeout}s），已强杀保护主事件循环"],
                }
            await asyncio.sleep(0.02)

        await asyncio.to_thread(proc.join, 0.2)
        if not queue.empty():
            msg = queue.get_nowait()
            if msg.get("ok"):
                return msg["result"]
            return {
                "matched_status": "error",
                "extracted_vars": {},
                "missing_required_vars": [v for v in (required_vars or [])],
                "matched_keywords": [],
                "errors": [msg.get("error", "正则执行失败")],
            }
        return {
            "matched_status": "error",
            "extracted_vars": {},
            "missing_required_vars": [v for v in (required_vars or [])],
            "matched_keywords": [],
            "errors": ["正则测试子进程异常退出"],
        }
    finally:
        if proc.is_alive():
            proc.kill()
            await asyncio.to_thread(proc.join, 0.2)
        try:
            queue.close()
        except Exception:
            pass
