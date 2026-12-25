import asyncio
import json
from pathlib import Path
import re
import sys
from typing import Any, Optional

from app.core.config import get_settings
from app.services._regex_sandbox_worker import (
    MAX_REGEX_LENGTH,
    MAX_SAMPLE_TEXT_LENGTH,
    READY_MARKER as _SUBPROCESS_READY_MARKER,
    RegexValidationError,
    _NESTED_QUANTIFIER_RE,
    _normalize_keywords,
    compute_retry_delay_seconds,
    evaluate_reply_text,
    validate_regex_pattern,
)

# 独立纯标准库 worker 路径：通过 `python -I -S` 启动，不导入 app.* 与任何三方依赖
_SANDBOX_WORKER_PATH = Path(__file__).resolve().with_name("_regex_sandbox_worker.py")
# 子进程解释器冷启动握手宽限（独立于正则匹配超时预算，防低配 VPS / 容器抖动误杀）
_SUBPROCESS_STARTUP_TIMEOUT_SECONDS = 5.0
_SUBPROCESS_TERM_GRACE_SECONDS = 0.2
_SUBPROCESS_KILL_WAIT_SECONDS = 1.0

__all__ = [
    "MAX_REGEX_LENGTH",
    "MAX_SAMPLE_TEXT_LENGTH",
    "RegexValidationError",
    "validate_regex_pattern",
    "evaluate_reply_text",
    "compute_retry_delay_seconds",
    "compute_retry_delay_in_subprocess",
    "match_regex_in_subprocess",
    "finditer_named_groups_in_subprocess",
    "batch_search_patterns_in_subprocess",
    "finditer_single_group_in_subprocess",
    "test_regex_in_subprocess",
]


async def _terminate_and_reap_process(
    proc: asyncio.subprocess.Process,
    *,
    force: bool = False,
) -> None:
    """强杀并回收沙箱子进程，关闭残留 stdin 管道，防止僵尸进程与 FD 泄漏。"""
    if proc.stdin is not None:
        try:
            proc.stdin.close()
        except Exception:
            pass

    if proc.returncode is not None:
        return

    if not force:
        try:
            proc.terminate()
        except ProcessLookupError:
            pass
        try:
            await asyncio.wait_for(proc.wait(), timeout=_SUBPROCESS_TERM_GRACE_SECONDS)
            return
        except (asyncio.TimeoutError, TimeoutError):
            pass

    if proc.returncode is None:
        try:
            proc.kill()
        except ProcessLookupError:
            pass
        try:
            await asyncio.wait_for(proc.wait(), timeout=_SUBPROCESS_KILL_WAIT_SECONDS)
        except (asyncio.TimeoutError, TimeoutError):
            pass


async def _run_regex_sandbox_op(
    op: str,
    payload: dict[str, Any],
    *,
    timeout_seconds: float,
    startup_timeout_seconds: Optional[float] = None,
) -> tuple[str, Optional[dict[str, Any]], Optional[str]]:
    """
    在轻量级纯标准库隔离子进程（`python -I -S`）中执行正则任务：
    1. 先等待子进程输出 `READY\n` 握手行（独立启动宽限），避免冷启动开销挤占正则超时预算；
    2. 握手完成后再开始计正则执行超时，通过 `communicate()` 并发收发 stdin/stdout/stderr 防管道阻塞；
    3. 发生执行超时、启动超时或任务取消（CancelledError）时立即强杀并 `wait()` 回收，杜绝僵尸进程。

    返回值：(status, message, error_detail)
    - status == "ok": message 为 worker 返回的 dict
    - status == "timeout": 正则执行阶段真实超时并已强杀
    - status == "worker_error": worker 捕获到的业务/校验错误
    - status == "process_error": 子进程启动失败、握手超时或异常退出
    """
    startup_timeout = (
        float(startup_timeout_seconds)
        if startup_timeout_seconds is not None
        else max(float(_SUBPROCESS_STARTUP_TIMEOUT_SECONDS), 0.1)
    )
    exec_timeout = max(float(timeout_seconds), 0.05)

    try:
        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            "-I",
            "-S",
            str(_SANDBOX_WORKER_PATH),
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
    except OSError as exc:
        return "process_error", None, f"沙箱子进程启动失败: {exc}"

    try:
        assert proc.stdout is not None and proc.stdin is not None
        # 阶段一：等待纯标准库子进程完成解释器初始化并发送 READY 握手行
        try:
            ready_line = await asyncio.wait_for(
                proc.stdout.readline(),
                timeout=startup_timeout,
            )
        except (asyncio.TimeoutError, TimeoutError):
            await _terminate_and_reap_process(proc, force=False)
            return "process_error", None, f"沙箱子进程启动超时（>{startup_timeout}s）"

        if ready_line.strip() != _SUBPROCESS_READY_MARKER:
            await _terminate_and_reap_process(proc, force=True)
            return "process_error", None, "沙箱子进程启动握手失败"

        # 阶段二：仅对正则执行阶段计超时，采用纯 ASCII JSON 通信避免编码兼容问题
        request_bytes = json.dumps(
            {"op": op, "payload": payload},
            ensure_ascii=True,
        ).encode("ascii")

        try:
            stdout_bytes, stderr_bytes = await asyncio.wait_for(
                proc.communicate(input=request_bytes),
                timeout=exec_timeout,
            )
        except (asyncio.TimeoutError, TimeoutError):
            await _terminate_and_reap_process(proc, force=False)
            return "timeout", None, None

        raw_out = stdout_bytes.decode("utf-8", errors="replace").strip()
        if not raw_out:
            err_detail = stderr_bytes.decode("utf-8", errors="replace").strip()
            return "process_error", None, err_detail or "沙箱子进程异常退出"

        try:
            msg = json.loads(raw_out)
        except json.JSONDecodeError as exc:
            return "process_error", None, f"沙箱子进程返回非法 JSON: {exc}"

        if not isinstance(msg, dict):
            return "process_error", None, "沙箱子进程返回结构异常"

        if msg.get("ok"):
            return "ok", msg, None
        return "worker_error", None, str(msg.get("error") or "正则执行失败")
    finally:
        # 含 asyncio.CancelledError 在内的任何异常出口均立即强杀并回收子进程
        if proc.returncode is None:
            await _terminate_and_reap_process(proc, force=True)


async def compute_retry_delay_in_subprocess(
    reply_text: str,
    *,
    retry_delay_regex: Optional[str] = None,
    retry_delay_unit: str = "minutes",
    buffer_seconds: float = 30.0,
    default_delay_seconds: float = 150.0,
    max_delay_seconds: float = 600.0,
    timeout_seconds: Optional[float] = None,
    allow_unsafe_nested: bool = False,
) -> tuple[float, Optional[int]]:
    """
    运行期有界防 ReDoS 解析占用等待秒数：
    - 未配置正则时直接返回兜底值；
    - 配置正则时先静态校验再于独立可强杀纯标准库子进程执行，超时或异常立即强杀并安全回退兜底值，绝不阻塞主事件循环。
    """
    from loguru import logger

    eff_def = max(1.0, float(default_delay_seconds))
    eff_max = max(eff_def, float(max_delay_seconds))
    fallback = min(max(eff_def, 1.0), eff_max)

    if not retry_delay_regex or not str(retry_delay_regex).strip():
        return fallback, None

    pattern = str(retry_delay_regex)
    try:
        validate_regex_pattern(pattern, allow_unsafe_nested=allow_unsafe_nested)
    except RegexValidationError as exc:
        logger.warning(f"retry_delay_regex 静态预检失败，已回退兜底时长 {fallback}s: {exc}")
        return fallback, None

    timeout = (
        timeout_seconds
        if timeout_seconds is not None
        else get_settings().REGEX_TEST_TIMEOUT_SECONDS
    )

    payload = {
        "reply_text": (reply_text or "")[:MAX_SAMPLE_TEXT_LENGTH],
        "retry_delay_regex": pattern,
        "retry_delay_unit": retry_delay_unit,
        "buffer_seconds": float(buffer_seconds),
        "default_delay_seconds": eff_def,
        "max_delay_seconds": eff_max,
        "allow_unsafe_nested": allow_unsafe_nested,
    }
    status, msg, err_detail = await _run_regex_sandbox_op(
        "retry_delay",
        payload,
        timeout_seconds=timeout,
    )
    if status == "ok" and msg is not None:
        return float(msg["delay_seconds"]), msg.get("parsed_value")
    if status == "timeout":
        logger.warning(
            f"retry_delay_regex 子进程匹配超时（>{timeout}s），已强杀并回退兜底时长 {fallback}s"
        )
        return fallback, None
    if status == "worker_error":
        logger.warning(
            f"retry_delay_regex 子进程执行异常，已回退兜底时长 {fallback}s: {err_detail}"
        )
        return fallback, None
    logger.warning(
        f"retry_delay_regex 子进程异常退出，已回退兜底时长 {fallback}s"
        + (f": {err_detail}" if err_detail else "")
    )
    return fallback, None


async def match_regex_in_subprocess(
    text: str,
    pattern: Optional[str],
    *,
    timeout_seconds: Optional[float] = None,
    allow_unsafe_nested: bool = False,
) -> Optional[str]:
    """
    运行期有界防 ReDoS 执行单条正则匹配（如 quota_exhausted_regex）：
    - 先静态校验，再于独立可强杀纯标准库子进程中执行 re.search；
    - 匹配命中返回子串，未命中、超时强杀或异常安全降级返回 None，绝不阻塞主事件循环。
    """
    from loguru import logger

    if not pattern or not str(pattern).strip():
        return None
    pat_str = str(pattern)
    try:
        validate_regex_pattern(pat_str, allow_unsafe_nested=allow_unsafe_nested)
    except RegexValidationError as exc:
        logger.warning(f"quota_exhausted_regex 静态预检失败，已安全降级未命中: {exc}")
        return None

    timeout = (
        timeout_seconds
        if timeout_seconds is not None
        else get_settings().REGEX_TEST_TIMEOUT_SECONDS
    )

    payload = {
        "text": (text or "")[:MAX_SAMPLE_TEXT_LENGTH],
        "pattern": pat_str,
        "allow_unsafe_nested": allow_unsafe_nested,
    }
    status, msg, err_detail = await _run_regex_sandbox_op(
        "match",
        payload,
        timeout_seconds=timeout,
    )
    if status == "ok" and msg is not None:
        return msg.get("matched")
    if status == "timeout":
        logger.warning(
            f"quota_exhausted_regex 子进程匹配超时（>{timeout}s），已强杀并安全降级未命中"
        )
        return None
    if status == "worker_error":
        logger.warning(
            f"quota_exhausted_regex 子进程执行异常，已安全降级未命中: {err_detail}"
        )
        return None
    logger.warning(
        "quota_exhausted_regex 子进程异常退出，已安全降级未命中"
        + (f": {err_detail}" if err_detail else "")
    )
    return None


async def finditer_named_groups_in_subprocess(
    text: str,
    pattern: str,
    *,
    required_groups: tuple[str, ...] = ("target", "attr"),
    timeout_seconds: Optional[float] = None,
    allow_unsafe_nested: bool = False,
    max_matches: int = 200,
) -> tuple[bool, list[dict[str, str]], Optional[str]]:
    """
    运行期有界防 ReDoS 执行命名捕获组全局提取（如 assign_targets）：
    - 先静态校验语法、嵌套量词及必需命名捕获组；
    - 再于独立可强杀纯标准库子进程执行 re.finditer，超时强杀保护主事件循环。
    """
    from loguru import logger

    if not pattern or not str(pattern).strip():
        return False, [], "正则表达式不能为空"
    pat_str = str(pattern)
    try:
        validate_regex_pattern(pat_str, allow_unsafe_nested=allow_unsafe_nested)
        compiled = re.compile(pat_str)
    except (RegexValidationError, re.error) as exc:
        return False, [], f"正则表达式无效: {exc}"

    missing_groups = [g for g in required_groups if g not in compiled.groupindex]
    if missing_groups:
        return False, [], f"正则缺少必需命名捕获组: {', '.join(missing_groups)}"

    timeout = (
        timeout_seconds
        if timeout_seconds is not None
        else get_settings().REGEX_TEST_TIMEOUT_SECONDS
    )

    payload = {
        "text": (text or "")[:MAX_SAMPLE_TEXT_LENGTH],
        "pattern": pat_str,
        "required_groups": list(required_groups),
        "allow_unsafe_nested": allow_unsafe_nested,
        "max_matches": max(1, min(int(max_matches), 500)),
    }
    status, msg, err_detail = await _run_regex_sandbox_op(
        "finditer_named_groups",
        payload,
        timeout_seconds=timeout,
    )
    if status == "ok" and msg is not None:
        return True, list(msg.get("items") or []), None
    if status == "timeout":
        err_msg = f"目标提取正则子进程匹配超时（>{timeout}s），已强杀保护主事件循环"
        logger.warning(err_msg)
        return False, [], err_msg
    if status == "worker_error":
        return False, [], str(err_detail or "目标提取正则执行失败")
    return False, [], err_detail or "目标提取正则子进程异常退出"


async def batch_search_patterns_in_subprocess(
    text: str,
    patterns: list[str],
    *,
    timeout_seconds: Optional[float] = None,
    allow_unsafe_nested: bool = False,
) -> tuple[bool, list[bool], Optional[str]]:
    """
    运行期单次可强杀纯标准库子进程批量正则匹配（供 solve_permutation 等多规则原语复用）：
    - 空列表零子进程直接返回；
    - 主进程先逐条静态预检与编译；
    - 单次轻量子进程顺序扫描 text[:MAX_SAMPLE_TEXT_LENGTH]，超时强杀保护主事件循环。
    """
    from loguru import logger

    if not patterns:
        return True, [], None

    pat_strs: list[str] = []
    for idx, pat in enumerate(patterns):
        if type(pat) is not str or not pat.strip():
            return False, [], f"第 {idx + 1} 条正则表达式不能为空"
        try:
            validate_regex_pattern(pat, allow_unsafe_nested=allow_unsafe_nested)
            re.compile(pat)
        except (RegexValidationError, re.error) as exc:
            return False, [], f"第 {idx + 1} 条正则表达式无效: {exc}"
        pat_strs.append(pat)

    timeout = (
        timeout_seconds
        if timeout_seconds is not None
        else get_settings().REGEX_TEST_TIMEOUT_SECONDS
    )

    payload = {
        "text": (text or "")[:MAX_SAMPLE_TEXT_LENGTH],
        "patterns": pat_strs,
        "allow_unsafe_nested": allow_unsafe_nested,
    }
    status, msg, err_detail = await _run_regex_sandbox_op(
        "batch_search_patterns",
        payload,
        timeout_seconds=timeout,
    )
    if status == "ok" and msg is not None:
        hits = [bool(x) for x in (msg.get("hits") or [])]
        if len(hits) != len(pat_strs):
            return False, [], "批量正则子进程返回结果数量不匹配"
        return True, hits, None
    if status == "timeout":
        err_msg = f"批量正则子进程匹配超时（>{timeout}s），已强杀保护主事件循环"
        logger.warning(err_msg)
        return False, [], err_msg
    if status == "worker_error":
        return False, [], str(err_detail or "批量正则执行失败")
    return False, [], err_detail or "批量正则子进程异常退出"


async def finditer_single_group_in_subprocess(
    text: str,
    pattern: str,
    *,
    preferred_group: str = "handle",
    timeout_seconds: Optional[float] = None,
    allow_unsafe_nested: bool = False,
    max_matches: int = 100,
) -> tuple[bool, list[str], Optional[str]]:
    """
    运行期有界防 ReDoS 执行单组提取（供 bind_group.extract_regex 使用）：
    - 优先提取命名组 (?P<handle>...)，其次第 1 捕获组，再次完整匹配 group(0)；
    - 独立可强杀纯标准库子进程执行，超时强杀 Fail-Closed。
    """
    from loguru import logger

    if type(pattern) is not str or not pattern.strip():
        return False, [], "正则表达式不能为空"
    pat_str = pattern
    try:
        validate_regex_pattern(pat_str, allow_unsafe_nested=allow_unsafe_nested)
        re.compile(pat_str)
    except (RegexValidationError, re.error) as exc:
        return False, [], f"正则表达式无效: {exc}"

    timeout = (
        timeout_seconds
        if timeout_seconds is not None
        else get_settings().REGEX_TEST_TIMEOUT_SECONDS
    )

    payload = {
        "text": (text or "")[:MAX_SAMPLE_TEXT_LENGTH],
        "pattern": pat_str,
        "preferred_group": preferred_group,
        "allow_unsafe_nested": allow_unsafe_nested,
        "max_matches": max(1, min(int(max_matches), 500)),
    }
    status, msg, err_detail = await _run_regex_sandbox_op(
        "finditer_single_group",
        payload,
        timeout_seconds=timeout,
    )
    if status == "ok" and msg is not None:
        return True, [str(x) for x in (msg.get("items") or [])], None
    if status == "timeout":
        err_msg = f"句柄提取正则子进程匹配超时（>{timeout}s），已强杀保护主事件循环"
        logger.warning(err_msg)
        return False, [], err_msg
    if status == "worker_error":
        return False, [], str(err_detail or "句柄提取正则执行失败")
    return False, [], err_detail or "句柄提取正则子进程异常退出"


async def test_regex_in_subprocess(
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
    retry_delay_regex: Optional[str] = None,
    retry_delay_unit: str = "minutes",
    retry_delay_buffer_seconds: float = 30.0,
    retry_default_delay_seconds: float = 150.0,
    retry_max_delay_seconds: float = 600.0,
    timeout_seconds: Optional[float] = None,
    allow_unsafe_nested: bool = False,
) -> dict[str, Any]:
    """在独立可强杀纯标准库子进程执行正则测试，防止恶意回溯阻塞主事件循环。"""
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
    if quota_exhausted_keywords:
        for item in quota_exhausted_keywords:
            if type(item) is not str or not item.strip():
                pre_errors.append("quota_exhausted_keywords: 不允许包含非字符串或空白字符串")
                break
    if quota_exhausted_regex is not None:
        if type(quota_exhausted_regex) is not str or not quota_exhausted_regex.strip():
            pre_errors.append("quota_exhausted_regex: 正则表达式不能为空白字符串")
        else:
            try:
                validate_regex_pattern(
                    quota_exhausted_regex, allow_unsafe_nested=allow_unsafe_nested
                )
            except RegexValidationError as exc:
                pre_errors.append(f"quota_exhausted_regex: {exc}")
    if retry_delay_regex is not None and str(retry_delay_regex).strip():
        try:
            validate_regex_pattern(
                str(retry_delay_regex), allow_unsafe_nested=allow_unsafe_nested
            )
        except RegexValidationError as exc:
            pre_errors.append(f"retry_delay_regex: {exc}")
    if pre_errors:
        return {
            "matched_status": "error",
            "extracted_vars": {},
            "missing_required_vars": [v for v in (required_vars or [])],
            "matched_keywords": [],
            "matched_quota_regex": None,
            "errors": pre_errors,
            "retry_delay_seconds": None,
            "parsed_retry_delay_value": None,
        }

    payload = {
        "sample_text": (sample_text or "")[:MAX_SAMPLE_TEXT_LENGTH],
        "extract_vars": extract_map,
        "required_vars": list(required_vars or []),
        "success_keywords": list(success_keywords or []),
        "failure_keywords": list(failure_keywords or []),
        "human_verify_keywords": list(human_verify_keywords or []),
        "quota_exhausted_keywords": list(quota_exhausted_keywords or []),
        "quota_exhausted_regex": quota_exhausted_regex,
        "retry_keywords": list(retry_keywords or []),
        "retry_delay_regex": retry_delay_regex,
        "retry_delay_unit": retry_delay_unit,
        "retry_delay_buffer_seconds": float(retry_delay_buffer_seconds),
        "retry_default_delay_seconds": float(retry_default_delay_seconds),
        "retry_max_delay_seconds": float(retry_max_delay_seconds),
        "allow_unsafe_nested": allow_unsafe_nested,
    }
    status, msg, err_detail = await _run_regex_sandbox_op(
        "test_regex",
        payload,
        timeout_seconds=timeout,
    )
    if status == "ok" and msg is not None:
        return msg["result"]
    if status == "timeout":
        return {
            "matched_status": "timeout",
            "extracted_vars": {},
            "missing_required_vars": [v for v in (required_vars or [])],
            "matched_keywords": [],
            "matched_quota_regex": None,
            "errors": [f"正则匹配超时（>{timeout}s），已强杀保护主事件循环"],
            "retry_delay_seconds": None,
            "parsed_retry_delay_value": None,
        }
    if status == "worker_error":
        return {
            "matched_status": "error",
            "extracted_vars": {},
            "missing_required_vars": [v for v in (required_vars or [])],
            "matched_keywords": [],
            "matched_quota_regex": None,
            "errors": [err_detail or "正则执行失败"],
            "retry_delay_seconds": None,
            "parsed_retry_delay_value": None,
        }
    return {
        "matched_status": "error",
        "extracted_vars": {},
        "missing_required_vars": [v for v in (required_vars or [])],
        "matched_keywords": [],
        "matched_quota_regex": None,
        "errors": [err_detail or "正则测试子进程异常退出"],
        "retry_delay_seconds": None,
        "parsed_retry_delay_value": None,
    }
