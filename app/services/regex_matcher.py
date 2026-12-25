import asyncio
import multiprocessing
import re
import unicodedata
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


def _retry_delay_subprocess_worker(payload: dict[str, Any], result_queue: Any) -> None:
    try:
        delay_secs, parsed_val = compute_retry_delay_seconds(
            payload["reply_text"],
            retry_delay_regex=payload.get("retry_delay_regex"),
            retry_delay_unit=payload.get("retry_delay_unit", "minutes"),
            buffer_seconds=payload.get("buffer_seconds", 30.0),
            default_delay_seconds=payload.get("default_delay_seconds", 150.0),
            max_delay_seconds=payload.get("max_delay_seconds", 600.0),
            allow_unsafe_nested=payload.get("allow_unsafe_nested", False),
        )
        result_queue.put({"ok": True, "delay_seconds": delay_secs, "parsed_value": parsed_val})
    except Exception as exc:
        result_queue.put({"ok": False, "error": str(exc)})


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
    - 配置正则时先静态校验再于独立可强杀子进程执行，超时或异常立即强杀并安全回退兜底值，绝不阻塞主事件循环。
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

    ctx = multiprocessing.get_context("spawn")
    queue = ctx.Queue(maxsize=1)
    payload = {
        "reply_text": (reply_text or "")[:MAX_SAMPLE_TEXT_LENGTH],
        "retry_delay_regex": pattern,
        "retry_delay_unit": retry_delay_unit,
        "buffer_seconds": float(buffer_seconds),
        "default_delay_seconds": eff_def,
        "max_delay_seconds": eff_max,
        "allow_unsafe_nested": allow_unsafe_nested,
    }
    proc = ctx.Process(target=_retry_delay_subprocess_worker, args=(payload, queue), daemon=True)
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
                logger.warning(
                    f"retry_delay_regex 子进程匹配超时（>{timeout}s），已强杀并回退兜底时长 {fallback}s"
                )
                return fallback, None
            await asyncio.sleep(0.02)

        await asyncio.to_thread(proc.join, 0.2)
        if not queue.empty():
            msg = queue.get_nowait()
            if msg.get("ok"):
                return float(msg["delay_seconds"]), msg.get("parsed_value")
            logger.warning(
                f"retry_delay_regex 子进程执行异常，已回退兜底时长 {fallback}s: {msg.get('error')}"
            )
            return fallback, None
        logger.warning(f"retry_delay_regex 子进程异常退出，已回退兜底时长 {fallback}s")
        return fallback, None
    finally:
        if proc.is_alive():
            proc.kill()
            await asyncio.to_thread(proc.join, 0.2)
        try:
            queue.close()
        except Exception:
            pass


def _match_regex_subprocess_worker(payload: dict[str, Any], result_queue: Any) -> None:
    try:
        pattern = payload["pattern"]
        validate_regex_pattern(pattern, allow_unsafe_nested=payload.get("allow_unsafe_nested", False))
        match = re.search(pattern, payload["text"])
        result_queue.put({"ok": True, "matched": match.group(0) if match else None})
    except Exception as exc:
        result_queue.put({"ok": False, "error": str(exc)})


async def match_regex_in_subprocess(
    text: str,
    pattern: Optional[str],
    *,
    timeout_seconds: Optional[float] = None,
    allow_unsafe_nested: bool = False,
) -> Optional[str]:
    """
    运行期有界防 ReDoS 执行单条正则匹配（如 quota_exhausted_regex）：
    - 先静态校验，再于独立可强杀 spawn 子进程中执行 re.search；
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

    ctx = multiprocessing.get_context("spawn")
    queue = ctx.Queue(maxsize=1)
    payload = {
        "text": (text or "")[:MAX_SAMPLE_TEXT_LENGTH],
        "pattern": pat_str,
        "allow_unsafe_nested": allow_unsafe_nested,
    }
    proc = ctx.Process(target=_match_regex_subprocess_worker, args=(payload, queue), daemon=True)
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
                logger.warning(
                    f"quota_exhausted_regex 子进程匹配超时（>{timeout}s），已强杀并安全降级未命中"
                )
                return None
            await asyncio.sleep(0.02)

        await asyncio.to_thread(proc.join, 0.2)
        if not queue.empty():
            msg = queue.get_nowait()
            if msg.get("ok"):
                return msg.get("matched")
            logger.warning(
                f"quota_exhausted_regex 子进程执行异常，已安全降级未命中: {msg.get('error')}"
            )
            return None
        logger.warning("quota_exhausted_regex 子进程异常退出，已安全降级未命中")
        return None
    finally:
        if proc.is_alive():
            proc.kill()
            await asyncio.to_thread(proc.join, 0.2)
        try:
            queue.close()
        except Exception:
            pass


def _finditer_named_groups_subprocess_worker(
    payload: dict[str, Any], result_queue: Any
) -> None:
    try:
        pattern = payload["pattern"]
        required_groups = tuple(payload.get("required_groups") or ())
        max_matches = int(payload.get("max_matches", 200))
        validate_regex_pattern(
            pattern, allow_unsafe_nested=payload.get("allow_unsafe_nested", False)
        )
        compiled = re.compile(pattern)
        missing_groups = [g for g in required_groups if g not in compiled.groupindex]
        if missing_groups:
            result_queue.put(
                {
                    "ok": False,
                    "error": f"正则缺少必需命名捕获组: {', '.join(missing_groups)}",
                }
            )
            return
        items: list[dict[str, str]] = []
        for match in compiled.finditer(payload["text"]):
            row = {g: (match.group(g) or "").strip() for g in required_groups}
            items.append(row)
            if len(items) >= max_matches:
                break
        result_queue.put({"ok": True, "items": items})
    except Exception as exc:
        result_queue.put({"ok": False, "error": str(exc)})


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
    - 再于独立可强杀 spawn 子进程执行 re.finditer，超时强杀保护主事件循环。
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

    ctx = multiprocessing.get_context("spawn")
    queue = ctx.Queue(maxsize=1)
    payload = {
        "text": (text or "")[:MAX_SAMPLE_TEXT_LENGTH],
        "pattern": pat_str,
        "required_groups": list(required_groups),
        "allow_unsafe_nested": allow_unsafe_nested,
        "max_matches": max(1, min(int(max_matches), 500)),
    }
    proc = ctx.Process(
        target=_finditer_named_groups_subprocess_worker,
        args=(payload, queue),
        daemon=True,
    )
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
                err_msg = f"目标提取正则子进程匹配超时（>{timeout}s），已强杀保护主事件循环"
                logger.warning(err_msg)
                return False, [], err_msg
            await asyncio.sleep(0.02)

        await asyncio.to_thread(proc.join, 0.2)
        if not queue.empty():
            msg = queue.get_nowait()
            if msg.get("ok"):
                return True, list(msg.get("items") or []), None
            return False, [], str(msg.get("error") or "目标提取正则执行失败")
        return False, [], "目标提取正则子进程异常退出"
    finally:
        if proc.is_alive():
            proc.kill()
            await asyncio.to_thread(proc.join, 0.2)
        try:
            queue.close()
        except Exception:
            pass


def _subprocess_worker(payload: dict[str, Any], result_queue: Any) -> None:
    try:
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

    ctx = multiprocessing.get_context("spawn")
    queue = ctx.Queue(maxsize=1)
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
                    "matched_quota_regex": None,
                    "errors": [f"正则匹配超时（>{timeout}s），已强杀保护主事件循环"],
                    "retry_delay_seconds": None,
                    "parsed_retry_delay_value": None,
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
                "matched_quota_regex": None,
                "errors": [msg.get("error", "正则执行失败")],
                "retry_delay_seconds": None,
                "parsed_retry_delay_value": None,
            }
        return {
            "matched_status": "error",
            "extracted_vars": {},
            "missing_required_vars": [v for v in (required_vars or [])],
            "matched_keywords": [],
            "matched_quota_regex": None,
            "errors": ["正则测试子进程异常退出"],
            "retry_delay_seconds": None,
            "parsed_retry_delay_value": None,
        }
    finally:
        if proc.is_alive():
            proc.kill()
            await asyncio.to_thread(proc.join, 0.2)
        try:
            queue.close()
        except Exception:
            pass
