import json
import re
from datetime import datetime, timezone
from typing import Any, Optional
from zoneinfo import ZoneInfo

from app.core.config import get_settings

TEMPLATE_PATTERN = re.compile(r"\{\{\s*([a-zA-Z0-9_]+)\.([a-zA-Z0-9_.-]+)\s*\}\}")


class TemplateRenderError(ValueError):
    """模板渲染失败（例如引用了不存在的上下文或账号变量）。"""


def parse_json_dict(raw: Optional[str]) -> dict[str, Any]:
    if not raw:
        return {}
    try:
        parsed = json.loads(raw)
        return parsed if isinstance(parsed, dict) else {}
    except (TypeError, ValueError):
        return {}


def parse_json_list(raw: Optional[str]) -> list[Any]:
    if not raw:
        return []
    try:
        parsed = json.loads(raw)
        return parsed if isinstance(parsed, list) else []
    except (TypeError, ValueError):
        return []


def _resolve_account_username(raw_username: Any, custom_vars: dict[str, Any]) -> str:
    """解析 {{account.username}}：优先持久化列 username，为空时回退 custom_vars 中的 username / tg_username。"""
    candidates: list[Any] = [raw_username]
    if custom_vars:
        lower_map = {str(k).strip().lower(): v for k, v in custom_vars.items()}
        for key in ("username", "tg_username"):
            val = custom_vars.get(key)
            if val is None:
                val = lower_map.get(key)
            candidates.append(val)
    for cand in candidates:
        if isinstance(cand, str):
            cleaned = cand.strip().lstrip("@").strip()
            if cleaned:
                return cleaned
    return ""


def build_account_template_context(account: Any) -> dict[str, Any]:
    """将 Account ORM 对象或字典统一转换为 {{account.*}} 渲染上下文。"""
    if account is None:
        return {}
    if isinstance(account, dict):
        data = dict(account)
        custom_vars = data.get("custom_vars")
        cv_dict = custom_vars if isinstance(custom_vars, dict) else {}
        merged = dict(cv_dict)
        merged.update(data)
        fallback_vars = dict(cv_dict)
        if "tg_username" in data and "tg_username" not in fallback_vars:
            fallback_vars["tg_username"] = data["tg_username"]
        merged["username"] = _resolve_account_username(
            data.get("username"), fallback_vars
        )
        return merged

    custom_vars = parse_json_dict(getattr(account, "custom_vars_json", None))
    ctx: dict[str, Any] = {str(k): v for k, v in custom_vars.items()}
    ctx.update(
        {
            "id": getattr(account, "id", None),
            "name": getattr(account, "name", "") or "",
            "username": _resolve_account_username(
                getattr(account, "username", None), custom_vars
            ),
            "phone": getattr(account, "phone", "") or "",
            "custom_vars": custom_vars,
        }
    )
    return ctx


def _lookup_path(mapping: dict[str, Any], path: str) -> Any:
    if path in mapping:
        return mapping[path]
    parts = path.split(".")
    current: Any = mapping
    for part in parts:
        if isinstance(current, dict) and part in current:
            current = current[part]
        else:
            raise KeyError(path)
    return current


class _AssignValue(dict):
    """支持 {{assign.slot}} 渲染为 target 字符串，同时支持 {{assign.slot.attr}} 等子字段。"""

    def __str__(self) -> str:
        val = self.get("target")
        return "" if val is None else str(val)


def render_template(
    template: str,
    *,
    ctx: Optional[dict[str, Any]] = None,
    account: Any = None,
    vars_map: Optional[dict[str, Any]] = None,
    normalize_dot_prefix: bool = False,
    assignments: Optional[dict[str, Any]] = None,
) -> str:
    """渲染 {{ctx.*}} / {{account.*}} / {{vars.*}} / {{assign.*}} 模板并按开关处理中文句号前缀。"""
    if template is None:
        raise TemplateRenderError("模板内容不能为空")

    assign_ns: dict[str, Any] = {}
    for slot, slot_val in (assignments or {}).items():
        if isinstance(slot_val, dict):
            assign_ns[str(slot)] = _AssignValue(slot_val)
        else:
            assign_ns[str(slot)] = slot_val

    namespaces: dict[str, dict[str, Any]] = {
        "ctx": dict(ctx or {}),
        "account": build_account_template_context(account),
        "vars": dict(vars_map or {}),
        "assign": assign_ns,
    }

    missing_keys: list[str] = []

    def _replace(match: re.Match[str]) -> str:
        ns = match.group(1)
        key = match.group(2)
        if ns not in namespaces:
            missing_keys.append(f"{ns}.{key}")
            return match.group(0)
        try:
            value = _lookup_path(namespaces[ns], key)
        except KeyError:
            missing_keys.append(f"{ns}.{key}")
            return match.group(0)
        if value is None or (isinstance(value, _AssignValue) and value.get("target") is None):
            missing_keys.append(f"{ns}.{key}")
            return match.group(0)
        return str(value)

    rendered = TEMPLATE_PATTERN.sub(_replace, template)
    if missing_keys:
        unique_missing = ", ".join(dict.fromkeys(missing_keys))
        raise TemplateRenderError(f"模板变量缺失: {unique_missing}")

    if normalize_dot_prefix and rendered.startswith("。"):
        rendered = "." + rendered[1:]

    return rendered


_runtime_app_timezone: Optional[str] = None


def set_runtime_app_timezone(tz_name: Optional[str]) -> None:
    """刷新进程内同步时区镜像（须在数据库 commit 成功后调用）。"""
    global _runtime_app_timezone
    if tz_name is None:
        _runtime_app_timezone = None
        return
    cleaned = tz_name.strip()
    if not cleaned:
        _runtime_app_timezone = None
        return
    ZoneInfo(cleaned)
    _runtime_app_timezone = cleaned


def reset_runtime_app_timezone() -> None:
    global _runtime_app_timezone
    _runtime_app_timezone = None


def get_app_timezone(tz_name: Optional[str] = None) -> ZoneInfo:
    if tz_name:
        return ZoneInfo(tz_name)
    candidate = _runtime_app_timezone or get_settings().APP_TIMEZONE or "Asia/Shanghai"
    try:
        return ZoneInfo(candidate)
    except Exception:
        return ZoneInfo("Asia/Shanghai")


def _parse_hhmm(value: str) -> int:
    match = re.fullmatch(r"([01]\d|2[0-3]):([0-5]\d)", value.strip())
    if not match:
        raise ValueError(f"无效的每日时间格式（需 HH:MM）: {value}")
    return int(match.group(1)) * 60 + int(match.group(2))


def is_within_daily_window(
    window_start: Optional[str],
    window_end: Optional[str],
    *,
    now: Optional[datetime] = None,
    tz_name: Optional[str] = None,
) -> bool:
    """判断当前时间是否落在每日活跃窗口内（支持 start > end 跨午夜窗口）。"""
    if not window_start or not window_end:
        return True

    start_minutes = _parse_hhmm(window_start)
    end_minutes = _parse_hhmm(window_end)

    tz = get_app_timezone(tz_name)
    current = now or datetime.now(timezone.utc)
    if current.tzinfo is None:
        current = current.replace(tzinfo=timezone.utc)
    local_now = current.astimezone(tz)
    current_minutes = local_now.hour * 60 + local_now.minute

    if start_minutes <= end_minutes:
        return start_minutes <= current_minutes <= end_minutes
    # 跨午夜窗口，如 22:00 ~ 02:00
    return current_minutes >= start_minutes or current_minutes <= end_minutes
