from datetime import datetime, timezone
import itertools
import json
import math
import re
from typing import Any, Optional

from loguru import logger
from sqlalchemy import delete, func, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from app.core.config import get_settings
from app.models.account import Account
from app.models.playbook import Playbook, PlaybookQuotaPeriod, PlaybookTriggerType
from app.models.playbook_manual_batch import PlaybookManualBatch
from app.models.playbook_output_template import PlaybookOutputTemplate
from app.models.playbook_quota_cooldown import PlaybookQuotaCooldown
from app.models.playbook_run import (
    ACTIVE_PLAYBOOK_RUN_STATUSES,
    PlaybookRun,
    PlaybookRunStatus,
)
from app.models.playbook_run_step import PlaybookRunStep
from app.models.task_set import TaskSet
from app.schemas.playbook import (
    ASSIGN_OUTPUT_VAR_RE,
    ASSIGN_TARGETS_EXCLUSIVE_KEYS,
    BIND_GROUP_EXCLUSIVE_KEYS,
    DEFAULT_PRE_SEND_DELAY_SECONDS,
    DEFAULT_RETRY_DEFAULT_DELAY_SECONDS,
    DEFAULT_RETRY_DELAY_BUFFER_SECONDS,
    DEFAULT_RETRY_DELAY_UNIT,
    DEFAULT_RETRY_MAX_DELAY_SECONDS,
    MAX_COUNTER_MAP_ENTRIES,
    SOLVE_PERMUTATION_EXCLUSIVE_KEYS,
    STEP_TOP_LEVEL_MISPLACED_QUOTA_KEYS,
    STEP_TOP_LEVEL_MISPLACED_RETRY_KEYS,
    WAIT_REPLY_MISPLACED_PRE_SEND_KEYS,
    PlaybookCapacityCheck,
    PlaybookManualBatchDetailOut,
    PlaybookManualBatchOut,
    PlaybookOut,
    PlaybookRunDetailOut,
    PlaybookRunOut,
    PlaybookRunStepOut,
    PlaybookStatsOut,
    _validate_strict_finite_number,
    _validate_strict_int,
    _validate_strict_str_list,
)
from app.services.constraint_solver import (
    MAX_CONSTRAINT_RULES,
    MAX_PERMUTATION_SLOTS,
    MIN_PERMUTATION_SLOTS,
    RELATION_OPS,
    SINGLE_SLOT_OPS,
    SLOT_OPS,
    VALID_PERMUTATION_OPS,
)
from app.services.playbook_output_template_service import (
    PlaybookOutputTemplateService,
    expand_playbook_with_output_templates,
    parse_playbook_mounts,
)
from app.services.playbook_quota import (
    PlaybookRuntimeMeta,
    _is_sqlite_session,
    _to_db_utc,
    batch_get_playbook_runtime_meta,
    compute_quota_window,
    validate_playbook_trigger_config,
    validate_quota_config,
)
from app.services.regex_matcher import RegexValidationError, validate_regex_pattern
from app.services.system_setting_service import (
    apply_member_delay_policy,
    normalize_playbook_engine_from_env,
    normalize_playbook_member_delay_max_seconds,
    normalize_playbook_member_delay_scale,
    normalize_rate_limit_bool,
    normalize_rate_limit_from_env,
    normalize_rate_limit_value,
    normalize_rate_window_seconds,
)
from app.services.template_renderer import (
    TEMPLATE_PATTERN,
    get_app_timezone,
    parse_json_dict,
    parse_json_list,
)
from app.workers.scheduler import (
    add_playbook_job,
    build_trigger,
    get_playbook_next_run_at,
    pause_playbook_job,
    remove_playbook_job,
    resume_playbook_job,
)

MAX_STEP_NESTING_DEPTH = 3
MAX_LOOP_ITERATIONS = 20
MAX_TOTAL_EXECUTED_STEPS = 200
MAX_CLEANUP_STEPS = 10
MAX_ROLE_NAME_LENGTH = 60
MAX_CONDITION_DEPTH = 2
MAX_CONDITION_LEAVES = 10
MAX_BIND_GROUP_ORDERED_BRANCHES = 16
MAP_VAR_ALLOWED_NAMESPACES = frozenset({"vars"})
VALID_CONDITION_OPS = frozenset(
    {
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
    }
)
_ITERATIONS_VAR_RE = re.compile(r"^vars\.([A-Za-z0-9_.-]+)$")
_ANY_BRACES_RE = re.compile(r"\{\{.*?\}\}")


def _dump_json(value: Any, default: str) -> str:
    if value is None:
        return default
    if isinstance(value, str):
        return value
    if hasattr(value, "model_dump"):
        value = value.model_dump()
    return json.dumps(value, ensure_ascii=False)


def _to_plain_dict(mapping: Any) -> dict[str, Any]:
    if not mapping:
        return {}
    if isinstance(mapping, str):
        return parse_json_dict(mapping)
    return {
        str(k): (v.model_dump() if hasattr(v, "model_dump") else v)
        for k, v in mapping.items()
    }


def _to_plain_list(items: Any) -> list[dict[str, Any]]:
    if not items:
        return []
    if isinstance(items, str):
        return parse_json_list(items)
    return [item.model_dump() if hasattr(item, "model_dump") else item for item in items]


def _ensure_utc(dt: Optional[datetime]) -> Optional[datetime]:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt


def _as_dict(obj: Any) -> dict[str, Any]:
    if hasattr(obj, "model_dump"):
        return obj.model_dump()
    return obj if isinstance(obj, dict) else {}


def _clean_condition_dict(cond: Any) -> Optional[dict[str, Any]]:
    if cond is None:
        return None
    c = _as_dict(cond)
    if not c:
        return None
    if c.get("all") is not None:
        return {"all": [x for x in (_clean_condition_dict(s) for s in c["all"]) if x]}
    if c.get("any") is not None:
        return {"any": [x for x in (_clean_condition_dict(s) for s in c["any"]) if x]}
    out: dict[str, Any] = {"var": c.get("var"), "op": c.get("op")}
    if c.get("value") is not None or c.get("op") not in ("exists", "not_exists"):
        if "value" in c and c.get("value") is not None:
            out["value"] = c["value"]
        elif c.get("op") in ("eq", "ne") and "value" in c and c.get("value") is None:
            out["value"] = None
    return out


def _clean_wait_reply_dict(wr: Any) -> Optional[dict[str, Any]]:
    if wr is None:
        return None
    d = _as_dict(wr)
    if not d:
        return None
    out: dict[str, Any] = {
        "timeout_seconds": d.get("timeout_seconds", 15.0),
        "poll_interval_seconds": d.get("poll_interval_seconds", 1.0),
        "extract_vars": dict(d.get("extract_vars") or {}),
        "required_vars": list(d.get("required_vars") or []),
        "success_keywords": list(d.get("success_keywords") or []),
        "failure_keywords": list(d.get("failure_keywords") or []),
    }
    if d.get("human_verify_keywords") is not None:
        out["human_verify_keywords"] = list(d["human_verify_keywords"])
    if d.get("match_contains"):
        out["match_contains"] = d["match_contains"]
    if d.get("reply_match_mode") and d.get("reply_match_mode") != "any":
        out["reply_match_mode"] = d["reply_match_mode"]
    if d.get("ownership_match"):
        out["ownership_match"] = d["ownership_match"]
    if d.get("allow_broadcast_keywords"):
        out["allow_broadcast_keywords"] = list(d["allow_broadcast_keywords"])
    if d.get("keep_reply_for_wait"):
        out["keep_reply_for_wait"] = True
    # 仅在启用占用延迟重试时持久化新键，确保旧剧本序列化 100% 字节一致
    retry_kws = [str(k).strip() for k in (d.get("retry_keywords") or []) if str(k).strip()]
    max_retry = d.get("max_retry_attempts")
    if retry_kws and type(max_retry) is int and max_retry > 0:
        out["retry_keywords"] = retry_kws
        if d.get("retry_delay_regex") is not None and str(d["retry_delay_regex"]).strip():
            out["retry_delay_regex"] = str(d["retry_delay_regex"])
        out["retry_delay_unit"] = d.get("retry_delay_unit") or DEFAULT_RETRY_DELAY_UNIT
        buf_val = d.get("retry_delay_buffer_seconds")
        out["retry_delay_buffer_seconds"] = (
            float(buf_val) if buf_val is not None else DEFAULT_RETRY_DELAY_BUFFER_SECONDS
        )
        def_val = d.get("retry_default_delay_seconds")
        out["retry_default_delay_seconds"] = (
            float(def_val) if def_val is not None else DEFAULT_RETRY_DEFAULT_DELAY_SECONDS
        )
        max_val = d.get("retry_max_delay_seconds")
        out["retry_max_delay_seconds"] = (
            float(max_val) if max_val is not None else DEFAULT_RETRY_MAX_DELAY_SECONDS
        )
        out["max_retry_attempts"] = max_retry
    # 仅在启用 Bot 次数已满规则时持久化新键，确保未启用旧剧本序列化 100% 字节一致
    q_kws = [str(k).strip() for k in (d.get("quota_exhausted_keywords") or []) if str(k).strip()]
    raw_q_regex = d.get("quota_exhausted_regex")
    has_q_regex = raw_q_regex is not None and bool(str(raw_q_regex).strip())
    if q_kws or has_q_regex:
        if q_kws:
            out["quota_exhausted_keywords"] = q_kws
        if has_q_regex:
            out["quota_exhausted_regex"] = str(raw_q_regex)
        if d.get("quota_exhausted_scope"):
            out["quota_exhausted_scope"] = str(d["quota_exhausted_scope"])
    return out


def _clean_step_dict(step: Any) -> dict[str, Any]:
    """按步骤类型仅持久化所属语义字段，避免旧剧本被无关默认新字段污染并保障导出整洁无损。"""
    s = _as_dict(step)
    s_type = s.get("type")
    out: dict[str, Any] = {
        "id": str(s.get("id") or "").strip(),
        "type": s_type,
    }
    if s.get("when") is not None:
        cleaned_when = _clean_condition_dict(s["when"])
        if cleaned_when is not None:
            out["when"] = cleaned_when
    if s.get("on_error") and s.get("on_error") != "abort":
        out["on_error"] = s["on_error"]
    else:
        out["on_error"] = "abort"

    if s_type == "send_command":
        for key in ("target_role", "target_roles", "target_scope", "target_group"):
            val = s.get(key)
            if val is not None and val != [] and val != "":
                out[key] = val
        out["execution_mode"] = s.get("execution_mode") or "single"
        pre_cmd = s.get("pre_send_command")
        if isinstance(pre_cmd, str) and pre_cmd.strip():
            out["pre_send_command"] = pre_cmd.strip()
            if s.get("pre_send_delay_seconds") is not None:
                out["pre_send_delay_seconds"] = float(s["pre_send_delay_seconds"])
        out["command"] = s.get("command") or ""
        if s.get("delay_between_members") is not None:
            out["delay_between_members"] = list(s["delay_between_members"])
        if s.get("wait_reply") is not None:
            out["wait_reply"] = _clean_wait_reply_dict(s["wait_reply"])
        elif "wait_reply" in s:
            out["wait_reply"] = None
        if s.get("min_success") is not None:
            out["min_success"] = s["min_success"]
        if s.get("require_all_targets"):
            out["require_all_targets"] = True
        for key in (
            "save_success_accounts_to",
            "append_success_accounts_to",
            "start_window_name",
            "start_window_seconds",
            "deadline_window",
            "batch_timeout_seconds",
        ):
            val = s.get(key)
            if val is not None and val != "":
                out[key] = val
        if s.get("start_window_when") is not None:
            cleaned_sw = _clean_condition_dict(s["start_window_when"])
            if cleaned_sw is not None:
                out["start_window_when"] = cleaned_sw
        if (
            s.get("deadline_window")
            or s.get("batch_timeout_seconds") is not None
            or (s.get("on_deadline_exceeded") and s.get("on_deadline_exceeded") != "fail")
        ):
            out["on_deadline_exceeded"] = s.get("on_deadline_exceeded") or "fail"
        return out

    if s_type == "wait":
        out["mode"] = s.get("mode") or "fixed"
        out["duration_seconds"] = s.get("duration_seconds", 5.0)
        if s.get("observer_role") is not None:
            out["observer_role"] = s["observer_role"]
        out["poll_interval_seconds"] = s.get("poll_interval_seconds", 15.0)
        out["keywords"] = list(s.get("keywords") or [])
        if s.get("cursor_mode") and s.get("cursor_mode") != "latest":
            out["cursor_mode"] = s["cursor_mode"]
        if s.get("ignore_replies_to_others"):
            out["ignore_replies_to_others"] = True
        if s.get("ownership_match"):
            out["ownership_match"] = s["ownership_match"]
        if s.get("early_exit_require_ownership"):
            out["early_exit_require_ownership"] = True
        if s.get("match_contains"):
            out["match_contains"] = s["match_contains"]
        if s.get("extract_vars"):
            out["extract_vars"] = dict(s["extract_vars"])
        if s.get("required_vars"):
            out["required_vars"] = list(s["required_vars"])
        if s.get("failure_keywords"):
            out["failure_keywords"] = list(s["failure_keywords"])
        if s.get("early_exit_keywords"):
            out["early_exit_keywords"] = list(s["early_exit_keywords"])
        if s.get("early_exit_exclude_keywords"):
            out["early_exit_exclude_keywords"] = list(s["early_exit_exclude_keywords"])
        if s.get("early_exit_var"):
            out["early_exit_var"] = s["early_exit_var"]
        if s.get("start_window_name"):
            out["start_window_name"] = s["start_window_name"]
        if s.get("start_window_seconds") is not None:
            out["start_window_seconds"] = s["start_window_seconds"]
        if s.get("on_timeout") and s.get("on_timeout") != "continue":
            out["on_timeout"] = s["on_timeout"]
        return out

    if s_type == "map_var":
        out["source_var"] = s.get("source_var") or ""
        out["target_var"] = s.get("target_var") or ""
        out["rules"] = [
            {
                "match_type": _as_dict(r).get("match_type", "contains"),
                "patterns": list(_as_dict(r).get("patterns") or []),
                "value": _as_dict(r).get("value", ""),
            }
            for r in (s.get("rules") or [])
        ]
        if s.get("default_value") is not None:
            out["default_value"] = s["default_value"]
        out["on_unmatched"] = s.get("on_unmatched") or "use_default"
        return out

    if s_type == "assign_targets":
        for key in ("target_role", "target_roles", "target_scope", "target_group"):
            val = s.get(key)
            if val is not None and val != [] and val != "":
                out[key] = val
        out["source_var"] = str(s.get("source_var") or "").strip()
        out["target_extract_regex"] = str(s.get("target_extract_regex") or "")
        exp_min = s.get("expected_targets_min")
        out["expected_targets_min"] = int(exp_min) if exp_min is not None else 1
        out["account_attr_key"] = str(s.get("account_attr_key") or "").strip()
        allow_multi = s.get("allow_multi_attr")
        out["allow_multi_attr"] = True if allow_multi is None else bool(allow_multi)
        out["unconfigured_policy"] = s.get("unconfigured_policy") or "fallback_neutral"
        raw_cm = s.get("counter_map") or {}
        out["counter_map"] = {
            str(k).strip(): [str(item).strip() for item in (v or [])]
            for k, v in raw_cm.items()
        }
        out["overflow_policy"] = s.get("overflow_policy") or "weakest_first"
        out["output_var"] = str(s.get("output_var") or "").strip()
        return out

    if s_type == "bind_group":
        for key in ("target_role", "target_roles", "target_scope", "target_group"):
            val = s.get(key)
            if val is not None and val != [] and val != "":
                out[key] = val
        out["source_var"] = str(s.get("source_var") or "").strip()
        ext_re = s.get("extract_regex")
        if isinstance(ext_re, str) and ext_re.strip():
            out["extract_regex"] = ext_re
        out["match_mode"] = s.get("match_mode") or "username_or_name"
        out["output_group"] = str(s.get("output_group") or "").strip()
        min_m = s.get("min_matched")
        out["min_matched"] = int(min_m) if min_m is not None else 1
        max_m = s.get("max_matched")
        if max_m is not None:
            out["max_matched"] = int(max_m)
        out["fallback_policy"] = s.get("fallback_policy") or "fail"
        return out

    if s_type == "solve_permutation":
        out["source_var"] = str(s.get("source_var") or "").strip()
        out["target_var"] = str(s.get("target_var") or "").strip()
        out["slots"] = [str(x).strip() for x in (s.get("slots") or [])]
        out["entities"] = [str(x).strip() for x in (s.get("entities") or [])]
        out["query_entity"] = str(s.get("query_entity") or "").strip()
        cleaned_rules: list[dict[str, Any]] = []
        for r in (s.get("constraint_rules") or []):
            rd = _as_dict(r)
            item: dict[str, Any] = {
                "match_type": rd.get("match_type") or "regex",
                "pattern": str(rd.get("pattern") or ""),
                "op": rd.get("op"),
                "entity": str(rd.get("entity") or "").strip(),
            }
            if rd.get("slots") is not None:
                item["slots"] = [str(x).strip() for x in rd["slots"]]
            if rd.get("ref_entity") is not None:
                item["ref_entity"] = str(rd["ref_entity"]).strip()
            if rd.get("offset") is not None:
                item["offset"] = int(rd["offset"])
            cleaned_rules.append(item)
        out["constraint_rules"] = cleaned_rules
        out["tie_breaker"] = s.get("tie_breaker") or "highest_frequency"
        if s.get("entity_costs") is not None:
            raw_ec = s.get("entity_costs") or {}
            out["entity_costs"] = {
                str(k).strip(): float(v) for k, v in raw_ec.items()
            }
        ex_var = s.get("exclude_slots_var")
        if isinstance(ex_var, str) and ex_var.strip():
            out["exclude_slots_var"] = ex_var.strip()
        if s.get("default_value") is not None:
            out["default_value"] = s["default_value"]
        out["on_unsatisfiable"] = s.get("on_unsatisfiable") or "use_default"
        return out

    if s_type == "loop":
        out["max_iterations"] = int(s.get("max_iterations") or 1)
        if s.get("iterations_var"):
            out["iterations_var"] = s["iterations_var"]
        out["index_var"] = s.get("index_var") or "loop_index"
        out["start_index"] = int(s.get("start_index", 1))
        if s.get("reset_vars"):
            out["reset_vars"] = list(s["reset_vars"])
        if s.get("reset_windows"):
            out["reset_windows"] = list(s["reset_windows"])
        if s.get("break_when") is not None:
            cleaned_bw = _clean_condition_dict(s["break_when"])
            if cleaned_bw is not None:
                out["break_when"] = cleaned_bw
        out["steps"] = [_clean_step_dict(sub) for sub in (s.get("steps") or [])]
        return out

    return s


def _validate_map_var_template(value: str, *, step_path: str, label: str) -> None:
    """map_var 输出值仅允许纯常量或 {{vars.*}}，严禁引用 ctx / account 或任意未知命名空间。"""
    if not isinstance(value, str):
        raise ValueError(f"步骤 {step_path}: {label} 必须为字符串")
    for ns, key in TEMPLATE_PATTERN.findall(value):
        if ns not in MAP_VAR_ALLOWED_NAMESPACES:
            raise ValueError(
                f"步骤 {step_path}: {label} 仅允许引用 {{{{vars.*}}}}，禁止引用 {{{{{ns}.{key}}}}}"
            )
    # 防御未匹配标准 ns.key 形态但含双大括号的异常占位符
    stripped = TEMPLATE_PATTERN.sub("", value)
    if _ANY_BRACES_RE.search(stripped):
        raise ValueError(
            f"步骤 {step_path}: {label} 包含非法模板占位符（仅允许 {{{{vars.*}}}}）"
        )


def _validate_condition_dict(
    cond: Any,
    *,
    step_path: str,
    field_name: str,
    depth: int = 0,
) -> int:
    """递归校验 StepCondition 结构、嵌套深度(<=2)、总叶子数(<=10)与 regex 安全性，返回叶子总数。"""
    c = _as_dict(cond)
    if not c:
        raise ValueError(f"步骤 {step_path} {field_name}: 条件不能为空")
    if depth > MAX_CONDITION_DEPTH:
        raise ValueError(
            f"步骤 {step_path} {field_name}: 条件嵌套深度超过上限（最大 {MAX_CONDITION_DEPTH}）"
        )

    has_leaf = c.get("var") is not None or c.get("op") is not None
    has_all = c.get("all") is not None
    has_any = c.get("any") is not None
    modes = int(has_leaf) + int(has_all) + int(has_any)
    if modes != 1:
        raise ValueError(
            f"步骤 {step_path} {field_name}: 单条件(var/op) 与组合条件(all/any) 必须且只能指定一种"
        )

    if has_leaf:
        var = c.get("var")
        op = c.get("op")
        val = c.get("value")
        if not isinstance(var, str) or not var.strip():
            raise ValueError(f"步骤 {step_path} {field_name}: 条件 var 不能为空")
        if op not in VALID_CONDITION_OPS:
            raise ValueError(f"步骤 {step_path} {field_name}: 不支持的条件操作符 '{op}'")
        if op == "regex":
            if not isinstance(val, str) or not val:
                raise ValueError(f"步骤 {step_path} {field_name}: regex 条件必须提供非空正则字符串")
            try:
                validate_regex_pattern(val)
            except RegexValidationError as exc:
                raise ValueError(
                    f"步骤 {step_path} {field_name} 正则无效: {exc}"
                ) from exc
        elif op in ("gt", "gte", "lt", "lte"):
            try:
                float(val)
            except (TypeError, ValueError) as exc:
                raise ValueError(
                    f"步骤 {step_path} {field_name}: 数值比较条件 {op} 的 value 必须为数字"
                ) from exc
        elif op in ("in", "not_in"):
            if not isinstance(val, (list, tuple, str)):
                raise ValueError(
                    f"步骤 {step_path} {field_name}: {op} 条件的 value 必须为列表或字符串"
                )
        return 1

    group_key = "all" if has_all else "any"
    sub_items = c.get(group_key)
    if not isinstance(sub_items, list) or len(sub_items) == 0:
        raise ValueError(f"步骤 {step_path} {field_name}: {group_key} 至少需要 1 个子条件")
    total_leaves = 0
    for item in sub_items:
        total_leaves += _validate_condition_dict(
            item,
            step_path=step_path,
            field_name=field_name,
            depth=depth + 1,
        )
        if total_leaves > MAX_CONDITION_LEAVES:
            raise ValueError(
                f"步骤 {step_path} {field_name}: 条件总叶子数超过上限（最大 {MAX_CONDITION_LEAVES}）"
            )
    return total_leaves


def _resolve_loop_iterations(
    step_dict: dict[str, Any],
    vars_map: Optional[dict[str, Any]] = None,
) -> int:
    max_iter = int(step_dict.get("max_iterations") or 1)
    iter_var = step_dict.get("iterations_var")
    if isinstance(iter_var, str) and iter_var.strip():
        m = _ITERATIONS_VAR_RE.match(iter_var.strip())
        if m and vars_map:
            key = m.group(1)
            raw_val: Any = vars_map
            found = True
            if key in vars_map:
                raw_val = vars_map[key]
            else:
                for part in key.split("."):
                    if isinstance(raw_val, dict) and part in raw_val:
                        raw_val = raw_val[part]
                    else:
                        found = False
                        break
            if found and raw_val is not None and not isinstance(raw_val, bool):
                try:
                    parsed = int(raw_val)
                    if parsed >= 1:
                        return min(parsed, max_iter)
                except (TypeError, ValueError):
                    pass
    return max_iter


def _normalize_var_name(var: str) -> str:
    cleaned = str(var or "").strip()
    if "." not in cleaned:
        return f"ctx.{cleaned}"
    return cleaned


def _extract_conjunction_atoms(cond: Any) -> Optional[list[tuple[str, str, Any]]]:
    """将单条件或扁平 all 合取条件拆解为原子列表 [(norm_var, op, value), ...]；含 any 返回 None。"""
    if cond is None:
        return []
    c = _as_dict(cond)
    if not c:
        return []
    if c.get("any") is not None:
        return None
    if c.get("all") is not None:
        atoms: list[tuple[str, str, Any]] = []
        for sub in c.get("all") or []:
            sub_atoms = _extract_conjunction_atoms(sub)
            if sub_atoms is None:
                return None
            atoms.extend(sub_atoms)
        return atoms
    if c.get("var") and c.get("op"):
        return [(_normalize_var_name(c["var"]), str(c["op"]), c.get("value"))]
    return None


def _safe_float(val: Any) -> Optional[float]:
    if val is None or isinstance(val, bool):
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


def _values_equal(left: Any, right: Any) -> bool:
    """与 playbook_executor._values_equal 完全一致的相等求值语义（对齐数字字符串与布尔隔离）。"""
    if isinstance(left, bool) != isinstance(right, bool):
        return False
    if left == right:
        return True
    if isinstance(left, (int, float)) and isinstance(right, str):
        rf = _safe_float(right.strip())
        return rf is not None and float(left) == rf
    if isinstance(right, (int, float)) and isinstance(left, str):
        lf = _safe_float(left.strip())
        return lf is not None and lf == float(right)
    return False


def _atoms_mutually_exclusive(
    a1: tuple[str, str, Any],
    a2: tuple[str, str, Any],
) -> bool:
    v1, op1, val1 = a1
    v2, op2, val2 = a2
    if v1 != v2:
        return False
    pair = {op1, op2}
    if pair == {"exists", "not_exists"}:
        return True
    if pair == {"eq", "ne"}:
        return _values_equal(val1, val2)
    if pair == {"contains", "not_contains"}:
        return val1 is not None and val2 is not None and str(val1) == str(val2)
    if pair == {"in", "not_in"}:
        if isinstance(val1, (list, tuple, set)) and isinstance(val2, (list, tuple, set)):
            return all(
                any(_values_equal(x, y) for y in val2) for x in val1
            ) and all(any(_values_equal(y, x) for x in val1) for y in val2)
        if isinstance(val1, str) and isinstance(val2, str):
            return val1 == val2
        return False
    if op1 == "eq" and op2 == "eq":
        return not _values_equal(val1, val2)
    if op1 == "eq" and op2 == "in" and isinstance(val2, (list, tuple, set)):
        return not any(_values_equal(val1, item) for item in val2)
    if op2 == "eq" and op1 == "in" and isinstance(val1, (list, tuple, set)):
        return not any(_values_equal(val2, item) for item in val1)
    if (
        op1 == "in"
        and op2 == "in"
        and isinstance(val1, (list, tuple, set))
        and isinstance(val2, (list, tuple, set))
    ):
        return not any(_values_equal(x, y) for x in val1 for y in val2)
    # 数值区间互斥（严格排除 bool，对齐 _safe_float）
    if op1 == "eq" and op2 in ("gt", "gte", "lt", "lte"):
        n1 = _safe_float(val1)
        n2 = _safe_float(val2)
        if n1 is not None and n2 is not None:
            if op2 == "gt":
                return n1 <= n2
            if op2 == "gte":
                return n1 < n2
            if op2 == "lt":
                return n1 >= n2
            if op2 == "lte":
                return n1 > n2
    if op2 == "eq" and op1 in ("gt", "gte", "lt", "lte"):
        return _atoms_mutually_exclusive(a2, a1)
    return False


def _is_exhaustive_complementary_pair(
    blocks: list[tuple[list[tuple[str, str, Any]], list[dict[str, Any]]]],
) -> bool:
    """仅当两个分支均只有 1 个原子条件且构成完整互补二划分时，才保证必命中其一。"""
    if len(blocks) != 2:
        return False
    a1_list, a2_list = blocks[0][0], blocks[1][0]
    if len(a1_list) != 1 or len(a2_list) != 1:
        return False
    a1, a2 = a1_list[0], a2_list[0]
    if a1[0] != a2[0]:
        return False
    pair = {a1[1], a2[1]}
    if pair in (
        {"exists", "not_exists"},
        {"eq", "ne"},
        {"contains", "not_contains"},
        {"in", "not_in"},
    ):
        return _atoms_mutually_exclusive(a1, a2)
    return False


def _conjunctions_mutually_exclusive(
    c1: Optional[list[tuple[str, str, Any]]],
    c2: Optional[list[tuple[str, str, Any]]],
) -> bool:
    if not c1 or not c2:
        return False
    for a1 in c1:
        for a2 in c2:
            if _atoms_mutually_exclusive(a1, a2):
                return True
    return False


def _condition_signature(atoms: Optional[list[tuple[str, str, Any]]]) -> Optional[str]:
    if not atoms:
        return None
    try:
        canonical = sorted(
            (v, op, json.dumps(val, ensure_ascii=False, sort_keys=True))
            for v, op, val in atoms
        )
        return json.dumps(canonical, ensure_ascii=False)
    except (TypeError, ValueError):
        return None


def _compute_sliding_window_peaks(
    events: list[tuple[float, str]],
    window_seconds: float,
) -> tuple[int, int]:
    """
    严格对齐 app/workers/rate_limiter.py:39-53 的滑窗语义：
    ZREMRANGEBYSCORE(key, 0, now - window) 会移除时间戳 <= now - window 的记录，
    因此仅满足 t_j > now - window（即 now - t_j < window）的记录计入当前窗口。
    """
    if not events:
        return 0, 0
    ordered = sorted(events, key=lambda item: item[0])
    left = 0
    acc_counts: dict[str, int] = {}
    peak_group = 0
    peak_account = 0
    eps = 1e-9

    for right, (t_now, acc_slot) in enumerate(ordered):
        cutoff = t_now - window_seconds
        while left <= right and ordered[left][0] <= cutoff + eps:
            old_slot = ordered[left][1]
            acc_counts[old_slot] = acc_counts.get(old_slot, 1) - 1
            if acc_counts[old_slot] <= 0:
                acc_counts.pop(old_slot, None)
            left += 1
        acc_counts[acc_slot] = acc_counts.get(acc_slot, 0) + 1
        window_size = right - left + 1
        if window_size > peak_group:
            peak_group = window_size
        if acc_counts[acc_slot] > peak_account:
            peak_account = acc_counts[acc_slot]
    return peak_group, peak_account


class PlaybookService:
    NON_NULLABLE_UPDATE_FIELDS = {
        "code",
        "name",
        "description",
        "trigger_type",
        "trigger_config",
        "schedule_run_count",
        "schedule_run_interval_seconds",
        "schedule_continue_on_error",
        "quota_period",
        "quota_reset_time",
        "quota_week_start_day",
        "is_active",
        "exclusive_lock",
        "max_lock_ttl_seconds",
        "cancel_queued_conflict_tasks",
        "normalize_dot_prefix",
    }

    @staticmethod
    def validate_schedule_run_config(
        *,
        schedule_run_count: Any = 1,
        schedule_run_interval_seconds: Any = 60,
        schedule_continue_on_error: Any = False,
    ) -> tuple[int, int, bool]:
        if type(schedule_run_count) is not int or schedule_run_count < 1 or schedule_run_count > 50:
            raise ValueError("schedule_run_count 必须为 1..50 之间的整数（严禁布尔值、浮点数或字符串）")
        if (
            type(schedule_run_interval_seconds) is not int
            or schedule_run_interval_seconds < 5
            or schedule_run_interval_seconds > 86400
        ):
            raise ValueError(
                "schedule_run_interval_seconds 必须为 5..86400 之间的整数（严禁布尔值、浮点数或字符串）"
            )
        if type(schedule_continue_on_error) is not bool:
            raise ValueError("schedule_continue_on_error 必须为布尔值")
        return schedule_run_count, schedule_run_interval_seconds, schedule_continue_on_error

    @staticmethod
    def validate_steps_regex(steps: list[dict[str, Any]], *, path_prefix: str = "") -> None:
        for step in steps or []:
            step_dict = _as_dict(step)
            if not step_dict:
                continue
            s_id = str(step_dict.get("id") or "unknown")
            step_path = f"{path_prefix}/{s_id}" if path_prefix else s_id

            wait_reply = step_dict.get("wait_reply")
            if isinstance(wait_reply, dict):
                for var_name, pattern in (wait_reply.get("extract_vars") or {}).items():
                    try:
                        validate_regex_pattern(str(pattern))
                    except RegexValidationError as exc:
                        raise ValueError(
                            f"步骤 {step_path} 变量 {var_name} 正则无效: {exc}"
                        ) from exc
                retry_delay_pat = wait_reply.get("retry_delay_regex")
                if retry_delay_pat is not None and str(retry_delay_pat).strip():
                    try:
                        validate_regex_pattern(str(retry_delay_pat))
                    except RegexValidationError as exc:
                        raise ValueError(
                            f"步骤 {step_path} wait_reply.retry_delay_regex 正则无效: {exc}"
                        ) from exc
                quota_pat = wait_reply.get("quota_exhausted_regex")
                if quota_pat is not None and str(quota_pat).strip():
                    try:
                        validate_regex_pattern(str(quota_pat))
                    except RegexValidationError as exc:
                        raise ValueError(
                            f"步骤 {step_path} wait_reply.quota_exhausted_regex 正则无效: {exc}"
                        ) from exc

            if step_dict.get("type") == "wait":
                for var_name, pattern in (step_dict.get("extract_vars") or {}).items():
                    try:
                        validate_regex_pattern(str(pattern))
                    except RegexValidationError as exc:
                        raise ValueError(
                            f"步骤 {step_path} 变量 {var_name} 正则无效: {exc}"
                        ) from exc

            if step_dict.get("type") == "map_var":
                for rule_idx, rule in enumerate(step_dict.get("rules") or []):
                    r_dict = _as_dict(rule)
                    if r_dict.get("match_type") == "regex":
                        for pat in r_dict.get("patterns") or []:
                            try:
                                validate_regex_pattern(str(pat))
                            except RegexValidationError as exc:
                                raise ValueError(
                                    f"步骤 {step_path} 规则 #{rule_idx + 1} 正则无效: {exc}"
                                ) from exc

            if step_dict.get("type") == "assign_targets":
                pat = step_dict.get("target_extract_regex")
                if pat is not None and str(pat).strip():
                    try:
                        validate_regex_pattern(str(pat))
                    except RegexValidationError as exc:
                        raise ValueError(
                            f"步骤 {step_path} target_extract_regex 正则无效: {exc}"
                        ) from exc

            if step_dict.get("type") == "bind_group":
                pat = step_dict.get("extract_regex")
                if pat is not None and str(pat).strip():
                    try:
                        validate_regex_pattern(str(pat))
                    except RegexValidationError as exc:
                        raise ValueError(
                            f"步骤 {step_path} extract_regex 正则无效: {exc}"
                        ) from exc

            if step_dict.get("type") == "solve_permutation":
                for rule_idx, rule in enumerate(step_dict.get("constraint_rules") or []):
                    r_dict = _as_dict(rule)
                    m_type = r_dict.get("match_type") or "regex"
                    if m_type == "regex":
                        pat = r_dict.get("pattern")
                        if pat is not None and str(pat).strip():
                            try:
                                validate_regex_pattern(str(pat))
                            except RegexValidationError as exc:
                                raise ValueError(
                                    f"步骤 {step_path} 约束规则 #{rule_idx + 1} 正则无效: {exc}"
                                ) from exc

            if step_dict.get("when") is not None:
                _validate_condition_dict(
                    step_dict["when"], step_path=step_path, field_name="when"
                )
            if step_dict.get("start_window_when") is not None:
                _validate_condition_dict(
                    step_dict["start_window_when"],
                    step_path=step_path,
                    field_name="start_window_when",
                )
            if step_dict.get("break_when") is not None:
                _validate_condition_dict(
                    step_dict["break_when"],
                    step_path=step_path,
                    field_name="break_when",
                )

            if step_dict.get("type") == "loop":
                PlaybookService.validate_steps_regex(
                    step_dict.get("steps") or [], path_prefix=step_path
                )

    @staticmethod
    def validate_playbook_config(
        *,
        code: str,
        trigger_type: str,
        trigger_config: str,
        roles: dict[str, Any],
        steps: list[dict[str, Any]],
        on_failure_steps: list[dict[str, Any]],
        vars: Optional[dict[str, Any]] = None,
        exclusive_lock: bool = True,
        schedule_run_count: Any = 1,
        schedule_run_interval_seconds: Any = 60,
        schedule_continue_on_error: Any = False,
        quota_period: str = "none",
        quota_max_runs: Optional[int] = None,
        quota_reset_time: str = "00:00",
        quota_week_start_day: int = 1,
    ) -> None:
        """
        CR-C08 / R04 / R05 / R10：在修改任何 ORM 字段和 flush 之前，完成全量递归配置校验：
        1. code 非空白；角色名长度 <= 60（取消 "all" 保留字，100% 兼容旧角色名）；
        2. 递归校验全部主步骤与清理步骤：嵌套深度 <= 3、单 loop 轮数 <= 20、预估总步数 <= 200、清理禁 loop 且 <= 10 步；
        3. 四选一目标互斥、角色引用存在、动态名单 target_group 前序声明、require_all_targets 与 min_success 不冲突；
        4. 时间窗 start_window_* 成对与 deadline_window 前序声明；
        5. map_var 输出值经 TEMPLATE_PATTERN 强校验命名空间白名单（仅允许 vars）；
        6. 全量正则语法与 ReDoS 静态预检（附精确步骤路径 ID）；
        7. 非 manual 触发器可正常构造 APScheduler Trigger。
        """
        if not code or not str(code).strip():
            raise ValueError("剧本 code 不能为空白字符串")

        PlaybookService.validate_schedule_run_config(
            schedule_run_count=schedule_run_count,
            schedule_run_interval_seconds=schedule_run_interval_seconds,
            schedule_continue_on_error=schedule_continue_on_error,
        )

        validate_quota_config(
            quota_period=quota_period,
            quota_max_runs=quota_max_runs,
            quota_reset_time=quota_reset_time,
            quota_week_start_day=quota_week_start_day,
        )

        roles_dict = roles or {}
        for r_name, r_def in roles_dict.items():
            r_str = str(r_name).strip()
            if not r_str:
                raise ValueError("角色名称不能为空白字符串")
            if len(r_str) > MAX_ROLE_NAME_LENGTH:
                raise ValueError(
                    f"角色名称 '{r_str}' 长度超过上限（最大 {MAX_ROLE_NAME_LENGTH} 字符）"
                )
            r_obj = _as_dict(r_def)
            raw_selector = r_obj.get("selector")
            if raw_selector is not None:
                if hasattr(raw_selector, "model_dump"):
                    selector_dict = raw_selector.model_dump()
                elif isinstance(raw_selector, dict):
                    selector_dict = raw_selector
                else:
                    raise ValueError(f"角色 '{r_str}': selector 必须为字典")
            else:
                selector_dict = {}

            raw_mode = selector_dict.get("mode", "by_tags")
            if raw_mode not in ("explicit", "by_tags", "by_task_set"):
                raise ValueError(f"角色 '{r_str}': 不支持的账号选择模式 '{raw_mode}'")
            raw_ts_id = selector_dict.get("task_set_id")
            if raw_mode == "by_task_set":
                # CR-02：服务层双保险严格校验原始正整数（拒绝字符串/浮点数/布尔值）
                if type(raw_ts_id) is not int or raw_ts_id < 1:
                    raise ValueError(
                        f"角色 '{r_str}': by_task_set 模式必须指定正整数 task_set_id（严禁字符串、浮点数或布尔值）"
                    )
                if selector_dict.get("account_ids"):
                    raise ValueError(f"角色 '{r_str}': by_task_set 模式禁止同时指定 account_ids")
                if selector_dict.get("required_tags"):
                    raise ValueError(f"角色 '{r_str}': by_task_set 模式禁止同时指定 required_tags")
            else:
                if raw_ts_id is not None:
                    raise ValueError(
                        f"角色 '{r_str}': mode='{raw_mode}' 不允许携带 task_set_id"
                    )
        role_names = set(roles_dict.keys())
        vars_map = dict(vars or {})

        declared_groups: set[str] = set()
        declared_windows: set[str] = set()
        declared_assignments: set[str] = set()
        total_counter = {"steps": 0}

        def _validate_target_pool(s_dict: dict[str, Any], *, step_path: str, step_label: str) -> None:
            target_role = s_dict.get("target_role")
            target_roles = s_dict.get("target_roles")
            target_scope = s_dict.get("target_scope")
            target_group = s_dict.get("target_group")

            has_role = isinstance(target_role, str) and bool(target_role.strip())
            has_roles = isinstance(target_roles, list) and len(target_roles) > 0
            has_scope = target_scope is not None
            has_group = isinstance(target_group, str) and bool(target_group.strip())
            selected_modes = int(has_role) + int(has_roles) + int(has_scope) + int(has_group)

            if selected_modes == 0:
                raise ValueError(
                    f"步骤 {step_path}: {step_label} 必须指定 target_role / target_roles / target_scope / target_group 之一"
                )
            if selected_modes > 1:
                raise ValueError(
                    f"步骤 {step_path}: target_role / target_roles / target_scope / target_group 互斥，只能指定其一"
                )

            if has_role:
                if target_role not in role_names:
                    raise ValueError(
                        f"步骤 {step_path} 引用了未定义的角色 '{target_role}'"
                    )
            elif has_roles:
                for tr in target_roles:
                    if not isinstance(tr, str) or not tr.strip() or tr not in role_names:
                        raise ValueError(
                            f"步骤 {step_path} target_roles 引用了未定义的角色 '{tr}'"
                        )
            elif has_scope:
                if target_scope != "all_roles":
                    raise ValueError(
                        f"步骤 {step_path}: 不支持的 target_scope '{target_scope}'"
                    )
                if not role_names:
                    raise ValueError(
                        f"步骤 {step_path}: 使用 target_scope='all_roles' 时至少需定义一个角色"
                    )
            elif has_group:
                if target_group not in declared_groups:
                    raise ValueError(
                        f"步骤 {step_path} 引用了未声明的动态名单 target_group '{target_group}'"
                    )

        def _validate_assign_refs(text: Optional[str], *, step_path: str, field_label: str) -> None:
            if not isinstance(text, str) or "{{" not in text:
                return
            for ns, key in TEMPLATE_PATTERN.findall(text):
                if ns == "assign":
                    slot = key.split(".", 1)[0]
                    if slot not in declared_assignments:
                        raise ValueError(
                            f"步骤 {step_path}: {field_label} 引用了未由前序 assign_targets 声明的分配变量 'assign.{slot}'"
                        )

        def _validate_step_list(
            step_list: list[Any],
            *,
            is_cleanup: bool,
            loop_depth: int,
            path_prefix: str,
            multiplier: int,
            enclosing_bind_groups: tuple[set[str], ...] = (),
        ) -> None:
            for raw_step in step_list or []:
                s_dict = _as_dict(raw_step)
                if not s_dict:
                    continue
                s_id = str(s_dict.get("id") or "unknown").strip() or "unknown"
                step_path = f"{path_prefix}/{s_id}" if path_prefix else s_id
                s_type = s_dict.get("type")

                if s_type != "assign_targets":
                    if isinstance(raw_step, dict):
                        bad_assign = sorted(
                            k for k in ASSIGN_TARGETS_EXCLUSIVE_KEYS if k in raw_step
                        )
                    else:
                        fields_set = getattr(raw_step, "model_fields_set", set())
                        bad_assign = sorted(
                            k
                            for k in ASSIGN_TARGETS_EXCLUSIVE_KEYS
                            if getattr(raw_step, k, None) is not None or k in fields_set
                        )
                    if bad_assign:
                        raise ValueError(
                            f"步骤 {step_path}: 非 assign_targets 步骤不允许配置 {', '.join(bad_assign)}"
                        )

                if s_type != "bind_group":
                    if isinstance(raw_step, dict):
                        bad_bind = sorted(
                            k for k in BIND_GROUP_EXCLUSIVE_KEYS if k in raw_step
                        )
                    else:
                        fields_set = getattr(raw_step, "model_fields_set", set())
                        bad_bind = sorted(
                            k
                            for k in BIND_GROUP_EXCLUSIVE_KEYS
                            if getattr(raw_step, k, None) is not None or k in fields_set
                        )
                    if bad_bind:
                        raise ValueError(
                            f"步骤 {step_path}: 非 bind_group 步骤不允许配置 {', '.join(bad_bind)}"
                        )

                if s_type != "solve_permutation":
                    if isinstance(raw_step, dict):
                        bad_solve = sorted(
                            k for k in SOLVE_PERMUTATION_EXCLUSIVE_KEYS if k in raw_step
                        )
                    else:
                        fields_set = getattr(raw_step, "model_fields_set", set())
                        bad_solve = sorted(
                            k
                            for k in SOLVE_PERMUTATION_EXCLUSIVE_KEYS
                            if getattr(raw_step, k, None) is not None or k in fields_set
                        )
                    if bad_solve:
                        raise ValueError(
                            f"步骤 {step_path}: 非 solve_permutation 步骤不允许配置 {', '.join(bad_solve)}"
                        )

                if s_dict.get("when") is not None:
                    _validate_condition_dict(
                        s_dict["when"], step_path=step_path, field_name="when"
                    )

                misplaced_top = sorted(
                    k for k in STEP_TOP_LEVEL_MISPLACED_RETRY_KEYS if k in s_dict
                )
                if misplaced_top:
                    raise ValueError(
                        f"步骤 {step_path}: 占用重试字段 {', '.join(misplaced_top)} 必须配置在 wait_reply 对象内，禁止放在步骤顶层"
                    )
                misplaced_quota = sorted(
                    k for k in STEP_TOP_LEVEL_MISPLACED_QUOTA_KEYS if k in s_dict
                )
                if misplaced_quota:
                    raise ValueError(
                        f"步骤 {step_path}: 次数已满识别字段 {', '.join(misplaced_quota)} 必须配置在 wait_reply 对象内，禁止放在步骤顶层"
                    )

                if s_type != "send_command":
                    if (
                        s_dict.get("pre_send_command") is not None
                        or s_dict.get("pre_send_delay_seconds") is not None
                    ):
                        raise ValueError(
                            f"步骤 {step_path}: 非 send_command 步骤不允许配置 pre_send_command / pre_send_delay_seconds"
                        )
                    if s_dict.get("wait_reply") is not None:
                        raise ValueError(
                            f"步骤 {step_path}: 非 send_command 步骤不允许配置 wait_reply"
                        )

                if s_type == "send_command":
                    total_counter["steps"] += multiplier
                    if total_counter["steps"] > MAX_TOTAL_EXECUTED_STEPS:
                        raise ValueError(
                            f"步骤 {step_path}: 静态预估总执行步数超过上限（最大 {MAX_TOTAL_EXECUTED_STEPS} 步）"
                        )

                    _validate_target_pool(s_dict, step_path=step_path, step_label="send_command")

                    cmd = s_dict.get("command")
                    if not isinstance(cmd, str) or not cmd.strip():
                        raise ValueError(f"步骤 {step_path}: send_command 必须指定非空 command")
                    _validate_assign_refs(cmd, step_path=step_path, field_label="command")

                    raw_pre_cmd = s_dict.get("pre_send_command")
                    raw_pre_delay = s_dict.get("pre_send_delay_seconds")
                    if raw_pre_cmd is not None:
                        if type(raw_pre_cmd) is not str or not raw_pre_cmd.strip():
                            raise ValueError(
                                f"步骤 {step_path}: pre_send_command 必须为非空字符串"
                            )
                        if len(raw_pre_cmd.strip()) > 200:
                            raise ValueError(
                                f"步骤 {step_path}: pre_send_command 长度不能超过 200 字符"
                            )
                        _validate_assign_refs(
                            raw_pre_cmd, step_path=step_path, field_label="pre_send_command"
                        )
                    if raw_pre_delay is not None:
                        _validate_strict_finite_number(
                            raw_pre_delay,
                            field_name=f"步骤 {step_path} pre_send_delay_seconds",
                            min_val=0.0,
                            max_val=30.0,
                        )
                        if raw_pre_cmd is None or not str(raw_pre_cmd).strip():
                            raise ValueError(
                                f"步骤 {step_path}: 配置 pre_send_delay_seconds 时必须同时配置 pre_send_command"
                            )

                    delay_range = s_dict.get("delay_between_members")
                    if delay_range is not None:
                        if (
                            not isinstance(delay_range, list)
                            or len(delay_range) != 2
                            or float(delay_range[0]) < 0
                            or float(delay_range[1]) < float(delay_range[0])
                        ):
                            raise ValueError(
                                f"步骤 {step_path}: delay_between_members 需为合法 [min, max]"
                            )

                    require_all = bool(s_dict.get("require_all_targets", False))
                    min_success = s_dict.get("min_success")
                    if require_all and min_success is not None:
                        raise ValueError(
                            f"步骤 {step_path}: require_all_targets=true 与显式 min_success 互斥，请仅配置其一"
                        )

                    save_to = s_dict.get("save_success_accounts_to")
                    append_to = s_dict.get("append_success_accounts_to")
                    if save_to and append_to and str(save_to).strip() == str(append_to).strip():
                        raise ValueError(
                            f"步骤 {step_path}: save_success_accounts_to 与 append_success_accounts_to 不能指向同一个名单 '{save_to}'"
                        )
                    for g_field, g_val in (
                        ("save_success_accounts_to", save_to),
                        ("append_success_accounts_to", append_to),
                    ):
                        if g_val is not None:
                            g_str = str(g_val).strip()
                            if not g_str or len(g_str) > MAX_ROLE_NAME_LENGTH:
                                raise ValueError(
                                    f"步骤 {step_path}: {g_field} 必须为 1..{MAX_ROLE_NAME_LENGTH} 字符"
                                )
                            declared_groups.add(g_str)
                            for bg_set in enclosing_bind_groups:
                                bg_set.discard(g_str)

                    # CR-CODE-03：先核对前序已声明的 deadline_window（禁止同步骤自引用），再登记本步新声明的 start_window_name
                    dl_win = s_dict.get("deadline_window")
                    if dl_win is not None and str(dl_win).strip():
                        if str(dl_win).strip() not in declared_windows:
                            raise ValueError(
                                f"步骤 {step_path} 引用了未由前序步骤声明的截止时间窗 deadline_window '{dl_win}'"
                            )

                    sw_name = s_dict.get("start_window_name")
                    sw_secs = s_dict.get("start_window_seconds")
                    sw_when = s_dict.get("start_window_when")
                    if bool(sw_name) != (sw_secs is not None):
                        raise ValueError(
                            f"步骤 {step_path}: start_window_name 与 start_window_seconds 必须成对配置"
                        )
                    if sw_when is not None:
                        if not sw_name:
                            raise ValueError(
                                f"步骤 {step_path}: 配置 start_window_when 时必须同时配置 start_window_name"
                            )
                        _validate_condition_dict(
                            sw_when, step_path=step_path, field_name="start_window_when"
                        )
                    if sw_name:
                        declared_windows.add(str(sw_name).strip())

                    wr = s_dict.get("wait_reply")
                    if wr is not None:
                        wr_dict = _as_dict(wr)
                        _validate_assign_refs(
                            wr_dict.get("match_contains"),
                            step_path=step_path,
                            field_label="wait_reply.match_contains",
                        )
                        _validate_assign_refs(
                            wr_dict.get("ownership_match"),
                            step_path=step_path,
                            field_label="wait_reply.ownership_match",
                        )
                        bad_wr = sorted(
                            k for k in WAIT_REPLY_MISPLACED_PRE_SEND_KEYS if k in wr_dict
                        )
                        if bad_wr:
                            raise ValueError(
                                f"步骤 {step_path}: wait_reply 中禁止配置 {', '.join(bad_wr)}，请移至步骤顶层"
                            )
                        rmm = wr_dict.get("reply_match_mode")
                        if rmm is not None and rmm not in ("any", "direct_only", "direct_or_mention"):
                            raise ValueError(
                                f"步骤 {step_path}: wait_reply.reply_match_mode '{rmm}' 无效"
                            )
                        raw_retry_kws = _validate_strict_str_list(
                            wr_dict.get("retry_keywords"),
                            field_name=f"步骤 {step_path} wait_reply.retry_keywords",
                        )
                        clean_retry_kws = [k.strip() for k in raw_retry_kws if k.strip()]
                        if raw_retry_kws and len(clean_retry_kws) != len(raw_retry_kws):
                            raise ValueError(
                                f"步骤 {step_path}: wait_reply.retry_keywords 不允许包含空白字符串"
                            )
                        raw_attempts = _validate_strict_int(
                            wr_dict.get("max_retry_attempts"),
                            field_name=f"步骤 {step_path} wait_reply.max_retry_attempts",
                            min_val=0,
                            max_val=10,
                        )
                        raw_regex = wr_dict.get("retry_delay_regex")
                        if raw_regex is not None and type(raw_regex) is not str:
                            raise ValueError(
                                f"步骤 {step_path}: wait_reply.retry_delay_regex 必须为字符串"
                            )
                        raw_unit = wr_dict.get("retry_delay_unit")
                        if raw_unit is not None and raw_unit not in ("minutes", "seconds"):
                            raise ValueError(
                                f"步骤 {step_path}: wait_reply.retry_delay_unit '{raw_unit}' 无效"
                            )
                        raw_buf = _validate_strict_finite_number(
                            wr_dict.get("retry_delay_buffer_seconds"),
                            field_name=f"步骤 {step_path} wait_reply.retry_delay_buffer_seconds",
                            min_val=0.0,
                            max_val=600.0,
                        )
                        raw_def = _validate_strict_finite_number(
                            wr_dict.get("retry_default_delay_seconds"),
                            field_name=f"步骤 {step_path} wait_reply.retry_default_delay_seconds",
                            min_val=1.0,
                            max_val=3600.0,
                        )
                        raw_max = _validate_strict_finite_number(
                            wr_dict.get("retry_max_delay_seconds"),
                            field_name=f"步骤 {step_path} wait_reply.retry_max_delay_seconds",
                            min_val=1.0,
                            max_val=3600.0,
                        )
                        has_delay_cfg = any(
                            x is not None
                            for x in (raw_regex, raw_unit, raw_buf, raw_def, raw_max)
                        )
                        enabled_kws = len(clean_retry_kws) > 0
                        enabled_att = raw_attempts is not None and raw_attempts > 0
                        if enabled_kws and not enabled_att:
                            raise ValueError(
                                f"步骤 {step_path}: 配置 retry_keywords 时必须设置 max_retry_attempts >= 1"
                            )
                        if enabled_att and not enabled_kws:
                            raise ValueError(
                                f"步骤 {step_path}: 设置 max_retry_attempts >= 1 时必须至少配置 1 个 retry_keywords"
                            )
                        if not enabled_kws and not enabled_att and has_delay_cfg:
                            raise ValueError(
                                f"步骤 {step_path}: 未启用占用重试时禁止残留 retry_delay_* 参数"
                            )
                        if raw_regex is not None:
                            if not raw_regex.strip():
                                raise ValueError(
                                    f"步骤 {step_path}: wait_reply.retry_delay_regex 不能为空白字符串"
                                )
                            try:
                                validate_regex_pattern(raw_regex)
                            except RegexValidationError as exc:
                                raise ValueError(
                                    f"步骤 {step_path}: wait_reply.retry_delay_regex 无效: {exc}"
                                ) from exc
                        if enabled_kws and enabled_att:
                            if not exclusive_lock:
                                raise ValueError(
                                    f"步骤 {step_path}: 启用占用延迟重试时必须开启账号独占锁 exclusive_lock=true"
                                )
                            eff_def = (
                                raw_def
                                if raw_def is not None
                                else DEFAULT_RETRY_DEFAULT_DELAY_SECONDS
                            )
                            eff_max = (
                                raw_max
                                if raw_max is not None
                                else DEFAULT_RETRY_MAX_DELAY_SECONDS
                            )
                            if eff_max < eff_def:
                                raise ValueError(
                                    f"步骤 {step_path}: retry_max_delay_seconds({eff_max}) 不能小于 retry_default_delay_seconds({eff_def})"
                                )

                        raw_q_kws = _validate_strict_str_list(
                            wr_dict.get("quota_exhausted_keywords"),
                            field_name=f"步骤 {step_path} wait_reply.quota_exhausted_keywords",
                        )
                        clean_q_kws = [k.strip() for k in raw_q_kws if k.strip()]
                        if raw_q_kws and len(clean_q_kws) != len(raw_q_kws):
                            raise ValueError(
                                f"步骤 {step_path}: wait_reply.quota_exhausted_keywords 不允许包含空白字符串"
                            )
                        raw_q_regex = wr_dict.get("quota_exhausted_regex")
                        has_q_regex = False
                        if raw_q_regex is not None:
                            if type(raw_q_regex) is not str:
                                raise ValueError(
                                    f"步骤 {step_path}: wait_reply.quota_exhausted_regex 必须为字符串"
                                )
                            if not raw_q_regex.strip():
                                raise ValueError(
                                    f"步骤 {step_path}: wait_reply.quota_exhausted_regex 不能为空白字符串"
                                )
                            try:
                                validate_regex_pattern(raw_q_regex)
                            except RegexValidationError as exc:
                                raise ValueError(
                                    f"步骤 {step_path}: wait_reply.quota_exhausted_regex 无效: {exc}"
                                ) from exc
                            has_q_regex = True
                        raw_q_scope = wr_dict.get("quota_exhausted_scope")
                        if raw_q_scope is not None:
                            if type(raw_q_scope) is not str or raw_q_scope not in (
                                "playbook",
                                "account",
                            ):
                                raise ValueError(
                                    f"步骤 {step_path}: wait_reply.quota_exhausted_scope 必须为 'playbook' 或 'account'"
                                )
                            if not clean_q_kws and not has_q_regex:
                                raise ValueError(
                                    f"步骤 {step_path}: 未配置次数已满关键词或正则时禁止残留 quota_exhausted_scope"
                                )

                elif s_type == "wait":
                    total_counter["steps"] += multiplier
                    if total_counter["steps"] > MAX_TOTAL_EXECUTED_STEPS:
                        raise ValueError(
                            f"步骤 {step_path}: 静态预估总执行步数超过上限（最大 {MAX_TOTAL_EXECUTED_STEPS} 步）"
                        )
                    if s_dict.get("mode") == "bot_keyword_or_timeout":
                        obs_role = s_dict.get("observer_role")
                        if not obs_role or obs_role not in role_names:
                            raise ValueError(
                                f"等待步骤 {step_path} 引用了未定义的观察角色 '{obs_role}'"
                            )
                    sw_name = s_dict.get("start_window_name")
                    sw_secs = s_dict.get("start_window_seconds")
                    if bool(sw_name) != (sw_secs is not None):
                        raise ValueError(
                            f"步骤 {step_path}: start_window_name 与 start_window_seconds 必须成对配置"
                        )
                    if sw_name:
                        declared_windows.add(str(sw_name).strip())

                elif s_type == "map_var":
                    total_counter["steps"] += multiplier
                    if total_counter["steps"] > MAX_TOTAL_EXECUTED_STEPS:
                        raise ValueError(
                            f"步骤 {step_path}: 静态预估总执行步数超过上限（最大 {MAX_TOTAL_EXECUTED_STEPS} 步）"
                        )
                    src_var = s_dict.get("source_var")
                    tgt_var = s_dict.get("target_var")
                    if not isinstance(src_var, str) or not src_var.strip():
                        raise ValueError(f"步骤 {step_path}: map_var 必须指定 source_var")
                    if not isinstance(tgt_var, str) or not tgt_var.strip():
                        raise ValueError(f"步骤 {step_path}: map_var 必须指定 target_var")
                    rules = s_dict.get("rules") or []
                    if not isinstance(rules, list) or len(rules) == 0:
                        raise ValueError(f"步骤 {step_path}: map_var 至少需要 1 条映射规则")
                    for r_idx, rule in enumerate(rules):
                        r_dict = _as_dict(rule)
                        pats = r_dict.get("patterns") or []
                        if not pats or any(not isinstance(p, str) or not p.strip() for p in pats):
                            raise ValueError(
                                f"步骤 {step_path}: 映射规则 #{r_idx + 1} patterns 必须为非空字符串列表"
                            )
                        r_val = r_dict.get("value")
                        if not isinstance(r_val, str) or not r_val.strip():
                            raise ValueError(
                                f"步骤 {step_path}: 映射规则 #{r_idx + 1} value 不能为空"
                            )
                        _validate_map_var_template(
                            r_val, step_path=step_path, label=f"规则 #{r_idx + 1} value"
                        )
                    default_val = s_dict.get("default_value")
                    if default_val is not None:
                        _validate_map_var_template(
                            default_val, step_path=step_path, label="default_value"
                        )
                    elif s_dict.get("on_unmatched", "use_default") == "use_default":
                        raise ValueError(
                            f"步骤 {step_path}: on_unmatched='use_default' 时必须配置 default_value"
                        )

                elif s_type == "assign_targets":
                    if is_cleanup:
                        raise ValueError(
                            f"步骤 {step_path}: on_failure_steps 清理步骤中禁止包含 assign_targets"
                        )
                    total_counter["steps"] += multiplier
                    if total_counter["steps"] > MAX_TOTAL_EXECUTED_STEPS:
                        raise ValueError(
                            f"步骤 {step_path}: 静态预估总执行步数超过上限（最大 {MAX_TOTAL_EXECUTED_STEPS} 步）"
                        )
                    if s_dict.get("command") is not None:
                        raise ValueError(f"步骤 {step_path}: assign_targets 不允许配置 command")
                    if s_dict.get("rules"):
                        raise ValueError(f"步骤 {step_path}: assign_targets 不允许配置 rules")

                    _validate_target_pool(
                        s_dict, step_path=step_path, step_label="assign_targets"
                    )

                    src_var = s_dict.get("source_var")
                    if type(src_var) is not str or not src_var.strip():
                        raise ValueError(f"步骤 {step_path}: assign_targets 必须指定非空 source_var")

                    attr_key = s_dict.get("account_attr_key")
                    if type(attr_key) is not str or not attr_key.strip() or len(attr_key.strip()) > 60:
                        raise ValueError(
                            f"步骤 {step_path}: assign_targets account_attr_key 必须为 1..60 字符的非空字符串"
                        )

                    out_var = s_dict.get("output_var")
                    if type(out_var) is not str or not ASSIGN_OUTPUT_VAR_RE.match(out_var.strip()):
                        raise ValueError(
                            f"步骤 {step_path}: assign_targets output_var 必须匹配 [A-Za-z_][A-Za-z0-9_]{{0,59}}"
                        )

                    pat = s_dict.get("target_extract_regex")
                    if type(pat) is not str or not pat.strip():
                        raise ValueError(
                            f"步骤 {step_path}: assign_targets 必须指定非空 target_extract_regex"
                        )
                    try:
                        validate_regex_pattern(pat)
                        compiled_pat = re.compile(pat)
                    except (RegexValidationError, re.error) as exc:
                        raise ValueError(
                            f"步骤 {step_path}: target_extract_regex 无效: {exc}"
                        ) from exc
                    if "target" not in compiled_pat.groupindex or "attr" not in compiled_pat.groupindex:
                        raise ValueError(
                            f"步骤 {step_path}: target_extract_regex 必须同时包含命名捕获组 (?P<target>...) 与 (?P<attr>...)"
                        )

                    exp_min = s_dict.get("expected_targets_min")
                    if exp_min is not None:
                        _validate_strict_int(
                            exp_min,
                            field_name=f"步骤 {step_path} expected_targets_min",
                            min_val=1,
                            max_val=50,
                        )

                    allow_multi = s_dict.get("allow_multi_attr")
                    if allow_multi is not None and type(allow_multi) is not bool:
                        raise ValueError(
                            f"步骤 {step_path}: allow_multi_attr 必须为布尔值"
                        )

                    uncfg_policy = s_dict.get("unconfigured_policy")
                    if uncfg_policy is not None and uncfg_policy not in ("fallback_neutral", "fail"):
                        raise ValueError(
                            f"步骤 {step_path}: 不支持的 unconfigured_policy '{uncfg_policy}'"
                        )

                    ovf_policy = s_dict.get("overflow_policy")
                    if ovf_policy is not None and ovf_policy not in (
                        "weakest_first",
                        "round_robin",
                        "fixed_first",
                    ):
                        raise ValueError(
                            f"步骤 {step_path}: 不支持的 overflow_policy '{ovf_policy}'"
                        )

                    cm = s_dict.get("counter_map")
                    if not isinstance(cm, dict) or len(cm) == 0 or len(cm) > MAX_COUNTER_MAP_ENTRIES:
                        raise ValueError(
                            f"步骤 {step_path}: counter_map 必须为键数量 1..{MAX_COUNTER_MAP_ENTRIES} 的非空字典"
                        )
                    for cm_k, cm_vals in cm.items():
                        if type(cm_k) is not str or not cm_k.strip():
                            raise ValueError(
                                f"步骤 {step_path}: counter_map 的键必须为非空字符串"
                            )
                        if not isinstance(cm_vals, list) or len(cm_vals) > MAX_COUNTER_MAP_ENTRIES:
                            raise ValueError(
                                f"步骤 {step_path}: counter_map['{cm_k}'] 必须为长度 <= {MAX_COUNTER_MAP_ENTRIES} 的字符串列表"
                            )
                        for cm_v in cm_vals:
                            if type(cm_v) is not str or not cm_v.strip():
                                raise ValueError(
                                    f"步骤 {step_path}: counter_map['{cm_k}'] 的元素必须为非空字符串"
                                )

                    declared_assignments.add(out_var.strip())

                elif s_type == "bind_group":
                    if is_cleanup:
                        raise ValueError(
                            f"步骤 {step_path}: on_failure_steps 清理步骤中禁止包含 bind_group"
                        )
                    total_counter["steps"] += multiplier
                    if total_counter["steps"] > MAX_TOTAL_EXECUTED_STEPS:
                        raise ValueError(
                            f"步骤 {step_path}: 静态预估总执行步数超过上限（最大 {MAX_TOTAL_EXECUTED_STEPS} 步）"
                        )
                    if s_dict.get("command") is not None:
                        raise ValueError(f"步骤 {step_path}: bind_group 不允许配置 command")
                    if s_dict.get("rules"):
                        raise ValueError(f"步骤 {step_path}: bind_group 不允许配置 rules")
                    if s_dict.get("target_var") is not None or s_dict.get("default_value") is not None:
                        raise ValueError(
                            f"步骤 {step_path}: bind_group 不允许配置 target_var / default_value"
                        )
                    if (
                        s_dict.get("save_success_accounts_to") is not None
                        or s_dict.get("append_success_accounts_to") is not None
                    ):
                        raise ValueError(
                            f"步骤 {step_path}: bind_group 不允许配置 save_success_accounts_to / append_success_accounts_to"
                        )

                    out_group = s_dict.get("output_group")
                    if type(out_group) is not str or not ASSIGN_OUTPUT_VAR_RE.match(
                        out_group.strip()
                    ):
                        raise ValueError(
                            f"步骤 {step_path}: bind_group output_group 必须匹配 [A-Za-z_][A-Za-z0-9_]{{0,59}}"
                        )
                    norm_og = out_group.strip()
                    raw_tg = s_dict.get("target_group")
                    norm_tg = raw_tg.strip() if isinstance(raw_tg, str) else ""
                    # CR-01：显式拦截规范化后 target_group == output_group 同名自引用（无论前序是否已声明）
                    if norm_tg and norm_tg == norm_og:
                        raise ValueError(
                            f"步骤 {step_path}: bind_group 禁止 target_group 与 output_group 同名自引用 '{norm_og}'"
                        )

                    _validate_target_pool(
                        s_dict, step_path=step_path, step_label="bind_group"
                    )

                    src_var = s_dict.get("source_var")
                    if type(src_var) is not str or not src_var.strip():
                        raise ValueError(f"步骤 {step_path}: bind_group 必须指定非空 source_var")

                    ext_re = s_dict.get("extract_regex")
                    if ext_re is not None:
                        if type(ext_re) is not str or not ext_re.strip():
                            raise ValueError(
                                f"步骤 {step_path}: extract_regex 必须为非空字符串"
                            )
                        try:
                            validate_regex_pattern(ext_re)
                            re.compile(ext_re)
                        except (RegexValidationError, re.error) as exc:
                            raise ValueError(
                                f"步骤 {step_path}: extract_regex 无效: {exc}"
                            ) from exc

                    m_mode = s_dict.get("match_mode")
                    if m_mode is not None and m_mode not in (
                        "username_or_name",
                        "username_only",
                    ):
                        raise ValueError(
                            f"步骤 {step_path}: 不支持的 match_mode '{m_mode}'"
                        )

                    min_m = _validate_strict_int(
                        s_dict.get("min_matched"),
                        field_name=f"步骤 {step_path} min_matched",
                        min_val=1,
                        max_val=50,
                    )
                    max_m = _validate_strict_int(
                        s_dict.get("max_matched"),
                        field_name=f"步骤 {step_path} max_matched",
                        min_val=1,
                        max_val=50,
                    )
                    eff_min_m = min_m if min_m is not None else 1
                    if max_m is not None and max_m < eff_min_m:
                        raise ValueError(
                            f"步骤 {step_path}: max_matched({max_m}) 不能小于 min_matched({eff_min_m})"
                        )

                    fb_policy = s_dict.get("fallback_policy")
                    if fb_policy is not None and fb_policy not in ("fail", "keep_first"):
                        raise ValueError(
                            f"步骤 {step_path}: 不支持的 fallback_policy '{fb_policy}'"
                        )

                    declared_groups.add(norm_og)
                    if enclosing_bind_groups:
                        enclosing_bind_groups[-1].add(norm_og)

                elif s_type == "solve_permutation":
                    total_counter["steps"] += multiplier
                    if total_counter["steps"] > MAX_TOTAL_EXECUTED_STEPS:
                        raise ValueError(
                            f"步骤 {step_path}: 静态预估总执行步数超过上限（最大 {MAX_TOTAL_EXECUTED_STEPS} 步）"
                        )
                    if s_dict.get("command") is not None:
                        raise ValueError(
                            f"步骤 {step_path}: solve_permutation 不允许配置 command"
                        )
                    if s_dict.get("rules"):
                        raise ValueError(
                            f"步骤 {step_path}: solve_permutation 不允许配置 rules"
                        )
                    if any(
                        s_dict.get(k) is not None and s_dict.get(k) != [] and s_dict.get(k) != ""
                        for k in (
                            "target_role",
                            "target_roles",
                            "target_scope",
                            "target_group",
                            "save_success_accounts_to",
                            "append_success_accounts_to",
                        )
                    ):
                        raise ValueError(
                            f"步骤 {step_path}: solve_permutation 不允许配置目标池或名单保存字段"
                        )

                    src_var = s_dict.get("source_var")
                    if type(src_var) is not str or not src_var.strip():
                        raise ValueError(
                            f"步骤 {step_path}: solve_permutation 必须指定非空 source_var"
                        )
                    tgt_var = s_dict.get("target_var")
                    if type(tgt_var) is not str or not ASSIGN_OUTPUT_VAR_RE.match(
                        tgt_var.strip()
                    ):
                        raise ValueError(
                            f"步骤 {step_path}: solve_permutation target_var 必须匹配 [A-Za-z_][A-Za-z0-9_]{{0,59}}"
                        )

                    raw_slots = _validate_strict_str_list(
                        s_dict.get("slots"), field_name=f"步骤 {step_path} slots"
                    )
                    clean_slots = [x.strip() for x in raw_slots if x.strip()]
                    if (
                        len(clean_slots) != len(raw_slots)
                        or not (
                            MIN_PERMUTATION_SLOTS
                            <= len(clean_slots)
                            <= MAX_PERMUTATION_SLOTS
                        )
                        or len(set(clean_slots)) != len(clean_slots)
                    ):
                        raise ValueError(
                            f"步骤 {step_path}: slots 必须为 {MIN_PERMUTATION_SLOTS}..{MAX_PERMUTATION_SLOTS} 个去重非空字符串"
                        )

                    raw_entities = _validate_strict_str_list(
                        s_dict.get("entities"), field_name=f"步骤 {step_path} entities"
                    )
                    clean_entities = [x.strip() for x in raw_entities if x.strip()]
                    if (
                        len(clean_entities) != len(raw_entities)
                        or len(clean_entities) != len(clean_slots)
                        or len(set(clean_entities)) != len(clean_entities)
                    ):
                        raise ValueError(
                            f"步骤 {step_path}: entities 必须为与 slots 等长的去重非空字符串列表"
                        )

                    slot_set = set(clean_slots)
                    entity_set = set(clean_entities)
                    q_entity = s_dict.get("query_entity")
                    if type(q_entity) is not str or q_entity.strip() not in entity_set:
                        raise ValueError(
                            f"步骤 {step_path}: query_entity 必须属于 entities"
                        )

                    tb = s_dict.get("tie_breaker")
                    if tb is not None and tb not in ("highest_frequency", "first_slot"):
                        raise ValueError(
                            f"步骤 {step_path}: 不支持的 tie_breaker '{tb}'"
                        )

                    on_unsat = s_dict.get("on_unsatisfiable")
                    if on_unsat is not None and on_unsat not in ("use_default", "fail"):
                        raise ValueError(
                            f"步骤 {step_path}: 不支持的 on_unsatisfiable '{on_unsat}'"
                        )

                    c_rules = s_dict.get("constraint_rules")
                    if (
                        not isinstance(c_rules, list)
                        or not (1 <= len(c_rules) <= MAX_CONSTRAINT_RULES)
                    ):
                        raise ValueError(
                            f"步骤 {step_path}: constraint_rules 数量必须在 1..{MAX_CONSTRAINT_RULES} 之间"
                        )

                    n_slots = len(clean_slots)
                    for r_idx, raw_r in enumerate(c_rules):
                        rd = _as_dict(raw_r)
                        m_type = rd.get("match_type") or "regex"
                        if m_type not in ("contains", "regex"):
                            raise ValueError(
                                f"步骤 {step_path} 约束规则 #{r_idx + 1}: 不支持的 match_type '{m_type}'"
                            )
                        pat = rd.get("pattern")
                        if type(pat) is not str or not pat.strip() or len(pat) > 200:
                            raise ValueError(
                                f"步骤 {step_path} 约束规则 #{r_idx + 1}: pattern 必须为 1..200 字符的非空字符串"
                            )
                        if m_type == "regex":
                            try:
                                validate_regex_pattern(pat)
                                re.compile(pat)
                            except (RegexValidationError, re.error) as exc:
                                raise ValueError(
                                    f"步骤 {step_path} 约束规则 #{r_idx + 1}: pattern 正则无效: {exc}"
                                ) from exc

                        op = rd.get("op")
                        if op not in VALID_PERMUTATION_OPS:
                            raise ValueError(
                                f"步骤 {step_path} 约束规则 #{r_idx + 1}: 不支持的谓词 '{op}'"
                            )
                        ent = rd.get("entity")
                        if type(ent) is not str or ent.strip() not in entity_set:
                            raise ValueError(
                                f"步骤 {step_path} 约束规则 #{r_idx + 1}: entity '{ent}' 不在 entities 中"
                            )
                        ent_s = ent.strip()

                        if op in SLOT_OPS:
                            if rd.get("ref_entity") is not None or rd.get("offset") is not None:
                                raise ValueError(
                                    f"步骤 {step_path} 约束规则 #{r_idx + 1}: 谓词 '{op}' 不允许配置 ref_entity / offset"
                                )
                            raw_r_slots = _validate_strict_str_list(
                                rd.get("slots"),
                                field_name=f"步骤 {step_path} 约束规则 #{r_idx + 1} slots",
                            )
                            r_slots = [x.strip() for x in raw_r_slots if x.strip()]
                            if (
                                not r_slots
                                or len(r_slots) != len(raw_r_slots)
                                or len(set(r_slots)) != len(r_slots)
                                or any(rs not in slot_set for rs in r_slots)
                            ):
                                raise ValueError(
                                    f"步骤 {step_path} 约束规则 #{r_idx + 1}: slots 必须去重且全部属于步骤 slots"
                                )
                            if op in SINGLE_SLOT_OPS and len(r_slots) != 1:
                                raise ValueError(
                                    f"步骤 {step_path} 约束规则 #{r_idx + 1}: 谓词 '{op}' 的 slots 长度必须为 1"
                                )
                        elif op in RELATION_OPS:
                            if rd.get("slots") is not None:
                                raise ValueError(
                                    f"步骤 {step_path} 约束规则 #{r_idx + 1}: 谓词 '{op}' 不允许配置 slots"
                                )
                            ref_ent = rd.get("ref_entity")
                            if (
                                type(ref_ent) is not str
                                or ref_ent.strip() not in entity_set
                                or ref_ent.strip() == ent_s
                            ):
                                raise ValueError(
                                    f"步骤 {step_path} 约束规则 #{r_idx + 1}: 谓词 '{op}' 必须指定与 entity 不同的有效 ref_entity"
                                )
                            if op == "relative_offset":
                                off = rd.get("offset")
                                if (
                                    type(off) is not int
                                    or off == 0
                                    or abs(off) >= n_slots
                                ):
                                    raise ValueError(
                                        f"步骤 {step_path} 约束规则 #{r_idx + 1}: relative_offset 的 offset 必须为非零整数且在 {-(n_slots - 1)}..{n_slots - 1} 之间"
                                    )
                            elif rd.get("offset") is not None:
                                raise ValueError(
                                    f"步骤 {step_path} 约束规则 #{r_idx + 1}: 谓词 '{op}' 不允许配置 offset"
                                )

                    raw_ec = s_dict.get("entity_costs")
                    if raw_ec is not None:
                        if not isinstance(raw_ec, dict) or len(raw_ec) == 0:
                            raise ValueError(
                                f"步骤 {step_path}: entity_costs 必须为非空字典"
                            )
                        seen_ec: set[str] = set()
                        for raw_k, raw_v in raw_ec.items():
                            if type(raw_k) is not str or not raw_k.strip():
                                raise ValueError(
                                    f"步骤 {step_path}: entity_costs 的键必须为非空字符串"
                                )
                            ck = raw_k.strip()
                            if ck not in entity_set:
                                raise ValueError(
                                    f"步骤 {step_path}: entity_costs 中的实体 '{ck}' 不在 entities 中"
                                )
                            if ck in seen_ec:
                                raise ValueError(
                                    f"步骤 {step_path}: entity_costs 包含重复实体键 '{ck}'"
                                )
                            seen_ec.add(ck)
                            if type(raw_v) not in (int, float) or not math.isfinite(float(raw_v)) or float(raw_v) < 0.0:
                                raise ValueError(
                                    f"步骤 {step_path}: entity_costs['{ck}'] 必须为有限非负数字（严禁布尔值或字符串）"
                                )

                    raw_ex_var = s_dict.get("exclude_slots_var")
                    if raw_ex_var is not None:
                        if type(raw_ex_var) is not str or not ASSIGN_OUTPUT_VAR_RE.match(
                            raw_ex_var.strip()
                        ):
                            raise ValueError(
                                f"步骤 {step_path}: solve_permutation exclude_slots_var 必须匹配 [A-Za-z_][A-Za-z0-9_]{{0,59}}"
                            )
                        if raw_ex_var.strip() == tgt_var.strip():
                            raise ValueError(
                                f"步骤 {step_path}: exclude_slots_var 不能与 target_var 同名 '{raw_ex_var.strip()}'"
                            )

                    def_val = s_dict.get("default_value")
                    if def_val is not None:
                        _validate_map_var_template(
                            def_val, step_path=step_path, label="default_value"
                        )
                        dv_str = def_val.strip()
                        if "{{" not in dv_str and "}}" not in dv_str and dv_str not in slot_set:
                            raise ValueError(
                                f"步骤 {step_path}: solve_permutation 静态 default_value '{dv_str}' 必须属于 slots"
                            )

                elif s_type == "loop":
                    if is_cleanup:
                        raise ValueError(
                            f"步骤 {step_path}: on_failure_steps 清理步骤中禁止包含 loop"
                        )
                    next_depth = loop_depth + 1
                    if next_depth > MAX_STEP_NESTING_DEPTH:
                        raise ValueError(
                            f"步骤 {step_path}: 循环嵌套深度超过上限（最大 {MAX_STEP_NESTING_DEPTH} 层）"
                        )
                    max_iter = s_dict.get("max_iterations")
                    if (
                        not isinstance(max_iter, int)
                        or isinstance(max_iter, bool)
                        or max_iter < 1
                        or max_iter > MAX_LOOP_ITERATIONS
                    ):
                        raise ValueError(
                            f"步骤 {step_path}: loop max_iterations 必须为 1..{MAX_LOOP_ITERATIONS} 的整数"
                        )
                    iter_var = s_dict.get("iterations_var")
                    if iter_var is not None and str(iter_var).strip():
                        if not _ITERATIONS_VAR_RE.match(str(iter_var).strip()):
                            raise ValueError(
                                f"步骤 {step_path}: loop iterations_var 仅允许 vars.<key> 格式"
                            )
                    if s_dict.get("break_when") is not None:
                        _validate_condition_dict(
                            s_dict["break_when"], step_path=step_path, field_name="break_when"
                        )
                    sub_steps = s_dict.get("steps") or []
                    if not isinstance(sub_steps, list) or len(sub_steps) == 0:
                        raise ValueError(f"步骤 {step_path}: loop 至少需要包含 1 个子步骤")

                    eff_iter = _resolve_loop_iterations(s_dict, vars_map)
                    # 按静态最大轮次（max_iterations）和当前 vars 解析值取较大者做步数上限兜底，防改参爆步
                    bound_iter = max(max_iter, eff_iter)
                    outer_groups_snapshot = set(declared_groups)
                    inner_bind_groups: set[str] = set()
                    _validate_step_list(
                        sub_steps,
                        is_cleanup=False,
                        loop_depth=next_depth,
                        path_prefix=step_path,
                        multiplier=multiplier * bound_iter,
                        enclosing_bind_groups=enclosing_bind_groups + (inner_bind_groups,),
                    )
                    # D2：loop 内新由 bind_group 声明的分组仅限本 loop 作用域，退出后不泄漏至外层
                    for bg in inner_bind_groups - outer_groups_snapshot:
                        declared_groups.discard(bg)
                else:
                    raise ValueError(f"步骤 {step_path}: 不支持的步骤类型 '{s_type}'")

        _validate_step_list(
            list(steps or []),
            is_cleanup=False,
            loop_depth=0,
            path_prefix="",
            multiplier=1,
        )

        cleanup_list = list(on_failure_steps or [])
        if len(cleanup_list) > MAX_CLEANUP_STEPS:
            raise ValueError(
                f"清理步骤数量超过上限（最大 {MAX_CLEANUP_STEPS} 步，当前 {len(cleanup_list)} 步）"
            )
        _validate_step_list(
            cleanup_list,
            is_cleanup=True,
            loop_depth=0,
            path_prefix="cleanup",
            multiplier=1,
        )

        PlaybookService.validate_steps_regex(steps)
        PlaybookService.validate_steps_regex(on_failure_steps, path_prefix="cleanup")

        if trigger_type != PlaybookTriggerType.MANUAL:
            validate_playbook_trigger_config(trigger_type, trigger_config)

    @staticmethod
    async def validate_roles_resources(
        db: AsyncSession,
        owner_user_id: int,
        roles: dict[str, Any],
        *,
        check_explicit: bool = True,
        check_task_set: bool = True,
        label_prefix: str = "",
    ) -> list[tuple[str, int, str]]:
        """
        统一校验剧本角色引用的底层资源归属与状态：
        - explicit：批量校验 account_ids 存在且属于 owner_user_id；
        - by_task_set：批量校验 task_set_id 存在、属于 owner_user_id 且 is_active=True（D2/D4，空启用集合允许保存草稿）；
        - 返回校验通过的 by_task_set 引用 [(role_name, task_set_id, task_set_name), ...] 供命令集 warnings 使用。
        """
        roles_dict = _to_plain_dict(roles)
        explicit_ids: set[int] = set()
        task_set_refs: list[tuple[str, int]] = []

        for r_name, r_def in roles_dict.items():
            r_obj = _as_dict(r_def)
            selector = _as_dict(r_obj.get("selector"))
            mode = selector.get("mode", "by_tags")
            if check_explicit and mode == "explicit":
                explicit_ids.update(int(aid) for aid in (selector.get("account_ids") or []))
            elif check_task_set and mode == "by_task_set":
                raw_tid = selector.get("task_set_id")
                if type(raw_tid) is not int or raw_tid < 1:
                    raise ValueError(
                        f"{label_prefix}角色[{r_name}]引用的 task_set_id 必须为正整数"
                    )
                task_set_refs.append((str(r_name), raw_tid))

        if check_explicit and explicit_ids:
            res = await db.execute(
                select(Account.id).where(
                    Account.id.in_(sorted(explicit_ids)),
                    Account.owner_user_id == owner_user_id,
                )
            )
            found_acc = set(res.scalars().all())
            missing = [str(aid) for aid in sorted(explicit_ids) if aid not in found_acc]
            if missing:
                raise ValueError(
                    f"{label_prefix}角色中引用的账号 ID {', '.join(missing)} 不存在或不属于当前管理员"
                )

        resolved_task_sets: list[tuple[str, int, str]] = []
        if check_task_set and task_set_refs:
            unique_ids = sorted({tid for _, tid in task_set_refs})
            ts_res = await db.execute(
                select(TaskSet).where(
                    TaskSet.id.in_(unique_ids),
                    TaskSet.owner_user_id == owner_user_id,
                )
            )
            ts_map = {ts.id: ts for ts in ts_res.scalars().all()}
            for r_name, tid in task_set_refs:
                ts = ts_map.get(tid)
                if not ts:
                    raise ValueError(
                        f"{label_prefix}角色[{r_name}]引用的任务集合 #{tid} 不存在或无权访问"
                    )
                if not ts.is_active:
                    raise ValueError(
                        f"{label_prefix}角色[{r_name}]引用的任务集合 '{ts.name}' (#{ts.id}) 已停用，请先启用或改选其他任务集合"
                    )
                resolved_task_sets.append((r_name, ts.id, ts.name))

        return resolved_task_sets

    @staticmethod
    def estimate_rate_capacity(
        roles: dict[str, Any],
        steps: list[dict[str, Any]],
        *,
        vars_map: Optional[dict[str, Any]] = None,
        resolved_role_counts: Optional[dict[str, int]] = None,
        rate_limit_enabled: Optional[bool] = None,
        group_rate_limit: Optional[int] = None,
        global_rate_limit: Optional[int] = None,
        account_rate_limit: Optional[int] = None,
        rate_window_seconds: Optional[int] = None,
        member_delay_scale: Optional[float] = None,
        member_delay_max_seconds: Optional[float] = None,
        output_template_warmup: Optional[dict[str, Any]] = None,
        trace: Optional[dict[str, Any]] = None,
    ) -> PlaybookCapacityCheck:
        """
        CR-03 全轮次三层容量静态预检：
        - 完整展开所有有界 loop 全部轮次（不截断为 2 轮）；
        - 识别同层相邻互补 when 条件互斥分支并取窗口峰值 max（绝不叠算互斥分支）；
        - 跟踪动态参与名单（save_success_accounts_to / append_success_accounts_to）人数上界；
        - by_tags / by_task_set 且 limit=None 且无实查人数时计入 count_unknown_roles（若仍有限流启用层则强制 is_sufficient=False；全关/全0遵循 D05 放行）；
        - 严格对齐 rate_limiter.py 滑动窗口（<= now - window 过期）及统一合法化规则（CR-04），同时核验群/全局/单账号三层上限（0=该层不限制）。
        """
        env_defaults = normalize_rate_limit_from_env(get_settings())
        enabled = (
            env_defaults.enabled
            if rate_limit_enabled is None
            else normalize_rate_limit_bool(
                rate_limit_enabled,
                fallback=env_defaults.enabled,
                source="estimate_rate_capacity.rate_limit_enabled",
            )
        )
        grp_limit = (
            env_defaults.group_limit
            if group_rate_limit is None
            else normalize_rate_limit_value(
                group_rate_limit,
                fallback=env_defaults.group_limit,
                source="estimate_rate_capacity.group_rate_limit",
            )
        )
        glb_limit = (
            env_defaults.global_limit
            if global_rate_limit is None
            else normalize_rate_limit_value(
                global_rate_limit,
                fallback=env_defaults.global_limit,
                source="estimate_rate_capacity.global_rate_limit",
            )
        )
        acc_limit = (
            env_defaults.account_limit
            if account_rate_limit is None
            else normalize_rate_limit_value(
                account_rate_limit,
                fallback=env_defaults.account_limit,
                source="estimate_rate_capacity.account_rate_limit",
            )
        )
        win_secs = (
            env_defaults.window_seconds
            if rate_window_seconds is None
            else normalize_rate_window_seconds(
                rate_window_seconds,
                fallback=env_defaults.window_seconds,
                source="estimate_rate_capacity.rate_window_seconds",
            )
        )
        pb_env_defaults = normalize_playbook_engine_from_env(get_settings())
        eff_delay_scale = (
            pb_env_defaults.playbook_member_delay_scale
            if member_delay_scale is None
            else normalize_playbook_member_delay_scale(
                member_delay_scale,
                fallback=pb_env_defaults.playbook_member_delay_scale,
                source="estimate_rate_capacity.member_delay_scale",
            )
        )
        eff_delay_max = (
            pb_env_defaults.playbook_member_delay_max_seconds
            if member_delay_max_seconds is None
            else normalize_playbook_member_delay_max_seconds(
                member_delay_max_seconds,
                fallback=pb_env_defaults.playbook_member_delay_max_seconds,
                source="estimate_rate_capacity.member_delay_max_seconds",
            )
        )
        all_unlimited = (not enabled) or (
            grp_limit == 0 and glb_limit == 0 and acc_limit == 0
        )

        roles_dict = _to_plain_dict(roles)
        steps_list = _to_plain_list(steps)
        merged_vars = dict(vars_map or {})

        role_slots: dict[str, Optional[list[str]]] = {}
        count_unknown_roles: list[str] = []

        for r_name, r_def in roles_dict.items():
            r_obj = _as_dict(r_def)
            if resolved_role_counts is not None and r_name in resolved_role_counts:
                cnt = max(0, int(resolved_role_counts[r_name]))
                role_slots[r_name] = [f"{r_name}#{i}" for i in range(cnt)]
                continue

            selector = _as_dict(r_obj.get("selector"))
            min_count = max(1, int(r_obj.get("min_count") or 1))
            mode = selector.get("mode", "by_tags")
            limit = selector.get("limit")

            if mode == "explicit":
                raw_ids = selector.get("account_ids") or []
                uniq_cnt = len(dict.fromkeys(raw_ids))
                if limit is not None and int(limit) > 0:
                    uniq_cnt = min(uniq_cnt, int(limit))
                role_slots[r_name] = [f"{r_name}#{i}" for i in range(uniq_cnt)]
            elif mode in ("by_tags", "by_task_set"):
                if limit is not None and int(limit) > 0:
                    cnt = max(int(limit), min_count)
                    role_slots[r_name] = [f"{r_name}#{i}" for i in range(cnt)]
                else:
                    role_slots[r_name] = None
                    count_unknown_roles.append(r_name)
            else:
                if limit is not None and int(limit) > 0:
                    cnt = max(int(limit), min_count)
                    role_slots[r_name] = [f"{r_name}#{i}" for i in range(cnt)]
                else:
                    role_slots[r_name] = None
                    count_unknown_roles.append(r_name)

        role_order = list(roles_dict.keys())

        def _resolve_candidate_pool_slots(
            s_dict: dict[str, Any],
            group_slots: dict[str, Optional[list[str]]],
        ) -> Optional[list[str]]:
            target_role = s_dict.get("target_role")
            target_roles = s_dict.get("target_roles")
            target_scope = s_dict.get("target_scope")
            target_group = s_dict.get("target_group")

            slots: Optional[list[str]] = None
            if isinstance(target_role, str) and target_role.strip():
                slots = role_slots.get(target_role)
            elif isinstance(target_roles, list) and target_roles:
                merged: list[str] = []
                seen: set[str] = set()
                for tr in target_roles:
                    tr_slots = role_slots.get(tr)
                    if tr_slots is None:
                        return None
                    for sl in tr_slots:
                        if sl not in seen:
                            seen.add(sl)
                            merged.append(sl)
                slots = merged
            elif target_scope == "all_roles":
                merged = []
                seen = set()
                for r_name in role_order:
                    r_sl = role_slots.get(r_name)
                    if r_sl is None:
                        return None
                    for sl in r_sl:
                        if sl not in seen:
                            seen.add(sl)
                            merged.append(sl)
                slots = merged
            elif isinstance(target_group, str) and target_group.strip():
                slots = group_slots.get(target_group)

            if slots is None:
                return None
            return list(slots)

        def _resolve_target_slots(
            s_dict: dict[str, Any],
            group_slots: dict[str, Optional[list[str]]],
        ) -> Optional[list[str]]:
            slots = _resolve_candidate_pool_slots(s_dict, group_slots)
            if slots is None:
                return None
            if s_dict.get("execution_mode", "single") == "single":
                return list(slots[:1])
            return list(slots)

        # CR-CODE-04 & CR-03（Rev 3 双集合唤醒抽象）：
        # 保守多路径前沿状态推演（同时覆盖群峰值、单账号峰值、动态名单、双集合唤醒状态与全部后续后缀路径）
        # 每个状态：(window_events=[(t, slot)], cur_t, groups, peak_group, peak_account, unknown, must_warmed, may_warmed)
        # 恒满足不变量 must_warmed <= may_warmed；时间推进（含 wait 清窗）原样透传双集合。
        _CapState = tuple[
            list[tuple[float, str]],
            float,
            dict[str, Optional[list[str]]],
            int,
            int,
            bool,
            frozenset[str],
            frozenset[str],
        ]
        eps = 1e-9
        max_frontier = 64

        has_tpl_warmup = isinstance(output_template_warmup, dict) and bool(
            str(output_template_warmup.get("pre_send_command") or "").strip()
        )
        tpl_pre_delay = (
            max(
                0.0,
                float(
                    output_template_warmup.get("pre_send_delay_seconds")
                    if output_template_warmup.get("pre_send_delay_seconds") is not None
                    else DEFAULT_PRE_SEND_DELAY_SECONDS
                ),
            )
            if has_tpl_warmup and output_template_warmup is not None
            else 0.0
        )

        if trace is not None:
            trace.setdefault("compression_events", [])
            trace.setdefault("uncertain_splits", [])

        def _trim_events(
            events: list[tuple[float, str]],
            now_t: float,
        ) -> list[tuple[float, str]]:
            cutoff = now_t - float(win_secs)
            return [(t, sl) for t, sl in events if t > cutoff + eps]

        def _advance_state_time(state: _CapState, delta: float) -> _CapState:
            if delta <= 0:
                return state
            evs, cur_t, groups, pk_g, pk_a, unk, must_w, may_w = state
            new_t = cur_t + delta
            return (_trim_events(evs, new_t), new_t, groups, pk_g, pk_a, unk, must_w, may_w)

        def _record_state_send(state: _CapState, send_t: float, slot: str) -> _CapState:
            evs, _cur_t, groups, pk_g, pk_a, unk, must_w, may_w = state
            trimmed = _trim_events(evs, send_t)
            trimmed.append((send_t, slot))
            new_pk_g = max(pk_g, len(trimmed))
            slot_cnt = sum(1 for _, sl in trimmed if sl == slot)
            new_pk_a = max(pk_a, slot_cnt)
            return (trimmed, send_t, groups, new_pk_g, new_pk_a, unk, must_w, may_w)

        def _with_warmed(
            state: _CapState, must_w: frozenset[str], may_w: frozenset[str]
        ) -> _CapState:
            return (state[0], state[1], state[2], state[3], state[4], state[5], must_w, may_w)

        def _dedup_and_bound_frontier(states: list[_CapState]) -> list[_CapState]:
            merged: dict[tuple[Any, Any, frozenset[str], frozenset[str]], _CapState] = {}
            for st in states:
                evs, cur_t, groups, pk_g, pk_a, unk, must_w, may_w = st
                rel_evs = tuple((round(cur_t - t, 6), sl) for t, sl in evs)
                grp_sig = tuple(
                    sorted(
                        (k, None if v is None else tuple(v)) for k, v in groups.items()
                    )
                )
                key = (rel_evs, grp_sig, must_w, may_w)
                prev = merged.get(key)
                if prev is None:
                    merged[key] = st
                else:
                    merged[key] = (
                        prev[0],
                        prev[1],
                        prev[2],
                        max(prev[3], pk_g),
                        max(prev[4], pk_a),
                        prev[5] or unk,
                        prev[6],
                        prev[7],
                    )

            uniq = list(merged.values())
            if len(uniq) <= max_frontier:
                return uniq

            def _state_rank(st: _CapState) -> tuple[int, int, int, int, int]:
                evs, _cur_t, groups, pk_g, pk_a, _unk, _mw, _yw = st
                slot_counts: dict[str, int] = {}
                for _, sl in evs:
                    slot_counts[sl] = slot_counts.get(sl, 0) + 1
                max_live_acc = max(slot_counts.values(), default=0)
                grp_sz = sum(len(v) if v is not None else 1000 for v in groups.values())
                return (len(evs), max_live_acc, grp_sz, pk_g, pk_a)

            uniq.sort(key=_state_rank, reverse=True)
            kept = uniq[: max_frontier - 1]
            dropped = uniq[max_frontier - 1 :]

            # 保守包络合并剩余分支（将各槽最大在窗数置于 t=0.0 最新时刻，同时保留交集 must_warmed 与并集 may_warmed）
            env_pk_g = max(s[3] for s in dropped)
            env_pk_a = max(s[4] for s in dropped)
            env_unk = any(s[5] for s in dropped)
            env_must_w: frozenset[str] = frozenset.intersection(*(s[6] for s in dropped))
            env_may_w: frozenset[str] = frozenset.union(*(s[7] for s in dropped))
            max_slot_live: dict[str, int] = {}
            all_dropped_gks: set[str] = set()
            for evs, _cur_t, groups, _pg, _pa, _uk, _mw, _yw in dropped:
                per_slot: dict[str, int] = {}
                for _, sl in evs:
                    per_slot[sl] = per_slot.get(sl, 0) + 1
                for sl, cnt in per_slot.items():
                    if cnt > max_slot_live.get(sl, 0):
                        max_slot_live[sl] = cnt
                all_dropped_gks.update(groups.keys())

            # CR-C01：压缩前沿时对存在分歧的有序名单绝不并集拼接（会丢失首人/尾部次序），
            # 仅当全部 dropped 状态对该分组完全一致时保留精确有序列表，否则 Fail-Closed 标 None(unknown)
            _missing_grp = object()
            env_groups: dict[str, Optional[list[str]]] = {}
            for gk in all_dropped_gks:
                first_val: Any = _missing_grp
                consistent = True
                for _evs, _cur_t, groups, _pg, _pa, _uk, _mw, _yw in dropped:
                    gv = groups.get(gk, _missing_grp)
                    if gv is None or gv is _missing_grp:
                        consistent = False
                        break
                    if first_val is _missing_grp:
                        first_val = gv
                    elif gv != first_val:
                        consistent = False
                        break
                if consistent and isinstance(first_val, list):
                    env_groups[gk] = list(first_val)
                else:
                    env_groups[gk] = None
            env_evs: list[tuple[float, str]] = []
            for sl, cnt in max_slot_live.items():
                for _ in range(cnt):
                    env_evs.append((0.0, sl))
            kept.append(
                (env_evs, 0.0, env_groups, env_pk_g, env_pk_a, env_unk, env_must_w, env_may_w)
            )
            if trace is not None:
                trace["compression_events"].append(
                    {
                        "pre_count": len(uniq),
                        "post_count": len(kept),
                        "dropped_count": len(dropped),
                        "env_must_warmed": sorted(env_must_w),
                        "env_may_warmed": sorted(env_may_w),
                    }
                )
            return kept

        def _collect_send_declared_groups(seq: list[dict[str, Any]]) -> set[str]:
            found: set[str] = set()
            for st in seq:
                st_type = st.get("type")
                if st_type == "send_command":
                    for gf in ("save_success_accounts_to", "append_success_accounts_to"):
                        gv = st.get(gf)
                        if isinstance(gv, str) and gv.strip():
                            found.add(gv.strip())
                elif st_type == "loop":
                    found.update(
                        _collect_send_declared_groups(
                            [_as_dict(x) for x in (st.get("steps") or []) if _as_dict(x)]
                        )
                    )
            return found

        def _strip_loop_local_groups(
            states: list[_CapState],
            local_only_keys: set[str],
        ) -> list[_CapState]:
            if not local_only_keys:
                return states
            cleaned: list[_CapState] = []
            for evs_s, t_s, grps_s, pg_s, pa_s, unk_s, mw_s, yw_s in states:
                new_grps = {
                    k: (list(v) if v is not None else None)
                    for k, v in grps_s.items()
                    if k not in local_only_keys
                }
                cleaned.append((evs_s, t_s, new_grps, pg_s, pa_s, unk_s, mw_s, yw_s))
            return cleaned

        def _simulate_step_on_state(
            s_dict: dict[str, Any],
            state: _CapState,
            *,
            treat_when_as_satisfied: bool = False,
            outer_declared_groups: frozenset[str] = frozenset(),
        ) -> list[_CapState]:
            evs, cur_t, groups, pk_g, pk_a, unk, must_w, may_w = state
            cur_groups = {
                k: (list(v) if v is not None else None) for k, v in groups.items()
            }
            has_when = s_dict.get("when") is not None and not treat_when_as_satisfied
            s_type = s_dict.get("type")

            if s_type == "send_command":
                slots = _resolve_target_slots(s_dict, cur_groups)
                save_to = s_dict.get("save_success_accounts_to")
                append_to = s_dict.get("append_success_accounts_to")
                if slots is None:
                    if save_to:
                        cur_groups[str(save_to).strip()] = None
                    if append_to:
                        cur_groups[str(append_to).strip()] = None
                    return [(list(evs), cur_t, cur_groups, pk_g, pk_a, True, must_w, may_w)]

                delay_range = apply_member_delay_policy(
                    s_dict.get("delay_between_members"),
                    scale=eff_delay_scale,
                    max_seconds=eff_delay_max,
                )
                min_delay = (
                    float(delay_range[0])
                    if isinstance(delay_range, list) and len(delay_range) == 2
                    else 0.0
                )
                pre_cmd = s_dict.get("pre_send_command")
                has_pre_send = isinstance(pre_cmd, str) and bool(pre_cmd.strip())
                pre_delay = (
                    max(0.0, float(s_dict["pre_send_delay_seconds"]))
                    if s_dict.get("pre_send_delay_seconds") is not None
                    else DEFAULT_PRE_SEND_DELAY_SECONDS
                )
                wr_cfg = _as_dict(s_dict.get("wait_reply")) if s_dict.get("wait_reply") else {}
                raw_max_retry = wr_cfg.get("max_retry_attempts")
                max_retry = int(raw_max_retry) if type(raw_max_retry) is int and raw_max_retry > 0 else 0
                min_retry_gap = 0.0
                if max_retry > 0:
                    unit_mult = (
                        60.0
                        if (wr_cfg.get("retry_delay_unit") or DEFAULT_RETRY_DELAY_UNIT) == "minutes"
                        else 1.0
                    )
                    buf_s = max(
                        0.0,
                        float(wr_cfg["retry_delay_buffer_seconds"])
                        if wr_cfg.get("retry_delay_buffer_seconds") is not None
                        else DEFAULT_RETRY_DELAY_BUFFER_SECONDS,
                    )
                    def_s = max(
                        1.0,
                        float(wr_cfg["retry_default_delay_seconds"])
                        if wr_cfg.get("retry_default_delay_seconds") is not None
                        else DEFAULT_RETRY_DEFAULT_DELAY_SECONDS,
                    )
                    max_s = max(
                        def_s,
                        float(wr_cfg["retry_max_delay_seconds"])
                        if wr_cfg.get("retry_max_delay_seconds") is not None
                        else DEFAULT_RETRY_MAX_DELAY_SECONDS,
                    )
                    if wr_cfg.get("retry_delay_regex") and str(wr_cfg["retry_delay_regex"]).strip():
                        min_retry_gap = min(unit_mult + buf_s, def_s, max_s)
                    else:
                        min_retry_gap = min(def_s, max_s)
                batch_timeout_cap = (
                    float(s_dict["batch_timeout_seconds"])
                    if s_dict.get("batch_timeout_seconds") is not None
                    else None
                )
                step_start_t = cur_t

                def _emit_member_branch(
                    base_st: _CapState,
                    send_t: float,
                    sl: str,
                    *,
                    do_pre_send: bool,
                    pre_delay_val: float,
                    next_must: frozenset[str],
                    next_may: frozenset[str],
                ) -> list[_CapState]:
                    cur_st = base_st
                    main_t = send_t
                    if do_pre_send:
                        cur_st = _record_state_send(cur_st, send_t, sl)
                        main_t = send_t + pre_delay_val
                    st_k0 = _with_warmed(
                        _record_state_send(cur_st, main_t, sl),
                        next_must,
                        next_may,
                    )
                    out_branches: list[_CapState] = [st_k0]
                    # CR-PLAN-07：短间隔重试（min_retry_gap < win_secs）按单成员推演 0..max_retry 全可达中间成功路径
                    if max_retry > 0 and min_retry_gap < float(win_secs):
                        cur_retry_st = st_k0
                        retry_t = main_t
                        for _k in range(1, max_retry + 1):
                            retry_t += min_retry_gap
                            if (
                                batch_timeout_cap is not None
                                and (retry_t - step_start_t) > batch_timeout_cap + eps
                            ):
                                break
                            cur_retry_st = _record_state_send(cur_retry_st, retry_t, sl)
                            out_branches.append(cur_retry_st)
                    return out_branches

                member_frontier: list[_CapState] = [
                    (list(evs), cur_t, cur_groups, pk_g, pk_a, unk, must_w, may_w)
                ]
                for idx, sl in enumerate(slots):
                    next_member_frontier: list[_CapState] = []
                    for m_st in member_frontier:
                        m_evs, m_t, m_groups, m_pg, m_pa, m_unk, m_must, m_may = m_st
                        send_t = m_t + (min_delay if idx > 0 and min_delay > 0 else 0.0)
                        base_st: _CapState = (
                            list(m_evs),
                            m_t,
                            {k: (list(v) if v is not None else None) for k, v in m_groups.items()},
                            m_pg,
                            m_pa,
                            m_unk,
                            m_must,
                            m_may,
                        )
                        if has_pre_send:
                            # 步骤自身 pre_send_command 优先，不叠加模板，也不改旧循环执行次数
                            nm = (m_must | {sl}) if has_tpl_warmup else m_must
                            ny = (m_may | {sl}) if has_tpl_warmup else m_may
                            next_member_frontier.extend(
                                _emit_member_branch(
                                    base_st,
                                    send_t,
                                    sl,
                                    do_pre_send=True,
                                    pre_delay_val=pre_delay,
                                    next_must=nm,
                                    next_may=ny,
                                )
                            )
                        elif has_tpl_warmup:
                            if sl in m_must:
                                # 必然已唤醒：仅直接发送
                                next_member_frontier.extend(
                                    _emit_member_branch(
                                        base_st,
                                        send_t,
                                        sl,
                                        do_pre_send=False,
                                        pre_delay_val=0.0,
                                        next_must=m_must,
                                        next_may=m_may,
                                    )
                                )
                            elif sl not in m_may:
                                # 必然未唤醒：仅先模板唤醒再发送
                                next_member_frontier.extend(
                                    _emit_member_branch(
                                        base_st,
                                        send_t,
                                        sl,
                                        do_pre_send=True,
                                        pre_delay_val=tpl_pre_delay,
                                        next_must=m_must | {sl},
                                        next_may=m_may | {sl},
                                    )
                                )
                            else:
                                # 不确定（may_warmed - must_warmed）：分裂推演「直接发送」与「先唤醒后发送」双分支
                                direct_branches = _emit_member_branch(
                                    base_st,
                                    send_t,
                                    sl,
                                    do_pre_send=False,
                                    pre_delay_val=0.0,
                                    next_must=m_must | {sl},
                                    next_may=m_may | {sl},
                                )
                                warmup_branches = _emit_member_branch(
                                    base_st,
                                    send_t,
                                    sl,
                                    do_pre_send=True,
                                    pre_delay_val=tpl_pre_delay,
                                    next_must=m_must | {sl},
                                    next_may=m_may | {sl},
                                )
                                if trace is not None:
                                    trace["uncertain_splits"].append(
                                        {
                                            "step_id": s_dict.get("id"),
                                            "slot": sl,
                                            "direct_peak_group": max(b[3] for b in direct_branches),
                                            "warmup_peak_group": max(b[3] for b in warmup_branches),
                                            "direct_peak_account": max(b[4] for b in direct_branches),
                                            "warmup_peak_account": max(b[4] for b in warmup_branches),
                                        }
                                    )
                                next_member_frontier.extend(direct_branches)
                                next_member_frontier.extend(warmup_branches)
                        else:
                            next_member_frontier.extend(
                                _emit_member_branch(
                                    base_st,
                                    send_t,
                                    sl,
                                    do_pre_send=False,
                                    pre_delay_val=0.0,
                                    next_must=m_must,
                                    next_may=m_may,
                                )
                            )

                    member_frontier = _dedup_and_bound_frontier(next_member_frontier)

                exec_states: list[_CapState] = []
                any_time_advanced = False
                any_warmup_changed = False
                for m_st in member_frontier:
                    n_evs, n_t, n_groups, n_pg, n_pa, n_unk, n_must, n_may = m_st
                    if n_t > cur_t:
                        any_time_advanced = True
                    if n_must != must_w or n_may != may_w:
                        any_warmup_changed = True
                    out_groups = {
                        k: (list(v) if v is not None else None) for k, v in n_groups.items()
                    }
                    if save_to:
                        out_groups[str(save_to).strip()] = list(slots)
                    if append_to:
                        g_key = str(append_to).strip()
                        if g_key in out_groups and out_groups[g_key] is None:
                            out_groups[g_key] = None
                        else:
                            existing = list(out_groups.get(g_key) or [])
                            seen_g = set(existing)
                            for sl in slots:
                                if sl not in seen_g:
                                    seen_g.add(sl)
                                    existing.append(sl)
                            out_groups[g_key] = existing
                    exec_states.append(
                        (n_evs, n_t, out_groups, n_pg, n_pa, n_unk, n_must, n_may)
                    )

                # 条件 send_command 若含正错峰/延时或改变了唤醒集合，同时保留跳过路径（0s 推进且未消费唤醒）
                if has_when and (any_time_advanced or any_warmup_changed):
                    exec_states.append(
                        (list(evs), cur_t, cur_groups, pk_g, pk_a, unk, must_w, may_w)
                    )
                return _dedup_and_bound_frontier(exec_states)

            if s_type == "wait":
                if s_dict.get("mode", "fixed") == "fixed":
                    # CR-CODE-04：带 when 的可跳过 fixed 等待绝不计入必然间隔
                    if has_when:
                        return [(list(evs), cur_t, cur_groups, pk_g, pk_a, unk, must_w, may_w)]
                    dur = max(0.0, float(s_dict.get("duration_seconds") or 0.0))
                    return [
                        _advance_state_time(
                            (list(evs), cur_t, cur_groups, pk_g, pk_a, unk, must_w, may_w), dur
                        )
                    ]
                # bot_keyword_or_timeout 按保守 0s 下界计，不虚构 Bot 延迟
                return [(list(evs), cur_t, cur_groups, pk_g, pk_a, unk, must_w, may_w)]

            if s_type in ("assign_targets", "solve_permutation"):
                # 纯内存计算（0 消息、0s），原样透传当前前沿状态
                return [(list(evs), cur_t, cur_groups, pk_g, pk_a, unk, must_w, may_w)]

            if s_type == "bind_group":
                # CR-02 R3：解析全候选池（不按 single 截断），预算 <= MAX_BIND_GROUP_ORDERED_BRANCHES 内
                # 完整枚举所有允许长度的有序排列 permutations(pool_slots, k)，超限立即早停置 None（Fail-Closed）
                pool_slots = _resolve_candidate_pool_slots(s_dict, cur_groups)
                out_key = str(s_dict.get("output_group") or "").strip()
                branch_states: list[_CapState] = []

                if not out_key:
                    branch_states.append(
                        (list(evs), cur_t, cur_groups, pk_g, pk_a, unk, must_w, may_w)
                    )
                elif pool_slots is None:
                    out_g = {
                        k_g: (list(v_g) if v_g is not None else None)
                        for k_g, v_g in cur_groups.items()
                    }
                    out_g[out_key] = None
                    branch_states.append(
                        (list(evs), cur_t, out_g, pk_g, pk_a, unk, must_w, may_w)
                    )
                elif len(pool_slots) == 0:
                    out_g = {
                        k_g: (list(v_g) if v_g is not None else None)
                        for k_g, v_g in cur_groups.items()
                    }
                    out_g[out_key] = []
                    branch_states.append(
                        (list(evs), cur_t, out_g, pk_g, pk_a, unk, must_w, may_w)
                    )
                else:
                    n_pool = len(pool_slots)
                    raw_min = int(s_dict.get("min_matched") or 1)
                    raw_max = s_dict.get("max_matched")
                    eff_max = (
                        min(n_pool, int(raw_max)) if raw_max is not None else n_pool
                    )
                    eff_min = min(eff_max, max(1, raw_min))

                    total_ordered = 0
                    exceeded = False
                    for k_len in range(eff_min, eff_max + 1):
                        total_ordered += math.perm(n_pool, k_len)
                        if total_ordered > MAX_BIND_GROUP_ORDERED_BRANCHES:
                            exceeded = True
                            break

                    if exceeded:
                        out_g = {
                            k_g: (list(v_g) if v_g is not None else None)
                            for k_g, v_g in cur_groups.items()
                        }
                        out_g[out_key] = None
                        branch_states.append(
                            (list(evs), cur_t, out_g, pk_g, pk_a, unk, must_w, may_w)
                        )
                    else:
                        for k_len in range(eff_min, eff_max + 1):
                            for perm in itertools.permutations(pool_slots, k_len):
                                out_g = {
                                    k_g: (list(v_g) if v_g is not None else None)
                                    for k_g, v_g in cur_groups.items()
                                }
                                out_g[out_key] = list(perm)
                                branch_states.append(
                                    (list(evs), cur_t, out_g, pk_g, pk_a, unk, must_w, may_w)
                                )

                # CR-C03：条件跳过（when）或允许失败继续（on_error="continue"）均须保留失败/未执行前状态分支
                can_keep_prev = has_when or (s_dict.get("on_error", "abort") == "continue")
                if can_keep_prev:
                    if out_key in cur_groups:
                        branch_states.append(
                            (list(evs), cur_t, cur_groups, pk_g, pk_a, unk, must_w, may_w)
                        )
                    elif s_dict.get("on_error", "abort") == "continue" and out_key:
                        empty_g = {
                            k_g: (list(v_g) if v_g is not None else None)
                            for k_g, v_g in cur_groups.items()
                        }
                        empty_g[out_key] = []
                        branch_states.append(
                            (list(evs), cur_t, empty_g, pk_g, pk_a, unk, must_w, may_w)
                        )
                return _dedup_and_bound_frontier(branch_states)

            if s_type == "loop":
                iters = max(
                    1, min(_resolve_loop_iterations(s_dict, merged_vars), MAX_LOOP_ITERATIONS)
                )
                sub_steps = [
                    _as_dict(st) for st in (s_dict.get("steps") or []) if _as_dict(st)
                ]
                can_skip_or_break = (
                    has_when
                    or s_dict.get("break_when") is not None
                    or s_dict.get("on_error", "abort") == "continue"
                )
                # CR-C02：计算仅本 loop 内由 bind_group 新声明的局部名单，退出循环时在全部出口路径清理
                direct_bind_keys = {
                    str(st.get("output_group") or "").strip()
                    for st in sub_steps
                    if st.get("type") == "bind_group" and str(st.get("output_group") or "").strip()
                }
                send_declared_in_loop = _collect_send_declared_groups(sub_steps)
                outer_keep_keys = set(outer_declared_groups) | set(cur_groups.keys())
                loop_local_only_keys = direct_bind_keys - send_declared_in_loop - outer_keep_keys

                cur_frontier: list[_CapState] = [
                    (list(evs), cur_t, cur_groups, pk_g, pk_a, unk, must_w, may_w)
                ]
                early_exit_states: list[_CapState] = (
                    [(list(evs), cur_t, dict(cur_groups), pk_g, pk_a, unk, must_w, may_w)]
                    if can_skip_or_break
                    else []
                )
                for _ in range(iters):
                    cur_frontier = _simulate_sequence_frontier(
                        sub_steps,
                        cur_frontier,
                        outer_declared_groups=frozenset(outer_keep_keys),
                    )
                    if can_skip_or_break:
                        early_exit_states.extend(cur_frontier)
                out_states = (
                    cur_frontier + early_exit_states if can_skip_or_break else cur_frontier
                )
                out_states = _strip_loop_local_groups(out_states, loop_local_only_keys)
                return _dedup_and_bound_frontier(out_states)

            return [(list(evs), cur_t, cur_groups, pk_g, pk_a, unk, must_w, may_w)]

        def _record_step_declared_groups(st: dict[str, Any], declared: set[str]) -> None:
            st_type = st.get("type")
            if st_type == "send_command":
                for gf in ("save_success_accounts_to", "append_success_accounts_to"):
                    gv = st.get(gf)
                    if isinstance(gv, str) and gv.strip():
                        declared.add(gv.strip())
            elif st_type == "bind_group":
                og = st.get("output_group")
                if isinstance(og, str) and og.strip():
                    declared.add(og.strip())
            elif st_type == "loop":
                declared.update(
                    _collect_send_declared_groups(
                        [_as_dict(x) for x in (st.get("steps") or []) if _as_dict(x)]
                    )
                )

        def _simulate_plain_frontier(
            seq: list[dict[str, Any]],
            frontier: list[_CapState],
            *,
            treat_when_as_satisfied: bool = False,
            outer_declared_groups: frozenset[str] = frozenset(),
        ) -> list[_CapState]:
            cur = frontier
            cur_declared = set(outer_declared_groups)
            for st in seq:
                nxt: list[_CapState] = []
                snap = frozenset(cur_declared)
                for f_state in cur:
                    nxt.extend(
                        _simulate_step_on_state(
                            st,
                            f_state,
                            treat_when_as_satisfied=treat_when_as_satisfied,
                            outer_declared_groups=snap,
                        )
                    )
                cur = _dedup_and_bound_frontier(nxt)
                _record_step_declared_groups(st, cur_declared)
            return cur

        def _simulate_sequence_frontier(
            seq: list[dict[str, Any]],
            frontier: list[_CapState],
            *,
            outer_declared_groups: frozenset[str] = frozenset(),
        ) -> list[_CapState]:
            cur = frontier
            cur_declared = set(outer_declared_groups)
            i = 0
            n = len(seq)
            while i < n:
                step = seq[i]
                atoms_i = _extract_conjunction_atoms(step.get("when"))
                sig_i = _condition_signature(atoms_i)

                if sig_i is not None and atoms_i:
                    blocks: list[tuple[list[tuple[str, str, Any]], list[dict[str, Any]]]] = []
                    j = i
                    while j < n:
                        a_j = _extract_conjunction_atoms(seq[j].get("when"))
                        s_j = _condition_signature(a_j)
                        if not a_j or s_j is None:
                            break
                        if not blocks:
                            blocks.append((a_j, [seq[j]]))
                            j += 1
                        elif _condition_signature(blocks[-1][0]) == s_j:
                            blocks[-1][1].append(seq[j])
                            j += 1
                        elif all(
                            _conjunctions_mutually_exclusive(prev_atoms, a_j)
                            for prev_atoms, _ in blocks
                        ):
                            blocks.append((a_j, [seq[j]]))
                            j += 1
                        else:
                            break

                    if len(blocks) >= 2:
                        # 分别保留全部互斥分支的状态，并供后续后缀与各维度独立取最坏上界
                        branch_results: list[_CapState] = []
                        snap = frozenset(cur_declared)
                        for _b_atoms, b_steps in blocks:
                            branch_results.extend(
                                _simulate_plain_frontier(
                                    b_steps,
                                    cur,
                                    treat_when_as_satisfied=True,
                                    outer_declared_groups=snap,
                                )
                            )
                            for bs in b_steps:
                                _record_step_declared_groups(bs, cur_declared)
                        # 若互斥组并非完备二划分（存在全部条件都不满足的路径），额外保留直通跳过路径
                        if not _is_exhaustive_complementary_pair(blocks):
                            branch_results.extend(cur)
                        cur = _dedup_and_bound_frontier(branch_results)
                        i = j
                        continue

                nxt: list[_CapState] = []
                snap = frozenset(cur_declared)
                for f_state in cur:
                    nxt.extend(
                        _simulate_step_on_state(
                            step, f_state, outer_declared_groups=snap
                        )
                    )
                cur = _dedup_and_bound_frontier(nxt)
                _record_step_declared_groups(step, cur_declared)
                i += 1
            return cur

        init_frontier: list[_CapState] = [
            ([], 0.0, {}, 0, 0, False, frozenset(), frozenset())
        ]
        final_frontier = _simulate_sequence_frontier(steps_list, init_frontier)
        peak_group = max((st[3] for st in final_frontier), default=0)
        peak_account = max((st[4] for st in final_frontier), default=0)
        unknown_in_steps = any(st[5] for st in final_frontier)
        if trace is not None:
            trace["final_frontier_count"] = len(final_frontier)
            trace["final_peak_group"] = peak_group
            trace["final_peak_account"] = peak_account

        if all_unlimited:
            est_grp = None if unknown_in_steps else peak_group
            est_acc = None if unknown_in_steps else peak_account
            return PlaybookCapacityCheck(
                estimated_peak_group_messages=est_grp,
                estimated_peak_account_messages=est_acc,
                rate_limit_enabled=enabled,
                group_rate_limit=grp_limit,
                global_rate_limit=glb_limit,
                account_rate_limit=acc_limit,
                rate_window_seconds=win_secs,
                count_unknown_roles=count_unknown_roles,
                is_sufficient=True,
                suggested_min_group_limit=None,
                suggested_min_global_limit=None,
                suggested_min_account_limit=None,
                warning=None,
            )

        if count_unknown_roles or unknown_in_steps:
            est_grp: Optional[int] = None if unknown_in_steps else peak_group
            est_acc: Optional[int] = None if unknown_in_steps else peak_account
            reasons: list[str] = []
            if count_unknown_roles:
                reasons.append(
                    f"角色 {', '.join(count_unknown_roles)} 未设置人数上限 limit，静态无法确认限流容量"
                )
            if grp_limit > 0 and est_grp is not None and est_grp > grp_limit:
                reasons.append(
                    f"已知部分 {win_secs}s 群峰值 {est_grp} 条已超群限流 {grp_limit}"
                )
            if glb_limit > 0 and est_grp is not None and est_grp > glb_limit:
                reasons.append(
                    f"已知部分 {win_secs}s 峰值 {est_grp} 条已超全局限流 {glb_limit}"
                )
            if acc_limit > 0 and est_acc is not None and est_acc > acc_limit:
                reasons.append(
                    f"已知部分 {win_secs}s 单号峰值 {est_acc} 条已超账号限流 {acc_limit}"
                )
            return PlaybookCapacityCheck(
                estimated_peak_group_messages=est_grp,
                estimated_peak_account_messages=est_acc,
                rate_limit_enabled=enabled,
                group_rate_limit=grp_limit,
                global_rate_limit=glb_limit,
                account_rate_limit=acc_limit,
                rate_window_seconds=win_secs,
                count_unknown_roles=count_unknown_roles,
                is_sufficient=False,
                suggested_min_group_limit=(
                    max(est_grp, grp_limit)
                    if grp_limit > 0 and est_grp is not None and est_grp > grp_limit
                    else None
                ),
                suggested_min_global_limit=(
                    max(est_grp, glb_limit)
                    if glb_limit > 0 and est_grp is not None and est_grp > glb_limit
                    else None
                ),
                suggested_min_account_limit=(
                    max(est_acc, acc_limit)
                    if acc_limit > 0 and est_acc is not None and est_acc > acc_limit
                    else None
                ),
                warning=(
                    "；".join(reasons)
                    + "。可前往后台「系统设置 → 发送限流」实时调整对应阈值（支持设为 0 不限）"
                    if reasons
                    else (
                        "动态分组路由排列组合超静态预估上限或候选池人数未知，无法确认容量充足"
                        if unknown_in_steps and not count_unknown_roles
                        else "存在未限制人数上限的角色，无法确认容量充足"
                    )
                ),
            )

        exceeds: list[str] = []
        suggestions: list[str] = []
        grp_exceeded = grp_limit > 0 and peak_group > grp_limit
        glb_exceeded = glb_limit > 0 and peak_group > glb_limit
        acc_exceeded = acc_limit > 0 and peak_account > acc_limit

        if grp_exceeded:
            exceeds.append(
                f"预计 {win_secs}s 群峰值 {peak_group} 条超过当前群限流 {grp_limit} 条"
            )
            suggestions.append(f"单群限流 >= {peak_group}（或设为 0 不限）")
        if glb_exceeded:
            exceeds.append(
                f"预计 {win_secs}s 总峰值 {peak_group} 条超过当前全局限流 {glb_limit} 条"
            )
            suggestions.append(f"全局限流 >= {peak_group}（或设为 0 不限）")
        if acc_exceeded:
            exceeds.append(
                f"预计 {win_secs}s 单账号峰值 {peak_account} 条超过当前单号限流 {acc_limit} 条"
            )
            suggestions.append(f"单账号限流 >= {peak_account}（或设为 0 不限）")

        is_sufficient = len(exceeds) == 0
        warning = (
            "；".join(exceeds)
            + f"。请前往后台「系统设置 → 发送限流」即时调整（建议{'、'.join(suggestions)}），保存后立即生效免重启；或确认后强制放行（运行期仍严格受真实限流保护）"
            if not is_sufficient
            else None
        )
        return PlaybookCapacityCheck(
            estimated_peak_group_messages=peak_group,
            estimated_peak_account_messages=peak_account,
            rate_limit_enabled=enabled,
            group_rate_limit=grp_limit,
            global_rate_limit=glb_limit,
            account_rate_limit=acc_limit,
            rate_window_seconds=win_secs,
            count_unknown_roles=[],
            is_sufficient=is_sufficient,
            suggested_min_group_limit=peak_group if grp_exceeded else None,
            suggested_min_global_limit=peak_group if glb_exceeded else None,
            suggested_min_account_limit=peak_account if acc_exceeded else None,
            warning=warning,
        )

    @staticmethod
    def build_playbook_out(
        pb: Playbook,
        *,
        rate_limit_overrides: Optional[dict[str, Any]] = None,
        playbook_engine_overrides: Optional[dict[str, Any]] = None,
        runtime_meta: Optional[PlaybookRuntimeMeta] = None,
        output_templates_map: Optional[dict[int, PlaybookOutputTemplate]] = None,
        now: Optional[datetime] = None,
    ) -> PlaybookOut:
        pb_vars = parse_json_dict(pb.vars_json)
        pb_roles = parse_json_dict(pb.roles_json)
        pb_steps = parse_json_list(pb.steps_json)
        pb_cleanup = parse_json_list(pb.on_failure_steps_json)
        mounts = parse_playbook_mounts(getattr(pb, "output_template_mounts_json", "[]"))
        tpl_map = output_templates_map or {}
        mounts_out = PlaybookOutputTemplateService.build_mount_out_list(mounts, tpl_map)

        cap_steps = pb_steps
        cap_warmup: Optional[dict[str, Any]] = None
        if mounts and tpl_map:
            mounted_entries = [
                (m, tpl_map[m["template_id"]])
                for m in mounts
                if m["template_id"] in tpl_map
            ]
            if mounted_entries:
                expanded = expand_playbook_with_output_templates(pb_steps, mounted_entries)
                cap_steps = expanded["effective_steps"]
                cap_warmup = expanded["output_template_warmup"]

        cap_check: Optional[PlaybookCapacityCheck] = None
        pb_ov = playbook_engine_overrides or {}
        try:
            cap_check = PlaybookService.estimate_rate_capacity(
                pb_roles,
                cap_steps,
                vars_map=pb_vars,
                output_template_warmup=cap_warmup,
                member_delay_scale=pb_ov.get("playbook_member_delay_scale"),
                member_delay_max_seconds=pb_ov.get("playbook_member_delay_max_seconds"),
                **(rate_limit_overrides or {}),
            )
        except Exception as exc:
            logger.debug(f"Playbook {pb.id} capacity check skipped: {exc}")
        quota_status = runtime_meta.quota_status if runtime_meta is not None else None
        next_run_at = get_playbook_next_run_at(pb, quota_status=quota_status, now=now)
        tz = get_app_timezone()
        tz_label = str(getattr(tz, "key", None) or tz)
        return PlaybookOut(
            id=pb.id,
            code=pb.code,
            name=pb.name,
            description=pb.description or "",
            group_id=pb.group_id,
            group_name=pb.group.name if getattr(pb, "group", None) else None,
            bot_identifier=pb.bot_identifier,
            trigger_type=pb.trigger_type,
            trigger_config=pb.trigger_config or "{}",
            daily_window_start=pb.daily_window_start,
            daily_window_end=pb.daily_window_end,
            schedule_run_count=int(getattr(pb, "schedule_run_count", None) or 1),
            schedule_run_interval_seconds=int(
                getattr(pb, "schedule_run_interval_seconds", None) or 60
            ),
            schedule_continue_on_error=bool(
                getattr(pb, "schedule_continue_on_error", False)
            ),
            quota_period=str(getattr(pb, "quota_period", None) or PlaybookQuotaPeriod.NONE.value),
            quota_max_runs=getattr(pb, "quota_max_runs", None),
            quota_reset_time=str(getattr(pb, "quota_reset_time", None) or "00:00"),
            quota_week_start_day=int(getattr(pb, "quota_week_start_day", None) or 1),
            quota_status=quota_status,
            next_run_at=next_run_at,
            active_run_id=runtime_meta.active_run_id if runtime_meta is not None else None,
            active_manual_batch=(
                runtime_meta.active_manual_batch if runtime_meta is not None else None
            ),
            last_run_status=runtime_meta.last_run_status if runtime_meta is not None else None,
            last_schedule_status=getattr(pb, "last_schedule_status", None),
            last_schedule_message=getattr(pb, "last_schedule_message", None),
            last_schedule_checked_at=_ensure_utc(getattr(pb, "last_schedule_checked_at", None)),
            app_timezone=tz_label,
            is_active=bool(pb.is_active),
            exclusive_lock=bool(pb.exclusive_lock),
            max_lock_ttl_seconds=int(pb.max_lock_ttl_seconds or 600),
            cancel_queued_conflict_tasks=bool(pb.cancel_queued_conflict_tasks),
            normalize_dot_prefix=bool(pb.normalize_dot_prefix),
            human_verify_keywords=parse_json_list(pb.human_verify_keywords_json),
            vars=pb_vars,
            roles=pb_roles,
            steps=pb_steps,
            on_failure_steps=pb_cleanup,
            output_template_mounts=mounts_out,
            capacity_check=cap_check,
            last_run_at=_ensure_utc(pb.last_run_at),
            created_at=_ensure_utc(pb.created_at),
            updated_at=_ensure_utc(pb.updated_at),
        )

    @staticmethod
    def build_run_step_out(step: PlaybookRunStep) -> PlaybookRunStepOut:
        return PlaybookRunStepOut(
            id=step.id,
            run_id=step.run_id,
            step_index=step.step_index,
            step_id=step.step_id,
            step_type=step.step_type,
            phase=step.phase,
            role_name=step.role_name,
            account_id=step.account_id,
            account_name=(
                step.account.name or step.account.phone
                if getattr(step, "account", None)
                else None
            ),
            rendered_command=step.rendered_command,
            telegram_message_id=step.telegram_message_id,
            bot_reply_text=step.bot_reply_text,
            bot_reply_msg_id=step.bot_reply_msg_id,
            extracted_vars=parse_json_dict(step.extracted_vars_json),
            status=step.status,
            error_message=step.error_message,
            duration_ms=step.duration_ms,
            started_at=_ensure_utc(step.started_at),
            completed_at=_ensure_utc(step.completed_at),
        )

    @staticmethod
    def build_run_out(run: PlaybookRun) -> PlaybookRunOut:
        snap = parse_json_dict(run.snapshot_json)
        pb_name = run.playbook.name if getattr(run, "playbook", None) else snap.get("name")
        pb_code = run.playbook.code if getattr(run, "playbook", None) else snap.get("code")
        return PlaybookRunOut(
            id=run.id,
            playbook_id=run.playbook_id,
            playbook_name=pb_name,
            playbook_code=pb_code,
            status=run.status,
            trigger_source=str(getattr(run, "trigger_source", None) or "manual"),
            ignore_quota_check=bool(getattr(run, "ignore_quota_check", False)),
            manual_batch_id=getattr(run, "manual_batch_id", None),
            batch_round_index=getattr(run, "batch_round_index", None),
            batch_total_rounds=getattr(run, "batch_total_rounds", None),
            current_step_index=run.current_step_index,
            resolved_roles=parse_json_dict(run.resolved_roles_json),
            context_vars=parse_json_dict(run.context_vars_json),
            error_message=run.error_message,
            started_at=_ensure_utc(run.started_at),
            completed_at=_ensure_utc(run.completed_at),
            heartbeat_at=_ensure_utc(run.heartbeat_at),
            created_at=_ensure_utc(run.created_at),
        )

    @staticmethod
    def build_run_detail_out(run: PlaybookRun) -> PlaybookRunDetailOut:
        base = PlaybookService.build_run_out(run)
        steps = [
            PlaybookService.build_run_step_out(s)
            for s in sorted(getattr(run, "steps", []) or [], key=lambda row: row.id)
        ]
        return PlaybookRunDetailOut(**base.model_dump(), steps=steps)

    @staticmethod
    async def get_by_id(
        db: AsyncSession,
        playbook_id: int,
        owner_user_id: Optional[int] = None,
    ) -> Optional[Playbook]:
        stmt = select(Playbook).options(selectinload(Playbook.group)).where(Playbook.id == playbook_id)
        if owner_user_id is not None:
            stmt = stmt.where(Playbook.owner_user_id == owner_user_id)
        res = await db.execute(stmt)
        return res.scalar_one_or_none()

    @staticmethod
    async def get_by_code(
        db: AsyncSession,
        owner_user_id: int,
        code: str,
    ) -> Optional[Playbook]:
        res = await db.execute(
            select(Playbook)
            .options(selectinload(Playbook.group))
            .where(Playbook.owner_user_id == owner_user_id, Playbook.code == code)
        )
        return res.scalar_one_or_none()

    @staticmethod
    async def get_all(
        db: AsyncSession,
        owner_user_id: int,
        skip: int = 0,
        limit: int = 100,
    ) -> list[Playbook]:
        res = await db.execute(
            select(Playbook)
            .options(selectinload(Playbook.group))
            .where(Playbook.owner_user_id == owner_user_id)
            .order_by(Playbook.id.desc())
            .offset(skip)
            .limit(limit)
        )
        return list(res.scalars().all())

    @staticmethod
    async def count(db: AsyncSession, owner_user_id: int) -> int:
        res = await db.execute(
            select(func.count(Playbook.id)).where(Playbook.owner_user_id == owner_user_id)
        )
        return res.scalar() or 0

    @staticmethod
    async def create(
        db: AsyncSession,
        owner_user_id: int,
        *,
        sync_scheduler: bool = True,
        **kwargs,
    ) -> Playbook:
        code = str(kwargs["code"]).strip()
        trigger_type = kwargs.get("trigger_type", PlaybookTriggerType.MANUAL)
        trigger_config = _dump_json(kwargs.get("trigger_config"), "{}")
        (
            schedule_run_count,
            schedule_run_interval_seconds,
            schedule_continue_on_error,
        ) = PlaybookService.validate_schedule_run_config(
            schedule_run_count=kwargs.get("schedule_run_count", 1),
            schedule_run_interval_seconds=kwargs.get("schedule_run_interval_seconds", 60),
            schedule_continue_on_error=kwargs.get("schedule_continue_on_error", False),
        )
        quota_period, quota_max_runs, quota_reset_time, quota_week_start_day = (
            validate_quota_config(
                quota_period=kwargs.get("quota_period", PlaybookQuotaPeriod.NONE.value),
                quota_max_runs=kwargs.get("quota_max_runs"),
                quota_reset_time=kwargs.get("quota_reset_time", "00:00"),
                quota_week_start_day=kwargs.get("quota_week_start_day", 1),
            )
        )
        vars_plain = _to_plain_dict(kwargs.get("vars"))
        roles_plain = _to_plain_dict(kwargs.pop("roles", {}))
        raw_steps = _to_plain_list(kwargs.pop("steps", []))
        raw_cleanup = _to_plain_list(kwargs.pop("on_failure_steps", []))
        raw_mounts = _to_plain_list(kwargs.pop("output_template_mounts", []))

        # CR-C08 / CR-CODE-05：先对原始未清洗结构做全量递归校验，杜绝清洗阶段截断混合 all+any 或静默删空 when={}
        PlaybookService.validate_playbook_config(
            code=code,
            trigger_type=trigger_type,
            trigger_config=trigger_config,
            roles=roles_plain,
            steps=raw_steps,
            on_failure_steps=raw_cleanup,
            vars=vars_plain,
            exclusive_lock=bool(kwargs.get("exclusive_lock", True)),
            schedule_run_count=schedule_run_count,
            schedule_run_interval_seconds=schedule_run_interval_seconds,
            schedule_continue_on_error=schedule_continue_on_error,
            quota_period=quota_period,
            quota_max_runs=quota_max_runs,
            quota_reset_time=quota_reset_time,
            quota_week_start_day=quota_week_start_day,
        )
        normalized_mounts, mounted_entries = (
            await PlaybookOutputTemplateService.validate_and_resolve_mounts(
                db, owner_user_id, raw_mounts
            )
        )
        if mounted_entries:
            expanded = expand_playbook_with_output_templates(raw_steps, mounted_entries)
            PlaybookService.validate_playbook_config(
                code=code,
                trigger_type=trigger_type,
                trigger_config=trigger_config,
                roles=roles_plain,
                steps=expanded["effective_steps"],
                on_failure_steps=raw_cleanup,
                vars=vars_plain,
                exclusive_lock=bool(kwargs.get("exclusive_lock", True)),
                quota_period=quota_period,
                quota_max_runs=quota_max_runs,
                quota_reset_time=quota_reset_time,
                quota_week_start_day=quota_week_start_day,
            )
        await PlaybookService.validate_roles_resources(
            db,
            owner_user_id,
            roles_plain,
            check_explicit=True,
            check_task_set=True,
        )

        steps_plain = [_clean_step_dict(s) for s in raw_steps]
        cleanup_plain = [_clean_step_dict(s) for s in raw_cleanup]

        pb = Playbook(
            owner_user_id=owner_user_id,
            code=code,
            name=str(kwargs["name"]).strip(),
            description=str(kwargs.get("description") or ""),
            group_id=kwargs.get("group_id"),
            bot_identifier=kwargs.get("bot_identifier"),
            trigger_type=trigger_type,
            trigger_config=trigger_config,
            daily_window_start=kwargs.get("daily_window_start"),
            daily_window_end=kwargs.get("daily_window_end"),
            schedule_run_count=schedule_run_count,
            schedule_run_interval_seconds=schedule_run_interval_seconds,
            schedule_continue_on_error=schedule_continue_on_error,
            quota_period=quota_period,
            quota_max_runs=quota_max_runs,
            quota_reset_time=quota_reset_time,
            quota_week_start_day=quota_week_start_day,
            is_active=bool(kwargs.get("is_active", True)),
            exclusive_lock=bool(kwargs.get("exclusive_lock", True)),
            max_lock_ttl_seconds=int(kwargs.get("max_lock_ttl_seconds", 600)),
            cancel_queued_conflict_tasks=bool(kwargs.get("cancel_queued_conflict_tasks", False)),
            normalize_dot_prefix=bool(kwargs.get("normalize_dot_prefix", True)),
            human_verify_keywords_json=_dump_json(
                kwargs.get("human_verify_keywords"), '["自证","验证码","举报机器人"]'
            ),
            vars_json=_dump_json(kwargs.get("vars"), "{}"),
            roles_json=json.dumps(roles_plain, ensure_ascii=False),
            steps_json=json.dumps(steps_plain, ensure_ascii=False),
            on_failure_steps_json=json.dumps(cleanup_plain, ensure_ascii=False),
            output_template_mounts_json=json.dumps(normalized_mounts, ensure_ascii=False),
        )
        db.add(pb)
        await db.flush()

        if sync_scheduler:
            await PlaybookService.sync_scheduler_job(pb)

        logger.info(f"Playbook created: id={pb.id} code={pb.code}")
        return pb

    @staticmethod
    async def update(
        db: AsyncSession,
        playbook_id: int,
        owner_user_id: int,
        *,
        sync_scheduler: bool = True,
        **kwargs,
    ) -> Optional[Playbook]:
        pb = await PlaybookService.get_by_id(db, playbook_id, owner_user_id)
        if not pb:
            return None

        # CR-C08：先在内存中组装完整合并配置并做全量校验，任何失败不触碰 ORM 对象
        merged_code = (
            str(kwargs["code"]).strip()
            if "code" in kwargs and kwargs["code"] is not None
            else pb.code
        )
        merged_trigger_type = (
            kwargs["trigger_type"]
            if "trigger_type" in kwargs and kwargs["trigger_type"] is not None
            else pb.trigger_type
        )
        merged_trigger_config = (
            _dump_json(kwargs["trigger_config"], "{}")
            if "trigger_config" in kwargs and kwargs["trigger_config"] is not None
            else (pb.trigger_config or "{}")
        )
        merged_schedule_run_count = (
            kwargs["schedule_run_count"]
            if "schedule_run_count" in kwargs and kwargs["schedule_run_count"] is not None
            else int(getattr(pb, "schedule_run_count", None) or 1)
        )
        merged_schedule_run_interval_seconds = (
            kwargs["schedule_run_interval_seconds"]
            if "schedule_run_interval_seconds" in kwargs
            and kwargs["schedule_run_interval_seconds"] is not None
            else int(getattr(pb, "schedule_run_interval_seconds", None) or 60)
        )
        merged_schedule_continue_on_error = (
            kwargs["schedule_continue_on_error"]
            if "schedule_continue_on_error" in kwargs
            and kwargs["schedule_continue_on_error"] is not None
            else bool(getattr(pb, "schedule_continue_on_error", False))
        )
        (
            merged_schedule_run_count,
            merged_schedule_run_interval_seconds,
            merged_schedule_continue_on_error,
        ) = PlaybookService.validate_schedule_run_config(
            schedule_run_count=merged_schedule_run_count,
            schedule_run_interval_seconds=merged_schedule_run_interval_seconds,
            schedule_continue_on_error=merged_schedule_continue_on_error,
        )
        merged_quota_period = (
            kwargs["quota_period"]
            if "quota_period" in kwargs and kwargs["quota_period"] is not None
            else (getattr(pb, "quota_period", None) or PlaybookQuotaPeriod.NONE.value)
        )
        merged_quota_max_runs = (
            kwargs["quota_max_runs"]
            if "quota_max_runs" in kwargs
            else getattr(pb, "quota_max_runs", None)
        )
        if merged_quota_period == PlaybookQuotaPeriod.NONE.value and "quota_max_runs" not in kwargs:
            merged_quota_max_runs = None
        merged_quota_reset_time = (
            kwargs["quota_reset_time"]
            if "quota_reset_time" in kwargs and kwargs["quota_reset_time"] is not None
            else (getattr(pb, "quota_reset_time", None) or "00:00")
        )
        merged_quota_week_start_day = (
            kwargs["quota_week_start_day"]
            if "quota_week_start_day" in kwargs and kwargs["quota_week_start_day"] is not None
            else int(getattr(pb, "quota_week_start_day", None) or 1)
        )
        merged_quota_period, merged_quota_max_runs, merged_quota_reset_time, merged_quota_week_start_day = (
            validate_quota_config(
                quota_period=merged_quota_period,
                quota_max_runs=merged_quota_max_runs,
                quota_reset_time=merged_quota_reset_time,
                quota_week_start_day=merged_quota_week_start_day,
            )
        )
        merged_roles = (
            _to_plain_dict(kwargs["roles"])
            if "roles" in kwargs and kwargs["roles"] is not None
            else parse_json_dict(pb.roles_json)
        )
        merged_vars = (
            _to_plain_dict(kwargs["vars"])
            if "vars" in kwargs and kwargs["vars"] is not None
            else parse_json_dict(pb.vars_json)
        )
        raw_steps = (
            _to_plain_list(kwargs["steps"])
            if "steps" in kwargs and kwargs["steps"] is not None
            else parse_json_list(pb.steps_json)
        )
        raw_cleanup = (
            _to_plain_list(kwargs["on_failure_steps"])
            if "on_failure_steps" in kwargs and kwargs["on_failure_steps"] is not None
            else parse_json_list(pb.on_failure_steps_json)
        )

        merged_exclusive_lock = (
            bool(kwargs["exclusive_lock"])
            if "exclusive_lock" in kwargs and kwargs["exclusive_lock"] is not None
            else bool(pb.exclusive_lock)
        )
        updating_mounts = (
            "output_template_mounts" in kwargs
            and kwargs["output_template_mounts"] is not None
        )
        raw_mounts = (
            _to_plain_list(kwargs["output_template_mounts"])
            if updating_mounts
            else parse_playbook_mounts(getattr(pb, "output_template_mounts_json", "[]"))
        )

        # CR-CODE-05 & CR-03：先校验原始结构与合并后的资源引用再落库，失败不触碰 ORM 对象
        PlaybookService.validate_playbook_config(
            code=merged_code,
            trigger_type=merged_trigger_type,
            trigger_config=merged_trigger_config,
            roles=merged_roles,
            steps=raw_steps,
            on_failure_steps=raw_cleanup,
            vars=merged_vars,
            exclusive_lock=merged_exclusive_lock,
            schedule_run_count=merged_schedule_run_count,
            schedule_run_interval_seconds=merged_schedule_run_interval_seconds,
            schedule_continue_on_error=merged_schedule_continue_on_error,
            quota_period=merged_quota_period,
            quota_max_runs=merged_quota_max_runs,
            quota_reset_time=merged_quota_reset_time,
            quota_week_start_day=merged_quota_week_start_day,
        )
        normalized_mounts, mounted_entries = (
            await PlaybookOutputTemplateService.validate_and_resolve_mounts(
                db, owner_user_id, raw_mounts
            )
        )
        if mounted_entries:
            expanded = expand_playbook_with_output_templates(raw_steps, mounted_entries)
            PlaybookService.validate_playbook_config(
                code=merged_code,
                trigger_type=merged_trigger_type,
                trigger_config=merged_trigger_config,
                roles=merged_roles,
                steps=expanded["effective_steps"],
                on_failure_steps=raw_cleanup,
                vars=merged_vars,
                exclusive_lock=merged_exclusive_lock,
                quota_period=merged_quota_period,
                quota_max_runs=merged_quota_max_runs,
                quota_reset_time=merged_quota_reset_time,
                quota_week_start_day=merged_quota_week_start_day,
            )
        await PlaybookService.validate_roles_resources(
            db,
            owner_user_id,
            merged_roles,
            check_explicit=("roles" in kwargs and kwargs["roles"] is not None),
            check_task_set=True,
        )

        merged_steps = (
            [_clean_step_dict(s) for s in raw_steps]
            if "steps" in kwargs and kwargs["steps"] is not None
            else raw_steps
        )
        merged_cleanup = (
            [_clean_step_dict(s) for s in raw_cleanup]
            if "on_failure_steps" in kwargs and kwargs["on_failure_steps"] is not None
            else raw_cleanup
        )

        # 全部校验通过后才写入 ORM 对象
        pb.code = merged_code
        pb.trigger_type = merged_trigger_type
        pb.trigger_config = merged_trigger_config
        pb.schedule_run_count = merged_schedule_run_count
        pb.schedule_run_interval_seconds = merged_schedule_run_interval_seconds
        pb.schedule_continue_on_error = merged_schedule_continue_on_error
        pb.quota_period = merged_quota_period
        pb.quota_max_runs = merged_quota_max_runs
        pb.quota_reset_time = merged_quota_reset_time
        pb.quota_week_start_day = merged_quota_week_start_day
        if "roles" in kwargs and kwargs["roles"] is not None:
            pb.roles_json = json.dumps(merged_roles, ensure_ascii=False)
        if "steps" in kwargs and kwargs["steps"] is not None:
            pb.steps_json = json.dumps(merged_steps, ensure_ascii=False)
        if "on_failure_steps" in kwargs and kwargs["on_failure_steps"] is not None:
            pb.on_failure_steps_json = json.dumps(merged_cleanup, ensure_ascii=False)
        if updating_mounts:
            pb.output_template_mounts_json = json.dumps(
                normalized_mounts, ensure_ascii=False
            )
        if "vars" in kwargs and kwargs["vars"] is not None:
            pb.vars_json = _dump_json(kwargs["vars"], "{}")
        if "human_verify_keywords" in kwargs and kwargs["human_verify_keywords"] is not None:
            pb.human_verify_keywords_json = _dump_json(
                kwargs["human_verify_keywords"], '["自证","验证码","举报机器人"]'
            )

        skip_keys = {
            "code",
            "trigger_type",
            "trigger_config",
            "schedule_run_count",
            "schedule_run_interval_seconds",
            "schedule_continue_on_error",
            "quota_period",
            "quota_max_runs",
            "quota_reset_time",
            "quota_week_start_day",
            "roles",
            "steps",
            "on_failure_steps",
            "output_template_mounts",
            "vars",
            "human_verify_keywords",
        }
        for key, value in kwargs.items():
            if key in skip_keys:
                continue
            if value is None and key in PlaybookService.NON_NULLABLE_UPDATE_FIELDS:
                continue
            if hasattr(pb, key):
                setattr(pb, key, value)

        await db.flush()
        if sync_scheduler:
            await PlaybookService.sync_scheduler_job(pb)
        return pb

    @staticmethod
    async def sync_scheduler_job(pb: Playbook) -> None:
        if pb.is_active and pb.trigger_type != PlaybookTriggerType.MANUAL:
            await add_playbook_job(pb)
        else:
            await remove_playbook_job(pb.id)

    @staticmethod
    async def delete(db: AsyncSession, playbook_id: int, owner_user_id: int) -> bool:
        pb = await PlaybookService.get_by_id(db, playbook_id, owner_user_id)
        if not pb:
            return False
        await remove_playbook_job(pb.id)
        # CR-C03：显式同事务清理关联冷却记录，防止 SQLite 未开启外键级联时删除重建复用 ID 继承旧冷却
        await db.execute(
            delete(PlaybookQuotaCooldown).where(PlaybookQuotaCooldown.playbook_id == pb.id)
        )
        await db.delete(pb)
        await db.flush()
        return True

    @staticmethod
    async def pause(db: AsyncSession, playbook_id: int, owner_user_id: int) -> Optional[Playbook]:
        pb = await PlaybookService.get_by_id(db, playbook_id, owner_user_id)
        if not pb:
            return None
        pb.is_active = False
        await pause_playbook_job(pb.id)
        await db.flush()
        return pb

    @staticmethod
    async def resume(db: AsyncSession, playbook_id: int, owner_user_id: int) -> Optional[Playbook]:
        pb = await PlaybookService.get_by_id(db, playbook_id, owner_user_id)
        if not pb:
            return None
        pb.is_active = True
        if pb.trigger_type != PlaybookTriggerType.MANUAL:
            resumed = await resume_playbook_job(pb.id)
            if not resumed:
                await add_playbook_job(pb)
        await db.flush()
        return pb

    @staticmethod
    async def list_runs(
        db: AsyncSession,
        owner_user_id: int,
        *,
        playbook_id: Optional[int] = None,
        status: Optional[str] = None,
        skip: int = 0,
        limit: int = 50,
    ) -> tuple[list[PlaybookRun], int]:
        stmt = (
            select(PlaybookRun)
            .options(selectinload(PlaybookRun.playbook))
            .where(PlaybookRun.owner_user_id == owner_user_id)
        )
        count_stmt = select(func.count(PlaybookRun.id)).where(
            PlaybookRun.owner_user_id == owner_user_id
        )
        if playbook_id is not None:
            stmt = stmt.where(PlaybookRun.playbook_id == playbook_id)
            count_stmt = count_stmt.where(PlaybookRun.playbook_id == playbook_id)
        if status:
            stmt = stmt.where(PlaybookRun.status == status)
            count_stmt = count_stmt.where(PlaybookRun.status == status)

        res = await db.execute(
            stmt.order_by(PlaybookRun.id.desc()).offset(skip).limit(limit)
        )
        total_res = await db.execute(count_stmt)
        return list(res.scalars().all()), int(total_res.scalar() or 0)

    @staticmethod
    async def get_run_detail(
        db: AsyncSession,
        run_id: int,
        owner_user_id: int,
    ) -> Optional[PlaybookRun]:
        res = await db.execute(
            select(PlaybookRun)
            .options(
                selectinload(PlaybookRun.playbook),
                selectinload(PlaybookRun.steps).selectinload(PlaybookRunStep.account),
            )
            .where(PlaybookRun.id == run_id, PlaybookRun.owner_user_id == owner_user_id)
        )
        return res.scalar_one_or_none()

    @staticmethod
    def build_manual_batch_out(batch: PlaybookManualBatch) -> PlaybookManualBatchOut:
        pb = getattr(batch, "playbook", None)
        return PlaybookManualBatchOut(
            id=batch.id,
            playbook_id=batch.playbook_id,
            playbook_name=pb.name if pb else None,
            playbook_code=pb.code if pb else None,
            status=batch.status,
            trigger_source=str(getattr(batch, "trigger_source", None) or "manual"),
            total_rounds=int(batch.total_rounds),
            executed_rounds=int(batch.executed_rounds),
            completed_rounds=int(batch.completed_rounds),
            failed_rounds=int(batch.failed_rounds),
            current_round=int(batch.current_round),
            interval_seconds=int(batch.interval_seconds),
            continue_on_error=bool(batch.continue_on_error),
            ignore_rate_limit_check=bool(batch.ignore_rate_limit_check),
            ignore_quota_check=bool(batch.ignore_quota_check),
            current_run_id=batch.current_run_id,
            next_round_at=_ensure_utc(batch.next_round_at),
            stop_reason=batch.stop_reason,
            started_at=_ensure_utc(batch.started_at),
            completed_at=_ensure_utc(batch.completed_at),
            heartbeat_at=_ensure_utc(batch.heartbeat_at),
            created_at=_ensure_utc(batch.created_at),
        )

    @staticmethod
    def build_manual_batch_detail_out(
        batch: PlaybookManualBatch,
        runs: list[PlaybookRun],
    ) -> PlaybookManualBatchDetailOut:
        base = PlaybookService.build_manual_batch_out(batch)
        return PlaybookManualBatchDetailOut(
            **base.model_dump(),
            runs=[PlaybookService.build_run_out(r) for r in runs],
        )

    @staticmethod
    async def list_manual_batches(
        db: AsyncSession,
        owner_user_id: int,
        *,
        playbook_id: Optional[int] = None,
        status: Optional[str] = None,
        skip: int = 0,
        limit: int = 50,
    ) -> tuple[list[PlaybookManualBatch], int]:
        stmt = (
            select(PlaybookManualBatch)
            .options(selectinload(PlaybookManualBatch.playbook))
            .where(PlaybookManualBatch.owner_user_id == owner_user_id)
        )
        count_stmt = select(func.count(PlaybookManualBatch.id)).where(
            PlaybookManualBatch.owner_user_id == owner_user_id
        )
        if playbook_id is not None:
            stmt = stmt.where(PlaybookManualBatch.playbook_id == playbook_id)
            count_stmt = count_stmt.where(PlaybookManualBatch.playbook_id == playbook_id)
        if status:
            stmt = stmt.where(PlaybookManualBatch.status == status)
            count_stmt = count_stmt.where(PlaybookManualBatch.status == status)

        res = await db.execute(
            stmt.order_by(PlaybookManualBatch.id.desc()).offset(skip).limit(limit)
        )
        total_res = await db.execute(count_stmt)
        return list(res.scalars().all()), int(total_res.scalar() or 0)

    @staticmethod
    async def get_manual_batch_detail(
        db: AsyncSession,
        batch_id: int,
        owner_user_id: int,
    ) -> tuple[Optional[PlaybookManualBatch], list[PlaybookRun]]:
        res = await db.execute(
            select(PlaybookManualBatch)
            .options(selectinload(PlaybookManualBatch.playbook))
            .where(
                PlaybookManualBatch.id == batch_id,
                PlaybookManualBatch.owner_user_id == owner_user_id,
            )
        )
        batch = res.scalar_one_or_none()
        if not batch:
            return None, []
        runs_res = await db.execute(
            select(PlaybookRun)
            .options(selectinload(PlaybookRun.playbook))
            .where(
                PlaybookRun.manual_batch_id == batch.id,
                PlaybookRun.owner_user_id == owner_user_id,
            )
            .order_by(PlaybookRun.id.asc())
        )
        return batch, list(runs_res.scalars().all())

    @staticmethod
    async def get_stats(
        db: AsyncSession,
        owner_user_id: int,
        *,
        now: Optional[datetime] = None,
    ) -> PlaybookStatsOut:
        tz = get_app_timezone()
        now_utc = (
            now.replace(tzinfo=timezone.utc)
            if now is not None and now.tzinfo is None
            else (now.astimezone(timezone.utc) if now is not None else datetime.now(timezone.utc))
        )
        now_tz = now_utc.astimezone(tz)
        is_sqlite = _is_sqlite_session(db)

        pb_res = await db.execute(
            select(Playbook)
            .where(Playbook.owner_user_id == owner_user_id)
            .order_by(Playbook.id.desc())
        )
        playbooks = list(pb_res.scalars().all())
        meta_map = await batch_get_playbook_runtime_meta(db, playbooks, now=now_utc)

        total_playbooks = len(playbooks)
        active_playbooks = sum(1 for pb in playbooks if pb.is_active)
        scheduled_playbooks = sum(
            1 for pb in playbooks if pb.trigger_type != PlaybookTriggerType.MANUAL
        )
        active_scheduled_playbooks = sum(
            1
            for pb in playbooks
            if pb.is_active and pb.trigger_type != PlaybookTriggerType.MANUAL
        )
        quota_enabled_playbooks = sum(
            1
            for pb in playbooks
            if (getattr(pb, "quota_period", None) or PlaybookQuotaPeriod.NONE.value)
            != PlaybookQuotaPeriod.NONE.value
        )
        quota_exhausted_playbooks = sum(
            1
            for pb in playbooks
            if pb.id in meta_map and meta_map[pb.id].quota_status.is_exhausted
        )

        running_res = await db.execute(
            select(func.count(PlaybookRun.id)).where(
                PlaybookRun.owner_user_id == owner_user_id,
                PlaybookRun.status.in_(ACTIVE_PLAYBOOK_RUN_STATUSES),
            )
        )
        running_runs = int(running_res.scalar() or 0)

        day_start, day_end = compute_quota_window("daily", now_tz=now_tz, reset_time="00:00")
        assert day_start is not None and day_end is not None
        today_res = await db.execute(
            select(PlaybookRun.status, func.count(PlaybookRun.id))
            .where(
                PlaybookRun.owner_user_id == owner_user_id,
                PlaybookRun.created_at >= _to_db_utc(day_start, is_sqlite=is_sqlite),
                PlaybookRun.created_at < _to_db_utc(day_end, is_sqlite=is_sqlite),
            )
            .group_by(PlaybookRun.status)
        )
        today_total_runs = 0
        today_completed_runs = 0
        today_failed_runs = 0
        for st, cnt in today_res.all():
            c = int(cnt)
            today_total_runs += c
            st_val = st.value if hasattr(st, "value") else str(st)
            if st_val == PlaybookRunStatus.COMPLETED.value:
                today_completed_runs += c
            elif st_val == PlaybookRunStatus.FAILED.value:
                today_failed_runs += c

        recent_res = await db.execute(
            select(PlaybookRun)
            .options(selectinload(PlaybookRun.playbook))
            .where(PlaybookRun.owner_user_id == owner_user_id)
            .order_by(PlaybookRun.id.desc())
            .limit(5)
        )
        recent_runs = [PlaybookService.build_run_out(r) for r in recent_res.scalars().all()]

        return PlaybookStatsOut(
            total_playbooks=total_playbooks,
            active_playbooks=active_playbooks,
            scheduled_playbooks=scheduled_playbooks,
            active_scheduled_playbooks=active_scheduled_playbooks,
            quota_enabled_playbooks=quota_enabled_playbooks,
            quota_exhausted_playbooks=quota_exhausted_playbooks,
            running_runs=running_runs,
            today_completed_runs=today_completed_runs,
            today_failed_runs=today_failed_runs,
            today_total_runs=today_total_runs,
            recent_runs=recent_runs,
            app_timezone=str(getattr(tz, "key", None) or tz),
        )
