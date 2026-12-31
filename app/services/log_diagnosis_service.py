from __future__ import annotations

import copy
from dataclasses import dataclass
import json
from typing import Any, Optional

from sqlalchemy import select

from app.models.account import Account
from app.models.group import Group
from app.models.message_log import LogStatus, MessageLog
from app.models.playbook import Playbook
from app.models.playbook_run import PlaybookRun
from app.models.task import Task
from app.models.task_set import TaskSet
from app.schemas.ai import (
    DiagnoseModeLiteral,
    LogDiagnoseInputStats,
    LogDiagnoseRequest,
)
from app.services.ai_sanitizer import (
    AccountIdentityHints,
    format_account_alias,
    format_group_alias,
    sanitize_structured_value,
    sanitize_text,
)
from app.services.template_renderer import parse_json_dict


class LogDiagnosisValidationError(Exception):
    """前置业务校验错误（无权访问、超条数上限、空日志集合等）。"""


@dataclass
class PreparedDiagnosisPayload:
    logs_payload: str
    scope_summary: str
    sanitized_user_question: str
    input_stats: LogDiagnoseInputStats


def _truncate_str(value: Optional[str], limit: int) -> Optional[str]:
    if value is None or len(value) <= limit:
        return value
    if limit <= 3:
        return value[:limit]
    return value[: limit - 3] + "..."


def _compact_json(obj: Any) -> str:
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":"))


def _build_payload_dict(
    log_entries: list[dict[str, Any]],
    task_map: dict[int, dict[str, Any]],
    run_map: dict[int, dict[str, Any]],
) -> dict[str, Any]:
    ref_task_ids = {entry["task_id"] for entry in log_entries if entry.get("task_id") is not None}
    ref_run_ids = {
        entry["playbook_run_id"]
        for entry in log_entries
        if entry.get("playbook_run_id") is not None
    }
    return {
        "logs": log_entries,
        "tasks": [task_map[tid] for tid in sorted(ref_task_ids) if tid in task_map],
        "playbook_runs": [run_map[rid] for rid in sorted(ref_run_ids) if rid in run_map],
    }


def _shrink_nested_fields(
    logs: list[dict[str, Any]],
    task_map: dict[int, dict[str, Any]],
    run_map: dict[int, dict[str, Any]],
    *,
    nested_cap: int,
) -> None:
    """裁剪嵌套账号风控原因与关联任务/剧本摘要中的长自由文本。"""
    for entry in logs:
        acc = entry.get("account")
        if isinstance(acc, dict) and acc.get("risk_paused_reason"):
            acc["risk_paused_reason"] = _truncate_str(acc["risk_paused_reason"], nested_cap)
    for task in task_map.values():
        for field_name in ("name", "task_set_name", "bot_identifier", "pause_keywords"):
            if task.get(field_name):
                task[field_name] = _truncate_str(task[field_name], nested_cap)
    for run in run_map.values():
        for field_name in ("playbook_name", "playbook_code", "bot_identifier", "error_message"):
            if run.get(field_name):
                run[field_name] = _truncate_str(run[field_name], nested_cap)


def _apply_char_budget(
    log_entries: list[dict[str, Any]],
    task_map: dict[int, dict[str, Any]],
    run_map: dict[int, dict[str, Any]],
    *,
    max_chars: int,
) -> tuple[list[dict[str, Any]], str, bool]:
    """
    确定性字符预算裁剪（含嵌套自由文本与 JSON 转义膨胀保护）：
    1) 优先逐步截断较长的 bot_reply_text / message_content / extracted_vars 及嵌套 risk_paused_reason / 摘要字段；
    2) 仍超限时优先从最早的非失败日志丢弃，再从最早的失败日志丢弃，始终保留最新核心错误；
    3) 极端情况下单条记录自身超预算，继续收紧单条全部自由文本并按实测序列化长度迭代收缩，
       最终由调用方执行硬校验确保绝不超 max_chars 外呼。
    """
    current_logs = copy.deepcopy(log_entries)
    current_tasks = copy.deepcopy(task_map)
    current_runs = copy.deepcopy(run_map)

    payload_str = _compact_json(_build_payload_dict(current_logs, current_tasks, current_runs))
    if len(payload_str) <= max_chars:
        return current_logs, payload_str, False

    truncated = True

    # 阶段 1：逐步裁剪非核心报错大字段与嵌套自由文本（优先保留 error_message 完整度）
    for reply_cap, msg_cap, vars_cap, nested_cap in (
        (600, 400, 400, 240),
        (300, 220, 220, 120),
        (150, 120, 120, 64),
    ):
        for entry in current_logs:
            if entry.get("bot_reply_text"):
                entry["bot_reply_text"] = _truncate_str(entry["bot_reply_text"], reply_cap)
            if entry.get("message_content"):
                entry["message_content"] = _truncate_str(entry["message_content"], msg_cap)
            if entry.get("extracted_vars") is not None:
                vars_str = (
                    entry["extracted_vars"]
                    if isinstance(entry["extracted_vars"], str)
                    else _compact_json(entry["extracted_vars"])
                )
                if len(vars_str) > vars_cap:
                    entry["extracted_vars"] = _truncate_str(vars_str, vars_cap)
        _shrink_nested_fields(current_logs, current_tasks, current_runs, nested_cap=nested_cap)
        payload_str = _compact_json(_build_payload_dict(current_logs, current_tasks, current_runs))
        if len(payload_str) <= max_chars:
            return current_logs, payload_str, truncated

    # 阶段 2：优先丢弃最早的非失败日志，再丢弃最早的失败日志（保留最新记录）
    while len(current_logs) > 1 and len(payload_str) > max_chars:
        drop_idx = next(
            (idx for idx, item in enumerate(current_logs) if item.get("status") != LogStatus.FAILED),
            0,
        )
        current_logs.pop(drop_idx)
        payload_str = _compact_json(_build_payload_dict(current_logs, current_tasks, current_runs))

    if len(payload_str) <= max_chars:
        return current_logs, payload_str, truncated

    # 阶段 3：极端单条超限，优先保留 error_message，先收紧其余自由文本与嵌套摘要
    if current_logs:
        only = current_logs[0]
        for err_cap, text_cap, nested_cap in (
            (1600, 120, 64),
            (800, 60, 32),
            (400, 30, 16),
        ):
            if only.get("error_message"):
                only["error_message"] = _truncate_str(only["error_message"], err_cap)
            if only.get("bot_reply_text"):
                only["bot_reply_text"] = _truncate_str(only["bot_reply_text"], text_cap)
            if only.get("message_content"):
                only["message_content"] = _truncate_str(only["message_content"], text_cap)
            if only.get("extracted_vars") is not None:
                raw_vars = (
                    only["extracted_vars"]
                    if isinstance(only["extracted_vars"], str)
                    else _compact_json(only["extracted_vars"])
                )
                only["extracted_vars"] = _truncate_str(raw_vars, text_cap)
            _shrink_nested_fields(current_logs, current_tasks, current_runs, nested_cap=nested_cap)
            payload_str = _compact_json(_build_payload_dict(current_logs, current_tasks, current_runs))
            if len(payload_str) <= max_chars:
                return current_logs, payload_str, truncated

        # 阶段 4：清空次要上下文与嵌套长文本，并按实际 JSON 序列化长度迭代收敛（抗转义膨胀）
        acc = only.get("account")
        if isinstance(acc, dict) and acc.get("risk_paused_reason"):
            acc["risk_paused_reason"] = _truncate_str(acc["risk_paused_reason"], 32)
        only["bot_reply_text"] = None
        only["message_content"] = _truncate_str(only.get("message_content"), 32)
        only["extracted_vars"] = None
        payload_str = _compact_json({"logs": current_logs, "tasks": [], "playbook_runs": []})

        for _ in range(16):
            if len(payload_str) <= max_chars:
                break
            err_msg = only.get("error_message") or ""
            if len(err_msg) > 16:
                only["error_message"] = _truncate_str(err_msg, max(16, len(err_msg) // 2))
            elif only.get("message_content"):
                only["message_content"] = None
            elif isinstance(acc, dict) and acc.get("risk_paused_reason"):
                acc["risk_paused_reason"] = None
            else:
                break
            payload_str = _compact_json({"logs": current_logs, "tasks": [], "playbook_runs": []})

    return current_logs, payload_str, truncated


async def collect_sanitized_logs_snapshot(
    db_factory,
    *,
    owner_user_id: int,
    request: LogDiagnoseRequest,
    max_logs: int,
    max_chars: int,
) -> PreparedDiagnosisPayload:
    """
    在独立只读短事务内完成日志与白名单关联摘要聚合，立即关闭 DB Session 后再于纯内存中执行脱敏与预算裁剪。
    """
    truncated_by_count = False
    mode: DiagnoseModeLiteral
    raw_logs: list[dict[str, Any]] = []
    raw_tasks: dict[int, dict[str, Any]] = {}
    raw_task_sets: dict[int, str] = {}
    raw_runs: dict[int, dict[str, Any]] = {}
    raw_playbooks: dict[int, dict[str, Any]] = {}
    raw_accounts: dict[int, dict[str, Any]] = {}
    raw_groups: dict[int, dict[str, Any]] = {}

    async with db_factory() as db:
        if request.log_ids is not None:
            unique_ids = list(dict.fromkeys(request.log_ids))
            if not unique_ids:
                raise LogDiagnosisValidationError("请至少选择一条发送日志进行诊断")
            if len(unique_ids) > max_logs:
                raise LogDiagnosisValidationError(f"单次最多勾选 {max_logs} 条日志进行诊断")
            stmt = (
                select(MessageLog)
                .where(
                    MessageLog.owner_user_id == owner_user_id,
                    MessageLog.id.in_(unique_ids),
                )
                .order_by(MessageLog.id.asc())
            )
            log_objs = list((await db.execute(stmt)).scalars().all())
            if len(log_objs) < len(unique_ids):
                # 统一错误文案，不泄露跨租户 ID 是否存在
                raise LogDiagnosisValidationError("所选日志不存在或无权访问")
            mode = "selected_ids"
            requested_count = len(unique_ids)
        else:
            effective_status: Optional[str]
            if request.status is not None:
                effective_status = request.status
                mode = "filter_status"
            elif request.include_context_logs:
                effective_status = None
                mode = "filter_all"
            else:
                effective_status = LogStatus.FAILED
                mode = "filter_failed"

            stmt = select(MessageLog).where(MessageLog.owner_user_id == owner_user_id)
            if request.task_id is not None:
                stmt = stmt.where(MessageLog.task_id == request.task_id)
            if request.account_id is not None:
                stmt = stmt.where(MessageLog.account_id == request.account_id)
            if request.playbook_run_id is not None:
                stmt = stmt.where(MessageLog.playbook_run_id == request.playbook_run_id)
            if effective_status is not None:
                stmt = stmt.where(MessageLog.status == effective_status)
            stmt = stmt.order_by(MessageLog.id.desc()).limit(max_logs + 1)

            fetched = list((await db.execute(stmt)).scalars().all())
            if not fetched:
                raise LogDiagnosisValidationError("当前范围内暂无可供诊断的发送日志")
            if len(fetched) > max_logs:
                truncated_by_count = True
                fetched = fetched[:max_logs]
            log_objs = list(reversed(fetched))
            requested_count = len(log_objs)

        # 提取纯内存快照（脱离 ORM 实例生命周期）
        task_ids: set[int] = set()
        account_ids: set[int] = set()
        group_ids: set[int] = set()
        playbook_run_ids: set[int] = set()

        for log in log_objs:
            if log.task_id is not None:
                task_ids.add(log.task_id)
            if log.account_id is not None:
                account_ids.add(log.account_id)
            if log.group_id is not None:
                group_ids.add(log.group_id)
            if log.playbook_run_id is not None:
                playbook_run_ids.add(log.playbook_run_id)
            raw_logs.append(
                {
                    "id": log.id,
                    "task_id": log.task_id,
                    "account_id": log.account_id,
                    "group_id": log.group_id,
                    "playbook_run_id": log.playbook_run_id,
                    "status": log.status,
                    "message_content": log.message_content,
                    "bot_reply_text": log.bot_reply_text,
                    "extracted_vars_json": log.extracted_vars_json,
                    "error_message": log.error_message,
                    "execution_time_ms": (
                        round(log.execution_time_ms, 1)
                        if log.execution_time_ms is not None
                        else None
                    ),
                    "executed_at": (
                        log.executed_at.isoformat() if log.executed_at is not None else None
                    ),
                }
            )

        # 白名单列投影：绝不读取 Account.name/api_id/api_hash/session_data/custom_vars_json
        if account_ids:
            acc_rows = (
                await db.execute(
                    select(
                        Account.id,
                        Account.status,
                        Account.is_active,
                        Account.risk_paused,
                        Account.risk_paused_reason,
                        Account.phone,
                        Account.username,
                    ).where(
                        Account.owner_user_id == owner_user_id,
                        Account.id.in_(account_ids),
                    )
                )
            ).all()
            for row in acc_rows:
                raw_accounts[row.id] = {
                    "id": row.id,
                    "status": row.status,
                    "is_active": row.is_active,
                    "risk_paused": row.risk_paused,
                    "risk_paused_reason": row.risk_paused_reason,
                    "phone": row.phone,
                    "username": row.username,
                }

        # 白名单列投影：绝不读取 Group.name/chat_id/username/invite_link
        if group_ids:
            grp_rows = (
                await db.execute(
                    select(Group.id, Group.can_send, Group.is_active).where(
                        Group.owner_user_id == owner_user_id,
                        Group.id.in_(group_ids),
                    )
                )
            ).all()
            for row in grp_rows:
                raw_groups[row.id] = {
                    "id": row.id,
                    "can_send": row.can_send,
                    "is_active": row.is_active,
                }

        # 白名单列投影：轻量 Task 排障摘要
        task_set_ids: set[int] = set()
        if task_ids:
            task_rows = (
                await db.execute(
                    select(
                        Task.id,
                        Task.name,
                        Task.task_set_id,
                        Task.trigger_type,
                        Task.send_strategy,
                        Task.capture_reply,
                        Task.bot_identifier,
                        Task.pause_keywords,
                        Task.status,
                        Task.max_retries,
                        Task.retry_count,
                    ).where(
                        Task.owner_user_id == owner_user_id,
                        Task.id.in_(task_ids),
                    )
                )
            ).all()
            for row in task_rows:
                if row.task_set_id is not None:
                    task_set_ids.add(row.task_set_id)
                raw_tasks[row.id] = {
                    "id": row.id,
                    "name": row.name,
                    "task_set_id": row.task_set_id,
                    "trigger_type": row.trigger_type,
                    "send_strategy": row.send_strategy,
                    "capture_reply": row.capture_reply,
                    "bot_identifier": row.bot_identifier,
                    "pause_keywords": row.pause_keywords,
                    "status": row.status,
                    "max_retries": row.max_retries,
                    "retry_count": row.retry_count,
                }

        if task_set_ids:
            set_rows = (
                await db.execute(
                    select(TaskSet.id, TaskSet.name).where(
                        TaskSet.owner_user_id == owner_user_id,
                        TaskSet.id.in_(task_set_ids),
                    )
                )
            ).all()
            raw_task_sets = {row.id: row.name for row in set_rows}

        # 白名单列投影：绝不读取 PlaybookRun.snapshot_json / resolved_roles_json / context_vars_json / execution_token / lock_token
        playbook_ids: set[int] = set()
        if playbook_run_ids:
            run_rows = (
                await db.execute(
                    select(
                        PlaybookRun.id,
                        PlaybookRun.playbook_id,
                        PlaybookRun.status,
                        PlaybookRun.current_step_index,
                        PlaybookRun.trigger_source,
                        PlaybookRun.error_message,
                    ).where(
                        PlaybookRun.owner_user_id == owner_user_id,
                        PlaybookRun.id.in_(playbook_run_ids),
                    )
                )
            ).all()
            for row in run_rows:
                if row.playbook_id is not None:
                    playbook_ids.add(row.playbook_id)
                raw_runs[row.id] = {
                    "id": row.id,
                    "playbook_id": row.playbook_id,
                    "status": row.status,
                    "current_step_index": row.current_step_index,
                    "trigger_source": row.trigger_source,
                    "error_message": row.error_message,
                }

        if playbook_ids:
            pb_rows = (
                await db.execute(
                    select(
                        Playbook.id,
                        Playbook.code,
                        Playbook.name,
                        Playbook.bot_identifier,
                        Playbook.trigger_type,
                    ).where(
                        Playbook.owner_user_id == owner_user_id,
                        Playbook.id.in_(playbook_ids),
                    )
                )
            ).all()
            for row in pb_rows:
                raw_playbooks[row.id] = {
                    "id": row.id,
                    "code": row.code,
                    "name": row.name,
                    "bot_identifier": row.bot_identifier,
                    "trigger_type": row.trigger_type,
                }

    # ── 以下全部为纯内存脱敏与裁剪（DB Session 已彻底关闭） ──
    hints = AccountIdentityHints()
    for acc in raw_accounts.values():
        hints.add_phone(acc.get("phone"))
        hints.add_username(acc.get("username"))

    sanitized_tasks: dict[int, dict[str, Any]] = {}
    for tid, t in raw_tasks.items():
        t_set_id = t.get("task_set_id")
        sanitized_tasks[tid] = {
            "id": tid,
            "name": sanitize_text(t.get("name"), hints=hints),
            "task_set_name": (
                sanitize_text(raw_task_sets.get(t_set_id), hints=hints)
                if t_set_id is not None and t_set_id in raw_task_sets
                else None
            ),
            "trigger_type": t.get("trigger_type"),
            "send_strategy": t.get("send_strategy"),
            "capture_reply": t.get("capture_reply"),
            "bot_identifier": sanitize_text(t.get("bot_identifier"), hints=hints),
            "pause_keywords": sanitize_text(t.get("pause_keywords"), hints=hints),
            "status": t.get("status"),
            "max_retries": t.get("max_retries"),
            "retry_count": t.get("retry_count"),
        }

    sanitized_runs: dict[int, dict[str, Any]] = {}
    for rid, run in raw_runs.items():
        pb_id = run.get("playbook_id")
        pb = raw_playbooks.get(pb_id) if pb_id is not None else None
        sanitized_runs[rid] = {
            "id": rid,
            "playbook_id": pb_id,
            "playbook_code": sanitize_text(pb.get("code"), hints=hints) if pb else None,
            "playbook_name": sanitize_text(pb.get("name"), hints=hints) if pb else None,
            "bot_identifier": sanitize_text(pb.get("bot_identifier"), hints=hints) if pb else None,
            "status": run.get("status"),
            "current_step_index": run.get("current_step_index"),
            "trigger_source": run.get("trigger_source"),
            "error_message": sanitize_text(run.get("error_message"), hints=hints),
        }

    sanitized_logs: list[dict[str, Any]] = []
    for item in raw_logs:
        acc_id = item["account_id"]
        acc_raw = raw_accounts.get(acc_id) if acc_id is not None else None
        acc_summary: dict[str, Any] = {"alias": format_account_alias(acc_id)}
        if acc_raw is not None:
            acc_summary.update(
                {
                    "status": acc_raw["status"],
                    "is_active": acc_raw["is_active"],
                    "risk_paused": acc_raw["risk_paused"],
                    "risk_paused_reason": sanitize_text(
                        acc_raw.get("risk_paused_reason"), hints=hints
                    ),
                }
            )

        grp_id = item["group_id"]
        grp_raw = raw_groups.get(grp_id) if grp_id is not None else None
        grp_summary: dict[str, Any] = {"alias": format_group_alias(grp_id)}
        if grp_raw is not None:
            grp_summary.update(
                {
                    "can_send": grp_raw["can_send"],
                    "is_active": grp_raw["is_active"],
                }
            )

        extracted_vars = (
            sanitize_structured_value(parse_json_dict(item["extracted_vars_json"]), hints=hints)
            if item["extracted_vars_json"]
            else None
        )

        sanitized_logs.append(
            {
                "id": item["id"],
                "status": item["status"],
                "executed_at": item["executed_at"],
                "execution_time_ms": item["execution_time_ms"],
                "task_id": item["task_id"],
                "playbook_run_id": item["playbook_run_id"],
                "account": acc_summary,
                "group": grp_summary,
                "message_content": sanitize_text(item["message_content"], hints=hints),
                "bot_reply_text": sanitize_text(item["bot_reply_text"], hints=hints),
                "extracted_vars": extracted_vars,
                "error_message": sanitize_text(item["error_message"], hints=hints),
            }
        )

    final_logs, payload_str, truncated_by_chars = _apply_char_budget(
        sanitized_logs,
        sanitized_tasks,
        sanitized_runs,
        max_chars=max_chars,
    )
    if len(payload_str) > max_chars:
        raise LogDiagnosisValidationError(
            f"日志序列化后仍超出字符预算上限（{max_chars} 字符），已取消本次外呼"
        )

    truncated = truncated_by_count or truncated_by_chars
    truncation_reason: Optional[str] = None
    if truncated_by_count and truncated_by_chars:
        truncation_reason = (
            f"符合条件的日志超出单次条数上限（最多 {max_logs} 条）及字符预算（{max_chars} 字符），"
            f"已优先保留最新失败记录并裁剪长文本"
        )
    elif truncated_by_count:
        truncation_reason = (
            f"符合条件的日志超出单次条数上限（最多 {max_logs} 条），仅纳入最新 {len(final_logs)} 条"
        )
    elif truncated_by_chars:
        truncation_reason = (
            f"日志内容超出字符预算（{max_chars} 字符），已优先保留核心错误信息并裁剪长文本或较早记录"
        )

    failed_count = sum(1 for item in final_logs if item.get("status") == LogStatus.FAILED)
    input_stats = LogDiagnoseInputStats(
        mode=mode,
        requested_count=requested_count,
        included_count=len(final_logs),
        failed_count=failed_count,
        char_count=len(payload_str),
        max_logs=max_logs,
        max_chars=max_chars,
        truncated=truncated,
        truncation_reason=truncation_reason,
    )

    mode_labels = {
        "selected_ids": "用户勾选精确日志",
        "filter_failed": "当前筛选条件（默认收敛失败日志）",
        "filter_all": "当前筛选条件（含同期成功/待发送上下文日志）",
        "filter_status": f"当前筛选条件（显式状态={request.status}）",
    }
    filter_parts: list[str] = []
    if request.task_id is not None:
        filter_parts.append(f"task_id={request.task_id}")
    if request.account_id is not None:
        filter_parts.append(f"account={format_account_alias(request.account_id)}")
    if request.playbook_run_id is not None:
        filter_parts.append(f"playbook_run_id={request.playbook_run_id}")
    filter_desc = "，".join(filter_parts) if filter_parts else "无额外维度过滤"
    scope_summary = sanitize_text(
        (
            f"模式：{mode_labels[mode]}；过滤：{filter_desc}；"
            f"纳入 {len(final_logs)} 条（其中失败 {failed_count} 条），字符数 {len(payload_str)}/{max_chars}"
            + ("（已按预算裁剪）" if truncated else "")
        ),
        hints=hints,
    ) or ""
    sanitized_question = sanitize_text(request.user_question, hints=hints) or ""

    return PreparedDiagnosisPayload(
        logs_payload=payload_str,
        scope_summary=scope_summary,
        sanitized_user_question=sanitized_question,
        input_stats=input_stats,
    )
