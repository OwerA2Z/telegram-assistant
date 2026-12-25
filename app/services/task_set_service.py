from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any, Optional

from sqlalchemy import delete, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from app.models.account import Account, AccountStatus
from app.models.group import Group
from app.models.task import ConflictPolicy, SendStrategy, Task, TaskStatus, TriggerType
from app.models.task_message import TaskMessage
from app.models.task_queue_item import TaskQueueItem, TaskQueueStatus
from app.models.task_set import TaskSet
from app.models.task_set_account import TaskSetAccount
from app.models.task_set_account_override import TaskSetAccountOverride
from app.models.task_set_item import TaskSetItem
from app.schemas.task_set import (
    TaskSetAccountBindingInput,
    TaskSetAccountBindingUpdate,
    TaskSetBindingOut,
    TaskSetCreateRequest,
    TaskSetDetailOut,
    TaskSetItemInput,
    TaskSetItemMessageInput,
    TaskSetItemOut,
    TaskSetMatrixCellOut,
    TaskSetOverrideInput,
    TaskSetOverrideOut,
    TaskSetPreviewRequest,
    TaskSetPreviewResponse,
    TaskSetSummaryOut,
    TaskSetUpdateRequest,
)
from app.services.account_lock_service import lock_db_rows_in_order, three_level_serial_guard
from app.services.account_selector_service import parse_account_tags
from app.services.task_queue_service import TaskQueueService
from app.services.task_set_schedule import (
    parse_trigger_config,
    resolve_effective_schedule,
    validate_daily_window,
    validate_offset_minutes,
    validate_trigger_spec,
)
from app.services.task_service import TaskService
from app.services.template_renderer import get_app_timezone


class TaskSetValidationError(ValueError):
    """任务集合业务规则或输入校验失败。"""


class TaskSetService:
    @staticmethod
    def _build_derived_task_name(set_name: str, item_name: str, acc_label: str) -> str:
        return f"[{set_name}] {item_name} - {acc_label}"[:200]

    @staticmethod
    def _normalize_code(raw: Optional[str]) -> Optional[str]:
        if raw is None:
            return None
        cleaned = raw.strip()
        return cleaned or None

    @staticmethod
    def _normalize_item_messages(item_in: TaskSetItemInput) -> list[dict[str, Any]]:
        normalized = TaskService.normalize_messages(item_in.messages, item_in.message_content)
        if not normalized:
            raise TaskSetValidationError(f"命令项 '{item_in.name}' 至少需要配置一条非空消息")
        return normalized

    @staticmethod
    def _item_messages_from_orm(item: TaskSetItem) -> list[dict[str, Any]]:
        try:
            parsed = json.loads(item.messages_json or "[]")
        except (TypeError, ValueError):
            parsed = []
        msgs: list[dict[str, Any]] = []
        if isinstance(parsed, list):
            for entry in parsed:
                if isinstance(entry, dict) and str(entry.get("content", "")).strip():
                    dmin = max(float(entry.get("delay_after_min", 0) or 0), 0.0)
                    dmax = max(float(entry.get("delay_after_max", 0) or 0), dmin)
                    msgs.append(
                        {
                            "content": str(entry["content"]).strip(),
                            "delay_after_min": dmin,
                            "delay_after_max": dmax,
                        }
                    )
        if not msgs and item.message_content and item.message_content.strip():
            msgs = [
                {
                    "content": item.message_content.strip(),
                    "delay_after_min": 0.0,
                    "delay_after_max": 0.0,
                }
            ]
        return msgs

    @staticmethod
    def _task_messages_signature(task: Task) -> list[tuple[str, float, float]]:
        rows = sorted(getattr(task, "messages", None) or [], key=lambda m: m.sort_order)
        return [
            (str(m.content), float(m.delay_after_min or 0.0), float(m.delay_after_max or 0.0))
            for m in rows
        ]

    @staticmethod
    def _messages_signature(msgs: list[dict[str, Any]]) -> list[tuple[str, float, float]]:
        return [
            (str(m["content"]), float(m["delay_after_min"]), float(m["delay_after_max"]))
            for m in msgs
        ]

    @staticmethod
    def _is_account_logged_in(account: Optional[Account]) -> bool:
        return bool(
            account is not None
            and account.status == AccountStatus.ACTIVE
            and account.session_data
        )

    @staticmethod
    def _override_is_empty(ov: TaskSetOverrideInput) -> bool:
        has_type = ov.trigger_type is not None and str(ov.trigger_type).strip() != ""
        has_cfg = ov.trigger_config is not None and (
            not isinstance(ov.trigger_config, str) or ov.trigger_config.strip() != ""
        )
        has_ws = ov.daily_window_start is not None and ov.daily_window_start.strip() != ""
        has_we = ov.daily_window_end is not None and ov.daily_window_end.strip() != ""
        return ov.enabled is None and not has_type and not has_cfg and not has_ws and not has_we

    @staticmethod
    async def _require_owned_group(
        db: AsyncSession, owner_user_id: int, group_id: int
    ) -> Group:
        res = await db.execute(
            select(Group).where(
                Group.id == group_id,
                Group.owner_user_id == owner_user_id,
            )
        )
        group = res.scalar_one_or_none()
        if not group:
            raise TaskSetValidationError(f"目标群组 ID={group_id} 不存在或无权访问")
        return group

    @staticmethod
    async def _require_owned_accounts(
        db: AsyncSession, owner_user_id: int, account_ids: list[int]
    ) -> dict[int, Account]:
        unique_ids = sorted({int(aid) for aid in account_ids})
        if not unique_ids:
            return {}
        res = await db.execute(
            select(Account).where(
                Account.id.in_(unique_ids),
                Account.owner_user_id == owner_user_id,
            )
        )
        found = {acc.id: acc for acc in res.scalars().all()}
        missing = [str(aid) for aid in unique_ids if aid not in found]
        if missing:
            raise TaskSetValidationError(f"账号 ID {', '.join(missing)} 不存在或无权访问")
        return found

    @staticmethod
    async def _check_duplicate_code(
        db: AsyncSession,
        owner_user_id: int,
        code: Optional[str],
        *,
        exclude_set_id: Optional[int] = None,
    ) -> None:
        if not code:
            return
        stmt = select(TaskSet.id).where(
            TaskSet.owner_user_id == owner_user_id,
            TaskSet.code == code,
        )
        if exclude_set_id is not None:
            stmt = stmt.where(TaskSet.id != exclude_set_id)
        if (await db.execute(stmt)).scalar_one_or_none() is not None:
            raise TaskSetValidationError(f"任务集合代码 '{code}' 已存在")

    @staticmethod
    async def get_owned_set(
        db: AsyncSession, set_id: int, owner_user_id: int
    ) -> Optional[TaskSet]:
        res = await db.execute(
            select(TaskSet)
            .execution_options(populate_existing=True)
            .options(
                selectinload(TaskSet.group),
                selectinload(TaskSet.items),
                selectinload(TaskSet.bindings).selectinload(TaskSetAccount.account),
                selectinload(TaskSet.overrides),
            )
            .where(
                TaskSet.id == set_id,
                TaskSet.owner_user_id == owner_user_id,
            )
        )
        return res.scalar_one_or_none()

    @staticmethod
    async def _load_derived_tasks_map(
        db: AsyncSession, set_id: int
    ) -> dict[tuple[int, int], Task]:
        res = await db.execute(
            select(Task)
            .options(selectinload(Task.messages))
            .where(Task.task_set_id == set_id)
            .order_by(Task.id.asc())
        )
        out: dict[tuple[int, int], Task] = {}
        for t in res.scalars().all():
            if t.task_set_item_id is not None and t.account_id is not None:
                out[(t.task_set_item_id, t.account_id)] = t
        return out

    @staticmethod
    def _validate_item_input(item_in: TaskSetItemInput) -> tuple[str, dict[str, Any], Optional[str], Optional[str], list[dict[str, Any]]]:
        ttype, tcfg = validate_trigger_spec(
            item_in.default_trigger_type,
            item_in.default_trigger_config,
            tz=get_app_timezone(),
        )
        win_start, win_end = validate_daily_window(
            item_in.default_daily_window_start,
            item_in.default_daily_window_end,
        )
        msgs = TaskSetService._normalize_item_messages(item_in)
        if item_in.random_delay_max < item_in.random_delay_min:
            raise TaskSetValidationError(f"命令项 '{item_in.name}' 随机延迟上限不能小于下限")
        return ttype, tcfg, win_start, win_end, msgs

    @staticmethod
    async def _sync_derived_tasks_in_tx(
        db: AsyncSession,
        task_set: TaskSet,
        *,
        reject_expired_date: bool = False,
        now: Optional[datetime] = None,
    ) -> list[int]:
        """
        核心原地派生同步器（必须在三层锁序事务内调用）：
        - 先全量纯函数预校验全部 (item × account) 组合，任一失败抛异常零写入；
        - 删除已失效组合的派生任务（递增版本并取消待发队列）；
        - 原地 Upsert 目标组合派生任务（保留 task.id 与 round_robin 游标、截断 <=200 字符名、code=None）；
        - 严守 D05：绝不复活 risk_paused 绑定或 FAILED 熔断项；配置/状态变化递增 managed_version 并取消旧待发队列。
        """
        tz = get_app_timezone()
        current_now = now or datetime.now(timezone.utc)

        items = list(
            (
                await db.execute(
                    select(TaskSetItem)
                    .where(TaskSetItem.task_set_id == task_set.id)
                    .order_by(TaskSetItem.sort_order.asc(), TaskSetItem.id.asc())
                )
            ).scalars().all()
        )
        bindings = list(
            (
                await db.execute(
                    select(TaskSetAccount)
                    .options(selectinload(TaskSetAccount.account))
                    .where(TaskSetAccount.task_set_id == task_set.id)
                    .order_by(TaskSetAccount.id.asc())
                )
            ).scalars().all()
        )
        overrides = list(
            (
                await db.execute(
                    select(TaskSetAccountOverride).where(
                        TaskSetAccountOverride.task_set_id == task_set.id
                    )
                )
            ).scalars().all()
        )
        ov_map: dict[tuple[int, int], TaskSetAccountOverride] = {
            (ov.task_set_item_id, ov.account_id): ov for ov in overrides
        }

        await db.flush()
        existing_tasks = list(
            (
                await db.execute(
                    select(Task)
                    .options(selectinload(Task.messages))
                    .execution_options(populate_existing=True)
                    .where(Task.task_set_id == task_set.id)
                    .order_by(Task.id.asc())
                )
            ).scalars().all()
        )
        existing_map: dict[tuple[int, int], Task] = {}
        orphan_tasks: list[Task] = []
        for t in existing_tasks:
            if t.task_set_item_id is not None and t.account_id is not None:
                existing_map[(t.task_set_item_id, t.account_id)] = t
            else:
                orphan_tasks.append(t)

        # 1. 全量纯校验（零 DB 修改前完成）
        # CR-C03：即使当前尚无绑定账号（0 bindings），启用集合下启用态的一次性 date 命令项若已过期亦拒绝保存
        if reject_expired_date and task_set.is_active and not bindings:
            for item in items:
                if item.is_active and item.default_trigger_type == TriggerType.DATE:
                    resolve_effective_schedule(
                        default_trigger_type=item.default_trigger_type,
                        default_trigger_config=item.default_trigger_config,
                        default_daily_window_start=item.default_daily_window_start,
                        default_daily_window_end=item.default_daily_window_end,
                        item_is_active=True,
                        set_is_active=True,
                        binding_is_active=True,
                        offset_minutes=0,
                        reject_expired_date=True,
                        now=current_now,
                        tz=tz,
                    )

        planned: list[tuple[TaskSetItem, TaskSetAccount, Any, list[dict[str, Any]]]] = []
        target_pairs: set[tuple[int, int]] = set()
        for item in items:
            msgs = TaskSetService._item_messages_from_orm(item)
            for binding in bindings:
                pair = (item.id, binding.account_id)
                target_pairs.add(pair)
                acc = binding.account or await db.get(Account, binding.account_id)
                ov = ov_map.get(pair)
                ex_task = existing_map.get(pair)
                circuit_broken = bool(ex_task is not None and ex_task.status == TaskStatus.FAILED)
                eff = resolve_effective_schedule(
                    default_trigger_type=item.default_trigger_type,
                    default_trigger_config=item.default_trigger_config,
                    default_daily_window_start=item.default_daily_window_start,
                    default_daily_window_end=item.default_daily_window_end,
                    item_is_active=bool(item.is_active),
                    set_is_active=bool(task_set.is_active),
                    binding_is_active=bool(binding.is_active),
                    offset_minutes=int(binding.offset_minutes or 0),
                    override_enabled=ov.enabled if ov is not None else None,
                    override_trigger_type=ov.trigger_type if ov is not None else None,
                    override_trigger_config=ov.trigger_config if ov is not None else None,
                    override_daily_window_start=ov.daily_window_start if ov is not None else None,
                    override_daily_window_end=ov.daily_window_end if ov is not None else None,
                    random_delay_min=float(item.random_delay_min or 0.0),
                    random_delay_max=float(item.random_delay_max or 0.0),
                    account_is_active=bool(acc and acc.is_active),
                    account_logged_in=TaskSetService._is_account_logged_in(acc),
                    risk_paused=bool(binding.risk_paused),
                    circuit_broken=circuit_broken,
                    reject_expired_date=reject_expired_date,
                    now=current_now,
                    tz=tz,
                )
                planned.append((item, binding, eff, msgs))

        affected_task_ids: list[int] = []

        # 2. 清理不再存在的派生任务（先递增版本并停用，再取消待发队列，再删除）
        for pair, ex_task in list(existing_map.items()):
            if pair not in target_pairs:
                orphan_tasks.append(ex_task)

        for ot in orphan_tasks:
            ot.managed_version = int(ot.managed_version or 0) + 1
            ot.is_active = False
            ot.status = TaskStatus.PAUSED
            affected_task_ids.append(ot.id)
            await TaskQueueService.cancel_pending_for_task(
                db, ot.id, reason="任务集合解绑或删除命令项，旧待发队列已取消"
            )
            await db.delete(ot)

        # 3. 原地 Upsert 目标组合派生任务
        for item, binding, eff, msgs in planned:
            pair = (item.id, binding.account_id)
            acc = binding.account or await db.get(Account, binding.account_id)
            acc_label = (acc.name or acc.phone or f"账号{binding.account_id}") if acc else f"账号{binding.account_id}"
            derived_name = TaskSetService._build_derived_task_name(
                task_set.name, item.name, acc_label
            )
            trigger_cfg_str = json.dumps(
                eff.effective_trigger_config, ensure_ascii=False, sort_keys=True
            )
            msg_content = msgs[0]["content"] if msgs else (item.message_content or "")
            ex_task = existing_map.get(pair)

            if ex_task is not None and ex_task.status == TaskStatus.FAILED:
                desired_status = TaskStatus.FAILED
                desired_active = False
            elif eff.effective_enabled:
                desired_status = TaskStatus.ACTIVE
                desired_active = True
            elif eff.is_expired_date and eff.desired_enabled and not binding.risk_paused:
                desired_status = TaskStatus.COMPLETED
                desired_active = False
            else:
                desired_status = TaskStatus.PAUSED
                desired_active = False

            if ex_task is not None:
                execution_changed = any(
                    [
                        ex_task.group_id != task_set.group_id,
                        ex_task.trigger_type != eff.effective_trigger_type,
                        (ex_task.trigger_config or "{}") != trigger_cfg_str,
                        ex_task.daily_window_start != eff.effective_daily_window_start,
                        ex_task.daily_window_end != eff.effective_daily_window_end,
                        (ex_task.message_content or "") != msg_content,
                        TaskSetService._task_messages_signature(ex_task)
                        != TaskSetService._messages_signature(msgs),
                        ex_task.send_strategy != item.send_strategy,
                        float(ex_task.random_delay_min or 0.0) != float(item.random_delay_min or 0.0),
                        float(ex_task.random_delay_max or 0.0) != float(item.random_delay_max or 0.0),
                        (ex_task.conflict_policy or ConflictPolicy.BLOCK_WHEN_BUSY)
                        != (item.conflict_policy or ConflictPolicy.BLOCK_WHEN_BUSY),
                        bool(ex_task.skip_duplicate_enqueue) != bool(item.skip_duplicate_enqueue),
                        bool(ex_task.capture_reply) != bool(item.capture_reply),
                        ex_task.bot_identifier != item.bot_identifier,
                        ex_task.pause_keywords != item.pause_keywords,
                        bool(ex_task.normalize_dot_prefix) != bool(item.normalize_dot_prefix),
                        int(ex_task.max_retries or 0) != int(item.max_retries or 0),
                        bool(ex_task.is_active) != desired_active,
                        ex_task.status != desired_status,
                    ]
                )

                ex_task.name = derived_name
                ex_task.code = None
                ex_task.account_selector_json = None
                ex_task.group_id = task_set.group_id
                ex_task.trigger_type = eff.effective_trigger_type
                ex_task.trigger_config = trigger_cfg_str
                ex_task.daily_window_start = eff.effective_daily_window_start
                ex_task.daily_window_end = eff.effective_daily_window_end
                ex_task.message_content = msg_content
                ex_task.send_strategy = item.send_strategy
                ex_task.random_delay_min = float(item.random_delay_min or 0.0)
                ex_task.random_delay_max = float(item.random_delay_max or 0.0)
                ex_task.conflict_policy = item.conflict_policy or ConflictPolicy.BLOCK_WHEN_BUSY
                ex_task.skip_duplicate_enqueue = bool(item.skip_duplicate_enqueue)
                ex_task.capture_reply = bool(item.capture_reply)
                ex_task.bot_identifier = item.bot_identifier
                ex_task.pause_keywords = item.pause_keywords
                ex_task.normalize_dot_prefix = bool(item.normalize_dot_prefix)
                ex_task.max_retries = int(item.max_retries or 0)
                ex_task.is_active = desired_active
                ex_task.status = desired_status

                if TaskSetService._task_messages_signature(ex_task) != TaskSetService._messages_signature(msgs):
                    ex_task.messages = [
                        TaskMessage(
                            sort_order=idx,
                            content=m["content"],
                            delay_after_min=m["delay_after_min"],
                            delay_after_max=m["delay_after_max"],
                        )
                        for idx, m in enumerate(msgs)
                    ]

                if execution_changed:
                    ex_task.managed_version = int(ex_task.managed_version or 0) + 1
                    await TaskQueueService.cancel_pending_for_task(
                        db,
                        ex_task.id,
                        reason="任务集合配置或状态已更新，旧待发队列已取消",
                    )

                affected_task_ids.append(ex_task.id)
            else:
                new_task = Task(
                    owner_user_id=task_set.owner_user_id,
                    task_set_id=task_set.id,
                    task_set_item_id=item.id,
                    managed_version=1,
                    code=None,
                    name=derived_name,
                    trigger_type=eff.effective_trigger_type,
                    trigger_config=trigger_cfg_str,
                    message_content=msg_content,
                    account_id=binding.account_id,
                    account_selector_json=None,
                    group_id=task_set.group_id,
                    send_strategy=item.send_strategy or SendStrategy.FIXED,
                    random_delay_min=float(item.random_delay_min or 0.0),
                    random_delay_max=float(item.random_delay_max or 0.0),
                    conflict_policy=item.conflict_policy or ConflictPolicy.BLOCK_WHEN_BUSY,
                    skip_duplicate_enqueue=bool(item.skip_duplicate_enqueue),
                    daily_window_start=eff.effective_daily_window_start,
                    daily_window_end=eff.effective_daily_window_end,
                    capture_reply=bool(item.capture_reply),
                    bot_identifier=item.bot_identifier,
                    pause_keywords=item.pause_keywords,
                    normalize_dot_prefix=bool(item.normalize_dot_prefix),
                    status=desired_status,
                    is_active=desired_active,
                    max_retries=int(item.max_retries or 0),
                    retry_count=0,
                    messages=[
                        TaskMessage(
                            sort_order=idx,
                            content=m["content"],
                            delay_after_min=m["delay_after_min"],
                            delay_after_max=m["delay_after_max"],
                        )
                        for idx, m in enumerate(msgs)
                    ],
                )
                db.add(new_task)
                await db.flush()
                affected_task_ids.append(new_task.id)

        await db.flush()
        return sorted(set(affected_task_ids))

    @staticmethod
    async def build_detail(
        db: AsyncSession, task_set: TaskSet, *, now: Optional[datetime] = None
    ) -> TaskSetDetailOut:
        tz = get_app_timezone()
        current_now = now or datetime.now(timezone.utc)
        derived_map = await TaskSetService._load_derived_tasks_map(db, task_set.id)
        ov_map = {(ov.task_set_item_id, ov.account_id): ov for ov in task_set.overrides}

        items_out: list[TaskSetItemOut] = []
        for item in sorted(task_set.items, key=lambda x: (x.sort_order, x.id)):
            msgs = TaskSetService._item_messages_from_orm(item)
            items_out.append(
                TaskSetItemOut(
                    id=item.id,
                    task_set_id=item.task_set_id,
                    sort_order=item.sort_order,
                    name=item.name,
                    default_trigger_type=item.default_trigger_type,
                    default_trigger_config=parse_trigger_config(item.default_trigger_config),
                    default_daily_window_start=item.default_daily_window_start,
                    default_daily_window_end=item.default_daily_window_end,
                    message_content=item.message_content,
                    messages=[TaskSetItemMessageInput(**m) for m in msgs],
                    send_strategy=item.send_strategy,
                    random_delay_min=float(item.random_delay_min or 0.0),
                    random_delay_max=float(item.random_delay_max or 0.0),
                    conflict_policy=item.conflict_policy,
                    skip_duplicate_enqueue=bool(item.skip_duplicate_enqueue),
                    capture_reply=bool(item.capture_reply),
                    bot_identifier=item.bot_identifier,
                    pause_keywords=item.pause_keywords,
                    normalize_dot_prefix=bool(item.normalize_dot_prefix),
                    max_retries=int(item.max_retries or 0),
                    is_active=bool(item.is_active),
                    created_at=item.created_at,
                    updated_at=item.updated_at,
                )
            )

        bindings_out: list[TaskSetBindingOut] = []
        unlogged_count = 0
        risk_paused_count = 0
        for b in sorted(task_set.bindings, key=lambda x: x.id):
            acc = b.account or await db.get(Account, b.account_id)
            logged_in = TaskSetService._is_account_logged_in(acc)
            if not logged_in:
                unlogged_count += 1
            if b.risk_paused:
                risk_paused_count += 1
            bindings_out.append(
                TaskSetBindingOut(
                    id=b.id,
                    task_set_id=b.task_set_id,
                    account_id=b.account_id,
                    account_name=(acc.name or acc.phone or f"账号{b.account_id}") if acc else f"账号{b.account_id}",
                    account_phone=acc.phone if acc else None,
                    account_status=acc.status if acc else AccountStatus.LOGGED_OUT,
                    account_is_active=bool(acc and acc.is_active),
                    account_logged_in=logged_in,
                    account_tags=parse_account_tags(acc) if acc else [],
                    account_risk_paused=bool(acc and getattr(acc, "risk_paused", False)),
                    account_risk_paused_reason=getattr(acc, "risk_paused_reason", None) if acc else None,
                    is_active=bool(b.is_active),
                    offset_minutes=int(b.offset_minutes or 0),
                    risk_paused=bool(b.risk_paused),
                    risk_paused_reason=b.risk_paused_reason,
                    risk_paused_at=b.risk_paused_at,
                )
            )

        overrides_out = [
            TaskSetOverrideOut(
                id=ov.id,
                task_set_id=ov.task_set_id,
                task_set_item_id=ov.task_set_item_id,
                account_id=ov.account_id,
                enabled=ov.enabled,
                trigger_type=ov.trigger_type,
                trigger_config=parse_trigger_config(ov.trigger_config)
                if ov.trigger_config is not None
                else None,
                daily_window_start=ov.daily_window_start,
                daily_window_end=ov.daily_window_end,
            )
            for ov in sorted(task_set.overrides, key=lambda x: x.id)
        ]

        matrix: list[TaskSetMatrixCellOut] = []
        active_derived = 0
        circuit_broken_count = 0
        sorted_items = sorted(task_set.items, key=lambda x: (x.sort_order, x.id))
        sorted_bindings = sorted(task_set.bindings, key=lambda x: x.id)

        for b in sorted_bindings:
            acc = b.account or await db.get(Account, b.account_id)
            acc_name = (acc.name or acc.phone or f"账号{b.account_id}") if acc else f"账号{b.account_id}"
            logged_in = TaskSetService._is_account_logged_in(acc)
            for idx, item in enumerate(sorted_items):
                ov = ov_map.get((item.id, b.account_id))
                dt = derived_map.get((item.id, b.account_id))
                cb = bool(dt is not None and dt.status == TaskStatus.FAILED)
                if cb:
                    circuit_broken_count += 1
                eff = resolve_effective_schedule(
                    default_trigger_type=item.default_trigger_type,
                    default_trigger_config=item.default_trigger_config,
                    default_daily_window_start=item.default_daily_window_start,
                    default_daily_window_end=item.default_daily_window_end,
                    item_is_active=bool(item.is_active),
                    set_is_active=bool(task_set.is_active),
                    binding_is_active=bool(b.is_active),
                    offset_minutes=int(b.offset_minutes or 0),
                    override_enabled=ov.enabled if ov is not None else None,
                    override_trigger_type=ov.trigger_type if ov is not None else None,
                    override_trigger_config=ov.trigger_config if ov is not None else None,
                    override_daily_window_start=ov.daily_window_start if ov is not None else None,
                    override_daily_window_end=ov.daily_window_end if ov is not None else None,
                    random_delay_min=float(item.random_delay_min or 0.0),
                    random_delay_max=float(item.random_delay_max or 0.0),
                    account_is_active=bool(acc and acc.is_active),
                    account_logged_in=logged_in,
                    risk_paused=bool(b.risk_paused),
                    circuit_broken=cb,
                    reject_expired_date=False,
                    now=current_now,
                    tz=tz,
                )
                if dt is not None and dt.is_active and dt.status == TaskStatus.ACTIVE:
                    active_derived += 1
                matrix.append(
                    TaskSetMatrixCellOut(
                        account_id=b.account_id,
                        account_name=acc_name,
                        task_set_item_id=item.id,
                        item_index=idx,
                        item_name=item.name,
                        derived_task_id=dt.id if dt else None,
                        derived_task_status=dt.status if dt else None,
                        derived_retry_count=int(dt.retry_count or 0) if dt else 0,
                        derived_max_retries=int(dt.max_retries or item.max_retries or 0) if dt else int(item.max_retries or 0),
                        managed_version=int(dt.managed_version or 0) if dt else 0,
                        desired_enabled=eff.desired_enabled,
                        effective_enabled=eff.effective_enabled,
                        source_mode=eff.source_mode,
                        is_time_overridden=eff.is_time_overridden,
                        is_window_overridden=eff.is_window_overridden,
                        is_enabled_overridden=eff.is_enabled_overridden,
                        applied_offset_minutes=eff.applied_offset_minutes,
                        effective_trigger_type=eff.effective_trigger_type,
                        effective_trigger_config=eff.effective_trigger_config,
                        effective_daily_window_start=eff.effective_daily_window_start,
                        effective_daily_window_end=eff.effective_daily_window_end,
                        cross_day_shift=eff.cross_day_shift,
                        is_expired_date=eff.is_expired_date,
                        next_run_at=eff.next_run_at,
                        next_send_window_start=eff.next_send_window_start,
                        next_send_window_end=eff.next_send_window_end,
                        block_reason=eff.block_reason,
                        warnings=eff.warnings,
                    )
                )

        group_name = task_set.group.name if getattr(task_set, "group", None) else ""
        return TaskSetDetailOut(
            id=task_set.id,
            code=task_set.code,
            name=task_set.name,
            description=task_set.description or "",
            group_id=task_set.group_id,
            group_name=group_name,
            is_active=bool(task_set.is_active),
            item_count=len(items_out),
            account_count=len(bindings_out),
            active_derived_count=active_derived,
            unlogged_account_count=unlogged_count,
            risk_paused_account_count=risk_paused_count,
            circuit_broken_task_count=circuit_broken_count,
            created_at=task_set.created_at,
            updated_at=task_set.updated_at,
            items=items_out,
            bindings=bindings_out,
            overrides=overrides_out,
            matrix=matrix,
        )

    @staticmethod
    async def list_sets(
        db: AsyncSession,
        owner_user_id: int,
        *,
        skip: int = 0,
        limit: int = 20,
        is_active: Optional[bool] = None,
    ) -> tuple[list[TaskSetSummaryOut], int]:
        base = select(TaskSet).where(TaskSet.owner_user_id == owner_user_id)
        cnt_stmt = select(func.count(TaskSet.id)).where(TaskSet.owner_user_id == owner_user_id)
        if is_active is not None:
            base = base.where(TaskSet.is_active.is_(is_active))
            cnt_stmt = cnt_stmt.where(TaskSet.is_active.is_(is_active))

        total = int((await db.execute(cnt_stmt)).scalar() or 0)
        sets = list(
            (
                await db.execute(
                    base.options(
                        selectinload(TaskSet.group),
                        selectinload(TaskSet.items),
                        selectinload(TaskSet.bindings).selectinload(TaskSetAccount.account),
                    )
                    .order_by(TaskSet.id.desc())
                    .offset(skip)
                    .limit(limit)
                )
            ).scalars().all()
        )
        set_ids = [s.id for s in sets]
        active_counts: dict[int, int] = {}
        broken_counts: dict[int, int] = {}
        if set_ids:
            derived_rows = (
                await db.execute(
                    select(Task.task_set_id, Task.is_active, Task.status).where(
                        Task.task_set_id.in_(set_ids)
                    )
                )
            ).all()
            for sid, t_active, t_status in derived_rows:
                if t_active and t_status == TaskStatus.ACTIVE:
                    active_counts[sid] = active_counts.get(sid, 0) + 1
                if t_status == TaskStatus.FAILED:
                    broken_counts[sid] = broken_counts.get(sid, 0) + 1

        summaries: list[TaskSetSummaryOut] = []
        for s in sets:
            unlogged = sum(
                1 for b in s.bindings if not TaskSetService._is_account_logged_in(b.account)
            )
            risk_paused = sum(1 for b in s.bindings if b.risk_paused)
            summaries.append(
                TaskSetSummaryOut(
                    id=s.id,
                    code=s.code,
                    name=s.name,
                    description=s.description or "",
                    group_id=s.group_id,
                    group_name=s.group.name if getattr(s, "group", None) else "",
                    is_active=bool(s.is_active),
                    item_count=len(s.items),
                    account_count=len(s.bindings),
                    active_derived_count=active_counts.get(s.id, 0),
                    unlogged_account_count=unlogged,
                    risk_paused_account_count=risk_paused,
                    circuit_broken_task_count=broken_counts.get(s.id, 0),
                    created_at=s.created_at,
                    updated_at=s.updated_at,
                )
            )
        return summaries, total

    @staticmethod
    async def preview(
        db: AsyncSession,
        owner_user_id: int,
        body: TaskSetPreviewRequest,
        *,
        now: Optional[datetime] = None,
    ) -> TaskSetPreviewResponse:
        tz = get_app_timezone()
        current_now = now or datetime.now(timezone.utc)

        if body.group_id is not None:
            await TaskSetService._require_owned_group(db, owner_user_id, body.group_id)

        existing_set: Optional[TaskSet] = None
        existing_bindings_map: dict[int, TaskSetAccount] = {}
        derived_map: dict[tuple[int, int], Task] = {}
        if body.task_set_id is not None:
            existing_set = await TaskSetService.get_owned_set(db, body.task_set_id, owner_user_id)
            if not existing_set:
                raise TaskSetValidationError("任务集合不存在或无权访问")
            existing_bindings_map = {b.account_id: b for b in existing_set.bindings}
            derived_map = await TaskSetService._load_derived_tasks_map(db, existing_set.id)

        seen_acc_ids: set[int] = set()
        for acc_in in body.accounts:
            if acc_in.account_id in seen_acc_ids:
                raise TaskSetValidationError(f"账号 ID={acc_in.account_id} 重复绑定")
            seen_acc_ids.add(acc_in.account_id)
            validate_offset_minutes(acc_in.offset_minutes)

        accounts_map = await TaskSetService._require_owned_accounts(
            db, owner_user_id, [a.account_id for a in body.accounts]
        )

        # CR-C01：验证每条 item 配置与归属，禁止不带集合 ID 预览自报他人项 ID 或传入越权/重复 ID
        owned_item_ids: set[int] = (
            {it.id for it in existing_set.items} if existing_set is not None else set()
        )
        validated_items: list[tuple[int, TaskSetItemInput, str, dict[str, Any], Optional[str], Optional[str]]] = []
        valid_item_ids: set[int] = set()
        item_id_to_index: dict[int, int] = {}
        for idx, item_in in enumerate(body.items):
            if item_in.id is not None:
                if existing_set is None:
                    raise TaskSetValidationError("未指定任务集合 ID 时，预览命令项不允许携带已有 ID")
                if item_in.id not in owned_item_ids:
                    raise TaskSetValidationError(f"命令项 ID={item_in.id} 不属于该任务集合")
                if item_in.id in valid_item_ids:
                    raise TaskSetValidationError(f"命令项 ID={item_in.id} 重复")
                valid_item_ids.add(item_in.id)
                item_id_to_index[item_in.id] = idx
            ttype, tcfg, ws, we, _msgs = TaskSetService._validate_item_input(item_in)
            validated_items.append((idx, item_in, ttype, tcfg, ws, we))

        # 映射 overrides（未指定集合仅允许 item_index；已有集合须核归属且不得与 item_index 冲突）
        ov_by_id: dict[tuple[int, int], TaskSetOverrideInput] = {}
        ov_by_idx: dict[tuple[int, int], TaskSetOverrideInput] = {}
        for ov in body.overrides:
            if ov.account_id not in accounts_map:
                raise TaskSetValidationError(f"覆写引用了未绑定的账号 ID={ov.account_id}")
            if ov.task_set_item_id is not None:
                if existing_set is None:
                    raise TaskSetValidationError("未指定任务集合 ID 时，预览覆写仅允许通过 item_index 指定命令项")
                if ov.task_set_item_id not in valid_item_ids:
                    raise TaskSetValidationError(f"覆写引用了不存在或不属于该集合的命令项 ID={ov.task_set_item_id}")
                if ov.item_index is not None:
                    if ov.item_index != item_id_to_index[ov.task_set_item_id]:
                        raise TaskSetValidationError("覆写的 task_set_item_id 与 item_index 指向冲突")
                ov_by_id[(ov.task_set_item_id, ov.account_id)] = ov
            elif ov.item_index is not None:
                if ov.item_index < 0 or ov.item_index >= len(validated_items):
                    raise TaskSetValidationError(f"覆写引用了越界的命令项序号 {ov.item_index}")
                ov_by_idx[(ov.item_index, ov.account_id)] = ov
            else:
                raise TaskSetValidationError("覆写必须提供 task_set_item_id 或 item_index")

        bindings_out: list[TaskSetBindingOut] = []
        matrix: list[TaskSetMatrixCellOut] = []

        for acc_in in body.accounts:
            acc = accounts_map[acc_in.account_id]
            ex_binding = existing_bindings_map.get(acc.id)
            effective_risk_paused = (
                bool(ex_binding.risk_paused)
                if ex_binding is not None
                else bool(getattr(acc, "risk_paused", False))
            )
            effective_risk_reason = (
                ex_binding.risk_paused_reason
                if ex_binding is not None
                else getattr(acc, "risk_paused_reason", None)
            )
            logged_in = TaskSetService._is_account_logged_in(acc)
            bindings_out.append(
                TaskSetBindingOut(
                    id=ex_binding.id if ex_binding else None,
                    task_set_id=body.task_set_id,
                    account_id=acc.id,
                    account_name=acc.name or acc.phone or f"账号{acc.id}",
                    account_phone=acc.phone,
                    account_status=acc.status,
                    account_is_active=bool(acc.is_active),
                    account_logged_in=logged_in,
                    account_tags=parse_account_tags(acc),
                    account_risk_paused=bool(getattr(acc, "risk_paused", False)),
                    account_risk_paused_reason=getattr(acc, "risk_paused_reason", None),
                    is_active=bool(acc_in.is_active),
                    offset_minutes=int(acc_in.offset_minutes),
                    risk_paused=effective_risk_paused,
                    risk_paused_reason=effective_risk_reason,
                    risk_paused_at=ex_binding.risk_paused_at if ex_binding else getattr(acc, "risk_paused_at", None),
                )
            )

            for idx, item_in, ttype, tcfg, ws, we in validated_items:
                ov = None
                if item_in.id is not None:
                    ov = ov_by_id.get((item_in.id, acc.id))
                if ov is None:
                    ov = ov_by_idx.get((idx, acc.id))
                dt = derived_map.get((item_in.id, acc.id)) if item_in.id is not None else None
                cb = bool(dt is not None and dt.status == TaskStatus.FAILED)

                eff = resolve_effective_schedule(
                    default_trigger_type=ttype,
                    default_trigger_config=tcfg,
                    default_daily_window_start=ws,
                    default_daily_window_end=we,
                    item_is_active=bool(item_in.is_active),
                    set_is_active=bool(body.is_active),
                    binding_is_active=bool(acc_in.is_active),
                    offset_minutes=int(acc_in.offset_minutes),
                    override_enabled=ov.enabled if ov is not None else None,
                    override_trigger_type=ov.trigger_type if ov is not None else None,
                    override_trigger_config=ov.trigger_config if ov is not None else None,
                    override_daily_window_start=ov.daily_window_start if ov is not None else None,
                    override_daily_window_end=ov.daily_window_end if ov is not None else None,
                    random_delay_min=float(item_in.random_delay_min),
                    random_delay_max=float(item_in.random_delay_max),
                    account_is_active=bool(acc.is_active),
                    account_logged_in=logged_in,
                    risk_paused=effective_risk_paused,
                    circuit_broken=cb,
                    reject_expired_date=False,
                    now=current_now,
                    tz=tz,
                )
                matrix.append(
                    TaskSetMatrixCellOut(
                        account_id=acc.id,
                        account_name=acc.name or acc.phone or f"账号{acc.id}",
                        task_set_item_id=item_in.id,
                        item_index=idx,
                        item_name=item_in.name,
                        derived_task_id=dt.id if dt else None,
                        derived_task_status=dt.status if dt else None,
                        derived_retry_count=int(dt.retry_count or 0) if dt else 0,
                        derived_max_retries=int(item_in.max_retries),
                        managed_version=int(dt.managed_version or 0) if dt else 0,
                        desired_enabled=eff.desired_enabled,
                        effective_enabled=eff.effective_enabled,
                        source_mode=eff.source_mode,
                        is_time_overridden=eff.is_time_overridden,
                        is_window_overridden=eff.is_window_overridden,
                        is_enabled_overridden=eff.is_enabled_overridden,
                        applied_offset_minutes=eff.applied_offset_minutes,
                        effective_trigger_type=eff.effective_trigger_type,
                        effective_trigger_config=eff.effective_trigger_config,
                        effective_daily_window_start=eff.effective_daily_window_start,
                        effective_daily_window_end=eff.effective_daily_window_end,
                        cross_day_shift=eff.cross_day_shift,
                        is_expired_date=eff.is_expired_date,
                        next_run_at=eff.next_run_at,
                        next_send_window_start=eff.next_send_window_start,
                        next_send_window_end=eff.next_send_window_end,
                        block_reason=eff.block_reason,
                        warnings=eff.warnings,
                    )
                )

        return TaskSetPreviewResponse(bindings=bindings_out, matrix=matrix)

    @staticmethod
    async def create_set(
        db: AsyncSession,
        owner_user_id: int,
        body: TaskSetCreateRequest,
    ) -> tuple[TaskSet, list[int]]:
        """在三层锁序下原子创建任务集合、命令项、账号绑定、覆写与派生任务，持锁直至 commit() 结束。"""
        code = TaskSetService._normalize_code(body.code)
        account_ids = [a.account_id for a in body.accounts]
        if len(set(account_ids)) != len(account_ids):
            raise TaskSetValidationError("绑定账号列表包含重复账号")
        for a in body.accounts:
            validate_offset_minutes(a.offset_minutes)

        validated_items = []
        for idx, item_in in enumerate(body.items):
            if item_in.id is not None:
                raise TaskSetValidationError("创建任务集合时命令项不允许携带已有 ID")
            ttype, tcfg, ws, we, msgs = TaskSetService._validate_item_input(item_in)
            validated_items.append((idx, item_in, ttype, tcfg, ws, we, msgs))

        for ov in body.overrides:
            if ov.account_id not in set(account_ids):
                raise TaskSetValidationError(f"覆写引用了未绑定的账号 ID={ov.account_id}")
            if ov.task_set_item_id is not None:
                raise TaskSetValidationError("创建任务集合时覆写不允许携带 task_set_item_id，仅允许通过 item_index 指定")
            if ov.item_index is None or ov.item_index < 0 or ov.item_index >= len(validated_items):
                raise TaskSetValidationError("创建集合时覆写必须通过合法的 item_index 指定命令项")

        async with three_level_serial_guard(account_ids=account_ids):
            try:
                await lock_db_rows_in_order(db, account_ids=account_ids)
                await TaskSetService._require_owned_group(db, owner_user_id, body.group_id)
                await TaskSetService._check_duplicate_code(db, owner_user_id, code)
                # 锁内重读最新 Account 状态，确保持久化继承最新 Account.risk_paused（CR-03）
                accounts_map = await TaskSetService._require_owned_accounts(
                    db, owner_user_id, account_ids
                )

                task_set = TaskSet(
                    owner_user_id=owner_user_id,
                    code=code,
                    name=body.name.strip(),
                    description=body.description or "",
                    group_id=body.group_id,
                    is_active=bool(body.is_active),
                )
                db.add(task_set)
                await db.flush()

                created_items: list[TaskSetItem] = []
                for idx, item_in, ttype, tcfg, ws, we, msgs in validated_items:
                    item_row = TaskSetItem(
                        task_set_id=task_set.id,
                        sort_order=item_in.sort_order if item_in.sort_order is not None else idx,
                        name=item_in.name.strip(),
                        default_trigger_type=ttype,
                        default_trigger_config=json.dumps(tcfg, ensure_ascii=False, sort_keys=True),
                        default_daily_window_start=ws,
                        default_daily_window_end=we,
                        message_content=msgs[0]["content"],
                        messages_json=json.dumps(msgs, ensure_ascii=False),
                        send_strategy=item_in.send_strategy,
                        random_delay_min=float(item_in.random_delay_min),
                        random_delay_max=float(item_in.random_delay_max),
                        conflict_policy=item_in.conflict_policy,
                        skip_duplicate_enqueue=bool(item_in.skip_duplicate_enqueue),
                        capture_reply=bool(item_in.capture_reply),
                        bot_identifier=item_in.bot_identifier,
                        pause_keywords=item_in.pause_keywords,
                        normalize_dot_prefix=bool(item_in.normalize_dot_prefix),
                        max_retries=int(item_in.max_retries),
                        is_active=bool(item_in.is_active),
                    )
                    db.add(item_row)
                    created_items.append(item_row)
                await db.flush()

                for acc_in in body.accounts:
                    acc = accounts_map[acc_in.account_id]
                    binding = TaskSetAccount(
                        task_set_id=task_set.id,
                        account_id=acc.id,
                        is_active=bool(acc_in.is_active),
                        offset_minutes=int(acc_in.offset_minutes),
                        # CR-03：新建绑定在账号锁内强制继承 Account.risk_paused
                        risk_paused=bool(getattr(acc, "risk_paused", False)),
                        risk_paused_reason=getattr(acc, "risk_paused_reason", None),
                        risk_paused_at=getattr(acc, "risk_paused_at", None),
                    )
                    db.add(binding)
                await db.flush()

                for ov in body.overrides:
                    if TaskSetService._override_is_empty(ov):
                        continue
                    target_item = created_items[ov.item_index]
                    ov_ttype, ov_tcfg_str = None, None
                    if ov.trigger_type is not None or ov.trigger_config is not None:
                        if not ov.trigger_type or ov.trigger_config is None:
                            raise TaskSetValidationError("覆写触发器类型与配置必须成对提供")
                        vt, vc = validate_trigger_spec(
                            ov.trigger_type, ov.trigger_config, tz=get_app_timezone()
                        )
                        ov_ttype = vt
                        ov_tcfg_str = json.dumps(vc, ensure_ascii=False, sort_keys=True)
                    ov_ws, ov_we = validate_daily_window(
                        ov.daily_window_start, ov.daily_window_end
                    )
                    db.add(
                        TaskSetAccountOverride(
                            task_set_id=task_set.id,
                            task_set_item_id=target_item.id,
                            account_id=ov.account_id,
                            enabled=ov.enabled,
                            trigger_type=ov_ttype,
                            trigger_config=ov_tcfg_str,
                            daily_window_start=ov_ws,
                            daily_window_end=ov_we,
                        )
                    )
                await db.flush()

                affected_ids = await TaskSetService._sync_derived_tasks_in_tx(
                    db, task_set, reject_expired_date=True
                )
                await db.commit()
                return task_set, affected_ids
            except Exception:
                await db.rollback()
                raise

    @staticmethod
    async def _collect_set_lock_targets(
        db: AsyncSession,
        set_id: int,
        extra_account_ids: Optional[list[int]] = None,
    ) -> tuple[list[int], list[int]]:
        bound_acc_ids = list(
            (
                await db.execute(
                    select(TaskSetAccount.account_id).where(TaskSetAccount.task_set_id == set_id)
                )
            ).scalars().all()
        )
        task_ids = list(
            (
                await db.execute(select(Task.id).where(Task.task_set_id == set_id))
            ).scalars().all()
        )
        all_accs = sorted(set(bound_acc_ids) | set(extra_account_ids or []))
        return all_accs, sorted(set(task_ids))

    @staticmethod
    async def update_set(
        db: AsyncSession,
        owner_user_id: int,
        set_id: int,
        body: TaskSetUpdateRequest,
    ) -> tuple[Optional[TaskSet], list[int]]:
        updates = body.model_dump(exclude_unset=True)
        acc_ids, task_ids = await TaskSetService._collect_set_lock_targets(db, set_id)
        async with three_level_serial_guard(
            account_ids=acc_ids, task_set_ids=[set_id], task_ids=task_ids
        ):
            try:
                await lock_db_rows_in_order(
                    db, account_ids=acc_ids, task_set_ids=[set_id], task_ids=task_ids
                )
                task_set = await TaskSetService.get_owned_set(db, set_id, owner_user_id)
                if not task_set:
                    return None, []

                if "group_id" in updates and updates["group_id"] is not None:
                    await TaskSetService._require_owned_group(db, owner_user_id, updates["group_id"])
                    task_set.group_id = updates["group_id"]
                if "code" in updates:
                    new_code = TaskSetService._normalize_code(updates["code"])
                    await TaskSetService._check_duplicate_code(
                        db, owner_user_id, new_code, exclude_set_id=set_id
                    )
                    task_set.code = new_code
                if "name" in updates and updates["name"] is not None:
                    task_set.name = updates["name"].strip()
                if "description" in updates and updates["description"] is not None:
                    task_set.description = updates["description"]

                enabling = False
                if "is_active" in updates and updates["is_active"] is not None:
                    new_active = bool(updates["is_active"])
                    enabling = new_active and not bool(task_set.is_active)
                    task_set.is_active = new_active

                await db.flush()
                affected_ids = await TaskSetService._sync_derived_tasks_in_tx(
                    db, task_set, reject_expired_date=enabling
                )
                await db.commit()
                return task_set, affected_ids
            except Exception:
                await db.rollback()
                raise

    @staticmethod
    async def set_status(
        db: AsyncSession,
        owner_user_id: int,
        set_id: int,
        *,
        is_active: bool,
    ) -> tuple[Optional[TaskSet], list[int]]:
        """CR-05 幂等目标态启停：同值重放 100% 幂等且确保调度收敛，绝不反转。"""
        acc_ids, task_ids = await TaskSetService._collect_set_lock_targets(db, set_id)
        async with three_level_serial_guard(
            account_ids=acc_ids, task_set_ids=[set_id], task_ids=task_ids
        ):
            try:
                await lock_db_rows_in_order(
                    db, account_ids=acc_ids, task_set_ids=[set_id], task_ids=task_ids
                )
                task_set = await TaskSetService.get_owned_set(db, set_id, owner_user_id)
                if not task_set:
                    return None, []
                task_set.is_active = bool(is_active)
                await db.flush()
                affected_ids = await TaskSetService._sync_derived_tasks_in_tx(
                    db, task_set, reject_expired_date=bool(is_active)
                )
                if not is_active and affected_ids:
                    await TaskQueueService.cancel_pending_for_tasks(
                        db, affected_ids, reason="任务集合已停用，待发队列已取消"
                    )
                await db.commit()
                return task_set, affected_ids
            except Exception:
                await db.rollback()
                raise

    @staticmethod
    async def delete_set(
        db: AsyncSession,
        owner_user_id: int,
        set_id: int,
    ) -> tuple[bool, list[int]]:
        """原子删除集合：递增派生版本、取消全部待发队列、删除集合与派生任务（队列行保留 managed_task_set_id）。"""
        acc_ids, task_ids = await TaskSetService._collect_set_lock_targets(db, set_id)
        async with three_level_serial_guard(
            account_ids=acc_ids, task_set_ids=[set_id], task_ids=task_ids
        ):
            try:
                await lock_db_rows_in_order(
                    db, account_ids=acc_ids, task_set_ids=[set_id], task_ids=task_ids
                )
                task_set = await TaskSetService.get_owned_set(db, set_id, owner_user_id)
                if not task_set:
                    return False, []

                derived_tasks = list(
                    (
                        await db.execute(
                            select(Task)
                            .options(selectinload(Task.messages))
                            .where(Task.task_set_id == set_id)
                        )
                    ).scalars().all()
                )
                derived_ids = [t.id for t in derived_tasks]
                now = datetime.now(timezone.utc)
                for t in derived_tasks:
                    t.managed_version = int(t.managed_version or 0) + 1
                    t.is_active = False
                    t.status = TaskStatus.PAUSED
                await db.flush()

                if derived_ids:
                    await TaskQueueService.cancel_pending_for_tasks(
                        db, derived_ids, reason="所属任务集合已删除，待发队列已取消"
                    )
                    # 兼容未开启 PRAGMA foreign_keys=ON 的 SQLite，确保删除任务后队列 task_id 明确置空（保留 managed_task_set_id）
                    await db.execute(
                        update(TaskQueueItem)
                        .where(TaskQueueItem.task_id.in_(derived_ids))
                        .values(task_id=None)
                    )
                await db.execute(
                    update(TaskQueueItem)
                    .where(
                        TaskQueueItem.managed_task_set_id == set_id,
                        TaskQueueItem.status.in_((TaskQueueStatus.PENDING, TaskQueueStatus.DELAYED)),
                    )
                    .values(
                        status=TaskQueueStatus.CANCELLED,
                        completed_at=now,
                        last_error="所属任务集合已删除，待发队列已取消",
                    )
                )

                for t in derived_tasks:
                    await db.delete(t)
                await db.delete(task_set)
                await db.commit()
                return True, sorted(set(derived_ids))
            except Exception:
                await db.rollback()
                raise

    @staticmethod
    async def replace_items(
        db: AsyncSession,
        owner_user_id: int,
        set_id: int,
        items_in: list[TaskSetItemInput],
    ) -> tuple[Optional[TaskSet], list[int]]:
        """整批原地 Upsert 命令项：带 id 保留项 ID、覆写与派生 task.id；新增/删除/变更均原子同步。"""
        validated = []
        seen_ids: set[int] = set()
        for idx, item_in in enumerate(items_in):
            if item_in.id is not None:
                if item_in.id in seen_ids:
                    raise TaskSetValidationError(f"命令项 ID={item_in.id} 重复")
                seen_ids.add(item_in.id)
            ttype, tcfg, ws, we, msgs = TaskSetService._validate_item_input(item_in)
            validated.append((idx, item_in, ttype, tcfg, ws, we, msgs))

        acc_ids, task_ids = await TaskSetService._collect_set_lock_targets(db, set_id)
        async with three_level_serial_guard(
            account_ids=acc_ids, task_set_ids=[set_id], task_ids=task_ids
        ):
            try:
                await lock_db_rows_in_order(
                    db, account_ids=acc_ids, task_set_ids=[set_id], task_ids=task_ids
                )
                task_set = await TaskSetService.get_owned_set(db, set_id, owner_user_id)
                if not task_set:
                    return None, []

                existing_items_map = {it.id: it for it in task_set.items}
                for item_id in seen_ids:
                    if item_id not in existing_items_map:
                        raise TaskSetValidationError(f"命令项 ID={item_id} 不属于该任务集合")

                # 删除不在请求列表中的旧项（先递增对应派生任务版本与取消待发队列）
                to_remove_ids = [eid for eid in existing_items_map if eid not in seen_ids]
                if to_remove_ids:
                    removed_tasks = list(
                        (
                            await db.execute(
                                select(Task)
                                .options(selectinload(Task.messages))
                                .where(Task.task_set_item_id.in_(to_remove_ids))
                            )
                        ).scalars().all()
                    )
                    for rt in removed_tasks:
                        rt.managed_version = int(rt.managed_version or 0) + 1
                        rt.is_active = False
                        rt.status = TaskStatus.PAUSED
                    await TaskQueueService.cancel_pending_for_tasks(
                        db, [rt.id for rt in removed_tasks], reason="命令项已删除，待发队列已取消"
                    )
                    for rt in removed_tasks:
                        await db.delete(rt)
                    await db.execute(
                        delete(TaskSetAccountOverride).where(
                            TaskSetAccountOverride.task_set_item_id.in_(to_remove_ids)
                        )
                    )
                    for eid in to_remove_ids:
                        await db.delete(existing_items_map[eid])
                    await db.flush()

                for idx, item_in, ttype, tcfg, ws, we, msgs in validated:
                    tcfg_str = json.dumps(tcfg, ensure_ascii=False, sort_keys=True)
                    sort_val = item_in.sort_order if item_in.sort_order is not None else idx
                    if item_in.id is not None:
                        row = existing_items_map[item_in.id]
                        row.sort_order = sort_val
                        row.name = item_in.name.strip()
                        row.default_trigger_type = ttype
                        row.default_trigger_config = tcfg_str
                        row.default_daily_window_start = ws
                        row.default_daily_window_end = we
                        row.message_content = msgs[0]["content"]
                        row.messages_json = json.dumps(msgs, ensure_ascii=False)
                        row.send_strategy = item_in.send_strategy
                        row.random_delay_min = float(item_in.random_delay_min)
                        row.random_delay_max = float(item_in.random_delay_max)
                        row.conflict_policy = item_in.conflict_policy
                        row.skip_duplicate_enqueue = bool(item_in.skip_duplicate_enqueue)
                        row.capture_reply = bool(item_in.capture_reply)
                        row.bot_identifier = item_in.bot_identifier
                        row.pause_keywords = item_in.pause_keywords
                        row.normalize_dot_prefix = bool(item_in.normalize_dot_prefix)
                        row.max_retries = int(item_in.max_retries)
                        row.is_active = bool(item_in.is_active)
                    else:
                        db.add(
                            TaskSetItem(
                                task_set_id=task_set.id,
                                sort_order=sort_val,
                                name=item_in.name.strip(),
                                default_trigger_type=ttype,
                                default_trigger_config=tcfg_str,
                                default_daily_window_start=ws,
                                default_daily_window_end=we,
                                message_content=msgs[0]["content"],
                                messages_json=json.dumps(msgs, ensure_ascii=False),
                                send_strategy=item_in.send_strategy,
                                random_delay_min=float(item_in.random_delay_min),
                                random_delay_max=float(item_in.random_delay_max),
                                conflict_policy=item_in.conflict_policy,
                                skip_duplicate_enqueue=bool(item_in.skip_duplicate_enqueue),
                                capture_reply=bool(item_in.capture_reply),
                                bot_identifier=item_in.bot_identifier,
                                pause_keywords=item_in.pause_keywords,
                                normalize_dot_prefix=bool(item_in.normalize_dot_prefix),
                                max_retries=int(item_in.max_retries),
                                is_active=bool(item_in.is_active),
                            )
                        )
                await db.flush()

                affected_ids = await TaskSetService._sync_derived_tasks_in_tx(
                    db, task_set, reject_expired_date=True
                )
                if to_remove_ids:
                    affected_ids = sorted(set(affected_ids) | set(task_ids))
                await db.commit()
                return task_set, affected_ids
            except Exception:
                await db.rollback()
                raise

    @staticmethod
    async def add_item(
        db: AsyncSession,
        owner_user_id: int,
        set_id: int,
        item_in: TaskSetItemInput,
    ) -> tuple[Optional[TaskSet], list[int]]:
        if item_in.id is not None:
            raise TaskSetValidationError("新增命令项不允许携带已有 ID")
        ttype, tcfg, ws, we, msgs = TaskSetService._validate_item_input(item_in)
        acc_ids, task_ids = await TaskSetService._collect_set_lock_targets(db, set_id)
        async with three_level_serial_guard(
            account_ids=acc_ids, task_set_ids=[set_id], task_ids=task_ids
        ):
            try:
                await lock_db_rows_in_order(
                    db, account_ids=acc_ids, task_set_ids=[set_id], task_ids=task_ids
                )
                task_set = await TaskSetService.get_owned_set(db, set_id, owner_user_id)
                if not task_set:
                    return None, []
                next_sort = (
                    item_in.sort_order
                    if item_in.sort_order is not None
                    else (max((it.sort_order for it in task_set.items), default=-1) + 1)
                )
                db.add(
                    TaskSetItem(
                        task_set_id=task_set.id,
                        sort_order=next_sort,
                        name=item_in.name.strip(),
                        default_trigger_type=ttype,
                        default_trigger_config=json.dumps(tcfg, ensure_ascii=False, sort_keys=True),
                        default_daily_window_start=ws,
                        default_daily_window_end=we,
                        message_content=msgs[0]["content"],
                        messages_json=json.dumps(msgs, ensure_ascii=False),
                        send_strategy=item_in.send_strategy,
                        random_delay_min=float(item_in.random_delay_min),
                        random_delay_max=float(item_in.random_delay_max),
                        conflict_policy=item_in.conflict_policy,
                        skip_duplicate_enqueue=bool(item_in.skip_duplicate_enqueue),
                        capture_reply=bool(item_in.capture_reply),
                        bot_identifier=item_in.bot_identifier,
                        pause_keywords=item_in.pause_keywords,
                        normalize_dot_prefix=bool(item_in.normalize_dot_prefix),
                        max_retries=int(item_in.max_retries),
                        is_active=bool(item_in.is_active),
                    )
                )
                await db.flush()
                affected_ids = await TaskSetService._sync_derived_tasks_in_tx(
                    db, task_set, reject_expired_date=True
                )
                await db.commit()
                return task_set, affected_ids
            except Exception:
                await db.rollback()
                raise

    @staticmethod
    async def update_item(
        db: AsyncSession,
        owner_user_id: int,
        set_id: int,
        item_id: int,
        item_in: TaskSetItemInput,
    ) -> tuple[Optional[TaskSet], list[int]]:
        if item_in.id is not None and int(item_in.id) != int(item_id):
            raise TaskSetValidationError(
                f"请求体命令项 ID={item_in.id} 与路径参数 item_id={item_id} 不一致"
            )
        ttype, tcfg, ws, we, msgs = TaskSetService._validate_item_input(item_in)
        acc_ids, task_ids = await TaskSetService._collect_set_lock_targets(db, set_id)
        async with three_level_serial_guard(
            account_ids=acc_ids, task_set_ids=[set_id], task_ids=task_ids
        ):
            try:
                await lock_db_rows_in_order(
                    db, account_ids=acc_ids, task_set_ids=[set_id], task_ids=task_ids
                )
                task_set = await TaskSetService.get_owned_set(db, set_id, owner_user_id)
                if not task_set:
                    return None, []
                row = next((it for it in task_set.items if it.id == item_id), None)
                if row is None:
                    raise TaskSetValidationError("命令项不存在或不属于该任务集合")

                if item_in.sort_order is not None:
                    row.sort_order = item_in.sort_order
                row.name = item_in.name.strip()
                row.default_trigger_type = ttype
                row.default_trigger_config = json.dumps(tcfg, ensure_ascii=False, sort_keys=True)
                row.default_daily_window_start = ws
                row.default_daily_window_end = we
                row.message_content = msgs[0]["content"]
                row.messages_json = json.dumps(msgs, ensure_ascii=False)
                row.send_strategy = item_in.send_strategy
                row.random_delay_min = float(item_in.random_delay_min)
                row.random_delay_max = float(item_in.random_delay_max)
                row.conflict_policy = item_in.conflict_policy
                row.skip_duplicate_enqueue = bool(item_in.skip_duplicate_enqueue)
                row.capture_reply = bool(item_in.capture_reply)
                row.bot_identifier = item_in.bot_identifier
                row.pause_keywords = item_in.pause_keywords
                row.normalize_dot_prefix = bool(item_in.normalize_dot_prefix)
                row.max_retries = int(item_in.max_retries)
                row.is_active = bool(item_in.is_active)
                await db.flush()

                affected_ids = await TaskSetService._sync_derived_tasks_in_tx(
                    db, task_set, reject_expired_date=True
                )
                await db.commit()
                return task_set, affected_ids
            except Exception:
                await db.rollback()
                raise

    @staticmethod
    async def delete_item(
        db: AsyncSession,
        owner_user_id: int,
        set_id: int,
        item_id: int,
    ) -> tuple[Optional[TaskSet], list[int]]:
        acc_ids, task_ids = await TaskSetService._collect_set_lock_targets(db, set_id)
        async with three_level_serial_guard(
            account_ids=acc_ids, task_set_ids=[set_id], task_ids=task_ids
        ):
            try:
                await lock_db_rows_in_order(
                    db, account_ids=acc_ids, task_set_ids=[set_id], task_ids=task_ids
                )
                task_set = await TaskSetService.get_owned_set(db, set_id, owner_user_id)
                if not task_set:
                    return None, []
                row = next((it for it in task_set.items if it.id == item_id), None)
                if row is None:
                    raise TaskSetValidationError("命令项不存在或不属于该任务集合")

                item_tasks = list(
                    (
                        await db.execute(
                            select(Task)
                            .options(selectinload(Task.messages))
                            .where(Task.task_set_item_id == item_id)
                        )
                    ).scalars().all()
                )
                item_task_ids = [t.id for t in item_tasks]
                for t in item_tasks:
                    t.managed_version = int(t.managed_version or 0) + 1
                    t.is_active = False
                    t.status = TaskStatus.PAUSED
                await TaskQueueService.cancel_pending_for_tasks(
                    db, item_task_ids, reason="命令项已删除，待发队列已取消"
                )
                for t in item_tasks:
                    await db.delete(t)
                await db.execute(
                    delete(TaskSetAccountOverride).where(
                        TaskSetAccountOverride.task_set_item_id == item_id
                    )
                )
                await db.delete(row)
                await db.flush()
                await db.commit()
                return task_set, sorted(set(item_task_ids))
            except Exception:
                await db.rollback()
                raise

    @staticmethod
    async def replace_accounts(
        db: AsyncSession,
        owner_user_id: int,
        set_id: int,
        accounts_in: list[TaskSetAccountBindingInput],
    ) -> tuple[Optional[TaskSet], list[int]]:
        """
        整批同步账号绑定与偏移：
        - 新增绑定在账号锁内强制继承 Account.risk_paused（CR-03）；
        - 既有绑定保留 risk_paused 与分项覆写；
        - 解绑仅删本集合绑定/覆写/派生任务，绝不清 Account.risk_paused。
        """
        new_acc_ids = [a.account_id for a in accounts_in]
        if len(set(new_acc_ids)) != len(new_acc_ids):
            raise TaskSetValidationError("账号绑定列表中存在重复账号")
        for a in accounts_in:
            validate_offset_minutes(a.offset_minutes)

        all_acc_ids, task_ids = await TaskSetService._collect_set_lock_targets(
            db, set_id, extra_account_ids=new_acc_ids
        )
        async with three_level_serial_guard(
            account_ids=all_acc_ids, task_set_ids=[set_id], task_ids=task_ids
        ):
            try:
                await lock_db_rows_in_order(
                    db, account_ids=all_acc_ids, task_set_ids=[set_id], task_ids=task_ids
                )
                task_set = await TaskSetService.get_owned_set(db, set_id, owner_user_id)
                if not task_set:
                    return None, []

                accounts_map = await TaskSetService._require_owned_accounts(
                    db, owner_user_id, new_acc_ids
                )
                existing_bindings = {b.account_id: b for b in task_set.bindings}
                incoming_ids = set(new_acc_ids)

                # 解绑移除的账号（不动 Account.risk_paused）
                removed_acc_ids = [aid for aid in existing_bindings if aid not in incoming_ids]
                removed_task_ids: list[int] = []
                if removed_acc_ids:
                    removed_tasks = list(
                        (
                            await db.execute(
                                select(Task)
                                .options(selectinload(Task.messages))
                                .where(
                                    Task.task_set_id == set_id,
                                    Task.account_id.in_(removed_acc_ids),
                                )
                            )
                        ).scalars().all()
                    )
                    removed_task_ids = [t.id for t in removed_tasks]
                    for rt in removed_tasks:
                        rt.managed_version = int(rt.managed_version or 0) + 1
                        rt.is_active = False
                        rt.status = TaskStatus.PAUSED
                    await TaskQueueService.cancel_pending_for_tasks(
                        db, removed_task_ids, reason="账号已从任务集合解绑，待发队列已取消"
                    )
                    for rt in removed_tasks:
                        await db.delete(rt)
                    await db.execute(
                        delete(TaskSetAccountOverride).where(
                            TaskSetAccountOverride.task_set_id == set_id,
                            TaskSetAccountOverride.account_id.in_(removed_acc_ids),
                        )
                    )
                    for aid in removed_acc_ids:
                        await db.delete(existing_bindings[aid])
                    await db.flush()

                # 更新既有绑定 / 新增绑定（继承最新 Account.risk_paused）
                for acc_in in accounts_in:
                    if acc_in.account_id in existing_bindings:
                        b = existing_bindings[acc_in.account_id]
                        b.is_active = bool(acc_in.is_active)
                        b.offset_minutes = int(acc_in.offset_minutes)
                    else:
                        acc = accounts_map[acc_in.account_id]
                        db.add(
                            TaskSetAccount(
                                task_set_id=task_set.id,
                                account_id=acc.id,
                                is_active=bool(acc_in.is_active),
                                offset_minutes=int(acc_in.offset_minutes),
                                risk_paused=bool(getattr(acc, "risk_paused", False)),
                                risk_paused_reason=getattr(acc, "risk_paused_reason", None),
                                risk_paused_at=getattr(acc, "risk_paused_at", None),
                            )
                        )
                await db.flush()

                affected_ids = await TaskSetService._sync_derived_tasks_in_tx(
                    db, task_set, reject_expired_date=True
                )
                affected_ids = sorted(set(affected_ids) | set(removed_task_ids))
                await db.commit()
                return task_set, affected_ids
            except Exception:
                await db.rollback()
                raise

    @staticmethod
    async def update_account_binding(
        db: AsyncSession,
        owner_user_id: int,
        set_id: int,
        account_id: int,
        body: TaskSetAccountBindingUpdate,
    ) -> tuple[Optional[TaskSet], list[int]]:
        updates = body.model_dump(exclude_unset=True)
        if "offset_minutes" in updates and updates["offset_minutes"] is not None:
            validate_offset_minutes(updates["offset_minutes"])
        all_acc_ids, task_ids = await TaskSetService._collect_set_lock_targets(
            db, set_id, extra_account_ids=[account_id]
        )
        async with three_level_serial_guard(
            account_ids=all_acc_ids, task_set_ids=[set_id], task_ids=task_ids
        ):
            try:
                await lock_db_rows_in_order(
                    db, account_ids=all_acc_ids, task_set_ids=[set_id], task_ids=task_ids
                )
                task_set = await TaskSetService.get_owned_set(db, set_id, owner_user_id)
                if not task_set:
                    return None, []
                binding = next((b for b in task_set.bindings if b.account_id == account_id), None)
                if binding is None:
                    raise TaskSetValidationError("该账号尚未绑定到此任务集合")
                if "is_active" in updates and updates["is_active"] is not None:
                    binding.is_active = bool(updates["is_active"])
                if "offset_minutes" in updates and updates["offset_minutes"] is not None:
                    binding.offset_minutes = int(updates["offset_minutes"])
                await db.flush()
                affected_ids = await TaskSetService._sync_derived_tasks_in_tx(
                    db, task_set, reject_expired_date=bool(binding.is_active)
                )
                await db.commit()
                return task_set, affected_ids
            except Exception:
                await db.rollback()
                raise

    @staticmethod
    async def remove_account_binding(
        db: AsyncSession,
        owner_user_id: int,
        set_id: int,
        account_id: int,
    ) -> tuple[Optional[TaskSet], list[int]]:
        all_acc_ids, task_ids = await TaskSetService._collect_set_lock_targets(
            db, set_id, extra_account_ids=[account_id]
        )
        async with three_level_serial_guard(
            account_ids=all_acc_ids, task_set_ids=[set_id], task_ids=task_ids
        ):
            try:
                await lock_db_rows_in_order(
                    db, account_ids=all_acc_ids, task_set_ids=[set_id], task_ids=task_ids
                )
                task_set = await TaskSetService.get_owned_set(db, set_id, owner_user_id)
                if not task_set:
                    return None, []
                binding = next((b for b in task_set.bindings if b.account_id == account_id), None)
                if binding is None:
                    raise TaskSetValidationError("该账号尚未绑定到此任务集合")

                removed_tasks = list(
                    (
                        await db.execute(
                            select(Task)
                            .options(selectinload(Task.messages))
                            .where(
                                Task.task_set_id == set_id,
                                Task.account_id == account_id,
                            )
                        )
                    ).scalars().all()
                )
                removed_task_ids = [t.id for t in removed_tasks]
                for rt in removed_tasks:
                    rt.managed_version = int(rt.managed_version or 0) + 1
                    rt.is_active = False
                    rt.status = TaskStatus.PAUSED
                await TaskQueueService.cancel_pending_for_tasks(
                    db, removed_task_ids, reason="账号已从任务集合解绑，待发队列已取消"
                )
                for rt in removed_tasks:
                    await db.delete(rt)
                await db.execute(
                    delete(TaskSetAccountOverride).where(
                        TaskSetAccountOverride.task_set_id == set_id,
                        TaskSetAccountOverride.account_id == account_id,
                    )
                )
                await db.delete(binding)
                await db.commit()
                return task_set, sorted(set(removed_task_ids))
            except Exception:
                await db.rollback()
                raise

    @staticmethod
    async def upsert_overrides(
        db: AsyncSession,
        owner_user_id: int,
        set_id: int,
        overrides_in: list[TaskSetOverrideInput],
    ) -> tuple[Optional[TaskSet], list[int]]:
        """批量原子保存分项覆写；字段全空自动删除覆写行恢复继承。"""
        acc_ids, task_ids = await TaskSetService._collect_set_lock_targets(db, set_id)
        async with three_level_serial_guard(
            account_ids=acc_ids, task_set_ids=[set_id], task_ids=task_ids
        ):
            try:
                await lock_db_rows_in_order(
                    db, account_ids=acc_ids, task_set_ids=[set_id], task_ids=task_ids
                )
                task_set = await TaskSetService.get_owned_set(db, set_id, owner_user_id)
                if not task_set:
                    return None, []

                valid_item_ids = {it.id for it in task_set.items}
                valid_acc_ids = {b.account_id for b in task_set.bindings}
                existing_ov_map = {
                    (ov.task_set_item_id, ov.account_id): ov for ov in task_set.overrides
                }

                for ov_in in overrides_in:
                    if ov_in.task_set_item_id is None or ov_in.task_set_item_id not in valid_item_ids:
                        raise TaskSetValidationError(
                            f"命令项 ID={ov_in.task_set_item_id} 不属于该任务集合"
                        )
                    if ov_in.account_id not in valid_acc_ids:
                        raise TaskSetValidationError(
                            f"账号 ID={ov_in.account_id} 未绑定到此任务集合"
                        )
                    key = (ov_in.task_set_item_id, ov_in.account_id)
                    existing_ov = existing_ov_map.get(key)
                    if TaskSetService._override_is_empty(ov_in):
                        if existing_ov is not None:
                            await db.delete(existing_ov)
                            existing_ov_map.pop(key, None)
                        continue

                    ov_ttype, ov_tcfg_str = None, None
                    if ov_in.trigger_type is not None or ov_in.trigger_config is not None:
                        if not ov_in.trigger_type or ov_in.trigger_config is None:
                            raise TaskSetValidationError("覆写触发器类型与配置必须成对提供")
                        vt, vc = validate_trigger_spec(
                            ov_in.trigger_type, ov_in.trigger_config, tz=get_app_timezone()
                        )
                        ov_ttype = vt
                        ov_tcfg_str = json.dumps(vc, ensure_ascii=False, sort_keys=True)
                    ov_ws, ov_we = validate_daily_window(
                        ov_in.daily_window_start, ov_in.daily_window_end
                    )

                    if existing_ov is not None:
                        existing_ov.enabled = ov_in.enabled
                        existing_ov.trigger_type = ov_ttype
                        existing_ov.trigger_config = ov_tcfg_str
                        existing_ov.daily_window_start = ov_ws
                        existing_ov.daily_window_end = ov_we
                    else:
                        new_ov = TaskSetAccountOverride(
                            task_set_id=task_set.id,
                            task_set_item_id=ov_in.task_set_item_id,
                            account_id=ov_in.account_id,
                            enabled=ov_in.enabled,
                            trigger_type=ov_ttype,
                            trigger_config=ov_tcfg_str,
                            daily_window_start=ov_ws,
                            daily_window_end=ov_we,
                        )
                        db.add(new_ov)
                        existing_ov_map[key] = new_ov

                await db.flush()
                affected_ids = await TaskSetService._sync_derived_tasks_in_tx(
                    db, task_set, reject_expired_date=True
                )
                await db.commit()
                return task_set, affected_ids
            except Exception:
                await db.rollback()
                raise

    @staticmethod
    async def delete_override(
        db: AsyncSession,
        owner_user_id: int,
        set_id: int,
        account_id: int,
        item_id: int,
    ) -> tuple[Optional[TaskSet], list[int]]:
        """单项恢复继承：仅删除指定 (account_id, item_id) 的覆写行并重算同步。"""
        acc_ids, task_ids = await TaskSetService._collect_set_lock_targets(
            db, set_id, extra_account_ids=[account_id]
        )
        async with three_level_serial_guard(
            account_ids=acc_ids, task_set_ids=[set_id], task_ids=task_ids
        ):
            try:
                await lock_db_rows_in_order(
                    db, account_ids=acc_ids, task_set_ids=[set_id], task_ids=task_ids
                )
                task_set = await TaskSetService.get_owned_set(db, set_id, owner_user_id)
                if not task_set:
                    return None, []
                if item_id not in {it.id for it in task_set.items}:
                    raise TaskSetValidationError("命令项不属于该任务集合")
                if account_id not in {b.account_id for b in task_set.bindings}:
                    raise TaskSetValidationError("账号未绑定到此任务集合")

                await db.execute(
                    delete(TaskSetAccountOverride).where(
                        TaskSetAccountOverride.task_set_id == set_id,
                        TaskSetAccountOverride.task_set_item_id == item_id,
                        TaskSetAccountOverride.account_id == account_id,
                    )
                )
                await db.flush()
                affected_ids = await TaskSetService._sync_derived_tasks_in_tx(
                    db, task_set, reject_expired_date=True
                )
                await db.commit()
                return task_set, affected_ids
            except Exception:
                await db.rollback()
                raise

    @staticmethod
    async def resume_risk(
        db: AsyncSession,
        owner_user_id: int,
        set_id: int,
        account_id: int,
    ) -> tuple[Optional[TaskSet], list[int]]:
        """
        D05 / CR-03 显式恢复本集合账号风控态：
        - 校验 account.is_active == True；
        - 仅清除本集合 binding.risk_paused = False（不触碰其他集合冻结态，不清 FAILED 熔断项）；
        - 仅当该账号已无其他 risk_paused=True 绑定时同步清 Account.risk_paused = False。
        """
        all_acc_ids, task_ids = await TaskSetService._collect_set_lock_targets(
            db, set_id, extra_account_ids=[account_id]
        )
        async with three_level_serial_guard(
            account_ids=all_acc_ids, task_set_ids=[set_id], task_ids=task_ids
        ):
            try:
                await lock_db_rows_in_order(
                    db, account_ids=all_acc_ids, task_set_ids=[set_id], task_ids=task_ids
                )
                task_set = await TaskSetService.get_owned_set(db, set_id, owner_user_id)
                if not task_set:
                    return None, []
                binding = next((b for b in task_set.bindings if b.account_id == account_id), None)
                if binding is None:
                    raise TaskSetValidationError("该账号未绑定到此任务集合")
                account = await db.get(Account, account_id)
                if not account or account.owner_user_id != owner_user_id:
                    raise TaskSetValidationError("账号不存在或无权访问")
                if not account.is_active:
                    raise TaskSetValidationError("请先在账号管理中人工重新启用该账号，再执行恢复风控")

                binding.risk_paused = False
                binding.risk_paused_reason = None
                binding.risk_paused_at = None
                await db.flush()

                remaining_frozen = (
                    await db.execute(
                        select(func.count(TaskSetAccount.id)).where(
                            TaskSetAccount.account_id == account_id,
                            TaskSetAccount.risk_paused.is_(True),
                        )
                    )
                ).scalar() or 0
                if remaining_frozen == 0:
                    account.risk_paused = False
                    account.risk_paused_reason = None
                    account.risk_paused_at = None
                    await db.flush()

                affected_ids = await TaskSetService._sync_derived_tasks_in_tx(
                    db, task_set, reject_expired_date=False
                )
                await db.commit()
                return task_set, affected_ids
            except Exception:
                await db.rollback()
                raise

    @staticmethod
    async def reset_failure(
        db: AsyncSession,
        owner_user_id: int,
        set_id: int,
        account_id: int,
        item_id: int,
    ) -> tuple[Optional[TaskSet], list[int]]:
        """D05 单项熔断显式重置：校验账号启用、非风控且非过期 date 后清零 retry_count 并同步恢复。"""
        all_acc_ids, task_ids = await TaskSetService._collect_set_lock_targets(
            db, set_id, extra_account_ids=[account_id]
        )
        async with three_level_serial_guard(
            account_ids=all_acc_ids, task_set_ids=[set_id], task_ids=task_ids
        ):
            try:
                await lock_db_rows_in_order(
                    db, account_ids=all_acc_ids, task_set_ids=[set_id], task_ids=task_ids
                )
                task_set = await TaskSetService.get_owned_set(db, set_id, owner_user_id)
                if not task_set:
                    return None, []
                binding = next((b for b in task_set.bindings if b.account_id == account_id), None)
                if binding is None:
                    raise TaskSetValidationError("该账号未绑定到此任务集合")
                item = next((it for it in task_set.items if it.id == item_id), None)
                if item is None:
                    raise TaskSetValidationError("该命令项不属于此任务集合")
                account = await db.get(Account, account_id)
                if not account or not account.is_active:
                    raise TaskSetValidationError("账号不存在或已停用，无法重置熔断")
                if binding.risk_paused:
                    raise TaskSetValidationError("账号在本集合仍处于风控冻结状态，请先恢复风控后再重置熔断")

                task_res = await db.execute(
                    select(Task)
                    .options(selectinload(Task.messages))
                    .where(
                        Task.task_set_id == set_id,
                        Task.task_set_item_id == item_id,
                        Task.account_id == account_id,
                    )
                )
                task = task_res.scalar_one_or_none()
                if not task:
                    raise TaskSetValidationError("对应的派生任务不存在")

                # CR-C05：目标态幂等 —— 若未处于 FAILED 熔断态且 retry_count 已清零，不升版本、不取消新队列
                if task.status != TaskStatus.FAILED and int(task.retry_count or 0) == 0:
                    return task_set, []

                task.retry_count = 0
                task.status = TaskStatus.PAUSED
                task.managed_version = int(task.managed_version or 0) + 1
                await db.flush()

                affected_ids = await TaskSetService._sync_derived_tasks_in_tx(
                    db, task_set, reject_expired_date=True
                )
                await db.commit()
                return task_set, affected_ids
            except Exception:
                await db.rollback()
                raise

    @staticmethod
    async def sync_set(
        db: AsyncSession,
        owner_user_id: int,
        set_id: int,
    ) -> tuple[Optional[TaskSet], list[int]]:
        """幂等手动重同步与对账兜底（受 risk_paused 与 FAILED 熔断硬保护）。"""
        acc_ids, task_ids = await TaskSetService._collect_set_lock_targets(db, set_id)
        async with three_level_serial_guard(
            account_ids=acc_ids, task_set_ids=[set_id], task_ids=task_ids
        ):
            try:
                await lock_db_rows_in_order(
                    db, account_ids=acc_ids, task_set_ids=[set_id], task_ids=task_ids
                )
                task_set = await TaskSetService.get_owned_set(db, set_id, owner_user_id)
                if not task_set:
                    return None, []
                affected_ids = await TaskSetService._sync_derived_tasks_in_tx(
                    db, task_set, reject_expired_date=False
                )
                await db.commit()
                return task_set, affected_ids
            except Exception:
                await db.rollback()
                raise
