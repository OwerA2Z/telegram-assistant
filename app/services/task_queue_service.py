import asyncio
import json
import random
import secrets
from datetime import datetime, timedelta, timezone
from typing import Any, Iterable, Optional

from loguru import logger
from sqlalchemy import and_, exists, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased, selectinload

from app.db.redis import redis
from app.models.account import Account, AccountStatus
from app.models.account_exclusive_lock import AccountExclusiveLock
from app.models.task import ConflictPolicy, SendStrategy, Task, TaskStatus, TriggerType
from app.models.task_queue_item import TaskQueueItem, TaskQueueStatus
from app.models.task_set import TaskSet
from app.models.task_set_account import TaskSetAccount
from app.models.task_set_account_override import TaskSetAccountOverride
from app.models.task_set_item import TaskSetItem
from app.services.account_lock_service import (
    AccountLockService,
    account_row_serial_guard,
    lock_db_rows_in_order,
    three_level_serial_guard,
)
from app.services.account_selector_service import AccountSelectorService
from app.services.system_setting_service import SystemSettingService
from app.services.task_set_schedule import is_date_task_expired
from app.services.template_renderer import is_within_daily_window

# round_robin 游标降级缓存（当 Redis 不可用时保证进程内准确递增）
_LOCAL_RR_COUNTERS: dict[str, int] = {}


def _as_utc(dt: Optional[datetime]) -> Optional[datetime]:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


class TaskQueueService:
    ACTIVE_STATUSES = (
        TaskQueueStatus.PENDING,
        TaskQueueStatus.DELAYED,
        TaskQueueStatus.RUNNING,
    )

    @staticmethod
    def _extract_task_messages(snapshot: Task) -> list[dict]:
        messages = [
            {
                "content": item.content,
                "delay_after_min": item.delay_after_min,
                "delay_after_max": item.delay_after_max,
            }
            for item in sorted(snapshot.messages, key=lambda row: row.sort_order)
            if item.content
        ]
        if not messages and snapshot.message_content and snapshot.message_content.strip():
            messages = [
                {
                    "content": snapshot.message_content.strip(),
                    "delay_after_min": 0.0,
                    "delay_after_max": 0.0,
                }
            ]
        return messages

    @staticmethod
    async def _next_round_robin_index(task_id: int, account_id: int, total: int) -> int:
        if total <= 1:
            return 0
        key = f"rr:task:{task_id}:account:{account_id}"
        try:
            seq = await redis.incr(key)
            return int(seq - 1) % total
        except Exception:
            cur = _LOCAL_RR_COUNTERS.get(key, 0) + 1
            _LOCAL_RR_COUNTERS[key] = cur
            return (cur - 1) % total

    @staticmethod
    async def _select_messages_for_account(
        snapshot: Task,
        all_messages: list[dict],
        account_id: Optional[int],
    ) -> list[dict]:
        if not all_messages:
            return []
        strategy = str(snapshot.send_strategy or SendStrategy.FIXED).lower()
        if strategy in (SendStrategy.FIXED, SendStrategy.ALL):
            return list(all_messages)
        if strategy == SendStrategy.RANDOM:
            return [random.choice(all_messages)]
        if strategy == SendStrategy.ROUND_ROBIN:
            idx = await TaskQueueService._next_round_robin_index(
                snapshot.id, account_id or 0, len(all_messages)
            )
            return [all_messages[idx]]
        return list(all_messages)

    @staticmethod
    async def validate_managed_task_live(
        db: AsyncSession,
        task: Task,
        *,
        expected_version: Optional[int] = None,
        allow_completed_same_version: bool = False,
    ) -> tuple[bool, str]:
        """校验受管派生任务全链路状态与版本一致性（CR-01 / CR-02 / CR-03 / CR-C03）。"""
        if task.task_set_id is None:
            return True, ""

        if (
            expected_version is not None
            and int(task.managed_version or 0) != int(expected_version)
        ):
            return False, "受管任务配置或状态已变更，旧触发或队列快照已失效"

        if not task.is_active or task.status != TaskStatus.ACTIVE:
            if (
                allow_completed_same_version
                and task.trigger_type == TriggerType.DATE
                and task.status == TaskStatus.COMPLETED
            ):
                # CR-C03：一次性 date 任务合法触发后自身立即收口为 COMPLETED（不递增版本），
                # 仍继续校验集合/命令项/账号/绑定/覆写，避免误杀已合法触发的在途实例。
                pass
            elif task.status == TaskStatus.FAILED:
                return False, "受管任务已连续失败熔断，请先重置熔断后再执行"
            elif task.status == TaskStatus.COMPLETED:
                return False, "一次性受管任务已完成或过期"
            else:
                return False, "受管任务已暂停或停用"

        task_set = await db.get(TaskSet, task.task_set_id)
        if not task_set or not task_set.is_active:
            return False, "所属任务集合不存在或已停用"

        item = (
            await db.get(TaskSetItem, task.task_set_item_id)
            if task.task_set_item_id is not None
            else None
        )
        if not item or not item.is_active:
            return False, "所属命令项不存在或已停用"

        if task.account_id is None:
            return False, "受管任务缺少绑定账号"

        account = await db.get(Account, task.account_id)
        if not account or not account.is_active:
            return False, "关联账号不存在或已停用"
        if account.status != AccountStatus.ACTIVE or not account.session_data:
            return False, "关联账号尚未登录，无法执行受管任务"

        binding_res = await db.execute(
            select(TaskSetAccount).where(
                TaskSetAccount.task_set_id == task.task_set_id,
                TaskSetAccount.account_id == task.account_id,
            )
        )
        binding = binding_res.scalar_one_or_none()
        if not binding or not binding.is_active:
            return False, "账号在该集合中已解绑或停用"
        if binding.risk_paused:
            return False, "账号在该集合处于风控待恢复状态，需人工恢复后再执行"

        override_res = await db.execute(
            select(TaskSetAccountOverride).where(
                TaskSetAccountOverride.task_set_item_id == task.task_set_item_id,
                TaskSetAccountOverride.account_id == task.account_id,
            )
        )
        override = override_res.scalar_one_or_none()
        if override is not None and override.enabled is False:
            return False, "该账号已单独关闭此命令项"

        return True, ""

    @staticmethod
    async def validate_managed_queue_item_live(
        db: AsyncSession,
        item: TaskQueueItem,
        *,
        allow_completed_same_version: bool = True,
    ) -> tuple[bool, str]:
        """校验队列快照对应受管来源是否仍存活且版本一致（CR-02 / CR-C03）。"""
        if item.managed_task_set_id is None:
            return True, ""
        if item.task_id is None:
            return False, "受管任务已被删除，旧队列快照已失效"
        task = await db.get(Task, item.task_id)
        if not task or task.task_set_id != item.managed_task_set_id:
            return False, "受管任务来源已删除或变更，旧队列快照已失效"
        return await TaskQueueService.validate_managed_task_live(
            db,
            task,
            expected_version=item.managed_version,
            allow_completed_same_version=allow_completed_same_version,
        )

    @staticmethod
    async def enqueue(db: AsyncSession, task: Task) -> TaskQueueItem:
        """向后兼容的单账号直接入队接口，并完整写入新增执行快照列。"""
        now = datetime.now(timezone.utc)
        await db.flush()
        result = await db.execute(
            select(Task)
            .options(selectinload(Task.messages))
            .execution_options(populate_existing=True)
            .where(Task.id == task.id)
        )
        snapshot = result.scalar_one()
        messages = [
            {
                "content": item.content,
                "delay_after_min": item.delay_after_min,
                "delay_after_max": item.delay_after_max,
            }
            for item in sorted(snapshot.messages, key=lambda row: row.sort_order)
            if item.content
        ]
        item = TaskQueueItem(
            task_id=snapshot.id,
            managed_task_set_id=snapshot.task_set_id,
            managed_version=(
                int(snapshot.managed_version or 0)
                if snapshot.task_set_id is not None
                else None
            ),
            owner_user_id=snapshot.owner_user_id,
            account_id=snapshot.account_id,
            group_id=snapshot.group_id,
            status=TaskQueueStatus.PENDING,
            available_at=now,
            message_content=snapshot.message_content,
            messages_json=json.dumps(messages, ensure_ascii=False),
            random_delay_min=snapshot.random_delay_min,
            random_delay_max=snapshot.random_delay_max,
            max_retries=snapshot.max_retries,
            conflict_policy=snapshot.conflict_policy or ConflictPolicy.BLOCK_WHEN_BUSY,
            rate_limit_deferrals=0,
            capture_reply=bool(snapshot.capture_reply),
            bot_identifier=snapshot.bot_identifier,
            pause_keywords=snapshot.pause_keywords,
            normalize_dot_prefix=bool(snapshot.normalize_dot_prefix),
            end_time=snapshot.end_time,
            # 任务的 max_retries 只用于单条消息发送，避免多消息任务部分成功后整批重发。
            max_attempts=1,
        )
        db.add(item)
        await db.flush()
        return item

    @staticmethod
    async def enqueue_for_task(
        db: AsyncSession,
        task_id: int,
        *,
        now: Optional[datetime] = None,
        respect_daily_window: bool = False,
        require_active: bool = False,
        expected_managed_version: Optional[int] = None,
        allow_due_date_trigger: bool = False,
        _locks_already_held: bool = False,
    ) -> dict[str, Any]:
        """
        统一入队入口（定时调度与 run-now 共用）：
        1. 统一按三层锁序（Account -> TaskSet -> Task）串行化并叠加 DB FOR UPDATE；
        2. 校验活跃态、时间窗、一次性 date 过期收口、受管版本与全链路存活态；
        3. 解析单账号或 AccountSelector 多账号（强制 is_active==True）；
        4. 先执行活跃去重与单账号排队上限校验（持剧本互斥锁不再跳过，而是入队等待），再仅为实际入队账号按 send_strategy 选消息与推进 round_robin 游标；
        5. 按 stagger_min/max_seconds 错峰落库并固化 managed_task_set_id / managed_version / daily_window 快照。
        """
        if not _locks_already_held:
            peek = (
                await db.execute(
                    select(Task.account_id, Task.task_set_id).where(Task.id == task_id)
                )
            ).first()
            acc_ids = [peek[0]] if (peek and peek[0] is not None) else []
            set_ids = [peek[1]] if (peek and peek[1] is not None) else []
            async with three_level_serial_guard(
                account_ids=acc_ids, task_set_ids=set_ids, task_ids=[task_id]
            ):
                return await TaskQueueService.enqueue_for_task(
                    db,
                    task_id,
                    now=now,
                    respect_daily_window=respect_daily_window,
                    require_active=require_active,
                    expected_managed_version=expected_managed_version,
                    allow_due_date_trigger=allow_due_date_trigger,
                    _locks_already_held=True,
                )

        current_now = _as_utc(now) or datetime.now(timezone.utc)
        peek_meta = (
            await db.execute(
                select(Task.account_id, Task.task_set_id).where(Task.id == task_id)
            )
        ).first()
        if peek_meta is None:
            return {
                "items": [],
                "enqueued_count": 0,
                "skipped_count": 0,
                "skipped_reasons": ["任务不存在"],
            }
        await lock_db_rows_in_order(
            db,
            account_ids=[peek_meta[0]] if peek_meta[0] is not None else [],
            task_set_ids=[peek_meta[1]] if peek_meta[1] is not None else [],
            task_ids=[task_id],
        )

        await db.flush()
        result = await db.execute(
            select(Task)
            .options(selectinload(Task.messages))
            .execution_options(populate_existing=True)
            .where(Task.id == task_id)
            .with_for_update()
        )
        snapshot = result.scalar_one_or_none()
        if not snapshot:
            return {
                "items": [],
                "enqueued_count": 0,
                "skipped_count": 0,
                "skipped_reasons": ["任务不存在"],
            }

        if require_active:
            if not snapshot.is_active or snapshot.status != TaskStatus.ACTIVE:
                return {
                    "items": [],
                    "enqueued_count": 0,
                    "skipped_count": 1,
                    "skipped_reasons": ["任务未处于启用/活跃状态"],
                }
            start_utc = _as_utc(snapshot.start_time)
            end_utc = _as_utc(snapshot.end_time)
            if start_utc and current_now < start_utc:
                return {
                    "items": [],
                    "enqueued_count": 0,
                    "skipped_count": 1,
                    "skipped_reasons": ["尚未到达任务开始时间"],
                }
            if end_utc and current_now > end_utc:
                return {
                    "items": [],
                    "enqueued_count": 0,
                    "skipped_count": 1,
                    "skipped_reasons": ["已超过任务结束时间"],
                }

        if (
            expected_managed_version is not None
            and int(snapshot.managed_version or 0) != int(expected_managed_version)
        ):
            return {
                "items": [],
                "enqueued_count": 0,
                "skipped_count": 1,
                "skipped_reasons": ["受管任务版本已变更，旧调度回调已失效"],
            }

        if snapshot.task_set_id is not None:
            ok_live, live_reason = await TaskQueueService.validate_managed_task_live(
                db, snapshot, expected_version=expected_managed_version
            )
            if not ok_live:
                return {
                    "items": [],
                    "enqueued_count": 0,
                    "skipped_count": 1,
                    "skipped_reasons": [live_reason],
                }

        # CR-C03：统一一次性 date 到期收口与新入队守卫
        date_expired = is_date_task_expired(snapshot, now=current_now)
        if date_expired and not allow_due_date_trigger:
            if snapshot.status != TaskStatus.FAILED:
                snapshot.status = TaskStatus.COMPLETED
            snapshot.is_active = False
            await db.flush()
            return {
                "items": [],
                "enqueued_count": 0,
                "skipped_count": 1,
                "skipped_reasons": ["一次性定时任务已过期，请调整触发时间后再执行"],
                "expired_date_completed": True,
            }

        if respect_daily_window and not is_within_daily_window(
            snapshot.daily_window_start,
            snapshot.daily_window_end,
            now=current_now,
        ):
            if date_expired:
                if snapshot.status != TaskStatus.FAILED:
                    snapshot.status = TaskStatus.COMPLETED
                snapshot.is_active = False
                await db.flush()
            return {
                "items": [],
                "enqueued_count": 0,
                "skipped_count": 1,
                "skipped_reasons": ["当前不在任务每日活跃时间窗口内"],
                "expired_date_completed": date_expired,
            }

        all_messages = TaskQueueService._extract_task_messages(snapshot)
        if not all_messages:
            return {
                "items": [],
                "enqueued_count": 0,
                "skipped_count": 0,
                "skipped_reasons": ["任务未配置可发送消息"],
            }

        # 解析目标账号列表（单账号旧分支 vs 多账号 AccountSelector）
        target_accounts: list[Account] = []
        skipped_reasons: list[str] = []
        skipped_count = 0

        if snapshot.account_selector_json:
            selector = AccountSelectorService.parse_selector(snapshot.account_selector_json)
            if selector and snapshot.owner_user_id is not None:
                target_accounts = await AccountSelectorService.resolve(
                    db,
                    snapshot.owner_user_id,
                    selector,
                    enforce_active=True,
                    require_logged_in=True,
                )
            if not target_accounts:
                return {
                    "items": [],
                    "enqueued_count": 0,
                    "skipped_count": 0,
                    "skipped_reasons": ["未匹配到可用的激活账号"],
                }
        else:
            if snapshot.account_id is not None:
                acc = await db.get(Account, snapshot.account_id)
                if not acc or not acc.is_active:
                    return {
                        "items": [],
                        "enqueued_count": 0,
                        "skipped_count": 1,
                        "skipped_reasons": ["绑定账号不存在或已停用"],
                    }
                target_accounts = [acc]
            else:
                return {
                    "items": [],
                    "enqueued_count": 0,
                    "skipped_count": 0,
                    "skipped_reasons": ["任务未绑定账号或账号选择器"],
                }

        conflict_policy = snapshot.conflict_policy or ConflictPolicy.BLOCK_WHEN_BUSY
        skip_dup = bool(snapshot.skip_duplicate_enqueue)
        stagger_min = max(float(snapshot.stagger_min_seconds or 0.0), 0.0)
        stagger_max = max(float(snapshot.stagger_max_seconds or 0.0), stagger_min)
        max_pending_per_account = await TaskQueueService._get_max_pending_per_account(db)

        eligible_accounts: list[Account] = []
        waiting_account_ids: list[int] = []
        for acc in target_accounts:
            if not acc.is_active:
                skipped_count += 1
                skipped_reasons.append(f"账号 {acc.id} 已停用")
                continue

            if skip_dup:
                dup_res = await db.execute(
                    select(TaskQueueItem.id)
                    .where(
                        TaskQueueItem.task_id == snapshot.id,
                        TaskQueueItem.account_id == acc.id,
                        TaskQueueItem.status.in_(TaskQueueService.ACTIVE_STATUSES),
                    )
                    .limit(1)
                )
                if dup_res.scalar_one_or_none() is not None:
                    skipped_count += 1
                    skipped_reasons.append(f"账号 {acc.id} 已有活跃队列项，去重跳过")
                    continue

            if max_pending_per_account > 0:
                pending_cnt = int(
                    (
                        await db.execute(
                            select(func.count(TaskQueueItem.id)).where(
                                TaskQueueItem.account_id == acc.id,
                                TaskQueueItem.status.in_(
                                    (TaskQueueStatus.PENDING, TaskQueueStatus.DELAYED)
                                ),
                            )
                        )
                    ).scalar()
                    or 0
                )
                if pending_cnt >= max_pending_per_account:
                    skipped_count += 1
                    skipped_reasons.append(
                        f"账号 {acc.id} 待执行队列已达上限（{max_pending_per_account} 条），已跳过本次入队"
                    )
                    continue

            if (
                conflict_policy == ConflictPolicy.BLOCK_WHEN_BUSY
                and await AccountLockService.is_account_locked(db, acc.id, current_now)
            ):
                waiting_account_ids.append(acc.id)

            eligible_accounts.append(acc)

        created_items: list[TaskQueueItem] = []
        cumulative_offset = 0.0
        for idx, acc in enumerate(eligible_accounts):
            if idx > 0 and stagger_max > 0:
                cumulative_offset += random.uniform(stagger_min, stagger_max)

            selected_messages = await TaskQueueService._select_messages_for_account(
                snapshot, all_messages, acc.id
            )
            available_at = current_now + timedelta(seconds=cumulative_offset)
            status = (
                TaskQueueStatus.DELAYED
                if cumulative_offset > 0
                else TaskQueueStatus.PENDING
            )
            item = TaskQueueItem(
                task_id=snapshot.id,
                managed_task_set_id=snapshot.task_set_id,
                managed_version=(
                    int(snapshot.managed_version or 0)
                    if snapshot.task_set_id is not None
                    else None
                ),
                owner_user_id=snapshot.owner_user_id,
                account_id=acc.id,
                group_id=snapshot.group_id,
                status=status,
                available_at=available_at,
                message_content=selected_messages[0]["content"] if selected_messages else snapshot.message_content,
                messages_json=json.dumps(selected_messages, ensure_ascii=False),
                random_delay_min=snapshot.random_delay_min,
                random_delay_max=snapshot.random_delay_max,
                max_retries=snapshot.max_retries,
                conflict_policy=conflict_policy,
                rate_limit_deferrals=0,
                capture_reply=bool(snapshot.capture_reply),
                bot_identifier=snapshot.bot_identifier,
                pause_keywords=snapshot.pause_keywords,
                normalize_dot_prefix=bool(snapshot.normalize_dot_prefix),
                end_time=snapshot.end_time,
                daily_window_start=(
                    snapshot.daily_window_start if respect_daily_window else None
                ),
                daily_window_end=(
                    snapshot.daily_window_end if respect_daily_window else None
                ),
                max_attempts=1,
            )
            db.add(item)
            created_items.append(item)

        expired_date_completed = False
        if date_expired and allow_due_date_trigger:
            # 一次性 date 任务已合法到期触发：立即收口为 COMPLETED 且不递增 managed_version，
            # 既防止滞留 ACTIVE 或重复 run-now，又不误杀本次刚入队的在途执行实例。
            if snapshot.status != TaskStatus.FAILED:
                snapshot.status = TaskStatus.COMPLETED
            snapshot.is_active = False
            expired_date_completed = True

        await db.flush()
        return {
            "items": created_items,
            "enqueued_count": len(created_items),
            "skipped_count": skipped_count,
            "skipped_reasons": skipped_reasons,
            "waiting_account_ids": waiting_account_ids,
            "waiting_count": len(waiting_account_ids),
            "expired_date_completed": expired_date_completed,
        }

    @staticmethod
    def decode_messages(item: TaskQueueItem) -> list[dict]:
        try:
            messages = json.loads(item.messages_json or "[]")
        except (TypeError, ValueError):
            messages = []
        if not isinstance(messages, list):
            return []
        decoded = []
        for message in messages:
            if not isinstance(message, dict) or not message.get("content"):
                continue
            try:
                delay_min = max(float(message.get("delay_after_min", 0) or 0), 0)
                delay_max = max(float(message.get("delay_after_max", 0) or 0), 0)
            except (TypeError, ValueError):
                delay_min, delay_max = 0.0, 0.0
            decoded.append(
                {
                    "content": str(message["content"]),
                    "delay_after_min": delay_min,
                    "delay_after_max": max(delay_max, delay_min),
                }
            )
        return decoded

    @staticmethod
    async def _get_max_pending_per_account(db: AsyncSession) -> int:
        worker_settings = await SystemSettingService.get_worker_settings(db)
        return max(int(worker_settings.queue_max_pending_per_account), 0)

    @staticmethod
    async def find_candidates(
        db: AsyncSession,
        limit: int = 100,
    ) -> list[TaskQueueItem]:
        now = datetime.now(timezone.utc)
        # CR-01 / CR-C02：拆分两条正交不变量并显式关联外层表，避免多层嵌套 EXISTS 产生笛卡尔 FROM：
        # 条件 A：同账号存在任意其他 RUNNING 项一律阻塞（不限 ID 大小，确保解锁期间绝不越序双发）；
        # 条件 B：更早待执行项仅当为 ignore_busy 或该更早项所属账号当前无有效互斥锁时阻塞后项（消除持锁队头阻塞）。
        other = aliased(TaskQueueItem)
        no_other_running = (
            ~exists()
            .where(
                other.account_id == TaskQueueItem.account_id,
                other.id != TaskQueueItem.id,
                other.status == TaskQueueStatus.RUNNING,
            )
            .correlate(TaskQueueItem)
        )
        earlier = aliased(TaskQueueItem)
        earlier_not_exclusively_locked = (
            ~exists()
            .where(
                AccountExclusiveLock.account_id == earlier.account_id,
                AccountExclusiveLock.expires_at > now,
            )
            .correlate(earlier)
        )
        not_exclusively_locked = (
            ~exists()
            .where(
                AccountExclusiveLock.account_id == TaskQueueItem.account_id,
                AccountExclusiveLock.expires_at > now,
            )
            .correlate(TaskQueueItem)
        )
        no_earlier_blocking_pending = (
            ~exists()
            .where(
                earlier.account_id == TaskQueueItem.account_id,
                earlier.id < TaskQueueItem.id,
                earlier.status.in_((TaskQueueStatus.PENDING, TaskQueueStatus.DELAYED)),
                or_(
                    earlier.conflict_policy != ConflictPolicy.BLOCK_WHEN_BUSY,
                    earlier_not_exclusively_locked,
                ),
            )
            .correlate(TaskQueueItem)
        )
        lock_allowed = or_(
            TaskQueueItem.account_id.is_(None),
            TaskQueueItem.conflict_policy != ConflictPolicy.BLOCK_WHEN_BUSY,
            not_exclusively_locked,
        )
        result = await db.execute(
            select(TaskQueueItem)
            .where(
                TaskQueueItem.status.in_(
                    (TaskQueueStatus.PENDING, TaskQueueStatus.DELAYED)
                ),
                TaskQueueItem.available_at <= now,
                or_(
                    TaskQueueItem.account_id.is_(None),
                    and_(no_other_running, no_earlier_blocking_pending),
                ),
                lock_allowed,
            )
            .order_by(TaskQueueItem.id)
            .limit(limit)
        )
        return list(result.scalars().all())

    @staticmethod
    async def find_candidate(db: AsyncSession) -> Optional[TaskQueueItem]:
        """兼容单条领取场景，worker 批量扫描使用 find_candidates。"""
        candidates = await TaskQueueService.find_candidates(db, limit=1)
        return candidates[0] if candidates else None

    @staticmethod
    async def _has_earlier_active_item(
        db: AsyncSession,
        item: TaskQueueItem,
        *,
        now: Optional[datetime] = None,
        is_locked: Optional[bool] = None,
    ) -> bool:
        if item.account_id is None:
            return False
        # 条件 A：同账号存在任意其他 RUNNING 项一律阻塞（不限 ID 大小）
        running_res = await db.execute(
            select(
                exists().where(
                    TaskQueueItem.account_id == item.account_id,
                    TaskQueueItem.id != item.id,
                    TaskQueueItem.status == TaskQueueStatus.RUNNING,
                )
            )
        )
        if bool(running_res.scalar()):
            return True

        # 条件 B：检查更早的 PENDING/DELAYED 项（持锁时忽略更早等待中的 block_when_busy 项）
        account_locked = (
            is_locked
            if is_locked is not None
            else await AccountLockService.is_account_locked(
                db, item.account_id, now or datetime.now(timezone.utc)
            )
        )
        earlier_conds = [
            TaskQueueItem.account_id == item.account_id,
            TaskQueueItem.id < item.id,
            TaskQueueItem.status.in_(
                (TaskQueueStatus.PENDING, TaskQueueStatus.DELAYED)
            ),
        ]
        if account_locked:
            earlier_conds.append(
                TaskQueueItem.conflict_policy != ConflictPolicy.BLOCK_WHEN_BUSY
            )
        result = await db.execute(select(exists().where(*earlier_conds)))
        return bool(result.scalar())

    @staticmethod
    async def claim(db: AsyncSession, item_id: int) -> Optional[TaskQueueItem]:
        """
        CR-02：与 AccountLockService.acquire_locks 共用 accounts 行锁串行锚点，
        防止认领与剧本加锁排空之间出现并发盲区。
        """
        peek_res = await db.execute(
            select(TaskQueueItem.account_id).where(TaskQueueItem.id == item_id)
        )
        account_id_row = peek_res.first()
        if account_id_row is None:
            return None
        account_id = account_id_row[0]

        guard_ids = [account_id] if account_id is not None else []
        async with account_row_serial_guard(guard_ids):
            now = datetime.now(timezone.utc)
            if account_id is not None:
                await db.execute(
                    select(Account.id)
                    .where(Account.id == account_id)
                    .with_for_update()
                )

            result = await db.execute(
                select(TaskQueueItem)
                .where(TaskQueueItem.id == item_id)
                .with_for_update()
            )
            item = result.scalar_one_or_none()
            if not item or item.status not in (
                TaskQueueStatus.PENDING,
                TaskQueueStatus.DELAYED,
            ):
                await db.rollback()
                return None

            available_at = _as_utc(item.available_at)
            if available_at is not None and available_at > now:
                await db.rollback()
                return None

            account_locked = (
                await AccountLockService.is_account_locked(db, item.account_id, now)
                if item.account_id is not None
                else False
            )
            if await TaskQueueService._has_earlier_active_item(
                db, item, now=now, is_locked=account_locked
            ):
                await db.rollback()
                return None

            if (
                account_locked
                and (item.conflict_policy or ConflictPolicy.BLOCK_WHEN_BUSY)
                == ConflictPolicy.BLOCK_WHEN_BUSY
            ):
                await db.rollback()
                return None

            # CR-02：受管队列项在认领前校验版本与来源存活，失效则直接标 CANCELLED 不进入 RUNNING
            if item.managed_task_set_id is not None:
                ok_live, live_reason = await TaskQueueService.validate_managed_queue_item_live(
                    db, item
                )
                if not ok_live:
                    item.status = TaskQueueStatus.CANCELLED
                    item.completed_at = now
                    item.last_error = live_reason[:4000]
                    await db.flush()
                    await TaskQueueService._schedule_next(db, item.account_id)
                    await db.commit()
                    return None

            # R05：等待期间已超过 end_time 或跨出每日活跃窗口快照，收口为 CANCELLED 不进 RUNNING 不熔断
            end_utc = _as_utc(item.end_time)
            if end_utc is not None and now > end_utc:
                item.status = TaskQueueStatus.CANCELLED
                item.completed_at = now
                item.last_error = "等待期间已超过任务结束时间，已自动取消"
                await db.flush()
                await TaskQueueService._schedule_next(db, item.account_id)
                await db.commit()
                return None

            if (
                item.daily_window_start
                and item.daily_window_end
                and not is_within_daily_window(
                    item.daily_window_start, item.daily_window_end, now=now
                )
            ):
                item.status = TaskQueueStatus.CANCELLED
                item.completed_at = now
                item.last_error = (
                    f"等待期间已跨出任务每日活跃窗口（{item.daily_window_start}~{item.daily_window_end}），已自动取消"
                )
                await db.flush()
                await TaskQueueService._schedule_next(db, item.account_id)
                await db.commit()
                return None

            item.status = TaskQueueStatus.RUNNING
            item.attempts += 1
            item.started_at = now
            item.heartbeat_at = now
            item.execution_token = secrets.token_urlsafe(32)
            item.last_error = None
            await db.commit()
            return item

    @staticmethod
    async def touch(
        db: AsyncSession,
        item_id: int,
        execution_token: Optional[str] = None,
    ) -> bool:
        if not execution_token:
            return False
        conditions = [
            TaskQueueItem.id == item_id,
            TaskQueueItem.status == TaskQueueStatus.RUNNING,
            TaskQueueItem.execution_token == execution_token,
        ]
        result = await db.execute(
            update(TaskQueueItem)
            .where(*conditions)
            .values(heartbeat_at=datetime.now(timezone.utc))
        )
        await db.commit()
        return bool(result.rowcount)

    @staticmethod
    async def is_execution_active(
        db: AsyncSession,
        item_id: int,
        execution_token: Optional[str],
    ) -> bool:
        """确认当前 worker 仍持有队列实例，阻止租约恢复后的旧 worker 继续发送。"""
        if not execution_token:
            return False
        result = await db.execute(
            select(TaskQueueItem.id).where(
                TaskQueueItem.id == item_id,
                TaskQueueItem.status == TaskQueueStatus.RUNNING,
                TaskQueueItem.execution_token == execution_token,
            )
        )
        return result.scalar_one_or_none() is not None

    @staticmethod
    async def defer_for_rate_limit(
        db: AsyncSession,
        item_id: int,
        execution_token: Optional[str],
        *,
        delay_seconds: float,
        max_deferrals: int,
        reason: str,
        _locks_already_held: bool = False,
    ) -> tuple[str, int]:
        """
        D05 / CR-02 / CR-C05：首条消息发送前遇群/全局限流时延后重排为 DELAYED，不计失败、不消耗 max_retries；
        按 Account -> TaskSet -> Task -> Queue 统一锁序持锁直至 commit()，杜绝与并发停用产生校验-写回竞态；
        受管任务若版本已失效或停用，直接收口为 CANCELLED 并返回 ("cancelled", current_deferrals)。
        """
        if not execution_token:
            return "limit_reached", 0
        if not _locks_already_held:
            peek = (
                await db.execute(
                    select(
                        TaskQueueItem.account_id,
                        TaskQueueItem.managed_task_set_id,
                        TaskQueueItem.task_id,
                    ).where(TaskQueueItem.id == item_id)
                )
            ).first()
            if peek is None:
                return "cancelled", 0
            async with three_level_serial_guard(
                account_ids=[peek[0]] if peek[0] is not None else [],
                task_set_ids=[peek[1]] if peek[1] is not None else [],
                task_ids=[peek[2]] if peek[2] is not None else [],
            ):
                return await TaskQueueService.defer_for_rate_limit(
                    db,
                    item_id,
                    execution_token,
                    delay_seconds=delay_seconds,
                    max_deferrals=max_deferrals,
                    reason=reason,
                    _locks_already_held=True,
                )

        try:
            peek2 = (
                await db.execute(
                    select(
                        TaskQueueItem.account_id,
                        TaskQueueItem.managed_task_set_id,
                        TaskQueueItem.task_id,
                    ).where(TaskQueueItem.id == item_id)
                )
            ).first()
            if peek2 is None:
                return "cancelled", 0
            await lock_db_rows_in_order(
                db,
                account_ids=[peek2[0]] if peek2[0] is not None else [],
                task_set_ids=[peek2[1]] if peek2[1] is not None else [],
                task_ids=[peek2[2]] if peek2[2] is not None else [],
            )
            result = await db.execute(
                select(TaskQueueItem)
                .where(
                    TaskQueueItem.id == item_id,
                    TaskQueueItem.status == TaskQueueStatus.RUNNING,
                    TaskQueueItem.execution_token == execution_token,
                )
                .with_for_update()
            )
            item = result.scalar_one_or_none()
            if not item:
                return "cancelled", 0

            now = datetime.now(timezone.utc)
            current_deferrals = int(item.rate_limit_deferrals or 0)
            if item.managed_task_set_id is not None:
                ok_live, live_reason = await TaskQueueService.validate_managed_queue_item_live(
                    db, item
                )
                if not ok_live:
                    item.status = TaskQueueStatus.CANCELLED
                    item.completed_at = now
                    item.heartbeat_at = None
                    item.execution_token = None
                    item.last_error = live_reason[:4000]
                    await TaskQueueService._schedule_next(db, item.account_id)
                    await db.commit()
                    return "cancelled", current_deferrals

            if current_deferrals >= max_deferrals:
                return "limit_reached", current_deferrals

            item.rate_limit_deferrals = current_deferrals + 1
            item.status = TaskQueueStatus.DELAYED
            item.available_at = now + timedelta(seconds=max(delay_seconds, 1.0))
            item.started_at = None
            item.heartbeat_at = None
            item.execution_token = None
            item.attempts = max(int(item.attempts or 1) - 1, 0)
            item.last_error = f"限流顺延({item.rate_limit_deferrals}/{max_deferrals}): {reason}"[:4000]
            await db.commit()
            return "deferred", item.rate_limit_deferrals
        except Exception:
            await db.rollback()
            raise

    @staticmethod
    async def increment_rate_limit_deferrals(
        db: AsyncSession,
        item_id: int,
        execution_token: Optional[str],
        *,
        max_deferrals: int,
        _locks_already_held: bool = False,
    ) -> tuple[str, int]:
        """
        D05 / CR-02 / CR-C05：批内第 2+ 条消息中途遇群/全局限流时递增计数；
        严格按 Account -> TaskSet -> Task -> Queue 锁序持锁至 commit()，受管任务失效直接返回 "cancelled"。
        """
        if not execution_token:
            return "limit_reached", 0
        if not _locks_already_held:
            peek = (
                await db.execute(
                    select(
                        TaskQueueItem.account_id,
                        TaskQueueItem.managed_task_set_id,
                        TaskQueueItem.task_id,
                    ).where(TaskQueueItem.id == item_id)
                )
            ).first()
            if peek is None:
                return "cancelled", 0
            async with three_level_serial_guard(
                account_ids=[peek[0]] if peek[0] is not None else [],
                task_set_ids=[peek[1]] if peek[1] is not None else [],
                task_ids=[peek[2]] if peek[2] is not None else [],
            ):
                return await TaskQueueService.increment_rate_limit_deferrals(
                    db,
                    item_id,
                    execution_token,
                    max_deferrals=max_deferrals,
                    _locks_already_held=True,
                )

        try:
            peek2 = (
                await db.execute(
                    select(
                        TaskQueueItem.account_id,
                        TaskQueueItem.managed_task_set_id,
                        TaskQueueItem.task_id,
                    ).where(TaskQueueItem.id == item_id)
                )
            ).first()
            if peek2 is None:
                return "cancelled", 0
            await lock_db_rows_in_order(
                db,
                account_ids=[peek2[0]] if peek2[0] is not None else [],
                task_set_ids=[peek2[1]] if peek2[1] is not None else [],
                task_ids=[peek2[2]] if peek2[2] is not None else [],
            )
            result = await db.execute(
                select(TaskQueueItem)
                .where(
                    TaskQueueItem.id == item_id,
                    TaskQueueItem.status == TaskQueueStatus.RUNNING,
                    TaskQueueItem.execution_token == execution_token,
                )
                .with_for_update()
            )
            item = result.scalar_one_or_none()
            if not item:
                return "cancelled", 0
            current = int(item.rate_limit_deferrals or 0)
            if item.managed_task_set_id is not None:
                ok_live, live_reason = await TaskQueueService.validate_managed_queue_item_live(
                    db, item
                )
                if not ok_live:
                    item.status = TaskQueueStatus.CANCELLED
                    item.completed_at = datetime.now(timezone.utc)
                    item.heartbeat_at = None
                    item.execution_token = None
                    item.last_error = live_reason[:4000]
                    await TaskQueueService._schedule_next(db, item.account_id)
                    await db.commit()
                    return "cancelled", current
            if current >= max_deferrals:
                return "limit_reached", current
            item.rate_limit_deferrals = current + 1
            await db.commit()
            return "deferred", item.rate_limit_deferrals
        except Exception:
            await db.rollback()
            raise

    @staticmethod
    async def recover_stale_running(
        db: AsyncSession,
        lease_seconds: int,
    ) -> int:
        """终止结果未知的执行实例，避免 Telegram 已发送后重启造成重复消息。"""
        cutoff = datetime.now(timezone.utc) - timedelta(seconds=lease_seconds)
        result = await db.execute(
            select(TaskQueueItem)
            .where(
                TaskQueueItem.status == TaskQueueStatus.RUNNING,
                or_(
                    TaskQueueItem.heartbeat_at.is_(None),
                    TaskQueueItem.heartbeat_at < cutoff,
                ),
            )
            .with_for_update()
        )
        stale_items = list(result.scalars().all())
        account_ids = set()
        for item in stale_items:
            item.status = TaskQueueStatus.FAILED
            item.completed_at = datetime.now(timezone.utc)
            item.heartbeat_at = None
            item.execution_token = None
            item.last_error = "执行进程中断，发送结果未知，为避免重复发送已停止自动重试"
            if item.account_id is not None:
                account_ids.add(item.account_id)
        for account_id in account_ids:
            await TaskQueueService._schedule_next(db, account_id)
        await db.commit()
        return len(stale_items)

    @staticmethod
    async def requeue_running(
        db: AsyncSession,
        item_id: int,
        execution_token: Optional[str] = None,
        *,
        _locks_already_held: bool = False,
    ) -> None:
        """
        应用优雅退出时立即释放执行实例；按 Account -> TaskSet -> Task -> Queue 锁序持锁至 commit()，
        若受管来源已失效或版本不符则标 CANCELLED 不复排（CR-02 / CR-C05）。
        """
        if not execution_token:
            return
        if not _locks_already_held:
            peek = (
                await db.execute(
                    select(
                        TaskQueueItem.account_id,
                        TaskQueueItem.managed_task_set_id,
                        TaskQueueItem.task_id,
                    ).where(TaskQueueItem.id == item_id)
                )
            ).first()
            if peek is None:
                return
            async with three_level_serial_guard(
                account_ids=[peek[0]] if peek[0] is not None else [],
                task_set_ids=[peek[1]] if peek[1] is not None else [],
                task_ids=[peek[2]] if peek[2] is not None else [],
            ):
                await TaskQueueService.requeue_running(
                    db,
                    item_id,
                    execution_token,
                    _locks_already_held=True,
                )
                return

        try:
            peek2 = (
                await db.execute(
                    select(
                        TaskQueueItem.account_id,
                        TaskQueueItem.managed_task_set_id,
                        TaskQueueItem.task_id,
                    ).where(TaskQueueItem.id == item_id)
                )
            ).first()
            if peek2 is None:
                return
            await lock_db_rows_in_order(
                db,
                account_ids=[peek2[0]] if peek2[0] is not None else [],
                task_set_ids=[peek2[1]] if peek2[1] is not None else [],
                task_ids=[peek2[2]] if peek2[2] is not None else [],
            )
            result = await db.execute(
                select(TaskQueueItem)
                .where(
                    TaskQueueItem.id == item_id,
                    TaskQueueItem.status == TaskQueueStatus.RUNNING,
                    TaskQueueItem.execution_token == execution_token,
                )
                .with_for_update()
            )
            item = result.scalar_one_or_none()
            if not item:
                return
            now = datetime.now(timezone.utc)
            if item.managed_task_set_id is not None:
                ok_live, live_reason = await TaskQueueService.validate_managed_queue_item_live(
                    db, item
                )
                if not ok_live:
                    item.status = TaskQueueStatus.CANCELLED
                    item.completed_at = now
                    item.heartbeat_at = None
                    item.execution_token = None
                    item.last_error = live_reason[:4000]
                    await TaskQueueService._schedule_next(db, item.account_id)
                    await db.commit()
                    return

            item.status = TaskQueueStatus.PENDING
            item.available_at = now
            item.started_at = None
            item.heartbeat_at = None
            item.execution_token = None
            item.last_error = "执行进程正常退出，队列任务已重新排队"
            await db.commit()
        except Exception:
            await db.rollback()
            raise

    @staticmethod
    async def cancel_running(
        db: AsyncSession,
        item_id: int,
        reason: str,
        execution_token: Optional[str] = None,
    ) -> bool:
        """CR-01：运行中因受管任务停用/变更/末端校验中止时，收口为 CANCELLED 且推进同账号下一项。"""
        if not execution_token:
            return False
        result = await db.execute(
            select(TaskQueueItem)
            .where(
                TaskQueueItem.id == item_id,
                TaskQueueItem.status == TaskQueueStatus.RUNNING,
                TaskQueueItem.execution_token == execution_token,
            )
            .with_for_update()
        )
        item = result.scalar_one_or_none()
        if not item:
            return False
        item.status = TaskQueueStatus.CANCELLED
        item.completed_at = datetime.now(timezone.utc)
        item.heartbeat_at = None
        item.execution_token = None
        item.last_error = (reason or "任务已取消")[:4000]
        await TaskQueueService._schedule_next(db, item.account_id)
        await db.commit()
        return True

    @staticmethod
    async def _get_delay(db: AsyncSession) -> float:
        settings = await SystemSettingService.get_telegram_task_queue_settings(db)
        return random.uniform(settings.queue_delay_min, settings.queue_delay_max)

    @staticmethod
    async def _pick_schedule_next_target_ids(
        db: AsyncSession,
        account_id: int,
        now: datetime,
    ) -> list[int]:
        is_locked = await AccountLockService.is_account_locked(db, account_id, now)
        if not is_locked:
            first_id = (
                await db.execute(
                    select(TaskQueueItem.id)
                    .where(
                        TaskQueueItem.account_id == account_id,
                        TaskQueueItem.status.in_(
                            (TaskQueueStatus.PENDING, TaskQueueStatus.DELAYED)
                        ),
                    )
                    .order_by(TaskQueueItem.id.asc())
                    .limit(1)
                )
            ).scalar_one_or_none()
            return [int(first_id)] if first_id is not None else []

        ign_id = (
            await db.execute(
                select(TaskQueueItem.id)
                .where(
                    TaskQueueItem.account_id == account_id,
                    TaskQueueItem.status.in_(
                        (TaskQueueStatus.PENDING, TaskQueueStatus.DELAYED)
                    ),
                    TaskQueueItem.conflict_policy != ConflictPolicy.BLOCK_WHEN_BUSY,
                )
                .order_by(TaskQueueItem.id.asc())
                .limit(1)
            )
        ).scalar_one_or_none()
        blk_id = (
            await db.execute(
                select(TaskQueueItem.id)
                .where(
                    TaskQueueItem.account_id == account_id,
                    TaskQueueItem.status.in_(
                        (TaskQueueStatus.PENDING, TaskQueueStatus.DELAYED)
                    ),
                    TaskQueueItem.conflict_policy == ConflictPolicy.BLOCK_WHEN_BUSY,
                )
                .order_by(TaskQueueItem.id.asc())
                .limit(1)
            )
        ).scalar_one_or_none()
        return sorted({int(tid) for tid in (ign_id, blk_id) if tid is not None})

    @staticmethod
    async def _schedule_next(db: AsyncSession, account_id: Optional[int]) -> None:
        """
        CR-04 / CR-01 / CR-C01：推进同账号下一队列项时，严格保留原始错峰与限流顺延下界
        available_at = max(existing_available_at, now + queue_delay)。
        账号持锁时同时对「最小 ID 可执行 ignore_busy 项」与「最小 ID 等待中 block_when_busy 项」
        施加错峰下界；锁行时强制重验 account_id 与待执行状态并刷新实体（populate_existing），
        若候选期间被并发取消/认领/清理，绝不复活终态项，而是重选真正队首。
        """
        if account_id is None:
            return

        locked_items: list[TaskQueueItem] = []
        now = datetime.now(timezone.utc)
        for _ in range(5):
            now = datetime.now(timezone.utc)
            target_ids = await TaskQueueService._pick_schedule_next_target_ids(
                db, account_id, now
            )
            if not target_ids:
                return

            result = await db.execute(
                select(TaskQueueItem)
                .where(
                    TaskQueueItem.id.in_(target_ids),
                    TaskQueueItem.account_id == account_id,
                    TaskQueueItem.status.in_(
                        (TaskQueueStatus.PENDING, TaskQueueStatus.DELAYED)
                    ),
                )
                .execution_options(populate_existing=True)
                .order_by(TaskQueueItem.id.asc())
                .with_for_update()
            )
            locked_items = list(result.scalars().all())
            locked_id_set = {int(item.id) for item in locked_items}
            if locked_id_set == set(target_ids):
                break

        valid_items = [
            item
            for item in locked_items
            if item.account_id == account_id
            and item.status in (TaskQueueStatus.PENDING, TaskQueueStatus.DELAYED)
        ]
        if not valid_items:
            return
        delay = await TaskQueueService._get_delay(db)
        min_allowed = now + timedelta(seconds=delay)
        for next_item in valid_items:
            existing = _as_utc(next_item.available_at)
            effective_available_at = (
                max(existing, min_allowed) if existing is not None else min_allowed
            )
            next_item.available_at = effective_available_at
            next_item.status = (
                TaskQueueStatus.DELAYED
                if effective_available_at > now
                else TaskQueueStatus.PENDING
            )

    @staticmethod
    async def complete(
        db: AsyncSession,
        item_id: int,
        execution_token: Optional[str] = None,
    ) -> None:
        if not execution_token:
            return
        result = await db.execute(
            select(TaskQueueItem)
            .where(
                TaskQueueItem.id == item_id,
                TaskQueueItem.status == TaskQueueStatus.RUNNING,
                TaskQueueItem.execution_token == execution_token,
            )
            .with_for_update()
        )
        item = result.scalar_one_or_none()
        if not item:
            return
        item.status = TaskQueueStatus.COMPLETED
        item.completed_at = datetime.now(timezone.utc)
        item.heartbeat_at = None
        item.execution_token = None
        await TaskQueueService._schedule_next(db, item.account_id)
        await db.commit()

    @staticmethod
    async def fail(
        db: AsyncSession,
        item_id: int,
        error: str,
        execution_token: Optional[str] = None,
    ) -> None:
        if not execution_token:
            return
        result = await db.execute(
            select(TaskQueueItem)
            .where(
                TaskQueueItem.id == item_id,
                TaskQueueItem.status == TaskQueueStatus.RUNNING,
                TaskQueueItem.execution_token == execution_token,
            )
            .with_for_update()
        )
        item = result.scalar_one_or_none()
        if not item:
            return
        item.last_error = error[:4000]
        item.heartbeat_at = None
        item.execution_token = None
        if item.attempts < item.max_attempts:
            delay = await TaskQueueService._get_delay(db)
            now = datetime.now(timezone.utc)
            item.status = TaskQueueStatus.DELAYED if delay > 0 else TaskQueueStatus.PENDING
            item.available_at = now + timedelta(seconds=delay)
        else:
            item.status = TaskQueueStatus.FAILED
            item.completed_at = datetime.now(timezone.utc)
            await TaskQueueService._schedule_next(db, item.account_id)
        await db.commit()

    @staticmethod
    async def cancel_pending_for_task(
        db: AsyncSession,
        task_id: int,
        reason: Optional[str] = None,
    ) -> None:
        values: dict[str, Any] = {
            "status": TaskQueueStatus.CANCELLED,
            "completed_at": datetime.now(timezone.utc),
        }
        if reason is not None:
            values["last_error"] = reason[:4000]
        await db.execute(
            update(TaskQueueItem)
            .where(
                TaskQueueItem.task_id == task_id,
                TaskQueueItem.status.in_(
                    (TaskQueueStatus.PENDING, TaskQueueStatus.DELAYED)
                ),
            )
            .values(**values)
        )
        await db.flush()

    @staticmethod
    async def cancel_pending_for_tasks(
        db: AsyncSession,
        task_ids: list[int],
        reason: Optional[str] = None,
    ) -> int:
        unique_ids = sorted({int(tid) for tid in task_ids if tid is not None})
        if not unique_ids:
            return 0
        values: dict[str, Any] = {
            "status": TaskQueueStatus.CANCELLED,
            "completed_at": datetime.now(timezone.utc),
        }
        if reason is not None:
            values["last_error"] = reason[:4000]
        res = await db.execute(
            update(TaskQueueItem)
            .where(
                TaskQueueItem.task_id.in_(unique_ids),
                TaskQueueItem.status.in_(
                    (TaskQueueStatus.PENDING, TaskQueueStatus.DELAYED)
                ),
            )
            .values(**values)
        )
        await db.flush()
        return int(res.rowcount or 0)

    @staticmethod
    async def cancel_pending_conflict_for_accounts(
        db: AsyncSession,
        account_ids: list[int],
        reason: str = "协同剧本独占加锁取消冲突待执行任务",
        *,
        item_ids: Optional[Iterable[int]] = None,
    ) -> int:
        sorted_account_ids = sorted({int(aid) for aid in account_ids if aid is not None})
        if not sorted_account_ids:
            return 0
        target_item_ids: Optional[list[int]] = None
        if item_ids is not None:
            target_item_ids = sorted({int(iid) for iid in item_ids if iid is not None})
            if not target_item_ids:
                return 0
        async with account_row_serial_guard(sorted_account_ids):
            await lock_db_rows_in_order(db, account_ids=sorted_account_ids)
            conditions = [
                TaskQueueItem.account_id.in_(sorted_account_ids),
                TaskQueueItem.conflict_policy == ConflictPolicy.BLOCK_WHEN_BUSY,
                TaskQueueItem.status.in_(
                    (TaskQueueStatus.PENDING, TaskQueueStatus.DELAYED)
                ),
            ]
            if target_item_ids is not None:
                conditions.append(TaskQueueItem.id.in_(target_item_ids))
            res = await db.execute(
                update(TaskQueueItem)
                .where(*conditions)
                .values(
                    status=TaskQueueStatus.CANCELLED,
                    completed_at=datetime.now(timezone.utc),
                    last_error=reason[:4000],
                )
            )
            await db.commit()
            return int(res.rowcount or 0)

    @staticmethod
    async def cancel_item(
        db: AsyncSession,
        item_id: int,
        owner_user_id: int,
    ) -> tuple[bool, str, Optional[TaskQueueItem]]:
        """手动取消单条尚未执行的队列记录（仅 pending / delayed 可取消）。"""
        result = await db.execute(
            select(TaskQueueItem)
            .options(
                selectinload(TaskQueueItem.task),
                selectinload(TaskQueueItem.account),
                selectinload(TaskQueueItem.group),
            )
            .where(
                TaskQueueItem.id == item_id,
                TaskQueueItem.owner_user_id == owner_user_id,
            )
            .with_for_update()
        )
        item = result.scalar_one_or_none()
        if not item:
            return False, "队列记录不存在", None
        if item.status not in (TaskQueueStatus.PENDING, TaskQueueStatus.DELAYED):
            return False, "仅待执行或延迟等待状态的记录允许取消", item

        item.status = TaskQueueStatus.CANCELLED
        item.completed_at = datetime.now(timezone.utc)
        item.last_error = "管理员手动取消"
        await db.flush()
        return True, "队列任务已取消", item

    @staticmethod
    async def retry_item(
        db: AsyncSession,
        item_id: int,
        owner_user_id: int,
        *,
        _locks_already_held: bool = False,
    ) -> tuple[bool, str, Optional[TaskQueueItem]]:
        """
        基于失败或已取消的队列快照新建待执行记录，保留原记录用于审计。
        CR-01/CR-02/CR-04：受管快照强制三层锁序并校验来源存活与版本一致；复制 managed_task_set_id/managed_version。
        """
        if not _locks_already_held:
            peek = (
                await db.execute(
                    select(
                        TaskQueueItem.account_id,
                        TaskQueueItem.managed_task_set_id,
                        TaskQueueItem.task_id,
                    ).where(
                        TaskQueueItem.id == item_id,
                        TaskQueueItem.owner_user_id == owner_user_id,
                    )
                )
            ).first()
            if peek is None:
                return False, "队列记录不存在", None
            async with three_level_serial_guard(
                account_ids=[peek[0]] if peek[0] is not None else [],
                task_set_ids=[peek[1]] if peek[1] is not None else [],
                task_ids=[peek[2]] if peek[2] is not None else [],
            ):
                return await TaskQueueService.retry_item(
                    db, item_id, owner_user_id, _locks_already_held=True
                )

        try:
            peek2 = (
                await db.execute(
                    select(
                        TaskQueueItem.account_id,
                        TaskQueueItem.managed_task_set_id,
                        TaskQueueItem.task_id,
                    ).where(
                        TaskQueueItem.id == item_id,
                        TaskQueueItem.owner_user_id == owner_user_id,
                    )
                )
            ).first()
            if peek2 is None:
                return False, "队列记录不存在", None

            await lock_db_rows_in_order(
                db,
                account_ids=[peek2[0]] if peek2[0] is not None else [],
                task_set_ids=[peek2[1]] if peek2[1] is not None else [],
                task_ids=[peek2[2]] if peek2[2] is not None else [],
            )

            result = await db.execute(
                select(TaskQueueItem)
                .where(
                    TaskQueueItem.id == item_id,
                    TaskQueueItem.owner_user_id == owner_user_id,
                )
                .with_for_update()
            )
            source = result.scalar_one_or_none()
            if not source:
                return False, "队列记录不存在", None

            if source.status not in (TaskQueueStatus.FAILED, TaskQueueStatus.CANCELLED):
                return False, "仅失败或已取消状态的记录支持重试", source

            now = datetime.now(timezone.utc)
            if source.account_id is not None:
                account = await db.get(Account, source.account_id)
                if not account or not account.is_active:
                    return False, "关联账号不存在或已停用，请先确认并重新启用账号后再试", source

            task_row = await db.get(Task, source.task_id) if source.task_id is not None else None
            if source.managed_task_set_id is not None:
                ok_live, live_reason = await TaskQueueService.validate_managed_queue_item_live(
                    db, source, allow_completed_same_version=False
                )
                if not ok_live:
                    return False, f"受管任务不可重试：{live_reason}", source
                if task_row is not None and is_date_task_expired(task_row, now=now):
                    if task_row.status != TaskStatus.FAILED:
                        task_row.status = TaskStatus.COMPLETED
                    task_row.is_active = False
                    await db.commit()
                    return False, "受管任务不可重试：一次性定时任务已过期", source

            # R02 / CR-03：允许持剧本锁时重试入队等待；开启去重时统一检查完整 ACTIVE_STATUSES（含 RUNNING）
            effective_conflict_policy = (
                source.conflict_policy
                or (task_row.conflict_policy if task_row is not None else None)
                or ConflictPolicy.BLOCK_WHEN_BUSY
            )

            if source.task_id is not None and source.account_id is not None:
                should_dedup = (
                    True
                    if source.managed_task_set_id is not None
                    else bool(task_row.skip_duplicate_enqueue)
                    if task_row is not None
                    else True
                )
                if should_dedup:
                    dup_res = await db.execute(
                        select(TaskQueueItem.id)
                        .where(
                            TaskQueueItem.task_id == source.task_id,
                            TaskQueueItem.account_id == source.account_id,
                            TaskQueueItem.status.in_(TaskQueueService.ACTIVE_STATUSES),
                        )
                        .limit(1)
                    )
                    if dup_res.scalar_one_or_none() is not None:
                        return False, "该任务已存在待执行或执行中的队列记录，去重跳过重复重试", source

            # R06：单账号待执行队列上限检查（0 表示不限制）
            if source.account_id is not None:
                max_pending_per_account = await TaskQueueService._get_max_pending_per_account(db)
                if max_pending_per_account > 0:
                    pending_cnt = int(
                        (
                            await db.execute(
                                select(func.count(TaskQueueItem.id)).where(
                                    TaskQueueItem.account_id == source.account_id,
                                    TaskQueueItem.status.in_(
                                        (TaskQueueStatus.PENDING, TaskQueueStatus.DELAYED)
                                    ),
                                )
                            )
                        ).scalar()
                        or 0
                    )
                    if pending_cnt >= max_pending_per_account:
                        return (
                            False,
                            f"账号待执行队列已达上限（{max_pending_per_account} 条），暂不可重试",
                            source,
                        )

            is_waiting_playbook = (
                effective_conflict_policy == ConflictPolicy.BLOCK_WHEN_BUSY
                and source.account_id is not None
                and await AccountLockService.is_account_locked(db, source.account_id, now)
            )

            new_item = TaskQueueItem(
                task_id=source.task_id,
                managed_task_set_id=source.managed_task_set_id,
                managed_version=source.managed_version,
                owner_user_id=source.owner_user_id,
                account_id=source.account_id,
                group_id=source.group_id,
                status=TaskQueueStatus.PENDING,
                available_at=now,
                message_content=source.message_content,
                messages_json=source.messages_json,
                random_delay_min=source.random_delay_min,
                random_delay_max=source.random_delay_max,
                max_retries=source.max_retries,
                conflict_policy=effective_conflict_policy,
                rate_limit_deferrals=0,
                capture_reply=bool(source.capture_reply),
                bot_identifier=source.bot_identifier,
                pause_keywords=source.pause_keywords,
                normalize_dot_prefix=bool(source.normalize_dot_prefix),
                end_time=source.end_time,
                daily_window_start=None,
                daily_window_end=None,
                max_attempts=1,
            )
            db.add(new_item)
            await db.flush()
            new_id = new_item.id
            await db.commit()
            loaded = await db.execute(
                select(TaskQueueItem)
                .options(
                    selectinload(TaskQueueItem.task),
                    selectinload(TaskQueueItem.account),
                    selectinload(TaskQueueItem.group),
                )
                .where(TaskQueueItem.id == new_id)
            )
            return (
                True,
                (
                    "账号正在执行协同剧本，已重新加入队列，将在剧本结束后自动发送"
                    if is_waiting_playbook
                    else "已重新加入任务队列"
                ),
                loaded.scalar_one(),
            )
        except Exception:
            await db.rollback()
            raise

    @staticmethod
    async def get_all(
        db: AsyncSession,
        owner_user_id: int,
        skip: int = 0,
        limit: int = 50,
        status: Optional[str] = None,
        account_id: Optional[int] = None,
        task_id: Optional[int] = None,
    ) -> list[TaskQueueItem]:
        stmt = (
            select(TaskQueueItem)
            .options(
                selectinload(TaskQueueItem.task),
                selectinload(TaskQueueItem.account),
                selectinload(TaskQueueItem.group),
            )
            .where(TaskQueueItem.owner_user_id == owner_user_id)
        )
        if status:
            stmt = stmt.where(TaskQueueItem.status == status)
        if account_id is not None:
            stmt = stmt.where(TaskQueueItem.account_id == account_id)
        if task_id is not None:
            stmt = stmt.where(TaskQueueItem.task_id == task_id)
        stmt = stmt.order_by(TaskQueueItem.id.desc()).offset(skip).limit(limit)
        result = await db.execute(stmt)
        return list(result.scalars().all())

    @staticmethod
    async def count(
        db: AsyncSession,
        owner_user_id: int,
        status: Optional[str] = None,
        account_id: Optional[int] = None,
        task_id: Optional[int] = None,
    ) -> int:
        stmt = select(func.count(TaskQueueItem.id)).where(
            TaskQueueItem.owner_user_id == owner_user_id
        )
        if status:
            stmt = stmt.where(TaskQueueItem.status == status)
        if account_id is not None:
            stmt = stmt.where(TaskQueueItem.account_id == account_id)
        if task_id is not None:
            stmt = stmt.where(TaskQueueItem.task_id == task_id)
        result = await db.execute(stmt)
        return result.scalar() or 0
