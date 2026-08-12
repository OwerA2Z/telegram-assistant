import json
import random
import secrets
from datetime import datetime, timedelta, timezone
from typing import Optional

from sqlalchemy import exists, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from app.models.task import Task
from app.models.task_queue_item import TaskQueueItem, TaskQueueStatus
from app.services.system_setting_service import SystemSettingService


class TaskQueueService:
    ACTIVE_STATUSES = (
        TaskQueueStatus.PENDING,
        TaskQueueStatus.DELAYED,
        TaskQueueStatus.RUNNING,
    )

    @staticmethod
    async def enqueue(db: AsyncSession, task: Task) -> TaskQueueItem:
        now = datetime.now(timezone.utc)
        # 显式加载消息关系，确保入队快照不依赖异步懒加载。
        result = await db.execute(
            select(Task)
            .options(selectinload(Task.messages))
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
            end_time=snapshot.end_time,
            # 任务的 max_retries 只用于单条消息发送，避免多消息任务部分成功后整批重发。
            max_attempts=1,
        )
        db.add(item)
        await db.flush()
        return item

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
    async def find_candidates(
        db: AsyncSession,
        limit: int = 100,
    ) -> list[TaskQueueItem]:
        now = datetime.now(timezone.utc)
        result = await db.execute(
            select(TaskQueueItem)
            .where(
                TaskQueueItem.status.in_(
                    (TaskQueueStatus.PENDING, TaskQueueStatus.DELAYED)
                ),
                TaskQueueItem.available_at <= now,
            )
            .order_by(TaskQueueItem.id)
            .limit(limit)
        )
        candidates = []
        for item in result.scalars().all():
            if await TaskQueueService._has_earlier_active_item(db, item):
                continue
            candidates.append(item)
        return candidates

    @staticmethod
    async def find_candidate(db: AsyncSession) -> Optional[TaskQueueItem]:
        """兼容单条领取场景，worker 批量扫描使用 find_candidates。"""
        # 不能只查一行：首条可能被同账号前序任务挡住，后面的其他账号任务仍应继续消费。
        candidates = await TaskQueueService.find_candidates(db, limit=100)
        return candidates[0] if candidates else None

    @staticmethod
    async def _has_earlier_active_item(
        db: AsyncSession,
        item: TaskQueueItem,
    ) -> bool:
        if item.account_id is None:
            return False
        result = await db.execute(
            select(
                exists().where(
                    TaskQueueItem.account_id == item.account_id,
                    TaskQueueItem.id < item.id,
                    TaskQueueItem.status.in_(TaskQueueService.ACTIVE_STATUSES),
                )
            )
        )
        return bool(result.scalar())

    @staticmethod
    async def claim(db: AsyncSession, item_id: int) -> Optional[TaskQueueItem]:
        now = datetime.now(timezone.utc)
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
            return None
        if item.available_at > now or await TaskQueueService._has_earlier_active_item(db, item):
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
        ]
        if execution_token is not None:
            conditions.append(TaskQueueItem.execution_token == execution_token)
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
    ) -> None:
        """应用优雅退出时立即释放执行实例，异常崩溃仍由租约恢复兜底。"""
        if not execution_token:
            return
        conditions = [
            TaskQueueItem.id == item_id,
            TaskQueueItem.status == TaskQueueStatus.RUNNING,
        ]
        if execution_token is not None:
            conditions.append(TaskQueueItem.execution_token == execution_token)
        await db.execute(
            update(TaskQueueItem)
            .where(*conditions)
            .values(
                status=TaskQueueStatus.PENDING,
                available_at=datetime.now(timezone.utc),
                started_at=None,
                heartbeat_at=None,
                execution_token=None,
                last_error="执行进程正常退出，队列任务已重新排队",
            )
        )
        await db.commit()

    @staticmethod
    async def _get_delay(db: AsyncSession) -> float:
        settings = await SystemSettingService.get_telegram_task_queue_settings(db)
        return random.uniform(settings.queue_delay_min, settings.queue_delay_max)

    @staticmethod
    async def _schedule_next(db: AsyncSession, account_id: Optional[int]) -> None:
        if account_id is None:
            return
        result = await db.execute(
            select(TaskQueueItem)
            .where(
                TaskQueueItem.account_id == account_id,
                TaskQueueItem.status.in_(
                    (TaskQueueStatus.PENDING, TaskQueueStatus.DELAYED)
                ),
            )
            .order_by(TaskQueueItem.id)
            .limit(1)
            .with_for_update()
        )
        next_item = result.scalar_one_or_none()
        if not next_item:
            return
        delay = await TaskQueueService._get_delay(db)
        next_item.available_at = datetime.now(timezone.utc) + timedelta(seconds=delay)
        next_item.status = (
            TaskQueueStatus.DELAYED if delay > 0 else TaskQueueStatus.PENDING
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
                *(
                    [TaskQueueItem.execution_token == execution_token]
                    if execution_token is not None
                    else []
                ),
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
                *(
                    [TaskQueueItem.execution_token == execution_token]
                    if execution_token is not None
                    else []
                ),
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
            item.status = TaskQueueStatus.DELAYED if delay > 0 else TaskQueueStatus.PENDING
            item.available_at = datetime.now(timezone.utc) + timedelta(seconds=delay)
        else:
            item.status = TaskQueueStatus.FAILED
            item.completed_at = datetime.now(timezone.utc)
            await TaskQueueService._schedule_next(db, item.account_id)
        await db.commit()

    @staticmethod
    async def cancel_pending_for_task(db: AsyncSession, task_id: int) -> None:
        await db.execute(
            update(TaskQueueItem)
            .where(
                TaskQueueItem.task_id == task_id,
                TaskQueueItem.status.in_(
                    (TaskQueueStatus.PENDING, TaskQueueStatus.DELAYED)
                ),
            )
            .values(
                status=TaskQueueStatus.CANCELLED,
                completed_at=datetime.now(timezone.utc),
            )
        )
        await db.flush()

    @staticmethod
    async def get_all(
        db: AsyncSession,
        owner_user_id: int,
        skip: int = 0,
        limit: int = 50,
        status: Optional[str] = None,
    ) -> list[TaskQueueItem]:
        stmt = (
            select(TaskQueueItem)
            .options(selectinload(TaskQueueItem.task))
            .where(TaskQueueItem.owner_user_id == owner_user_id)
        )
        if status:
            stmt = stmt.where(TaskQueueItem.status == status)
        stmt = stmt.order_by(TaskQueueItem.id.desc()).offset(skip).limit(limit)
        result = await db.execute(stmt)
        return list(result.scalars().all())

    @staticmethod
    async def count(
        db: AsyncSession,
        owner_user_id: int,
        status: Optional[str] = None,
    ) -> int:
        stmt = select(func.count(TaskQueueItem.id)).where(
            TaskQueueItem.owner_user_id == owner_user_id
        )
        if status:
            stmt = stmt.where(TaskQueueItem.status == status)
        result = await db.execute(stmt)
        return result.scalar() or 0
