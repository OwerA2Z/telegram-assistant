import random
from datetime import datetime, timedelta, timezone
from typing import Optional

from sqlalchemy import exists, or_, select, update, func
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
        item = TaskQueueItem(
            task_id=task.id,
            owner_user_id=task.owner_user_id,
            account_id=task.account_id,
            group_id=task.group_id,
            status=TaskQueueStatus.PENDING,
            available_at=now,
            # 任务的 max_retries 只用于单条消息发送，避免多消息任务部分成功后整批重发。
            max_attempts=1,
        )
        db.add(item)
        await db.flush()
        return item

    @staticmethod
    async def find_candidate(db: AsyncSession) -> Optional[TaskQueueItem]:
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
            .limit(100)
        )
        for item in result.scalars().all():
            if await TaskQueueService._has_earlier_active_item(db, item):
                continue
            return item
        return None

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
        item.last_error = None
        await db.commit()
        return item

    @staticmethod
    async def touch(db: AsyncSession, item_id: int) -> None:
        await db.execute(
            update(TaskQueueItem)
            .where(TaskQueueItem.id == item_id, TaskQueueItem.status == TaskQueueStatus.RUNNING)
            .values(heartbeat_at=datetime.now(timezone.utc))
        )
        await db.commit()

    @staticmethod
    async def recover_stale_running(
        db: AsyncSession,
        lease_seconds: int,
    ) -> int:
        cutoff = datetime.now(timezone.utc) - timedelta(seconds=lease_seconds)
        result = await db.execute(
            update(TaskQueueItem)
            .where(
                TaskQueueItem.status == TaskQueueStatus.RUNNING,
                or_(
                    TaskQueueItem.heartbeat_at.is_(None),
                    TaskQueueItem.heartbeat_at < cutoff,
                ),
            )
            .values(
                status=TaskQueueStatus.PENDING,
                available_at=datetime.now(timezone.utc),
                started_at=None,
                heartbeat_at=None,
                last_error="执行进程中断，队列任务已自动恢复",
            )
        )
        await db.commit()
        return result.rowcount or 0

    @staticmethod
    async def requeue_running(db: AsyncSession, item_id: int) -> None:
        """应用优雅退出时立即释放执行实例，异常崩溃仍由租约恢复兜底。"""
        await db.execute(
            update(TaskQueueItem)
            .where(
                TaskQueueItem.id == item_id,
                TaskQueueItem.status == TaskQueueStatus.RUNNING,
            )
            .values(
                status=TaskQueueStatus.PENDING,
                available_at=datetime.now(timezone.utc),
                started_at=None,
                heartbeat_at=None,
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
    async def complete(db: AsyncSession, item_id: int) -> None:
        result = await db.execute(
            select(TaskQueueItem).where(TaskQueueItem.id == item_id).with_for_update()
        )
        item = result.scalar_one_or_none()
        if not item:
            return
        item.status = TaskQueueStatus.COMPLETED
        item.completed_at = datetime.now(timezone.utc)
        item.heartbeat_at = None
        await TaskQueueService._schedule_next(db, item.account_id)
        await db.commit()

    @staticmethod
    async def fail(db: AsyncSession, item_id: int, error: str) -> None:
        result = await db.execute(
            select(TaskQueueItem).where(TaskQueueItem.id == item_id).with_for_update()
        )
        item = result.scalar_one_or_none()
        if not item:
            return
        item.last_error = error[:4000]
        item.heartbeat_at = None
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
