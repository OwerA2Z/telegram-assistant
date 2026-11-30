from typing import Optional

from loguru import logger
from sqlalchemy import select, func
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from app.models.task import Task, TaskStatus
from app.models.task_message import TaskMessage
from app.workers.scheduler import (
    add_task_job,
    get_task_next_send_window,
    pause_task_job,
    remove_task_job,
    resume_task_job,
)
from app.services.task_queue_service import TaskQueueService


class TaskService:
    @staticmethod
    def _message_item_to_dict(item) -> dict:
        # 兼容前端提交后的普通 dict，以及 FastAPI/Pydantic 解析后的模型对象。
        if hasattr(item, "model_dump"):
            return item.model_dump()
        if isinstance(item, dict):
            return item
        return {}

    @staticmethod
    def normalize_messages(messages: Optional[list], fallback_message: str = "") -> list[dict]:
        if messages:
            normalized = []
            for item in messages:
                raw_item = TaskService._message_item_to_dict(item)
                content = str(raw_item.get("content", "")).strip()
                if not content:
                    continue
                delay_min = float(raw_item.get("delay_after_min", 0) or 0)
                delay_max = float(raw_item.get("delay_after_max", 0) or 0)
                if delay_max < delay_min:
                    delay_max = delay_min
                normalized.append(
                    {
                        "content": content,
                        "delay_after_min": delay_min,
                        "delay_after_max": delay_max,
                    }
                )
            return normalized
        if fallback_message.strip():
            return [{"content": fallback_message.strip(), "delay_after_min": 0.0, "delay_after_max": 0.0}]
        return []

    @staticmethod
    def build_task_out(task: Task):
        from app.schemas.task import TaskMessageOut, TaskOut

        base_time, window_start, window_end = get_task_next_send_window(task)
        message_rows = (
            [
                TaskMessageOut(
                    id=item.id,
                    sort_order=item.sort_order,
                    content=item.content,
                    delay_after_min=item.delay_after_min,
                    delay_after_max=item.delay_after_max,
                )
                for item in sorted(task.messages, key=lambda row: row.sort_order)
            ]
            if getattr(task, "messages", None)
            else [
                TaskMessageOut(
                    sort_order=0,
                    content=task.message_content,
                    delay_after_min=0,
                    delay_after_max=0,
                )
            ]
            if task.message_content
            else []
        )

        return TaskOut(
            id=task.id,
            name=task.name,
            trigger_type=task.trigger_type,
            trigger_config=task.trigger_config,
            message_content=task.message_content,
            account_id=task.account_id,
            group_id=task.group_id,
            send_strategy=task.send_strategy,
            random_delay_min=task.random_delay_min,
            random_delay_max=task.random_delay_max,
            status=task.status,
            is_active=task.is_active,
            start_time=task.start_time,
            end_time=task.end_time,
            last_run_at=task.last_run_at,
            next_run_at=base_time,
            next_send_window_start=window_start,
            next_send_window_end=window_end,
            max_retries=task.max_retries,
            retry_count=task.retry_count,
            message_count=len(message_rows),
            messages=message_rows,
            created_at=task.created_at,
            updated_at=task.updated_at,
        )

    @staticmethod
    async def create(db: AsyncSession, **kwargs) -> Task:
        raw_messages = kwargs.pop("messages", [])
        normalized_messages = TaskService.normalize_messages(
            raw_messages, kwargs.get("message_content", "")
        )
        # 保持旧字段与新结构同步，便于兼容历史接口和旧数据展示。
        kwargs["message_content"] = normalized_messages[0]["content"] if normalized_messages else ""
        task = Task(**kwargs)
        # 新建任务时直接初始化关系集合，避免 flush 后 append 触发异步懒加载。
        task.messages = [
            TaskMessage(
                sort_order=index,
                content=item["content"],
                delay_after_min=item["delay_after_min"],
                delay_after_max=item["delay_after_max"],
            )
            for index, item in enumerate(normalized_messages)
        ]
        db.add(task)
        await db.flush()

        if task.is_active and task.status == TaskStatus.ACTIVE:
            await add_task_job(task)

        logger.info(f"Task created: id={task.id} name={task.name}")
        return task

    @staticmethod
    async def get_by_id(db: AsyncSession, task_id: int) -> Optional[Task]:
        result = await db.execute(
            select(Task)
            .options(selectinload(Task.messages))
            .where(Task.id == task_id)
        )
        return result.scalar_one_or_none()

    @staticmethod
    async def get_owned_by_id(
        db: AsyncSession,
        task_id: int,
        owner_user_id: int,
    ) -> Optional[Task]:
        result = await db.execute(
            select(Task)
            .options(selectinload(Task.messages))
            .where(Task.id == task_id, Task.owner_user_id == owner_user_id)
        )
        return result.scalar_one_or_none()

    @staticmethod
    async def get_all(
        db: AsyncSession,
        owner_user_id: Optional[int] = None,
        skip: int = 0,
        limit: int = 100,
        status: Optional[str] = None,
    ) -> list[Task]:
        stmt = select(Task).options(selectinload(Task.messages))
        if owner_user_id is not None:
            stmt = stmt.where(Task.owner_user_id == owner_user_id)
        if status:
            stmt = stmt.where(Task.status == status)
        stmt = stmt.offset(skip).limit(limit).order_by(Task.id.desc())
        result = await db.execute(stmt)
        return list(result.scalars().all())

    @staticmethod
    async def count(
        db: AsyncSession,
        owner_user_id: Optional[int] = None,
        status: Optional[str] = None,
    ) -> int:
        stmt = select(func.count(Task.id))
        if owner_user_id is not None:
            stmt = stmt.where(Task.owner_user_id == owner_user_id)
        if status:
            stmt = stmt.where(Task.status == status)
        result = await db.execute(stmt)
        return result.scalar() or 0

    @staticmethod
    async def update(
        db: AsyncSession,
        task_id: int,
        owner_user_id: int,
        **kwargs,
    ) -> Optional[Task]:
        task = await TaskService.get_owned_by_id(db, task_id, owner_user_id)
        if not task:
            return None

        old_active = task.is_active
        old_status = task.status
        raw_messages = kwargs.pop("messages", None)

        for key, value in kwargs.items():
            if hasattr(task, key):
                setattr(task, key, value)

        if raw_messages is not None:
            normalized_messages = TaskService.normalize_messages(
                raw_messages, kwargs.get("message_content", task.message_content)
            )
            task.message_content = normalized_messages[0]["content"] if normalized_messages else ""
            # 直接整体替换消息集合，避免逐条 clear/append 带来的关系状态复杂性。
            task.messages = [
                TaskMessage(
                    sort_order=index,
                    content=item["content"],
                    delay_after_min=item["delay_after_min"],
                    delay_after_max=item["delay_after_max"],
                )
                for index, item in enumerate(normalized_messages)
            ]

        await db.flush()

        new_active = task.is_active and task.status == TaskStatus.ACTIVE
        was_active = old_active and old_status == TaskStatus.ACTIVE

        if was_active and not new_active:
            await remove_task_job(task.id)
            await TaskQueueService.cancel_pending_for_task(db, task.id)
        elif not was_active and new_active:
            await add_task_job(task)
        elif new_active:
            await remove_task_job(task.id)
            await add_task_job(task)

        return task

    @staticmethod
    async def delete(db: AsyncSession, task_id: int, owner_user_id: int) -> bool:
        task = await TaskService.get_owned_by_id(db, task_id, owner_user_id)
        if not task:
            return False
        await remove_task_job(task.id)
        await TaskQueueService.cancel_pending_for_task(db, task.id)
        await db.delete(task)
        await db.flush()
        return True

    @staticmethod
    async def batch_delete(
        db: AsyncSession,
        task_ids: list[int],
        owner_user_id: int,
    ) -> int:
        """批量删除当前用户的任务，同步清理定时调度 job 与待执行队列记录。"""
        unique_ids = list(dict.fromkeys(task_ids))
        if not unique_ids:
            return 0
        result = await db.execute(
            select(Task)
            .options(selectinload(Task.messages))
            .where(
                Task.id.in_(unique_ids),
                Task.owner_user_id == owner_user_id,
            )
        )
        tasks = list(result.scalars().all())
        for task in tasks:
            await remove_task_job(task.id)
            await TaskQueueService.cancel_pending_for_task(db, task.id)
            await db.delete(task)
        await db.flush()
        return len(tasks)

    @staticmethod
    async def pause(
        db: AsyncSession,
        task_id: int,
        owner_user_id: int,
    ) -> Optional[Task]:
        task = await TaskService.get_owned_by_id(db, task_id, owner_user_id)
        if not task:
            return None
        task.status = TaskStatus.PAUSED
        await pause_task_job(task.id)
        await TaskQueueService.cancel_pending_for_task(db, task.id)
        await db.flush()
        return task

    @staticmethod
    async def resume(
        db: AsyncSession,
        task_id: int,
        owner_user_id: int,
    ) -> Optional[Task]:
        task = await TaskService.get_owned_by_id(db, task_id, owner_user_id)
        if not task:
            return None
        task.status = TaskStatus.ACTIVE
        resumed = await resume_task_job(task.id)
        # 服务重启时不会加载 PAUSED 任务；恢复时若调度器中不存在对应 job，必须重新注册。
        if not resumed and task.is_active:
            await add_task_job(task)
        await db.flush()
        return task
