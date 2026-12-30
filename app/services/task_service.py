import json
from types import SimpleNamespace
from typing import Any, Optional

from loguru import logger
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from app.models.account import Account
from app.models.task import ConflictPolicy, Task, TaskStatus, TriggerType
from app.models.task_message import TaskMessage
from app.models.task_set import TaskSet
from app.models.task_set_item import TaskSetItem
from app.services.account_selector_service import AccountSelectorService
from app.services.task_queue_service import TaskQueueService
from app.services.task_set_schedule import (
    DEFAULT_INTERVAL_SECONDS,
    normalize_manual_interval_config,
)
from app.workers.scheduler import (
    add_task_job,
    build_trigger,
    get_task_next_send_window,
    pause_task_job,
    remove_task_job,
    resume_task_job,
)


class TaskService:
    NON_NULLABLE_UPDATE_FIELDS = {
        "name",
        "trigger_type",
        "trigger_config",
        "message_content",
        "send_strategy",
        "random_delay_min",
        "random_delay_max",
        "stagger_min_seconds",
        "stagger_max_seconds",
        "conflict_policy",
        "skip_duplicate_enqueue",
        "capture_reply",
        "normalize_dot_prefix",
        "status",
        "is_active",
        "max_retries",
    }

    @staticmethod
    def _message_item_to_dict(item) -> dict:
        if hasattr(item, "model_dump"):
            return item.model_dump()
        if isinstance(item, dict):
            return item
        return {}

    @staticmethod
    def _serialize_account_selector(value: Any) -> Optional[str]:
        if value is None:
            return None
        if hasattr(value, "model_dump"):
            value = value.model_dump(exclude_none=True)
        if isinstance(value, str):
            raw = value.strip()
            if not raw:
                return None
            # 校验 JSON 合法性
            AccountSelectorService.parse_selector(raw)
            return raw
        if isinstance(value, dict):
            if not value:
                return None
            return json.dumps(value, ensure_ascii=False)
        raise ValueError("account_selector 格式无效")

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
    def build_task_out(
        task: Task,
        *,
        task_set_names: Optional[dict[int, str]] = None,
        task_set_item_names: Optional[dict[int, str]] = None,
    ):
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

        account_selector = None
        if task.account_selector_json:
            try:
                account_selector = json.loads(task.account_selector_json)
            except (TypeError, ValueError):
                account_selector = None

        ts_id = getattr(task, "task_set_id", None)
        tsi_id = getattr(task, "task_set_item_id", None)

        return TaskOut(
            id=task.id,
            code=task.code,
            task_set_id=ts_id,
            task_set_name=task_set_names.get(ts_id) if (ts_id and task_set_names) else None,
            task_set_item_id=tsi_id,
            task_set_item_name=task_set_item_names.get(tsi_id) if (tsi_id and task_set_item_names) else None,
            is_managed=ts_id is not None,
            name=task.name,
            trigger_type=task.trigger_type,
            trigger_config=task.trigger_config,
            message_content=task.message_content,
            account_id=task.account_id,
            account_selector=account_selector,
            group_id=task.group_id,
            send_strategy=task.send_strategy,
            random_delay_min=task.random_delay_min,
            random_delay_max=task.random_delay_max,
            stagger_min_seconds=float(task.stagger_min_seconds or 0.0),
            stagger_max_seconds=float(task.stagger_max_seconds or 0.0),
            conflict_policy=task.conflict_policy or ConflictPolicy.BLOCK_WHEN_BUSY,
            skip_duplicate_enqueue=bool(task.skip_duplicate_enqueue),
            daily_window_start=task.daily_window_start,
            daily_window_end=task.daily_window_end,
            capture_reply=bool(task.capture_reply),
            bot_identifier=task.bot_identifier,
            pause_keywords=task.pause_keywords,
            normalize_dot_prefix=bool(task.normalize_dot_prefix),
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
    async def get_by_code(
        db: AsyncSession,
        owner_user_id: int,
        code: str,
    ) -> Optional[Task]:
        result = await db.execute(
            select(Task)
            .options(selectinload(Task.messages))
            .where(Task.owner_user_id == owner_user_id, Task.code == code)
        )
        return result.scalar_one_or_none()

    @staticmethod
    def validate_and_normalize_schedule_config(
        trigger_type: str,
        trigger_config: Optional[str],
        *,
        allow_omitted_default: bool = False,
    ) -> str:
        """校验并归一化普通定时任务触发器配置；interval 落库统一为 {"seconds": <正整数>}。"""
        if trigger_type == TriggerType.INTERVAL:
            if trigger_config is None:
                if allow_omitted_default:
                    normalized = {"seconds": DEFAULT_INTERVAL_SECONDS}
                else:
                    raise ValueError("固定间隔周期不能为空，请至少配置小时、分钟或秒")
            else:
                if not isinstance(trigger_config, str):
                    raise ValueError("trigger_config 必须为 JSON 字符串")
                stripped = trigger_config.strip()
                if not stripped:
                    raise ValueError("固定间隔周期不能为空，请至少配置小时、分钟或秒")
                try:
                    parsed = json.loads(stripped)
                except (TypeError, ValueError) as exc:
                    raise ValueError(f"trigger_config JSON 格式无效: {exc}") from exc
                if not isinstance(parsed, dict):
                    raise ValueError("trigger_config 必须为 JSON 对象")
                normalized = normalize_manual_interval_config(parsed)

            normalized_str = json.dumps(normalized, ensure_ascii=False)
            try:
                build_trigger(
                    SimpleNamespace(
                        trigger_type=trigger_type,
                        trigger_config=normalized_str,
                    )
                )
            except Exception as exc:
                raise ValueError(f"调度触发器配置无效 ({trigger_type}): {exc}") from exc
            return normalized_str

        raw_cfg = trigger_config if trigger_config is not None else "{}"
        try:
            parsed = json.loads(raw_cfg) if raw_cfg else {}
        except (TypeError, ValueError) as exc:
            raise ValueError(f"trigger_config JSON 格式无效: {exc}") from exc
        if not isinstance(parsed, dict):
            raise ValueError("trigger_config 必须为 JSON 对象")
        try:
            build_trigger(
                SimpleNamespace(
                    trigger_type=trigger_type,
                    trigger_config=json.dumps(parsed, ensure_ascii=False),
                )
            )
        except Exception as exc:
            raise ValueError(f"调度触发器配置无效 ({trigger_type}): {exc}") from exc
        return raw_cfg

    @staticmethod
    def validate_schedule_config(trigger_type: str, trigger_config: Optional[str]) -> None:
        """CR-C08：兼容保留原校验签名；用于既有调用方与存量任务非周期字段编辑时的只读兼容校验。"""
        raw_cfg = trigger_config if trigger_config is not None else "{}"
        try:
            parsed = json.loads(raw_cfg) if raw_cfg else {}
        except (TypeError, ValueError) as exc:
            raise ValueError(f"trigger_config JSON 格式无效: {exc}") from exc
        if not isinstance(parsed, dict):
            raise ValueError("trigger_config 必须为 JSON 对象")
        try:
            build_trigger(
                SimpleNamespace(
                    trigger_type=trigger_type,
                    trigger_config=json.dumps(parsed, ensure_ascii=False),
                )
            )
        except Exception as exc:
            raise ValueError(f"调度触发器配置无效 ({trigger_type}): {exc}") from exc

    @staticmethod
    async def create(
        db: AsyncSession,
        *,
        sync_scheduler: bool = True,
        **kwargs,
    ) -> Task:
        raw_messages = kwargs.pop("messages", [])
        if "account_selector" in kwargs:
            selector_val = kwargs.pop("account_selector")
            kwargs["account_selector_json"] = TaskService._serialize_account_selector(selector_val)
        if kwargs.get("code") is not None:
            code_val = str(kwargs["code"]).strip()
            kwargs["code"] = code_val or None

        # CR-C08 / R03：在落库/flush 前校验并归一化触发器配置；兼容省略 trigger_config 默认 3600s
        trigger_type = kwargs.get("trigger_type", TriggerType.INTERVAL)
        allow_omitted_default = (
            "trigger_config" not in kwargs or kwargs.get("trigger_config") is None
        )
        kwargs["trigger_config"] = TaskService.validate_and_normalize_schedule_config(
            trigger_type,
            kwargs.get("trigger_config"),
            allow_omitted_default=allow_omitted_default,
        )

        normalized_messages = TaskService.normalize_messages(
            raw_messages, kwargs.get("message_content", "")
        )
        kwargs["message_content"] = normalized_messages[0]["content"] if normalized_messages else ""
        task = Task(**kwargs)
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

        if sync_scheduler and task.is_active and task.status == TaskStatus.ACTIVE:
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
    async def load_managed_name_maps(
        db: AsyncSession, tasks: list[Task]
    ) -> tuple[dict[int, str], dict[int, str]]:
        set_ids = {t.task_set_id for t in tasks if getattr(t, "task_set_id", None) is not None}
        item_ids = {t.task_set_item_id for t in tasks if getattr(t, "task_set_item_id", None) is not None}
        set_names: dict[int, str] = {}
        item_names: dict[int, str] = {}
        if set_ids:
            rows = (
                await db.execute(select(TaskSet.id, TaskSet.name).where(TaskSet.id.in_(set_ids)))
            ).all()
            set_names = {rid: rname for rid, rname in rows}
        if item_ids:
            rows = (
                await db.execute(
                    select(TaskSetItem.id, TaskSetItem.name).where(TaskSetItem.id.in_(item_ids))
                )
            ).all()
            item_names = {rid: rname for rid, rname in rows}
        return set_names, item_names

    @staticmethod
    async def get_stats(db: AsyncSession, owner_user_id: int) -> dict[str, int]:
        total = int(
            (
                await db.execute(
                    select(func.count(Task.id)).where(Task.owner_user_id == owner_user_id)
                )
            ).scalar()
            or 0
        )
        active_total = int(
            (
                await db.execute(
                    select(func.count(Task.id)).where(
                        Task.owner_user_id == owner_user_id,
                        Task.is_active.is_(True),
                        Task.status == TaskStatus.ACTIVE,
                    )
                )
            ).scalar()
            or 0
        )
        manual_total = int(
            (
                await db.execute(
                    select(func.count(Task.id)).where(
                        Task.owner_user_id == owner_user_id,
                        Task.task_set_id.is_(None),
                    )
                )
            ).scalar()
            or 0
        )
        manual_active = int(
            (
                await db.execute(
                    select(func.count(Task.id)).where(
                        Task.owner_user_id == owner_user_id,
                        Task.task_set_id.is_(None),
                        Task.is_active.is_(True),
                        Task.status == TaskStatus.ACTIVE,
                    )
                )
            ).scalar()
            or 0
        )
        managed_total = int(
            (
                await db.execute(
                    select(func.count(Task.id)).where(
                        Task.owner_user_id == owner_user_id,
                        Task.task_set_id.is_not(None),
                    )
                )
            ).scalar()
            or 0
        )
        managed_active = int(
            (
                await db.execute(
                    select(func.count(Task.id)).where(
                        Task.owner_user_id == owner_user_id,
                        Task.task_set_id.is_not(None),
                        Task.is_active.is_(True),
                        Task.status == TaskStatus.ACTIVE,
                    )
                )
            ).scalar()
            or 0
        )
        task_sets_total = int(
            (
                await db.execute(
                    select(func.count(TaskSet.id)).where(TaskSet.owner_user_id == owner_user_id)
                )
            ).scalar()
            or 0
        )
        task_sets_active = int(
            (
                await db.execute(
                    select(func.count(TaskSet.id)).where(
                        TaskSet.owner_user_id == owner_user_id,
                        TaskSet.is_active.is_(True),
                    )
                )
            ).scalar()
            or 0
        )
        return {
            "total": total,
            "active_total": active_total,
            "manual_total": manual_total,
            "manual_active": manual_active,
            "managed_total": managed_total,
            "managed_active": managed_active,
            "task_sets_total": task_sets_total,
            "task_sets_active": task_sets_active,
        }

    @staticmethod
    async def get_all(
        db: AsyncSession,
        owner_user_id: Optional[int] = None,
        skip: int = 0,
        limit: int = 100,
        status: Optional[str] = None,
        source: str = "all",
        task_set_id: Optional[int] = None,
        is_active: Optional[bool] = None,
    ) -> list[Task]:
        stmt = select(Task).options(selectinload(Task.messages))
        if owner_user_id is not None:
            stmt = stmt.where(Task.owner_user_id == owner_user_id)
        if status:
            stmt = stmt.where(Task.status == status)
        if source == "manual":
            stmt = stmt.where(Task.task_set_id.is_(None))
        elif source == "task_set":
            stmt = stmt.where(Task.task_set_id.is_not(None))
        if task_set_id is not None:
            stmt = stmt.where(Task.task_set_id == task_set_id)
        if is_active is not None:
            stmt = stmt.where(Task.is_active.is_(is_active))
        stmt = stmt.offset(skip).limit(limit).order_by(Task.id.desc())
        result = await db.execute(stmt)
        return list(result.scalars().all())

    @staticmethod
    async def count(
        db: AsyncSession,
        owner_user_id: Optional[int] = None,
        status: Optional[str] = None,
        source: str = "all",
        task_set_id: Optional[int] = None,
        is_active: Optional[bool] = None,
    ) -> int:
        stmt = select(func.count(Task.id))
        if owner_user_id is not None:
            stmt = stmt.where(Task.owner_user_id == owner_user_id)
        if status:
            stmt = stmt.where(Task.status == status)
        if source == "manual":
            stmt = stmt.where(Task.task_set_id.is_(None))
        elif source == "task_set":
            stmt = stmt.where(Task.task_set_id.is_not(None))
        if task_set_id is not None:
            stmt = stmt.where(Task.task_set_id == task_set_id)
        if is_active is not None:
            stmt = stmt.where(Task.is_active.is_(is_active))
        result = await db.execute(stmt)
        return result.scalar() or 0

    @staticmethod
    async def update(
        db: AsyncSession,
        task_id: int,
        owner_user_id: int,
        *,
        sync_scheduler: bool = True,
        **kwargs,
    ) -> Optional[Task]:
        task = await TaskService.get_owned_by_id(db, task_id, owner_user_id)
        if not task:
            return None
        if task.task_set_id is not None:
            raise ValueError("该任务由任务集合受管派生，请前往「任务集合」页面统一编辑")

        old_active = task.is_active
        old_status = task.status
        raw_messages = kwargs.pop("messages", None)

        # CR-C08 / R03 / CR-03：先基于合并后的完整触发器配置做校验，失败时不修改 ORM 属性、不 flush、不破坏旧调度
        # 显式传入 trigger_config=None（如 PUT {"name":"改名","trigger_config":null}）必须按显式修改进入严格校验
        trigger_type_provided = "trigger_type" in kwargs and kwargs["trigger_type"] is not None
        trigger_config_provided = "trigger_config" in kwargs
        trigger_schedule_changed = trigger_type_provided or trigger_config_provided
        merged_trigger_type = kwargs["trigger_type"] if trigger_type_provided else task.trigger_type
        merged_trigger_config = (
            kwargs["trigger_config"] if trigger_config_provided else task.trigger_config
        )
        if trigger_schedule_changed:
            normalized_trigger_config = TaskService.validate_and_normalize_schedule_config(
                merged_trigger_type,
                merged_trigger_config,
                allow_omitted_default=False,
            )
            if merged_trigger_type == TriggerType.INTERVAL:
                kwargs["trigger_config"] = normalized_trigger_config
        else:
            TaskService.validate_schedule_config(merged_trigger_type, merged_trigger_config)

        if "account_selector" in kwargs:
            selector_val = kwargs.pop("account_selector")
            task.account_selector_json = TaskService._serialize_account_selector(selector_val)

        for key, value in kwargs.items():
            if key == "code":
                task.code = str(value).strip() if value is not None and str(value).strip() else None
                continue
            if value is None and key in TaskService.NON_NULLABLE_UPDATE_FIELDS:
                continue
            if hasattr(task, key):
                setattr(task, key, value)

        if raw_messages is not None:
            normalized_messages = TaskService.normalize_messages(
                raw_messages, kwargs.get("message_content", task.message_content)
            )
            task.message_content = normalized_messages[0]["content"] if normalized_messages else ""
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
            await TaskQueueService.cancel_pending_for_task(db, task.id)

        if sync_scheduler:
            if was_active and not new_active:
                await remove_task_job(task.id)
            elif not was_active and new_active:
                await add_task_job(task)
            elif new_active:
                await remove_task_job(task.id)
                await add_task_job(task)

        return task

    @staticmethod
    async def sync_scheduler_job(task: Task) -> None:
        if task.is_active and task.status == TaskStatus.ACTIVE:
            # add_task_job 内部先 build_trigger 再 replace_existing=True，绝不在构造失败前删旧 job
            await add_task_job(task)
        else:
            await remove_task_job(task.id)

    @staticmethod
    async def delete(
        db: AsyncSession,
        task_id: int,
        owner_user_id: int,
        *,
        sync_scheduler: bool = True,
    ) -> bool:
        task = await TaskService.get_owned_by_id(db, task_id, owner_user_id)
        if not task:
            return False
        if task.task_set_id is not None:
            raise ValueError("该任务由任务集合受管派生，禁止直接删除，请前往「任务集合」页面管理")
        if sync_scheduler:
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
        *,
        sync_scheduler: bool = True,
    ) -> tuple[int, list[int]] | int:
        unique_ids = list(dict.fromkeys(task_ids))
        if not unique_ids:
            return 0 if sync_scheduler else (0, [])
        result = await db.execute(
            select(Task)
            .options(selectinload(Task.messages))
            .where(
                Task.id.in_(unique_ids),
                Task.owner_user_id == owner_user_id,
            )
        )
        tasks = list(result.scalars().all())
        managed_ids = [t.id for t in tasks if t.task_set_id is not None]
        if managed_ids:
            raise ValueError(
                f"批量删除包含受管派生任务（ID: {', '.join(str(i) for i in managed_ids)}），"
                "已整批拒绝，请前往「任务集合」页面管理"
            )
        deleted_ids: list[int] = []
        for task in tasks:
            if sync_scheduler:
                await remove_task_job(task.id)
            await TaskQueueService.cancel_pending_for_task(db, task.id)
            deleted_ids.append(task.id)
            await db.delete(task)
        await db.flush()
        return len(tasks) if sync_scheduler else (len(tasks), deleted_ids)

    @staticmethod
    async def pause(
        db: AsyncSession,
        task_id: int,
        owner_user_id: int,
        *,
        sync_scheduler: bool = True,
    ) -> Optional[Task]:
        task = await TaskService.get_owned_by_id(db, task_id, owner_user_id)
        if not task:
            return None
        if task.task_set_id is not None:
            raise ValueError("该任务由任务集合受管派生，禁止直接暂停，请前往「任务集合」页面操作")
        task.status = TaskStatus.PAUSED
        task.is_active = False
        if sync_scheduler:
            await pause_task_job(task.id)
        await TaskQueueService.cancel_pending_for_task(db, task.id)
        await db.flush()
        return task

    @staticmethod
    async def resume(
        db: AsyncSession,
        task_id: int,
        owner_user_id: int,
        *,
        sync_scheduler: bool = True,
    ) -> Optional[Task]:
        task = await TaskService.get_owned_by_id(db, task_id, owner_user_id)
        if not task:
            return None
        if task.task_set_id is not None:
            raise ValueError("该任务由任务集合受管派生，禁止直接恢复，请前往「任务集合」页面操作")
        if task.account_id is not None and not task.account_selector_json:
            account = await db.get(Account, task.account_id)
            if not account or not account.is_active:
                raise ValueError("关联账号不存在或已停用，请先启用账号后再恢复任务")
        task.status = TaskStatus.ACTIVE
        task.is_active = True
        task.retry_count = 0
        if sync_scheduler:
            resumed = await resume_task_job(task.id)
            if not resumed and task.is_active:
                await add_task_job(task)
        await db.flush()
        return task
