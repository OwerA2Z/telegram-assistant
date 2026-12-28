import asyncio
import random
from datetime import datetime, timezone
from typing import Any, Literal

from fastapi import APIRouter, Depends, Query
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.security import get_current_admin_user
from app.db.session import async_session_factory, get_db, make_session_factory
from app.models.account import Account
from app.models.account_exclusive_lock import AccountExclusiveLock
from app.models.admin_user import AdminUser
from app.models.message_log import LogStatus
from app.models.playbook import Playbook
from app.models.playbook_run import PlaybookRun
from app.models.task import ConflictPolicy, Task
from app.models.task_queue_item import TaskQueueStatus
from app.models.task_set import TaskSet
from app.schemas.task import (
    AccountSelectorSchema,
    TaskBatchDeleteRequest,
    TaskCreate,
    TaskExecuteResponse,
    TaskListResponse,
    TaskQueueItemOut,
    TaskQueueListResponse,
    TaskStatsOut,
    TaskTestSendRequest,
    TaskUpdate,
)
from app.services.account_lock_service import lock_db_rows_in_order, three_level_serial_guard
from app.services.account_service import AccountService
from app.services.group_service import GroupService
from app.services.maintenance_state import MaintenanceBlockedError, maintenance_gate
from app.services.message_engine import message_engine
from app.services.message_log_service import MessageLogService
from app.services.task_queue_service import TaskQueueService
from app.services.task_service import TaskService
from app.services.template_renderer import TemplateRenderError, render_template
from app.utils.response import error_response, success_response
from app.workers.scheduler import reconcile_task_jobs
from app.workers.task_executor import task_executor

router = APIRouter(prefix="/api/tasks", tags=["Tasks"])


def _build_queue_item_out(
    item,
    *,
    task_set_names: dict[int, str] | None = None,
    lock_info_map: dict[int, dict[str, Any]] | None = None,
) -> TaskQueueItemOut:
    managed_set_id = getattr(item, "managed_task_set_id", None)
    effective_policy = (
        getattr(item, "conflict_policy", ConflictPolicy.BLOCK_WHEN_BUSY)
        or ConflictPolicy.BLOCK_WHEN_BUSY
    )
    lock_info = None
    if (
        lock_info_map
        and item.account_id is not None
        and item.status in (TaskQueueStatus.PENDING, TaskQueueStatus.DELAYED)
        and effective_policy == ConflictPolicy.BLOCK_WHEN_BUSY
    ):
        lock_info = lock_info_map.get(item.account_id)

    return TaskQueueItemOut(
        id=item.id,
        task_id=item.task_id,
        task_name=item.task.name if item.task else "已删除任务",
        managed_task_set_id=managed_set_id,
        task_set_name=(
            task_set_names.get(managed_set_id)
            if (managed_set_id is not None and task_set_names)
            else None
        ),
        is_managed=managed_set_id is not None,
        account_id=item.account_id,
        account_name=(
            item.account.name or item.account.phone
            if getattr(item, "account", None)
            else None
        ),
        group_id=item.group_id,
        group_name=item.group.name if getattr(item, "group", None) else None,
        status=item.status,
        conflict_policy=effective_policy,
        rate_limit_deferrals=int(getattr(item, "rate_limit_deferrals", 0) or 0),
        waiting_for_playbook=bool(lock_info),
        lock_holder_id=lock_info["lock_holder_id"] if lock_info else None,
        lock_playbook_name=lock_info["lock_playbook_name"] if lock_info else None,
        waiting_reason=lock_info["waiting_reason"] if lock_info else None,
        available_at=item.available_at,
        attempts=item.attempts,
        max_attempts=item.max_attempts,
        last_error=item.last_error,
        started_at=item.started_at,
        completed_at=item.completed_at,
        created_at=item.created_at,
    )


async def _load_queue_lock_info(
    db: AsyncSession,
    owner_user_id: int,
    items: list,
) -> dict[int, dict[str, Any]]:
    """零 N+1 批量联查当前有效互斥锁及所属剧本名称（严格按 owner_user_id 隔离）。"""
    account_ids = sorted(
        {
            int(item.account_id)
            for item in items
            if item is not None
            and item.account_id is not None
            and item.status in (TaskQueueStatus.PENDING, TaskQueueStatus.DELAYED)
            and (
                getattr(item, "conflict_policy", ConflictPolicy.BLOCK_WHEN_BUSY)
                or ConflictPolicy.BLOCK_WHEN_BUSY
            )
            == ConflictPolicy.BLOCK_WHEN_BUSY
        }
    )
    if not account_ids:
        return {}

    now = datetime.now(timezone.utc)
    locks = list(
        (
            await db.execute(
                select(AccountExclusiveLock).where(
                    AccountExclusiveLock.owner_user_id == owner_user_id,
                    AccountExclusiveLock.account_id.in_(account_ids),
                    AccountExclusiveLock.expires_at > now,
                )
            )
        )
        .scalars()
        .all()
    )
    if not locks:
        return {}

    run_ids = sorted(
        {
            int(lk.holder_id)
            for lk in locks
            if lk.holder_type == "playbook_run" and lk.holder_id is not None
        }
    )
    playbook_names_by_run: dict[int, str | None] = {}
    if run_ids:
        rows = (
            await db.execute(
                select(PlaybookRun.id, Playbook.name)
                .outerjoin(Playbook, PlaybookRun.playbook_id == Playbook.id)
                .where(
                    PlaybookRun.id.in_(run_ids),
                    PlaybookRun.owner_user_id == owner_user_id,
                )
            )
        ).all()
        playbook_names_by_run = {int(rid): rname for rid, rname in rows}

    info_map: dict[int, dict[str, Any]] = {}
    for lk in locks:
        if lk.holder_type == "playbook_run":
            pb_name = playbook_names_by_run.get(int(lk.holder_id))
            waiting_reason = (
                f"等待协同剧本「{pb_name}」完成"
                if pb_name
                else "等待协同剧本执行完成"
            )
        else:
            pb_name = None
            waiting_reason = "等待账号互斥锁释放"
        info_map[int(lk.account_id)] = {
            "lock_holder_id": lk.holder_id,
            "lock_playbook_name": pb_name,
            "waiting_reason": waiting_reason,
        }
    return info_map


async def _load_queue_set_names(db: AsyncSession, items: list) -> dict[int, str]:
    set_ids = {
        getattr(it, "managed_task_set_id", None)
        for it in items
        if getattr(it, "managed_task_set_id", None) is not None
    }
    if not set_ids:
        return {}
    rows = (
        await db.execute(select(TaskSet.id, TaskSet.name).where(TaskSet.id.in_(set_ids)))
    ).all()
    return {rid: rname for rid, rname in rows}


async def _validate_explicit_selector_accounts(
    db: AsyncSession,
    owner_user_id: int,
    selector: AccountSelectorSchema | dict | None,
) -> str | None:
    if selector is None:
        return None
    sel_dict = selector.model_dump() if hasattr(selector, "model_dump") else selector
    if sel_dict.get("mode") != "explicit":
        return None
    account_ids = sorted({int(aid) for aid in (sel_dict.get("account_ids") or [])})
    if not account_ids:
        return "explicit 模式下至少需要选择一个账号"
    res = await db.execute(
        select(Account.id).where(
            Account.id.in_(account_ids),
            Account.owner_user_id == owner_user_id,
        )
    )
    found = set(res.scalars().all())
    missing = [str(aid) for aid in account_ids if aid not in found]
    if missing:
        return f"账号 ID {', '.join(missing)} 不存在或不属于当前管理员"
    return None


@router.get("/queue")
async def list_task_queue(
    skip: int = Query(default=0, ge=0),
    limit: int = Query(default=50, ge=1, le=200),
    status: str | None = None,
    account_id: int | None = None,
    task_id: int | None = None,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    items = await TaskQueueService.get_all(
        db,
        current_user.id,
        skip=skip,
        limit=limit,
        status=status,
        account_id=account_id,
        task_id=task_id,
    )
    total = await TaskQueueService.count(
        db,
        current_user.id,
        status=status,
        account_id=account_id,
        task_id=task_id,
    )
    set_names = await _load_queue_set_names(db, items)
    lock_info_map = await _load_queue_lock_info(db, current_user.id, items)
    return success_response(
        TaskQueueListResponse(
            items=[
                _build_queue_item_out(
                    item,
                    task_set_names=set_names,
                    lock_info_map=lock_info_map,
                )
                for item in items
            ],
            total=total,
        ).model_dump()
    )


@router.post("/queue/{item_id}/cancel")
async def cancel_task_queue_item(
    item_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    ok, msg, item = await TaskQueueService.cancel_item(db, item_id, current_user.id)
    if not ok:
        return error_response(msg)
    set_names = await _load_queue_set_names(db, [item] if item else [])
    return success_response(_build_queue_item_out(item, task_set_names=set_names).model_dump(), message=msg)


@router.post("/queue/{item_id}/retry")
async def retry_task_queue_item(
    item_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    if maintenance_gate.is_blocking():
        return error_response("系统正在维护排空或更新中，暂不允许重试队列任务")
    ok, msg, new_item = await TaskQueueService.retry_item(db, item_id, current_user.id)
    if not ok:
        return error_response(msg)
    set_names = await _load_queue_set_names(db, [new_item] if new_item else [])
    lock_info_map = await _load_queue_lock_info(
        db, current_user.id, [new_item] if new_item else []
    )
    return success_response(
        _build_queue_item_out(
            new_item,
            task_set_names=set_names,
            lock_info_map=lock_info_map,
        ).model_dump(),
        message=msg,
    )


# 静态路由 /stats 必须注册在 /{task_id} 之前
@router.get("/stats")
async def get_task_stats(
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    stats = await TaskService.get_stats(db, current_user.id)
    return success_response(TaskStatsOut(**stats).model_dump())


@router.get("")
async def list_tasks(
    skip: int = Query(default=0, ge=0),
    limit: int = Query(default=20, ge=1, le=200),
    status: str | None = None,
    source: Literal["manual", "task_set", "all"] = Query(default="all"),
    task_set_id: int | None = None,
    is_active: bool | None = None,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    items = await TaskService.get_all(
        db,
        owner_user_id=current_user.id,
        skip=skip,
        limit=limit,
        status=status,
        source=source,
        task_set_id=task_set_id,
        is_active=is_active,
    )
    total = await TaskService.count(
        db,
        owner_user_id=current_user.id,
        status=status,
        source=source,
        task_set_id=task_set_id,
        is_active=is_active,
    )
    set_names, item_names = await TaskService.load_managed_name_maps(db, items)
    return success_response(
        TaskListResponse(
            items=[
                TaskService.build_task_out(
                    t, task_set_names=set_names, task_set_item_names=item_names
                )
                for t in items
            ],
            total=total,
        ).model_dump()
    )


@router.post("")
async def create_task(
    body: TaskCreate,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    if body.account_selector is None:
        account = await AccountService.get_by_id(db, body.account_id or 0, current_user.id)
        if not account:
            return error_response("Account not found")
    else:
        if body.account_id is not None:
            account = await AccountService.get_by_id(db, body.account_id, current_user.id)
            if not account:
                return error_response("Account not found")
        sel_err = await _validate_explicit_selector_accounts(
            db, current_user.id, body.account_selector
        )
        if sel_err:
            return error_response(sel_err)

    group = await GroupService.get_by_id(db, body.group_id or 0, current_user.id)
    if not group:
        return error_response("Group not found")

    if body.code and body.code.strip():
        dup = await TaskService.get_by_code(db, current_user.id, body.code.strip())
        if dup:
            return error_response(f"任务代码 '{body.code.strip()}' 已存在")

    try:
        task = await TaskService.create(
            db,
            owner_user_id=current_user.id,
            sync_scheduler=False,
            **body.model_dump(),
        )
        await db.commit()
    except ValueError as exc:
        await db.rollback()
        return error_response(str(exc))

    reconcile_res = await reconcile_task_jobs([task.id], db_factory=make_session_factory(db))
    fresh_task = await TaskService.get_by_id(db, task.id)
    task_out = TaskService.build_task_out(fresh_task or task).model_dump()
    if not reconcile_res.ok:
        return error_response(
            "任务已创建，但调度器同步失败，请稍后重试或重新保存/恢复该任务",
            data={
                "task": task_out,
                "scheduler_sync_failed": True,
                "failed_task_ids": reconcile_res.failed_task_ids,
                "errors": reconcile_res.errors,
                "recovery_hint": "请重试恢复该任务或重启调度器触发启动全量重载",
            },
        )
    return success_response(task_out)


@router.post("/batch-delete")
async def batch_delete_tasks(
    body: TaskBatchDeleteRequest,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    unique_ids = sorted(set(body.ids))
    async with three_level_serial_guard(task_ids=unique_ids):
        try:
            await lock_db_rows_in_order(db, task_ids=unique_ids)
            deleted_count, deleted_ids = await TaskService.batch_delete(
                db, unique_ids, current_user.id, sync_scheduler=False
            )
            await db.commit()
        except ValueError as exc:
            await db.rollback()
            return error_response(str(exc))

    if deleted_ids:
        reconcile_res = await reconcile_task_jobs(
            deleted_ids, db_factory=make_session_factory(db)
        )
        if not reconcile_res.ok:
            return error_response(
                f"已删除 {deleted_count} 个任务，但部分调度移除失败，请确认失败任务 ID 并重启调度器",
                data={
                    "deleted_count": deleted_count,
                    "scheduler_sync_failed": True,
                    "failed_task_ids": reconcile_res.failed_task_ids,
                    "errors": reconcile_res.errors,
                    "recovery_hint": "请检查失败任务 ID 并在必要时重启调度器清理残留 Job",
                },
            )
    return success_response(
        {"deleted_count": deleted_count},
        message=f"已删除 {deleted_count} 个任务",
    )


@router.post("/test-send")
async def test_send_task(
    body: TaskTestSendRequest,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    # CR-11：直发测试由 MaintenanceGate.admit("direct_send") 原子包裹至 finally（含多消息间隔等待）
    try:
        async with maintenance_gate.admit("direct_send"):
            account = await AccountService.get_by_id(db, body.account_id, current_user.id)
            if not account:
                return error_response("Account not found")

            group = await GroupService.get_by_id(db, body.group_id, current_user.id)
            if not group:
                return error_response("Group not found")

            message_items = TaskService.normalize_messages(body.messages, body.message_content or "")
            if not message_items:
                return error_response("At least one message is required")

            req_session_factory = make_session_factory(db)
            any_failed = False
            last_log_id = None
            async with task_executor.account_send_lock(account.id, timeout_seconds=0.5) as (
                account_lock_token,
                lock_lost_event,
            ):
                if not account_lock_token:
                    return error_response("该账号当前正在执行队列任务，请稍后再测试发送")

                async with message_engine.batch_session(account) as send_session:
                    for index, item in enumerate(message_items):
                        if lock_lost_event.is_set():
                            return error_response("测试发送期间账号发送锁丢失，已中止后续发送")

                        async with req_session_factory() as check_db:
                            latest_account = await AccountService.get_by_id(
                                check_db, account.id, current_user.id
                            )
                            if not latest_account or not latest_account.is_active:
                                return error_response("该账号已停用（可能命中了反挂机校验），禁止发送")
                            account = latest_account

                        try:
                            rendered = render_template(
                                item["content"],
                                account=account,
                                normalize_dot_prefix=body.normalize_dot_prefix,
                            )
                        except TemplateRenderError as exc:
                            return error_response(str(exc))

                        async with req_session_factory() as log_db:
                            log = await MessageLogService.create(
                                log_db,
                                owner_user_id=current_user.id,
                                account_id=account.id,
                                group_id=group.id,
                                message_content=rendered,
                                status=LogStatus.PENDING,
                            )
                            log_id = log.id
                            await log_db.commit()
                        last_log_id = log_id

                        result = await message_engine.send(
                            account,
                            group,
                            rendered,
                            max_retries=body.max_retries,
                            session=send_session,
                        )
                        async with req_session_factory() as log_db:
                            await MessageLogService.update_result(
                                log_db,
                                log_id,
                                LogStatus.SUCCESS if result.success else LogStatus.FAILED,
                                error_message=result.error,
                                execution_time_ms=result.execution_time_ms,
                                telegram_message_id=result.message_id,
                            )
                            await log_db.commit()
                        if not result.success:
                            any_failed = True

                        if index < len(message_items) - 1:
                            delay_min = item["delay_after_min"]
                            delay_max = item["delay_after_max"]
                            if delay_max > 0 or delay_min > 0:
                                completed = await task_executor._interruptible_sleep(
                                    random.uniform(delay_min, delay_max), lock_lost_event
                                )
                                if not completed:
                                    return error_response("测试发送间隔等待期间账号发送锁丢失，已中止后续发送")

            return success_response(
                TaskExecuteResponse(
                    success=not any_failed,
                    message="测试发送完成" if not any_failed else "测试发送完成，但存在失败消息，请查看日志",
                    log_id=last_log_id,
                ).model_dump()
            )
    except MaintenanceBlockedError as exc:
        return error_response(str(exc))


@router.get("/{task_id}")
async def get_task(
    task_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    task = await TaskService.get_owned_by_id(db, task_id, current_user.id)
    if not task:
        return error_response("Task not found")
    set_names, item_names = await TaskService.load_managed_name_maps(db, [task])
    return success_response(
        TaskService.build_task_out(
            task, task_set_names=set_names, task_set_item_names=item_names
        ).model_dump()
    )


@router.put("/{task_id}")
async def update_task(
    task_id: int,
    body: TaskUpdate,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    # R07：改用 exclude_unset=True 支持显式置空可空字段（如 daily_window_start/account_selector）
    updates = body.model_dump(exclude_unset=True)

    if "account_id" in updates and updates["account_id"] is not None:
        account = await AccountService.get_by_id(db, updates["account_id"], current_user.id)
        if not account:
            return error_response("Account not found")

    if "account_selector" in updates and updates["account_selector"] is not None:
        sel_err = await _validate_explicit_selector_accounts(
            db, current_user.id, updates["account_selector"]
        )
        if sel_err:
            return error_response(sel_err)

    if "group_id" in updates and updates["group_id"] is not None:
        group = await GroupService.get_by_id(db, updates["group_id"], current_user.id)
        if not group:
            return error_response("Group not found")

    if "code" in updates and updates["code"] and str(updates["code"]).strip():
        dup = await TaskService.get_by_code(db, current_user.id, str(updates["code"]).strip())
        if dup and dup.id != task_id:
            return error_response(f"任务代码 '{str(updates['code']).strip()}' 已被其他任务占用")

    async with three_level_serial_guard(task_ids=[task_id]):
        try:
            await lock_db_rows_in_order(db, task_ids=[task_id])
            task = await TaskService.update(
                db, task_id, current_user.id, sync_scheduler=False, **updates
            )
            if not task:
                await db.rollback()
                return error_response("Task not found")
            await db.commit()
        except ValueError as exc:
            await db.rollback()
            return error_response(str(exc))

    reconcile_res = await reconcile_task_jobs([task.id], db_factory=make_session_factory(db))
    fresh_task = await TaskService.get_by_id(db, task.id)
    task_out = TaskService.build_task_out(fresh_task or task).model_dump()
    if not reconcile_res.ok:
        return error_response(
            "任务已更新，但调度器对账失败，请稍后重试恢复或重启调度器",
            data={
                "task": task_out,
                "scheduler_sync_failed": True,
                "failed_task_ids": reconcile_res.failed_task_ids,
                "errors": reconcile_res.errors,
                "recovery_hint": "请再次保存/恢复该任务或重启调度器以同步定时触发器",
            },
        )
    return success_response(task_out)


@router.delete("/{task_id}")
async def delete_task(
    task_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    async with three_level_serial_guard(task_ids=[task_id]):
        try:
            await lock_db_rows_in_order(db, task_ids=[task_id])
            deleted = await TaskService.delete(
                db, task_id, current_user.id, sync_scheduler=False
            )
            if not deleted:
                await db.rollback()
                return error_response("Task not found")
            await db.commit()
        except ValueError as exc:
            await db.rollback()
            return error_response(str(exc))

    reconcile_res = await reconcile_task_jobs([task_id], db_factory=make_session_factory(db))
    if not reconcile_res.ok:
        return error_response(
            "任务已删除，但调度移除失败，请核查失败任务 ID 或重启调度器",
            data={
                "deleted": True,
                "scheduler_sync_failed": True,
                "failed_task_ids": reconcile_res.failed_task_ids,
                "errors": reconcile_res.errors,
                "recovery_hint": "请检查失败任务 ID 并在必要时重启调度器清理残留 Job",
            },
        )
    return success_response(message="Task deleted")


@router.post("/{task_id}/pause")
async def pause_task(
    task_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    async with three_level_serial_guard(task_ids=[task_id]):
        try:
            await lock_db_rows_in_order(db, task_ids=[task_id])
            task = await TaskService.pause(
                db, task_id, current_user.id, sync_scheduler=False
            )
            if not task:
                await db.rollback()
                return error_response("Task not found")
            await db.commit()
        except ValueError as exc:
            await db.rollback()
            return error_response(str(exc))

    reconcile_res = await reconcile_task_jobs([task_id], db_factory=make_session_factory(db))
    fresh_task = await TaskService.get_by_id(db, task.id)
    task_out = TaskService.build_task_out(fresh_task or task).model_dump()
    if not reconcile_res.ok:
        return error_response(
            "任务已暂停，但调度器移除失败，请重试暂停或重启调度器",
            data={
                "task": task_out,
                "scheduler_sync_failed": True,
                "failed_task_ids": reconcile_res.failed_task_ids,
                "errors": reconcile_res.errors,
                "recovery_hint": "请重试暂停该任务或重启调度器清理残留 Job",
            },
        )
    return success_response(task_out)


@router.post("/{task_id}/resume")
async def resume_task(
    task_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    async with three_level_serial_guard(task_ids=[task_id]):
        try:
            await lock_db_rows_in_order(db, task_ids=[task_id])
            task = await TaskService.resume(
                db, task_id, current_user.id, sync_scheduler=False
            )
            if not task:
                await db.rollback()
                return error_response("Task not found")
            await db.commit()
        except ValueError as exc:
            await db.rollback()
            return error_response(str(exc))

    reconcile_res = await reconcile_task_jobs([task_id], db_factory=make_session_factory(db))
    fresh_task = await TaskService.get_by_id(db, task.id)
    task_out = TaskService.build_task_out(fresh_task or task).model_dump()
    if not reconcile_res.ok:
        return error_response(
            "任务已恢复，但调度器注册失败，请重试恢复或重启调度器",
            data={
                "task": task_out,
                "scheduler_sync_failed": True,
                "failed_task_ids": reconcile_res.failed_task_ids,
                "errors": reconcile_res.errors,
                "recovery_hint": "请重试恢复该任务或重启调度器触发启动全量重载",
            },
        )
    return success_response(task_out)


@router.post("/{task_id}/run-now")
async def run_task_now(
    task_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    if maintenance_gate.is_blocking():
        return error_response("系统正在维护排空或更新中，暂不允许立即执行任务")

    task = await TaskService.get_owned_by_id(db, task_id, current_user.id)
    if not task:
        return error_response("Task not found")

    enq = await task_executor.enqueue_for_task(
        task.id,
        db_factory=make_session_factory(db),
        respect_daily_window=False,
        require_active=(task.task_set_id is not None),
        allow_due_date_trigger=False,
    )
    if enq.get("expired_date_completed"):
        await reconcile_task_jobs([task.id], db_factory=make_session_factory(db))
    items = enq.get("items") or []
    enqueued_count = int(enq.get("enqueued_count", 0))
    skipped_count = int(enq.get("skipped_count", 0))
    waiting_count = int(enq.get("waiting_count", 0))
    if enqueued_count == 0:
        reasons = enq.get("skipped_reasons") or ["没有可入队的账号"]
        return error_response("; ".join(reasons))

    if waiting_count > 0:
        if waiting_count == enqueued_count:
            run_msg = (
                f"账号正在执行协同剧本，已为 {enqueued_count} 个账号加入队列，将在剧本结束后自动发送"
                + (f"（跳过 {skipped_count} 个）" if skipped_count else "")
            )
        else:
            run_msg = (
                f"已为 {enqueued_count} 个账号加入队列（其中 {waiting_count} 个正等待协同剧本完成"
                + (f"，跳过 {skipped_count} 个" if skipped_count else "")
                + "）"
            )
    else:
        run_msg = f"已为 {enqueued_count} 个账号加入队列" + (
            f"（跳过 {skipped_count} 个）" if skipped_count else ""
        )

    queue_ids = [item.id for item in items]
    return success_response(
        TaskExecuteResponse(
            success=True,
            message=run_msg,
            task_id=task.id,
            queue_id=queue_ids[0],
            queue_ids=queue_ids,
            enqueued_count=enqueued_count,
            skipped_count=skipped_count,
            waiting_count=waiting_count,
        ).model_dump()
    )
