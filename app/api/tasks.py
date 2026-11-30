import asyncio
import random

from fastapi import APIRouter, Depends, Query
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.security import get_current_admin_user
from app.db.session import async_session_factory, get_db
from app.models.admin_user import AdminUser
from app.schemas.task import (
    TaskBatchDeleteRequest,
    TaskCreate,
    TaskExecuteResponse,
    TaskQueueItemOut,
    TaskQueueListResponse,
    TaskListResponse,
    TaskTestSendRequest,
    TaskUpdate,
)
from app.services.account_service import AccountService
from app.services.group_service import GroupService
from app.services.message_engine import message_engine
from app.services.message_log_service import MessageLogService
from app.services.task_service import TaskService
from app.models.message_log import LogStatus
from app.workers.task_executor import task_executor
from app.services.task_queue_service import TaskQueueService
from app.utils.response import error_response, success_response

router = APIRouter(prefix="/api/tasks", tags=["Tasks"])


def _build_queue_item_out(item) -> TaskQueueItemOut:
    return TaskQueueItemOut(
        id=item.id,
        task_id=item.task_id,
        task_name=item.task.name if item.task else "已删除任务",
        account_id=item.account_id,
        account_name=(
            item.account.name or item.account.phone
            if getattr(item, "account", None)
            else None
        ),
        group_id=item.group_id,
        group_name=item.group.name if getattr(item, "group", None) else None,
        status=item.status,
        available_at=item.available_at,
        attempts=item.attempts,
        max_attempts=item.max_attempts,
        last_error=item.last_error,
        started_at=item.started_at,
        completed_at=item.completed_at,
        created_at=item.created_at,
    )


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
    return success_response(
        TaskQueueListResponse(
            items=[_build_queue_item_out(item) for item in items],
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
    return success_response(_build_queue_item_out(item).model_dump(), message=msg)


@router.post("/queue/{item_id}/retry")
async def retry_task_queue_item(
    item_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    ok, msg, new_item = await TaskQueueService.retry_item(db, item_id, current_user.id)
    if not ok:
        return error_response(msg)
    return success_response(_build_queue_item_out(new_item).model_dump(), message=msg)


@router.get("")
async def list_tasks(
    skip: int = Query(default=0, ge=0),
    limit: int = Query(default=20, ge=1, le=200),
    status: str | None = None,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    items = await TaskService.get_all(
        db,
        owner_user_id=current_user.id,
        skip=skip,
        limit=limit,
        status=status,
    )
    total = await TaskService.count(db, owner_user_id=current_user.id, status=status)
    return success_response(
        TaskListResponse(
            items=[TaskService.build_task_out(t) for t in items],
            total=total,
        ).model_dump()
    )


@router.post("")
async def create_task(
    body: TaskCreate,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    account = await AccountService.get_by_id(db, body.account_id or 0, current_user.id)
    if not account:
        return error_response("Account not found")

    group = await GroupService.get_by_id(db, body.group_id or 0, current_user.id)
    if not group:
        return error_response("Group not found")

    task = await TaskService.create(
        db,
        owner_user_id=current_user.id,
        **body.model_dump(),
    )
    fresh_task = await TaskService.get_by_id(db, task.id)
    return success_response(TaskService.build_task_out(fresh_task or task).model_dump())


@router.post("/batch-delete")
async def batch_delete_tasks(
    body: TaskBatchDeleteRequest,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    deleted_count = await TaskService.batch_delete(db, body.ids, current_user.id)
    return success_response(
        {"deleted_count": deleted_count},
        message=f"已删除 {deleted_count} 个任务",
    )


@router.get("/{task_id}")
async def get_task(
    task_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    task = await TaskService.get_owned_by_id(db, task_id, current_user.id)
    if not task:
        return error_response("Task not found")
    return success_response(TaskService.build_task_out(task).model_dump())


@router.put("/{task_id}")
async def update_task(
    task_id: int,
    body: TaskUpdate,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    if body.account_id is not None:
        account = await AccountService.get_by_id(db, body.account_id, current_user.id)
        if not account:
            return error_response("Account not found")

    if body.group_id is not None:
        group = await GroupService.get_by_id(db, body.group_id, current_user.id)
        if not group:
            return error_response("Group not found")

    task = await TaskService.update(
        db, task_id, current_user.id, **body.model_dump(exclude_none=True)
    )
    if not task:
        return error_response("Task not found")
    fresh_task = await TaskService.get_by_id(db, task.id)
    return success_response(TaskService.build_task_out(fresh_task or task).model_dump())


@router.delete("/{task_id}")
async def delete_task(
    task_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    deleted = await TaskService.delete(db, task_id, current_user.id)
    if not deleted:
        return error_response("Task not found")
    return success_response(message="Task deleted")


@router.post("/{task_id}/pause")
async def pause_task(
    task_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    task = await TaskService.pause(db, task_id, current_user.id)
    if not task:
        return error_response("Task not found")
    fresh_task = await TaskService.get_by_id(db, task.id)
    return success_response(TaskService.build_task_out(fresh_task or task).model_dump())


@router.post("/{task_id}/resume")
async def resume_task(
    task_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    task = await TaskService.resume(db, task_id, current_user.id)
    if not task:
        return error_response("Task not found")
    fresh_task = await TaskService.get_by_id(db, task.id)
    return success_response(TaskService.build_task_out(fresh_task or task).model_dump())


@router.post("/test-send")
async def test_send_task(
    body: TaskTestSendRequest,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    account = await AccountService.get_by_id(db, body.account_id, current_user.id)
    if not account:
        return error_response("Account not found")

    group = await GroupService.get_by_id(db, body.group_id, current_user.id)
    if not group:
        return error_response("Group not found")

    message_items = TaskService.normalize_messages(body.messages, body.message_content or "")
    if not message_items:
        return error_response("At least one message is required")

    # 测试发送与后台队列共用同账号分布式锁，避免同一 Telegram 账号并发发信触发风控冲突。
    account_lock_token = await task_executor.acquire_account_lock(account.id)
    if not account_lock_token:
        return error_response("该账号当前正在执行队列任务，请稍后再测试发送")

    any_failed = False
    last_log_id = None
    try:
        async with message_engine.batch_session(account) as send_session:
            for index, item in enumerate(message_items):
                async with async_session_factory() as log_db:
                    log = await MessageLogService.create(
                        log_db,
                        owner_user_id=current_user.id,
                        account_id=account.id,
                        group_id=group.id,
                        message_content=item["content"],
                        status=LogStatus.PENDING,
                    )
                    log_id = log.id
                    await log_db.commit()
                last_log_id = log_id

                result = await message_engine.send(
                    account,
                    group,
                    item["content"],
                    max_retries=body.max_retries,
                    session=send_session,
                )
                async with async_session_factory() as log_db:
                    await MessageLogService.update_result(
                        log_db,
                        log_id,
                        LogStatus.SUCCESS if result.success else LogStatus.FAILED,
                        error_message=result.error,
                        execution_time_ms=result.execution_time_ms,
                    )
                    await log_db.commit()
                if not result.success:
                    any_failed = True

                if index < len(message_items) - 1:
                    delay_min = item["delay_after_min"]
                    delay_max = item["delay_after_max"]
                    if delay_max > 0 or delay_min > 0:
                        await asyncio.sleep(random.uniform(delay_min, delay_max))
    finally:
        await task_executor.release_account_lock(account.id, account_lock_token)

    return success_response(
        TaskExecuteResponse(
            success=not any_failed,
            message="测试发送完成" if not any_failed else "测试发送完成，但存在失败消息，请查看日志",
            log_id=last_log_id,
        ).model_dump()
    )


@router.post("/{task_id}/run-now")
async def run_task_now(
    task_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    task = await TaskService.get_owned_by_id(db, task_id, current_user.id)
    if not task:
        return error_response("Task not found")

    queue_item = await task_executor.enqueue(task.id, db_factory=async_session_factory)
    if not queue_item:
        return error_response("Task not found")
    return success_response(
        TaskExecuteResponse(
            success=True,
            message="任务已进入队列，请到任务队列查看执行状态",
            task_id=task.id,
            queue_id=queue_item.id,
        ).model_dump()
    )
