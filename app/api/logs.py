from fastapi import APIRouter, Depends, Query
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.security import get_current_admin_user
from app.db.session import get_db
from app.models.admin_user import AdminUser
from app.models.task_set import TaskSet
from app.schemas.log import (
    MessageLogBatchDeleteRequest,
    MessageLogListResponse,
    MessageLogOut,
)
from app.services.message_log_service import MessageLogService
from app.services.template_renderer import parse_json_dict
from app.utils.response import error_response, success_response

router = APIRouter(prefix="/api/logs", tags=["Logs"])


@router.get("")
async def list_logs(
    skip: int = Query(default=0, ge=0),
    limit: int = Query(default=20, ge=1, le=200),
    task_id: int | None = None,
    account_id: int | None = None,
    playbook_run_id: int | None = None,
    status: str | None = None,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    items = await MessageLogService.get_all(
        db,
        owner_user_id=current_user.id,
        skip=skip,
        limit=limit,
        task_id=task_id,
        account_id=account_id,
        playbook_run_id=playbook_run_id,
        status=status,
    )
    total = await MessageLogService.count(
        db,
        owner_user_id=current_user.id,
        task_id=task_id,
        account_id=account_id,
        playbook_run_id=playbook_run_id,
        status=status,
    )
    set_ids = {
        log.task.task_set_id
        for log in items
        if getattr(log, "task", None) is not None
        and getattr(log.task, "task_set_id", None) is not None
    }
    set_name_map: dict[int, str] = {}
    if set_ids:
        rows = (
            await db.execute(select(TaskSet.id, TaskSet.name).where(TaskSet.id.in_(set_ids)))
        ).all()
        set_name_map = {rid: rname for rid, rname in rows}

    return success_response(
        MessageLogListResponse(
            items=[
                MessageLogOut(
                    id=log.id,
                    task_id=log.task_id,
                    task_name=log.task.name if log.task else None,
                    task_set_id=(
                        log.task.task_set_id
                        if getattr(log, "task", None) is not None
                        else None
                    ),
                    task_set_name=(
                        set_name_map.get(log.task.task_set_id)
                        if getattr(log, "task", None) is not None
                        and getattr(log.task, "task_set_id", None) is not None
                        else None
                    ),
                    account_id=log.account_id,
                    account_name=log.account.name if log.account else None,
                    group_id=log.group_id,
                    group_name=log.group.name if log.group else None,
                    playbook_run_id=log.playbook_run_id,
                    message_content=log.message_content,
                    telegram_message_id=log.telegram_message_id,
                    bot_reply_text=log.bot_reply_text,
                    bot_reply_msg_id=log.bot_reply_msg_id,
                    extracted_vars=(
                        parse_json_dict(log.extracted_vars_json)
                        if log.extracted_vars_json
                        else None
                    ),
                    status=log.status,
                    error_message=log.error_message,
                    execution_time_ms=log.execution_time_ms,
                    executed_at=log.executed_at,
                    created_at=log.created_at,
                )
                for log in items
            ],
            total=total,
        ).model_dump()
    )


@router.post("/batch-delete")
async def batch_delete_logs(
    body: MessageLogBatchDeleteRequest,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    deleted_count = await MessageLogService.batch_delete(
        db, body.ids, owner_user_id=current_user.id
    )
    return success_response(
        {"deleted_count": deleted_count},
        message=f"已删除 {deleted_count} 条日志",
    )


@router.delete("")
async def clear_logs(
    task_id: int | None = None,
    account_id: int | None = None,
    playbook_run_id: int | None = None,
    status: str | None = None,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    deleted_count = await MessageLogService.clear(
        db,
        owner_user_id=current_user.id,
        task_id=task_id,
        account_id=account_id,
        playbook_run_id=playbook_run_id,
        status=status,
    )
    return success_response(
        {"deleted_count": deleted_count},
        message=f"已清空 {deleted_count} 条日志",
    )


@router.delete("/{log_id}")
async def delete_log(
    log_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    deleted = await MessageLogService.delete(
        db, log_id=log_id, owner_user_id=current_user.id
    )
    if not deleted:
        return error_response("Log not found")
    return success_response(message="日志已删除")
