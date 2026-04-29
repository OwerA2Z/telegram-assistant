from fastapi import APIRouter, Depends, Query
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.security import get_current_admin_user
from app.db.session import get_db
from app.models.admin_user import AdminUser
from app.schemas.log import MessageLogListResponse, MessageLogOut
from app.services.message_log_service import MessageLogService
from app.utils.response import success_response

router = APIRouter(prefix="/api/logs", tags=["Logs"])


@router.get("")
async def list_logs(
    skip: int = Query(default=0, ge=0),
    limit: int = Query(default=20, ge=1, le=200),
    task_id: int | None = None,
    account_id: int | None = None,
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
        status=status,
    )
    total = await MessageLogService.count(
        db,
        owner_user_id=current_user.id,
        task_id=task_id,
        account_id=account_id,
        status=status,
    )
    return success_response(
        MessageLogListResponse(
            items=[
                MessageLogOut(
                    id=log.id,
                    task_id=log.task_id,
                    task_name=log.task.name if log.task else None,
                    account_id=log.account_id,
                    account_name=log.account.name if log.account else None,
                    group_id=log.group_id,
                    group_name=log.group.name if log.group else None,
                    message_content=log.message_content,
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
