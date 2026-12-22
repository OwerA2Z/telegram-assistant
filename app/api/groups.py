from fastapi import APIRouter, Depends, Query
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.security import get_current_admin_user
from app.db.session import get_db
from app.models.admin_user import AdminUser
from app.schemas.group import (
    GroupCreate,
    GroupListResponse,
    GroupOut,
    GroupUpdate,
    GroupValidateRequest,
    GroupValidateResponse,
)
from app.services.account_service import AccountService
from app.services.group_service import GroupReferencedByTaskSetError, GroupService
from app.services.message_engine import message_engine
from app.utils.response import error_response, success_response

router = APIRouter(prefix="/api/groups", tags=["Groups"])


@router.get("")
async def list_groups(
    skip: int = Query(default=0, ge=0),
    limit: int = Query(default=20, ge=1, le=200),
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    items = await GroupService.get_all(
        db,
        owner_user_id=current_user.id,
        skip=skip,
        limit=limit,
    )
    total = await GroupService.count(db, owner_user_id=current_user.id)
    return success_response(
        GroupListResponse(
            items=[GroupOut.model_validate(g) for g in items],
            total=total,
        ).model_dump()
    )


@router.post("")
async def create_group(
    body: GroupCreate,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    group = await GroupService.create(
        db,
        owner_user_id=current_user.id,
        name=body.name,
        chat_id=body.chat_id,
        username=body.username,
        invite_link=body.invite_link,
    )
    fresh_group = await GroupService.get_by_id(db, group.id, current_user.id)
    return success_response(GroupOut.model_validate(fresh_group or group).model_dump())


@router.get("/{group_id}")
async def get_group(
    group_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    group = await GroupService.get_by_id(db, group_id, current_user.id)
    if not group:
        return error_response("Group not found")
    return success_response(GroupOut.model_validate(group).model_dump())


@router.put("/{group_id}")
async def update_group(
    group_id: int,
    body: GroupUpdate,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    group = await GroupService.update(
        db, group_id, current_user.id, **body.model_dump(exclude_none=True)
    )
    if not group:
        return error_response("Group not found")
    fresh_group = await GroupService.get_by_id(db, group.id, current_user.id)
    return success_response(GroupOut.model_validate(fresh_group or group).model_dump())


@router.delete("/{group_id}")
async def delete_group(
    group_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    try:
        deleted = await GroupService.delete(db, group_id, current_user.id)
    except GroupReferencedByTaskSetError as exc:
        return error_response(
            str(exc),
            data={
                "referencing_task_sets": [
                    {"id": ts.id, "name": ts.name} for ts in exc.referencing_sets
                ]
            },
        )
    if not deleted:
        return error_response("Group not found")
    return success_response(message="Group deleted")


@router.post("/{group_id}/validate")
async def validate_group(
    group_id: int,
    body: GroupValidateRequest,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    group = await GroupService.get_by_id(db, group_id, current_user.id)
    if not group:
        return error_response("Group not found")

    account = await AccountService.get_by_id(db, body.account_id, current_user.id)
    if not account:
        return error_response("Account not found")

    can_send, message = await message_engine.validate_target(account, group)
    group.can_send = can_send
    await db.flush()

    return success_response(
        GroupValidateResponse(
            account_id=account.id,
            group_id=group.id,
            can_send=can_send,
            message=message,
        ).model_dump()
    )
