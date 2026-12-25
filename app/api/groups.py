from typing import Optional

from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.security import get_current_admin_user, get_current_user
from app.db.session import get_db, get_db_session_factory
from app.models.admin_user import AdminUser
from app.schemas.group import (
    GroupBatchImportRequest,
    GroupBatchImportResponse,
    GroupCreate,
    GroupListResponse,
    GroupOut,
    GroupTelegramDialogItem,
    GroupTelegramDialogsRequest,
    GroupTelegramDialogsResponse,
    GroupUpdate,
    GroupValidateRequest,
    GroupValidateResponse,
)
from app.services.account_service import AccountService
from app.services.admin_user_service import AdminUserService
from app.services.group_service import GroupReferencedByTaskSetError, GroupService
from app.services.message_engine import message_engine
from app.services.owner_lock import owner_write_guard
from app.services.system_setting_service import (
    TelegramApiCredentialError,
    TelegramApiDecryptError,
)
from app.services.telethon_client import TelegramDialogsError, telethon_manager
from app.services.transcript_capture_service import (
    TranscriptCaptureService,
    rule_commit_locks,
)
from app.utils.response import error_response, success_response
from app.workers.scheduler import remove_capture_rule_job

router = APIRouter(prefix="/api/groups", tags=["Groups"])


@router.get("")
async def list_groups(
    skip: int = Query(default=0, ge=0),
    limit: int = Query(default=20, ge=1, le=200),
    q: Optional[str] = Query(default=None),
    is_active: Optional[bool] = Query(default=None),
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    items = await GroupService.get_all(
        db,
        owner_user_id=current_user.id,
        skip=skip,
        limit=limit,
        q=q,
        is_active=is_active,
    )
    total = await GroupService.count(
        db,
        owner_user_id=current_user.id,
        q=q,
        is_active=is_active,
    )
    return success_response(
        GroupListResponse(
            items=[GroupOut.model_validate(g) for g in items],
            total=total,
        ).model_dump()
    )


@router.post("/telegram-dialogs")
async def fetch_telegram_dialogs(
    body: GroupTelegramDialogsRequest,
    payload: dict = Depends(get_current_user),
    db_factory=Depends(get_db_session_factory),
):
    """
    CR-01：鉴权与账号/已有群组读取均在独立短事务内完成并立即关闭 DB Session，
    确保 Telethon connect / is_user_authorized / get_dialogs / disconnect 全阶段零活跃 DB Session。
    """
    user_id = payload.get("uid")
    if not user_id:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid token payload",
        )

    async with db_factory() as db:
        user = await AdminUserService.get_by_id(db, int(user_id))
        if not user or not user.is_active:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="User not found or inactive",
            )

        account = await AccountService.get_by_id(db, body.account_id, user.id)
        if not account:
            return error_response("账号不存在或无权访问")
        if not account.is_active:
            return error_response("该账号已停用，无法拉取群组")
        if not account.session_data:
            return error_response("该账号尚未登录或缺少会话凭据，请先完成登录")

        existing_map = await GroupService.get_chat_id_map(db, user.id)
        encrypted_session = str(account.session_data)
        account_id = int(account.id)

    try:
        fetched = await telethon_manager.list_dialogs(
            encrypted_session,
            limit=body.limit,
            timeout_seconds=20.0,
        )
    except (TelegramDialogsError, TelegramApiDecryptError, TelegramApiCredentialError) as exc:
        return error_response(str(exc))

    items: list[GroupTelegramDialogItem] = []
    for raw in fetched.get("items", []):
        cid = int(raw["chat_id"])
        existing = existing_map.get(cid)
        items.append(
            GroupTelegramDialogItem(
                chat_id=cid,
                title=str(raw["title"]),
                username=raw.get("username"),
                chat_type=str(raw.get("chat_type") or "group"),
                is_forum=bool(raw.get("is_forum", False)),
                can_send_hint=bool(raw.get("can_send_hint", True)),
                already_imported=existing is not None,
                existing_group_id=existing[0] if existing else None,
                existing_group_name=existing[1] if existing else None,
            )
        )

    return success_response(
        GroupTelegramDialogsResponse(
            account_id=account_id,
            items=items,
            total=len(items),
            truncated=bool(fetched.get("truncated", False)),
        ).model_dump()
    )


@router.post("/batch-import")
async def batch_import_groups(
    body: GroupBatchImportRequest,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """CR-02：按 owner 串行化持锁重查并提交，杜绝并发重复建群且绝不覆写存量别名与主题链接。"""
    async with owner_write_guard(db, current_user.id, scope="group_batch_import"):
        created, skipped_chat_ids = await GroupService.batch_import_skip_existing(
            db,
            current_user.id,
            [item.model_dump() for item in body.items],
        )
        for g in created:
            await db.refresh(g)
        await db.commit()

    created_out = [GroupOut.model_validate(g) for g in created]
    return success_response(
        GroupBatchImportResponse(
            created=created_out,
            created_count=len(created_out),
            skipped_count=len(skipped_chat_ids),
            skipped_chat_ids=skipped_chat_ids,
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
    await db.commit()
    message_engine.invalidate_entity_cache(group_id=group_id)
    fresh_group = await GroupService.get_by_id(db, group_id, current_user.id)
    return success_response(GroupOut.model_validate(fresh_group or group).model_dump())


@router.delete("/{group_id}")
async def delete_group(
    group_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    affected_capture_rule_ids = await TranscriptCaptureService.get_rule_ids_by_group(
        db, group_id, current_user.id
    )
    async with rule_commit_locks(affected_capture_rule_ids):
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
        await db.commit()
        message_engine.invalidate_entity_cache(group_id=group_id)
    for rid in affected_capture_rule_ids:
        await remove_capture_rule_job(rid)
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
