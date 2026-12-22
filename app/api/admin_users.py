from fastapi import APIRouter, Depends, Query
from fastapi.responses import JSONResponse
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.security import (
    get_current_admin_user,
    get_update_allowed_usernames,
    is_system_update_allowed_user,
)
from app.db.session import get_db
from app.models.admin_user import AdminUser
from app.schemas.admin_user import (
    AdminUserCreate,
    AdminUserListResponse,
    AdminUserOut,
    AdminUserPasswordUpdate,
    AdminUserStatusUpdate,
)
from app.services.admin_user_service import AdminUserService
from app.utils.response import error_response, success_response

router = APIRouter(prefix="/api/admin-users", tags=["Admin Users"])


@router.get("")
async def list_admin_users(
    skip: int = Query(default=0, ge=0),
    limit: int = Query(default=20, ge=1, le=200),
    _: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    items = await AdminUserService.get_all(db, skip=skip, limit=limit)
    total = await AdminUserService.count(db)
    return success_response(
        AdminUserListResponse(
            items=[AdminUserOut.model_validate(item) for item in items],
            total=total,
        ).model_dump()
    )


@router.post("")
async def create_admin_user(
    body: AdminUserCreate,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    target_username = body.username.strip()
    # CR-08：非白名单管理员禁止抢注/创建白名单受保护管理员账号
    if (
        target_username in get_update_allowed_usernames()
        and not is_system_update_allowed_user(current_user)
    ):
        return JSONResponse(
            status_code=403,
            content=error_response("无权创建系统更新白名单受保护的管理员账号"),
        )

    existing = await AdminUserService.get_by_username(db, target_username)
    if existing:
        return error_response("用户名已存在")

    user = await AdminUserService.create(db, target_username, body.password)
    fresh_user = await AdminUserService.get_by_id(db, user.id)
    return success_response(AdminUserOut.model_validate(fresh_user or user).model_dump())


@router.put("/{user_id}/password")
async def update_admin_user_password(
    user_id: int,
    body: AdminUserPasswordUpdate,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    target_user = await AdminUserService.get_by_id(db, user_id)
    if not target_user:
        return error_response("管理员不存在")
    # CR-08：白名单受保护账号仅允许本人或白名单管理员改密，防止普通平级管理员提权接管
    if (
        target_user.username.strip() in get_update_allowed_usernames()
        and target_user.id != current_user.id
        and not is_system_update_allowed_user(current_user)
    ):
        return JSONResponse(
            status_code=403,
            content=error_response("无权修改系统更新白名单受保护管理员的密码"),
        )

    user = await AdminUserService.set_password(db, user_id, body.password)
    fresh_user = await AdminUserService.get_by_id(db, user.id)
    return success_response(AdminUserOut.model_validate(fresh_user or user).model_dump())


@router.put("/{user_id}/status")
async def update_admin_user_status(
    user_id: int,
    body: AdminUserStatusUpdate,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    target_user = await AdminUserService.get_by_id(db, user_id)
    if not target_user:
        return error_response("管理员不存在")
    # CR-08：非白名单管理员禁止停用或启用白名单受保护账号
    if (
        target_user.username.strip() in get_update_allowed_usernames()
        and not is_system_update_allowed_user(current_user)
    ):
        return JSONResponse(
            status_code=403,
            content=error_response("无权变更系统更新白名单受保护管理员的启停状态"),
        )
    if target_user.id == current_user.id and not body.is_active:
        return error_response("不能禁用当前登录账号")

    user = await AdminUserService.set_active(db, user_id, body.is_active)
    fresh_user = await AdminUserService.get_by_id(db, user_id)
    return success_response(AdminUserOut.model_validate(fresh_user or user).model_dump())
