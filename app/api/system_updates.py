from __future__ import annotations

from fastapi import APIRouter, Depends
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.security import get_current_admin_user, require_system_update_admin
from app.db.session import get_db, make_session_factory
from app.models.admin_user import AdminUser
from app.schemas.system_update import (
    SystemUpdateApplyRequest,
    SystemUpdateResetMaintenanceRequest,
)
from app.services.system_update_service import UpdaterRequestError, system_update_service
from app.utils.response import error_response, success_response

router = APIRouter(prefix="/api/system-updates", tags=["System Updates"])


@router.get("/status")
async def get_system_update_status(
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    data = await system_update_service.get_status(db, current_user)
    return success_response(data)


@router.post("/check")
async def check_system_updates(
    _: AdminUser = Depends(require_system_update_admin),
):
    try:
        data = await system_update_service.check_updates()
    except UpdaterRequestError as exc:
        return error_response(str(exc))
    return success_response(data)


@router.post("/apply")
async def apply_system_update(
    body: SystemUpdateApplyRequest,
    current_user: AdminUser = Depends(require_system_update_admin),
    db: AsyncSession = Depends(get_db),
):
    try:
        data = await system_update_service.apply_update(
            db,
            current_user,
            expected_target_sha=body.expected_target_sha,
            expected_target_tag=body.expected_target_tag,
            wait_for_drain=body.wait_for_drain,
            db_factory=make_session_factory(db),
        )
    except UpdaterRequestError as exc:
        return error_response(str(exc))
    return success_response(data, message=data.get("message", ""))


@router.post("/cancel-drain")
async def cancel_system_update_drain(
    _: AdminUser = Depends(require_system_update_admin),
):
    ok, msg = await system_update_service.cancel_drain()
    if not ok:
        return error_response(msg)
    return success_response({"cancelled": True}, message=msg)


@router.post("/reset-maintenance")
async def reset_system_update_maintenance(
    body: SystemUpdateResetMaintenanceRequest,
    _: AdminUser = Depends(require_system_update_admin),
):
    ok, msg = await system_update_service.reset_maintenance(confirm=body.confirm)
    if not ok:
        return error_response(msg)
    return success_response({"maintenance_state": "idle"}, message=msg)


@router.get("/history")
async def get_system_update_history(
    _: AdminUser = Depends(require_system_update_admin),
):
    try:
        items = await system_update_service.get_history()
    except UpdaterRequestError as exc:
        return error_response(str(exc))
    return success_response({"items": items, "total": len(items)})


# 静态路由均注册在 /jobs/{job_id} 之前（无 /jobs/latest 外部路由，避免 404 鉴权歧义）
@router.get("/jobs/{job_id}")
async def get_system_update_job(
    job_id: str,
    _: AdminUser = Depends(require_system_update_admin),
):
    try:
        data = await system_update_service.get_job(job_id)
    except UpdaterRequestError as exc:
        return error_response(str(exc))
    return success_response(data)
