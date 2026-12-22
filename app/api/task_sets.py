from __future__ import annotations

from fastapi import APIRouter, Depends, Query
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.security import get_current_admin_user
from app.db.session import get_db, make_session_factory
from app.models.admin_user import AdminUser
from app.schemas.task_set import (
    TaskSetAccountBindingUpdate,
    TaskSetAccountsReplaceRequest,
    TaskSetCreateRequest,
    TaskSetItemInput,
    TaskSetItemsReplaceRequest,
    TaskSetListResponse,
    TaskSetOverridesReplaceRequest,
    TaskSetPreviewRequest,
    TaskSetStatusRequest,
    TaskSetUpdateRequest,
)
from app.services.task_set_service import TaskSetService, TaskSetValidationError
from app.utils.response import error_response, success_response
from app.workers.scheduler import reconcile_task_jobs

router = APIRouter(prefix="/api/task-sets", tags=["TaskSets"])


async def _reconcile_and_respond(
    db: AsyncSession,
    owner_user_id: int,
    set_id: int,
    affected_task_ids: list[int],
    *,
    success_msg: str = "",
):
    reconcile_res = await reconcile_task_jobs(
        affected_task_ids, db_factory=make_session_factory(db)
    )
    db.expire_all()
    fresh = await TaskSetService.get_owned_set(db, set_id, owner_user_id)
    detail_data = (
        (await TaskSetService.build_detail(db, fresh)).model_dump()
        if fresh is not None
        else None
    )
    if not reconcile_res.ok:
        return error_response(
            "配置已保存，但调度器同步部分失败，请点击「重新同步」恢复",
            data={
                "task_set": detail_data,
                "scheduler_sync_failed": True,
                "failed_task_ids": reconcile_res.failed_task_ids,
                "errors": reconcile_res.errors,
            },
        )
    return success_response(detail_data, message=success_msg)


# 静态路由 /preview 必须注册在 /{set_id} 之前
@router.post("/preview")
async def preview_task_set(
    body: TaskSetPreviewRequest,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    try:
        res = await TaskSetService.preview(db, current_user.id, body)
    except (TaskSetValidationError, ValueError) as exc:
        return error_response(str(exc))
    return success_response(res.model_dump())


@router.get("")
async def list_task_sets(
    skip: int = Query(default=0, ge=0),
    limit: int = Query(default=20, ge=1, le=200),
    is_active: bool | None = None,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    items, total = await TaskSetService.list_sets(
        db, current_user.id, skip=skip, limit=limit, is_active=is_active
    )
    return success_response(TaskSetListResponse(items=items, total=total).model_dump())


@router.post("")
async def create_task_set(
    body: TaskSetCreateRequest,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    try:
        task_set, affected_ids = await TaskSetService.create_set(db, current_user.id, body)
    except (TaskSetValidationError, ValueError) as exc:
        return error_response(str(exc))
    return await _reconcile_and_respond(
        db, current_user.id, task_set.id, affected_ids, success_msg="任务集合创建成功"
    )


@router.get("/{set_id}")
async def get_task_set(
    set_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    task_set = await TaskSetService.get_owned_set(db, set_id, current_user.id)
    if not task_set:
        return error_response("任务集合不存在")
    detail = await TaskSetService.build_detail(db, task_set)
    return success_response(detail.model_dump())


@router.put("/{set_id}")
async def update_task_set(
    set_id: int,
    body: TaskSetUpdateRequest,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    try:
        task_set, affected_ids = await TaskSetService.update_set(
            db, current_user.id, set_id, body
        )
    except (TaskSetValidationError, ValueError) as exc:
        return error_response(str(exc))
    if not task_set:
        return error_response("任务集合不存在")
    return await _reconcile_and_respond(
        db, current_user.id, task_set.id, affected_ids, success_msg="任务集合已更新"
    )


@router.post("/{set_id}/status")
async def set_task_set_status(
    set_id: int,
    body: TaskSetStatusRequest,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    """CR-05 幂等目标态启停（显式 is_active: bool，同值重放不反转）。"""
    try:
        task_set, affected_ids = await TaskSetService.set_status(
            db, current_user.id, set_id, is_active=body.is_active
        )
    except (TaskSetValidationError, ValueError) as exc:
        return error_response(str(exc))
    if not task_set:
        return error_response("任务集合不存在")
    return await _reconcile_and_respond(
        db,
        current_user.id,
        task_set.id,
        affected_ids,
        success_msg="任务集合已启用" if body.is_active else "任务集合已停用",
    )


@router.delete("/{set_id}")
async def delete_task_set(
    set_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    deleted, affected_ids = await TaskSetService.delete_set(db, current_user.id, set_id)
    if not deleted:
        return error_response("任务集合不存在")
    reconcile_res = await reconcile_task_jobs(
        affected_ids, db_factory=make_session_factory(db)
    )
    if not reconcile_res.ok:
        return error_response(
            "任务集合已删除，但部分调度任务移除失败，请按失败 ID 重试或重启调度器",
            data={
                "deleted": True,
                "scheduler_sync_failed": True,
                "failed_task_ids": reconcile_res.failed_task_ids,
                "errors": reconcile_res.errors,
            },
        )
    return success_response({"deleted": True}, message="任务集合已删除")


@router.put("/{set_id}/items")
async def replace_task_set_items(
    set_id: int,
    body: TaskSetItemsReplaceRequest,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    try:
        task_set, affected_ids = await TaskSetService.replace_items(
            db, current_user.id, set_id, body.items
        )
    except (TaskSetValidationError, ValueError) as exc:
        return error_response(str(exc))
    if not task_set:
        return error_response("任务集合不存在")
    return await _reconcile_and_respond(
        db, current_user.id, task_set.id, affected_ids, success_msg="命令项已同步"
    )


@router.post("/{set_id}/items")
async def add_task_set_item(
    set_id: int,
    body: TaskSetItemInput,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    try:
        task_set, affected_ids = await TaskSetService.add_item(
            db, current_user.id, set_id, body
        )
    except (TaskSetValidationError, ValueError) as exc:
        return error_response(str(exc))
    if not task_set:
        return error_response("任务集合不存在")
    return await _reconcile_and_respond(
        db, current_user.id, task_set.id, affected_ids, success_msg="命令项已添加"
    )


@router.put("/{set_id}/items/{item_id}")
async def update_task_set_item(
    set_id: int,
    item_id: int,
    body: TaskSetItemInput,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    try:
        task_set, affected_ids = await TaskSetService.update_item(
            db, current_user.id, set_id, item_id, body
        )
    except (TaskSetValidationError, ValueError) as exc:
        return error_response(str(exc))
    if not task_set:
        return error_response("任务集合不存在")
    return await _reconcile_and_respond(
        db, current_user.id, task_set.id, affected_ids, success_msg="命令项已更新"
    )


@router.delete("/{set_id}/items/{item_id}")
async def delete_task_set_item(
    set_id: int,
    item_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    try:
        task_set, affected_ids = await TaskSetService.delete_item(
            db, current_user.id, set_id, item_id
        )
    except (TaskSetValidationError, ValueError) as exc:
        return error_response(str(exc))
    if not task_set:
        return error_response("任务集合不存在")
    return await _reconcile_and_respond(
        db, current_user.id, task_set.id, affected_ids, success_msg="命令项已删除"
    )


@router.put("/{set_id}/accounts")
async def replace_task_set_accounts(
    set_id: int,
    body: TaskSetAccountsReplaceRequest,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    try:
        task_set, affected_ids = await TaskSetService.replace_accounts(
            db, current_user.id, set_id, body.accounts
        )
    except (TaskSetValidationError, ValueError) as exc:
        return error_response(str(exc))
    if not task_set:
        return error_response("任务集合不存在")
    return await _reconcile_and_respond(
        db, current_user.id, task_set.id, affected_ids, success_msg="绑定账号已同步"
    )


@router.put("/{set_id}/accounts/{account_id}")
async def update_task_set_account(
    set_id: int,
    account_id: int,
    body: TaskSetAccountBindingUpdate,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    try:
        task_set, affected_ids = await TaskSetService.update_account_binding(
            db, current_user.id, set_id, account_id, body
        )
    except (TaskSetValidationError, ValueError) as exc:
        return error_response(str(exc))
    if not task_set:
        return error_response("任务集合不存在")
    return await _reconcile_and_respond(
        db, current_user.id, task_set.id, affected_ids, success_msg="账号绑定配置已更新"
    )


@router.delete("/{set_id}/accounts/{account_id}")
async def remove_task_set_account(
    set_id: int,
    account_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    try:
        task_set, affected_ids = await TaskSetService.remove_account_binding(
            db, current_user.id, set_id, account_id
        )
    except (TaskSetValidationError, ValueError) as exc:
        return error_response(str(exc))
    if not task_set:
        return error_response("任务集合不存在")
    return await _reconcile_and_respond(
        db, current_user.id, task_set.id, affected_ids, success_msg="账号已解绑"
    )


@router.put("/{set_id}/overrides")
async def upsert_task_set_overrides(
    set_id: int,
    body: TaskSetOverridesReplaceRequest,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    try:
        task_set, affected_ids = await TaskSetService.upsert_overrides(
            db, current_user.id, set_id, body.overrides
        )
    except (TaskSetValidationError, ValueError) as exc:
        return error_response(str(exc))
    if not task_set:
        return error_response("任务集合不存在")
    return await _reconcile_and_respond(
        db, current_user.id, task_set.id, affected_ids, success_msg="个性化覆写已保存"
    )


@router.delete("/{set_id}/overrides/{account_id}/{item_id}")
async def delete_task_set_override(
    set_id: int,
    account_id: int,
    item_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    try:
        task_set, affected_ids = await TaskSetService.delete_override(
            db, current_user.id, set_id, account_id, item_id
        )
    except (TaskSetValidationError, ValueError) as exc:
        return error_response(str(exc))
    if not task_set:
        return error_response("任务集合不存在")
    return await _reconcile_and_respond(
        db, current_user.id, task_set.id, affected_ids, success_msg="已恢复继承默认规则"
    )


@router.post("/{set_id}/accounts/{account_id}/resume-risk")
async def resume_task_set_account_risk(
    set_id: int,
    account_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    try:
        task_set, affected_ids = await TaskSetService.resume_risk(
            db, current_user.id, set_id, account_id
        )
    except (TaskSetValidationError, ValueError) as exc:
        return error_response(str(exc))
    if not task_set:
        return error_response("任务集合不存在")
    return await _reconcile_and_respond(
        db, current_user.id, task_set.id, affected_ids, success_msg="已恢复该账号在本集合的调度"
    )


@router.post("/{set_id}/accounts/{account_id}/items/{item_id}/reset-failure")
async def reset_task_set_item_failure(
    set_id: int,
    account_id: int,
    item_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    try:
        task_set, affected_ids = await TaskSetService.reset_failure(
            db, current_user.id, set_id, account_id, item_id
        )
    except (TaskSetValidationError, ValueError) as exc:
        return error_response(str(exc))
    if not task_set:
        return error_response("任务集合不存在")
    return await _reconcile_and_respond(
        db, current_user.id, task_set.id, affected_ids, success_msg="已重置单项熔断并恢复调度"
    )


@router.post("/{set_id}/sync")
async def sync_task_set(
    set_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    try:
        task_set, affected_ids = await TaskSetService.sync_set(
            db, current_user.id, set_id
        )
    except (TaskSetValidationError, ValueError) as exc:
        return error_response(str(exc))
    if not task_set:
        return error_response("任务集合不存在")
    return await _reconcile_and_respond(
        db, current_user.id, task_set.id, affected_ids, success_msg="任务集合同步与对账完成"
    )
