from fastapi import APIRouter, Depends, Query
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.security import get_current_admin_user
from app.db.session import get_db, make_session_factory
from app.models.account import Account
from app.models.account_exclusive_lock import AccountExclusiveLock
from app.models.admin_user import AdminUser
from app.models.task import Task
from app.models.task_set_account import TaskSetAccount
from app.schemas.account import (
    AccountCreate,
    AccountListResponse,
    AccountLockOut,
    AccountOut,
    AccountUpdate,
    VerifyCodeRequest,
)
from app.services.account_lock_service import (
    AccountLockService,
    lock_db_rows_in_order,
    three_level_serial_guard,
)
from app.services.account_selector_service import (
    parse_account_custom_vars,
    parse_account_tags,
)
from app.services.account_service import AccountService
from app.services.message_engine import message_engine
from app.services.transcript_capture_service import (
    TranscriptCaptureService,
    rule_commit_locks,
)
from app.utils.response import error_response, success_response
from app.workers.scheduler import reconcile_task_jobs, remove_capture_rule_job

router = APIRouter(prefix="/api/accounts", tags=["Accounts"])


def _build_lock_out(lock: AccountExclusiveLock) -> AccountLockOut:
    return AccountLockOut(
        id=lock.id,
        account_id=lock.account_id,
        account_name=(
            lock.account.name or lock.account.phone
            if getattr(lock, "account", None)
            else None
        ),
        lock_mode=lock.lock_mode,
        holder_type=lock.holder_type,
        holder_id=lock.holder_id,
        lock_token=lock.lock_token,
        acquired_at=lock.acquired_at,
        expires_at=lock.expires_at,
    )


def _build_account_out(
    account: Account,
    active_lock: AccountExclusiveLock | None = None,
) -> AccountOut:
    return AccountOut(
        id=account.id,
        account_type=account.account_type,
        name=account.name,
        username=account.username,
        phone=account.phone,
        status=account.status,
        is_active=bool(account.is_active),
        risk_paused=bool(getattr(account, "risk_paused", False)),
        risk_paused_reason=getattr(account, "risk_paused_reason", None),
        risk_paused_at=getattr(account, "risk_paused_at", None),
        tags=parse_account_tags(account),
        custom_vars=parse_account_custom_vars(account),
        active_lock=_build_lock_out(active_lock) if active_lock else None,
        created_at=account.created_at,
        updated_at=account.updated_at,
    )


async def _collect_account_lock_targets(
    db: AsyncSession, account_id: int
) -> tuple[list[int], list[int]]:
    # 使用独立短会话只读探测锁锚点，避免污染请求会话或导致 current_user 过期，也不在等锁前持有旧快照
    async with make_session_factory(db)() as peek_db:
        set_ids = list(
            (
                await peek_db.execute(
                    select(TaskSetAccount.task_set_id).where(
                        TaskSetAccount.account_id == account_id
                    )
                )
            ).scalars().all()
        )
        task_ids = list(
            (
                await peek_db.execute(
                    select(Task.id).where(
                        Task.account_id == account_id,
                        Task.account_selector_json.is_(None),
                    )
                )
            ).scalars().all()
        )
    return set_ids, task_ids


@router.get("")
async def list_accounts(
    skip: int = Query(default=0, ge=0),
    limit: int = Query(default=20, ge=1, le=200),
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    items = await AccountService.get_all(
        db,
        owner_user_id=current_user.id,
        skip=skip,
        limit=limit,
    )
    total = await AccountService.count(db, owner_user_id=current_user.id)
    locks_map = await AccountLockService.get_active_locks_map(db, current_user.id)
    return success_response(
        AccountListResponse(
            items=[_build_account_out(a, locks_map.get(a.id)) for a in items],
            total=total,
        ).model_dump()
    )


@router.post("")
async def create_account(
    body: AccountCreate,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    account = await AccountService.create(
        db,
        owner_user_id=current_user.id,
        account_type=body.account_type,
        name=body.name,
        username=body.username,
        phone=body.phone,
        api_id=body.api_id,
        api_hash=body.api_hash,
        tags=body.tags,
        custom_vars=body.custom_vars,
    )
    fresh_account = await AccountService.get_by_id(db, account.id, current_user.id)
    return success_response(_build_account_out(fresh_account or account).model_dump())


# R08：静态子路由 /locks 必须注册在 /{account_id} 之前
@router.get("/locks")
async def list_account_locks(
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    locks = await AccountLockService.list_active_locks(db, current_user.id)
    return success_response(
        {
            "items": [_build_lock_out(lock).model_dump() for lock in locks],
            "total": len(locks),
        }
    )


@router.get("/{account_id}")
async def get_account(
    account_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    account = await AccountService.get_by_id(db, account_id, current_user.id)
    if not account:
        return error_response("Account not found")
    locks_map = await AccountLockService.get_active_locks_map(db, current_user.id)
    return success_response(_build_account_out(account, locks_map.get(account.id)).model_dump())


@router.put("/{account_id}")
async def update_account(
    account_id: int,
    body: AccountUpdate,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    updates = body.model_dump(exclude_unset=True)
    set_ids, task_ids = await _collect_account_lock_targets(db, account_id)
    affected_task_ids: list[int] = []
    async with three_level_serial_guard(
        account_ids=[account_id], task_set_ids=set_ids, task_ids=task_ids
    ):
        await lock_db_rows_in_order(
            db, account_ids=[account_id], task_set_ids=set_ids, task_ids=task_ids
        )
        existing = await AccountService.get_by_id(db, account_id, current_user.id)
        if not existing:
            return error_response("Account not found")
        was_active = bool(existing.is_active)
        account = await AccountService.update(
            db, account_id, current_user.id, **updates
        )
        if not account:
            return error_response("Account not found")
        # D05：手动关闭 is_active (True -> False) 立即取消待发队列并暂停单账号任务（不写 risk_paused）；
        # False -> True 绝不清 risk_paused 也不自动复活任务。
        if was_active and not account.is_active:
            affected_task_ids = await AccountService.sync_tasks_for_account_state(
                db,
                account,
                manual_deactivated=True,
                reason="账号已手动停用，待发队列与调度已止血",
            )
        await db.commit()

    if affected_task_ids:
        reconcile_res = await reconcile_task_jobs(
            affected_task_ids, db_factory=make_session_factory(db)
        )
        if not reconcile_res.ok:
            fresh_account = await AccountService.get_by_id(db, account.id, current_user.id)
            locks_map = await AccountLockService.get_active_locks_map(db, current_user.id)
            target = fresh_account or account
            return error_response(
                "账号配置已保存，但关联任务调度对账部分失败，请对对应集合点击「重新同步」或重启调度器",
                data={
                    "account": _build_account_out(target, locks_map.get(target.id)).model_dump(),
                    "scheduler_sync_failed": True,
                    "failed_task_ids": reconcile_res.failed_task_ids,
                    "errors": reconcile_res.errors,
                    "recovery_hint": "请针对失败任务所属集合点击「重新同步」或调用 POST /api/task-sets/{id}/sync",
                },
            )

    fresh_account = await AccountService.get_by_id(db, account.id, current_user.id)
    locks_map = await AccountLockService.get_active_locks_map(db, current_user.id)
    target = fresh_account or account
    return success_response(_build_account_out(target, locks_map.get(target.id)).model_dump())


@router.post("/{account_id}/clear-risk")
async def clear_account_risk(
    account_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    set_ids, task_ids = await _collect_account_lock_targets(db, account_id)
    async with three_level_serial_guard(
        account_ids=[account_id], task_set_ids=set_ids, task_ids=task_ids
    ):
        await lock_db_rows_in_order(
            db, account_ids=[account_id], task_set_ids=set_ids, task_ids=task_ids
        )
        ok, msg, account = await AccountService.clear_risk(db, account_id, current_user.id)
        if not ok:
            return error_response(msg)
        await db.commit()
    locks_map = await AccountLockService.get_active_locks_map(db, current_user.id)
    return success_response(
        _build_account_out(account, locks_map.get(account.id)).model_dump(),
        message=msg,
    )


@router.delete("/{account_id}/lock")
async def force_release_account_lock(
    account_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    ok, msg = await AccountLockService.force_release_account_lock(
        db, current_user.id, account_id
    )
    if not ok:
        return error_response(msg)
    from app.workers.task_executor import task_executor

    task_executor.notify_wakeup()
    return success_response({"account_id": account_id}, message=msg)


@router.delete("/{account_id}")
async def delete_account(
    account_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    set_ids, task_ids = await _collect_account_lock_targets(db, account_id)
    affected_task_ids: list[int] = []
    affected_capture_rule_ids: list[int] = []
    async with three_level_serial_guard(
        account_ids=[account_id], task_set_ids=set_ids, task_ids=task_ids
    ):
        await lock_db_rows_in_order(
            db, account_ids=[account_id], task_set_ids=set_ids, task_ids=task_ids
        )
        affected_capture_rule_ids = await TranscriptCaptureService.get_rule_ids_by_account(
            db, account_id, current_user.id
        )
        async with rule_commit_locks(affected_capture_rule_ids):
            deleted, affected_task_ids = await AccountService.delete_with_cleanup(
                db, account_id, current_user.id
            )
            if not deleted:
                return error_response("Account not found")
            await db.commit()
            message_engine.invalidate_entity_cache(account_id=account_id)

    for rid in affected_capture_rule_ids:
        await remove_capture_rule_job(rid)

    if affected_task_ids:
        reconcile_res = await reconcile_task_jobs(
            affected_task_ids, db_factory=make_session_factory(db)
        )
        if not reconcile_res.ok:
            return error_response(
                "账号已删除，但部分关联调度任务移除失败，请重试对账或重启调度器",
                data={
                    "deleted": True,
                    "scheduler_sync_failed": True,
                    "failed_task_ids": reconcile_res.failed_task_ids,
                    "errors": reconcile_res.errors,
                    "recovery_hint": "请确认失败任务 ID 并重启调度器清理孤儿 Job",
                },
            )
    return success_response(message="Account deleted")


@router.post("/{account_id}/send-code")
async def send_login_code(
    account_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    result = await AccountService.send_login_code(db, account_id, current_user.id)
    affected_task_ids = result.pop("_affected_task_ids", [])
    if not result.get("success"):
        return error_response(result.get("message", ""))
    if affected_task_ids:
        reconcile_res = await reconcile_task_jobs(
            affected_task_ids, db_factory=make_session_factory(db)
        )
        if not reconcile_res.ok:
            return error_response(
                "验证码已发送，但关联受管任务调度暂停对账部分失败，请对对应集合点击「重新同步」",
                data={
                    **result,
                    "scheduler_sync_failed": True,
                    "failed_task_ids": reconcile_res.failed_task_ids,
                    "errors": reconcile_res.errors,
                    "recovery_hint": "请针对失败任务所属集合点击「重新同步」",
                },
            )
    return success_response(result)


@router.post("/{account_id}/verify-code")
async def verify_login_code(
    account_id: int,
    body: VerifyCodeRequest,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    result = await AccountService.verify_code(
        db, account_id, current_user.id, body.code, body.password
    )
    affected_task_ids = result.pop("_affected_task_ids", [])
    if result.get("need_2fa"):
        return error_response(result.get("message", ""), {"need_2fa": True})
    if not result.get("success"):
        return error_response(result.get("message", ""))
    if affected_task_ids:
        reconcile_res = await reconcile_task_jobs(
            affected_task_ids, db_factory=make_session_factory(db)
        )
        if not reconcile_res.ok:
            account = await AccountService.get_by_id(db, account_id, current_user.id)
            locks_map = await AccountLockService.get_active_locks_map(db, current_user.id)
            return error_response(
                "登录已成功，但部分预绑定受管任务调度对账失败，请在任务集合页点击「重新同步」",
                data={
                    "account": _build_account_out(account, locks_map.get(account.id)).model_dump()
                    if account
                    else None,
                    "scheduler_sync_failed": True,
                    "failed_task_ids": reconcile_res.failed_task_ids,
                    "errors": reconcile_res.errors,
                    "recovery_hint": "请针对失败任务所属集合点击「重新同步」",
                },
            )
    account = await AccountService.get_by_id(db, account_id, current_user.id)
    locks_map = await AccountLockService.get_active_locks_map(db, current_user.id)
    return success_response(_build_account_out(account, locks_map.get(account.id)).model_dump())


@router.post("/{account_id}/check-status")
async def check_account_status(
    account_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    result = await AccountService.check_status(db, account_id, current_user.id)
    affected_task_ids = result.pop("_affected_task_ids", [])
    if affected_task_ids:
        reconcile_res = await reconcile_task_jobs(
            affected_task_ids, db_factory=make_session_factory(db)
        )
        if not reconcile_res.ok:
            return error_response(
                "账号状态已更新，但关联受管任务调度对账部分失败，请点击「重新同步」恢复",
                data={
                    **result,
                    "scheduler_sync_failed": True,
                    "failed_task_ids": reconcile_res.failed_task_ids,
                    "errors": reconcile_res.errors,
                    "recovery_hint": "请针对失败任务所属集合点击「重新同步」",
                },
            )
    return success_response(result)


@router.post("/{account_id}/logout")
async def logout_account(
    account_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    result = await AccountService.logout(db, account_id, current_user.id)
    affected_task_ids = result.pop("_affected_task_ids", [])
    if not result.get("success"):
        return error_response(result["message"])
    if affected_task_ids:
        reconcile_res = await reconcile_task_jobs(
            affected_task_ids, db_factory=make_session_factory(db)
        )
        if not reconcile_res.ok:
            return error_response(
                "账号已登出，但关联受管任务调度暂停对账部分失败，请点击「重新同步」",
                data={
                    **result,
                    "scheduler_sync_failed": True,
                    "failed_task_ids": reconcile_res.failed_task_ids,
                    "errors": reconcile_res.errors,
                    "recovery_hint": "请针对失败任务所属集合点击「重新同步」",
                },
            )
    return success_response(result)
