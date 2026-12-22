from fastapi import APIRouter, Depends, Query
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.security import get_current_admin_user
from app.db.session import get_db
from app.models.account import Account
from app.models.account_exclusive_lock import AccountExclusiveLock
from app.models.admin_user import AdminUser
from app.schemas.account import (
    AccountCreate,
    AccountListResponse,
    AccountLockOut,
    AccountOut,
    AccountUpdate,
    VerifyCodeRequest,
)
from app.services.account_lock_service import AccountLockService
from app.services.account_selector_service import (
    parse_account_custom_vars,
    parse_account_tags,
)
from app.services.account_service import AccountService
from app.utils.response import error_response, success_response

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
        phone=account.phone,
        status=account.status,
        is_active=bool(account.is_active),
        tags=parse_account_tags(account),
        custom_vars=parse_account_custom_vars(account),
        active_lock=_build_lock_out(active_lock) if active_lock else None,
        created_at=account.created_at,
        updated_at=account.updated_at,
    )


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
    # R07：改用 exclude_unset=True 支持显式清空可空字段
    account = await AccountService.update(
        db, account_id, current_user.id, **body.model_dump(exclude_unset=True)
    )
    if not account:
        return error_response("Account not found")
    fresh_account = await AccountService.get_by_id(db, account.id, current_user.id)
    locks_map = await AccountLockService.get_active_locks_map(db, current_user.id)
    target = fresh_account or account
    return success_response(_build_account_out(target, locks_map.get(target.id)).model_dump())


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
    return success_response({"account_id": account_id}, message=msg)


@router.delete("/{account_id}")
async def delete_account(
    account_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    deleted = await AccountService.delete(db, account_id, current_user.id)
    if not deleted:
        return error_response("Account not found")
    return success_response(message="Account deleted")


@router.post("/{account_id}/send-code")
async def send_login_code(
    account_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    result = await AccountService.send_login_code(db, account_id, current_user.id)
    return success_response(result) if result["success"] else error_response(result.get("message", ""))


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
    if result.get("need_2fa"):
        return error_response(result.get("message", ""), {"need_2fa": True})
    if not result.get("success"):
        return error_response(result.get("message", ""))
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
    return success_response(result)


@router.post("/{account_id}/logout")
async def logout_account(
    account_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    result = await AccountService.logout(db, account_id, current_user.id)
    return success_response(result) if result["success"] else error_response(result["message"])
