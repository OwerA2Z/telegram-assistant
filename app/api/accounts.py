from fastapi import APIRouter, Depends, Query
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.security import get_current_admin_user
from app.db.session import get_db
from app.models.admin_user import AdminUser
from app.schemas.account import (
    AccountCreate,
    AccountListResponse,
    AccountOut,
    AccountUpdate,
    VerifyCodeRequest,
)
from app.services.account_service import AccountService
from app.utils.response import error_response, success_response

router = APIRouter(prefix="/api/accounts", tags=["Accounts"])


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
    return success_response(
        AccountListResponse(
            items=[AccountOut.model_validate(a) for a in items],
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
    )
    fresh_account = await AccountService.get_by_id(db, account.id, current_user.id)
    return success_response(AccountOut.model_validate(fresh_account or account).model_dump())


@router.get("/{account_id}")
async def get_account(
    account_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    account = await AccountService.get_by_id(db, account_id, current_user.id)
    if not account:
        return error_response("Account not found")
    return success_response(AccountOut.model_validate(account).model_dump())


@router.put("/{account_id}")
async def update_account(
    account_id: int,
    body: AccountUpdate,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    account = await AccountService.update(
        db, account_id, current_user.id, **body.model_dump(exclude_none=True)
    )
    if not account:
        return error_response("Account not found")
    fresh_account = await AccountService.get_by_id(db, account.id, current_user.id)
    return success_response(AccountOut.model_validate(fresh_account or account).model_dump())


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
    return success_response(AccountOut.model_validate(account).model_dump())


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
