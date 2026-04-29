from fastapi import APIRouter, Depends, Query
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.security import get_current_admin_user
from app.db.session import get_db
from app.models.admin_user import AdminUser
from app.models.account import AccountType
from app.schemas.account import (
    AccountCreate,
    AccountListResponse,
    AccountProfileUpdate,
    AccountSecretUpdate,
    AccountUpdate,
    VerifyCodeRequest,
)
from app.schemas.account_secret_audit_log import AccountSecretAuditLogListResponse
from app.services.account_service import AccountService
from app.models.account_secret_audit_log import AccountSecretType
from app.services.account_secret_audit_log_service import AccountSecretAuditLogService
from app.workers.bot_poller import refresh_bot_pollers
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
    total = len(items)
    return success_response(
        AccountListResponse(
            items=[AccountService.to_out(a) for a in items],
            total=total,
        ).model_dump()
    )


@router.get("/secret-audit-logs")
async def list_account_secret_audit_logs(
    skip: int = Query(default=0, ge=0),
    limit: int = Query(default=20, ge=1, le=200),
    account_id: int | None = None,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    items = await AccountSecretAuditLogService.get_all(
        db,
        owner_user_id=current_user.id,
        skip=skip,
        limit=limit,
        account_id=account_id,
    )
    total = await AccountSecretAuditLogService.count(
        db,
        owner_user_id=current_user.id,
        account_id=account_id,
    )
    return success_response(
        AccountSecretAuditLogListResponse(
            items=[AccountSecretAuditLogService.to_out(item) for item in items],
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
        bot_token=body.bot_token,
    )
    account.api_id = body.api_id
    if (body.api_hash or "").strip():
        account.api_hash = AccountService._encrypt_api_hash(body.api_hash)
    await db.flush()
    if account.account_type == AccountType.BOT:
        await db.commit()
        await refresh_bot_pollers()
    fresh_account = await AccountService.get_by_id(db, account.id, current_user.id)
    return success_response(AccountService.to_out(fresh_account or account).model_dump())


@router.get("/{account_id}")
async def get_account(
    account_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    account = await AccountService.get_by_id(db, account_id, current_user.id)
    if not account:
        return error_response("Account not found")
    return success_response(AccountService.to_out(account).model_dump())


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
    if account.account_type == AccountType.BOT:
        await db.commit()
        await refresh_bot_pollers()
    fresh_account = await AccountService.get_by_id(db, account.id, current_user.id)
    return success_response(AccountService.to_out(fresh_account or account).model_dump())


@router.put("/{account_id}/profile")
async def update_account_profile(
    account_id: int,
    body: AccountProfileUpdate,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    account = await AccountService.update(
        db, account_id, current_user.id, **body.model_dump(exclude_none=True)
    )
    if not account:
        return error_response("Account not found")
    if account.account_type == AccountType.BOT:
        await db.commit()
        await refresh_bot_pollers()
    fresh_account = await AccountService.get_by_id(db, account.id, current_user.id)
    return success_response(AccountService.to_out(fresh_account or account).model_dump())


@router.put("/{account_id}/secrets")
async def update_account_secrets(
    account_id: int,
    body: AccountSecretUpdate,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    account = await AccountService.get_by_id(db, account_id, current_user.id)
    if not account:
        return error_response("Account not found")

    payload = body.model_dump(exclude_none=True)
    if account.account_type == AccountType.USER:
        allowed_keys = {"api_id", "api_hash"}
        secret_type = AccountSecretType.API_CREDENTIALS
    else:
        allowed_keys = {"bot_token"}
        secret_type = AccountSecretType.BOT_TOKEN
    filtered_payload = {key: value for key, value in payload.items() if key in allowed_keys}
    if not filtered_payload:
        return error_response("No valid secret fields provided")

    updated_account = await AccountService.update(
        db,
        account_id,
        current_user.id,
        **filtered_payload,
    )
    if not updated_account:
        return error_response("Account not found")
    await AccountSecretAuditLogService.create(
        db,
        owner_user_id=current_user.id,
        account_id=updated_account.id,
        account_type=updated_account.account_type,
        secret_type=secret_type,
        updated_fields=sorted(filtered_payload.keys()),
    )
    if updated_account.account_type == AccountType.BOT:
        await db.commit()
        await refresh_bot_pollers()
    fresh_account = await AccountService.get_by_id(db, updated_account.id, current_user.id)
    return success_response(AccountService.to_out(fresh_account or updated_account).model_dump())


@router.delete("/{account_id}")
async def delete_account(
    account_id: int,
    current_user: AdminUser = Depends(get_current_admin_user),
    db: AsyncSession = Depends(get_db),
):
    account = await AccountService.get_by_id(db, account_id, current_user.id)
    if not account:
        return error_response("Account not found")
    deleted = await AccountService.delete(db, account_id, current_user.id)
    if not deleted:
        return error_response("Account not found")
    if account.account_type == AccountType.BOT:
        await db.commit()
        await refresh_bot_pollers()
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
    return success_response(AccountService.to_out(account).model_dump())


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
