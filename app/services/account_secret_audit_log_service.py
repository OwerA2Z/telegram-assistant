from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from app.models.account import Account
from app.models.account_secret_audit_log import AccountSecretAuditLog


class AccountSecretAuditLogService:
    @staticmethod
    async def create(
        db: AsyncSession,
        owner_user_id: int,
        account_id: int,
        account_type: str,
        secret_type: str,
        updated_fields: list[str],
    ) -> AccountSecretAuditLog:
        # 审计日志只保留“改了哪些字段”，不保留字段值，避免敏感数据二次落库。
        log = AccountSecretAuditLog(
            owner_user_id=owner_user_id,
            account_id=account_id,
            account_type=account_type,
            secret_type=secret_type,
            updated_fields=",".join(updated_fields),
        )
        db.add(log)
        await db.flush()
        return log

    @staticmethod
    async def get_all(
        db: AsyncSession,
        owner_user_id: int,
        skip: int = 0,
        limit: int = 20,
        account_id: int | None = None,
    ) -> list[AccountSecretAuditLog]:
        stmt = (
            select(AccountSecretAuditLog)
            .options(selectinload(AccountSecretAuditLog.account))
            .where(AccountSecretAuditLog.owner_user_id == owner_user_id)
            .order_by(AccountSecretAuditLog.id.desc())
            .offset(skip)
            .limit(limit)
        )
        if account_id is not None:
            stmt = stmt.where(AccountSecretAuditLog.account_id == account_id)
        result = await db.execute(stmt)
        return list(result.scalars().all())

    @staticmethod
    async def count(
        db: AsyncSession,
        owner_user_id: int,
        account_id: int | None = None,
    ) -> int:
        stmt = select(func.count(AccountSecretAuditLog.id)).where(
            AccountSecretAuditLog.owner_user_id == owner_user_id
        )
        if account_id is not None:
            stmt = stmt.where(AccountSecretAuditLog.account_id == account_id)
        result = await db.execute(stmt)
        return result.scalar() or 0

    @staticmethod
    def to_out(log: AccountSecretAuditLog):
        account = log.account if isinstance(log.account, Account) else None
        updated_fields = [item for item in (log.updated_fields or "").split(",") if item]
        return {
            "id": log.id,
            "account_id": log.account_id,
            "account_name": account.name if account else "",
            "account_type": log.account_type,
            "secret_type": log.secret_type,
            "updated_fields": updated_fields,
            "created_at": log.created_at,
        }
