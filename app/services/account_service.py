from typing import Optional

from loguru import logger
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.account import Account, AccountStatus, AccountType
from app.schemas.account import AccountOut
from app.services.session_store import (
    decrypt_secret_or_plaintext,
    encrypt_secret,
    is_encrypted_secret,
)
from app.services.telethon_client import telethon_manager


class AccountService:
    @staticmethod
    def _has_api_credentials(account: Account) -> bool:
        return bool(account.api_id and AccountService.get_api_hash(account))

    @staticmethod
    def _credentials_error() -> dict:
        return {"success": False, "message": "账号未配置 Telegram API ID 或 API HASH"}

    @staticmethod
    def _normalize_account_status(account_type: str, bot_token: Optional[str] = None) -> str:
        # Bot 账号没有短信登录流程，配置好 token 后即可直接参与发送与轮询。
        if account_type == AccountType.BOT:
            return AccountStatus.ACTIVE if (bot_token or "").strip() else AccountStatus.LOGGED_OUT
        return AccountStatus.PENDING_CODE

    @staticmethod
    def _encrypt_api_hash(raw_api_hash: Optional[str]) -> str:
        normalized = (raw_api_hash or "").strip()
        if not normalized:
            return ""
        return encrypt_secret(normalized)

    @staticmethod
    def _encrypt_bot_token(raw_bot_token: Optional[str]) -> Optional[str]:
        normalized = (raw_bot_token or "").strip()
        if not normalized:
            return None
        return encrypt_secret(normalized)

    @staticmethod
    def get_api_hash(account: Account) -> str:
        return decrypt_secret_or_plaintext(account.api_hash or "").strip()

    @staticmethod
    def get_bot_token(account: Account) -> str:
        return decrypt_secret_or_plaintext(account.bot_token or "").strip()

    @staticmethod
    def is_api_hash_configured(account: Account) -> bool:
        return bool(AccountService.get_api_hash(account))

    @staticmethod
    def is_bot_token_configured(account: Account) -> bool:
        return bool(AccountService.get_bot_token(account))

    @staticmethod
    def to_out(account: Account) -> AccountOut:
        return AccountOut(
            id=account.id,
            account_type=account.account_type,
            name=account.name,
            phone=account.phone,
            api_id=account.api_id,
            api_hash_configured=AccountService.is_api_hash_configured(account),
            bot_token_configured=AccountService.is_bot_token_configured(account),
            status=account.status,
            is_active=account.is_active,
            created_at=account.created_at,
            updated_at=account.updated_at,
        )

    @staticmethod
    async def encrypt_existing_secrets(db: AsyncSession) -> None:
        result = await db.execute(select(Account))
        accounts = list(result.scalars().all())
        for account in accounts:
            if account.api_hash and not is_encrypted_secret(account.api_hash):
                account.api_hash = encrypt_secret(account.api_hash.strip())
            if account.bot_token and not is_encrypted_secret(account.bot_token):
                account.bot_token = encrypt_secret(account.bot_token.strip())
        await db.flush()

    @staticmethod
    async def create(
        db: AsyncSession,
        owner_user_id: int,
        account_type: str = AccountType.USER,
        name: str = "",
        phone: Optional[str] = None,
        bot_token: Optional[str] = None,
    ) -> Account:
        account = Account(
            owner_user_id=owner_user_id,
            account_type=account_type,
            name=name,
            phone=phone,
            bot_token=AccountService._encrypt_bot_token(bot_token),
            status=AccountService._normalize_account_status(account_type, (bot_token or "").strip()),
        )
        db.add(account)
        await db.flush()
        logger.info(f"Account created: id={account.id} type={account_type}")
        return account

    @staticmethod
    async def get_by_id(
        db: AsyncSession,
        account_id: int,
        owner_user_id: Optional[int] = None,
    ) -> Optional[Account]:
        stmt = select(Account).where(Account.id == account_id)
        if owner_user_id is not None:
            stmt = stmt.where(Account.owner_user_id == owner_user_id)
        result = await db.execute(stmt)
        return result.scalar_one_or_none()

    @staticmethod
    async def get_all(
        db: AsyncSession,
        owner_user_id: int,
        skip: int = 0,
        limit: int = 100,
    ) -> list[Account]:
        result = await db.execute(
            select(Account)
            .where(Account.owner_user_id == owner_user_id)
            .offset(skip)
            .limit(limit)
            .order_by(Account.id.desc())
        )
        return list(result.scalars().all())

    @staticmethod
    async def get_active_bot_accounts(db: AsyncSession) -> list[Account]:
        result = await db.execute(
            select(Account)
            .where(
                Account.account_type == AccountType.BOT,
                Account.is_active == True,
                Account.bot_token.is_not(None),
                Account.bot_token != "",
            )
            .order_by(Account.id.asc())
        )
        return list(result.scalars().all())

    @staticmethod
    async def update(
        db: AsyncSession,
        account_id: int,
        owner_user_id: int,
        **kwargs,
    ) -> Optional[Account]:
        account = await AccountService.get_by_id(db, account_id, owner_user_id)
        if not account:
            return None
        for key, value in kwargs.items():
            if key == "api_hash":
                if value is not None:
                    normalized_api_hash = (value or "").strip()
                    if normalized_api_hash:
                        account.api_hash = AccountService._encrypt_api_hash(normalized_api_hash)
                continue
            if key == "bot_token":
                if value is not None:
                    normalized_bot_token = (value or "").strip()
                    if normalized_bot_token:
                        account.bot_token = AccountService._encrypt_bot_token(normalized_bot_token)
                continue
            if hasattr(account, key):
                setattr(account, key, value)
        if account.account_type == AccountType.BOT:
            account.status = AccountService._normalize_account_status(
                account.account_type,
                AccountService.get_bot_token(account),
            )
        await db.flush()
        return account

    @staticmethod
    async def delete(db: AsyncSession, account_id: int, owner_user_id: int) -> bool:
        account = await AccountService.get_by_id(db, account_id, owner_user_id)
        if not account:
            return False
        await db.delete(account)
        await db.flush()
        return True

    @staticmethod
    async def send_login_code(db: AsyncSession, account_id: int, owner_user_id: int) -> dict:
        account = await AccountService.get_by_id(db, account_id, owner_user_id)
        if not account or not account.phone:
            return {"success": False, "message": "Account not found or no phone number"}
        if not AccountService._has_api_credentials(account):
            return AccountService._credentials_error()

        result = await telethon_manager.send_code(
            account.phone,
            account.api_id,
            AccountService.get_api_hash(account),
        )
        account.status = AccountStatus.PENDING_CODE
        await db.flush()
        return result

    @staticmethod
    async def verify_code(
        db: AsyncSession,
        account_id: int,
        owner_user_id: int,
        code: str,
        password: str = "",
    ) -> dict:
        account = await AccountService.get_by_id(db, account_id, owner_user_id)
        if not account or not account.phone:
            return {"success": False, "message": "Account not found"}
        if not AccountService._has_api_credentials(account):
            return AccountService._credentials_error()

        result = await telethon_manager.sign_in(
            account.phone,
            account.api_id,
            code,
            password,
        )

        if result.get("need_2fa"):
            return result

        if result.get("success"):
            account.session_data = result["session_data"]
            account.status = AccountStatus.ACTIVE
            if result.get("user_info"):
                account.name = (
                    result["user_info"].get("first_name", "")
                    or account.name
                )
            await db.flush()

        return result

    @staticmethod
    async def check_status(db: AsyncSession, account_id: int, owner_user_id: int) -> dict:
        account = await AccountService.get_by_id(db, account_id, owner_user_id)
        if not account or not account.session_data:
            return {"status": "logged_out", "user_info": None}
        if not AccountService._has_api_credentials(account):
            return {
                "status": "logged_out",
                "user_info": None,
                "message": "账号未配置 Telegram API ID 或 API HASH",
            }

        status = await telethon_manager.check_status(
            account.session_data,
            account.api_id,
            AccountService.get_api_hash(account),
        )

        if status["status"] == "active":
            account.status = AccountStatus.ACTIVE
        else:
            account.status = AccountStatus.LOGGED_OUT
        await db.flush()

        return status

    @staticmethod
    async def logout(db: AsyncSession, account_id: int, owner_user_id: int) -> dict:
        account = await AccountService.get_by_id(db, account_id, owner_user_id)
        if not account:
            return {"success": False, "message": "Account not found"}

        if account.phone:
            await telethon_manager.disconnect_phone(account.phone, account.api_id)

        account.session_data = None
        account.status = AccountStatus.LOGGED_OUT
        await db.flush()

        return {"success": True, "message": "Logged out"}
