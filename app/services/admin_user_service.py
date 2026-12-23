from datetime import datetime, timezone
from typing import Optional

from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.passwords import hash_password, verify_password
from app.models.admin_user import AdminUser

DEFAULT_ADMIN_USERNAME = "admin"
DEFAULT_ADMIN_PASSWORD = "admin123"


class AdminUserService:
    @staticmethod
    def is_using_default_password(user: Optional[AdminUser]) -> bool:
        """仅当默认管理员账号仍使用内置弱密码 admin123 时返回 True。"""
        if user is None:
            return False
        configured_admin = (get_settings().ADMIN_USERNAME or DEFAULT_ADMIN_USERNAME).strip()
        if user.username not in {DEFAULT_ADMIN_USERNAME, configured_admin}:
            return False
        return verify_password(DEFAULT_ADMIN_PASSWORD, user.password_hash)
    @staticmethod
    async def get_all(
        db: AsyncSession,
        skip: int = 0,
        limit: int = 100,
    ) -> list[AdminUser]:
        result = await db.execute(
            select(AdminUser)
            .offset(skip)
            .limit(limit)
            .order_by(AdminUser.id.desc())
        )
        return list(result.scalars().all())

    @staticmethod
    async def count(db: AsyncSession) -> int:
        result = await db.execute(select(func.count(AdminUser.id)))
        return result.scalar() or 0

    @staticmethod
    async def get_by_id(db: AsyncSession, user_id: int) -> Optional[AdminUser]:
        result = await db.execute(select(AdminUser).where(AdminUser.id == user_id))
        return result.scalar_one_or_none()

    @staticmethod
    async def get_by_username(db: AsyncSession, username: str) -> Optional[AdminUser]:
        result = await db.execute(
            select(AdminUser).where(AdminUser.username == username)
        )
        return result.scalar_one_or_none()

    @staticmethod
    async def create(
        db: AsyncSession,
        username: str,
        password: str,
        is_active: bool = True,
    ) -> AdminUser:
        user = AdminUser(
            username=username.strip(),
            password_hash=hash_password(password),
            is_active=is_active,
        )
        db.add(user)
        await db.flush()
        return user

    @staticmethod
    async def set_password(
        db: AsyncSession,
        user_id: int,
        password: str,
    ) -> Optional[AdminUser]:
        user = await AdminUserService.get_by_id(db, user_id)
        if not user:
            return None
        user.password_hash = hash_password(password)
        await db.flush()
        return user

    @staticmethod
    async def set_active(
        db: AsyncSession,
        user_id: int,
        is_active: bool,
    ) -> Optional[AdminUser]:
        user = await AdminUserService.get_by_id(db, user_id)
        if not user:
            return None
        user.is_active = is_active
        await db.flush()
        return user

    @staticmethod
    async def authenticate(
        db: AsyncSession,
        username: str,
        password: str,
    ) -> Optional[AdminUser]:
        user = await AdminUserService.get_by_username(db, username.strip())
        if not user or not user.is_active:
            return None
        if not verify_password(password, user.password_hash):
            return None
        user.last_login_at = datetime.now(timezone.utc)
        await db.flush()
        return user

    @staticmethod
    async def ensure_bootstrap_admin(
        db: AsyncSession,
        username: str,
        password: str,
    ) -> Optional[AdminUser]:
        username = (username or "").strip()
        password = password or ""
        if not username or not password:
            return None

        if await AdminUserService.count(db) > 0:
            return await AdminUserService.get_by_username(db, username)

        return await AdminUserService.create(db, username=username, password=password)

    @staticmethod
    async def backfill_owned_resources(db: AsyncSession, owner_user_id: int) -> None:
        # 历史数据在首次引入多后台用户能力时统一归属给首个迁移管理员。
        statements = [
            text(
                "UPDATE accounts SET owner_user_id = :owner_user_id "
                "WHERE owner_user_id IS NULL"
            ),
            text(
                "UPDATE groups SET owner_user_id = :owner_user_id "
                "WHERE owner_user_id IS NULL"
            ),
            text(
                "UPDATE tasks SET owner_user_id = :owner_user_id "
                "WHERE owner_user_id IS NULL"
            ),
            text(
                "UPDATE message_logs AS logs "
                "SET owner_user_id = COALESCE("
                "    (SELECT owner_user_id FROM tasks WHERE tasks.id = logs.task_id),"
                "    (SELECT owner_user_id FROM accounts WHERE accounts.id = logs.account_id),"
                "    (SELECT owner_user_id FROM groups WHERE groups.id = logs.group_id),"
                "    :owner_user_id"
                ") "
                "WHERE logs.owner_user_id IS NULL"
            ),
        ]
        for statement in statements:
            await db.execute(statement, {"owner_user_id": owner_user_id})
