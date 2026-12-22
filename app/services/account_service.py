import json
from datetime import datetime, timezone
from typing import Optional

from loguru import logger
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.account import Account, AccountStatus, AccountType
from app.models.task import Task, TaskStatus
from app.models.task_queue_item import TaskQueueItem, TaskQueueStatus
from app.services.session_store import encrypt_secret, is_encrypted_secret
from app.services.telethon_client import telethon_manager


class AccountService:
    NON_NULLABLE_UPDATE_FIELDS = {"account_type", "name", "api_id", "api_hash", "status", "is_active"}

    @staticmethod
    def _serialize_tags(tags: Optional[list[str]]) -> str:
        if not tags:
            return "[]"
        cleaned = list(dict.fromkeys(str(t).strip() for t in tags if str(t).strip()))
        return json.dumps(cleaned, ensure_ascii=False)

    @staticmethod
    def _serialize_custom_vars(custom_vars: Optional[dict[str, str]]) -> str:
        if not custom_vars:
            return "{}"
        cleaned = {str(k).strip(): str(v) for k, v in custom_vars.items() if str(k).strip()}
        return json.dumps(cleaned, ensure_ascii=False)

    @staticmethod
    async def encrypt_existing_secrets(db: AsyncSession) -> None:
        """将历史或发布窗口写入的明文兼容字段收口为密文。"""
        result = await db.execute(select(Account))
        for account in result.scalars():
            # 无法被当前密钥解密的值视为旧明文；已加密数据保持不变，保证多次启动幂等。
            if account.api_hash and not is_encrypted_secret(account.api_hash):
                account.api_hash = encrypt_secret(account.api_hash)
        await db.flush()

    @staticmethod
    async def create(
        db: AsyncSession,
        owner_user_id: int,
        account_type: str = AccountType.USER,
        name: str = "",
        phone: Optional[str] = None,
        api_id: int = 0,
        api_hash: str = "",
        tags: Optional[list[str]] = None,
        custom_vars: Optional[dict[str, str]] = None,
    ) -> Account:
        account = Account(
            owner_user_id=owner_user_id,
            account_type=account_type,
            name=name,
            phone=phone,
            # 兼容旧账户 API 的字段仍可能写入数据库，必须在服务边界加密，
            # 不能依赖调用方自行处理。
            api_id=api_id,
            api_hash=encrypt_secret(api_hash) if api_hash else api_hash,
            tags_json=AccountService._serialize_tags(tags),
            custom_vars_json=AccountService._serialize_custom_vars(custom_vars),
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
    async def count(db: AsyncSession, owner_user_id: int) -> int:
        result = await db.execute(
            select(func.count(Account.id)).where(
                Account.owner_user_id == owner_user_id
            )
        )
        return result.scalar() or 0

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
            if key == "tags":
                account.tags_json = AccountService._serialize_tags(value)
                continue
            if key == "custom_vars":
                account.custom_vars_json = AccountService._serialize_custom_vars(value)
                continue
            if value is None and key in AccountService.NON_NULLABLE_UPDATE_FIELDS:
                continue
            if hasattr(account, key):
                # 旧 API 可以更新该兼容字段；统一在此加密，避免新增调用方
                # 绕过 API 层时把 Telegram 凭据以明文写入数据库。
                if key == "api_hash" and value:
                    value = encrypt_secret(value)
                setattr(account, key, value)
        await db.flush()
        return account

    @staticmethod
    async def deactivate_for_human_verify(
        db: AsyncSession,
        account_id: int,
        reason: str = "命中反挂机验证关键词，已自动停用账号等待人工处理",
    ) -> list[int]:
        """
        CR-01 / D03：命中反挂机关键词时在持 Redis 锁期间调用并提交：
        1. 将 Account.is_active 置为 False；
        2. 取消该账号下所有待执行 PENDING/DELAYED 队列项；
        3. 将仅绑定该单账号的活跃 Task 置为 PAUSED，返回受影响单账号任务 ID 列表。
        """
        now = datetime.now(timezone.utc)
        account = await db.get(Account, account_id)
        if account:
            account.is_active = False

        await db.execute(
            update(TaskQueueItem)
            .where(
                TaskQueueItem.account_id == account_id,
                TaskQueueItem.status.in_((TaskQueueStatus.PENDING, TaskQueueStatus.DELAYED)),
            )
            .values(
                status=TaskQueueStatus.CANCELLED,
                completed_at=now,
                last_error=reason[:4000],
            )
        )

        # 仅暂停旧单账号任务（多账号任务不连坐停用，单号被禁用后不会再入队/发送）
        single_tasks_res = await db.execute(
            select(Task).where(
                Task.account_id == account_id,
                Task.account_selector_json.is_(None),
                Task.is_active.is_(True),
                Task.status == TaskStatus.ACTIVE,
            )
        )
        paused_task_ids: list[int] = []
        for task in single_tasks_res.scalars().all():
            task.status = TaskStatus.PAUSED
            task.is_active = False
            paused_task_ids.append(task.id)

        await db.flush()
        logger.warning(
            f"Account {account_id} deactivated due to human verify: {reason}; "
            f"paused_single_tasks={paused_task_ids}"
        )
        return paused_task_ids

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

        result = await telethon_manager.send_code(account.phone)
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

        result = await telethon_manager.sign_in(account.phone, code, password)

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

        status = await telethon_manager.check_status(account.session_data)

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
            await telethon_manager.disconnect_phone(account.phone)

        account.session_data = None
        account.status = AccountStatus.LOGGED_OUT
        await db.flush()

        return {"success": True, "message": "Logged out"}
