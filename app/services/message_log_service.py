import json
from datetime import datetime, timezone
from typing import Any, Optional

from sqlalchemy import delete, func, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from app.models.message_log import LogStatus, MessageLog

MAX_BOT_REPLY_LENGTH = 2000


class MessageLogService:

    @staticmethod
    async def create(
        db: AsyncSession,
        owner_user_id: Optional[int] = None,
        task_id: Optional[int] = None,
        account_id: Optional[int] = None,
        group_id: Optional[int] = None,
        playbook_run_id: Optional[int] = None,
        message_content: Optional[str] = None,
        status: str = LogStatus.PENDING,
        telegram_message_id: Optional[int] = None,
        bot_reply_text: Optional[str] = None,
        bot_reply_msg_id: Optional[int] = None,
        extracted_vars: Optional[dict[str, Any]] = None,
    ) -> MessageLog:
        log = MessageLog(
            owner_user_id=owner_user_id,
            task_id=task_id,
            account_id=account_id,
            group_id=group_id,
            playbook_run_id=playbook_run_id,
            message_content=message_content,
            telegram_message_id=telegram_message_id,
            bot_reply_text=bot_reply_text[:MAX_BOT_REPLY_LENGTH] if bot_reply_text else None,
            bot_reply_msg_id=bot_reply_msg_id,
            extracted_vars_json=(
                json.dumps(extracted_vars, ensure_ascii=False)
                if extracted_vars is not None
                else None
            ),
            status=status,
            executed_at=datetime.now(timezone.utc),
        )
        db.add(log)
        await db.flush()
        return log

    @staticmethod
    async def update_result(
        db: AsyncSession,
        log_id: int,
        status: str,
        error_message: Optional[str] = None,
        execution_time_ms: Optional[float] = None,
        telegram_message_id: Optional[int] = None,
        bot_reply_text: Optional[str] = None,
        bot_reply_msg_id: Optional[int] = None,
        extracted_vars: Optional[dict[str, Any]] = None,
    ) -> Optional[MessageLog]:
        result = await db.execute(
            select(MessageLog).where(MessageLog.id == log_id)
        )
        log = result.scalar_one_or_none()
        if not log:
            return None
        log.status = status
        if error_message is not None:
            log.error_message = error_message
        if execution_time_ms is not None:
            log.execution_time_ms = execution_time_ms
        if telegram_message_id is not None:
            log.telegram_message_id = telegram_message_id
        if bot_reply_text is not None:
            log.bot_reply_text = bot_reply_text[:MAX_BOT_REPLY_LENGTH]
        if bot_reply_msg_id is not None:
            log.bot_reply_msg_id = bot_reply_msg_id
        if extracted_vars is not None:
            log.extracted_vars_json = json.dumps(extracted_vars, ensure_ascii=False)
        log.executed_at = datetime.now(timezone.utc)
        await db.flush()
        return log

    @staticmethod
    async def get_all(
        db: AsyncSession,
        owner_user_id: int,
        skip: int = 0,
        limit: int = 50,
        task_id: Optional[int] = None,
        account_id: Optional[int] = None,
        playbook_run_id: Optional[int] = None,
        status: Optional[str] = None,
    ) -> list[MessageLog]:
        stmt = select(MessageLog).options(
            selectinload(MessageLog.task),
            selectinload(MessageLog.account),
            selectinload(MessageLog.group),
        ).where(MessageLog.owner_user_id == owner_user_id)
        if task_id is not None:
            stmt = stmt.where(MessageLog.task_id == task_id)
        if account_id is not None:
            stmt = stmt.where(MessageLog.account_id == account_id)
        if playbook_run_id is not None:
            stmt = stmt.where(MessageLog.playbook_run_id == playbook_run_id)
        if status:
            stmt = stmt.where(MessageLog.status == status)
        stmt = stmt.offset(skip).limit(limit).order_by(MessageLog.id.desc())
        result = await db.execute(stmt)
        return list(result.scalars().all())

    @staticmethod
    async def count(
        db: AsyncSession,
        owner_user_id: int,
        task_id: Optional[int] = None,
        account_id: Optional[int] = None,
        playbook_run_id: Optional[int] = None,
        status: Optional[str] = None,
    ) -> int:
        stmt = select(func.count(MessageLog.id)).where(
            MessageLog.owner_user_id == owner_user_id
        )
        if task_id is not None:
            stmt = stmt.where(MessageLog.task_id == task_id)
        if account_id is not None:
            stmt = stmt.where(MessageLog.account_id == account_id)
        if playbook_run_id is not None:
            stmt = stmt.where(MessageLog.playbook_run_id == playbook_run_id)
        if status:
            stmt = stmt.where(MessageLog.status == status)
        result = await db.execute(stmt)
        return result.scalar() or 0

    @staticmethod
    async def delete(
        db: AsyncSession,
        log_id: int,
        owner_user_id: int,
    ) -> bool:
        """删除单条发送日志，严格按 owner_user_id 校验归属。"""
        result = await db.execute(
            delete(MessageLog).where(
                MessageLog.id == log_id,
                MessageLog.owner_user_id == owner_user_id,
            )
        )
        await db.flush()
        return bool(result.rowcount)

    @staticmethod
    async def batch_delete(
        db: AsyncSession,
        log_ids: list[int],
        owner_user_id: int,
    ) -> int:
        """批量删除指定发送日志，忽略不属于当前用户的记录。"""
        unique_ids = list(dict.fromkeys(log_ids))
        if not unique_ids:
            return 0
        result = await db.execute(
            delete(MessageLog).where(
                MessageLog.id.in_(unique_ids),
                MessageLog.owner_user_id == owner_user_id,
            )
        )
        await db.flush()
        return int(result.rowcount or 0)

    @staticmethod
    async def clear(
        db: AsyncSession,
        owner_user_id: int,
        task_id: Optional[int] = None,
        account_id: Optional[int] = None,
        playbook_run_id: Optional[int] = None,
        status: Optional[str] = None,
    ) -> int:
        """按可选筛选条件清空当前用户的发送日志。"""
        stmt = delete(MessageLog).where(MessageLog.owner_user_id == owner_user_id)
        if task_id is not None:
            stmt = stmt.where(MessageLog.task_id == task_id)
        if account_id is not None:
            stmt = stmt.where(MessageLog.account_id == account_id)
        if playbook_run_id is not None:
            stmt = stmt.where(MessageLog.playbook_run_id == playbook_run_id)
        if status:
            stmt = stmt.where(MessageLog.status == status)
        result = await db.execute(stmt)
        await db.flush()
        return int(result.rowcount or 0)
