from datetime import datetime, timezone
from typing import Optional

from sqlalchemy import select, func
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from app.models.message_log import LogStatus, MessageLog


class MessageLogService:

    @staticmethod
    async def create(
        db: AsyncSession,
        owner_user_id: Optional[int] = None,
        task_id: Optional[int] = None,
        account_id: Optional[int] = None,
        group_id: Optional[int] = None,
        message_content: Optional[str] = None,
        status: str = LogStatus.PENDING,
    ) -> MessageLog:
        log = MessageLog(
            owner_user_id=owner_user_id,
            task_id=task_id,
            account_id=account_id,
            group_id=group_id,
            message_content=message_content,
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
        status: Optional[str] = None,
    ) -> list[MessageLog]:
        stmt = select(MessageLog).options(
            selectinload(MessageLog.task),
            selectinload(MessageLog.account),
            selectinload(MessageLog.group),
        ).where(MessageLog.owner_user_id == owner_user_id)
        if task_id:
            stmt = stmt.where(MessageLog.task_id == task_id)
        if account_id:
            stmt = stmt.where(MessageLog.account_id == account_id)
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
        status: Optional[str] = None,
    ) -> int:
        stmt = select(func.count(MessageLog.id)).where(
            MessageLog.owner_user_id == owner_user_id
        )
        if task_id:
            stmt = stmt.where(MessageLog.task_id == task_id)
        if account_id:
            stmt = stmt.where(MessageLog.account_id == account_id)
        if status:
            stmt = stmt.where(MessageLog.status == status)
        result = await db.execute(stmt)
        return result.scalar() or 0
