from datetime import datetime
from enum import StrEnum
from typing import Optional

from sqlalchemy import DateTime, Float, ForeignKey, Integer, String, Text
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base, TimestampMixin


class LogStatus(StrEnum):
    SUCCESS = "success"
    FAILED = "failed"
    PENDING = "pending"


class MessageLog(Base, TimestampMixin):
    __tablename__ = "message_logs"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    owner_user_id: Mapped[Optional[int]] = mapped_column(
        Integer, ForeignKey("admin_users.id", ondelete="SET NULL"), nullable=True, index=True
    )

    task_id: Mapped[Optional[int]] = mapped_column(
        Integer, ForeignKey("tasks.id", ondelete="SET NULL"), nullable=True
    )
    account_id: Mapped[Optional[int]] = mapped_column(
        Integer, ForeignKey("accounts.id", ondelete="SET NULL"), nullable=True
    )
    group_id: Mapped[Optional[int]] = mapped_column(
        Integer, ForeignKey("groups.id", ondelete="SET NULL"), nullable=True
    )
    playbook_run_id: Mapped[Optional[int]] = mapped_column(
        Integer, ForeignKey("playbook_runs.id", ondelete="SET NULL"), nullable=True, index=True
    )

    message_content: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    telegram_message_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    bot_reply_text: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    bot_reply_msg_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    extracted_vars_json: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    status: Mapped[str] = mapped_column(String(20), default=LogStatus.PENDING)
    error_message: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    execution_time_ms: Mapped[Optional[float]] = mapped_column(Float, nullable=True)

    executed_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )

    owner = relationship("AdminUser", lazy="selectin")
    task = relationship("Task", lazy="selectin")
    account = relationship("Account", lazy="selectin")
    group = relationship("Group", lazy="selectin")
    playbook_run = relationship("PlaybookRun", lazy="selectin")

    def __repr__(self) -> str:
        return f"<MessageLog id={self.id} status={self.status}>"
