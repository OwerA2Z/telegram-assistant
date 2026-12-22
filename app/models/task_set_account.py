from datetime import datetime
from typing import Optional

from sqlalchemy import Boolean, DateTime, ForeignKey, Integer, Text, UniqueConstraint, false, true
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base, TimestampMixin


class TaskSetAccount(Base, TimestampMixin):
    __tablename__ = "task_set_accounts"
    __table_args__ = (
        UniqueConstraint("task_set_id", "account_id", name="uq_task_set_accounts_set_account"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    task_set_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("task_sets.id", ondelete="CASCADE"), nullable=False, index=True
    )
    account_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("accounts.id", ondelete="CASCADE"), nullable=False, index=True
    )
    is_active: Mapped[bool] = mapped_column(
        Boolean, default=True, server_default=true(), nullable=False
    )
    offset_minutes: Mapped[int] = mapped_column(
        Integer, default=0, server_default="0", nullable=False
    )
    risk_paused: Mapped[bool] = mapped_column(
        Boolean, default=False, server_default=false(), nullable=False
    )
    risk_paused_reason: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    risk_paused_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )

    task_set = relationship("TaskSet", back_populates="bindings")
    account = relationship("Account", lazy="selectin")

    def __repr__(self) -> str:
        return (
            f"<TaskSetAccount id={self.id} set={self.task_set_id} "
            f"account={self.account_id} offset={self.offset_minutes}>"
        )
