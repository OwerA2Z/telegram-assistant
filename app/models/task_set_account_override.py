from typing import Optional

from sqlalchemy import Boolean, ForeignKey, Index, Integer, String, Text, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base, TimestampMixin


class TaskSetAccountOverride(Base, TimestampMixin):
    __tablename__ = "task_set_account_overrides"
    __table_args__ = (
        UniqueConstraint(
            "task_set_item_id", "account_id", name="uq_task_set_overrides_item_account"
        ),
        Index("ix_task_set_overrides_set_account", "task_set_id", "account_id"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    task_set_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("task_sets.id", ondelete="CASCADE"), nullable=False, index=True
    )
    task_set_item_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("task_set_items.id", ondelete="CASCADE"), nullable=False, index=True
    )
    account_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("accounts.id", ondelete="CASCADE"), nullable=False, index=True
    )
    enabled: Mapped[Optional[bool]] = mapped_column(Boolean, nullable=True)
    trigger_type: Mapped[Optional[str]] = mapped_column(String(20), nullable=True)
    trigger_config: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    daily_window_start: Mapped[Optional[str]] = mapped_column(String(5), nullable=True)
    daily_window_end: Mapped[Optional[str]] = mapped_column(String(5), nullable=True)

    task_set = relationship("TaskSet", back_populates="overrides")
    task_set_item = relationship("TaskSetItem", back_populates="overrides")

    def __repr__(self) -> str:
        return (
            f"<TaskSetAccountOverride id={self.id} set={self.task_set_id} "
            f"item={self.task_set_item_id} account={self.account_id}>"
        )
