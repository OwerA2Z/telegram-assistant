from datetime import datetime
from enum import StrEnum
from typing import Optional

from sqlalchemy import Boolean, DateTime, Float, ForeignKey, Integer, String, Text
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base, TimestampMixin


class TriggerType(StrEnum):
    INTERVAL = "interval"
    CRON = "cron"
    DATE = "date"


class SendStrategy(StrEnum):
    FIXED = "fixed"
    RANDOM = "random"
    ROUND_ROBIN = "round_robin"


class TaskStatus(StrEnum):
    ACTIVE = "active"
    PAUSED = "paused"
    COMPLETED = "completed"
    FAILED = "failed"


class Task(Base, TimestampMixin):
    __tablename__ = "tasks"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    owner_user_id: Mapped[Optional[int]] = mapped_column(
        Integer, ForeignKey("admin_users.id", ondelete="SET NULL"), nullable=True, index=True
    )
    name: Mapped[str] = mapped_column(String(200))
    trigger_type: Mapped[str] = mapped_column(String(20), default=TriggerType.INTERVAL)
    trigger_config: Mapped[str] = mapped_column(Text, default="{}")
    message_content: Mapped[str] = mapped_column(Text, default="")

    account_id: Mapped[Optional[int]] = mapped_column(
        Integer, ForeignKey("accounts.id", ondelete="SET NULL"), nullable=True
    )
    group_id: Mapped[Optional[int]] = mapped_column(
        Integer, ForeignKey("groups.id", ondelete="SET NULL"), nullable=True
    )

    send_strategy: Mapped[str] = mapped_column(
        String(20), default=SendStrategy.FIXED
    )
    random_delay_min: Mapped[float] = mapped_column(Float, default=1.0)
    random_delay_max: Mapped[float] = mapped_column(Float, default=10.0)

    status: Mapped[str] = mapped_column(String(20), default=TaskStatus.ACTIVE)
    is_active: Mapped[bool] = mapped_column(Boolean, default=True)

    start_time: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    end_time: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    last_run_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    next_run_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )

    max_retries: Mapped[int] = mapped_column(Integer, default=3)
    retry_count: Mapped[int] = mapped_column(Integer, default=0)

    owner = relationship("AdminUser", lazy="selectin")
    account = relationship("Account", lazy="selectin")
    group = relationship("Group", lazy="selectin")
    messages = relationship(
        "TaskMessage",
        back_populates="task",
        lazy="selectin",
        order_by="TaskMessage.sort_order",
        cascade="all, delete-orphan",
    )
    queue_items = relationship(
        "TaskQueueItem",
        back_populates="task",
        passive_deletes=True,
    )

    def __repr__(self) -> str:
        return f"<Task id={self.id} name={self.name} trigger={self.trigger_type}>"
