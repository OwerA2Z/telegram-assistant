from datetime import datetime
from enum import StrEnum
from typing import Optional

from sqlalchemy import Boolean, DateTime, Float, ForeignKey, Index, Integer, String, Text, false, text, true
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base, TimestampMixin


class TriggerType(StrEnum):
    INTERVAL = "interval"
    CRON = "cron"
    DATE = "date"


class SendStrategy(StrEnum):
    FIXED = "fixed"
    ALL = "all"
    RANDOM = "random"
    ROUND_ROBIN = "round_robin"


class ConflictPolicy(StrEnum):
    BLOCK_WHEN_BUSY = "block_when_busy"
    IGNORE_BUSY = "ignore_busy"


class TaskStatus(StrEnum):
    ACTIVE = "active"
    PAUSED = "paused"
    COMPLETED = "completed"
    FAILED = "failed"


class Task(Base, TimestampMixin):
    __tablename__ = "tasks"
    __table_args__ = (
        Index(
            "uq_tasks_owner_code",
            "owner_user_id",
            "code",
            unique=True,
            postgresql_where=text("code IS NOT NULL"),
            sqlite_where=text("code IS NOT NULL"),
        ),
        Index(
            "uq_tasks_managed_item_account",
            "task_set_item_id",
            "account_id",
            unique=True,
            postgresql_where=text("task_set_item_id IS NOT NULL AND account_id IS NOT NULL"),
            sqlite_where=text("task_set_item_id IS NOT NULL AND account_id IS NOT NULL"),
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    owner_user_id: Mapped[Optional[int]] = mapped_column(
        Integer, ForeignKey("admin_users.id", ondelete="SET NULL"), nullable=True, index=True
    )
    task_set_id: Mapped[Optional[int]] = mapped_column(
        Integer, ForeignKey("task_sets.id", ondelete="CASCADE"), nullable=True, index=True
    )
    task_set_item_id: Mapped[Optional[int]] = mapped_column(
        Integer, ForeignKey("task_set_items.id", ondelete="CASCADE"), nullable=True, index=True
    )
    managed_version: Mapped[int] = mapped_column(
        Integer, default=0, server_default="0", nullable=False
    )
    code: Mapped[Optional[str]] = mapped_column(String(100), nullable=True, index=True)
    name: Mapped[str] = mapped_column(String(200))
    trigger_type: Mapped[str] = mapped_column(String(20), default=TriggerType.INTERVAL)
    trigger_config: Mapped[str] = mapped_column(Text, default="{}")
    message_content: Mapped[str] = mapped_column(Text, default="")

    account_id: Mapped[Optional[int]] = mapped_column(
        Integer, ForeignKey("accounts.id", ondelete="SET NULL"), nullable=True
    )
    account_selector_json: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    group_id: Mapped[Optional[int]] = mapped_column(
        Integer, ForeignKey("groups.id", ondelete="SET NULL"), nullable=True
    )

    send_strategy: Mapped[str] = mapped_column(
        String(20), default=SendStrategy.FIXED
    )
    random_delay_min: Mapped[float] = mapped_column(Float, default=1.0)
    random_delay_max: Mapped[float] = mapped_column(Float, default=10.0)
    stagger_min_seconds: Mapped[float] = mapped_column(Float, default=0.0, server_default="0", nullable=False)
    stagger_max_seconds: Mapped[float] = mapped_column(Float, default=0.0, server_default="0", nullable=False)
    conflict_policy: Mapped[str] = mapped_column(
        String(30),
        default=ConflictPolicy.BLOCK_WHEN_BUSY,
        server_default=ConflictPolicy.BLOCK_WHEN_BUSY,
        nullable=False,
    )
    skip_duplicate_enqueue: Mapped[bool] = mapped_column(
        Boolean, default=True, server_default=true(), nullable=False
    )
    daily_window_start: Mapped[Optional[str]] = mapped_column(String(5), nullable=True)
    daily_window_end: Mapped[Optional[str]] = mapped_column(String(5), nullable=True)
    capture_reply: Mapped[bool] = mapped_column(
        Boolean, default=False, server_default=false(), nullable=False
    )
    bot_identifier: Mapped[Optional[str]] = mapped_column(String(120), nullable=True)
    pause_keywords: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    normalize_dot_prefix: Mapped[bool] = mapped_column(
        Boolean, default=False, server_default=false(), nullable=False
    )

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
