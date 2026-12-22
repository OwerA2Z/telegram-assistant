from typing import Optional

from sqlalchemy import Boolean, Float, ForeignKey, Integer, String, Text, false, true
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base, TimestampMixin
from app.models.task import ConflictPolicy, SendStrategy, TriggerType


class TaskSetItem(Base, TimestampMixin):
    __tablename__ = "task_set_items"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    task_set_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("task_sets.id", ondelete="CASCADE"), nullable=False, index=True
    )
    sort_order: Mapped[int] = mapped_column(Integer, default=0, server_default="0", nullable=False)
    name: Mapped[str] = mapped_column(String(200), nullable=False)
    default_trigger_type: Mapped[str] = mapped_column(
        String(20), default=TriggerType.INTERVAL, server_default=TriggerType.INTERVAL, nullable=False
    )
    default_trigger_config: Mapped[str] = mapped_column(
        Text, default="{}", server_default="{}", nullable=False
    )
    default_daily_window_start: Mapped[Optional[str]] = mapped_column(String(5), nullable=True)
    default_daily_window_end: Mapped[Optional[str]] = mapped_column(String(5), nullable=True)
    message_content: Mapped[str] = mapped_column(
        Text, default="", server_default="", nullable=False
    )
    messages_json: Mapped[str] = mapped_column(
        Text, default="[]", server_default="[]", nullable=False
    )
    send_strategy: Mapped[str] = mapped_column(
        String(20), default=SendStrategy.FIXED, server_default=SendStrategy.FIXED, nullable=False
    )
    random_delay_min: Mapped[float] = mapped_column(
        Float, default=1.0, server_default="1.0", nullable=False
    )
    random_delay_max: Mapped[float] = mapped_column(
        Float, default=10.0, server_default="10.0", nullable=False
    )
    conflict_policy: Mapped[str] = mapped_column(
        String(30),
        default=ConflictPolicy.BLOCK_WHEN_BUSY,
        server_default=ConflictPolicy.BLOCK_WHEN_BUSY,
        nullable=False,
    )
    skip_duplicate_enqueue: Mapped[bool] = mapped_column(
        Boolean, default=True, server_default=true(), nullable=False
    )
    capture_reply: Mapped[bool] = mapped_column(
        Boolean, default=False, server_default=false(), nullable=False
    )
    bot_identifier: Mapped[Optional[str]] = mapped_column(String(120), nullable=True)
    pause_keywords: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    normalize_dot_prefix: Mapped[bool] = mapped_column(
        Boolean, default=True, server_default=true(), nullable=False
    )
    max_retries: Mapped[int] = mapped_column(Integer, default=3, server_default="3", nullable=False)
    is_active: Mapped[bool] = mapped_column(
        Boolean, default=True, server_default=true(), nullable=False
    )

    task_set = relationship("TaskSet", back_populates="items")
    overrides = relationship(
        "TaskSetAccountOverride",
        back_populates="task_set_item",
        cascade="all, delete-orphan",
    )

    def __repr__(self) -> str:
        return f"<TaskSetItem id={self.id} set={self.task_set_id} name={self.name}>"
