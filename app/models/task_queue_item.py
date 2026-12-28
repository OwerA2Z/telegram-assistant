from datetime import datetime
from enum import StrEnum
from typing import Optional

from sqlalchemy import Boolean, DateTime, Float, ForeignKey, Index, Integer, String, Text, false
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base, TimestampMixin


class TaskQueueStatus(StrEnum):
    PENDING = "pending"
    DELAYED = "delayed"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"


class TaskQueueItem(Base, TimestampMixin):
    __tablename__ = "task_queue_items"
    __table_args__ = (
        Index("ix_task_queue_items_account_status", "account_id", "status"),
        Index("ix_task_queue_items_available", "status", "available_at"),
        Index("ix_task_queue_items_owner_created", "owner_user_id", "created_at"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    task_id: Mapped[Optional[int]] = mapped_column(
        Integer, ForeignKey("tasks.id", ondelete="SET NULL"), nullable=True, index=True
    )
    # 审计/来源列（有意不建外键）：即使受管任务或集合被删，仍能识别该队列快照为受管来源并禁止重试。
    managed_task_set_id: Mapped[Optional[int]] = mapped_column(
        Integer, nullable=True, index=True
    )
    managed_version: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    owner_user_id: Mapped[Optional[int]] = mapped_column(
        Integer, ForeignKey("admin_users.id", ondelete="SET NULL"), nullable=True, index=True
    )
    # 保存入队时的账号/群组，避免任务修改后已入队实例改变执行目标。
    account_id: Mapped[Optional[int]] = mapped_column(
        Integer, ForeignKey("accounts.id", ondelete="SET NULL"), nullable=True
    )
    group_id: Mapped[Optional[int]] = mapped_column(
        Integer, ForeignKey("groups.id", ondelete="SET NULL"), nullable=True
    )
    # 队列实例保存触发时的任务内容，避免后台修改任务后改变已经排队的执行实例。
    message_content: Mapped[str] = mapped_column(Text, default="", nullable=False)
    messages_json: Mapped[str] = mapped_column(Text, default="[]", nullable=False)
    random_delay_min: Mapped[float] = mapped_column(Float, default=0, nullable=False)
    random_delay_max: Mapped[float] = mapped_column(Float, default=0, nullable=False)
    max_retries: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    conflict_policy: Mapped[str] = mapped_column(
        String(30), default="block_when_busy", server_default="block_when_busy", nullable=False
    )
    rate_limit_deferrals: Mapped[int] = mapped_column(
        Integer, default=0, server_default="0", nullable=False
    )
    capture_reply: Mapped[bool] = mapped_column(
        Boolean, default=False, server_default=false(), nullable=False
    )
    bot_identifier: Mapped[Optional[str]] = mapped_column(String(120), nullable=True)
    pause_keywords: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    normalize_dot_prefix: Mapped[bool] = mapped_column(
        Boolean, default=False, server_default=false(), nullable=False
    )
    end_time: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    daily_window_start: Mapped[Optional[str]] = mapped_column(String(10), nullable=True)
    daily_window_end: Mapped[Optional[str]] = mapped_column(String(10), nullable=True)
    status: Mapped[str] = mapped_column(
        String(20), default=TaskQueueStatus.PENDING, nullable=False, index=True
    )
    available_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, index=True
    )
    attempts: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    max_attempts: Mapped[int] = mapped_column(Integer, default=1, nullable=False)
    # 每次领取生成独立令牌，防止租约失效后的旧 worker 覆盖新状态。
    execution_token: Mapped[Optional[str]] = mapped_column(String(100), nullable=True)
    last_error: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    started_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    heartbeat_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    completed_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )

    task = relationship("Task", back_populates="queue_items", lazy="noload")
    account = relationship("Account", lazy="noload")
    group = relationship("Group", lazy="noload")

    def __repr__(self) -> str:
        return f"<TaskQueueItem id={self.id} task={self.task_id} status={self.status}>"
