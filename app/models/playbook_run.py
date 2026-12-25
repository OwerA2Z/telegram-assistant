from datetime import datetime
from enum import StrEnum
from typing import Optional

from sqlalchemy import Boolean, DateTime, ForeignKey, Index, Integer, String, Text, false
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base, TimestampMixin


class PlaybookRunStatus(StrEnum):
    PENDING = "pending"
    LOCKING = "locking"
    RUNNING = "running"
    WAITING = "waiting"
    CLEANING = "cleaning"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"
    HUMAN_PAUSED = "human_paused"
    QUOTA_EXHAUSTED = "quota_exhausted"


class PlaybookRunTriggerSource(StrEnum):
    MANUAL = "manual"
    SCHEDULED = "scheduled"


ACTIVE_PLAYBOOK_RUN_STATUSES = (
    PlaybookRunStatus.PENDING,
    PlaybookRunStatus.LOCKING,
    PlaybookRunStatus.RUNNING,
    PlaybookRunStatus.WAITING,
    PlaybookRunStatus.CLEANING,
)

QUOTA_COUNTING_PLAYBOOK_RUN_STATUSES = (
    PlaybookRunStatus.COMPLETED,
    *ACTIVE_PLAYBOOK_RUN_STATUSES,
)


class PlaybookRun(Base, TimestampMixin):
    __tablename__ = "playbook_runs"
    __table_args__ = (
        Index("ix_playbook_runs_pb_status_created", "playbook_id", "status", "created_at"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    playbook_id: Mapped[Optional[int]] = mapped_column(
        Integer, ForeignKey("playbooks.id", ondelete="SET NULL"), nullable=True, index=True
    )
    owner_user_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("admin_users.id", ondelete="CASCADE"), nullable=False, index=True
    )
    snapshot_json: Mapped[str] = mapped_column(Text, nullable=False)
    resolved_roles_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    context_vars_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    current_step_index: Mapped[int] = mapped_column(Integer, default=0, server_default="0", nullable=False)
    status: Mapped[str] = mapped_column(
        String(30), default=PlaybookRunStatus.PENDING, server_default="pending", nullable=False, index=True
    )
    trigger_source: Mapped[str] = mapped_column(
        String(16),
        default=PlaybookRunTriggerSource.MANUAL,
        server_default="manual",
        nullable=False,
    )
    ignore_quota_check: Mapped[bool] = mapped_column(
        Boolean, default=False, server_default=false(), nullable=False
    )
    manual_batch_id: Mapped[Optional[int]] = mapped_column(
        Integer, ForeignKey("playbook_manual_batches.id", ondelete="SET NULL"), nullable=True, index=True
    )
    batch_round_index: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    batch_total_rounds: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    execution_token: Mapped[Optional[str]] = mapped_column(String(100), nullable=True)
    lock_token: Mapped[Optional[str]] = mapped_column(String(100), nullable=True)
    heartbeat_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True, index=True
    )
    started_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    completed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    error_message: Mapped[Optional[str]] = mapped_column(Text, nullable=True)

    playbook = relationship("Playbook", back_populates="runs", lazy="selectin")
    steps = relationship(
        "PlaybookRunStep",
        back_populates="run",
        lazy="selectin",
        order_by="PlaybookRunStep.id",
        cascade="all, delete-orphan",
    )

    def __repr__(self) -> str:
        return f"<PlaybookRun id={self.id} playbook_id={self.playbook_id} status={self.status}>"
