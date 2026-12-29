from datetime import datetime
from enum import StrEnum
from typing import Optional

from sqlalchemy import Boolean, DateTime, ForeignKey, Index, Integer, String, Text, false
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base, TimestampMixin


class PlaybookManualBatchStatus(StrEnum):
    RUNNING = "running"
    WAITING_NEXT_ROUND = "waiting_next_round"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"
    HUMAN_PAUSED = "human_paused"
    QUOTA_STOPPED = "quota_stopped"


ACTIVE_MANUAL_BATCH_STATUSES = (
    PlaybookManualBatchStatus.RUNNING,
    PlaybookManualBatchStatus.WAITING_NEXT_ROUND,
)

TERMINAL_MANUAL_BATCH_STATUSES = (
    PlaybookManualBatchStatus.COMPLETED,
    PlaybookManualBatchStatus.FAILED,
    PlaybookManualBatchStatus.CANCELLED,
    PlaybookManualBatchStatus.HUMAN_PAUSED,
    PlaybookManualBatchStatus.QUOTA_STOPPED,
)


class PlaybookManualBatch(Base, TimestampMixin):
    __tablename__ = "playbook_manual_batches"
    __table_args__ = (
        Index("ix_pb_manual_batches_pb_status", "playbook_id", "status"),
        Index("ix_pb_manual_batches_owner_created", "owner_user_id", "created_at"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    playbook_id: Mapped[Optional[int]] = mapped_column(
        Integer, ForeignKey("playbooks.id", ondelete="SET NULL"), nullable=True, index=True
    )
    owner_user_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("admin_users.id", ondelete="CASCADE"), nullable=False, index=True
    )
    trigger_source: Mapped[str] = mapped_column(
        String(16), default="manual", server_default="manual", nullable=False
    )
    total_rounds: Mapped[int] = mapped_column(Integer, nullable=False)
    executed_rounds: Mapped[int] = mapped_column(Integer, default=0, server_default="0", nullable=False)
    completed_rounds: Mapped[int] = mapped_column(Integer, default=0, server_default="0", nullable=False)
    failed_rounds: Mapped[int] = mapped_column(Integer, default=0, server_default="0", nullable=False)
    current_round: Mapped[int] = mapped_column(Integer, default=0, server_default="0", nullable=False)
    interval_seconds: Mapped[int] = mapped_column(Integer, default=0, server_default="0", nullable=False)
    continue_on_error: Mapped[bool] = mapped_column(
        Boolean, default=False, server_default=false(), nullable=False
    )
    ignore_rate_limit_check: Mapped[bool] = mapped_column(
        Boolean, default=False, server_default=false(), nullable=False
    )
    ignore_quota_check: Mapped[bool] = mapped_column(
        Boolean, default=False, server_default=false(), nullable=False
    )
    override_vars_json: Mapped[str] = mapped_column(
        Text, default="{}", server_default="{}", nullable=False
    )
    status: Mapped[str] = mapped_column(
        String(30),
        default=PlaybookManualBatchStatus.RUNNING,
        server_default="running",
        nullable=False,
        index=True,
    )
    current_run_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    next_round_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    execution_token: Mapped[Optional[str]] = mapped_column(String(100), nullable=True)
    heartbeat_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True, index=True
    )
    stop_reason: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    started_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    completed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)

    playbook = relationship("Playbook", lazy="noload")

    def __repr__(self) -> str:
        return (
            f"<PlaybookManualBatch id={self.id} playbook_id={self.playbook_id} "
            f"status={self.status} round={self.current_round}/{self.total_rounds}>"
        )
