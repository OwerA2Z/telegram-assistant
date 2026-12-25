from datetime import datetime
from enum import StrEnum
from typing import Optional

from sqlalchemy import DateTime, Float, ForeignKey, Integer, String, Text
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base, TimestampMixin


class PlaybookStepStatus(StrEnum):
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    TIMEOUT = "timeout"
    HUMAN_PAUSED = "human_paused"
    SKIPPED = "skipped"
    QUOTA_EXHAUSTED = "quota_exhausted"


class PlaybookRunStep(Base, TimestampMixin):
    __tablename__ = "playbook_run_steps"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    run_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("playbook_runs.id", ondelete="CASCADE"), nullable=False, index=True
    )
    step_index: Mapped[int] = mapped_column(Integer, nullable=False)
    step_id: Mapped[str] = mapped_column(String(100), nullable=False)
    step_type: Mapped[str] = mapped_column(String(30), nullable=False)
    phase: Mapped[str] = mapped_column(String(20), default="main", server_default="main", nullable=False)
    role_name: Mapped[Optional[str]] = mapped_column(String(60), nullable=True)
    account_id: Mapped[Optional[int]] = mapped_column(
        Integer, ForeignKey("accounts.id", ondelete="SET NULL"), nullable=True
    )
    rendered_command: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    telegram_message_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    bot_reply_text: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    bot_reply_msg_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    extracted_vars_json: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    status: Mapped[str] = mapped_column(String(30), nullable=False)
    error_message: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    duration_ms: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    started_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    completed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)

    run = relationship("PlaybookRun", back_populates="steps")
    account = relationship("Account", lazy="selectin")

    def __repr__(self) -> str:
        return (
            f"<PlaybookRunStep id={self.id} run_id={self.run_id} "
            f"step_id={self.step_id} status={self.status}>"
        )
