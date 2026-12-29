from datetime import datetime
from enum import StrEnum
from typing import Optional

from sqlalchemy import Boolean, DateTime, ForeignKey, Integer, String, Text, UniqueConstraint, false, true
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base, TimestampMixin

DEFAULT_HUMAN_VERIFY_KEYWORDS_JSON = '["自证","验证码","举报机器人"]'


class PlaybookTriggerType(StrEnum):
    MANUAL = "manual"
    INTERVAL = "interval"
    CRON = "cron"
    DATE = "date"


class PlaybookQuotaPeriod(StrEnum):
    NONE = "none"
    DAILY = "daily"
    WEEKLY = "weekly"


class Playbook(Base, TimestampMixin):
    __tablename__ = "playbooks"
    __table_args__ = (
        UniqueConstraint("owner_user_id", "code", name="uq_playbooks_owner_code"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    owner_user_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("admin_users.id", ondelete="CASCADE"), nullable=False, index=True
    )
    code: Mapped[str] = mapped_column(String(100), nullable=False)
    name: Mapped[str] = mapped_column(String(200), nullable=False)
    description: Mapped[str] = mapped_column(Text, default="", server_default="", nullable=False)
    group_id: Mapped[Optional[int]] = mapped_column(
        Integer, ForeignKey("groups.id", ondelete="SET NULL"), nullable=True
    )
    bot_identifier: Mapped[Optional[str]] = mapped_column(String(120), nullable=True)

    trigger_type: Mapped[str] = mapped_column(
        String(20), default=PlaybookTriggerType.MANUAL, server_default="manual", nullable=False
    )
    trigger_config: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    daily_window_start: Mapped[Optional[str]] = mapped_column(String(5), nullable=True)
    daily_window_end: Mapped[Optional[str]] = mapped_column(String(5), nullable=True)
    schedule_run_count: Mapped[int] = mapped_column(
        Integer, default=1, server_default="1", nullable=False
    )
    schedule_run_interval_seconds: Mapped[int] = mapped_column(
        Integer, default=60, server_default="60", nullable=False
    )
    schedule_continue_on_error: Mapped[bool] = mapped_column(
        Boolean, default=False, server_default=false(), nullable=False
    )

    quota_period: Mapped[str] = mapped_column(
        String(16), default=PlaybookQuotaPeriod.NONE, server_default="none", nullable=False
    )
    quota_max_runs: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    quota_reset_time: Mapped[str] = mapped_column(
        String(5), default="00:00", server_default="00:00", nullable=False
    )
    quota_week_start_day: Mapped[int] = mapped_column(
        Integer, default=1, server_default="1", nullable=False
    )

    last_schedule_status: Mapped[Optional[str]] = mapped_column(String(32), nullable=True)
    last_schedule_message: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    last_schedule_checked_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )

    is_active: Mapped[bool] = mapped_column(Boolean, default=True, server_default=true(), nullable=False)
    exclusive_lock: Mapped[bool] = mapped_column(Boolean, default=True, server_default=true(), nullable=False)
    max_lock_ttl_seconds: Mapped[int] = mapped_column(Integer, default=600, server_default="600", nullable=False)
    cancel_queued_conflict_tasks: Mapped[bool] = mapped_column(
        Boolean, default=False, server_default=false(), nullable=False
    )
    normalize_dot_prefix: Mapped[bool] = mapped_column(
        Boolean, default=True, server_default=true(), nullable=False
    )
    human_verify_keywords_json: Mapped[str] = mapped_column(
        Text,
        default=DEFAULT_HUMAN_VERIFY_KEYWORDS_JSON,
        server_default=DEFAULT_HUMAN_VERIFY_KEYWORDS_JSON,
        nullable=False,
    )
    vars_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    roles_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    steps_json: Mapped[str] = mapped_column(Text, default="[]", server_default="[]", nullable=False)
    on_failure_steps_json: Mapped[str] = mapped_column(Text, default="[]", server_default="[]", nullable=False)
    output_template_mounts_json: Mapped[str] = mapped_column(
        Text, default="[]", server_default="[]", nullable=False
    )

    last_run_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)

    owner = relationship("AdminUser", lazy="noload")
    group = relationship("Group", lazy="noload")
    runs = relationship("PlaybookRun", back_populates="playbook", passive_deletes=True)

    def __repr__(self) -> str:
        return f"<Playbook id={self.id} code={self.code} name={self.name}>"
