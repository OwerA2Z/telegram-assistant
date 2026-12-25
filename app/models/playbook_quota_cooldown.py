from datetime import datetime
from typing import Optional

from sqlalchemy import DateTime, ForeignKey, Index, Integer, String, Text, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column

from app.db.base import Base, TimestampMixin


class PlaybookQuotaCooldown(Base, TimestampMixin):
    __tablename__ = "playbook_quota_cooldowns"
    __table_args__ = (
        UniqueConstraint("playbook_id", "scope_key", name="uq_pb_quota_cooldown_pb_scope"),
        Index(
            "ix_pb_quota_cooldown_owner_pb_until",
            "owner_user_id",
            "playbook_id",
            "cooldown_until",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    owner_user_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("admin_users.id", ondelete="CASCADE"), nullable=False, index=True
    )
    playbook_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("playbooks.id", ondelete="CASCADE"), nullable=False, index=True
    )
    scope_type: Mapped[str] = mapped_column(String(16), nullable=False)
    account_id: Mapped[Optional[int]] = mapped_column(
        Integer, ForeignKey("accounts.id", ondelete="CASCADE"), nullable=True
    )
    scope_key: Mapped[str] = mapped_column(String(64), nullable=False)
    triggered_account_id: Mapped[Optional[int]] = mapped_column(
        Integer, ForeignKey("accounts.id", ondelete="SET NULL"), nullable=True
    )
    triggered_step_id: Mapped[Optional[str]] = mapped_column(String(100), nullable=True)
    triggered_run_id: Mapped[Optional[int]] = mapped_column(
        Integer, ForeignKey("playbook_runs.id", ondelete="SET NULL"), nullable=True
    )
    cooldown_until: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, index=True
    )
    reason: Mapped[Optional[str]] = mapped_column(Text, nullable=True)

    def __repr__(self) -> str:
        return (
            f"<PlaybookQuotaCooldown id={self.id} playbook_id={self.playbook_id} "
            f"scope_key={self.scope_key} cooldown_until={self.cooldown_until}>"
        )
