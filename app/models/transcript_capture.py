from datetime import datetime
from typing import Optional

from sqlalchemy import (
    BigInteger,
    Boolean,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    false,
    true,
)
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base, TimestampMixin


class TranscriptCaptureRule(Base, TimestampMixin):
    __tablename__ = "transcript_capture_rules"
    __table_args__ = (
        Index("ix_tc_rules_owner_active", "owner_user_id", "is_active", "id"),
        Index("ix_tc_rules_account_id", "account_id"),
        Index("ix_tc_rules_group_id", "group_id"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    owner_user_id: Mapped[int] = mapped_column(
        Integer,
        ForeignKey("admin_users.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    name: Mapped[str] = mapped_column(String(120), nullable=False)
    account_id: Mapped[Optional[int]] = mapped_column(
        Integer,
        ForeignKey("accounts.id", ondelete="SET NULL"),
        nullable=True,
    )
    group_id: Mapped[Optional[int]] = mapped_column(
        Integer,
        ForeignKey("groups.id", ondelete="SET NULL"),
        nullable=True,
    )
    group_name_snapshot: Mapped[Optional[str]] = mapped_column(
        String(200), nullable=True
    )
    bot_identifier: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    keywords_text: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    context_before_count: Mapped[int] = mapped_column(
        Integer, default=10, server_default="10", nullable=False
    )
    context_after_seconds: Mapped[int] = mapped_column(
        Integer, default=600, server_default="600", nullable=False
    )
    interval_seconds: Mapped[int] = mapped_column(
        Integer, default=60, server_default="60", nullable=False
    )
    retention_days: Mapped[int] = mapped_column(
        Integer, default=30, server_default="30", nullable=False
    )
    is_active: Mapped[bool] = mapped_column(
        Boolean, default=True, server_default=true(), nullable=False
    )
    last_message_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    window_active_until: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    cooldown_until: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    last_run_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    last_success_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    last_status: Mapped[str] = mapped_column(
        String(40), default="idle", server_default="idle", nullable=False
    )
    last_error: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    total_captured: Mapped[int] = mapped_column(
        Integer, default=0, server_default="0", nullable=False
    )

    owner = relationship("AdminUser", lazy="noload")
    account = relationship("Account", lazy="noload")
    group = relationship("Group", lazy="noload")
    messages = relationship(
        "TranscriptMessage",
        back_populates="rule",
        cascade="all, delete-orphan",
        lazy="noload",
    )

    def __repr__(self) -> str:
        return f"<TranscriptCaptureRule id={self.id} name={self.name!r} active={self.is_active}>"


class TranscriptMessage(Base, TimestampMixin):
    __tablename__ = "transcript_messages"
    __table_args__ = (
        UniqueConstraint(
            "rule_id",
            "telegram_message_id",
            name="uq_tc_msg_rule_tg_id",
        ),
        Index(
            "ix_tc_msg_owner_rule_date",
            "owner_user_id",
            "rule_id",
            "message_date",
            "telegram_message_id",
        ),
        Index("ix_tc_msg_rule_reply", "rule_id", "reply_to_msg_id"),
        Index(
            "ix_tc_msg_rule_bot_date",
            "rule_id",
            "is_bot_message",
            "message_date",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    owner_user_id: Mapped[int] = mapped_column(
        Integer,
        ForeignKey("admin_users.id", ondelete="CASCADE"),
        nullable=False,
    )
    rule_id: Mapped[int] = mapped_column(
        Integer,
        ForeignKey("transcript_capture_rules.id", ondelete="CASCADE"),
        nullable=False,
    )
    group_id: Mapped[Optional[int]] = mapped_column(
        Integer,
        ForeignKey("groups.id", ondelete="SET NULL"),
        nullable=True,
    )
    chat_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    telegram_message_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    topic_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    reply_to_msg_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    reply_to_top_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    sender_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    sender_username: Mapped[Optional[str]] = mapped_column(String(120), nullable=True)
    sender_name: Mapped[Optional[str]] = mapped_column(String(200), nullable=True)
    is_bot_message: Mapped[bool] = mapped_column(
        Boolean, default=False, server_default=false(), nullable=False
    )
    text_content: Mapped[str] = mapped_column(
        Text, default="", server_default="", nullable=False
    )
    media_type: Mapped[Optional[str]] = mapped_column(String(40), nullable=True)
    match_reason: Mapped[str] = mapped_column(
        String(32), default="all", server_default="all", nullable=False
    )
    message_date: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    edit_date: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )

    owner = relationship("AdminUser", lazy="noload")
    rule = relationship("TranscriptCaptureRule", back_populates="messages", lazy="noload")
    group = relationship("Group", lazy="noload")

    def __repr__(self) -> str:
        return (
            f"<TranscriptMessage id={self.id} rule_id={self.rule_id} "
            f"tg_msg_id={self.telegram_message_id}>"
        )
