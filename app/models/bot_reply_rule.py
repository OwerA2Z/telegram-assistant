from enum import StrEnum

from typing import Optional

from sqlalchemy import Boolean, ForeignKey, Integer, String, Text
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base, TimestampMixin


class MatchType(StrEnum):
    EXACT = "exact"
    CONTAINS = "contains"
    REGEX = "regex"


class ChatType(StrEnum):
    GROUP = "group"
    PRIVATE = "private"
    BOTH = "both"


class BotReplyRule(Base, TimestampMixin):
    __tablename__ = "bot_reply_rules"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    owner_user_id: Mapped[Optional[int]] = mapped_column(
        Integer, ForeignKey("admin_users.id", ondelete="SET NULL"), nullable=True, index=True
    )
    name: Mapped[str] = mapped_column(String(200), default="")
    keyword: Mapped[str] = mapped_column(Text)
    match_type: Mapped[str] = mapped_column(String(20), default=MatchType.CONTAINS)
    reply_text: Mapped[str] = mapped_column(Text)
    chat_type: Mapped[str] = mapped_column(String(10), default=ChatType.BOTH)
    priority: Mapped[int] = mapped_column(Integer, default=0)
    is_active: Mapped[bool] = mapped_column(Boolean, default=True)

    owner = relationship("AdminUser", lazy="selectin")

    def __repr__(self) -> str:
        return f"<BotReplyRule id={self.id} keyword={self.keyword}>"
