from datetime import datetime
from enum import StrEnum
from typing import Optional

from sqlalchemy import Boolean, DateTime, ForeignKey, Integer, String, Text, false
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base, TimestampMixin


class AccountType(StrEnum):
    USER = "user"


class AccountStatus(StrEnum):
    ACTIVE = "active"
    LOGGED_OUT = "logged_out"
    BANNED = "banned"
    PENDING_CODE = "pending_code"


class Account(Base, TimestampMixin):
    __tablename__ = "accounts"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    owner_user_id: Mapped[Optional[int]] = mapped_column(
        Integer, ForeignKey("admin_users.id", ondelete="SET NULL"), nullable=True, index=True
    )
    account_type: Mapped[str] = mapped_column(String(10), default=AccountType.USER)
    name: Mapped[str] = mapped_column(String(120), default="")
    # Telegram 用户名（不带 @ 前缀，保留展示大小写；身份匹配侧统一转小写比对）
    username: Mapped[Optional[str]] = mapped_column(String(120), nullable=True)
    phone: Mapped[Optional[str]] = mapped_column(String(30), nullable=True)
    api_id: Mapped[int] = mapped_column(Integer, default=0)
    # Fernet 密文会明显长于 Telegram 原始 API HASH，使用 Text 避免新库截断。
    # 历史数据库通常已是 TEXT，保留字段名以兼容旧账户 API。
    api_hash: Mapped[str] = mapped_column(Text, default="")
    session_data: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    status: Mapped[str] = mapped_column(String(20), default=AccountStatus.PENDING_CODE)
    is_active: Mapped[bool] = mapped_column(Boolean, default=True)
    risk_paused: Mapped[bool] = mapped_column(
        Boolean, default=False, server_default=false(), nullable=False
    )
    risk_paused_reason: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    risk_paused_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    tags_json: Mapped[str] = mapped_column(Text, default="[]", server_default="[]", nullable=False)
    custom_vars_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)

    owner = relationship("AdminUser", lazy="noload")

    def __repr__(self) -> str:
        return f"<Account id={self.id} type={self.account_type} name={self.name}>"
