from enum import StrEnum

from sqlalchemy import ForeignKey, Integer, String, Text
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base, TimestampMixin


class AccountSecretType(StrEnum):
    API_CREDENTIALS = "api_credentials"
    BOT_TOKEN = "bot_token"


class AccountSecretAuditLog(Base, TimestampMixin):
    __tablename__ = "account_secret_audit_logs"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    owner_user_id: Mapped[int] = mapped_column(
        Integer,
        ForeignKey("admin_users.id", ondelete="CASCADE"),
        index=True,
    )
    account_id: Mapped[int] = mapped_column(
        Integer,
        ForeignKey("accounts.id", ondelete="CASCADE"),
        index=True,
    )
    account_type: Mapped[str] = mapped_column(String(10))
    secret_type: Mapped[str] = mapped_column(String(30))
    updated_fields: Mapped[str] = mapped_column(Text, default="")

    # 这里只保留字段名审计，不记录任何密钥内容，避免把敏感信息写入日志表。
    owner = relationship("AdminUser", lazy="selectin")
    account = relationship("Account", lazy="selectin")

    def __repr__(self) -> str:
        return (
            f"<AccountSecretAuditLog id={self.id} owner_user_id={self.owner_user_id} "
            f"account_id={self.account_id} secret_type={self.secret_type}>"
        )
