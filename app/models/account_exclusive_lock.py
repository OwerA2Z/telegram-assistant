from datetime import datetime

from sqlalchemy import DateTime, ForeignKey, Integer, String
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base, TimestampMixin


class AccountExclusiveLock(Base, TimestampMixin):
    __tablename__ = "account_exclusive_locks"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    account_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("accounts.id", ondelete="CASCADE"), unique=True, nullable=False
    )
    owner_user_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("admin_users.id", ondelete="CASCADE"), nullable=False, index=True
    )
    lock_mode: Mapped[str] = mapped_column(String(30), default="playbook", nullable=False)
    holder_type: Mapped[str] = mapped_column(String(30), default="playbook_run", nullable=False)
    holder_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True)
    lock_token: Mapped[str] = mapped_column(String(100), nullable=False, index=True)
    acquired_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, index=True)

    account = relationship("Account", lazy="selectin")

    def __repr__(self) -> str:
        return (
            f"<AccountExclusiveLock id={self.id} account_id={self.account_id} "
            f"holder={self.holder_type}:{self.holder_id}>"
        )
