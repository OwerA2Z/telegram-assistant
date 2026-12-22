from typing import Optional

from sqlalchemy import Boolean, ForeignKey, Index, Integer, String, Text, text, true
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base, TimestampMixin


class TaskSet(Base, TimestampMixin):
    __tablename__ = "task_sets"
    __table_args__ = (
        Index(
            "uq_task_sets_owner_code",
            "owner_user_id",
            "code",
            unique=True,
            postgresql_where=text("code IS NOT NULL"),
            sqlite_where=text("code IS NOT NULL"),
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    owner_user_id: Mapped[Optional[int]] = mapped_column(
        Integer, ForeignKey("admin_users.id", ondelete="SET NULL"), nullable=True, index=True
    )
    code: Mapped[Optional[str]] = mapped_column(String(100), nullable=True, index=True)
    name: Mapped[str] = mapped_column(String(200), nullable=False)
    description: Mapped[str] = mapped_column(Text, default="", server_default="", nullable=False)
    group_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("groups.id", ondelete="RESTRICT"), nullable=False, index=True
    )
    is_active: Mapped[bool] = mapped_column(
        Boolean, default=True, server_default=true(), nullable=False
    )

    owner = relationship("AdminUser", lazy="selectin")
    group = relationship("Group", lazy="selectin")
    items = relationship(
        "TaskSetItem",
        back_populates="task_set",
        lazy="selectin",
        order_by="TaskSetItem.sort_order, TaskSetItem.id",
        cascade="all, delete-orphan",
    )
    bindings = relationship(
        "TaskSetAccount",
        back_populates="task_set",
        lazy="selectin",
        order_by="TaskSetAccount.id",
        cascade="all, delete-orphan",
    )
    overrides = relationship(
        "TaskSetAccountOverride",
        back_populates="task_set",
        lazy="selectin",
        order_by="TaskSetAccountOverride.id",
        cascade="all, delete-orphan",
    )

    def __repr__(self) -> str:
        return f"<TaskSet id={self.id} name={self.name} active={self.is_active}>"
