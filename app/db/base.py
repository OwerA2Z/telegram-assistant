from datetime import datetime
from importlib import import_module

from sqlalchemy import DateTime, func
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    pass


class TimestampMixin:
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )


def register_models() -> None:
    # 显式导入模型模块，确保 SQLAlchemy 在建表和迁移前完成 metadata 注册。
    import_module("app.models")
