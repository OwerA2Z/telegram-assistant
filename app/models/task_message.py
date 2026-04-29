from sqlalchemy import Float, ForeignKey, Integer, Text
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base, TimestampMixin


class TaskMessage(Base, TimestampMixin):
    __tablename__ = "task_messages"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    task_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("tasks.id", ondelete="CASCADE"), index=True
    )
    content: Mapped[str] = mapped_column(Text, default="")
    sort_order: Mapped[int] = mapped_column(Integer, default=0)
    # 每条消息发送完成后，到下一条消息开始发送前的随机等待区间。
    delay_after_min: Mapped[float] = mapped_column(Float, default=0.0)
    delay_after_max: Mapped[float] = mapped_column(Float, default=0.0)

    task = relationship("Task", back_populates="messages")

    def __repr__(self) -> str:
        return f"<TaskMessage id={self.id} task_id={self.task_id} order={self.sort_order}>"
