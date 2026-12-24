from enum import StrEnum

from sqlalchemy import Boolean, ForeignKey, Integer, String, Text, UniqueConstraint, false, true
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base, TimestampMixin


class PlaybookOutputTemplateType(StrEnum):
    PRE_SEND_WARMUP = "pre_send_warmup"
    STEP_SNIPPET = "step_snippet"


class PlaybookOutputTemplateMountPoint(StrEnum):
    BEFORE_FIRST_SEND = "before_first_send"
    BEFORE_STEPS = "before_steps"
    AFTER_STEPS = "after_steps"


class PlaybookOutputTemplate(Base, TimestampMixin):
    __tablename__ = "playbook_output_templates"
    __table_args__ = (
        UniqueConstraint("owner_user_id", "code", name="uq_pb_output_tpl_owner_code"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    owner_user_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("admin_users.id", ondelete="CASCADE"), nullable=False, index=True
    )
    code: Mapped[str] = mapped_column(String(100), nullable=False)
    name: Mapped[str] = mapped_column(String(200), nullable=False)
    description: Mapped[str] = mapped_column(Text, default="", server_default="", nullable=False)
    template_type: Mapped[str] = mapped_column(String(32), nullable=False)
    default_mount_point: Mapped[str] = mapped_column(String(32), nullable=False)
    config_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    is_preset: Mapped[bool] = mapped_column(Boolean, default=False, server_default=false(), nullable=False)
    is_active: Mapped[bool] = mapped_column(Boolean, default=True, server_default=true(), nullable=False)

    owner = relationship("AdminUser", lazy="selectin")

    def __repr__(self) -> str:
        return f"<PlaybookOutputTemplate id={self.id} code={self.code} type={self.template_type}>"
