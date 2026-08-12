"""add persistent telegram task queue

Revision ID: 20260812_task_queue
Revises:
Create Date: 2026-08-12
"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy import inspect


revision: str = "20260812_task_queue"
down_revision: Union[str, None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # 旧版本没有可用 revision，升级必须兼容已经由启动自检创建过的表。
    bind = op.get_bind()
    inspector = inspect(bind)
    tables = set(inspector.get_table_names())

    if "system_settings" not in tables:
        op.create_table(
            "system_settings",
            sa.Column("key", sa.String(length=100), nullable=False),
            sa.Column("value", sa.Text(), nullable=False, server_default=""),
            sa.Column("description", sa.Text(), nullable=False, server_default=""),
            sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
            sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
            sa.PrimaryKeyConstraint("key"),
        )

    if "task_queue_items" not in tables:
        op.create_table(
            "task_queue_items",
            sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
            sa.Column("task_id", sa.Integer(), nullable=True),
            sa.Column("owner_user_id", sa.Integer(), nullable=True),
            sa.Column("account_id", sa.Integer(), nullable=True),
            sa.Column("group_id", sa.Integer(), nullable=True),
            sa.Column("status", sa.String(length=20), nullable=False, server_default="pending"),
            sa.Column("available_at", sa.DateTime(timezone=True), nullable=False),
            sa.Column("attempts", sa.Integer(), nullable=False, server_default="0"),
            sa.Column("max_attempts", sa.Integer(), nullable=False, server_default="1"),
            sa.Column("last_error", sa.Text(), nullable=True),
            sa.Column("started_at", sa.DateTime(timezone=True), nullable=True),
            sa.Column("heartbeat_at", sa.DateTime(timezone=True), nullable=True),
            sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
            sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
            sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
            sa.ForeignKeyConstraint(["account_id"], ["accounts.id"], ondelete="SET NULL"),
            sa.ForeignKeyConstraint(["group_id"], ["groups.id"], ondelete="SET NULL"),
            sa.ForeignKeyConstraint(["owner_user_id"], ["admin_users.id"], ondelete="SET NULL"),
            sa.ForeignKeyConstraint(["task_id"], ["tasks.id"], ondelete="SET NULL"),
            sa.PrimaryKeyConstraint("id"),
        )

    # 索引采用 IF NOT EXISTS，兼容 create_all 已经先创建索引的发布窗口。
    op.execute("CREATE INDEX IF NOT EXISTS ix_task_queue_items_account_status ON task_queue_items (account_id, status)")
    op.execute("CREATE INDEX IF NOT EXISTS ix_task_queue_items_available ON task_queue_items (status, available_at)")
    op.execute("CREATE INDEX IF NOT EXISTS ix_task_queue_items_owner_created ON task_queue_items (owner_user_id, created_at)")
    op.execute("CREATE INDEX IF NOT EXISTS ix_task_queue_items_task_id ON task_queue_items (task_id)")
    op.execute("CREATE INDEX IF NOT EXISTS ix_task_queue_items_account_id ON task_queue_items (account_id)")
    op.execute("CREATE INDEX IF NOT EXISTS ix_task_queue_items_group_id ON task_queue_items (group_id)")
    op.execute("CREATE INDEX IF NOT EXISTS ix_task_queue_items_owner_user_id ON task_queue_items (owner_user_id)")
    op.execute("CREATE INDEX IF NOT EXISTS ix_task_queue_items_status ON task_queue_items (status)")
    op.execute("CREATE INDEX IF NOT EXISTS ix_task_queue_items_available_at ON task_queue_items (available_at)")


def downgrade() -> None:
    bind = op.get_bind()
    inspector = inspect(bind)
    if "task_queue_items" in inspector.get_table_names():
        op.drop_table("task_queue_items")
    if "system_settings" in inspector.get_table_names():
        op.drop_table("system_settings")
