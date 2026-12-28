"""add daily_window_start and daily_window_end columns to task_queue_items

Revision ID: 20261228_queue_daily_window
Revises: 20261226_transcript_capture
Create Date: 2026-12-28
"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy import inspect

revision: str = "20261228_queue_daily_window"
down_revision: Union[str, None] = "20261226_transcript_capture"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    bind = op.get_bind()
    inspector = inspect(bind)
    if "task_queue_items" not in set(inspector.get_table_names()):
        return
    existing_columns = {col["name"] for col in inspector.get_columns("task_queue_items")}
    if "daily_window_start" not in existing_columns:
        op.add_column(
            "task_queue_items",
            sa.Column("daily_window_start", sa.String(length=10), nullable=True),
        )
    if "daily_window_end" not in existing_columns:
        op.add_column(
            "task_queue_items",
            sa.Column("daily_window_end", sa.String(length=10), nullable=True),
        )


def downgrade() -> None:
    bind = op.get_bind()
    inspector = inspect(bind)
    if "task_queue_items" not in set(inspector.get_table_names()):
        return
    existing_columns = {col["name"] for col in inspector.get_columns("task_queue_items")}
    to_drop = [
        col
        for col in ("daily_window_end", "daily_window_start")
        if col in existing_columns
    ]
    if not to_drop:
        return
    if bind.dialect.name == "sqlite":
        with op.batch_alter_table("task_queue_items") as batch_op:
            for col in to_drop:
                batch_op.drop_column(col)
    else:
        for col in to_drop:
            op.drop_column("task_queue_items", col)
