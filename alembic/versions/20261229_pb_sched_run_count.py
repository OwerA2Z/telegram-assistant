"""add schedule run count config to playbooks and trigger_source to playbook_manual_batches

Revision ID: 20261229_pb_sched_run_count
Revises: 20261228_queue_daily_window
Create Date: 2026-12-29
"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy import inspect

revision: str = "20261229_pb_sched_run_count"
down_revision: Union[str, None] = "20261228_queue_daily_window"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def _add_missing_columns(table_name: str, columns: dict[str, sa.Column]) -> None:
    bind = op.get_bind()
    tables = set(inspect(bind).get_table_names())
    if table_name not in tables:
        return
    existing_columns = {col["name"] for col in inspect(bind).get_columns(table_name)}
    for name, column in columns.items():
        if name not in existing_columns:
            op.add_column(table_name, column)


def _drop_existing_columns(table_name: str, column_names: list[str]) -> None:
    bind = op.get_bind()
    tables = set(inspect(bind).get_table_names())
    if table_name not in tables:
        return
    existing_columns = {col["name"] for col in inspect(bind).get_columns(table_name)}
    to_drop = [name for name in column_names if name in existing_columns]
    if not to_drop:
        return
    if bind.dialect.name == "sqlite":
        with op.batch_alter_table(table_name) as batch_op:
            for name in to_drop:
                batch_op.drop_column(name)
    else:
        for name in to_drop:
            op.drop_column(table_name, name)


def upgrade() -> None:
    _add_missing_columns(
        "playbooks",
        {
            "schedule_run_count": sa.Column(
                "schedule_run_count", sa.Integer(), nullable=False, server_default="1"
            ),
            "schedule_run_interval_seconds": sa.Column(
                "schedule_run_interval_seconds",
                sa.Integer(),
                nullable=False,
                server_default="60",
            ),
            "schedule_continue_on_error": sa.Column(
                "schedule_continue_on_error",
                sa.Boolean(),
                nullable=False,
                server_default=sa.false(),
            ),
        },
    )

    _add_missing_columns(
        "playbook_manual_batches",
        {
            "trigger_source": sa.Column(
                "trigger_source",
                sa.String(length=16),
                nullable=False,
                server_default="manual",
            ),
        },
    )


def downgrade() -> None:
    _drop_existing_columns(
        "playbook_manual_batches",
        ["trigger_source"],
    )
    _drop_existing_columns(
        "playbooks",
        [
            "schedule_continue_on_error",
            "schedule_run_interval_seconds",
            "schedule_run_count",
        ],
    )
