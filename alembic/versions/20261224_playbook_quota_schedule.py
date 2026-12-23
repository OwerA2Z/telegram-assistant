"""add playbook periodic quota, schedule observability and run trigger source

Revision ID: 20261224_playbook_quota_schedule
Revises: 20261223_task_sets
Create Date: 2026-12-24
"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy import inspect

revision: str = "20261224_playbook_quota_schedule"
down_revision: Union[str, None] = "20261223_task_sets"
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
            "quota_period": sa.Column(
                "quota_period", sa.String(length=16), nullable=False, server_default="none"
            ),
            "quota_max_runs": sa.Column("quota_max_runs", sa.Integer(), nullable=True),
            "quota_reset_time": sa.Column(
                "quota_reset_time", sa.String(length=5), nullable=False, server_default="00:00"
            ),
            "quota_week_start_day": sa.Column(
                "quota_week_start_day", sa.Integer(), nullable=False, server_default="1"
            ),
            "last_schedule_status": sa.Column(
                "last_schedule_status", sa.String(length=32), nullable=True
            ),
            "last_schedule_message": sa.Column("last_schedule_message", sa.Text(), nullable=True),
            "last_schedule_checked_at": sa.Column(
                "last_schedule_checked_at", sa.DateTime(timezone=True), nullable=True
            ),
        },
    )

    _add_missing_columns(
        "playbook_runs",
        {
            "trigger_source": sa.Column(
                "trigger_source", sa.String(length=16), nullable=False, server_default="manual"
            ),
            "ignore_quota_check": sa.Column(
                "ignore_quota_check", sa.Boolean(), nullable=False, server_default=sa.false()
            ),
        },
    )

    bind = op.get_bind()
    if "playbook_runs" in set(inspect(bind).get_table_names()):
        op.execute(
            "CREATE INDEX IF NOT EXISTS ix_playbook_runs_pb_status_created "
            "ON playbook_runs (playbook_id, status, created_at)"
        )


def downgrade() -> None:
    bind = op.get_bind()
    if "playbook_runs" in set(inspect(bind).get_table_names()):
        op.execute("DROP INDEX IF EXISTS ix_playbook_runs_pb_status_created")

    _drop_existing_columns(
        "playbook_runs",
        ["ignore_quota_check", "trigger_source"],
    )
    _drop_existing_columns(
        "playbooks",
        [
            "last_schedule_checked_at",
            "last_schedule_message",
            "last_schedule_status",
            "quota_week_start_day",
            "quota_reset_time",
            "quota_max_runs",
            "quota_period",
        ],
    )
