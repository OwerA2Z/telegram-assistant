"""add playbook output templates and manual loop batches

Revision ID: 20261224_tpl_manual_batch
Revises: 20261224_playbook_quota_schedule
Create Date: 2026-12-24
"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy import inspect

# CR-C01：Alembic 1.14.0 默认 alembic_version.version_num 为 String(32)，PostgreSQL 严格限长 32 字符。
revision: str = "20261224_tpl_manual_batch"
down_revision: Union[str, None] = "20261224_playbook_quota_schedule"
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
    bind = op.get_bind()
    existing_tables = set(inspect(bind).get_table_names())

    if "playbook_output_templates" not in existing_tables:
        op.create_table(
            "playbook_output_templates",
            sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
            sa.Column(
                "owner_user_id",
                sa.Integer(),
                sa.ForeignKey("admin_users.id", ondelete="CASCADE"),
                nullable=False,
            ),
            sa.Column("code", sa.String(length=100), nullable=False),
            sa.Column("name", sa.String(length=200), nullable=False),
            sa.Column("description", sa.Text(), server_default="", nullable=False),
            sa.Column("template_type", sa.String(length=32), nullable=False),
            sa.Column("default_mount_point", sa.String(length=32), nullable=False),
            sa.Column("config_json", sa.Text(), server_default="{}", nullable=False),
            sa.Column("is_preset", sa.Boolean(), server_default=sa.false(), nullable=False),
            sa.Column("is_active", sa.Boolean(), server_default=sa.true(), nullable=False),
            sa.Column(
                "created_at",
                sa.DateTime(timezone=True),
                server_default=sa.func.now(),
                nullable=False,
            ),
            sa.Column(
                "updated_at",
                sa.DateTime(timezone=True),
                server_default=sa.func.now(),
                nullable=False,
            ),
            sa.PrimaryKeyConstraint("id"),
            sa.UniqueConstraint("owner_user_id", "code", name="uq_pb_output_tpl_owner_code"),
        )
        op.execute(
            "CREATE INDEX IF NOT EXISTS ix_playbook_output_templates_owner_user_id "
            "ON playbook_output_templates (owner_user_id)"
        )

    if "playbook_manual_batches" not in existing_tables:
        op.create_table(
            "playbook_manual_batches",
            sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
            sa.Column(
                "playbook_id",
                sa.Integer(),
                sa.ForeignKey("playbooks.id", ondelete="SET NULL"),
                nullable=True,
            ),
            sa.Column(
                "owner_user_id",
                sa.Integer(),
                sa.ForeignKey("admin_users.id", ondelete="CASCADE"),
                nullable=False,
            ),
            sa.Column("total_rounds", sa.Integer(), nullable=False),
            sa.Column("executed_rounds", sa.Integer(), server_default="0", nullable=False),
            sa.Column("completed_rounds", sa.Integer(), server_default="0", nullable=False),
            sa.Column("failed_rounds", sa.Integer(), server_default="0", nullable=False),
            sa.Column("current_round", sa.Integer(), server_default="0", nullable=False),
            sa.Column("interval_seconds", sa.Integer(), server_default="0", nullable=False),
            sa.Column("continue_on_error", sa.Boolean(), server_default=sa.false(), nullable=False),
            sa.Column(
                "ignore_rate_limit_check", sa.Boolean(), server_default=sa.false(), nullable=False
            ),
            sa.Column(
                "ignore_quota_check", sa.Boolean(), server_default=sa.false(), nullable=False
            ),
            sa.Column("override_vars_json", sa.Text(), server_default="{}", nullable=False),
            sa.Column("status", sa.String(length=30), server_default="running", nullable=False),
            sa.Column("current_run_id", sa.Integer(), nullable=True),
            sa.Column("next_round_at", sa.DateTime(timezone=True), nullable=True),
            sa.Column("execution_token", sa.String(length=100), nullable=True),
            sa.Column("heartbeat_at", sa.DateTime(timezone=True), nullable=True),
            sa.Column("stop_reason", sa.Text(), nullable=True),
            sa.Column("started_at", sa.DateTime(timezone=True), nullable=True),
            sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
            sa.Column(
                "created_at",
                sa.DateTime(timezone=True),
                server_default=sa.func.now(),
                nullable=False,
            ),
            sa.Column(
                "updated_at",
                sa.DateTime(timezone=True),
                server_default=sa.func.now(),
                nullable=False,
            ),
            sa.PrimaryKeyConstraint("id"),
        )
        op.execute(
            "CREATE INDEX IF NOT EXISTS ix_playbook_manual_batches_playbook_id "
            "ON playbook_manual_batches (playbook_id)"
        )
        op.execute(
            "CREATE INDEX IF NOT EXISTS ix_playbook_manual_batches_owner_user_id "
            "ON playbook_manual_batches (owner_user_id)"
        )
        op.execute(
            "CREATE INDEX IF NOT EXISTS ix_playbook_manual_batches_status "
            "ON playbook_manual_batches (status)"
        )
        op.execute(
            "CREATE INDEX IF NOT EXISTS ix_playbook_manual_batches_heartbeat_at "
            "ON playbook_manual_batches (heartbeat_at)"
        )
        op.execute(
            "CREATE INDEX IF NOT EXISTS ix_pb_manual_batches_pb_status "
            "ON playbook_manual_batches (playbook_id, status)"
        )
        op.execute(
            "CREATE INDEX IF NOT EXISTS ix_pb_manual_batches_owner_created "
            "ON playbook_manual_batches (owner_user_id, created_at)"
        )

    _add_missing_columns(
        "playbooks",
        {
            "output_template_mounts_json": sa.Column(
                "output_template_mounts_json", sa.Text(), nullable=False, server_default="[]"
            ),
        },
    )

    _add_missing_columns(
        "playbook_runs",
        {
            "manual_batch_id": sa.Column("manual_batch_id", sa.Integer(), nullable=True),
            "batch_round_index": sa.Column("batch_round_index", sa.Integer(), nullable=True),
            "batch_total_rounds": sa.Column("batch_total_rounds", sa.Integer(), nullable=True),
        },
    )
    if "playbook_runs" in set(inspect(bind).get_table_names()):
        op.execute(
            "CREATE INDEX IF NOT EXISTS ix_playbook_runs_manual_batch_id "
            "ON playbook_runs (manual_batch_id)"
        )


def downgrade() -> None:
    bind = op.get_bind()
    tables = set(inspect(bind).get_table_names())
    if "playbook_runs" in tables:
        op.execute("DROP INDEX IF EXISTS ix_playbook_runs_manual_batch_id")

    _drop_existing_columns(
        "playbook_runs",
        ["batch_total_rounds", "batch_round_index", "manual_batch_id"],
    )
    _drop_existing_columns(
        "playbooks",
        ["output_template_mounts_json"],
    )

    if "playbook_manual_batches" in tables:
        op.drop_table("playbook_manual_batches")
    if "playbook_output_templates" in tables:
        op.drop_table("playbook_output_templates")
