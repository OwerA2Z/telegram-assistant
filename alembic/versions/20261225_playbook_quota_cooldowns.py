"""add playbook quota cooldowns table

Revision ID: 20261225_pb_quota_cooldowns
Revises: 20261224_tpl_manual_batch
Create Date: 2026-12-25
"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy import inspect

revision: str = "20261225_pb_quota_cooldowns"
down_revision: Union[str, None] = "20261224_tpl_manual_batch"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    bind = op.get_bind()
    existing_tables = set(inspect(bind).get_table_names())

    if "playbook_quota_cooldowns" not in existing_tables:
        op.create_table(
            "playbook_quota_cooldowns",
            sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
            sa.Column(
                "owner_user_id",
                sa.Integer(),
                sa.ForeignKey("admin_users.id", ondelete="CASCADE"),
                nullable=False,
            ),
            sa.Column(
                "playbook_id",
                sa.Integer(),
                sa.ForeignKey("playbooks.id", ondelete="CASCADE"),
                nullable=False,
            ),
            sa.Column("scope_type", sa.String(length=16), nullable=False),
            sa.Column(
                "account_id",
                sa.Integer(),
                sa.ForeignKey("accounts.id", ondelete="CASCADE"),
                nullable=True,
            ),
            sa.Column("scope_key", sa.String(length=64), nullable=False),
            sa.Column(
                "triggered_account_id",
                sa.Integer(),
                sa.ForeignKey("accounts.id", ondelete="SET NULL"),
                nullable=True,
            ),
            sa.Column("triggered_step_id", sa.String(length=100), nullable=True),
            sa.Column(
                "triggered_run_id",
                sa.Integer(),
                sa.ForeignKey("playbook_runs.id", ondelete="SET NULL"),
                nullable=True,
            ),
            sa.Column("cooldown_until", sa.DateTime(timezone=True), nullable=False),
            sa.Column("reason", sa.Text(), nullable=True),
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
            sa.UniqueConstraint("playbook_id", "scope_key", name="uq_pb_quota_cooldown_pb_scope"),
        )
        op.execute(
            "CREATE INDEX IF NOT EXISTS ix_playbook_quota_cooldowns_owner_user_id "
            "ON playbook_quota_cooldowns (owner_user_id)"
        )
        op.execute(
            "CREATE INDEX IF NOT EXISTS ix_playbook_quota_cooldowns_playbook_id "
            "ON playbook_quota_cooldowns (playbook_id)"
        )
        op.execute(
            "CREATE INDEX IF NOT EXISTS ix_playbook_quota_cooldowns_cooldown_until "
            "ON playbook_quota_cooldowns (cooldown_until)"
        )
        op.execute(
            "CREATE INDEX IF NOT EXISTS ix_pb_quota_cooldown_owner_pb_until "
            "ON playbook_quota_cooldowns (owner_user_id, playbook_id, cooldown_until)"
        )


def downgrade() -> None:
    bind = op.get_bind()
    tables = set(inspect(bind).get_table_names())
    if "playbook_quota_cooldowns" in tables:
        op.drop_table("playbook_quota_cooldowns")
