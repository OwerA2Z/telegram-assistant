"""add composite indexes for message_logs filtering and pagination

Revision ID: 20261225_msg_log_indexes
Revises: 20261225_pb_quota_cooldowns
Create Date: 2026-12-25
"""

from typing import Sequence, Union

from alembic import op
from sqlalchemy import inspect

revision: str = "20261225_msg_log_indexes"
down_revision: Union[str, None] = "20261225_pb_quota_cooldowns"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    bind = op.get_bind()
    existing_tables = set(inspect(bind).get_table_names())
    if "message_logs" in existing_tables:
        op.execute(
            "CREATE INDEX IF NOT EXISTS ix_message_logs_owner_id "
            "ON message_logs (owner_user_id, id)"
        )
        op.execute(
            "CREATE INDEX IF NOT EXISTS ix_message_logs_owner_status_id "
            "ON message_logs (owner_user_id, status, id)"
        )
        op.execute(
            "CREATE INDEX IF NOT EXISTS ix_message_logs_task_id_id "
            "ON message_logs (task_id, id)"
        )
        op.execute(
            "CREATE INDEX IF NOT EXISTS ix_message_logs_account_id_id "
            "ON message_logs (account_id, id)"
        )


def downgrade() -> None:
    bind = op.get_bind()
    existing_tables = set(inspect(bind).get_table_names())
    if "message_logs" in existing_tables:
        op.execute("DROP INDEX IF EXISTS ix_message_logs_account_id_id")
        op.execute("DROP INDEX IF EXISTS ix_message_logs_task_id_id")
        op.execute("DROP INDEX IF EXISTS ix_message_logs_owner_status_id")
        op.execute("DROP INDEX IF EXISTS ix_message_logs_owner_id")
