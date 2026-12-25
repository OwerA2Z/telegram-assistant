"""add transcript_capture_rules and transcript_messages tables

Revision ID: 20261226_transcript_capture
Revises: 20261225_msg_log_indexes
Create Date: 2026-12-26
"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy import inspect

revision: str = "20261226_transcript_capture"
down_revision: Union[str, None] = "20261225_msg_log_indexes"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    bind = op.get_bind()
    existing_tables = set(inspect(bind).get_table_names())

    if "transcript_capture_rules" not in existing_tables:
        op.create_table(
            "transcript_capture_rules",
            sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
            sa.Column(
                "owner_user_id",
                sa.Integer(),
                sa.ForeignKey("admin_users.id", ondelete="CASCADE"),
                nullable=False,
            ),
            sa.Column("name", sa.String(length=120), nullable=False),
            sa.Column(
                "account_id",
                sa.Integer(),
                sa.ForeignKey("accounts.id", ondelete="SET NULL"),
                nullable=True,
            ),
            sa.Column(
                "group_id",
                sa.Integer(),
                sa.ForeignKey("groups.id", ondelete="SET NULL"),
                nullable=True,
            ),
            sa.Column("group_name_snapshot", sa.String(length=200), nullable=True),
            sa.Column("bot_identifier", sa.String(length=255), nullable=True),
            sa.Column("keywords_text", sa.Text(), nullable=True),
            sa.Column(
                "context_before_count",
                sa.Integer(),
                nullable=False,
                server_default="10",
            ),
            sa.Column(
                "context_after_seconds",
                sa.Integer(),
                nullable=False,
                server_default="600",
            ),
            sa.Column(
                "interval_seconds",
                sa.Integer(),
                nullable=False,
                server_default="60",
            ),
            sa.Column(
                "retention_days",
                sa.Integer(),
                nullable=False,
                server_default="30",
            ),
            sa.Column(
                "is_active",
                sa.Boolean(),
                nullable=False,
                server_default=sa.true(),
            ),
            sa.Column("last_message_id", sa.BigInteger(), nullable=True),
            sa.Column("window_active_until", sa.DateTime(timezone=True), nullable=True),
            sa.Column("cooldown_until", sa.DateTime(timezone=True), nullable=True),
            sa.Column("last_run_at", sa.DateTime(timezone=True), nullable=True),
            sa.Column("last_success_at", sa.DateTime(timezone=True), nullable=True),
            sa.Column(
                "last_status",
                sa.String(length=40),
                nullable=False,
                server_default="idle",
            ),
            sa.Column("last_error", sa.Text(), nullable=True),
            sa.Column(
                "total_captured",
                sa.Integer(),
                nullable=False,
                server_default="0",
            ),
            sa.Column(
                "created_at",
                sa.DateTime(timezone=True),
                server_default=sa.func.now(),
            ),
            sa.Column(
                "updated_at",
                sa.DateTime(timezone=True),
                server_default=sa.func.now(),
            ),
        )

    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_transcript_capture_rules_owner_user_id "
        "ON transcript_capture_rules (owner_user_id)"
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_tc_rules_owner_active "
        "ON transcript_capture_rules (owner_user_id, is_active, id)"
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_tc_rules_account_id "
        "ON transcript_capture_rules (account_id)"
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_tc_rules_group_id "
        "ON transcript_capture_rules (group_id)"
    )

    if "transcript_messages" not in existing_tables:
        op.create_table(
            "transcript_messages",
            sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
            sa.Column(
                "owner_user_id",
                sa.Integer(),
                sa.ForeignKey("admin_users.id", ondelete="CASCADE"),
                nullable=False,
            ),
            sa.Column(
                "rule_id",
                sa.Integer(),
                sa.ForeignKey("transcript_capture_rules.id", ondelete="CASCADE"),
                nullable=False,
            ),
            sa.Column(
                "group_id",
                sa.Integer(),
                sa.ForeignKey("groups.id", ondelete="SET NULL"),
                nullable=True,
            ),
            sa.Column("chat_id", sa.BigInteger(), nullable=True),
            sa.Column("telegram_message_id", sa.BigInteger(), nullable=False),
            sa.Column("topic_id", sa.BigInteger(), nullable=True),
            sa.Column("reply_to_msg_id", sa.BigInteger(), nullable=True),
            sa.Column("reply_to_top_id", sa.BigInteger(), nullable=True),
            sa.Column("sender_id", sa.BigInteger(), nullable=True),
            sa.Column("sender_username", sa.String(length=120), nullable=True),
            sa.Column("sender_name", sa.String(length=200), nullable=True),
            sa.Column(
                "is_bot_message",
                sa.Boolean(),
                nullable=False,
                server_default=sa.false(),
            ),
            sa.Column(
                "text_content",
                sa.Text(),
                nullable=False,
                server_default="",
            ),
            sa.Column("media_type", sa.String(length=40), nullable=True),
            sa.Column(
                "match_reason",
                sa.String(length=32),
                nullable=False,
                server_default="all",
            ),
            sa.Column("message_date", sa.DateTime(timezone=True), nullable=False),
            sa.Column("edit_date", sa.DateTime(timezone=True), nullable=True),
            sa.Column(
                "created_at",
                sa.DateTime(timezone=True),
                server_default=sa.func.now(),
            ),
            sa.Column(
                "updated_at",
                sa.DateTime(timezone=True),
                server_default=sa.func.now(),
            ),
            sa.UniqueConstraint(
                "rule_id",
                "telegram_message_id",
                name="uq_tc_msg_rule_tg_id",
            ),
        )

    op.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_tc_msg_rule_tg_id "
        "ON transcript_messages (rule_id, telegram_message_id)"
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_tc_msg_owner_rule_date "
        "ON transcript_messages (owner_user_id, rule_id, message_date, telegram_message_id)"
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_tc_msg_rule_reply "
        "ON transcript_messages (rule_id, reply_to_msg_id)"
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_tc_msg_rule_bot_date "
        "ON transcript_messages (rule_id, is_bot_message, message_date)"
    )


def downgrade() -> None:
    bind = op.get_bind()
    existing_tables = set(inspect(bind).get_table_names())

    if "transcript_messages" in existing_tables:
        op.execute("DROP INDEX IF EXISTS ix_tc_msg_rule_bot_date")
        op.execute("DROP INDEX IF EXISTS ix_tc_msg_rule_reply")
        op.execute("DROP INDEX IF EXISTS ix_tc_msg_owner_rule_date")
        # CR-06：uq_tc_msg_rule_tg_id 在 PostgreSQL 为命名 UNIQUE 约束自带索引，不能先于约束/表独立 DROP INDEX，随 drop_table 一并删除
        op.drop_table("transcript_messages")

    if "transcript_capture_rules" in existing_tables:
        op.execute("DROP INDEX IF EXISTS ix_tc_rules_group_id")
        op.execute("DROP INDEX IF EXISTS ix_tc_rules_account_id")
        op.execute("DROP INDEX IF EXISTS ix_tc_rules_owner_active")
        op.execute("DROP INDEX IF EXISTS ix_transcript_capture_rules_owner_user_id")
        op.drop_table("transcript_capture_rules")
