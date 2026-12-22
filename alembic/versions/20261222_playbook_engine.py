"""add multi-account playbook engine, exclusive locks and command set columns

Revision ID: 20261222_playbook_engine
Revises: 20260812_task_queue
Create Date: 2026-12-22
"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy import inspect

revision: str = "20261222_playbook_engine"
down_revision: Union[str, None] = "20260812_task_queue"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

DEFAULT_HUMAN_VERIFY_KEYWORDS_JSON = '["自证","验证码","举报机器人"]'


def _add_missing_columns(table_name: str, columns: dict[str, sa.Column]) -> None:
    bind = op.get_bind()
    existing_columns = {col["name"] for col in inspect(bind).get_columns(table_name)}
    for name, column in columns.items():
        if name not in existing_columns:
            op.add_column(table_name, column)


def upgrade() -> None:
    bind = op.get_bind()
    is_sqlite = bind.dialect.name == "sqlite"
    tables = set(inspect(bind).get_table_names())

    # 1. Extend accounts
    if "accounts" in tables:
        _add_missing_columns(
            "accounts",
            {
                "tags_json": sa.Column("tags_json", sa.Text(), nullable=False, server_default="[]"),
                "custom_vars_json": sa.Column("custom_vars_json", sa.Text(), nullable=False, server_default="{}"),
            },
        )

    # 2. Extend tasks
    if "tasks" in tables:
        _add_missing_columns(
            "tasks",
            {
                "code": sa.Column("code", sa.String(length=100), nullable=True),
                "account_selector_json": sa.Column("account_selector_json", sa.Text(), nullable=True),
                "stagger_min_seconds": sa.Column("stagger_min_seconds", sa.Float(), nullable=False, server_default="0"),
                "stagger_max_seconds": sa.Column("stagger_max_seconds", sa.Float(), nullable=False, server_default="0"),
                "conflict_policy": sa.Column(
                    "conflict_policy", sa.String(length=30), nullable=False, server_default="block_when_busy"
                ),
                "skip_duplicate_enqueue": sa.Column(
                    "skip_duplicate_enqueue", sa.Boolean(), nullable=False, server_default=sa.true()
                ),
                "daily_window_start": sa.Column("daily_window_start", sa.String(length=5), nullable=True),
                "daily_window_end": sa.Column("daily_window_end", sa.String(length=5), nullable=True),
                "capture_reply": sa.Column("capture_reply", sa.Boolean(), nullable=False, server_default=sa.false()),
                "bot_identifier": sa.Column("bot_identifier", sa.String(length=120), nullable=True),
                "pause_keywords": sa.Column("pause_keywords", sa.Text(), nullable=True),
                "normalize_dot_prefix": sa.Column(
                    "normalize_dot_prefix", sa.Boolean(), nullable=False, server_default=sa.false()
                ),
            },
        )
        op.execute("CREATE INDEX IF NOT EXISTS ix_tasks_code ON tasks (code)")
        op.execute(
            "CREATE UNIQUE INDEX IF NOT EXISTS uq_tasks_owner_code "
            "ON tasks (owner_user_id, code) WHERE code IS NOT NULL"
        )

    # 3. Extend task_queue_items
    if "task_queue_items" in tables:
        _add_missing_columns(
            "task_queue_items",
            {
                "conflict_policy": sa.Column(
                    "conflict_policy", sa.String(length=30), nullable=False, server_default="block_when_busy"
                ),
                "rate_limit_deferrals": sa.Column(
                    "rate_limit_deferrals", sa.Integer(), nullable=False, server_default="0"
                ),
                "capture_reply": sa.Column("capture_reply", sa.Boolean(), nullable=False, server_default=sa.false()),
                "bot_identifier": sa.Column("bot_identifier", sa.String(length=120), nullable=True),
                "pause_keywords": sa.Column("pause_keywords", sa.Text(), nullable=True),
                "normalize_dot_prefix": sa.Column(
                    "normalize_dot_prefix", sa.Boolean(), nullable=False, server_default=sa.false()
                ),
            },
        )

    # 4. Create account_exclusive_locks
    if "account_exclusive_locks" not in tables:
        op.create_table(
            "account_exclusive_locks",
            sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
            sa.Column("account_id", sa.Integer(), nullable=False),
            sa.Column("owner_user_id", sa.Integer(), nullable=False),
            sa.Column("lock_mode", sa.String(length=30), nullable=False, server_default="playbook"),
            sa.Column("holder_type", sa.String(length=30), nullable=False, server_default="playbook_run"),
            sa.Column("holder_id", sa.Integer(), nullable=False),
            sa.Column("lock_token", sa.String(length=100), nullable=False),
            sa.Column("acquired_at", sa.DateTime(timezone=True), nullable=False),
            sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
            sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
            sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
            sa.ForeignKeyConstraint(["account_id"], ["accounts.id"], ondelete="CASCADE"),
            sa.ForeignKeyConstraint(["owner_user_id"], ["admin_users.id"], ondelete="CASCADE"),
            sa.PrimaryKeyConstraint("id"),
            sa.UniqueConstraint("account_id", name="uq_account_exclusive_locks_account_id"),
        )
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_account_exclusive_locks_owner_user_id "
        "ON account_exclusive_locks (owner_user_id)"
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_account_exclusive_locks_holder_id "
        "ON account_exclusive_locks (holder_id)"
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_account_exclusive_locks_lock_token "
        "ON account_exclusive_locks (lock_token)"
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_account_exclusive_locks_expires_at "
        "ON account_exclusive_locks (expires_at)"
    )

    # 5. Create playbooks
    if "playbooks" not in tables:
        op.create_table(
            "playbooks",
            sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
            sa.Column("owner_user_id", sa.Integer(), nullable=False),
            sa.Column("code", sa.String(length=100), nullable=False),
            sa.Column("name", sa.String(length=200), nullable=False),
            sa.Column("description", sa.Text(), nullable=False, server_default=""),
            sa.Column("group_id", sa.Integer(), nullable=True),
            sa.Column("bot_identifier", sa.String(length=120), nullable=True),
            sa.Column("trigger_type", sa.String(length=20), nullable=False, server_default="manual"),
            sa.Column("trigger_config", sa.Text(), nullable=False, server_default="{}"),
            sa.Column("daily_window_start", sa.String(length=5), nullable=True),
            sa.Column("daily_window_end", sa.String(length=5), nullable=True),
            sa.Column("is_active", sa.Boolean(), nullable=False, server_default=sa.true()),
            sa.Column("exclusive_lock", sa.Boolean(), nullable=False, server_default=sa.true()),
            sa.Column("max_lock_ttl_seconds", sa.Integer(), nullable=False, server_default="600"),
            sa.Column("cancel_queued_conflict_tasks", sa.Boolean(), nullable=False, server_default=sa.false()),
            sa.Column("normalize_dot_prefix", sa.Boolean(), nullable=False, server_default=sa.true()),
            sa.Column(
                "human_verify_keywords_json",
                sa.Text(),
                nullable=False,
                server_default=DEFAULT_HUMAN_VERIFY_KEYWORDS_JSON,
            ),
            sa.Column("vars_json", sa.Text(), nullable=False, server_default="{}"),
            sa.Column("roles_json", sa.Text(), nullable=False, server_default="{}"),
            sa.Column("steps_json", sa.Text(), nullable=False, server_default="[]"),
            sa.Column("on_failure_steps_json", sa.Text(), nullable=False, server_default="[]"),
            sa.Column("last_run_at", sa.DateTime(timezone=True), nullable=True),
            sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
            sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
            sa.ForeignKeyConstraint(["owner_user_id"], ["admin_users.id"], ondelete="CASCADE"),
            sa.ForeignKeyConstraint(["group_id"], ["groups.id"], ondelete="SET NULL"),
            sa.PrimaryKeyConstraint("id"),
            sa.UniqueConstraint("owner_user_id", "code", name="uq_playbooks_owner_code"),
        )
    op.execute("CREATE INDEX IF NOT EXISTS ix_playbooks_owner_user_id ON playbooks (owner_user_id)")

    # 6. Create playbook_runs
    if "playbook_runs" not in tables:
        op.create_table(
            "playbook_runs",
            sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
            sa.Column("playbook_id", sa.Integer(), nullable=True),
            sa.Column("owner_user_id", sa.Integer(), nullable=False),
            sa.Column("snapshot_json", sa.Text(), nullable=False),
            sa.Column("resolved_roles_json", sa.Text(), nullable=False, server_default="{}"),
            sa.Column("context_vars_json", sa.Text(), nullable=False, server_default="{}"),
            sa.Column("current_step_index", sa.Integer(), nullable=False, server_default="0"),
            sa.Column("status", sa.String(length=30), nullable=False, server_default="pending"),
            sa.Column("execution_token", sa.String(length=100), nullable=True),
            sa.Column("lock_token", sa.String(length=100), nullable=True),
            sa.Column("heartbeat_at", sa.DateTime(timezone=True), nullable=True),
            sa.Column("started_at", sa.DateTime(timezone=True), nullable=True),
            sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
            sa.Column("error_message", sa.Text(), nullable=True),
            sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
            sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
            sa.ForeignKeyConstraint(["playbook_id"], ["playbooks.id"], ondelete="SET NULL"),
            sa.ForeignKeyConstraint(["owner_user_id"], ["admin_users.id"], ondelete="CASCADE"),
            sa.PrimaryKeyConstraint("id"),
        )
    op.execute("CREATE INDEX IF NOT EXISTS ix_playbook_runs_playbook_id ON playbook_runs (playbook_id)")
    op.execute("CREATE INDEX IF NOT EXISTS ix_playbook_runs_owner_user_id ON playbook_runs (owner_user_id)")
    op.execute("CREATE INDEX IF NOT EXISTS ix_playbook_runs_status ON playbook_runs (status)")
    op.execute("CREATE INDEX IF NOT EXISTS ix_playbook_runs_heartbeat_at ON playbook_runs (heartbeat_at)")

    # 7. Create playbook_run_steps
    if "playbook_run_steps" not in tables:
        op.create_table(
            "playbook_run_steps",
            sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
            sa.Column("run_id", sa.Integer(), nullable=False),
            sa.Column("step_index", sa.Integer(), nullable=False),
            sa.Column("step_id", sa.String(length=100), nullable=False),
            sa.Column("step_type", sa.String(length=30), nullable=False),
            sa.Column("phase", sa.String(length=20), nullable=False, server_default="main"),
            sa.Column("role_name", sa.String(length=60), nullable=True),
            sa.Column("account_id", sa.Integer(), nullable=True),
            sa.Column("rendered_command", sa.Text(), nullable=True),
            sa.Column("telegram_message_id", sa.Integer(), nullable=True),
            sa.Column("bot_reply_text", sa.Text(), nullable=True),
            sa.Column("bot_reply_msg_id", sa.Integer(), nullable=True),
            sa.Column("extracted_vars_json", sa.Text(), nullable=True),
            sa.Column("status", sa.String(length=30), nullable=False),
            sa.Column("error_message", sa.Text(), nullable=True),
            sa.Column("duration_ms", sa.Float(), nullable=True),
            sa.Column("started_at", sa.DateTime(timezone=True), nullable=True),
            sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
            sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
            sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
            sa.ForeignKeyConstraint(["run_id"], ["playbook_runs.id"], ondelete="CASCADE"),
            sa.ForeignKeyConstraint(["account_id"], ["accounts.id"], ondelete="SET NULL"),
            sa.PrimaryKeyConstraint("id"),
        )
    op.execute("CREATE INDEX IF NOT EXISTS ix_playbook_run_steps_run_id ON playbook_run_steps (run_id)")

    # 8. Extend message_logs (after playbook_runs exists)
    if "message_logs" in tables:
        _add_missing_columns(
            "message_logs",
            {
                "playbook_run_id": sa.Column("playbook_run_id", sa.Integer(), nullable=True),
                "telegram_message_id": sa.Column("telegram_message_id", sa.Integer(), nullable=True),
                "bot_reply_text": sa.Column("bot_reply_text", sa.Text(), nullable=True),
                "bot_reply_msg_id": sa.Column("bot_reply_msg_id", sa.Integer(), nullable=True),
                "extracted_vars_json": sa.Column("extracted_vars_json", sa.Text(), nullable=True),
            },
        )
        op.execute(
            "CREATE INDEX IF NOT EXISTS ix_message_logs_playbook_run_id ON message_logs (playbook_run_id)"
        )
        if not is_sqlite:
            existing_fks = {
                fk["name"]
                for fk in inspect(bind).get_foreign_keys("message_logs")
                if fk.get("name")
            }
            if "message_logs_playbook_run_id_fkey" not in existing_fks:
                op.execute(
                    sa.text(
                        "UPDATE message_logs "
                        "SET playbook_run_id = NULL "
                        "WHERE playbook_run_id IS NOT NULL "
                        "AND NOT EXISTS (SELECT 1 FROM playbook_runs WHERE playbook_runs.id = message_logs.playbook_run_id)"
                    )
                )
                op.create_foreign_key(
                    "message_logs_playbook_run_id_fkey",
                    "message_logs",
                    "playbook_runs",
                    ["playbook_run_id"],
                    ["id"],
                    ondelete="SET NULL",
                )


def downgrade() -> None:
    # 降级前先安全解除 message_logs 指向 playbook_runs 的外键约束并置空关联，
    # 保留既有核心表扩展列以防误删历史数据。
    bind = op.get_bind()
    is_sqlite = bind.dialect.name == "sqlite"
    inspector = inspect(bind)
    tables = set(inspector.get_table_names())

    if "message_logs" in tables:
        msg_cols = {col["name"] for col in inspector.get_columns("message_logs")}
        if not is_sqlite:
            for fk in inspector.get_foreign_keys("message_logs"):
                if fk.get("referred_table") == "playbook_runs" and fk.get("name"):
                    op.drop_constraint(fk["name"], "message_logs", type_="foreignkey")
        if "playbook_run_id" in msg_cols:
            op.execute(sa.text("UPDATE message_logs SET playbook_run_id = NULL WHERE playbook_run_id IS NOT NULL"))
        if is_sqlite:
            # SQLite 若表定义本身含 FK，通过 batch_alter_table 重建移除指向 playbook_runs 的 FK
            fks_to_drop = [
                fk for fk in inspector.get_foreign_keys("message_logs")
                if fk.get("referred_table") == "playbook_runs"
            ]
            if fks_to_drop:
                with op.batch_alter_table("message_logs", recreate="always") as batch_op:
                    for fk in fks_to_drop:
                        if fk.get("name"):
                            batch_op.drop_constraint(fk["name"], type_="foreignkey")

    for table_name in (
        "playbook_run_steps",
        "playbook_runs",
        "playbooks",
        "account_exclusive_locks",
    ):
        if table_name in tables:
            op.drop_table(table_name)
