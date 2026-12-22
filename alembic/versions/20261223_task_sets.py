"""add task sets, per-account schedules, managed task versioning and account risk pause

Revision ID: 20261223_task_sets
Revises: 20261222_playbook_engine
Create Date: 2026-12-23
"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy import inspect

revision: str = "20261223_task_sets"
down_revision: Union[str, None] = "20261222_playbook_engine"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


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

    # 1. Create task_sets
    if "task_sets" not in tables:
        op.create_table(
            "task_sets",
            sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
            sa.Column("owner_user_id", sa.Integer(), nullable=True),
            sa.Column("code", sa.String(length=100), nullable=True),
            sa.Column("name", sa.String(length=200), nullable=False),
            sa.Column("description", sa.Text(), nullable=False, server_default=""),
            sa.Column("group_id", sa.Integer(), nullable=False),
            sa.Column("is_active", sa.Boolean(), nullable=False, server_default=sa.true()),
            sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
            sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
            sa.ForeignKeyConstraint(["owner_user_id"], ["admin_users.id"], ondelete="SET NULL"),
            sa.ForeignKeyConstraint(["group_id"], ["groups.id"], ondelete="RESTRICT"),
            sa.PrimaryKeyConstraint("id"),
        )
    op.execute("CREATE INDEX IF NOT EXISTS ix_task_sets_owner_user_id ON task_sets (owner_user_id)")
    op.execute("CREATE INDEX IF NOT EXISTS ix_task_sets_code ON task_sets (code)")
    op.execute("CREATE INDEX IF NOT EXISTS ix_task_sets_group_id ON task_sets (group_id)")
    op.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_task_sets_owner_code "
        "ON task_sets (owner_user_id, code) WHERE code IS NOT NULL"
    )

    # 2. Create task_set_items
    if "task_set_items" not in tables:
        op.create_table(
            "task_set_items",
            sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
            sa.Column("task_set_id", sa.Integer(), nullable=False),
            sa.Column("sort_order", sa.Integer(), nullable=False, server_default="0"),
            sa.Column("name", sa.String(length=200), nullable=False),
            sa.Column("default_trigger_type", sa.String(length=20), nullable=False, server_default="interval"),
            sa.Column("default_trigger_config", sa.Text(), nullable=False, server_default="{}"),
            sa.Column("default_daily_window_start", sa.String(length=5), nullable=True),
            sa.Column("default_daily_window_end", sa.String(length=5), nullable=True),
            sa.Column("message_content", sa.Text(), nullable=False, server_default=""),
            sa.Column("messages_json", sa.Text(), nullable=False, server_default="[]"),
            sa.Column("send_strategy", sa.String(length=20), nullable=False, server_default="fixed"),
            sa.Column("random_delay_min", sa.Float(), nullable=False, server_default="1.0"),
            sa.Column("random_delay_max", sa.Float(), nullable=False, server_default="10.0"),
            sa.Column("conflict_policy", sa.String(length=30), nullable=False, server_default="block_when_busy"),
            sa.Column("skip_duplicate_enqueue", sa.Boolean(), nullable=False, server_default=sa.true()),
            sa.Column("capture_reply", sa.Boolean(), nullable=False, server_default=sa.false()),
            sa.Column("bot_identifier", sa.String(length=120), nullable=True),
            sa.Column("pause_keywords", sa.Text(), nullable=True),
            sa.Column("normalize_dot_prefix", sa.Boolean(), nullable=False, server_default=sa.true()),
            sa.Column("max_retries", sa.Integer(), nullable=False, server_default="3"),
            sa.Column("is_active", sa.Boolean(), nullable=False, server_default=sa.true()),
            sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
            sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
            sa.ForeignKeyConstraint(["task_set_id"], ["task_sets.id"], ondelete="CASCADE"),
            sa.PrimaryKeyConstraint("id"),
        )
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_task_set_items_task_set_id ON task_set_items (task_set_id)"
    )

    # 3. Create task_set_accounts
    if "task_set_accounts" not in tables:
        op.create_table(
            "task_set_accounts",
            sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
            sa.Column("task_set_id", sa.Integer(), nullable=False),
            sa.Column("account_id", sa.Integer(), nullable=False),
            sa.Column("is_active", sa.Boolean(), nullable=False, server_default=sa.true()),
            sa.Column("offset_minutes", sa.Integer(), nullable=False, server_default="0"),
            sa.Column("risk_paused", sa.Boolean(), nullable=False, server_default=sa.false()),
            sa.Column("risk_paused_reason", sa.Text(), nullable=True),
            sa.Column("risk_paused_at", sa.DateTime(timezone=True), nullable=True),
            sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
            sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
            sa.ForeignKeyConstraint(["task_set_id"], ["task_sets.id"], ondelete="CASCADE"),
            sa.ForeignKeyConstraint(["account_id"], ["accounts.id"], ondelete="CASCADE"),
            sa.PrimaryKeyConstraint("id"),
            sa.UniqueConstraint("task_set_id", "account_id", name="uq_task_set_accounts_set_account"),
        )
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_task_set_accounts_task_set_id "
        "ON task_set_accounts (task_set_id)"
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_task_set_accounts_account_id "
        "ON task_set_accounts (account_id)"
    )

    # 4. Create task_set_account_overrides
    if "task_set_account_overrides" not in tables:
        op.create_table(
            "task_set_account_overrides",
            sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
            sa.Column("task_set_id", sa.Integer(), nullable=False),
            sa.Column("task_set_item_id", sa.Integer(), nullable=False),
            sa.Column("account_id", sa.Integer(), nullable=False),
            sa.Column("enabled", sa.Boolean(), nullable=True),
            sa.Column("trigger_type", sa.String(length=20), nullable=True),
            sa.Column("trigger_config", sa.Text(), nullable=True),
            sa.Column("daily_window_start", sa.String(length=5), nullable=True),
            sa.Column("daily_window_end", sa.String(length=5), nullable=True),
            sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
            sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
            sa.ForeignKeyConstraint(["task_set_id"], ["task_sets.id"], ondelete="CASCADE"),
            sa.ForeignKeyConstraint(["task_set_item_id"], ["task_set_items.id"], ondelete="CASCADE"),
            sa.ForeignKeyConstraint(["account_id"], ["accounts.id"], ondelete="CASCADE"),
            sa.PrimaryKeyConstraint("id"),
            sa.UniqueConstraint(
                "task_set_item_id", "account_id", name="uq_task_set_overrides_item_account"
            ),
        )
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_task_set_account_overrides_task_set_id "
        "ON task_set_account_overrides (task_set_id)"
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_task_set_account_overrides_task_set_item_id "
        "ON task_set_account_overrides (task_set_item_id)"
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_task_set_account_overrides_account_id "
        "ON task_set_account_overrides (account_id)"
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_task_set_overrides_set_account "
        "ON task_set_account_overrides (task_set_id, account_id)"
    )

    # 5. Extend accounts
    if "accounts" in tables:
        _add_missing_columns(
            "accounts",
            {
                "risk_paused": sa.Column(
                    "risk_paused", sa.Boolean(), nullable=False, server_default=sa.false()
                ),
                "risk_paused_reason": sa.Column("risk_paused_reason", sa.Text(), nullable=True),
                "risk_paused_at": sa.Column("risk_paused_at", sa.DateTime(timezone=True), nullable=True),
            },
        )

    # 6. Extend tasks
    if "tasks" in tables:
        _add_missing_columns(
            "tasks",
            {
                "task_set_id": sa.Column("task_set_id", sa.Integer(), nullable=True),
                "task_set_item_id": sa.Column("task_set_item_id", sa.Integer(), nullable=True),
                "managed_version": sa.Column(
                    "managed_version", sa.Integer(), nullable=False, server_default="0"
                ),
            },
        )
        op.execute("CREATE INDEX IF NOT EXISTS ix_tasks_task_set_id ON tasks (task_set_id)")
        op.execute(
            "CREATE INDEX IF NOT EXISTS ix_tasks_task_set_item_id ON tasks (task_set_item_id)"
        )
        op.execute(
            "CREATE UNIQUE INDEX IF NOT EXISTS uq_tasks_managed_item_account "
            "ON tasks (task_set_item_id, account_id) "
            "WHERE task_set_item_id IS NOT NULL AND account_id IS NOT NULL"
        )
        if not is_sqlite:
            existing_fks = {
                fk["name"]
                for fk in inspect(bind).get_foreign_keys("tasks")
                if fk.get("name")
            }
            if "tasks_task_set_id_fkey" not in existing_fks:
                op.execute(
                    sa.text(
                        "DELETE FROM tasks "
                        "WHERE task_set_id IS NOT NULL "
                        "AND NOT EXISTS (SELECT 1 FROM task_sets WHERE task_sets.id = tasks.task_set_id)"
                    )
                )
                op.create_foreign_key(
                    "tasks_task_set_id_fkey",
                    "tasks",
                    "task_sets",
                    ["task_set_id"],
                    ["id"],
                    ondelete="CASCADE",
                )
            if "tasks_task_set_item_id_fkey" not in existing_fks:
                op.execute(
                    sa.text(
                        "DELETE FROM tasks "
                        "WHERE task_set_item_id IS NOT NULL "
                        "AND NOT EXISTS (SELECT 1 FROM task_set_items WHERE task_set_items.id = tasks.task_set_item_id)"
                    )
                )
                op.create_foreign_key(
                    "tasks_task_set_item_id_fkey",
                    "tasks",
                    "task_set_items",
                    ["task_set_item_id"],
                    ["id"],
                    ondelete="CASCADE",
                )

    # 7. Extend task_queue_items (intentional audit columns without FK)
    if "task_queue_items" in tables:
        _add_missing_columns(
            "task_queue_items",
            {
                "managed_task_set_id": sa.Column("managed_task_set_id", sa.Integer(), nullable=True),
                "managed_version": sa.Column("managed_version", sa.Integer(), nullable=True),
            },
        )
        op.execute(
            "CREATE INDEX IF NOT EXISTS ix_task_queue_items_managed_task_set_id "
            "ON task_queue_items (managed_task_set_id)"
        )


def downgrade() -> None:
    # CR-07 Fail-Closed: 存在任何未隔离的受管任务或受管队列记录时坚决拒绝降级，
    # 防止删去来源列后旧版本把受管记录暴露给普通任务列表、命令集导出或队列重试。
    bind = op.get_bind()
    is_sqlite = bind.dialect.name == "sqlite"
    inspector = inspect(bind)
    tables = set(inspector.get_table_names())

    if "tasks" in tables:
        task_cols = {col["name"] for col in inspector.get_columns("tasks")}
        if "task_set_id" in task_cols:
            managed_task_count = (
                bind.execute(
                    sa.text("SELECT COUNT(*) FROM tasks WHERE task_set_id IS NOT NULL")
                ).scalar()
                or 0
            )
            if managed_task_count > 0:
                raise RuntimeError(
                    f"拒绝降级：检测到 {managed_task_count} 条未隔离受管任务 (tasks.task_set_id IS NOT NULL)。"
                    "请先停服、完成全量备份并离线清理受管派生任务与受管队列记录后再执行降级。"
                )

    if "task_queue_items" in tables:
        queue_cols = {col["name"] for col in inspector.get_columns("task_queue_items")}
        if "managed_task_set_id" in queue_cols:
            managed_queue_count = (
                bind.execute(
                    sa.text(
                        "SELECT COUNT(*) FROM task_queue_items "
                        "WHERE managed_task_set_id IS NOT NULL"
                    )
                ).scalar()
                or 0
            )
            if managed_queue_count > 0:
                raise RuntimeError(
                    f"拒绝降级：检测到 {managed_queue_count} 条未隔离受管队列记录 "
                    "(task_queue_items.managed_task_set_id IS NOT NULL)。"
                    "请先停服、完成全量备份并离线清理受管队列记录后再执行降级。"
                )

    # 1. Remove task_queue_items extension columns
    if "task_queue_items" in tables:
        queue_cols = {col["name"] for col in inspector.get_columns("task_queue_items")}
        op.execute("DROP INDEX IF EXISTS ix_task_queue_items_managed_task_set_id")
        cols_to_drop = [c for c in ("managed_task_set_id", "managed_version") if c in queue_cols]
        if cols_to_drop:
            if is_sqlite:
                with op.batch_alter_table("task_queue_items", recreate="always") as batch_op:
                    for col in cols_to_drop:
                        batch_op.drop_column(col)
            else:
                for col in cols_to_drop:
                    op.drop_column("task_queue_items", col)

    # 2. Remove tasks extension columns, indexes and FKs
    if "tasks" in tables:
        task_cols = {col["name"] for col in inspector.get_columns("tasks")}
        op.execute("DROP INDEX IF EXISTS uq_tasks_managed_item_account")
        op.execute("DROP INDEX IF EXISTS ix_tasks_task_set_id")
        op.execute("DROP INDEX IF EXISTS ix_tasks_task_set_item_id")
        if not is_sqlite:
            for fk in inspector.get_foreign_keys("tasks"):
                if fk.get("referred_table") in {"task_sets", "task_set_items"} and fk.get("name"):
                    op.drop_constraint(fk["name"], "tasks", type_="foreignkey")
        cols_to_drop = [
            c for c in ("task_set_id", "task_set_item_id", "managed_version") if c in task_cols
        ]
        if cols_to_drop:
            if is_sqlite:
                # 先移除部分唯一索引，避免 SQLite batch 重建丢弃 WHERE 条件，重建后精确恢复。
                op.execute("DROP INDEX IF EXISTS uq_tasks_owner_code")
                with op.batch_alter_table("tasks", recreate="always") as batch_op:
                    for col in cols_to_drop:
                        batch_op.drop_column(col)
                op.execute(
                    "CREATE UNIQUE INDEX IF NOT EXISTS uq_tasks_owner_code "
                    "ON tasks (owner_user_id, code) WHERE code IS NOT NULL"
                )
            else:
                for col in cols_to_drop:
                    op.drop_column("tasks", col)

    # 3. Remove accounts extension columns
    if "accounts" in tables:
        acc_cols = {col["name"] for col in inspector.get_columns("accounts")}
        cols_to_drop = [
            c for c in ("risk_paused", "risk_paused_reason", "risk_paused_at") if c in acc_cols
        ]
        if cols_to_drop:
            if is_sqlite:
                with op.batch_alter_table("accounts", recreate="always") as batch_op:
                    for col in cols_to_drop:
                        batch_op.drop_column(col)
            else:
                for col in cols_to_drop:
                    op.drop_column("accounts", col)

    # 4. Drop task_set tables in reverse dependency order
    for table_name in (
        "task_set_account_overrides",
        "task_set_accounts",
        "task_set_items",
        "task_sets",
    ):
        if table_name in tables:
            op.drop_table(table_name)
