"""add persistent telegram task queue

Revision ID: 20260812_task_queue
Revises:
Create Date: 2026-08-12
"""

import json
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
    is_sqlite = bind.dialect.name == "sqlite"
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
    else:
        existing_columns = {
            column["name"] for column in inspect(bind).get_columns("system_settings")
        }
        missing_columns = {
            "value": sa.Column("value", sa.Text(), nullable=False, server_default=""),
            "description": sa.Column("description", sa.Text(), nullable=False, server_default=""),
            "created_at": (
                sa.Column("created_at", sa.DateTime(timezone=True), nullable=True)
                if is_sqlite
                else sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False)
            ),
            "updated_at": (
                sa.Column("updated_at", sa.DateTime(timezone=True), nullable=True)
                if is_sqlite
                else sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False)
            ),
        }
        for name, column in missing_columns.items():
            if name not in existing_columns:
                op.add_column("system_settings", column)
                if is_sqlite and name in {"created_at", "updated_at"}:
                    op.execute(sa.text(f"UPDATE system_settings SET {name} = CURRENT_TIMESTAMP WHERE {name} IS NULL"))

    if "task_queue_items" not in tables:
        op.create_table(
            "task_queue_items",
            sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
            sa.Column("task_id", sa.Integer(), nullable=True),
            sa.Column("owner_user_id", sa.Integer(), nullable=True),
            sa.Column("account_id", sa.Integer(), nullable=True),
            sa.Column("group_id", sa.Integer(), nullable=True),
            sa.Column("message_content", sa.Text(), nullable=False, server_default=""),
            sa.Column("messages_json", sa.Text(), nullable=False, server_default="[]"),
            sa.Column("random_delay_min", sa.Float(), nullable=False, server_default="0"),
            sa.Column("random_delay_max", sa.Float(), nullable=False, server_default="0"),
            sa.Column("max_retries", sa.Integer(), nullable=False, server_default="0"),
            sa.Column("end_time", sa.DateTime(timezone=True), nullable=True),
            sa.Column("status", sa.String(length=20), nullable=False, server_default="pending"),
            sa.Column("available_at", sa.DateTime(timezone=True), nullable=False),
            sa.Column("attempts", sa.Integer(), nullable=False, server_default="0"),
            sa.Column("max_attempts", sa.Integer(), nullable=False, server_default="1"),
            sa.Column("execution_token", sa.String(length=100), nullable=True),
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
    else:
        existing_columns = {
            column["name"] for column in inspect(bind).get_columns("task_queue_items")
        }
        # 兼容上一轮只创建了基础队列表的数据库，不能只补快照字段。
        # 这里与启动自检保持同一组字段，确保直接执行 Alembic 也能完成升级。
        missing_columns = {
            "task_id": sa.Column("task_id", sa.Integer(), nullable=True),
            "owner_user_id": sa.Column("owner_user_id", sa.Integer(), nullable=True),
            "account_id": sa.Column("account_id", sa.Integer(), nullable=True),
            "group_id": sa.Column("group_id", sa.Integer(), nullable=True),
            "message_content": sa.Column("message_content", sa.Text(), nullable=False, server_default=""),
            "messages_json": sa.Column("messages_json", sa.Text(), nullable=False, server_default="[]"),
            "random_delay_min": sa.Column("random_delay_min", sa.Float(), nullable=False, server_default="0"),
            "random_delay_max": sa.Column("random_delay_max", sa.Float(), nullable=False, server_default="0"),
            "max_retries": sa.Column("max_retries", sa.Integer(), nullable=False, server_default="0"),
            "end_time": sa.Column("end_time", sa.DateTime(timezone=True), nullable=True),
            "status": sa.Column("status", sa.String(length=20), nullable=False, server_default="pending"),
            "available_at": (
                sa.Column("available_at", sa.DateTime(timezone=True), nullable=True)
                if is_sqlite
                else sa.Column("available_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now())
            ),
            "attempts": sa.Column("attempts", sa.Integer(), nullable=False, server_default="0"),
            "max_attempts": sa.Column("max_attempts", sa.Integer(), nullable=False, server_default="1"),
            "execution_token": sa.Column("execution_token", sa.String(length=100), nullable=True),
            "last_error": sa.Column("last_error", sa.Text(), nullable=True),
            "started_at": sa.Column("started_at", sa.DateTime(timezone=True), nullable=True),
            "heartbeat_at": sa.Column("heartbeat_at", sa.DateTime(timezone=True), nullable=True),
            "completed_at": sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
            "created_at": (
                sa.Column("created_at", sa.DateTime(timezone=True), nullable=True)
                if is_sqlite
                else sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now())
            ),
            "updated_at": (
                sa.Column("updated_at", sa.DateTime(timezone=True), nullable=True)
                if is_sqlite
                else sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now())
            ),
        }
        for name, column in missing_columns.items():
            if name not in existing_columns:
                op.add_column("task_queue_items", column)
                if is_sqlite and name in {"available_at", "created_at", "updated_at"}:
                    op.execute(sa.text(f"UPDATE task_queue_items SET {name} = CURRENT_TIMESTAMP WHERE {name} IS NULL"))

        # 上一版队列只保存任务 ID，升级时补齐固定执行快照，避免旧队列变成空任务。
        # 半成品数据库可能尚未创建任务表，此时跳过回填，不能阻断后续幂等升级。
        existing_tables = set(inspect(bind).get_table_names())
        if {"tasks", "task_messages"}.issubset(existing_tables):
            if is_sqlite:
                rows = bind.execute(
                    sa.text(
                        "SELECT qi.id, qi.task_id, t.message_content, "
                        "       t.random_delay_min, t.random_delay_max, "
                        "       t.max_retries, t.end_time "
                        "FROM task_queue_items AS qi "
                        "JOIN tasks AS t ON qi.task_id = t.id "
                        "WHERE qi.messages_json = '[]' AND qi.message_content = ''"
                    )
                ).mappings().all()
                for row in rows:
                    msg_rows = bind.execute(
                        sa.text(
                            "SELECT content, delay_after_min, delay_after_max "
                            "FROM task_messages "
                            "WHERE task_id = :task_id AND content <> '' "
                            "ORDER BY sort_order"
                        ),
                        {"task_id": row["task_id"]},
                    ).mappings().all()
                    payload = json.dumps(
                        [
                            {
                                "content": m["content"],
                                "delay_after_min": m["delay_after_min"],
                                "delay_after_max": m["delay_after_max"],
                            }
                            for m in msg_rows
                        ],
                        ensure_ascii=False,
                    )
                    bind.execute(
                        sa.text(
                            "UPDATE task_queue_items "
                            "SET message_content = :message_content, "
                            "    messages_json = :messages_json, "
                            "    random_delay_min = :random_delay_min, "
                            "    random_delay_max = :random_delay_max, "
                            "    max_retries = :max_retries, "
                            "    max_attempts = 1, "
                            "    end_time = :end_time "
                            "WHERE id = :item_id"
                        ),
                        {
                            "message_content": row["message_content"] or "",
                            "messages_json": payload,
                            "random_delay_min": row["random_delay_min"] if row["random_delay_min"] is not None else 0,
                            "random_delay_max": row["random_delay_max"] if row["random_delay_max"] is not None else 0,
                            "max_retries": row["max_retries"] if row["max_retries"] is not None else 0,
                            "end_time": row["end_time"],
                            "item_id": row["id"],
                        },
                    )
            else:
                op.execute(
                    sa.text(
                        "UPDATE task_queue_items AS queue_item "
                        "SET message_content = COALESCE(task.message_content, ''), "
                        "    messages_json = COALESCE(("
                        "        SELECT (json_agg(json_build_object("
                        "            'content', message.content, "
                        "            'delay_after_min', message.delay_after_min, "
                        "            'delay_after_max', message.delay_after_max"
                        "        ) ORDER BY message.sort_order) "
                        "        FILTER (WHERE message.content <> ''))::text "
                        "        FROM task_messages AS message WHERE message.task_id = task.id"
                        "    ), '[]'), "
                        "    random_delay_min = COALESCE(task.random_delay_min, 0), "
                        "    random_delay_max = COALESCE(task.random_delay_max, 0), "
                        "    max_retries = COALESCE(task.max_retries, 0), "
                        "    max_attempts = 1, "
                        "    end_time = task.end_time "
                        "FROM tasks AS task "
                        "WHERE queue_item.task_id = task.id "
                        "AND queue_item.messages_json = '[]' "
                        "AND queue_item.message_content = ''"
                    )
                )

        # 旧队列可能引用已删除资源，先清理孤儿 ID，再补充外键约束。
        for column_name, table_name in {
            "task_id": "tasks",
            "owner_user_id": "admin_users",
            "account_id": "accounts",
            "group_id": "groups",
        }.items():
            if table_name in existing_tables:
                if is_sqlite:
                    op.execute(
                        sa.text(
                            f"UPDATE task_queue_items "
                            f"SET {column_name} = NULL "
                            f"WHERE {column_name} IS NOT NULL "
                            f"AND NOT EXISTS (SELECT 1 FROM {table_name} "
                            f"WHERE {table_name}.id = task_queue_items.{column_name})"
                        )
                    )
                else:
                    op.execute(
                        sa.text(
                            f"UPDATE task_queue_items AS queue_item "
                            f"SET {column_name} = NULL "
                            f"WHERE {column_name} IS NOT NULL "
                            f"AND NOT EXISTS (SELECT 1 FROM {table_name} AS parent "
                            f"WHERE parent.id = queue_item.{column_name})"
                        )
                    )

        if not is_sqlite:
            existing_foreign_keys = {
                foreign_key["name"]
                for foreign_key in inspect(bind).get_foreign_keys("task_queue_items")
                if foreign_key.get("name")
            }
            for constraint_name, referred_table, column_name in (
                ("task_queue_items_task_id_fkey", "tasks", "task_id"),
                ("task_queue_items_owner_user_id_fkey", "admin_users", "owner_user_id"),
                ("task_queue_items_account_id_fkey", "accounts", "account_id"),
                ("task_queue_items_group_id_fkey", "groups", "group_id"),
            ):
                if constraint_name not in existing_foreign_keys and referred_table in existing_tables:
                    op.create_foreign_key(
                        constraint_name,
                        "task_queue_items",
                        referred_table,
                        [column_name],
                        ["id"],
                        ondelete="SET NULL",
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
    # 本 revision 用于兼容没有历史 revision 的存量库，无法判断表是否由本次升级创建。
    # 保守保留表和数据，避免降级误删已有队列与系统配置。
    pass
