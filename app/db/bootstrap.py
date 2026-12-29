from loguru import logger
from sqlalchemy import inspect, text

from app.core.config import get_settings
from app.core.secrets_manager import bootstrap_runtime_secrets
from app.db.base import Base, register_models
from app.db.session import async_session_factory, engine
from app.services.admin_user_service import AdminUserService
from app.services.account_service import AccountService
from app.services.system_setting_service import SystemSettingService

settings = get_settings()


def _ensure_columns(sync_conn) -> None:
    inspector = inspect(sync_conn)
    table_columns = {
        table_name: {column["name"] for column in inspector.get_columns(table_name)}
        for table_name in inspector.get_table_names()
    }

    def ensure_owner_column(table_name: str) -> None:
        if table_name in table_columns and "owner_user_id" not in table_columns[table_name]:
            sync_conn.execute(
                text(
                    f"ALTER TABLE {table_name} "
                    "ADD COLUMN owner_user_id INTEGER"
                )
            )

    ensure_owner_column("accounts")
    ensure_owner_column("groups")
    ensure_owner_column("tasks")
    ensure_owner_column("message_logs")

    # 多后台用户模式下，同一个 Telegram 群可能被不同后台用户分别管理，不能继续做全局唯一约束。
    group_constraints = {
        constraint["name"]
        for constraint in inspector.get_unique_constraints("groups")
        if constraint.get("name")
    }
    if "groups_chat_id_key" in group_constraints:
        sync_conn.execute(text("ALTER TABLE groups DROP CONSTRAINT groups_chat_id_key"))


def _ensure_queue_columns(sync_conn) -> None:
    """补齐发布窗口中可能已经创建但字段不完整的队列表，保持启动迁移幂等。"""
    inspector = inspect(sync_conn)
    is_sqlite = sync_conn.dialect.name == "sqlite"
    ts_type = "TIMESTAMP" if is_sqlite else "TIMESTAMPTZ"
    float_type = "REAL" if is_sqlite else "DOUBLE PRECISION"
    table_columns = {
        table_name: {column["name"] for column in inspector.get_columns(table_name)}
        for table_name in inspector.get_table_names()
    }

    if "system_settings" in table_columns:
        system_setting_columns = {
            "value": "TEXT NOT NULL DEFAULT ''",
            "description": "TEXT NOT NULL DEFAULT ''",
            "created_at": ts_type if is_sqlite else f"{ts_type} NOT NULL DEFAULT CURRENT_TIMESTAMP",
            "updated_at": ts_type if is_sqlite else f"{ts_type} NOT NULL DEFAULT CURRENT_TIMESTAMP",
        }
        for name, definition in system_setting_columns.items():
            if name not in table_columns["system_settings"]:
                sync_conn.execute(
                    text(f"ALTER TABLE system_settings ADD COLUMN {name} {definition}")
                )
                if is_sqlite and name in {"created_at", "updated_at"}:
                    sync_conn.execute(
                        text(f"UPDATE system_settings SET {name} = CURRENT_TIMESTAMP WHERE {name} IS NULL")
                    )

    if "task_queue_items" in table_columns:
        queue_columns = {
            "task_id": "INTEGER",
            "owner_user_id": "INTEGER",
            "account_id": "INTEGER",
            "group_id": "INTEGER",
            "message_content": "TEXT NOT NULL DEFAULT ''",
            "messages_json": "TEXT NOT NULL DEFAULT '[]'",
            "random_delay_min": f"{float_type} NOT NULL DEFAULT 0",
            "random_delay_max": f"{float_type} NOT NULL DEFAULT 0",
            "max_retries": "INTEGER NOT NULL DEFAULT 0",
            "end_time": ts_type,
            "daily_window_start": "VARCHAR(10)",
            "daily_window_end": "VARCHAR(10)",
            "status": "VARCHAR(20) NOT NULL DEFAULT 'pending'",
            "available_at": ts_type if is_sqlite else f"{ts_type} NOT NULL DEFAULT CURRENT_TIMESTAMP",
            "attempts": "INTEGER NOT NULL DEFAULT 0",
            "max_attempts": "INTEGER NOT NULL DEFAULT 1",
            "execution_token": "VARCHAR(100)",
            "last_error": "TEXT",
            "started_at": ts_type,
            "heartbeat_at": ts_type,
            "completed_at": ts_type,
            "created_at": ts_type if is_sqlite else f"{ts_type} NOT NULL DEFAULT CURRENT_TIMESTAMP",
            "updated_at": ts_type if is_sqlite else f"{ts_type} NOT NULL DEFAULT CURRENT_TIMESTAMP",
        }
        for name, definition in queue_columns.items():
            if name not in table_columns["task_queue_items"]:
                sync_conn.execute(
                    text(f"ALTER TABLE task_queue_items ADD COLUMN {name} {definition}")
                )
                if is_sqlite and name in {"available_at", "created_at", "updated_at"}:
                    sync_conn.execute(
                        text(f"UPDATE task_queue_items SET {name} = CURRENT_TIMESTAMP WHERE {name} IS NULL")
                    )

        if not is_sqlite:
            # 老版本若先手工创建表，create_all 不会补外键和索引；先检查约束名称再新增。
            # 旧队列可能保留已删除资源的 ID，先置空孤儿关联，避免新增外键时阻断服务启动。
            for column_name, table_name in {
                "task_id": "tasks",
                "owner_user_id": "admin_users",
                "account_id": "accounts",
                "group_id": "groups",
            }.items():
                if table_name in table_columns:
                    sync_conn.execute(
                        text(
                            f"UPDATE task_queue_items queue_item "
                            f"SET {column_name} = NULL "
                            f"WHERE {column_name} IS NOT NULL "
                            f"AND NOT EXISTS ("
                            f"SELECT 1 FROM {table_name} parent "
                            f"WHERE parent.id = queue_item.{column_name})"
                        )
                    )
            foreign_keys = {
                foreign_key["name"]
                for foreign_key in inspector.get_foreign_keys("task_queue_items")
                if foreign_key.get("name")
            }
            for constraint_name, definition in {
                "task_queue_items_task_id_fkey":
                "FOREIGN KEY (task_id) REFERENCES tasks(id) ON DELETE SET NULL",
                "task_queue_items_owner_user_id_fkey":
                "FOREIGN KEY (owner_user_id) REFERENCES admin_users(id) ON DELETE SET NULL",
                "task_queue_items_account_id_fkey":
                "FOREIGN KEY (account_id) REFERENCES accounts(id) ON DELETE SET NULL",
                "task_queue_items_group_id_fkey":
                "FOREIGN KEY (group_id) REFERENCES groups(id) ON DELETE SET NULL",
            }.items():
                if constraint_name not in foreign_keys:
                    sync_conn.execute(
                        text(
                            f"ALTER TABLE task_queue_items ADD CONSTRAINT {constraint_name} "
                            f"{definition}"
                        )
                    )
        for index_name, expression in {
            "ix_task_queue_items_account_status": "account_id, status",
            "ix_task_queue_items_available": "status, available_at",
            "ix_task_queue_items_owner_created": "owner_user_id, created_at",
        }.items():
            sync_conn.execute(
                text(
                    f"CREATE INDEX IF NOT EXISTS {index_name} "
                    f"ON task_queue_items ({expression})"
                )
            )

        # 上一版队列没有保存任务内容；只对快照为空的历史记录回填，避免覆盖新版本已固定的执行实例。
        table_names = set(inspector.get_table_names())
        if not is_sqlite and {"tasks", "task_messages"}.issubset(table_names):
            sync_conn.execute(
                text(
                    "UPDATE task_queue_items AS queue_item "
                    "SET message_content = COALESCE(task.message_content, ''), "
                    "    messages_json = COALESCE(("
                    "        SELECT (json_agg(json_build_object("
                    "            'content', message.content, "
                    "            'delay_after_min', message.delay_after_min, "
                    "            'delay_after_max', message.delay_after_max"
                    "        ) ORDER BY message.sort_order) "
                    "        FILTER (WHERE message.content <> ''))::text "
                    "        FROM task_messages AS message "
                    "        WHERE message.task_id = task.id"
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


def _ensure_playbook_engine_columns(sync_conn) -> None:
    """幂等补齐多账号协同剧本引擎相关扩展列、索引与外键（兼容 SQLite 与 PostgreSQL）。"""
    inspector = inspect(sync_conn)
    is_sqlite = sync_conn.dialect.name == "sqlite"
    float_type = "REAL" if is_sqlite else "DOUBLE PRECISION"
    table_columns = {
        table_name: {column["name"] for column in inspector.get_columns(table_name)}
        for table_name in inspector.get_table_names()
    }

    def add_missing(table_name: str, definitions: dict[str, str]) -> None:
        if table_name not in table_columns:
            return
        existing = table_columns[table_name]
        for col_name, col_def in definitions.items():
            if col_name not in existing:
                sync_conn.execute(
                    text(f"ALTER TABLE {table_name} ADD COLUMN {col_name} {col_def}")
                )
                existing.add(col_name)

    add_missing(
        "accounts",
        {
            "tags_json": "TEXT NOT NULL DEFAULT '[]'",
            "custom_vars_json": "TEXT NOT NULL DEFAULT '{}'",
        },
    )

    add_missing(
        "tasks",
        {
            "code": "VARCHAR(100)",
            "account_selector_json": "TEXT",
            "stagger_min_seconds": f"{float_type} NOT NULL DEFAULT 0",
            "stagger_max_seconds": f"{float_type} NOT NULL DEFAULT 0",
            "conflict_policy": "VARCHAR(30) NOT NULL DEFAULT 'block_when_busy'",
            "skip_duplicate_enqueue": "BOOLEAN NOT NULL DEFAULT TRUE",
            "daily_window_start": "VARCHAR(5)",
            "daily_window_end": "VARCHAR(5)",
            "capture_reply": "BOOLEAN NOT NULL DEFAULT FALSE",
            "bot_identifier": "VARCHAR(120)",
            "pause_keywords": "TEXT",
            "normalize_dot_prefix": "BOOLEAN NOT NULL DEFAULT FALSE",
        },
    )
    if "tasks" in table_columns:
        sync_conn.execute(text("CREATE INDEX IF NOT EXISTS ix_tasks_code ON tasks (code)"))
        sync_conn.execute(
            text(
                "CREATE UNIQUE INDEX IF NOT EXISTS uq_tasks_owner_code "
                "ON tasks (owner_user_id, code) WHERE code IS NOT NULL"
            )
        )

    add_missing(
        "task_queue_items",
        {
            "conflict_policy": "VARCHAR(30) NOT NULL DEFAULT 'block_when_busy'",
            "rate_limit_deferrals": "INTEGER NOT NULL DEFAULT 0",
            "capture_reply": "BOOLEAN NOT NULL DEFAULT FALSE",
            "bot_identifier": "VARCHAR(120)",
            "pause_keywords": "TEXT",
            "normalize_dot_prefix": "BOOLEAN NOT NULL DEFAULT FALSE",
        },
    )

    add_missing(
        "message_logs",
        {
            "playbook_run_id": "INTEGER",
            "telegram_message_id": "INTEGER",
            "bot_reply_text": "TEXT",
            "bot_reply_msg_id": "INTEGER",
            "extracted_vars_json": "TEXT",
        },
    )
    if "message_logs" in table_columns:
        sync_conn.execute(
            text(
                "CREATE INDEX IF NOT EXISTS ix_message_logs_playbook_run_id "
                "ON message_logs (playbook_run_id)"
            )
        )
        if not is_sqlite and "playbook_runs" in table_columns:
            sync_conn.execute(
                text(
                    "UPDATE message_logs "
                    "SET playbook_run_id = NULL "
                    "WHERE playbook_run_id IS NOT NULL "
                    "AND NOT EXISTS (SELECT 1 FROM playbook_runs WHERE playbook_runs.id = message_logs.playbook_run_id)"
                )
            )
            fks = {
                fk["name"]
                for fk in inspector.get_foreign_keys("message_logs")
                if fk.get("name")
            }
            if "message_logs_playbook_run_id_fkey" not in fks:
                sync_conn.execute(
                    text(
                        "ALTER TABLE message_logs ADD CONSTRAINT message_logs_playbook_run_id_fkey "
                        "FOREIGN KEY (playbook_run_id) REFERENCES playbook_runs(id) ON DELETE SET NULL"
                    )
                )


def _ensure_task_set_schema(sync_conn) -> None:
    """幂等补齐任务集合领域扩展列、索引与外键（兼容 SQLite 与 PostgreSQL）。"""
    inspector = inspect(sync_conn)
    is_sqlite = sync_conn.dialect.name == "sqlite"
    ts_type = "TIMESTAMP" if is_sqlite else "TIMESTAMPTZ"
    table_columns = {
        table_name: {column["name"] for column in inspector.get_columns(table_name)}
        for table_name in inspector.get_table_names()
    }

    def add_missing(table_name: str, definitions: dict[str, str]) -> None:
        if table_name not in table_columns:
            return
        existing = table_columns[table_name]
        for col_name, col_def in definitions.items():
            if col_name not in existing:
                sync_conn.execute(
                    text(f"ALTER TABLE {table_name} ADD COLUMN {col_name} {col_def}")
                )
                existing.add(col_name)

    add_missing(
        "accounts",
        {
            "risk_paused": "BOOLEAN NOT NULL DEFAULT FALSE",
            "risk_paused_reason": "TEXT",
            "risk_paused_at": ts_type,
        },
    )

    add_missing(
        "tasks",
        {
            "task_set_id": "INTEGER",
            "task_set_item_id": "INTEGER",
            "managed_version": "INTEGER NOT NULL DEFAULT 0",
        },
    )
    if "tasks" in table_columns:
        sync_conn.execute(
            text("CREATE INDEX IF NOT EXISTS ix_tasks_task_set_id ON tasks (task_set_id)")
        )
        sync_conn.execute(
            text(
                "CREATE INDEX IF NOT EXISTS ix_tasks_task_set_item_id "
                "ON tasks (task_set_item_id)"
            )
        )
        sync_conn.execute(
            text(
                "CREATE UNIQUE INDEX IF NOT EXISTS uq_tasks_managed_item_account "
                "ON tasks (task_set_item_id, account_id) "
                "WHERE task_set_item_id IS NOT NULL AND account_id IS NOT NULL"
            )
        )
        if not is_sqlite:
            fks = {
                fk["name"]
                for fk in inspector.get_foreign_keys("tasks")
                if fk.get("name")
            }
            if "task_sets" in table_columns and "tasks_task_set_id_fkey" not in fks:
                sync_conn.execute(
                    text(
                        "DELETE FROM tasks "
                        "WHERE task_set_id IS NOT NULL "
                        "AND NOT EXISTS (SELECT 1 FROM task_sets WHERE task_sets.id = tasks.task_set_id)"
                    )
                )
                sync_conn.execute(
                    text(
                        "ALTER TABLE tasks ADD CONSTRAINT tasks_task_set_id_fkey "
                        "FOREIGN KEY (task_set_id) REFERENCES task_sets(id) ON DELETE CASCADE"
                    )
                )
            if "task_set_items" in table_columns and "tasks_task_set_item_id_fkey" not in fks:
                sync_conn.execute(
                    text(
                        "DELETE FROM tasks "
                        "WHERE task_set_item_id IS NOT NULL "
                        "AND NOT EXISTS (SELECT 1 FROM task_set_items WHERE task_set_items.id = tasks.task_set_item_id)"
                    )
                )
                sync_conn.execute(
                    text(
                        "ALTER TABLE tasks ADD CONSTRAINT tasks_task_set_item_id_fkey "
                        "FOREIGN KEY (task_set_item_id) REFERENCES task_set_items(id) ON DELETE CASCADE"
                    )
                )

    add_missing(
        "task_queue_items",
        {
            "managed_task_set_id": "INTEGER",
            "managed_version": "INTEGER",
        },
    )
    if "task_queue_items" in table_columns:
        sync_conn.execute(
            text(
                "CREATE INDEX IF NOT EXISTS ix_task_queue_items_managed_task_set_id "
                "ON task_queue_items (managed_task_set_id)"
            )
        )

    if "task_sets" in table_columns:
        sync_conn.execute(
            text("CREATE INDEX IF NOT EXISTS ix_task_sets_owner_user_id ON task_sets (owner_user_id)")
        )
        sync_conn.execute(
            text("CREATE INDEX IF NOT EXISTS ix_task_sets_code ON task_sets (code)")
        )
        sync_conn.execute(
            text("CREATE INDEX IF NOT EXISTS ix_task_sets_group_id ON task_sets (group_id)")
        )
        sync_conn.execute(
            text(
                "CREATE UNIQUE INDEX IF NOT EXISTS uq_task_sets_owner_code "
                "ON task_sets (owner_user_id, code) WHERE code IS NOT NULL"
            )
        )


def _ensure_playbook_quota_schedule_columns(sync_conn) -> None:
    """幂等补齐协同剧本周期配额、调度跳过观测字段与运行统计复合索引（兼容 SQLite 与 PostgreSQL）。"""
    inspector = inspect(sync_conn)
    is_sqlite = sync_conn.dialect.name == "sqlite"
    ts_type = "TIMESTAMP" if is_sqlite else "TIMESTAMPTZ"
    table_columns = {
        table_name: {column["name"] for column in inspector.get_columns(table_name)}
        for table_name in inspector.get_table_names()
    }

    def add_missing(table_name: str, definitions: dict[str, str]) -> None:
        if table_name not in table_columns:
            return
        existing = table_columns[table_name]
        for col_name, col_def in definitions.items():
            if col_name not in existing:
                sync_conn.execute(
                    text(f"ALTER TABLE {table_name} ADD COLUMN {col_name} {col_def}")
                )
                existing.add(col_name)

    add_missing(
        "playbooks",
        {
            "quota_period": "VARCHAR(16) NOT NULL DEFAULT 'none'",
            "quota_max_runs": "INTEGER",
            "quota_reset_time": "VARCHAR(5) NOT NULL DEFAULT '00:00'",
            "quota_week_start_day": "INTEGER NOT NULL DEFAULT 1",
            "last_schedule_status": "VARCHAR(32)",
            "last_schedule_message": "TEXT",
            "last_schedule_checked_at": ts_type,
        },
    )

    add_missing(
        "playbook_runs",
        {
            "trigger_source": "VARCHAR(16) NOT NULL DEFAULT 'manual'",
            "ignore_quota_check": "BOOLEAN NOT NULL DEFAULT FALSE",
        },
    )
    if "playbook_runs" in table_columns:
        sync_conn.execute(
            text(
                "CREATE INDEX IF NOT EXISTS ix_playbook_runs_pb_status_created "
                "ON playbook_runs (playbook_id, status, created_at)"
            )
        )


def _ensure_output_templates_and_manual_batches_schema(sync_conn) -> None:
    """幂等补齐共用输出模板与手动循环批次增量列及索引，兼容 SQLite 与 PostgreSQL。"""
    inspector = inspect(sync_conn)
    table_columns = {
        table_name: {column["name"] for column in inspector.get_columns(table_name)}
        for table_name in inspector.get_table_names()
    }

    def add_missing(table_name: str, columns: dict[str, str]) -> None:
        if table_name not in table_columns:
            return
        existing = table_columns[table_name]
        for col_name, definition in columns.items():
            if col_name not in existing:
                sync_conn.execute(
                    text(f"ALTER TABLE {table_name} ADD COLUMN {col_name} {definition}")
                )
                existing.add(col_name)

    add_missing(
        "playbooks",
        {
            "output_template_mounts_json": "TEXT NOT NULL DEFAULT '[]'",
        },
    )

    add_missing(
        "playbook_runs",
        {
            "manual_batch_id": "INTEGER",
            "batch_round_index": "INTEGER",
            "batch_total_rounds": "INTEGER",
        },
    )
    if "playbook_runs" in table_columns:
        sync_conn.execute(
            text(
                "CREATE INDEX IF NOT EXISTS ix_playbook_runs_manual_batch_id "
                "ON playbook_runs (manual_batch_id)"
            )
        )
    if "playbook_manual_batches" in table_columns:
        sync_conn.execute(
            text(
                "CREATE INDEX IF NOT EXISTS ix_pb_manual_batches_pb_status "
                "ON playbook_manual_batches (playbook_id, status)"
            )
        )
        sync_conn.execute(
            text(
                "CREATE INDEX IF NOT EXISTS ix_pb_manual_batches_owner_created "
                "ON playbook_manual_batches (owner_user_id, created_at)"
            )
        )


def _ensure_message_log_indexes(sync_conn) -> None:
    """幂等补齐 message_logs 高频筛选/分页与外键清理复合索引，兼容 SQLite 与 PostgreSQL。"""
    inspector = inspect(sync_conn)
    if "message_logs" not in set(inspector.get_table_names()):
        return
    sync_conn.execute(
        text(
            "CREATE INDEX IF NOT EXISTS ix_message_logs_owner_id "
            "ON message_logs (owner_user_id, id)"
        )
    )
    sync_conn.execute(
        text(
            "CREATE INDEX IF NOT EXISTS ix_message_logs_owner_status_id "
            "ON message_logs (owner_user_id, status, id)"
        )
    )
    sync_conn.execute(
        text(
            "CREATE INDEX IF NOT EXISTS ix_message_logs_task_id_id "
            "ON message_logs (task_id, id)"
        )
    )
    sync_conn.execute(
        text(
            "CREATE INDEX IF NOT EXISTS ix_message_logs_account_id_id "
            "ON message_logs (account_id, id)"
        )
    )


def _ensure_transcript_capture_schema(sync_conn) -> None:
    """幂等补齐群内副本实录采集表列与索引，兼容 SQLite 与 PostgreSQL。"""
    inspector = inspect(sync_conn)
    existing_tables = set(inspector.get_table_names())
    is_pg = sync_conn.dialect.name == "postgresql"
    dt_type = "TIMESTAMP WITH TIME ZONE" if is_pg else "DATETIME"
    bool_true = "TRUE" if is_pg else "1"
    bool_false = "FALSE" if is_pg else "0"

    if "transcript_capture_rules" in existing_tables:
        rule_cols = {col["name"] for col in inspector.get_columns("transcript_capture_rules")}
        rule_migrations = [
            ("group_name_snapshot", "VARCHAR(200)"),
            ("bot_identifier", "VARCHAR(255)"),
            ("keywords_text", "TEXT"),
            ("context_before_count", "INTEGER NOT NULL DEFAULT 10"),
            ("context_after_seconds", "INTEGER NOT NULL DEFAULT 600"),
            ("interval_seconds", "INTEGER NOT NULL DEFAULT 60"),
            ("retention_days", "INTEGER NOT NULL DEFAULT 30"),
            ("is_active", f"BOOLEAN NOT NULL DEFAULT {bool_true}"),
            ("last_message_id", "BIGINT"),
            ("window_active_until", dt_type),
            ("cooldown_until", dt_type),
            ("last_run_at", dt_type),
            ("last_success_at", dt_type),
            ("last_status", "VARCHAR(40) NOT NULL DEFAULT 'idle'"),
            ("last_error", "TEXT"),
            ("total_captured", "INTEGER NOT NULL DEFAULT 0"),
        ]
        for col_name, col_ddl in rule_migrations:
            if col_name not in rule_cols:
                sync_conn.execute(
                    text(
                        f"ALTER TABLE transcript_capture_rules ADD COLUMN {col_name} {col_ddl}"
                    )
                )
        sync_conn.execute(
            text(
                "CREATE INDEX IF NOT EXISTS ix_transcript_capture_rules_owner_user_id "
                "ON transcript_capture_rules (owner_user_id)"
            )
        )
        sync_conn.execute(
            text(
                "CREATE INDEX IF NOT EXISTS ix_tc_rules_owner_active "
                "ON transcript_capture_rules (owner_user_id, is_active, id)"
            )
        )
        sync_conn.execute(
            text(
                "CREATE INDEX IF NOT EXISTS ix_tc_rules_account_id "
                "ON transcript_capture_rules (account_id)"
            )
        )
        sync_conn.execute(
            text(
                "CREATE INDEX IF NOT EXISTS ix_tc_rules_group_id "
                "ON transcript_capture_rules (group_id)"
            )
        )

    if "transcript_messages" in existing_tables:
        msg_cols = {col["name"] for col in inspector.get_columns("transcript_messages")}
        msg_migrations = [
            ("group_id", "INTEGER"),
            ("chat_id", "BIGINT"),
            ("topic_id", "BIGINT"),
            ("reply_to_msg_id", "BIGINT"),
            ("reply_to_top_id", "BIGINT"),
            ("sender_id", "BIGINT"),
            ("sender_username", "VARCHAR(120)"),
            ("sender_name", "VARCHAR(200)"),
            ("is_bot_message", f"BOOLEAN NOT NULL DEFAULT {bool_false}"),
            ("text_content", "TEXT NOT NULL DEFAULT ''"),
            ("media_type", "VARCHAR(40)"),
            ("match_reason", "VARCHAR(32) NOT NULL DEFAULT 'all'"),
            ("edit_date", dt_type),
        ]
        for col_name, col_ddl in msg_migrations:
            if col_name not in msg_cols:
                sync_conn.execute(
                    text(f"ALTER TABLE transcript_messages ADD COLUMN {col_name} {col_ddl}")
                )
        sync_conn.execute(
            text(
                "CREATE UNIQUE INDEX IF NOT EXISTS uq_tc_msg_rule_tg_id "
                "ON transcript_messages (rule_id, telegram_message_id)"
            )
        )
        sync_conn.execute(
            text(
                "CREATE INDEX IF NOT EXISTS ix_tc_msg_owner_rule_date "
                "ON transcript_messages (owner_user_id, rule_id, message_date, telegram_message_id)"
            )
        )
        sync_conn.execute(
            text(
                "CREATE INDEX IF NOT EXISTS ix_tc_msg_rule_reply "
                "ON transcript_messages (rule_id, reply_to_msg_id)"
            )
        )
        sync_conn.execute(
            text(
                "CREATE INDEX IF NOT EXISTS ix_tc_msg_rule_bot_date "
                "ON transcript_messages (rule_id, is_bot_message, message_date)"
            )
        )


def _ensure_playbook_schedule_run_count_columns(sync_conn) -> None:
    """幂等补齐协同剧本定时执行次数配置列与循环批次来源列（兼容 SQLite 与 PostgreSQL）。"""
    inspector = inspect(sync_conn)
    table_columns = {
        table_name: {column["name"] for column in inspector.get_columns(table_name)}
        for table_name in inspector.get_table_names()
    }

    def add_missing(table_name: str, columns: dict[str, str]) -> None:
        if table_name not in table_columns:
            return
        existing = table_columns[table_name]
        for col_name, definition in columns.items():
            if col_name not in existing:
                sync_conn.execute(
                    text(f"ALTER TABLE {table_name} ADD COLUMN {col_name} {definition}")
                )
                existing.add(col_name)

    add_missing(
        "playbooks",
        {
            "schedule_run_count": "INTEGER NOT NULL DEFAULT 1",
            "schedule_run_interval_seconds": "INTEGER NOT NULL DEFAULT 60",
            "schedule_continue_on_error": "BOOLEAN NOT NULL DEFAULT FALSE",
        },
    )
    add_missing(
        "playbook_manual_batches",
        {
            "trigger_source": "VARCHAR(16) NOT NULL DEFAULT 'manual'",
        },
    )


def _ensure_account_username_column(sync_conn) -> None:
    """幂等补齐 accounts.username 列（兼容 SQLite 与 PostgreSQL）。"""
    inspector = inspect(sync_conn)
    if "accounts" not in set(inspector.get_table_names()):
        return
    existing = {column["name"] for column in inspector.get_columns("accounts")}
    if "username" not in existing:
        sync_conn.execute(text("ALTER TABLE accounts ADD COLUMN username VARCHAR(120)"))


async def prepare_database() -> None:
    # 每次启动都做一次轻量自检，确保新增表和关键列能自动补齐。
    register_models()
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
        await conn.run_sync(_ensure_columns)
        await conn.run_sync(_ensure_queue_columns)
        await conn.run_sync(_ensure_playbook_engine_columns)
        await conn.run_sync(_ensure_task_set_schema)
        await conn.run_sync(_ensure_playbook_quota_schedule_columns)
        await conn.run_sync(_ensure_output_templates_and_manual_batches_schema)
        await conn.run_sync(_ensure_message_log_indexes)
        await conn.run_sync(_ensure_transcript_capture_schema)
        await conn.run_sync(_ensure_playbook_schedule_run_count_columns)
        await conn.run_sync(_ensure_account_username_column)

    async with async_session_factory() as db:
        # 最早执行高敏密钥解析、老库密文验真与原子持久化；失败严格 Fail-Closed 阻断后续密文写入。
        await bootstrap_runtime_secrets(db)

        current_settings = get_settings()
        bootstrap_user = await AdminUserService.ensure_bootstrap_admin(
            db,
            current_settings.ADMIN_USERNAME,
            current_settings.ADMIN_PASSWORD,
        )
        if bootstrap_user:
            await AdminUserService.backfill_owned_resources(db, bootstrap_user.id)
            if AdminUserService.is_using_default_password(bootstrap_user):
                logger.warning(
                    f"安全告警：默认管理员账号 '{bootstrap_user.username}' 仍在使用内置默认弱密码，请尽快登录管理后台修改密码。"
                )
        # 兼容旧 API 和发布窗口内写入的明文凭据，提交前统一加密并保持幂等。
        await AccountService.encrypt_existing_secrets(db)
        # 新增配置采用键值表，启动时幂等补齐，兼容旧数据库和首次部署。
        await SystemSettingService.ensure_defaults(db)
        await db.commit()
