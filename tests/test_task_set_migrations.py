import json
import os
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest
from sqlalchemy import create_engine, inspect, text

from app.db.base import Base, register_models
from app.db.bootstrap import (
    _ensure_columns,
    _ensure_playbook_engine_columns,
    _ensure_queue_columns,
    _ensure_task_set_schema,
)

REPO_ROOT = Path(__file__).resolve().parents[1]


def _run_bootstrap_sync(sync_conn) -> None:
    register_models()
    Base.metadata.create_all(sync_conn)
    _ensure_columns(sync_conn)
    _ensure_queue_columns(sync_conn)
    _ensure_playbook_engine_columns(sync_conn)
    _ensure_task_set_schema(sync_conn)


def _run_alembic(async_url: str, *args: str) -> subprocess.CompletedProcess[str]:
    alembic_bin = Path(sys.executable).parent / "alembic"
    env = os.environ.copy()
    env["DATABASE_URL"] = async_url
    # Alembic CLI 需要能导入项目 app 包，同时不让项目根目录的 alembic/ 遮蔽已安装的 alembic 包。
    # 入口脚本在 bin/ 下执行，PYTHONPATH 为空或放在尾部时，site-packages 优先于 REPO_ROOT。
    return subprocess.run(
        [str(alembic_bin), *args],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )


def test_empty_sqlite_dual_track_two_rounds_without_stamp(tmp_path: Path):
    """AC08 / CR-06: 空 SQLite（无 alembic_version、不 stamp）连续两轮 bootstrap -> upgrade head 零错误。"""
    db_file = tmp_path / "empty_dual_track.db"
    sync_url = f"sqlite:///{db_file}"
    async_url = f"sqlite+aiosqlite:///{db_file}"

    for _round in range(2):
        engine = create_engine(sync_url)
        try:
            with engine.begin() as conn:
                _run_bootstrap_sync(conn)
        finally:
            engine.dispose()

        proc = _run_alembic(async_url, "upgrade", "head")
        assert proc.returncode == 0, f"alembic upgrade failed:\nSTDOUT:{proc.stdout}\nSTDERR:{proc.stderr}"

    heads_proc = _run_alembic(async_url, "heads")
    assert heads_proc.returncode == 0, f"alembic heads failed:\nSTDOUT:{heads_proc.stdout}\nSTDERR:{heads_proc.stderr}"
    heads = [line.split()[0] for line in heads_proc.stdout.splitlines() if line.strip()]
    assert len(heads) == 1, f"expected single alembic head, got: {heads}"

    engine = create_engine(sync_url)
    try:
        with engine.connect() as conn:
            rev = conn.execute(text("SELECT version_num FROM alembic_version")).scalar()
            assert rev == heads[0]
            assert len(rev) <= 32

            insp = inspect(conn)
            tables = set(insp.get_table_names())
            assert {
                "task_sets",
                "task_set_items",
                "task_set_accounts",
                "task_set_account_overrides",
            }.issubset(tables)

            acc_cols = {c["name"] for c in insp.get_columns("accounts")}
            assert {"risk_paused", "risk_paused_reason", "risk_paused_at"}.issubset(acc_cols)

            task_cols = {c["name"] for c in insp.get_columns("tasks")}
            assert {"task_set_id", "task_set_item_id", "managed_version"}.issubset(task_cols)

            qi_cols = {c["name"] for c in insp.get_columns("task_queue_items")}
            assert {"managed_task_set_id", "managed_version"}.issubset(qi_cols)

            task_indexes = {idx["name"] for idx in insp.get_indexes("tasks")}
            assert "uq_tasks_managed_item_account" in task_indexes
            assert "uq_tasks_owner_code" in task_indexes
    finally:
        engine.dispose()


def test_legacy_sqlite_with_data_dual_track_and_snapshot_backfill(tmp_path: Path):
    """AC08 / CR-06: 带历史任务/消息/空快照队列与孤儿关联的旧 SQLite 两轮双轨升级零错误且数据完整。"""
    db_file = tmp_path / "legacy_dual_track.db"
    sync_url = f"sqlite:///{db_file}"
    async_url = f"sqlite+aiosqlite:///{db_file}"

    engine = create_engine(sync_url)
    try:
        with engine.begin() as conn:
            conn.execute(text("CREATE TABLE admin_users (id INTEGER PRIMARY KEY, username VARCHAR(64), password_hash TEXT, is_active BOOLEAN DEFAULT 1, last_login_at TIMESTAMP, created_at TIMESTAMP, updated_at TIMESTAMP)"))
            conn.execute(text("CREATE TABLE accounts (id INTEGER PRIMARY KEY, owner_user_id INTEGER, account_type VARCHAR(10), name VARCHAR(120), phone VARCHAR(30), api_id INTEGER, api_hash TEXT, session_data TEXT, status VARCHAR(20), is_active BOOLEAN DEFAULT 1, created_at TIMESTAMP, updated_at TIMESTAMP)"))
            conn.execute(text("CREATE TABLE groups (id INTEGER PRIMARY KEY, owner_user_id INTEGER, name VARCHAR(200), chat_id BIGINT, username VARCHAR(100), invite_link TEXT, can_send BOOLEAN DEFAULT 1, is_active BOOLEAN DEFAULT 1, last_sent_at TIMESTAMP, created_at TIMESTAMP, updated_at TIMESTAMP)"))
            conn.execute(text("CREATE TABLE tasks (id INTEGER PRIMARY KEY, owner_user_id INTEGER, name VARCHAR(200), trigger_type VARCHAR(20), trigger_config TEXT, message_content TEXT, account_id INTEGER, group_id INTEGER, send_strategy VARCHAR(20), random_delay_min REAL, random_delay_max REAL, status VARCHAR(20), is_active BOOLEAN DEFAULT 1, start_time TIMESTAMP, end_time TIMESTAMP, last_run_at TIMESTAMP, next_run_at TIMESTAMP, max_retries INTEGER, retry_count INTEGER, created_at TIMESTAMP, updated_at TIMESTAMP)"))
            conn.execute(text("CREATE TABLE task_messages (id INTEGER PRIMARY KEY, task_id INTEGER, content TEXT, sort_order INTEGER, delay_after_min REAL, delay_after_max REAL, created_at TIMESTAMP, updated_at TIMESTAMP)"))
            conn.execute(text("CREATE TABLE message_logs (id INTEGER PRIMARY KEY, owner_user_id INTEGER, task_id INTEGER, account_id INTEGER, group_id INTEGER, message_content TEXT, status VARCHAR(20), error_message TEXT, execution_time_ms REAL, executed_at TIMESTAMP, created_at TIMESTAMP, updated_at TIMESTAMP)"))
            conn.execute(text("CREATE TABLE task_queue_items (id INTEGER PRIMARY KEY, task_id INTEGER, owner_user_id INTEGER, account_id INTEGER, group_id INTEGER, message_content TEXT NOT NULL DEFAULT '', messages_json TEXT NOT NULL DEFAULT '[]', random_delay_min REAL NOT NULL DEFAULT 0, random_delay_max REAL NOT NULL DEFAULT 0, max_retries INTEGER NOT NULL DEFAULT 0, status VARCHAR(20) NOT NULL DEFAULT 'pending', available_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP, attempts INTEGER NOT NULL DEFAULT 0, max_attempts INTEGER NOT NULL DEFAULT 1)"))

            conn.execute(text("INSERT INTO admin_users (id, username, password_hash) VALUES (1, 'admin', 'hash')"))
            conn.execute(text("INSERT INTO accounts (id, owner_user_id, account_type, name, api_id, api_hash, status, is_active) VALUES (1, 1, 'user', '大号', 1, 'h', 'active', 1)"))
            conn.execute(text("INSERT INTO groups (id, owner_user_id, name, chat_id) VALUES (1, 1, '主群', -1001)"))
            conn.execute(text("INSERT INTO tasks (id, owner_user_id, name, trigger_type, trigger_config, message_content, account_id, group_id, send_strategy, random_delay_min, random_delay_max, status, is_active, max_retries, retry_count) VALUES (10, 1, '旧手动任务', 'interval', '{\"seconds\": 60}', '.签到', 1, 1, 'all', 1.0, 2.0, 'active', 1, 3, 0)"))
            conn.execute(text("INSERT INTO task_messages (id, task_id, content, sort_order, delay_after_min, delay_after_max) VALUES (1, 10, '.步骤1', 0, 1.0, 2.0), (2, 10, '.步骤2', 1, 0.0, 0.0)"))
            conn.execute(text("INSERT INTO task_queue_items (id, task_id, owner_user_id, account_id, group_id, message_content, messages_json, status) VALUES (100, 10, 1, 999, 1, '', '[]', 'pending')"))
    finally:
        engine.dispose()

    # 第一轮：alembic upgrade head（执行 20260812 SQLite 回填） -> bootstrap
    proc1 = _run_alembic(async_url, "upgrade", "head")
    assert proc1.returncode == 0, f"round1 upgrade failed:\n{proc1.stdout}\n{proc1.stderr}"

    engine = create_engine(sync_url)
    try:
        with engine.begin() as conn:
            _run_bootstrap_sync(conn)
    finally:
        engine.dispose()

    # 第二轮幂等重跑
    engine = create_engine(sync_url)
    try:
        with engine.begin() as conn:
            _run_bootstrap_sync(conn)
    finally:
        engine.dispose()

    proc2 = _run_alembic(async_url, "upgrade", "head")
    assert proc2.returncode == 0, f"round2 upgrade failed:\n{proc2.stdout}\n{proc2.stderr}"

    engine = create_engine(sync_url)
    try:
        with engine.connect() as conn:
            row = conn.execute(
                text("SELECT message_content, messages_json, account_id, managed_task_set_id FROM task_queue_items WHERE id = 100")
            ).mappings().one()
            assert row["message_content"] == ".签到"
            msgs = json.loads(row["messages_json"])
            assert [m["content"] for m in msgs] == [".步骤1", ".步骤2"]
            assert row["account_id"] is None
            assert row["managed_task_set_id"] is None

            task_row = conn.execute(
                text("SELECT task_set_id, managed_version FROM tasks WHERE id = 10")
            ).mappings().one()
            assert task_row["task_set_id"] is None
            assert task_row["managed_version"] == 0
    finally:
        engine.dispose()


def test_downgrade_fail_closed_and_isolated_drill(tmp_path: Path):
    """AC08 / CR-07: 未隔离受管任务或队列记录时拒绝降级；隔离清理后降级成功且保留普通数据与全部日志。"""
    db_file = tmp_path / "downgrade_drill.db"
    sync_url = f"sqlite:///{db_file}"
    async_url = f"sqlite+aiosqlite:///{db_file}"

    engine = create_engine(sync_url)
    try:
        with engine.begin() as conn:
            _run_bootstrap_sync(conn)
    finally:
        engine.dispose()

    proc = _run_alembic(async_url, "upgrade", "head")
    assert proc.returncode == 0, f"upgrade failed:\n{proc.stdout}\n{proc.stderr}"

    engine = create_engine(sync_url)
    try:
        with engine.begin() as conn:
            now = datetime.now(timezone.utc).isoformat()
            conn.execute(text("INSERT INTO admin_users (id, username, password_hash, is_active) VALUES (1, 'admin', 'h', 1)"))
            conn.execute(text("INSERT INTO accounts (id, owner_user_id, account_type, name, api_id, api_hash, status, is_active, risk_paused) VALUES (1, 1, 'user', '大号', 1, 'h', 'active', 1, 1)"))
            conn.execute(text("INSERT INTO groups (id, owner_user_id, name, chat_id, can_send, is_active) VALUES (1, 1, '主群', -1001, 1, 1)"))
            conn.execute(text("INSERT INTO task_sets (id, owner_user_id, name, description, group_id, is_active) VALUES (1, 1, '修仙集合', '', 1, 1)"))
            conn.execute(text("INSERT INTO task_set_items (id, task_set_id, sort_order, name, message_content) VALUES (1, 1, 0, '道务', '.道务')"))
            conn.execute(text("INSERT INTO tasks (id, owner_user_id, code, name, trigger_type, trigger_config, message_content, account_id, group_id, send_strategy, random_delay_min, random_delay_max, status, is_active, max_retries, retry_count, task_set_id, task_set_item_id, managed_version) VALUES (10, 1, 'manual_1', '普通任务', 'interval', '{\"seconds\": 60}', '.普通', 1, 1, 'fixed', 1, 2, 'active', 1, 3, 0, NULL, NULL, 0)"))
            conn.execute(text("INSERT INTO tasks (id, owner_user_id, code, name, trigger_type, trigger_config, message_content, account_id, group_id, send_strategy, random_delay_min, random_delay_max, status, is_active, max_retries, retry_count, task_set_id, task_set_item_id, managed_version) VALUES (20, 1, NULL, '[修仙集合] 道务 - 大号', 'interval', '{\"seconds\": 60}', '.道务', 1, 1, 'fixed', 1, 2, 'paused', 0, 3, 0, 1, 1, 2)"))
            conn.execute(text("INSERT INTO task_queue_items (id, task_id, managed_task_set_id, managed_version, owner_user_id, account_id, group_id, message_content, messages_json, random_delay_min, random_delay_max, max_retries, attempts, max_attempts, status, available_at) VALUES (101, 10, NULL, NULL, 1, 1, 1, '.普通', '[]', 0, 0, 0, 0, 1, 'completed', :now)"), {"now": now})
            conn.execute(text("INSERT INTO task_queue_items (id, task_id, managed_task_set_id, managed_version, owner_user_id, account_id, group_id, message_content, messages_json, random_delay_min, random_delay_max, max_retries, attempts, max_attempts, status, available_at) VALUES (102, 20, 1, 2, 1, 1, 1, '.道务', '[]', 0, 0, 0, 0, 1, 'failed', :now)"), {"now": now})
            conn.execute(text("INSERT INTO message_logs (id, owner_user_id, task_id, account_id, group_id, message_content, status) VALUES (1, 1, 10, 1, 1, '.普通', 'success')"))
            conn.execute(text("INSERT INTO message_logs (id, owner_user_id, task_id, account_id, group_id, message_content, status) VALUES (2, 1, 20, 1, 1, '.道务', 'success')"))
    finally:
        engine.dispose()

    # 1. 存在未隔离受管任务 -> 拒绝降级
    down1 = _run_alembic(async_url, "downgrade", "20261222_playbook_engine")
    assert down1.returncode != 0
    assert "未隔离受管任务" in (down1.stderr + down1.stdout)

    # 2. 仅清理受管任务但残留受管队列记录 -> 仍然拒绝降级
    engine = create_engine(sync_url)
    try:
        with engine.begin() as conn:
            conn.execute(text("PRAGMA foreign_keys = ON"))
            conn.execute(text("DELETE FROM tasks WHERE task_set_id IS NOT NULL"))
    finally:
        engine.dispose()

    down2 = _run_alembic(async_url, "downgrade", "20261222_playbook_engine")
    assert down2.returncode != 0
    assert "未隔离受管队列记录" in (down2.stderr + down2.stdout)

    # 3. 清理受管队列快照后执行降级 -> 成功
    engine = create_engine(sync_url)
    try:
        with engine.begin() as conn:
            conn.execute(text("DELETE FROM task_queue_items WHERE managed_task_set_id IS NOT NULL"))
    finally:
        engine.dispose()

    down3 = _run_alembic(async_url, "downgrade", "20261222_playbook_engine")
    assert down3.returncode == 0, f"isolated downgrade failed:\n{down3.stdout}\n{down3.stderr}"

    # 4. 校验降级后结构与数据隔离完整性
    engine = create_engine(sync_url)
    try:
        with engine.begin() as conn:
            rev = conn.execute(text("SELECT version_num FROM alembic_version")).scalar()
            assert rev == "20261222_playbook_engine"

            insp = inspect(conn)
            tables = set(insp.get_table_names())
            assert not (
                {"task_sets", "task_set_items", "task_set_accounts", "task_set_account_overrides"}
                & tables
            )
            assert "task_set_id" not in {c["name"] for c in insp.get_columns("tasks")}
            assert "managed_version" not in {c["name"] for c in insp.get_columns("tasks")}
            assert "managed_task_set_id" not in {c["name"] for c in insp.get_columns("task_queue_items")}
            assert "risk_paused" not in {c["name"] for c in insp.get_columns("accounts")}

            task_ids = [r[0] for r in conn.execute(text("SELECT id FROM tasks")).all()]
            assert task_ids == [10]
            queue_ids = [r[0] for r in conn.execute(text("SELECT id FROM task_queue_items")).all()]
            assert queue_ids == [101]
            log_rows = conn.execute(text("SELECT id, task_id, message_content FROM message_logs ORDER BY id")).all()
            assert len(log_rows) == 2
            assert log_rows[0] == (1, 10, ".普通")
            assert log_rows[1] == (2, None, ".道务")

            # 验证 uq_tasks_owner_code 部分唯一索引在 batch 重建后仍允许多个 NULL code
            conn.execute(text("INSERT INTO tasks (id, owner_user_id, code, name, trigger_type, trigger_config, message_content, account_id, group_id, send_strategy, random_delay_min, random_delay_max, status, is_active, max_retries, retry_count) VALUES (11, 1, NULL, '无code1', 'interval', '{}', '.1', 1, 1, 'fixed', 1, 2, 'active', 1, 3, 0)"))
            conn.execute(text("INSERT INTO tasks (id, owner_user_id, code, name, trigger_type, trigger_config, message_content, account_id, group_id, send_strategy, random_delay_min, random_delay_max, status, is_active, max_retries, retry_count) VALUES (12, 1, NULL, '无code2', 'interval', '{}', '.2', 1, 1, 'fixed', 1, 2, 'active', 1, 3, 0)"))
    finally:
        engine.dispose()
