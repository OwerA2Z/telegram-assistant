import asyncio
from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
import subprocess
import sys

import pytest
from sqlalchemy import create_engine, inspect, select, text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.db.base import Base, register_models
from app.db.bootstrap import _ensure_playbook_engine_columns
from app.models.account import Account, AccountStatus, AccountType
from app.models.account_exclusive_lock import AccountExclusiveLock
from app.models.admin_user import AdminUser
from app.models.group import Group
from app.models.message_log import MessageLog
from app.models.playbook_run import PlaybookRun
from app.models.task import ConflictPolicy, Task
from app.models.task_queue_item import TaskQueueItem, TaskQueueStatus
from app.services.account_lock_service import AccountLockService
from app.services.account_selector_service import AccountSelectorService
from app.services.task_queue_service import TaskQueueService


async def _make_session_factory():
    register_models()
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    return engine, async_sessionmaker(engine, expire_on_commit=False)


def test_ac01_dual_track_migration_idempotent_and_safe_downgrade(tmp_path: Path, monkeypatch):
    """AC01：验证旧 Schema 库上的 bootstrap + Alembic 双轨幂等升级、默认值与降级安全。"""
    db_file = tmp_path / "legacy_upgrade.db"
    sync_url = f"sqlite:///{db_file}"
    sync_engine = create_engine(sync_url)

    # 1. 构造旧版本核心表（不含本期新增列与 4 张新表）并写入存量单账号任务
    with sync_engine.begin() as conn:
        conn.execute(
            text(
                """
                CREATE TABLE admin_users (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    username VARCHAR(80) UNIQUE NOT NULL,
                    password_hash VARCHAR(255) NOT NULL,
                    is_active BOOLEAN NOT NULL DEFAULT 1,
                    is_superadmin BOOLEAN NOT NULL DEFAULT 0,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
                """
            )
        )
        conn.execute(
            text(
                """
                CREATE TABLE accounts (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    owner_user_id INTEGER,
                    account_type VARCHAR(10) DEFAULT 'user',
                    name VARCHAR(120) DEFAULT '',
                    phone VARCHAR(30),
                    api_id INTEGER DEFAULT 0,
                    api_hash TEXT DEFAULT '',
                    session_data TEXT,
                    status VARCHAR(20) DEFAULT 'active',
                    is_active BOOLEAN DEFAULT 1,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
                """
            )
        )
        conn.execute(
            text(
                """
                CREATE TABLE groups (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    owner_user_id INTEGER,
                    chat_id INTEGER,
                    username VARCHAR(120),
                    name VARCHAR(200) DEFAULT '',
                    invite_link VARCHAR(300),
                    is_active BOOLEAN DEFAULT 1,
                    can_send BOOLEAN DEFAULT 1,
                    last_sent_at TIMESTAMP,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
                """
            )
        )
        conn.execute(
            text(
                """
                CREATE TABLE tasks (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    owner_user_id INTEGER,
                    name VARCHAR(200) NOT NULL,
                    trigger_type VARCHAR(20) DEFAULT 'interval',
                    trigger_config TEXT DEFAULT '{}',
                    message_content TEXT DEFAULT '',
                    account_id INTEGER,
                    group_id INTEGER,
                    send_strategy VARCHAR(20) DEFAULT 'fixed',
                    random_delay_min REAL DEFAULT 1.0,
                    random_delay_max REAL DEFAULT 10.0,
                    status VARCHAR(20) DEFAULT 'active',
                    is_active BOOLEAN DEFAULT 1,
                    start_time TIMESTAMP,
                    end_time TIMESTAMP,
                    last_run_at TIMESTAMP,
                    next_run_at TIMESTAMP,
                    max_retries INTEGER DEFAULT 3,
                    retry_count INTEGER DEFAULT 0,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
                """
            )
        )
        conn.execute(
            text(
                """
                CREATE TABLE task_queue_items (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    task_id INTEGER,
                    owner_user_id INTEGER,
                    account_id INTEGER,
                    group_id INTEGER,
                    message_content TEXT NOT NULL DEFAULT '',
                    messages_json TEXT NOT NULL DEFAULT '[]',
                    random_delay_min REAL NOT NULL DEFAULT 0,
                    random_delay_max REAL NOT NULL DEFAULT 0,
                    max_retries INTEGER NOT NULL DEFAULT 0,
                    end_time TIMESTAMP,
                    status VARCHAR(20) NOT NULL DEFAULT 'pending',
                    available_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    max_attempts INTEGER NOT NULL DEFAULT 1,
                    execution_token VARCHAR(100),
                    last_error TEXT,
                    started_at TIMESTAMP,
                    heartbeat_at TIMESTAMP,
                    completed_at TIMESTAMP,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
                """
            )
        )
        conn.execute(
            text(
                """
                CREATE TABLE message_logs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    owner_user_id INTEGER,
                    task_id INTEGER,
                    account_id INTEGER,
                    group_id INTEGER,
                    message_content TEXT,
                    status VARCHAR(20) DEFAULT 'pending',
                    error_message TEXT,
                    execution_time_ms REAL,
                    executed_at TIMESTAMP,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
                """
            )
        )
        conn.execute(
            text("INSERT INTO admin_users (id, username, password_hash) VALUES (1, 'admin', 'h')")
        )
        conn.execute(
            text("INSERT INTO accounts (id, owner_user_id, name) VALUES (1, 1, 'legacy-acc')")
        )
        conn.execute(
            text(
                "INSERT INTO tasks (id, owner_user_id, name, message_content, account_id) "
                "VALUES (1, 1, 'legacy-task', '。保留原样', 1)"
            )
        )
        conn.execute(
            text(
                "INSERT INTO task_queue_items (id, task_id, owner_user_id, account_id, message_content) "
                "VALUES (1, 1, 1, 1, '。保留原样')"
            )
        )

    # 2. 先跑 bootstrap 增量列自检
    with sync_engine.begin() as conn:
        _ensure_playbook_engine_columns(conn)

    # 3. 跑 Alembic upgrade head（及二次重复升级保持幂等）
    alembic_bin = str(Path(sys.executable).parent / "alembic")
    env = os.environ.copy()
    env["DATABASE_URL"] = f"sqlite+aiosqlite:///{db_file}"
    env["DATABASE_URL_SYNC"] = sync_url

    def _run_alembic(*args: str) -> None:
        proc = subprocess.run(
            [alembic_bin, *args],
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, f"alembic {args} failed:\nSTDOUT:{proc.stdout}\nSTDERR:{proc.stderr}"

    _run_alembic("stamp", "20260812_task_queue")
    _run_alembic("upgrade", "head")
    _run_alembic("upgrade", "head")

    inspector = inspect(sync_engine)
    tables = set(inspector.get_table_names())
    assert {
        "account_exclusive_locks",
        "playbooks",
        "playbook_runs",
        "playbook_run_steps",
    }.issubset(tables)

    task_cols = {c["name"] for c in inspector.get_columns("tasks")}
    assert {"code", "account_selector_json", "normalize_dot_prefix", "daily_window_start"}.issubset(
        task_cols
    )
    queue_cols = {c["name"] for c in inspector.get_columns("task_queue_items")}
    assert {"conflict_policy", "rate_limit_deferrals", "normalize_dot_prefix"}.issubset(queue_cols)

    # 校验存量单账号任务与队列默认 normalize_dot_prefix == False 且数据无损
    with sync_engine.begin() as conn:
        t_row = conn.execute(
            text("SELECT name, message_content, normalize_dot_prefix FROM tasks WHERE id = 1")
        ).fetchone()
        assert t_row[0] == "legacy-task"
        assert t_row[1] == "。保留原样"
        assert bool(t_row[2]) is False

        q_row = conn.execute(
            text("SELECT normalize_dot_prefix, conflict_policy FROM task_queue_items WHERE id = 1")
        ).fetchone()
        assert bool(q_row[0]) is False
        assert q_row[1] == "block_when_busy"

        # 写入关联 playbook_runs 的 message_logs 后测试降级外键安全
        conn.execute(
            text(
                "INSERT INTO playbook_runs (id, owner_user_id, snapshot_json, status) "
                "VALUES (10, 1, '{}', 'completed')"
            )
        )
        conn.execute(
            text(
                "INSERT INTO message_logs (owner_user_id, playbook_run_id, message_content, status) "
                "VALUES (1, 10, '.test', 'success')"
            )
        )

    # 4. 降级验证：先解除关联再删新表，不报错且旧表数据无损
    _run_alembic("downgrade", "20260812_task_queue")
    sync_engine.dispose()
    sync_engine = create_engine(sync_url)
    tables_after_down = set(inspect(sync_engine).get_table_names())
    assert "playbook_runs" not in tables_after_down
    assert "account_exclusive_locks" not in tables_after_down

    with sync_engine.begin() as conn:
        ref = conn.execute(text("SELECT playbook_run_id FROM message_logs")).scalar()
        assert ref is None

    # 再次升级依然正常
    _run_alembic("upgrade", "head")
    sync_engine.dispose()


@pytest.mark.asyncio
async def test_ac01_prepare_database_empty_and_legacy_idempotent(tmp_path: Path, monkeypatch):
    """AC01 / CR-C09：在空库与旧 Schema 库上真实双跑 prepare_database() 保持幂等且数据无损。"""
    import importlib
    bootstrap_mod = importlib.import_module("app.db.bootstrap")

    # 1. 空库双跑 prepare_database()
    empty_db = tmp_path / "empty_prepare.db"
    empty_engine = create_async_engine(f"sqlite+aiosqlite:///{empty_db}")
    empty_factory = async_sessionmaker(empty_engine, expire_on_commit=False)
    monkeypatch.setattr(bootstrap_mod, "engine", empty_engine)
    monkeypatch.setattr(bootstrap_mod, "async_session_factory", empty_factory)

    await bootstrap_mod.prepare_database()
    await bootstrap_mod.prepare_database()

    async with empty_engine.connect() as conn:
        table_names = await conn.run_sync(lambda c: set(inspect(c).get_table_names()))
    assert {
        "accounts",
        "tasks",
        "task_queue_items",
        "message_logs",
        "account_exclusive_locks",
        "playbooks",
        "playbook_runs",
        "playbook_run_steps",
    }.issubset(table_names)
    await empty_engine.dispose()

    # 2. 旧库双跑 prepare_database()
    legacy_db = tmp_path / "legacy_prepare.db"
    sync_eng = create_engine(f"sqlite:///{legacy_db}")
    with sync_eng.begin() as conn:
        conn.execute(
            text(
                "CREATE TABLE admin_users (id INTEGER PRIMARY KEY AUTOINCREMENT, username VARCHAR(80) UNIQUE NOT NULL, "
                "password_hash VARCHAR(255) NOT NULL, is_active BOOLEAN DEFAULT 1, last_login_at TIMESTAMP, "
                "created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)"
            )
        )
        conn.execute(
            text(
                "CREATE TABLE accounts (id INTEGER PRIMARY KEY AUTOINCREMENT, owner_user_id INTEGER, account_type VARCHAR(10) DEFAULT 'user', "
                "name VARCHAR(120) DEFAULT '', phone VARCHAR(30), api_id INTEGER DEFAULT 0, api_hash TEXT DEFAULT '', "
                "session_data TEXT, status VARCHAR(20) DEFAULT 'active', is_active BOOLEAN DEFAULT 1, "
                "created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)"
            )
        )
        conn.execute(
            text(
                "CREATE TABLE tasks (id INTEGER PRIMARY KEY AUTOINCREMENT, owner_user_id INTEGER, name VARCHAR(200) NOT NULL, "
                "trigger_type VARCHAR(20) DEFAULT 'interval', trigger_config TEXT DEFAULT '{}', message_content TEXT DEFAULT '', "
                "account_id INTEGER, group_id INTEGER, send_strategy VARCHAR(20) DEFAULT 'fixed', "
                "random_delay_min REAL DEFAULT 1.0, random_delay_max REAL DEFAULT 10.0, status VARCHAR(20) DEFAULT 'active', "
                "is_active BOOLEAN DEFAULT 1, start_time TIMESTAMP, end_time TIMESTAMP, last_run_at TIMESTAMP, next_run_at TIMESTAMP, "
                "max_retries INTEGER DEFAULT 3, retry_count INTEGER DEFAULT 0, "
                "created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)"
            )
        )
        conn.execute(text("INSERT INTO accounts (id, name) VALUES (1, 'old-acc')"))
        conn.execute(text("INSERT INTO tasks (id, name, message_content, account_id) VALUES (1, 'old-task', '。原文', 1)"))
    sync_eng.dispose()

    legacy_engine = create_async_engine(f"sqlite+aiosqlite:///{legacy_db}")
    legacy_factory = async_sessionmaker(legacy_engine, expire_on_commit=False)
    monkeypatch.setattr(bootstrap_mod, "engine", legacy_engine)
    monkeypatch.setattr(bootstrap_mod, "async_session_factory", legacy_factory)

    await bootstrap_mod.prepare_database()
    await bootstrap_mod.prepare_database()

    async with legacy_factory() as db:
        t = await db.get(Task, 1)
        assert t is not None and t.name == "old-task" and t.normalize_dot_prefix is False
        a = await db.get(Account, 1)
        assert a is not None and a.tags_json == "[]"
    await legacy_engine.dispose()


@pytest.mark.asyncio
async def test_ac02_account_selector_tags_idle_isolation_and_enforce_active():
    """AC02：验证 AccountSelector explicit/by_tags、only_idle、跨管理员隔离及 enforce_active。"""
    engine, session_factory = await _make_session_factory()
    try:
        async with session_factory() as db:
            db.add_all(
                [
                    AdminUser(id=1, username="admin1", password_hash="x"),
                    AdminUser(id=2, username="admin2", password_hash="x"),
                ]
            )
            db.add_all(
                [
                    Account(
                        id=1,
                        owner_user_id=1,
                        name="大号1",
                        status=AccountStatus.ACTIVE,
                        is_active=True,
                        tags_json='["大号","挂机号"]',
                    ),
                    Account(
                        id=2,
                        owner_user_id=1,
                        name="小号2",
                        status=AccountStatus.ACTIVE,
                        is_active=True,
                        tags_json='["元婴小号","挂机号"]',
                    ),
                    Account(
                        id=3,
                        owner_user_id=1,
                        name="停用小号3",
                        status=AccountStatus.ACTIVE,
                        is_active=False,
                        tags_json='["元婴小号","挂机号"]',
                    ),
                    Account(
                        id=4,
                        owner_user_id=1,
                        name="休眠小号4",
                        status=AccountStatus.ACTIVE,
                        is_active=True,
                        tags_json='["元婴小号","挂机号","休眠"]',
                    ),
                    Account(
                        id=5,
                        owner_user_id=2,
                        name="管理员2号",
                        status=AccountStatus.ACTIVE,
                        is_active=True,
                        tags_json='["元婴小号","挂机号"]',
                    ),
                ]
            )
            await db.commit()

        # 给账号 2 加未过期互斥锁
        async with session_factory() as db:
            ok, token, err = await AccountLockService.acquire_locks(
                db, owner_user_id=1, account_ids=[2], holder_id=99, ttl_seconds=120
            )
            assert ok is True and token and err == ""

        async with session_factory() as db:
            # 1. by_tags + exclude_tags + 管理员隔离
            matched = await AccountSelectorService.resolve(
                db,
                owner_user_id=1,
                selector={
                    "mode": "by_tags",
                    "required_tags": ["挂机号"],
                    "exclude_tags": ["休眠"],
                    "only_active": True,
                },
            )
            assert [a.id for a in matched] == [1, 2]

            # 2. only_idle=True 排除已锁定的账号 2
            idle = await AccountSelectorService.resolve(
                db,
                owner_user_id=1,
                selector={
                    "mode": "by_tags",
                    "required_tags": ["挂机号"],
                    "exclude_tags": ["休眠"],
                    "only_idle": True,
                },
            )
            assert [a.id for a in idle] == [1]

            # 3. only_active=False 在查询模式可见账号 3，但 enforce_active=True 绝对不能绕过（CR-01）
            preview_all = await AccountSelectorService.resolve(
                db,
                owner_user_id=1,
                selector={"mode": "explicit", "account_ids": [2, 3, 5], "only_active": False},
                enforce_active=False,
            )
            assert [a.id for a in preview_all] == [2, 3]  # 账号 5 跨管理员已隔离

            send_only = await AccountSelectorService.resolve(
                db,
                owner_user_id=1,
                selector={"mode": "explicit", "account_ids": [2, 3, 5], "only_active": False},
                enforce_active=True,
            )
            assert [a.id for a in send_only] == [2]

            # 4. CR-C05：explicit [2, 2, 1] 必须保序去重为 [2, 1]（不被默认 id_asc 打乱，也不重复）
            explicit_order = await AccountSelectorService.resolve(
                db,
                owner_user_id=1,
                selector={"mode": "explicit", "account_ids": [2, 2, 1]},
                enforce_active=True,
            )
            assert [a.id for a in explicit_order] == [2, 1]

            # 5. CR-C05：已登出但 is_active=True 的账号在 require_logged_in=True 时不得挤占 limit
            db.add(
                Account(
                    id=6,
                    owner_user_id=1,
                    name="已登出号",
                    status=AccountStatus.LOGGED_OUT,
                    is_active=True,
                    tags_json='["测试在线"]',
                )
            )
            db.add(
                Account(
                    id=7,
                    owner_user_id=1,
                    name="真在线号",
                    status=AccountStatus.ACTIVE,
                    is_active=True,
                    tags_json='["测试在线"]',
                )
            )
            await db.commit()

            logged_in_limited = await AccountSelectorService.resolve(
                db,
                owner_user_id=1,
                selector={"mode": "by_tags", "required_tags": ["测试在线"], "limit": 1},
                enforce_active=True,
                require_logged_in=True,
            )
            assert [a.id for a in logged_in_limited] == [7]
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_ac03_concurrent_locks_claim_ordering_drain_and_token_safety():
    """AC03 / CR-02：乱序并发加锁、claim↔acquire_locks 双向顺序、排空超时、强解重占不误删新锁。"""
    engine, session_factory = await _make_session_factory()
    try:
        async with session_factory() as db:
            db.add(AdminUser(id=1, username="admin1", password_hash="x"))
            db.add_all(
                [
                    Account(id=1, owner_user_id=1, name="A1", is_active=True, status=AccountStatus.ACTIVE),
                    Account(id=2, owner_user_id=1, name="A2", is_active=True, status=AccountStatus.ACTIVE),
                ]
            )
            db.add(Group(id=1, owner_user_id=1, chat_id=-1001, name="G1"))
            await db.commit()

        # 1. 乱序并发加锁：仅 1 方成功、另 1 方整批回滚
        async def _try_lock(ids: list[int], holder_id: int):
            async with session_factory() as s:
                return await AccountLockService.acquire_locks(
                    s, owner_user_id=1, account_ids=ids, holder_id=holder_id, ttl_seconds=60
                )

        res1, res2 = await asyncio.gather(_try_lock([1, 2], 101), _try_lock([2, 1], 102))
        successes = [r for r in (res1, res2) if r[0]]
        failures = [r for r in (res1, res2) if not r[0]]
        assert len(successes) == 1
        assert len(failures) == 1
        winner_token = successes[0][1]

        # 2. 顺序 B：已加锁 -> find_candidates 过滤 block_when_busy 且 claim 返回 None；ignore_busy 放行
        now = datetime.now(timezone.utc)
        async with session_factory() as db:
            q_blocked = TaskQueueItem(
                owner_user_id=1,
                account_id=1,
                group_id=1,
                status=TaskQueueStatus.PENDING,
                available_at=now - timedelta(seconds=1),
                conflict_policy=ConflictPolicy.BLOCK_WHEN_BUSY,
                message_content=".闭关",
                messages_json='[{"content":".闭关"}]',
            )
            q_ignore = TaskQueueItem(
                owner_user_id=1,
                account_id=2,
                group_id=1,
                status=TaskQueueStatus.PENDING,
                available_at=now - timedelta(seconds=1),
                conflict_policy=ConflictPolicy.IGNORE_BUSY,
                message_content=".通知",
                messages_json='[{"content":".通知"}]',
            )
            db.add_all([q_blocked, q_ignore])
            await db.commit()
            blocked_id, ignore_id = q_blocked.id, q_ignore.id

        async with session_factory() as db:
            cands = await TaskQueueService.find_candidates(db)
            assert [c.id for c in cands] == [ignore_id]
            assert await TaskQueueService.claim(db, blocked_id) is None
            claimed_ignore = await TaskQueueService.claim(db, ignore_id)
            assert claimed_ignore is not None and claimed_ignore.status == TaskQueueStatus.RUNNING
            await TaskQueueService.complete(db, ignore_id, claimed_ignore.execution_token)

        # 3. 强解并由新剧本占锁 -> 旧 token 释放绝不能误删新锁
        async with session_factory() as db:
            ok_rel, _ = await AccountLockService.force_release_account_lock(db, 1, 1)
            assert ok_rel is True
            ok_rel2, _ = await AccountLockService.force_release_account_lock(db, 1, 2)
            assert ok_rel2 is True

        async with session_factory() as db:
            ok_new, new_token, _ = await AccountLockService.acquire_locks(
                db, owner_user_id=1, account_ids=[1], holder_id=202, ttl_seconds=60
            )
            assert ok_new is True and new_token and new_token != winner_token

        async with session_factory() as db:
            deleted = await AccountLockService.release_locks_by_token(db, winner_token)
            assert deleted == 0
            assert await AccountLockService.is_lock_valid(db, [1], new_token) is True
            await AccountLockService.release_locks_by_token(db, new_token)

        # 4. 顺序 A：claim 先提交 RUNNING -> acquire_locks 成功 -> wait_accounts_drained 阻塞并超时 Fail-Closed
        async with session_factory() as db:
            claimed = await TaskQueueService.claim(db, blocked_id)
            assert claimed is not None and claimed.status == TaskQueueStatus.RUNNING
            exec_tok = claimed.execution_token

        async with session_factory() as db:
            ok_l, tok_l, _ = await AccountLockService.acquire_locks(
                db, owner_user_id=1, account_ids=[1], holder_id=303, ttl_seconds=60
            )
            assert ok_l is True and tok_l

        # RUNNING 未结束时超时返回 False
        drained_timeout, err_msg = await AccountLockService.wait_accounts_drained(
            session_factory, [1], tok_l, timeout_seconds=0.15, poll_interval=0.05
        )
        assert drained_timeout is False
        assert "超时" in err_msg

        # CR-C09：在排空等待进行中外部强解并由新剧本重占锁 -> wait_accounts_drained 立刻感知失锁返回 False，且旧 token 释放不误删新锁
        async def _steal_lock_during_drain():
            await asyncio.sleep(0.06)
            async with session_factory() as s:
                await AccountLockService.force_release_account_lock(s, 1, 1)
            async with session_factory() as s:
                ok_s, new_tok, _ = await AccountLockService.acquire_locks(
                    s, owner_user_id=1, account_ids=[1], holder_id=404, ttl_seconds=60
                )
                assert ok_s is True
                return new_tok

        drain_task = asyncio.create_task(
            AccountLockService.wait_accounts_drained(
                session_factory, [1], tok_l, timeout_seconds=1.5, poll_interval=0.03
            )
        )
        new_stolen_tok = await _steal_lock_during_drain()
        drained_stolen, stolen_err = await drain_task
        assert drained_stolen is False
        assert "强制释放" in stolen_err or "过期" in stolen_err

        # 旧 token 释放绝不误删新锁 new_stolen_tok
        async with session_factory() as db:
            assert await AccountLockService.release_locks_by_token(db, tok_l) == 0
            assert await AccountLockService.is_lock_valid(db, [1], new_stolen_tok) is True

        # RUNNING 完成后，新持锁者排空通过
        async with session_factory() as db:
            await TaskQueueService.complete(db, blocked_id, exec_tok)

        drained_ok, _ = await AccountLockService.wait_accounts_drained(
            session_factory, [1], new_stolen_tok, timeout_seconds=0.5, poll_interval=0.05
        )
        assert drained_ok is True

        async with session_factory() as db:
            await AccountLockService.release_locks_by_token(db, new_stolen_tok)
            left = (await db.execute(select(AccountExclusiveLock))).scalars().all()
            assert len(left) == 0
    finally:
        await engine.dispose()
