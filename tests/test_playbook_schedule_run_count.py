import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
import importlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

import httpx
import pytest
from sqlalchemy import create_engine, inspect, select, text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.security import get_current_admin_user
from app.db.base import Base, register_models
from app.db.bootstrap import _ensure_playbook_schedule_run_count_columns
from app.db.session import get_db
from app.main import app
from app.models.account import Account, AccountStatus, AccountType
from app.models.admin_user import AdminUser
from app.models.group import Group
from app.models.playbook import Playbook
from app.models.playbook_manual_batch import (
    PlaybookManualBatch,
    PlaybookManualBatchStatus,
)
from app.models.playbook_run import PlaybookRun, PlaybookRunStatus
from app.schemas.command_set import CommandSetBundleV1
from app.services.command_set_service import CommandSetService
from app.services.maintenance_state import maintenance_gate
from app.services.message_engine import InteractiveResult, SendResult
from app.services.playbook_quota import batch_get_playbook_runtime_meta
from app.services.playbook_service import PlaybookService
from app.workers import scheduler as scheduler_module
from app.workers.playbook_executor import (
    PlaybookExecutor,
    PlaybookQuotaExceededError,
)

pe_module = importlib.import_module("app.workers.playbook_executor")
REPO_ROOT = Path(__file__).resolve().parents[1]


class _TempEngineProxy:
    def __init__(self, engine, db_path: str):
        self._engine = engine
        self._db_path = db_path

    def __getattr__(self, item):
        return getattr(self._engine, item)

    async def dispose(self):
        await self._engine.dispose()
        try:
            os.unlink(self._db_path)
        except OSError:
            pass


async def _make_db():
    register_models()
    fd, db_path = tempfile.mkstemp(prefix="pb_sched_count_test_", suffix=".db")
    os.close(fd)
    engine = create_async_engine(
        f"sqlite+aiosqlite:///{db_path}",
        connect_args={"timeout": 15},
    )
    async with engine.begin() as conn:
        await conn.exec_driver_sql("PRAGMA journal_mode=WAL")
        await conn.exec_driver_sql("PRAGMA busy_timeout=15000")
        await conn.run_sync(Base.metadata.create_all)
    return _TempEngineProxy(engine, db_path), async_sessionmaker(engine, expire_on_commit=False)


def _patch_fast_batch_sleep(monkeypatch, executor: PlaybookExecutor, cap_seconds: float = 0.02):
    orig_sleep = executor._interruptible_sleep
    clock = {"mono": 1000.0}
    monkeypatch.setattr(executor, "_now_mono", lambda: clock["mono"])

    async def _fast(seconds, *evts):
        if maintenance_gate.drain_started_event in evts:
            woke_cleanly = await orig_sleep(min(seconds, cap_seconds), *evts)
            if woke_cleanly:
                clock["mono"] += float(seconds)
            return woke_cleanly
        return await orig_sleep(seconds, *evts)

    monkeypatch.setattr(executor, "_interruptible_sleep", _fast)


def _patch_base_runtime(monkeypatch):
    async def _allow_rl(_aid, _gid):
        return {"allowed": True, "reason": ""}

    monkeypatch.setattr(pe_module.rate_limiter, "check_all", _allow_rl)
    monkeypatch.setattr(pe_module.task_executor, "account_send_lock", _ok_send_lock)


@asynccontextmanager
async def _ok_send_lock(_aid, timeout_seconds=5.0):
    yield "rlock-tok", asyncio.Event()


async def _seed_env(sf, *, username: str = "sched_admin"):
    async with sf() as db:
        user = AdminUser(username=username, password_hash="x", is_active=True)
        db.add(user)
        await db.flush()
        grp = Group(
            owner_user_id=user.id,
            name="修仙",
            chat_id=-1008800000 - user.id,
            is_active=True,
        )
        db.add(grp)
        await db.flush()
        acc = Account(
            owner_user_id=user.id,
            phone=f"+861380000{user.id:04d}",
            name="定时测试号",
            account_type=AccountType.USER,
            status=AccountStatus.ACTIVE,
            session_data="sess_sched",
            is_active=True,
        )
        db.add(acc)
        await db.commit()
        return user, grp, acc


async def _create_scheduled_pb(
    sf,
    owner_user_id: int,
    group_id: int,
    account_id: int,
    *,
    code: str = "pb_sched_multi",
    name: str = "定时多轮剧本",
    trigger_type: str = "cron",
    trigger_config: str = '{"hour": 8, "minute": 0}',
    schedule_run_count: int = 3,
    schedule_run_interval_seconds: int = 5,
    schedule_continue_on_error: bool = False,
    daily_window_start: str | None = None,
    daily_window_end: str | None = None,
    quota_period: str = "none",
    quota_max_runs: int | None = None,
    with_wait_reply: bool = False,
    quota_exhausted_keywords: list[str] | None = None,
) -> Playbook:
    step: dict = {
        "id": "s1",
        "type": "send_command",
        "target_role": "A",
        "command": ".古修秘匣",
    }
    if with_wait_reply:
        wr: dict = {
            "timeout_seconds": 5.0,
            "poll_interval_seconds": 0.1,
            "success_keywords": ["成功"],
            "failure_keywords": ["失败"],
        }
        if quota_exhausted_keywords:
            wr["quota_exhausted_keywords"] = list(quota_exhausted_keywords)
        step["wait_reply"] = wr

    async with sf() as db:
        pb = await PlaybookService.create(
            db,
            owner_user_id=owner_user_id,
            sync_scheduler=False,
            code=code,
            name=name,
            group_id=group_id,
            bot_identifier="@game_bot",
            trigger_type=trigger_type,
            trigger_config=trigger_config,
            daily_window_start=daily_window_start,
            daily_window_end=daily_window_end,
            schedule_run_count=schedule_run_count,
            schedule_run_interval_seconds=schedule_run_interval_seconds,
            schedule_continue_on_error=schedule_continue_on_error,
            quota_period=quota_period,
            quota_max_runs=quota_max_runs,
            roles={
                "A": {
                    "selector": {"mode": "explicit", "account_ids": [account_id]},
                    "min_count": 1,
                }
            },
            steps=[step],
        )
        await db.commit()
        return pb


async def _wait_batch_terminal(sf, batch_id: int, timeout: float = 10.0) -> PlaybookManualBatch:
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        async with sf() as db:
            b = await db.get(PlaybookManualBatch, batch_id)
            if b is not None and b.status not in ("running", "waiting_next_round"):
                return b
        await asyncio.sleep(0.02)
    raise AssertionError(f"Timed out waiting for batch {batch_id} to reach terminal status")


# ==============================================================================
# V01 / AC01 / AC09: Alembic 迁移往返 + bootstrap 幂等补列 + 存量单次兼容
# ==============================================================================


def test_v01_alembic_roundtrip_and_bootstrap_idempotent(tmp_path):
    """V01/AC09：唯一 head <=32 字符，SQLite upgrade->downgrade->upgrade 与 bootstrap 补列幂等。"""
    db_file = tmp_path / "alembic_sched_count.db"
    sync_url = f"sqlite:///{db_file}"
    alembic_bin = Path(sys.executable).parent / "alembic"
    env = {
        **os.environ,
        "DATABASE_URL": f"sqlite+aiosqlite:///{db_file}",
    }

    def _run(*args: str):
        return subprocess.run(
            [str(alembic_bin), *args],
            cwd=str(REPO_ROOT),
            env=env,
            capture_output=True,
            text=True,
        )

    heads = _run("heads")
    assert heads.returncode == 0, heads.stderr
    head_ids = [line.split()[0].strip() for line in heads.stdout.splitlines() if line.strip()]
    assert head_ids == ["20261229_account_username"]
    assert len(head_ids[0]) <= 32

    register_models()
    eng = create_engine(sync_url)
    try:
        Base.metadata.create_all(eng)
        # 模拟老库：删掉本次新增的 4 列并 stamp 至前驱版本
        with eng.begin() as conn:
            conn.execute(
                text(
                    "CREATE TABLE _old_pb AS SELECT id, owner_user_id, code, name, description, "
                    "trigger_type, trigger_config, is_active, exclusive_lock, max_lock_ttl_seconds, "
                    "cancel_queued_conflict_tasks, normalize_dot_prefix, human_verify_keywords_json, "
                    "vars_json, roles_json, steps_json, on_failure_steps_json, output_template_mounts_json, "
                    "quota_period, quota_reset_time, quota_week_start_day FROM playbooks"
                )
            )
            conn.execute(text("DROP TABLE playbooks"))
            conn.execute(text("ALTER TABLE _old_pb RENAME TO playbooks"))
            conn.execute(
                text(
                    "INSERT INTO playbooks (id, owner_user_id, code, name, description, "
                    "trigger_type, trigger_config, is_active, exclusive_lock, max_lock_ttl_seconds, "
                    "cancel_queued_conflict_tasks, normalize_dot_prefix, human_verify_keywords_json, "
                    "vars_json, roles_json, steps_json, on_failure_steps_json, output_template_mounts_json, "
                    "quota_period, quota_reset_time, quota_week_start_day) "
                    "VALUES (1, 1, 'legacy_pb', '存量剧本', '', 'cron', '{\"hour\": 8}', 1, 1, 600, "
                    "0, 1, '[]', '{}', '{}', '[]', '[]', '[]', 'none', '00:00', 1)"
                )
            )
            conn.execute(
                text(
                    "CREATE TABLE _old_mb AS SELECT id, playbook_id, owner_user_id, total_rounds, "
                    "executed_rounds, completed_rounds, failed_rounds, current_round, interval_seconds, "
                    "continue_on_error, ignore_rate_limit_check, ignore_quota_check, override_vars_json, "
                    "status FROM playbook_manual_batches"
                )
            )
            conn.execute(text("DROP TABLE playbook_manual_batches"))
            conn.execute(text("ALTER TABLE _old_mb RENAME TO playbook_manual_batches"))
            conn.execute(
                text(
                    "INSERT INTO playbook_manual_batches (id, playbook_id, owner_user_id, total_rounds, "
                    "executed_rounds, completed_rounds, failed_rounds, current_round, interval_seconds, "
                    "continue_on_error, ignore_rate_limit_check, ignore_quota_check, override_vars_json, status) "
                    "VALUES (1, 1, 1, 2, 1, 1, 0, 1, 60, 0, 0, 0, '{}', 'completed')"
                )
            )
    finally:
        eng.dispose()

    stamp = _run("stamp", "20261228_queue_daily_window")
    assert stamp.returncode == 0, stamp.stderr

    up1 = _run("upgrade", "head")
    assert up1.returncode == 0, f"{up1.stdout}\n{up1.stderr}"

    eng = create_engine(sync_url)
    try:
        insp = inspect(eng)
        pb_cols = {c["name"] for c in insp.get_columns("playbooks")}
        mb_cols = {c["name"] for c in insp.get_columns("playbook_manual_batches")}
        assert {"schedule_run_count", "schedule_run_interval_seconds", "schedule_continue_on_error"}.issubset(pb_cols)
        assert "trigger_source" in mb_cols
        with eng.connect() as conn:
            row = conn.execute(
                text(
                    "SELECT schedule_run_count, schedule_run_interval_seconds, schedule_continue_on_error "
                    "FROM playbooks WHERE id = 1"
                )
            ).one()
            assert (row[0], row[1], bool(row[2])) == (1, 60, False)
            mb_row = conn.execute(
                text("SELECT trigger_source FROM playbook_manual_batches WHERE id = 1")
            ).one()
            assert mb_row[0] == "manual"
    finally:
        eng.dispose()

    down = _run("downgrade", "20261228_queue_daily_window")
    assert down.returncode == 0, f"{down.stdout}\n{down.stderr}"

    eng = create_engine(sync_url)
    try:
        insp = inspect(eng)
        pb_cols = {c["name"] for c in insp.get_columns("playbooks")}
        mb_cols = {c["name"] for c in insp.get_columns("playbook_manual_batches")}
        assert "schedule_run_count" not in pb_cols
        assert "schedule_run_interval_seconds" not in pb_cols
        assert "schedule_continue_on_error" not in pb_cols
        assert "trigger_source" not in mb_cols

        # 测试 bootstrap 幂等补列（两次调用均成功）
        with eng.begin() as conn:
            _ensure_playbook_schedule_run_count_columns(conn)
            _ensure_playbook_schedule_run_count_columns(conn)
        insp2 = inspect(eng)
        assert {"schedule_run_count", "schedule_run_interval_seconds", "schedule_continue_on_error"}.issubset(
            {c["name"] for c in insp2.get_columns("playbooks")}
        )
        assert "trigger_source" in {
            c["name"] for c in insp2.get_columns("playbook_manual_batches")
        }
    finally:
        eng.dispose()

    # 再次 upgrade head 应幂等成功
    up2 = _run("upgrade", "head")
    assert up2.returncode == 0, f"{up2.stdout}\n{up2.stderr}"


@pytest.mark.asyncio
async def test_ac01_legacy_single_count_uses_trigger_run_without_batch(monkeypatch):
    """AC01：schedule_run_count=1 的定时剧本走原 trigger_run 路径，不创建循环批次记录。"""
    engine, sf = await _make_db()
    try:
        user, grp, acc = await _seed_env(sf)
        pb = await _create_scheduled_pb(
            sf,
            user.id,
            grp.id,
            acc.id,
            code="pb_single_sched",
            schedule_run_count=1,
            schedule_run_interval_seconds=60,
            schedule_continue_on_error=False,
        )

        called: dict[str, int] = {"trigger_run": 0, "start_manual_batch": 0}

        async def _fake_trigger_run(**kwargs):
            called["trigger_run"] += 1
            assert kwargs["trigger_source"] == "scheduled"
            return None

        async def _fake_start_batch(**kwargs):
            called["start_manual_batch"] += 1
            return None

        monkeypatch.setattr(pe_module.playbook_executor, "trigger_run", _fake_trigger_run)
        monkeypatch.setattr(pe_module.playbook_executor, "start_manual_batch", _fake_start_batch)

        await scheduler_module._execute_playbook(pb.id, db_factory=sf)

        assert called["trigger_run"] == 1
        assert called["start_manual_batch"] == 0
        async with sf() as db:
            batches = (await db.execute(select(PlaybookManualBatch))).scalars().all()
            assert len(batches) == 0
    finally:
        await engine.dispose()


# ==============================================================================
# V02 / AC02: API 表单边界、Service 层防御与租户权限隔离
# ==============================================================================


@pytest.mark.asyncio
async def test_v02_api_validation_boundaries_and_tenant_isolation(monkeypatch):
    """V02/AC02：覆盖创建/更新合法值与非法边界值 422、Service 零污染及跨租户拒绝。"""
    engine, sf = await _make_db()
    try:
        user_a, grp_a, acc_a = await _seed_env(sf, username="tenant_a")
        user_b, _, _ = await _seed_env(sf, username="tenant_b")

        async def _noop_sync(_pb):
            return None

        monkeypatch.setattr(PlaybookService, "sync_scheduler_job", _noop_sync)

        current_holder = {"user": user_a}

        async def _override_db():
            async with sf() as session:
                yield session

        app.dependency_overrides[get_db] = _override_db
        app.dependency_overrides[get_current_admin_user] = lambda: current_holder["user"]

        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            base_payload = {
                "code": "pb_api_sched",
                "name": "API定时测试",
                "group_id": grp_a.id,
                "bot_identifier": "@bot",
                "trigger_type": "cron",
                "trigger_config": '{"hour": 8, "minute": 0}',
                "schedule_run_count": 6,
                "schedule_run_interval_seconds": 60,
                "schedule_continue_on_error": False,
                "quota_period": "daily",
                "quota_max_runs": 6,
                "roles": {
                    "A": {
                        "selector": {"mode": "explicit", "account_ids": [acc_a.id]},
                        "min_count": 1,
                    }
                },
                "steps": [
                    {"id": "s1", "type": "send_command", "target_role": "A", "command": ".古修秘匣"}
                ],
            }

            # 1) 合法创建与回显（cron / interval / date 均支持）
            resp = await client.post("/api/playbooks", json=base_payload)
            assert resp.status_code == 200, resp.text
            body = resp.json()
            assert body["success"] is True
            pb_id = body["data"]["id"]
            assert body["data"]["schedule_run_count"] == 6
            assert body["data"]["schedule_run_interval_seconds"] == 60
            assert body["data"]["schedule_continue_on_error"] is False

            # 2) 更新为 interval + 边界最大值 50 / 86400 / True
            upd = await client.put(
                f"/api/playbooks/{pb_id}",
                json={
                    "trigger_type": "interval",
                    "trigger_config": '{"seconds": 3600}',
                    "schedule_run_count": 50,
                    "schedule_run_interval_seconds": 86400,
                    "schedule_continue_on_error": True,
                },
            )
            assert upd.status_code == 200 and upd.json()["success"] is True
            assert upd.json()["data"]["schedule_run_count"] == 50
            assert upd.json()["data"]["schedule_run_interval_seconds"] == 86400
            assert upd.json()["data"]["schedule_continue_on_error"] is True

            # 3) 更新为 date + 边界最小值 1 / 5 / False
            upd_date = await client.put(
                f"/api/playbooks/{pb_id}",
                json={
                    "trigger_type": "date",
                    "trigger_config": '{"run_date": "2099-01-01T08:00:00+08:00"}',
                    "schedule_run_count": 1,
                    "schedule_run_interval_seconds": 5,
                    "schedule_continue_on_error": False,
                },
            )
            assert upd_date.status_code == 200 and upd_date.json()["success"] is True
            assert upd_date.json()["data"]["schedule_run_count"] == 1
            assert upd_date.json()["data"]["schedule_run_interval_seconds"] == 5

            # 4) 创建与更新非法/边界值全部返回 422
            invalid_cases = [
                {"schedule_run_count": None},
                {"schedule_run_count": 0},
                {"schedule_run_count": -1},
                {"schedule_run_count": 51},
                {"schedule_run_count": True},
                {"schedule_run_count": 1.5},
                {"schedule_run_count": "6"},
                {"schedule_run_interval_seconds": None},
                {"schedule_run_interval_seconds": 4},
                {"schedule_run_interval_seconds": 86401},
                {"schedule_run_interval_seconds": False},
                {"schedule_run_interval_seconds": 60.5},
                {"schedule_run_interval_seconds": "60"},
                {"schedule_continue_on_error": None},
                {"schedule_continue_on_error": "true"},
                {"schedule_continue_on_error": 1},
            ]
            for idx, bad_patch in enumerate(invalid_cases):
                bad_create = {**base_payload, "code": f"pb_bad_{idx}", **bad_patch}
                r_create = await client.post("/api/playbooks", json=bad_create)
                assert r_create.status_code == 422, f"create should 422 for {bad_patch}: {r_create.text}"

                r_upd = await client.put(f"/api/playbooks/{pb_id}", json=bad_patch)
                assert r_upd.status_code == 422, f"update should 422 for {bad_patch}: {r_upd.text}"

            # 5) 跨租户隔离：用户 B 无法读取/修改用户 A 剧本（HTTP 404 + success=false），且数据库零写入
            current_holder["user"] = user_b
            r_get_b = await client.get(f"/api/playbooks/{pb_id}")
            assert r_get_b.status_code == 404
            assert r_get_b.json()["success"] is False
            r_put_b = await client.put(
                f"/api/playbooks/{pb_id}", json={"schedule_run_count": 9}
            )
            assert r_put_b.status_code == 404
            assert r_put_b.json()["success"] is False

            # 校验数据库仍保持用户 A 最后合法值
            async with sf() as db:
                pb_db = await db.get(Playbook, pb_id)
                assert pb_db is not None
                assert pb_db.schedule_run_count == 1
                assert pb_db.schedule_run_interval_seconds == 5

            # 6) 跨租户无法查看或取消他人定时循环批次（HTTP 404 + success=false + 零修改）
            async with sf() as db:
                foreign_batch = PlaybookManualBatch(
                    playbook_id=pb_id,
                    owner_user_id=user_a.id,
                    trigger_source="scheduled",
                    total_rounds=6,
                    executed_rounds=1,
                    current_round=1,
                    interval_seconds=60,
                    status=PlaybookManualBatchStatus.WAITING_NEXT_ROUND,
                )
                db.add(foreign_batch)
                await db.commit()
                fb_id = foreign_batch.id

            r_det_b = await client.get(f"/api/playbooks/manual-batches/{fb_id}")
            assert r_det_b.status_code == 404
            assert r_det_b.json()["success"] is False
            r_cancel_b = await client.post(f"/api/playbooks/manual-batches/{fb_id}/cancel")
            assert r_cancel_b.status_code == 404
            assert r_cancel_b.json()["success"] is False
            async with sf() as db:
                fb_after = await db.get(PlaybookManualBatch, fb_id)
                assert fb_after is not None
                assert fb_after.status == PlaybookManualBatchStatus.WAITING_NEXT_ROUND
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()


# ==============================================================================
# V03 / AC03: 定时多轮执行闭环 + 同剧本防重入
# ==============================================================================


@pytest.mark.asyncio
async def test_v03_scheduled_multi_round_execution_and_reentry_guard(monkeypatch):
    """V03/AC03：定时触发启动 scheduled 批次顺序跑满 3 轮，期间重复触发被拦截为 skipped_running。"""
    maintenance_gate.reset_for_tests()
    engine, sf = await _make_db()
    executor = PlaybookExecutor()
    _patch_fast_batch_sleep(monkeypatch, executor, cap_seconds=0.02)
    try:
        user, grp, acc = await _seed_env(sf)
        pb = await _create_scheduled_pb(
            sf,
            user.id,
            grp.id,
            acc.id,
            code="pb_sched_3r",
            schedule_run_count=3,
            schedule_run_interval_seconds=5,
            schedule_continue_on_error=False,
        )

        round1_started = asyncio.Event()
        allow_round1_finish = asyncio.Event()
        send_count = 0

        async def _fake_send(*args, **kwargs):
            nonlocal send_count
            send_count += 1
            if send_count == 1:
                round1_started.set()
                await allow_round1_finish.wait()
            return SendResult(success=True, message_id=100 + send_count, execution_time_ms=1.0)

        _patch_base_runtime(monkeypatch)
        monkeypatch.setattr(pe_module, "playbook_executor", executor)
        monkeypatch.setattr(pe_module.message_engine, "send", _fake_send)

        await scheduler_module._execute_playbook(pb.id, db_factory=sf)
        await asyncio.wait_for(round1_started.wait(), timeout=5.0)

        # 核对 runtime_meta 透出 trigger_source="scheduled"
        async with sf() as db:
            pb_cur = await db.get(Playbook, pb.id)
            assert pb_cur is not None
            assert pb_cur.last_schedule_status == "triggered"
            meta = await batch_get_playbook_runtime_meta(db, [pb_cur])
            active_batch = meta[pb.id].active_manual_batch
            assert active_batch is not None
            assert active_batch.trigger_source == "scheduled"
            assert active_batch.total_rounds == 3
            batch_id = active_batch.id

        # 批次运行期间再次触发定时回调 -> 必须防重入并记录 skipped_running
        await scheduler_module._execute_playbook(pb.id, db_factory=sf)
        async with sf() as db:
            pb_mid = await db.get(Playbook, pb.id)
            assert pb_mid is not None
            assert pb_mid.last_schedule_status == "skipped_running"

        # 放行完成全部 3 轮
        allow_round1_finish.set()
        final_batch = await _wait_batch_terminal(sf, batch_id)
        assert final_batch.status == PlaybookManualBatchStatus.COMPLETED
        assert final_batch.trigger_source == "scheduled"
        assert final_batch.completed_rounds == 3
        assert final_batch.failed_rounds == 0

        async with sf() as db:
            runs = (
                await db.execute(
                    select(PlaybookRun)
                    .where(PlaybookRun.manual_batch_id == batch_id)
                    .order_by(PlaybookRun.id.asc())
                )
            ).scalars().all()
            assert len(runs) == 3
            assert [r.batch_round_index for r in runs] == [1, 2, 3]
            assert all(r.batch_total_rounds == 3 for r in runs)
            assert all(r.trigger_source == "scheduled" for r in runs)
            assert all(r.status == PlaybookRunStatus.COMPLETED for r in runs)
    finally:
        await executor.stop_worker()
        await engine.dispose()


# ==============================================================================
# V04 / AC04 / AC05 / AC06: 定时安全护栏矩阵
# ==============================================================================


@pytest.mark.asyncio
async def test_v04_quota_truncation_and_no_bypass_for_scheduled(monkeypatch):
    """AC04：定时 6 轮受日配额 2 截断为 quota_stopped，且定时分支强制拒绝忽略配额。"""
    maintenance_gate.reset_for_tests()
    engine, sf = await _make_db()
    executor = PlaybookExecutor()
    _patch_fast_batch_sleep(monkeypatch, executor, cap_seconds=0.02)
    try:
        user, grp, acc = await _seed_env(sf)
        pb = await _create_scheduled_pb(
            sf,
            user.id,
            grp.id,
            acc.id,
            code="pb_sched_quota",
            schedule_run_count=6,
            schedule_run_interval_seconds=5,
            quota_period="daily",
            quota_max_runs=2,
        )

        async def _ok_send(*args, **kwargs):
            return SendResult(success=True, message_id=201, execution_time_ms=1.0)

        _patch_base_runtime(monkeypatch)
        monkeypatch.setattr(pe_module, "playbook_executor", executor)
        monkeypatch.setattr(pe_module.message_engine, "send", _ok_send)

        # 即便调用方企图传 ignore_quota_check=True / ignore_rate_limit_check=True，定时分支必须强制覆写为 False
        started = await executor.start_manual_batch(
            playbook_id=pb.id,
            owner_user_id=user.id,
            db_factory=sf,
            loop_count=6,
            interval_seconds=5,
            continue_on_error=False,
            trigger_source="scheduled",
            ignore_quota_check=True,
            ignore_rate_limit_check=True,
        )
        assert started is not None
        batch, run1 = started
        assert batch.trigger_source == "scheduled"
        assert batch.ignore_quota_check is False
        assert batch.ignore_rate_limit_check is False
        assert run1.trigger_source == "scheduled"
        assert run1.ignore_quota_check is False

        final_batch = await _wait_batch_terminal(sf, batch.id)
        assert final_batch.status == PlaybookManualBatchStatus.QUOTA_STOPPED
        assert final_batch.completed_rounds == 2
        assert final_batch.executed_rounds == 2

        # 配额已满后再次以 scheduled + ignore_quota_check=True 启动，必须仍被配额拦截
        with pytest.raises(PlaybookQuotaExceededError):
            await executor.start_manual_batch(
                playbook_id=pb.id,
                owner_user_id=user.id,
                db_factory=sf,
                loop_count=6,
                interval_seconds=5,
                trigger_source="scheduled",
                ignore_quota_check=True,
            )
    finally:
        await executor.stop_worker()
        await engine.dispose()


@pytest.mark.asyncio
async def test_v04_window_and_deactivation_hard_stop(monkeypatch):
    """AC05：越出每日活跃时间窗（轮间等待前与锁内启动前）及轮间停用剧本均立即硬停。"""
    maintenance_gate.reset_for_tests()
    engine, sf = await _make_db()
    executor = PlaybookExecutor()
    _patch_fast_batch_sleep(monkeypatch, executor, cap_seconds=0.02)
    try:
        user, grp, acc = await _seed_env(sf)

        async def _ok_send(*args, **kwargs):
            return SendResult(success=True, message_id=301, execution_time_ms=1.0)

        _patch_base_runtime(monkeypatch)
        monkeypatch.setattr(pe_module.message_engine, "send", _ok_send)

        # 场景 1：第 1 轮刚结束已越窗 -> 进入等待前直接停止，不空等，写 skipped_window
        pb_win1 = await _create_scheduled_pb(
            sf,
            user.id,
            grp.id,
            acc.id,
            code="pb_win_pre_wait",
            schedule_run_count=3,
            schedule_run_interval_seconds=600,
            daily_window_start="08:00",
            daily_window_end="18:00",
        )
        window_state = {"inside": True}
        monkeypatch.setattr(
            pe_module,
            "is_within_daily_window",
            lambda _s, _e: window_state["inside"],
        )

        async def _send_then_leave_window(*args, **kwargs):
            window_state["inside"] = False
            return SendResult(success=True, message_id=302, execution_time_ms=1.0)

        monkeypatch.setattr(
            pe_module.message_engine, "send", _send_then_leave_window
        )
        started1 = await executor.start_manual_batch(
            playbook_id=pb_win1.id,
            owner_user_id=user.id,
            db_factory=sf,
            loop_count=3,
            interval_seconds=600,
            trigger_source="scheduled",
        )
        assert started1 is not None
        b1 = await _wait_batch_terminal(sf, started1[0].id)
        assert b1.status == PlaybookManualBatchStatus.CANCELLED
        assert b1.completed_rounds == 1
        assert "08:00~18:00" in (b1.stop_reason or "")
        async with sf() as db:
            pb1_after = await db.get(Playbook, pb_win1.id)
            assert pb1_after is not None
            assert pb1_after.last_schedule_status == "skipped_window"

        # 场景 2：轮间等待期间跨出窗口 -> 第 2 轮锁内启动前拦截
        pb_win2 = await _create_scheduled_pb(
            sf,
            user.id,
            grp.id,
            acc.id,
            code="pb_win_in_lock",
            schedule_run_count=3,
            schedule_run_interval_seconds=5,
            daily_window_start="08:00",
            daily_window_end="18:00",
        )
        window_state["inside"] = True
        monkeypatch.setattr(pe_module.message_engine, "send", _ok_send)

        async def _hook_leave_window(stage, _bid, _rnd):
            if stage == "after_sleep_before_lock":
                window_state["inside"] = False

        monkeypatch.setattr(executor, "_batch_sync_hook", _hook_leave_window)
        started2 = await executor.start_manual_batch(
            playbook_id=pb_win2.id,
            owner_user_id=user.id,
            db_factory=sf,
            loop_count=3,
            interval_seconds=5,
            trigger_source="scheduled",
        )
        assert started2 is not None
        b2 = await _wait_batch_terminal(sf, started2[0].id)
        assert b2.status == PlaybookManualBatchStatus.CANCELLED
        assert b2.completed_rounds == 1
        assert b2.executed_rounds == 1
        assert "08:00~18:00" in (b2.stop_reason or "")
        async with sf() as db:
            pb2_after = await db.get(Playbook, pb_win2.id)
            assert pb2_after is not None
            assert pb2_after.last_schedule_status == "skipped_window"

        # 场景 3：轮间将剧本停用 -> 第 2 轮绝不启动，批次 cancelled 并写明已停用
        pb_deact = await _create_scheduled_pb(
            sf,
            user.id,
            grp.id,
            acc.id,
            code="pb_deact",
            schedule_run_count=3,
            schedule_run_interval_seconds=5,
        )
        window_state["inside"] = True

        async def _hook_deactivate(stage, _bid, _rnd):
            if stage == "after_sleep_before_lock":
                async with sf() as db:
                    row = await db.get(Playbook, pb_deact.id)
                    assert row is not None
                    row.is_active = False
                    await db.commit()

        monkeypatch.setattr(executor, "_batch_sync_hook", _hook_deactivate)
        started3 = await executor.start_manual_batch(
            playbook_id=pb_deact.id,
            owner_user_id=user.id,
            db_factory=sf,
            loop_count=3,
            interval_seconds=5,
            trigger_source="scheduled",
        )
        assert started3 is not None
        b3 = await _wait_batch_terminal(sf, started3[0].id)
        assert b3.status == PlaybookManualBatchStatus.CANCELLED
        assert b3.executed_rounds == 1
        assert "已停用" in (b3.stop_reason or "")
    finally:
        await executor.stop_worker()
        await engine.dispose()


@pytest.mark.asyncio
async def test_v04_error_policy_human_pause_quota_exhausted_drain_cancel_and_recovery(monkeypatch):
    """AC06/AC04：普通失败关/开对比、反挂机硬停、Bot满额硬停、维护排空硬停、管理员停止与重启回收。"""
    maintenance_gate.reset_for_tests()
    engine, sf = await _make_db()
    executor = PlaybookExecutor()
    _patch_fast_batch_sleep(monkeypatch, executor, cap_seconds=0.02)
    try:
        user, grp, acc = await _seed_env(sf)
        _patch_base_runtime(monkeypatch)

        # 1) continue_on_error=False：第 1 轮普通失败即停
        pb_stop_err = await _create_scheduled_pb(
            sf,
            user.id,
            grp.id,
            acc.id,
            code="pb_err_stop",
            schedule_run_count=3,
            schedule_run_interval_seconds=5,
            schedule_continue_on_error=False,
        )

        async def _fail_send(*args, **kwargs):
            return SendResult(success=False, error="模拟发送失败")

        monkeypatch.setattr(pe_module.message_engine, "send", _fail_send)
        s_stop = await executor.start_manual_batch(
            playbook_id=pb_stop_err.id,
            owner_user_id=user.id,
            db_factory=sf,
            loop_count=3,
            interval_seconds=5,
            continue_on_error=False,
            trigger_source="scheduled",
        )
        assert s_stop is not None
        b_stop = await _wait_batch_terminal(sf, s_stop[0].id)
        assert b_stop.status == PlaybookManualBatchStatus.FAILED
        assert b_stop.executed_rounds == 1
        assert b_stop.failed_rounds == 1

        # 2) continue_on_error=True：第 1 轮普通失败后继续跑完第 2/3 轮
        pb_cont_err = await _create_scheduled_pb(
            sf,
            user.id,
            grp.id,
            acc.id,
            code="pb_err_cont",
            schedule_run_count=3,
            schedule_run_interval_seconds=5,
            schedule_continue_on_error=True,
        )
        calls = {"n": 0}

        async def _fail_once_then_ok(*args, **kwargs):
            calls["n"] += 1
            if calls["n"] == 1:
                return SendResult(success=False, error="第1轮偶发失败")
            return SendResult(success=True, message_id=400 + calls["n"], execution_time_ms=1.0)

        monkeypatch.setattr(
            pe_module.message_engine, "send", _fail_once_then_ok
        )
        s_cont = await executor.start_manual_batch(
            playbook_id=pb_cont_err.id,
            owner_user_id=user.id,
            db_factory=sf,
            loop_count=3,
            interval_seconds=5,
            continue_on_error=True,
            trigger_source="scheduled",
        )
        assert s_cont is not None
        b_cont = await _wait_batch_terminal(sf, s_cont[0].id)
        assert b_cont.status == PlaybookManualBatchStatus.COMPLETED
        assert b_cont.completed_rounds == 2
        assert b_cont.failed_rounds == 1

        # 3) 反挂机暂停：即便 continue_on_error=True 仍立即 human_paused 硬停
        pb_hv = await _create_scheduled_pb(
            sf,
            user.id,
            grp.id,
            acc.id,
            code="pb_sched_hv",
            schedule_run_count=3,
            schedule_run_interval_seconds=5,
            schedule_continue_on_error=True,
            with_wait_reply=True,
        )

        async def _reply_human_verify(*args, **kwargs):
            return InteractiveResult(
                success=False,
                status="human_verify",
                sent_message_id=501,
                bot_reply_text="请完成验证码自证",
                bot_reply_msg_id=502,
                matched_keywords=["验证码"],
            )

        monkeypatch.setattr(
            pe_module.message_engine,
            "send_and_wait_reply",
            _reply_human_verify,
        )
        s_hv = await executor.start_manual_batch(
            playbook_id=pb_hv.id,
            owner_user_id=user.id,
            db_factory=sf,
            loop_count=3,
            interval_seconds=5,
            continue_on_error=True,
            trigger_source="scheduled",
        )
        assert s_hv is not None
        b_hv = await _wait_batch_terminal(sf, s_hv[0].id)
        assert b_hv.status == PlaybookManualBatchStatus.HUMAN_PAUSED
        assert b_hv.executed_rounds == 1

        # 清除反挂机暂停标记并恢复账号启用供后续场景复用
        async with sf() as db:
            acc_row = await db.get(Account, acc.id)
            assert acc_row is not None
            acc_row.risk_paused = False
            acc_row.risk_paused_reason = None
            acc_row.is_active = True
            acc_row.status = AccountStatus.ACTIVE
            await db.commit()

        # 4) Bot 次数已满：即便 continue_on_error=True 仍立即 quota_stopped 硬停
        pb_bot_full = await _create_scheduled_pb(
            sf,
            user.id,
            grp.id,
            acc.id,
            code="pb_sched_bot_full",
            schedule_run_count=6,
            schedule_run_interval_seconds=5,
            schedule_continue_on_error=True,
            with_wait_reply=True,
            quota_exhausted_keywords=["今日次数已用完"],
        )

        async def _reply_quota_full(*args, **kwargs):
            return InteractiveResult(
                success=False,
                status="quota_exhausted",
                sent_message_id=511,
                bot_reply_text="古修秘匣今日次数已用完，请明日再来",
                bot_reply_msg_id=512,
                matched_keywords=["今日次数已用完"],
            )

        monkeypatch.setattr(
            pe_module.message_engine,
            "send_and_wait_reply",
            _reply_quota_full,
        )
        s_full = await executor.start_manual_batch(
            playbook_id=pb_bot_full.id,
            owner_user_id=user.id,
            db_factory=sf,
            loop_count=6,
            interval_seconds=5,
            continue_on_error=True,
            trigger_source="scheduled",
        )
        assert s_full is not None
        b_full = await _wait_batch_terminal(sf, s_full[0].id)
        assert b_full.status == PlaybookManualBatchStatus.QUOTA_STOPPED
        assert b_full.executed_rounds == 1

        # 5) 维护排空与管理员手动停止 + 启动 Fail-Closed 回收
        pb_drain = await _create_scheduled_pb(
            sf,
            user.id,
            grp.id,
            acc.id,
            code="pb_sched_drain",
            schedule_run_count=3,
            schedule_run_interval_seconds=300,
        )

        async def _ok_send(*args, **kwargs):
            return SendResult(success=True, message_id=601, execution_time_ms=1.0)

        monkeypatch.setattr(pe_module.message_engine, "send", _ok_send)
        # 恢复正常慢睡眠以验证排空毫秒唤醒与管理员取消
        monkeypatch.delattr(executor, "_now_mono")
        monkeypatch.delattr(executor, "_interruptible_sleep")

        s_drain = await executor.start_manual_batch(
            playbook_id=pb_drain.id,
            owner_user_id=user.id,
            db_factory=sf,
            loop_count=3,
            interval_seconds=300,
            trigger_source="scheduled",
        )
        assert s_drain is not None
        # 等批次进入 waiting_next_round
        deadline = asyncio.get_running_loop().time() + 5.0
        while asyncio.get_running_loop().time() < deadline:
            async with sf() as db:
                b_cur = await db.get(PlaybookManualBatch, s_drain[0].id)
                if b_cur and b_cur.status == PlaybookManualBatchStatus.WAITING_NEXT_ROUND:
                    break
            await asyncio.sleep(0.02)

        await maintenance_gate.begin_drain(
            drain_id="test-drain-sched",
            expected_target_sha="abc1234",
        )
        try:
            b_drain = await _wait_batch_terminal(sf, s_drain[0].id, timeout=3.0)
            assert b_drain.status == PlaybookManualBatchStatus.CANCELLED
            assert "维护排空" in (b_drain.stop_reason or "")
        finally:
            maintenance_gate.reset_for_tests()

        # 管理员取消定时批次
        s_cancel = await executor.start_manual_batch(
            playbook_id=pb_drain.id,
            owner_user_id=user.id,
            db_factory=sf,
            loop_count=3,
            interval_seconds=300,
            trigger_source="scheduled",
        )
        assert s_cancel is not None
        deadline = asyncio.get_running_loop().time() + 5.0
        while asyncio.get_running_loop().time() < deadline:
            async with sf() as db:
                b_cur = await db.get(PlaybookManualBatch, s_cancel[0].id)
                if b_cur and b_cur.status == PlaybookManualBatchStatus.WAITING_NEXT_ROUND:
                    break
            await asyncio.sleep(0.02)

        ok, msg, cancelled_batch = await executor.cancel_manual_batch(
            s_cancel[0].id, user.id, sf
        )
        assert ok is True
        assert "定时循环批次" in msg
        assert cancelled_batch is not None
        assert cancelled_batch.status == PlaybookManualBatchStatus.CANCELLED

        # 启动期 Fail-Closed 自愈回收定时批次
        async with sf() as db:
            stale = PlaybookManualBatch(
                playbook_id=pb_drain.id,
                owner_user_id=user.id,
                trigger_source="scheduled",
                total_rounds=6,
                executed_rounds=2,
                completed_rounds=2,
                current_round=2,
                interval_seconds=60,
                status=PlaybookManualBatchStatus.WAITING_NEXT_ROUND,
                execution_token="dead-worker-token",
                heartbeat_at=datetime.now(timezone.utc),
            )
            db.add(stale)
            await db.commit()
            stale_id = stale.id

        stats = await executor._recover_stale_runs_and_locks_core(
            sf, startup_recovery=True, active_batch_tokens=set()
        )
        assert stats["recovered_batches"] >= 1
        async with sf() as db:
            recovered = await db.get(PlaybookManualBatch, stale_id)
            assert recovered is not None
            assert recovered.status == PlaybookManualBatchStatus.CANCELLED
            assert "定时循环批次" in (recovered.stop_reason or "")
    finally:
        await executor.stop_worker()
        await engine.dispose()


# ==============================================================================
# V05 / AC07: 命令集 v1.0 兼容导入导出 + 古修秘匣预置模板
# ==============================================================================


@pytest.mark.asyncio
async def test_v05_command_set_v1_compat_and_guxiu_template(monkeypatch):
    """AC07：旧 JSON 省略字段新建取默认、更新保留原值；导出再导入无损；古修秘匣模板预填 6 轮/60 秒且维持 manual。"""
    engine, sf = await _make_db()
    try:
        user, grp, acc = await _seed_env(sf)

        async def _noop_sync(_pb):
            return None

        monkeypatch.setattr(PlaybookService, "sync_scheduler_job", _noop_sync)

        # 1) 旧版 v1.0 JSON（不含 schedule_run_* 字段）导入新建 -> 默认 1 / 60 / False
        legacy_bundle = CommandSetBundleV1.model_validate(
            {
                "schema_version": "1.0",
                "pack_name": "legacy-pack",
                "defaults": {"group_name": grp.name, "bot_identifier": "@bot"},
                "playbooks": [
                    {
                        "code": "pb_legacy_import",
                        "name": "旧版导入剧本",
                        "trigger_type": "cron",
                        "trigger_config": {"hour": 8, "minute": 0},
                        "roles": {
                            "A": {
                                "selector": {"mode": "explicit", "account_ids": [acc.id]},
                                "min_count": 1,
                            }
                        },
                        "steps": [
                            {
                                "id": "s1",
                                "type": "send_command",
                                "target_role": "A",
                                "command": ".签到",
                            }
                        ],
                    }
                ],
            }
        )
        async with sf() as db:
            res = await CommandSetService.import_bundle(
                db, user.id, legacy_bundle, dry_run=False
            )
            assert res.playbooks_created == 1
            pb = await PlaybookService.get_by_code(db, user.id, "pb_legacy_import")
            assert pb is not None
            assert pb.schedule_run_count == 1
            assert pb.schedule_run_interval_seconds == 60
            assert pb.schedule_continue_on_error is False

            # 手动改为 6 轮 / 120 秒 / True
            await PlaybookService.update(
                db,
                pb.id,
                user.id,
                sync_scheduler=False,
                schedule_run_count=6,
                schedule_run_interval_seconds=120,
                schedule_continue_on_error=True,
            )
            await db.commit()

        # 2) 再次导入不含新字段的旧 JSON -> 更新已有剧本必须保留 6 / 120 / True 不覆盖
        async with sf() as db:
            res2 = await CommandSetService.import_bundle(
                db, user.id, legacy_bundle, dry_run=False
            )
            assert res2.playbooks_updated == 1
            pb2 = await PlaybookService.get_by_code(db, user.id, "pb_legacy_import")
            assert pb2 is not None
            assert pb2.schedule_run_count == 6
            assert pb2.schedule_run_interval_seconds == 120
            assert pb2.schedule_continue_on_error is True

            # 3) 导出命令集包含 3 个新字段，二次导入无损还原
            exported = await CommandSetService.export_bundle(db, user.id)
            exp_pb = next(p for p in exported["playbooks"] if p["code"] == "pb_legacy_import")
            assert exp_pb["schedule_run_count"] == 6
            assert exp_pb["schedule_run_interval_seconds"] == 120
            assert exp_pb["schedule_continue_on_error"] is True

            reloaded = CommandSetBundleV1.model_validate(exported)
            reloaded.playbooks[0].schedule_run_count = 4
            reloaded.playbooks[0].schedule_run_interval_seconds = 30
            reloaded.playbooks[0].schedule_continue_on_error = False
            res3 = await CommandSetService.import_bundle(
                db, user.id, reloaded, dry_run=False, conflict_mode="overwrite"
            )
            assert res3.playbooks_updated == 1
            pb3 = await PlaybookService.get_by_code(db, user.id, "pb_legacy_import")
            assert pb3 is not None
            assert pb3.schedule_run_count == 4
            assert pb3.schedule_run_interval_seconds == 30
            assert pb3.schedule_continue_on_error is False

        # 4) 校验预置古修秘匣模板文件通过 Schema 并预填 6/60/false + manual
        tpl_path = REPO_ROOT / "docs" / "command-sets" / "fanren-xiuxian-template.v1.json"
        raw_tpl = json.loads(tpl_path.read_text(encoding="utf-8"))
        bundle_tpl = CommandSetBundleV1.model_validate(raw_tpl)
        guxiu = next(
            (p for p in bundle_tpl.playbooks if p.code == "activity_guxiu_mixia"),
            None,
        )
        assert guxiu is not None
        assert guxiu.trigger_type == "manual"
        assert guxiu.schedule_run_count == 6
        assert guxiu.schedule_run_interval_seconds == 60
        assert guxiu.schedule_continue_on_error is False
        assert guxiu.quota_period == "daily"
        assert guxiu.quota_max_runs == 6
    finally:
        await engine.dispose()


# ==============================================================================
# CR-01 & CR-02 专项回归：配额耗尽不空等/不跨零点续跑 + 调度预读到加锁竞态复核
# ==============================================================================


@pytest.mark.asyncio
async def test_cr01_quota_exhausted_no_wait_and_no_midnight_rollover(monkeypatch):
    """CR-01：定时批次本地周期配额耗尽后绝不进入 waiting_next_round，且跨 00:00 重置不会续发第 3 轮。"""
    maintenance_gate.reset_for_tests()
    engine, sf = await _make_db()
    executor = PlaybookExecutor()
    try:
        user, grp, acc = await _seed_env(sf)
        pb = await _create_scheduled_pb(
            sf,
            user.id,
            grp.id,
            acc.id,
            code="pb_cr01_midnight",
            schedule_run_count=6,
            schedule_run_interval_seconds=60,
            quota_period="daily",
            quota_max_runs=2,
        )

        # 模拟 Asia/Shanghai 2026-12-29 23:58:25（UTC 15:58:25），第 1 轮后睡 60 秒 -> 第 2 轮在 23:59:30 完成；
        # 若第 2 轮后再进入 60 秒等待，将跨过 00:00:00 重置日配额导致误发第 3 轮。
        wall_clock = {"now": datetime(2026, 12, 29, 15, 58, 25, tzinfo=timezone.utc)}
        mono_clock = {"t": 1000.0}
        wait_entries = 0
        sends = 0

        monkeypatch.setattr(executor, "_now_wall", lambda: wall_clock["now"])
        monkeypatch.setattr(executor, "_now_mono", lambda: mono_clock["t"])

        orig_cond_update = executor._conditional_update_batch

        async def _spy_cond_update(db_factory, *, batch_id, execution_token, values):
            nonlocal wait_entries
            if values.get("status") == PlaybookManualBatchStatus.WAITING_NEXT_ROUND:
                wait_entries += 1
            return await orig_cond_update(
                db_factory,
                batch_id=batch_id,
                execution_token=execution_token,
                values=values,
            )

        monkeypatch.setattr(executor, "_conditional_update_batch", _spy_cond_update)

        orig_sleep = executor._interruptible_sleep

        async def _advance_sleep(seconds, *evts):
            if maintenance_gate.drain_started_event in evts:
                woke = await orig_sleep(min(seconds, 0.01), *evts)
                if woke:
                    mono_clock["t"] += float(seconds)
                    wall_clock["now"] = wall_clock["now"] + timedelta(seconds=float(seconds))
                return woke
            return await orig_sleep(seconds, *evts)

        monkeypatch.setattr(executor, "_interruptible_sleep", _advance_sleep)

        async def _send_advance(*args, **kwargs):
            nonlocal sends
            sends += 1
            wall_clock["now"] = wall_clock["now"] + timedelta(seconds=5)
            return SendResult(success=True, message_id=700 + sends, execution_time_ms=1.0)

        _patch_base_runtime(monkeypatch)
        monkeypatch.setattr(pe_module.message_engine, "send", _send_advance)

        started = await executor.start_manual_batch(
            playbook_id=pb.id,
            owner_user_id=user.id,
            db_factory=sf,
            loop_count=6,
            interval_seconds=60,
            continue_on_error=False,
            trigger_source="scheduled",
        )
        assert started is not None
        final_batch = await _wait_batch_terminal(sf, started[0].id)

        assert final_batch.status == PlaybookManualBatchStatus.QUOTA_STOPPED
        assert final_batch.completed_rounds == 2
        assert final_batch.executed_rounds == 2
        assert final_batch.next_round_at is None
        assert "等待前周期配额已耗尽" in (final_batch.stop_reason or "")
        # 仅第 1->2 轮进入过 1 次等待；第 2 轮配额耗尽后绝不进入第 2 次等待，也不会跨零点发第 3 轮
        assert wait_entries == 1
        assert sends == 2

        async with sf() as db:
            runs = (
                await db.execute(
                    select(PlaybookRun).where(PlaybookRun.manual_batch_id == final_batch.id)
                )
            ).scalars().all()
            assert len(runs) == 2
    finally:
        await executor.stop_worker()
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr02_scheduled_lock_recheck_race_between_preread_and_lock(monkeypatch):
    """CR-02：调度预读到加锁期间发生停用、切回 manual 或越窗时，锁内复核拦截且零 Batch/Run/发送。"""
    maintenance_gate.reset_for_tests()
    engine, sf = await _make_db()
    executor = PlaybookExecutor()
    try:
        user, grp, acc = await _seed_env(sf)
        sends = 0

        async def _count_send(*args, **kwargs):
            nonlocal sends
            sends += 1
            return SendResult(success=True, message_id=800 + sends, execution_time_ms=1.0)

        _patch_base_runtime(monkeypatch)
        monkeypatch.setattr(pe_module, "playbook_executor", executor)
        monkeypatch.setattr(pe_module.message_engine, "send", _count_send)

        # 场景 1：预读后、取锁前将剧本停用 (is_active=False)
        pb1 = await _create_scheduled_pb(
            sf, user.id, grp.id, acc.id, code="pb_cr02_deact", schedule_run_count=3
        )
        lock1 = executor._get_playbook_trigger_lock(pb1.id)
        async with lock1:
            sched_task1 = asyncio.create_task(
                scheduler_module._execute_playbook(pb1.id, db_factory=sf)
            )
            await asyncio.sleep(0.05)  # 让 _execute_playbook 完成预读并阻塞在取锁处
            async with sf() as db:
                row = await db.get(Playbook, pb1.id)
                assert row is not None
                row.is_active = False
                await db.commit()
        await sched_task1

        # 场景 2：预读后、取锁前将触发方式切回 manual
        pb2 = await _create_scheduled_pb(
            sf, user.id, grp.id, acc.id, code="pb_cr02_manual", schedule_run_count=3
        )
        lock2 = executor._get_playbook_trigger_lock(pb2.id)
        async with lock2:
            sched_task2 = asyncio.create_task(
                scheduler_module._execute_playbook(pb2.id, db_factory=sf)
            )
            await asyncio.sleep(0.05)
            async with sf() as db:
                row = await db.get(Playbook, pb2.id)
                assert row is not None
                row.trigger_type = "manual"
                await db.commit()
        await sched_task2

        # 场景 3：预读时在活跃窗内，取锁前跨出活跃窗 -> 记录 skipped_window 且零建单
        pb3 = await _create_scheduled_pb(
            sf,
            user.id,
            grp.id,
            acc.id,
            code="pb_cr02_window",
            schedule_run_count=3,
            daily_window_start="08:00",
            daily_window_end="18:00",
        )
        win_flag = {"inside": True}
        monkeypatch.setattr(
            scheduler_module, "is_within_daily_window", lambda _s, _e: win_flag["inside"]
        )
        monkeypatch.setattr(
            pe_module, "is_within_daily_window", lambda _s, _e: win_flag["inside"]
        )
        lock3 = executor._get_playbook_trigger_lock(pb3.id)
        async with lock3:
            sched_task3 = asyncio.create_task(
                scheduler_module._execute_playbook(pb3.id, db_factory=sf)
            )
            await asyncio.sleep(0.05)
            win_flag["inside"] = False
        await sched_task3

        assert sends == 0
        async with sf() as db:
            all_batches = (await db.execute(select(PlaybookManualBatch))).scalars().all()
            all_runs = (await db.execute(select(PlaybookRun))).scalars().all()
            assert len(all_batches) == 0
            assert len(all_runs) == 0
            pb3_after = await db.get(Playbook, pb3.id)
            assert pb3_after is not None
            assert pb3_after.last_schedule_status == "skipped_window"
    finally:
        await executor.stop_worker()
        await engine.dispose()
