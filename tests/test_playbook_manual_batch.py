import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
import importlib
import json
from pathlib import Path
import tempfile
import os

import httpx
import pytest
from sqlalchemy import inspect, select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.security import get_current_admin_user
from app.db.base import Base, register_models
from app.db.bootstrap import _ensure_output_templates_and_manual_batches_schema
from app.db.session import get_db
from app.main import app
from app.models.account import Account, AccountStatus, AccountType
from app.models.account_exclusive_lock import AccountExclusiveLock
from app.models.admin_user import AdminUser
from app.models.group import Group
from app.models.playbook import Playbook
from app.models.playbook_manual_batch import (
    PlaybookManualBatch,
    PlaybookManualBatchStatus,
)
from app.models.playbook_run import PlaybookRun, PlaybookRunStatus
from app.services.maintenance_state import maintenance_gate
from app.services.message_engine import InteractiveResult, SendResult
from app.services.playbook_quota import batch_get_playbook_runtime_meta
from app.services.playbook_service import PlaybookService
from app.workers import scheduler as scheduler_module
from app.workers.playbook_executor import (
    PlaybookAlreadyRunningError,
    PlaybookExecutor,
)

pe_module = importlib.import_module("app.workers.playbook_executor")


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
    fd, db_path = tempfile.mkstemp(prefix="pb_batch_test_", suffix=".db")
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

    async def _fast(seconds, *evts):
        if maintenance_gate.drain_started_event in evts:
            return await orig_sleep(min(seconds, cap_seconds), *evts)
        return await orig_sleep(seconds, *evts)

    monkeypatch.setattr(executor, "_interruptible_sleep", _fast)


class _TrackingSessionFactory:
    def __init__(self, inner):
        self._inner = inner
        self.active_sessions = 0

    def __call__(self):
        factory = self

        class _Ctx:
            async def __aenter__(self):
                factory.active_sessions += 1
                self._cm = factory._inner()
                return await self._cm.__aenter__()

            async def __aexit__(self, exc_type, exc, tb):
                try:
                    return await self._cm.__aexit__(exc_type, exc, tb)
                finally:
                    factory.active_sessions -= 1

        return _Ctx()


@asynccontextmanager
async def _ok_send_lock(_aid, timeout_seconds=5.0):
    yield "rlock-tok", asyncio.Event()


async def _seed_basic_env(sf, *, username: str = "batch_admin"):
    async with sf() as db:
        user = AdminUser(username=username, password_hash="x", is_active=True)
        db.add(user)
        await db.flush()
        grp = Group(
            owner_user_id=user.id,
            name="批次测试群",
            chat_id=-1007700000 - user.id,
            is_active=True,
        )
        db.add(grp)
        await db.flush()
        acc = Account(
            owner_user_id=user.id,
            phone=f"+861370000{user.id:04d}",
            name="循环测试号",
            account_type=AccountType.USER,
            status=AccountStatus.ACTIVE,
            session_data="sess_batch",
            is_active=True,
        )
        db.add(acc)
        await db.commit()
        return user, grp, acc


async def _create_simple_pb(
    sf,
    owner_user_id: int,
    group_id: int,
    account_id: int,
    *,
    code: str = "pb_loop",
    name: str = "循环剧本",
    quota_period: str = "none",
    quota_max_runs: int | None = None,
    with_wait_reply: bool = False,
) -> Playbook:
    step: dict = {
        "id": "s1",
        "type": "send_command",
        "target_role": "A",
        "command": ".打坐",
    }
    if with_wait_reply:
        step["wait_reply"] = {
            "timeout_seconds": 5.0,
            "success_keywords": ["成功"],
            "failure_keywords": ["失败"],
        }
    async with sf() as db:
        pb = await PlaybookService.create(
            db,
            owner_user_id=owner_user_id,
            sync_scheduler=False,
            code=code,
            name=name,
            group_id=group_id,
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


def _patch_fast_send(monkeypatch, *, sent_log: list[str] | None = None):
    seq = {"n": 100}

    async def _allow_rl(_aid, _gid):
        return {"allowed": True, "reason": ""}

    async def _fake_send(account, group, text, **kwargs):
        if kwargs.get("before_send_check"):
            err = await kwargs["before_send_check"]()
            if err:
                return SendResult(success=False, error=err)
        seq["n"] += 1
        if sent_log is not None:
            sent_log.append(text)
        return SendResult(success=True, message_id=seq["n"], execution_time_ms=1.0)

    monkeypatch.setattr(pe_module.rate_limiter, "check_all", _allow_rl)
    monkeypatch.setattr(pe_module.task_executor, "account_send_lock", _ok_send_lock)
    monkeypatch.setattr(pe_module.message_engine, "send", _fake_send)


@pytest.mark.asyncio
async def test_ac12_run_now_validation_single_vs_loop_api(monkeypatch):
    """AC12：验证 loop_count=1 走原单次不建批次，非法值/布尔值 422 拒绝，合法循环返回 batch_id 与首轮 run_id。"""
    maintenance_gate.reset_for_tests()
    engine, sf = await _make_db()
    try:
        user, grp, acc = await _seed_basic_env(sf)
        pb = await _create_simple_pb(sf, user.id, grp.id, acc.id, code="pb_api_val")
        _patch_fast_send(monkeypatch)

        async def _override_db():
            async with sf() as s:
                try:
                    yield s
                    await s.commit()
                except Exception:
                    await s.rollback()
                    raise

        app.dependency_overrides[get_db] = _override_db
        app.dependency_overrides[get_current_admin_user] = lambda: user
        try:
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                # 1. 非法/布尔值均 422
                for bad_body in [
                    {"loop_count": 0},
                    {"loop_count": 51},
                    {"loop_count": True},
                    {"loop_count": "3"},
                    {"loop_count": 2, "interval_seconds": 4},
                    {"loop_count": 2, "interval_seconds": 86401},
                    {"loop_count": 2, "interval_seconds": False},
                ]:
                    r_bad = await client.post(f"/api/playbooks/{pb.id}/run-now", json=bad_body)
                    assert r_bad.status_code == 422, f"expected 422 for {bad_body}, got {r_bad.status_code}"

                # 2. loop_count=1 走原有单次，不建批次
                r_single = await client.post(
                    f"/api/playbooks/{pb.id}/run-now", json={"loop_count": 1}
                )
                assert r_single.status_code == 200
                d_single = r_single.json()["data"]
                assert "run_id" in d_single and "batch_id" not in d_single
                # 等待后台单次执行结束
                await asyncio.sleep(0.1)

                async with sf() as db:
                    batches = (await db.execute(select(PlaybookManualBatch))).scalars().all()
                    assert len(batches) == 0

                # 3. 合法 loop_count=2, interval_seconds=5 -> 创建批次并可通过列表/详情/停止路由管理
                r_loop = await client.post(
                    f"/api/playbooks/{pb.id}/run-now",
                    json={"loop_count": 2, "interval_seconds": 5},
                )
                assert r_loop.status_code == 200
                d_loop = r_loop.json()["data"]
                assert d_loop["batch_id"] > 0
                assert d_loop["run_id"] > 0
                assert d_loop["total_rounds"] == 2
                batch_id = d_loop["batch_id"]

                r_list = await client.get(f"/api/playbooks/manual-batches?playbook_id={pb.id}")
                assert r_list.status_code == 200
                assert r_list.json()["data"]["total"] == 1

                r_detail = await client.get(f"/api/playbooks/manual-batches/{batch_id}")
                assert r_detail.status_code == 200
                assert r_detail.json()["data"]["id"] == batch_id

                # 立即停止批次清理后台任务
                r_cancel = await client.post(f"/api/playbooks/manual-batches/{batch_id}/cancel")
                assert r_cancel.status_code == 200
                assert r_cancel.json()["data"]["status"] == "cancelled"
        finally:
            app.dependency_overrides.clear()
            await pe_module.playbook_executor.stop_worker()
            pe_module.playbook_executor._stopping = False
            pe_module.playbook_executor._stop_event = asyncio.Event()
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_ac13_three_rounds_end_to_end_and_zero_db_session_across_io_and_sleep(monkeypatch):
    """AC13：3 轮完整端到端执行，依次生成 1/3、2/3、3/3 关联 Run，跨 I/O 与轮间睡眠活跃 DB Session 恒为 0。"""
    maintenance_gate.reset_for_tests()
    engine, raw_sf = await _make_db()
    tracker = _TrackingSessionFactory(raw_sf)
    try:
        user, grp, acc = await _seed_basic_env(raw_sf)
        pb = await _create_simple_pb(raw_sf, user.id, grp.id, acc.id, code="pb_3rounds")
        executor = PlaybookExecutor()

        observed_sessions: list[tuple[str, int]] = []
        seq = {"n": 200}

        async def _allow_rl(_aid, _gid):
            return {"allowed": True, "reason": ""}

        async def _fake_send(account, group, text, **kwargs):
            observed_sessions.append(("send", tracker.active_sessions))
            seq["n"] += 1
            return SendResult(success=True, message_id=seq["n"], execution_time_ms=1.0)

        orig_sleep = executor._interruptible_sleep

        async def _tracked_sleep(seconds, *events):
            # 仅统计批次轮间睡眠（interval_seconds=1，携带 maintenance_gate.drain_started_event）
            if maintenance_gate.drain_started_event in events:
                observed_sessions.append(("sleep", tracker.active_sessions))
                return await orig_sleep(min(seconds, 0.05), *events)
            return await orig_sleep(seconds, *events)

        monkeypatch.setattr(pe_module.rate_limiter, "check_all", _allow_rl)
        monkeypatch.setattr(pe_module.task_executor, "account_send_lock", _ok_send_lock)
        monkeypatch.setattr(pe_module.message_engine, "send", _fake_send)
        monkeypatch.setattr(executor, "_interruptible_sleep", _tracked_sleep)

        res = await executor.start_manual_batch(
            pb.id,
            user.id,
            tracker,
            loop_count=3,
            interval_seconds=1,
            wait_completion=True,
        )
        assert res is not None
        batch, _first_run = res
        assert batch.status == PlaybookManualBatchStatus.COMPLETED
        assert batch.total_rounds == 3
        assert batch.executed_rounds == 3
        assert batch.completed_rounds == 3
        assert batch.failed_rounds == 0

        async with raw_sf() as db:
            runs = (
                await db.execute(
                    select(PlaybookRun)
                    .where(PlaybookRun.manual_batch_id == batch.id)
                    .order_by(PlaybookRun.id.asc())
                )
            ).scalars().all()
            assert len(runs) == 3
            assert [(r.batch_round_index, r.batch_total_rounds, r.status) for r in runs] == [
                (1, 3, PlaybookRunStatus.COMPLETED),
                (2, 3, PlaybookRunStatus.COMPLETED),
                (3, 3, PlaybookRunStatus.COMPLETED),
            ]
            assert len((await db.execute(select(AccountExclusiveLock))).scalars().all()) == 0

        assert any(stage == "send" for stage, _ in observed_sessions)
        assert any(stage == "sleep" for stage, _ in observed_sessions)
        assert all(cnt == 0 for _, cnt in observed_sessions), observed_sessions
        assert maintenance_gate.get_memory_counts()["playbook"] == 0
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_ac14_inter_round_lock_released_other_playbook_runs_and_same_playbook_blocked(monkeypatch):
    """AC14：轮间等待态释放独占锁与维护句柄（同账号其他剧本畅通），同剧本手动被拒（带 active_batch_id）且定时记 skipped_running。"""
    maintenance_gate.reset_for_tests()
    engine, sf = await _make_db()
    try:
        user, grp, acc = await _seed_basic_env(sf)
        pb1 = await _create_simple_pb(sf, user.id, grp.id, acc.id, code="pb_batch_main")
        pb2 = await _create_simple_pb(sf, user.id, grp.id, acc.id, code="pb_other_same_acc")
        executor = PlaybookExecutor()
        _patch_fast_send(monkeypatch)
        monkeypatch.setattr(pe_module, "playbook_executor", executor)

        started = await executor.start_manual_batch(
            pb1.id,
            user.id,
            sf,
            loop_count=2,
            interval_seconds=600,
            wait_completion=False,
        )
        assert started is not None
        batch, _ = started

        # 等待第 1 轮结束进入 waiting_next_round
        for _ in range(100):
            async with sf() as db:
                b_now = await db.get(PlaybookManualBatch, batch.id)
                if b_now and b_now.status == PlaybookManualBatchStatus.WAITING_NEXT_ROUND:
                    break
            await asyncio.sleep(0.02)
        else:
            pytest.fail("Batch did not enter waiting_next_round")

        # 1. 轮间独占锁已完全释放 & 维护门 playbook 计数为 0
        async with sf() as db:
            locks = (await db.execute(select(AccountExclusiveLock))).scalars().all()
            assert len(locks) == 0
            meta_map = await batch_get_playbook_runtime_meta(db, [pb1])
            assert meta_map[pb1.id].active_manual_batch is not None
            assert meta_map[pb1.id].active_manual_batch.id == batch.id
        assert maintenance_gate.get_memory_counts()["playbook"] == 0

        # 2. 同账号运行其他剧本畅通无阻
        other_run = await executor.trigger_run(pb2.id, user.id, sf, wait_completion=True)
        assert other_run is not None and other_run.status == PlaybookRunStatus.COMPLETED

        # 3. 同剧本手动再次触发被拒并携带 active_batch_id
        with pytest.raises(PlaybookAlreadyRunningError) as exc_info:
            await executor.trigger_run(pb1.id, user.id, sf, wait_completion=False)
        assert exc_info.value.active_batch_id == batch.id

        # 4. 同剧本定时调度触发记 skipped_running
        await scheduler_module._execute_playbook(pb1.id, db_factory=sf)
        async with sf() as db:
            pb1_fresh = await db.get(Playbook, pb1.id)
            assert pb1_fresh is not None
            assert pb1_fresh.last_schedule_status == "skipped_running"

        # 清理停止批次
        ok, _, stopped = await executor.cancel_manual_batch(batch.id, user.id, sf)
        assert ok is True and stopped is not None
        assert stopped.status == PlaybookManualBatchStatus.CANCELLED
        await executor.stop_worker()
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_ac15_cr05_five_way_concurrent_launch_and_dual_order_cancel_vs_next_round(monkeypatch):
    """AC15 / CR-05：5 路并发仅 1 路建批次；到期与续轮同步点验证“停止先赢”与“续轮先赢”及重复停止幂等/终态不覆写。"""
    maintenance_gate.reset_for_tests()
    engine, sf = await _make_db()
    try:
        user, grp, acc = await _seed_basic_env(sf)
        pb = await _create_simple_pb(sf, user.id, grp.id, acc.id, code="pb_race")
        executor = PlaybookExecutor()
        sent_log: list[str] = []
        _patch_fast_send(monkeypatch, sent_log=sent_log)

        # ---- Part 1：5 路并发 start_manual_batch -> 仅 1 路成功 ----
        async def _try_start():
            try:
                b, _r = await executor.start_manual_batch(
                    pb.id, user.id, sf, loop_count=3, interval_seconds=600, wait_completion=False
                )
                return ("ok", b.id)
            except PlaybookAlreadyRunningError as exc:
                return ("blocked", exc.active_batch_id or exc.active_run_id)

        results = await asyncio.gather(*[_try_start() for _ in range(5)])
        ok_items = [x for x in results if x[0] == "ok"]
        blocked_items = [x for x in results if x[0] == "blocked"]
        assert len(ok_items) == 1 and len(blocked_items) == 4
        b0_id = ok_items[0][1]
        await executor.cancel_manual_batch(b0_id, user.id, sf)
        if b0_id in executor._batch_tasks:
            await executor._batch_tasks[b0_id]

        # ---- Part 2：同步点顺序 A —— 停止先赢（after_sleep_before_lock 时先取消）-> 零建第 2 轮 ----
        sent_log.clear()
        _patch_fast_batch_sleep(monkeypatch, executor)
        hook_hit_a = asyncio.Event()
        hook_release_a = asyncio.Event()

        async def _hook_cancel_first(stage: str, batch_id: int, round_index: int):
            if stage == "after_sleep_before_lock" and round_index == 2:
                hook_hit_a.set()
                await hook_release_a.wait()

        monkeypatch.setattr(executor, "_batch_sync_hook", _hook_cancel_first)
        started_a = await executor.start_manual_batch(
            pb.id, user.id, sf, loop_count=2, interval_seconds=1, wait_completion=False
        )
        assert started_a is not None
        ba, _ = started_a
        await asyncio.wait_for(hook_hit_a.wait(), timeout=3.0)
        ok_ca, _, _ = await executor.cancel_manual_batch(ba.id, user.id, sf)
        assert ok_ca is True
        hook_release_a.set()
        if ba.id in executor._batch_tasks:
            await executor._batch_tasks[ba.id]

        async with sf() as db:
            ba_final = await db.get(PlaybookManualBatch, ba.id)
            assert ba_final is not None and ba_final.status == PlaybookManualBatchStatus.CANCELLED
            ba_runs = (
                await db.execute(select(PlaybookRun).where(PlaybookRun.manual_batch_id == ba.id))
            ).scalars().all()
            assert len(ba_runs) == 1  # 停止先赢：零建第 2 轮！
        assert len(sent_log) == 1

        # ---- Part 3：同步点顺序 B —— 续轮先赢（inside_lock_before_commit 期间发起取消，且取消先于第 2 轮临发闸门）----
        sent_log.clear()
        hook_hit_b = asyncio.Event()
        hook_release_b = asyncio.Event()
        round2_send_gate = asyncio.Event()

        orig_exec_run = executor._execute_run

        async def _gated_exec_run(run_id, execution_token, db_factory, cancel_event, admission_handle=None):
            # 第 2 轮启动后先等取消落库完成再继续，模拟取消先于临发闸门场景
            async with db_factory() as db:
                r = await db.get(PlaybookRun, run_id)
                is_r2 = r is not None and r.batch_round_index == 2
            if is_r2:
                await asyncio.wait_for(round2_send_gate.wait(), timeout=3.0)
            return await orig_exec_run(
                run_id, execution_token, db_factory, cancel_event, admission_handle=admission_handle
            )

        async def _hook_next_round_first(stage: str, batch_id: int, round_index: int):
            if stage == "inside_lock_before_commit" and round_index == 2:
                hook_hit_b.set()
                await hook_release_b.wait()

        monkeypatch.setattr(executor, "_batch_sync_hook", _hook_next_round_first)
        monkeypatch.setattr(executor, "_execute_run", _gated_exec_run)

        started_b = await executor.start_manual_batch(
            pb.id, user.id, sf, loop_count=2, interval_seconds=1, wait_completion=False
        )
        assert started_b is not None
        bb, _ = started_b
        await asyncio.wait_for(hook_hit_b.wait(), timeout=3.0)

        # 续轮已持锁并准备提交，此时并发发起 cancel_manual_batch（将在同一把锁上排队）
        cancel_task = asyncio.create_task(executor.cancel_manual_batch(bb.id, user.id, sf))
        await asyncio.sleep(0.03)
        # 放行续轮 commit -> 续轮释放锁 -> cancel_task 立即进锁精准命中新 Round 2 Run 置 CANCELLED！
        hook_release_b.set()
        ok_cb, _, bb_after_cancel = await cancel_task
        assert ok_cb is True and bb_after_cancel is not None
        assert bb_after_cancel.status == PlaybookManualBatchStatus.CANCELLED
        # 再放行 Round 2 执行体：由于取消先于临发闸门，Round 2 直接退出且零额外发信
        round2_send_gate.set()
        if bb.id in executor._batch_tasks:
            await executor._batch_tasks[bb.id]

        # 重复停止幂等且不覆写终态
        ok_dup, msg_dup, bb_dup = await executor.cancel_manual_batch(bb.id, user.id, sf)
        assert ok_dup is True and "终态" in msg_dup
        assert bb_dup is not None and bb_dup.status == PlaybookManualBatchStatus.CANCELLED

        async with sf() as db:
            bb_runs = (
                await db.execute(
                    select(PlaybookRun)
                    .where(PlaybookRun.manual_batch_id == bb.id)
                    .order_by(PlaybookRun.id.asc())
                )
            ).scalars().all()
            assert len(bb_runs) == 2
            assert bb_runs[0].status == PlaybookRunStatus.COMPLETED
            assert bb_runs[1].status == PlaybookRunStatus.CANCELLED
            assert len((await db.execute(select(AccountExclusiveLock))).scalars().all()) == 0
        assert len(sent_log) == 1  # 第 2 轮零额外发信！
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_ac16_error_policies_and_human_paused_hard_stop(monkeypatch):
    """AC16：continue_on_error=false 失败即停；=true 普通失败继续；=true 遇 human_paused 硬终止且不覆写终态。"""
    maintenance_gate.reset_for_tests()
    engine, sf = await _make_db()
    try:
        user, grp, acc = await _seed_basic_env(sf)
        pb = await _create_simple_pb(
            sf, user.id, grp.id, acc.id, code="pb_err_pol", with_wait_reply=True
        )
        executor = PlaybookExecutor()

        async def _allow_rl(_aid, _gid):
            return {"allowed": True, "reason": ""}

        _patch_fast_batch_sleep(monkeypatch, executor)
        monkeypatch.setattr(pe_module.rate_limiter, "check_all", _allow_rl)
        monkeypatch.setattr(pe_module.task_executor, "account_send_lock", _ok_send_lock)

        # 1. continue_on_error=False + 第 1 轮普通失败 -> 立即 failed 停
        async def _fail_once(account, group, text, **kwargs):
            return InteractiveResult(
                success=False, status="failed", sent_message_id=10, error="失败关键字命中", execution_time_ms=2.0
            )

        monkeypatch.setattr(pe_module.message_engine, "send_and_wait_reply", _fail_once)
        res1 = await executor.start_manual_batch(
            pb.id, user.id, sf, loop_count=3, interval_seconds=1, continue_on_error=False, wait_completion=True
        )
        assert res1 is not None
        b1, _ = res1
        assert b1.status == PlaybookManualBatchStatus.FAILED
        assert b1.executed_rounds == 1 and b1.failed_rounds == 1

        # 2. continue_on_error=True + 第 1 轮失败、第 2 轮成功 -> 继续并完成
        calls = {"n": 0}

        async def _fail_then_ok(account, group, text, **kwargs):
            calls["n"] += 1
            if calls["n"] == 1:
                return InteractiveResult(
                    success=False, status="failed", sent_message_id=20, error="临时失败", execution_time_ms=2.0
                )
            return InteractiveResult(
                success=True, status="success", sent_message_id=21, bot_reply_text="成功", bot_reply_msg_id=22, execution_time_ms=2.0
            )

        monkeypatch.setattr(pe_module.message_engine, "send_and_wait_reply", _fail_then_ok)
        res2 = await executor.start_manual_batch(
            pb.id, user.id, sf, loop_count=2, interval_seconds=1, continue_on_error=True, wait_completion=True
        )
        assert res2 is not None
        b2, _ = res2
        assert b2.status == PlaybookManualBatchStatus.COMPLETED
        assert b2.executed_rounds == 2 and b2.completed_rounds == 1 and b2.failed_rounds == 1

        # 3. continue_on_error=True + 第 1 轮命中 human_paused -> 无视开关硬终止且绝不启第 2 轮
        async def _human_verify(account, group, text, **kwargs):
            return InteractiveResult(
                success=False,
                status="human_verify",
                sent_message_id=30,
                bot_reply_text="请完成自证",
                bot_reply_msg_id=31,
                error="命中反挂机关键词: 自证",
                human_verify_account_id=account.id,
                execution_time_ms=2.0,
            )

        monkeypatch.setattr(pe_module.message_engine, "send_and_wait_reply", _human_verify)
        res3 = await executor.start_manual_batch(
            pb.id, user.id, sf, loop_count=3, interval_seconds=1, continue_on_error=True, wait_completion=True
        )
        assert res3 is not None
        b3, _ = res3
        assert b3.status == PlaybookManualBatchStatus.HUMAN_PAUSED
        assert b3.executed_rounds == 1

        # 尝试对 human_paused 终态批次再调用 cancel -> 幂等返回且保留 human_paused 不被覆写！
        ok_c3, _, b3_after = await executor.cancel_manual_batch(b3.id, user.id, sf)
        assert ok_c3 is True and b3_after is not None
        assert b3_after.status == PlaybookManualBatchStatus.HUMAN_PAUSED
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_ac17_cr06_drain_wakeup_abort_drain_hard_stop_recovery_and_cancel_run(monkeypatch):
    """AC17 / CR-06：睡眠期停止/排空即时唤醒、运行中 begin_drain 后 abort_drain_to_idle 撤销仍硬停、重启自愈、单轮 cancel_run 同步终结批次。"""
    maintenance_gate.reset_for_tests()
    engine, sf = await _make_db()
    try:
        user, grp, acc = await _seed_basic_env(sf)
        pb = await _create_simple_pb(sf, user.id, grp.id, acc.id, code="pb_drain_cr06")
        executor = PlaybookExecutor()
        _patch_fast_send(monkeypatch)

        # ---- 场景 1：睡眠期（interval=3600s）调用 begin_drain -> 毫秒级即时唤醒终止且零卡死 in_flight ----
        started1 = await executor.start_manual_batch(
            pb.id, user.id, sf, loop_count=3, interval_seconds=3600, wait_completion=False
        )
        assert started1 is not None
        b1, _ = started1
        for _ in range(100):
            async with sf() as db:
                cur = await db.get(PlaybookManualBatch, b1.id)
                if cur and cur.status == PlaybookManualBatchStatus.WAITING_NEXT_ROUND:
                    break
            await asyncio.sleep(0.02)

        ok_drain, _, counts = await maintenance_gate.begin_drain(
            drain_id="d-sleep-1", expected_target_sha="a" * 40
        )
        assert ok_drain is True
        assert counts["playbook"] == 0
        await asyncio.wait_for(executor._batch_tasks[b1.id], timeout=2.0)
        async with sf() as db:
            b1_fin = await db.get(PlaybookManualBatch, b1.id)
            assert b1_fin is not None and b1_fin.status == PlaybookManualBatchStatus.CANCELLED
        await maintenance_gate.abort_drain_to_idle("d-sleep-1")

        # ---- 场景 2（CR-06 核心）：第 1 轮运行中发起 begin_drain 后又 abort_drain_to_idle 撤销回 IDLE ->
        # 第 1 轮结束后批次因 generation 变化仍硬停不启第 2 轮，且之后新批次可正常启动 ----
        round1_entered = asyncio.Event()
        round1_release = asyncio.Event()

        async def _gated_r1_send(account, group, text, **kwargs):
            round1_entered.set()
            await round1_release.wait()
            return SendResult(success=True, message_id=501, execution_time_ms=1.0)

        monkeypatch.setattr(pe_module.message_engine, "send", _gated_r1_send)
        started2 = await executor.start_manual_batch(
            pb.id, user.id, sf, loop_count=3, interval_seconds=1, wait_completion=False
        )
        assert started2 is not None
        b2, _ = started2
        await asyncio.wait_for(round1_entered.wait(), timeout=3.0)

        # 运行中发起排空并立刻撤销回 IDLE
        ok_d2, _, _ = await maintenance_gate.begin_drain(
            drain_id="d-mid-run", expected_target_sha="b" * 40
        )
        assert ok_d2 is True
        ok_ab2 = await maintenance_gate.abort_drain_to_idle("d-mid-run")
        assert ok_ab2 is True
        assert maintenance_gate.is_blocking() is False

        # 放行第 1 轮完成
        round1_release.set()
        await asyncio.wait_for(executor._batch_tasks[b2.id], timeout=3.0)

        async with sf() as db:
            b2_fin = await db.get(PlaybookManualBatch, b2.id)
            assert b2_fin is not None
            assert b2_fin.status == PlaybookManualBatchStatus.CANCELLED
            assert b2_fin.executed_rounds == 1
            assert "排空" in (b2_fin.stop_reason or "")

        # 撤销排空回 IDLE 后，新发起的批次使用新 generation 正常执行完成
        _patch_fast_send(monkeypatch)
        _patch_fast_batch_sleep(monkeypatch, executor)
        started_new = await executor.start_manual_batch(
            pb.id, user.id, sf, loop_count=2, interval_seconds=1, wait_completion=True
        )
        assert started_new is not None
        assert started_new[0].status == PlaybookManualBatchStatus.COMPLETED

        # ---- 场景 3：运行中单轮 cancel_run 同步终结父批次（绝不启第 2 轮）----
        r_cancel_entered = asyncio.Event()
        r_cancel_release = asyncio.Event()

        async def _slow_send_for_cancel(account, group, text, **kwargs):
            r_cancel_entered.set()
            await asyncio.sleep(0.05)
            await r_cancel_release.wait()
            return SendResult(success=True, message_id=601, execution_time_ms=1.0)

        monkeypatch.setattr(pe_module.message_engine, "send", _slow_send_for_cancel)
        started3 = await executor.start_manual_batch(
            pb.id, user.id, sf, loop_count=3, interval_seconds=1, wait_completion=False
        )
        assert started3 is not None
        b3, r3 = started3
        await asyncio.wait_for(r_cancel_entered.wait(), timeout=3.0)
        ok_cr, _, _ = await executor.cancel_run(r3.id, user.id, sf)
        assert ok_cr is True
        r_cancel_release.set()
        await asyncio.wait_for(executor._batch_tasks[b3.id], timeout=3.0)

        async with sf() as db:
            b3_fin = await db.get(PlaybookManualBatch, b3.id)
            assert b3_fin is not None and b3_fin.status == PlaybookManualBatchStatus.CANCELLED
            assert b3_fin.executed_rounds == 1

        # ---- 场景 4：重启 Fail-Closed 自愈回收孤儿 waiting_next_round 批次 ----
        async with sf() as db:
            orphan = PlaybookManualBatch(
                playbook_id=pb.id,
                owner_user_id=user.id,
                total_rounds=5,
                executed_rounds=1,
                current_round=1,
                interval_seconds=60,
                status=PlaybookManualBatchStatus.WAITING_NEXT_ROUND,
                execution_token="dead-process-token",
                heartbeat_at=datetime.now(timezone.utc) - timedelta(seconds=10),
            )
            db.add(orphan)
            await db.commit()
            orphan_id = orphan.id

        rec_res = await PlaybookExecutor.recover_stale_runs_and_locks(sf)
        assert rec_res["recovered_batches"] == 1
        async with sf() as db:
            orphan_after = await db.get(PlaybookManualBatch, orphan_id)
            assert orphan_after is not None
            assert orphan_after.status == PlaybookManualBatchStatus.CANCELLED
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_ac19_per_round_quota_recheck_and_ignore_quota(monkeypatch):
    """AC19：每日配额 2（已用 1），不忽略启动 3 轮 -> 跑完第 1 轮后第 2 轮收口 quota_stopped；忽略配额则 3 轮全跑完。"""
    maintenance_gate.reset_for_tests()
    engine, sf = await _make_db()
    try:
        user, grp, acc = await _seed_basic_env(sf)
        pb = await _create_simple_pb(
            sf,
            user.id,
            grp.id,
            acc.id,
            code="pb_quota_loop",
            quota_period="daily",
            quota_max_runs=2,
        )
        # 预先写入 1 条今日已完成记录（已用 1/2）
        async with sf() as db:
            db.add(
                PlaybookRun(
                    playbook_id=pb.id,
                    owner_user_id=user.id,
                    snapshot_json="{}",
                    status=PlaybookRunStatus.COMPLETED,
                    created_at=datetime.now(timezone.utc),
                )
            )
            await db.commit()

        executor = PlaybookExecutor()
        _patch_fast_send(monkeypatch)
        _patch_fast_batch_sleep(monkeypatch, executor)

        # 1. 不忽略配额启动 3 轮 -> 第 1 轮跑完达 2/2，第 2 轮锁内复核耗尽自动收口 quota_stopped
        res1 = await executor.start_manual_batch(
            pb.id,
            user.id,
            sf,
            loop_count=3,
            interval_seconds=1,
            ignore_quota_check=False,
            wait_completion=True,
        )
        assert res1 is not None
        b1, _ = res1
        assert b1.status == PlaybookManualBatchStatus.QUOTA_STOPPED
        assert b1.executed_rounds == 1
        assert b1.completed_rounds == 1

        # 2. 勾选 ignore_quota_check=True 启动 3 轮 -> 全部 3 轮跑完
        res2 = await executor.start_manual_batch(
            pb.id,
            user.id,
            sf,
            loop_count=3,
            interval_seconds=1,
            ignore_quota_check=True,
            wait_completion=True,
        )
        assert res2 is not None
        b2, _ = res2
        assert b2.status == PlaybookManualBatchStatus.COMPLETED
        assert b2.executed_rounds == 3
        assert b2.completed_rounds == 3
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_bootstrap_schema_idempotent():
    """验证 _ensure_output_templates_and_manual_batches_schema 重复执行幂等且全部新列/新表就位。"""
    engine, _sf = await _make_db()
    try:
        async with engine.begin() as conn:
            await conn.run_sync(_ensure_output_templates_and_manual_batches_schema)
            await conn.run_sync(_ensure_output_templates_and_manual_batches_schema)

            def _inspect_schema(sync_conn):
                insp = inspect(sync_conn)
                tables = set(insp.get_table_names())
                assert "playbook_output_templates" in tables
                assert "playbook_manual_batches" in tables
                pb_cols = {c["name"] for c in insp.get_columns("playbooks")}
                run_cols = {c["name"] for c in insp.get_columns("playbook_runs")}
                assert "output_template_mounts_json" in pb_cols
                assert {"manual_batch_id", "batch_round_index", "batch_total_rounds"} <= run_cols

            await conn.run_sync(_inspect_schema)
    finally:
        await engine.dispose()


def test_alembic_upgrade_downgrade_upgrade_roundtrip(tmp_path: Path):
    """AC12/MIG：验证 Alembic 新迁移 upgrade head -> downgrade 上一版 -> 再 upgrade head 全链路零错误。"""
    import subprocess
    import sys
    from sqlalchemy import create_engine, text

    repo_root = Path(__file__).resolve().parents[1]
    db_file = tmp_path / "alembic_roundtrip.db"
    async_url = f"sqlite+aiosqlite:///{db_file}"
    sync_url = f"sqlite:///{db_file}"
    alembic_bin = Path(sys.executable).parent / "alembic"
    env = os.environ.copy()
    env.pop("PYTHONPATH", None)
    env["DATABASE_URL"] = async_url

    def _run(*args: str):
        return subprocess.run(
            [str(alembic_bin), *args],
            cwd=str(repo_root),
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )

    # 遵循项目 SQLite 双轨迁移模式：先 bootstrap 创建基表（含 admin_users 等历史基表），再测 Alembic 升级/降级/再升级
    init_eng = create_engine(sync_url)
    try:
        register_models()
        with init_eng.begin() as conn:
            Base.metadata.create_all(conn)
    finally:
        init_eng.dispose()

    heads_res = _run("heads")
    assert heads_res.returncode == 0, f"alembic heads failed:\n{heads_res.stdout}\n{heads_res.stderr}"
    head_ids = [
        line.split()[0].strip()
        for line in heads_res.stdout.splitlines()
        if line.strip()
    ]
    assert len(head_ids) == 1, f"Alembic 必须保持唯一 head，实际: {head_ids}"
    expected_head = head_ids[0]

    up1 = _run("upgrade", "head")
    assert up1.returncode == 0, f"upgrade 1 failed:\n{up1.stdout}\n{up1.stderr}"

    eng = create_engine(sync_url)
    try:
        with eng.connect() as conn:
            rev = conn.execute(text("SELECT version_num FROM alembic_version")).scalar()
            assert rev == expected_head
            # CR-C01：强制校验 revision <= 32 字符（满足 Alembic 1.14.0 默认 PostgreSQL VARCHAR(32)）
            assert isinstance(rev, str) and len(rev) <= 32
            insp = inspect(conn)
            assert {"playbook_output_templates", "playbook_manual_batches"}.issubset(set(insp.get_table_names()))
    finally:
        eng.dispose()

    down = _run("downgrade", "20261224_playbook_quota_schedule")
    assert down.returncode == 0, f"downgrade failed:\n{down.stdout}\n{down.stderr}"

    eng = create_engine(sync_url)
    try:
        with eng.connect() as conn:
            rev = conn.execute(text("SELECT version_num FROM alembic_version")).scalar()
            assert rev == "20261224_playbook_quota_schedule"
            insp = inspect(conn)
            assert "playbook_output_templates" not in set(insp.get_table_names())
            assert "playbook_manual_batches" not in set(insp.get_table_names())
    finally:
        eng.dispose()

    up2 = _run("upgrade", "head")
    assert up2.returncode == 0, f"upgrade 2 failed:\n{up2.stdout}\n{up2.stderr}"


@pytest.mark.asyncio
async def test_manual_batch_owner_isolation_on_list_detail_cancel(monkeypatch):
    """AC12/AC15：不同管理员之间无法查看、列出或停止他人的手动循环批次。"""
    maintenance_gate.reset_for_tests()
    engine, sf = await _make_db()
    try:
        user_a, grp_a, acc_a = await _seed_basic_env(sf, username="iso_batch_a")
        user_b, _, _ = await _seed_basic_env(sf, username="iso_batch_b")
        pb_a = await _create_simple_pb(sf, user_a.id, grp_a.id, acc_a.id, code="pb_iso_a")
        _patch_fast_send(monkeypatch)

        async def _override_db():
            async with sf() as s:
                try:
                    yield s
                    await s.commit()
                except Exception:
                    await s.rollback()
                    raise

        app.dependency_overrides[get_db] = _override_db
        try:
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                app.dependency_overrides[get_current_admin_user] = lambda: user_a
                r_start = await client.post(
                    f"/api/playbooks/{pb_a.id}/run-now",
                    json={"loop_count": 2, "interval_seconds": 60},
                )
                assert r_start.status_code == 200
                batch_id = r_start.json()["data"]["batch_id"]

                # 切换到 user_b -> 列表为空、详情失败、取消失败
                app.dependency_overrides[get_current_admin_user] = lambda: user_b
                r_list_b = await client.get("/api/playbooks/manual-batches")
                assert r_list_b.json()["data"]["total"] == 0
                r_det_b = await client.get(f"/api/playbooks/manual-batches/{batch_id}")
                assert r_det_b.json()["success"] is False
                r_can_b = await client.post(f"/api/playbooks/manual-batches/{batch_id}/cancel")
                assert r_can_b.json()["success"] is False

                # user_a 自己停止清理
                app.dependency_overrides[get_current_admin_user] = lambda: user_a
                r_can_a = await client.post(f"/api/playbooks/manual-batches/{batch_id}/cancel")
                assert r_can_a.json()["success"] is True
        finally:
            app.dependency_overrides.clear()
            await pe_module.playbook_executor.stop_worker()
            pe_module.playbook_executor._stopping = False
            pe_module.playbook_executor._stop_event = asyncio.Event()
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_manual_batch_cancel_nonexistent_returns_false():
    """AC15：取消不存在的批次返回 False 且给出明确中文说明。"""
    engine, sf = await _make_db()
    try:
        user, _, _ = await _seed_basic_env(sf, username="no_batch_u")
        executor = PlaybookExecutor()
        ok, msg, batch = await executor.cancel_manual_batch(999999, user.id, sf)
        assert ok is False and batch is None and "不存在" in msg
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_manual_batch_single_run_ignores_missing_interval(monkeypatch):
    """AC12：loop_count=1（单次执行）不要求传 interval_seconds。"""
    maintenance_gate.reset_for_tests()
    engine, sf = await _make_db()
    try:
        user, grp, acc = await _seed_basic_env(sf, username="single_ok")
        pb = await _create_simple_pb(sf, user.id, grp.id, acc.id, code="pb_single_ok")
        _patch_fast_send(monkeypatch)

        async def _override_db():
            async with sf() as s:
                try:
                    yield s
                    await s.commit()
                except Exception:
                    await s.rollback()
                    raise

        app.dependency_overrides[get_db] = _override_db
        app.dependency_overrides[get_current_admin_user] = lambda: user
        try:
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                r = await client.post(f"/api/playbooks/{pb.id}/run-now", json={"loop_count": 1})
                assert r.status_code == 200 and r.json()["success"] is True
                await asyncio.sleep(0.08)
        finally:
            app.dependency_overrides.clear()
            await pe_module.playbook_executor.stop_worker()
            pe_module.playbook_executor._stopping = False
            pe_module.playbook_executor._stop_event = asyncio.Event()
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_manual_batch_playbook_deleted_between_rounds_stops_cleanly(monkeypatch):
    """AC15/AC17：第 1 轮完成后剧本被删除，第 2 轮触发前发现剧本不存在自动收口，不误发第 2 轮。"""
    maintenance_gate.reset_for_tests()
    engine, sf = await _make_db()
    try:
        user, grp, acc = await _seed_basic_env(sf, username="del_between")
        pb = await _create_simple_pb(sf, user.id, grp.id, acc.id, code="pb_del_mid")
        executor = PlaybookExecutor()
        sent_log: list[str] = []
        _patch_fast_send(monkeypatch, sent_log=sent_log)

        _patch_fast_batch_sleep(monkeypatch, executor)

        async def _delete_before_r2(stage: str, batch_id: int, round_index: int):
            if stage == "after_sleep_before_lock" and round_index == 2:
                async with sf() as db:
                    p = await db.get(Playbook, pb.id)
                    assert p is not None
                    await db.delete(p)
                    await db.commit()

        monkeypatch.setattr(executor, "_batch_sync_hook", _delete_before_r2)
        res = await executor.start_manual_batch(
            pb.id, user.id, sf, loop_count=3, interval_seconds=1, wait_completion=True
        )
        assert res is not None
        batch, _ = res
        assert batch.status in {PlaybookManualBatchStatus.CANCELLED, PlaybookManualBatchStatus.FAILED}
        assert batch.executed_rounds == 1
        assert len(sent_log) == 1
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_manual_batch_round2_rate_limit_blocked_stops_cleanly(monkeypatch):
    """AC16/AC19：第 2 轮启动前限流容量被调紧至不满足且未忽略限流 -> 批次失败收口不卡死。"""
    maintenance_gate.reset_for_tests()
    engine, sf = await _make_db()
    try:
        user, grp, acc = await _seed_basic_env(sf, username="rl_mid")
        # 构造 2 条发信步骤，使单群限流调为 1 时明确触发容量不足
        async with sf() as db:
            pb = await PlaybookService.create(
                db, owner_user_id=user.id, sync_scheduler=False, code="pb_rl_mid", name="限流测试",
                group_id=grp.id,
                roles={"A": {"selector": {"mode": "explicit", "account_ids": [acc.id]}, "min_count": 1}},
                steps=[
                    {"id": "s1", "type": "send_command", "target_role": "A", "command": ".1"},
                    {"id": "s2", "type": "send_command", "target_role": "A", "command": ".2"},
                ],
            )
            await db.commit()
        executor = PlaybookExecutor()
        _patch_fast_send(monkeypatch)
        _patch_fast_batch_sleep(monkeypatch, executor)

        async def _tighten_rl_before_r2(stage: str, batch_id: int, round_index: int):
            if stage == "after_sleep_before_lock" and round_index == 2:
                from app.models.system_setting import SystemSetting
                from app.services.system_setting_service import SystemSettingService
                async with sf() as db:
                    await db.merge(SystemSetting(key=SystemSettingService.RATE_LIMIT_ENABLED, value="true", description="test"))
                    await db.merge(SystemSetting(key=SystemSettingService.RATE_LIMIT_GROUP, value="1", description="test"))
                    await db.commit()

        monkeypatch.setattr(executor, "_batch_sync_hook", _tighten_rl_before_r2)
        res = await executor.start_manual_batch(
            pb.id, user.id, sf, loop_count=2, interval_seconds=1,
            enforce_rate_limit_check=True, ignore_rate_limit_check=False, wait_completion=True,
        )
        assert res is not None
        batch, _ = res
        assert batch.status == PlaybookManualBatchStatus.FAILED
        assert batch.executed_rounds == 1
        assert "限流" in (batch.stop_reason or "") or "容量" in (batch.stop_reason or "")
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_manual_batch_recover_skips_live_token_and_recovers_dead_token():
    """AC17：自愈逻辑跳过本进程仍在运行的 active_batch_tokens，仅回收遗留孤儿批次。"""
    engine, sf = await _make_db()
    try:
        user, grp, acc = await _seed_basic_env(sf, username="rec_tok")
        pb = await _create_simple_pb(sf, user.id, grp.id, acc.id, code="pb_rec_tok")
        async with sf() as db:
            live_b = PlaybookManualBatch(
                playbook_id=pb.id, owner_user_id=user.id, total_rounds=3, executed_rounds=1, current_round=1,
                interval_seconds=60, status=PlaybookManualBatchStatus.WAITING_NEXT_ROUND,
                execution_token="live-tok-1", heartbeat_at=datetime.now(timezone.utc),
            )
            dead_b = PlaybookManualBatch(
                playbook_id=pb.id, owner_user_id=user.id, total_rounds=3, executed_rounds=1, current_round=1,
                interval_seconds=60, status=PlaybookManualBatchStatus.RUNNING,
                execution_token="dead-tok-2", heartbeat_at=datetime.now(timezone.utc) - timedelta(seconds=600),
            )
            db.add_all([live_b, dead_b])
            await db.commit()
            live_id, dead_id = live_b.id, dead_b.id

        executor = PlaybookExecutor()
        executor._active_batch_tokens.add("live-tok-1")
        rec = await executor.recover_stale_runs_and_locks(sf)
        assert rec["recovered_batches"] == 1
        async with sf() as db:
            assert (await db.get(PlaybookManualBatch, live_id)).status == PlaybookManualBatchStatus.WAITING_NEXT_ROUND
            assert (await db.get(PlaybookManualBatch, dead_id)).status == PlaybookManualBatchStatus.CANCELLED
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_manual_batch_serialization_includes_nested_runs_and_metadata(monkeypatch):
    """AC13/AC18：批次列表与详情输出完整包含轮次进度、关联 runs、continue_on_error 与起止时间。"""
    maintenance_gate.reset_for_tests()
    engine, sf = await _make_db()
    try:
        user, grp, acc = await _seed_basic_env(sf, username="ser_u")
        pb = await _create_simple_pb(sf, user.id, grp.id, acc.id, code="pb_ser")
        executor = PlaybookExecutor()
        _patch_fast_send(monkeypatch)
        _patch_fast_batch_sleep(monkeypatch, executor)

        res = await executor.start_manual_batch(
            pb.id, user.id, sf, loop_count=2, interval_seconds=1, continue_on_error=True, wait_completion=True
        )
        assert res is not None
        batch, _ = res
        async with sf() as db:
            from sqlalchemy.orm import selectinload
            b_db = (
                await db.execute(
                    select(PlaybookManualBatch)
                    .options(selectinload(PlaybookManualBatch.playbook))
                    .where(PlaybookManualBatch.id == batch.id)
                )
            ).scalar_one()
            runs = (
                await db.execute(
                    select(PlaybookRun).where(PlaybookRun.manual_batch_id == batch.id).order_by(PlaybookRun.id.asc())
                )
            ).scalars().all()
            detail = PlaybookService.build_manual_batch_detail_out(b_db, runs)
            assert detail.id == batch.id
            assert detail.playbook_name == pb.name
            assert detail.continue_on_error is True
            assert detail.completed_rounds == 2
            assert len(detail.runs) == 2
            assert [r.batch_round_index for r in detail.runs] == [1, 2]
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr_c02_periodic_vs_startup_recovery_and_fresh_nonlocal_protection():
    """CR-C02：常规巡检跳过新鲜非本地/提交登记窗口批次，仅回收过期未托管批次；启动期 Fail-Closed 全量回收孤儿。"""
    engine, sf = await _make_db()
    try:
        user, grp, acc = await _seed_basic_env(sf, username="crc02_u")
        pb = await _create_simple_pb(sf, user.id, grp.id, acc.id, code="pb_crc02")
        now = datetime.now(timezone.utc)
        async with sf() as db:
            # 1. 本地活跃 token + 过期心跳（不应被巡检回收）
            local_live = PlaybookManualBatch(
                playbook_id=pb.id, owner_user_id=user.id, total_rounds=3, executed_rounds=1, current_round=1,
                interval_seconds=60, status=PlaybookManualBatchStatus.WAITING_NEXT_ROUND,
                execution_token="local-tok", heartbeat_at=now - timedelta(seconds=600),
            )
            # 2. 非本地 / 提交登记窗口新鲜心跳（常规巡检绝不可误杀）
            fresh_nonlocal = PlaybookManualBatch(
                playbook_id=pb.id, owner_user_id=user.id, total_rounds=3, executed_rounds=1, current_round=1,
                interval_seconds=60, status=PlaybookManualBatchStatus.WAITING_NEXT_ROUND,
                execution_token="fresh-nonlocal-tok", heartbeat_at=now,
            )
            # 3. 真正心跳超时的未托管批次（常规巡检应回收）
            stale_unhosted = PlaybookManualBatch(
                playbook_id=pb.id, owner_user_id=user.id, total_rounds=3, executed_rounds=1, current_round=1,
                interval_seconds=60, status=PlaybookManualBatchStatus.RUNNING,
                execution_token="stale-tok", heartbeat_at=now - timedelta(seconds=600),
            )
            # 4. 已完成终态批次（无论何种回收均不可覆写）
            done_batch = PlaybookManualBatch(
                playbook_id=pb.id, owner_user_id=user.id, total_rounds=2, executed_rounds=2, completed_rounds=2,
                current_round=2, interval_seconds=60, status=PlaybookManualBatchStatus.COMPLETED,
                execution_token="done-tok", heartbeat_at=now - timedelta(seconds=600), completed_at=now,
            )
            db.add_all([local_live, fresh_nonlocal, stale_unhosted, done_batch])
            await db.commit()
            ids = (local_live.id, fresh_nonlocal.id, stale_unhosted.id, done_batch.id)

        executor = PlaybookExecutor()
        executor._active_batch_tokens.add("local-tok")

        # 1. 实例常规巡检（startup_recovery=False）：仅回收 stale_unhosted，保留 local_live 与 fresh_nonlocal
        rec1 = await executor.recover_stale_runs_and_locks(sf, lease_seconds=60, startup_recovery=False)
        assert rec1["recovered_batches"] == 1
        async with sf() as db:
            assert (await db.get(PlaybookManualBatch, ids[0])).status == PlaybookManualBatchStatus.WAITING_NEXT_ROUND
            assert (await db.get(PlaybookManualBatch, ids[1])).status == PlaybookManualBatchStatus.WAITING_NEXT_ROUND
            assert (await db.get(PlaybookManualBatch, ids[2])).status == PlaybookManualBatchStatus.CANCELLED
            assert (await db.get(PlaybookManualBatch, ids[3])).status == PlaybookManualBatchStatus.COMPLETED

        # 2. 启动期 Fail-Closed 回收（startup_recovery=True，新进程无 active_batch_tokens）：回收残留未完成批次，不动终态
        new_proc_executor = PlaybookExecutor()
        rec2 = await new_proc_executor.recover_stale_runs_and_locks(sf, lease_seconds=60, startup_recovery=True)
        assert rec2["recovered_batches"] == 2
        async with sf() as db:
            assert (await db.get(PlaybookManualBatch, ids[0])).status == PlaybookManualBatchStatus.CANCELLED
            assert (await db.get(PlaybookManualBatch, ids[1])).status == PlaybookManualBatchStatus.CANCELLED
            assert (await db.get(PlaybookManualBatch, ids[3])).status == PlaybookManualBatchStatus.COMPLETED
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr_c02_recovery_conditional_update_never_overwrites_concurrent_terminal(monkeypatch):
    """CR-C02：巡检读出过期批次与执行条件 UPDATE 之间若批次并发转入终态（如 human_paused），条件更新绝不覆写终态。"""
    engine, sf = await _make_db()
    try:
        user, grp, acc = await _seed_basic_env(sf, username="crc02_race")
        pb = await _create_simple_pb(sf, user.id, grp.id, acc.id, code="pb_crc02_race")
        old_ts = datetime.now(timezone.utc) - timedelta(seconds=600)
        async with sf() as db:
            b = PlaybookManualBatch(
                playbook_id=pb.id, owner_user_id=user.id, total_rounds=3, executed_rounds=1, current_round=1,
                interval_seconds=60, status=PlaybookManualBatchStatus.RUNNING,
                execution_token="race-tok", heartbeat_at=old_ts,
            )
            db.add(b)
            await db.commit()
            bid = b.id

        # 包装 db_factory：在巡检 SELECT 查出该批次之后、条件 UPDATE 执行之前，并发把该批次置为 HUMAN_PAUSED
        orig_sf = sf
        injected = {"done": False}

        class _RacySession:
            def __init__(self, inner):
                self._inner = inner

            def __getattr__(self, name):
                return getattr(self._inner, name)

            async def execute(self, stmt, *args, **kwargs):
                sql_str = str(stmt)
                if not injected["done"] and "UPDATE playbook_manual_batches" in sql_str:
                    injected["done"] = True
                    async with orig_sf() as other_db:
                        from sqlalchemy import update as sa_update
                        await other_db.execute(
                            sa_update(PlaybookManualBatch)
                            .where(PlaybookManualBatch.id == bid)
                            .values(
                                status=PlaybookManualBatchStatus.HUMAN_PAUSED,
                                completed_at=datetime.now(timezone.utc),
                                stop_reason="并发反挂机硬停",
                            )
                        )
                        await other_db.commit()
                return await self._inner.execute(stmt, *args, **kwargs)

        class _RacyFactory:
            def __call__(self):
                class _Ctx:
                    async def __aenter__(self):
                        self._cm = orig_sf()
                        self._s = await self._cm.__aenter__()
                        return _RacySession(self._s)

                    async def __aexit__(self, et, ev, tb):
                        return await self._cm.__aexit__(et, ev, tb)
                return _Ctx()

        executor = PlaybookExecutor()
        rec = await executor.recover_stale_runs_and_locks(_RacyFactory(), lease_seconds=60, startup_recovery=False)
        assert injected["done"] is True
        assert rec["recovered_batches"] == 0
        async with orig_sf() as db:
            b_after = await db.get(PlaybookManualBatch, bid)
            assert b_after is not None
            assert b_after.status == PlaybookManualBatchStatus.HUMAN_PAUSED
            assert b_after.stop_reason == "并发反挂机硬停"
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr_c02_active_round_heartbeat_refreshes_parent_batch(monkeypatch):
    """CR-C02：单轮运行期间 _heartbeat_run 同步刷新父 PlaybookManualBatch.heartbeat_at，避免长轮次跨租期被误回收。"""
    maintenance_gate.reset_for_tests()
    engine, sf = await _make_db()
    try:
        user, grp, acc = await _seed_basic_env(sf, username="crc02_hb")
        pb = await _create_simple_pb(sf, user.id, grp.id, acc.id, code="pb_crc02_hb")
        executor = PlaybookExecutor()

        async def _allow_rl(_aid, _gid):
            return {"allowed": True, "reason": ""}

        release_send = asyncio.Event()
        entered_send = asyncio.Event()

        async def _slow_send(account, group, text, **kwargs):
            entered_send.set()
            await release_send.wait()
            return SendResult(success=True, message_id=777, execution_time_ms=1.0)

        monkeypatch.setattr(pe_module.rate_limiter, "check_all", _allow_rl)
        monkeypatch.setattr(pe_module.task_executor, "account_send_lock", _ok_send_lock)
        monkeypatch.setattr(pe_module.message_engine, "send", _slow_send)

        async def _fast_cfg(_dbf):
            return {
                "playbook_heartbeat_interval_seconds": 0.05,
                "playbook_running_lease_seconds": 60,
                "playbook_drain_timeout_seconds": 5.0,
                "playbook_poll_interval_seconds": 1.0,
            }

        monkeypatch.setattr(executor, "_resolve_playbook_engine_config", _fast_cfg)
        started = await executor.start_manual_batch(
            pb.id, user.id, sf, loop_count=2, interval_seconds=60, wait_completion=False
        )
        assert started is not None
        batch, _ = started
        await asyncio.wait_for(entered_send.wait(), timeout=3.0)
        # 故意把批次心跳改旧，等待 0.2s 验证 _heartbeat_run 主动刷回新鲜时间戳
        stale_ts = datetime.now(timezone.utc) - timedelta(seconds=300)
        async with sf() as db:
            from sqlalchemy import update as sa_update
            await db.execute(
                sa_update(PlaybookManualBatch)
                .where(PlaybookManualBatch.id == batch.id)
                .values(heartbeat_at=stale_ts)
            )
            await db.commit()

        await asyncio.sleep(0.2)
        async with sf() as db:
            b_now = await db.get(PlaybookManualBatch, batch.id)
            assert b_now is not None and b_now.heartbeat_at is not None
            hb_utc = (
                b_now.heartbeat_at.replace(tzinfo=timezone.utc)
                if b_now.heartbeat_at.tzinfo is None
                else b_now.heartbeat_at.astimezone(timezone.utc)
            )
            assert hb_utc > stale_ts + timedelta(seconds=200)

        # 清理停止
        await executor.cancel_manual_batch(batch.id, user.id, sf)
        release_send.set()
        if batch.id in executor._batch_tasks:
            await executor._batch_tasks[batch.id]
    finally:
        await engine.dispose()
