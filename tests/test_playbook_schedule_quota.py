import asyncio
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from zoneinfo import ZoneInfo

import httpx
import pytest
from sqlalchemy import inspect, select, text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.security import get_current_admin_user
from app.db.base import Base, register_models
from app.db.bootstrap import _ensure_playbook_quota_schedule_columns
from app.db.session import get_db
from app.main import _load_active_playbooks, app
from app.models.admin_user import AdminUser
from app.models.group import Group
from app.models.playbook import Playbook
from app.models.playbook_run import PlaybookRun, PlaybookRunStatus
from app.schemas.command_set import CommandSetBundleV1
from app.services.command_set_service import CommandSetService
from app.services.playbook_quota import (
    batch_get_playbook_runtime_meta,
    compute_quota_window,
    get_playbook_quota_status,
)
from app.services.playbook_service import PlaybookService
from app.services.template_renderer import set_runtime_app_timezone
from app.workers import scheduler as scheduler_module
from app.workers.playbook_executor import (
    PlaybookAlreadyRunningError,
    PlaybookExecutor,
    PlaybookQuotaExceededError,
)


async def _make_db():
    register_models()
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    return engine, async_sessionmaker(engine, expire_on_commit=False)


async def _seed_user_and_group(sf, *, username: str = "admin", group_name: str = "测试群"):
    async with sf() as db:
        user = AdminUser(
            username=username,
            password_hash="not-a-real-hash",
            is_active=True,
        )
        db.add(user)
        await db.flush()
        group = Group(
            owner_user_id=user.id,
            chat_id=-1001000000 - user.id,
            name=group_name,
            is_active=True,
        )
        db.add(group)
        await db.commit()
        return user, group


def _make_simple_playbook(
    owner_user_id: int,
    group_id: int,
    *,
    code: str = "pb_quota_demo",
    name: str = "测试定时配额剧本",
    trigger_type: str = "interval",
    trigger_config: str = '{"seconds": 3600}',
    daily_window_start: str | None = None,
    daily_window_end: str | None = None,
    quota_period: str = "none",
    quota_max_runs: int | None = None,
    quota_reset_time: str = "00:00",
    quota_week_start_day: int = 1,
    is_active: bool = True,
) -> Playbook:
    return Playbook(
        owner_user_id=owner_user_id,
        code=code,
        name=name,
        group_id=group_id,
        trigger_type=trigger_type,
        trigger_config=trigger_config,
        daily_window_start=daily_window_start,
        daily_window_end=daily_window_end,
        quota_period=quota_period,
        quota_max_runs=quota_max_runs,
        quota_reset_time=quota_reset_time,
        quota_week_start_day=quota_week_start_day,
        is_active=is_active,
        roles_json=json.dumps(
            {
                "actor": {
                    "selector": {"mode": "by_tags", "required_tags": ["测试"], "limit": 1},
                    "min_count": 1,
                }
            }
        ),
        steps_json=json.dumps([{"id": "s1", "type": "wait", "mode": "fixed", "duration_seconds": 0}]),
        on_failure_steps_json="[]",
    )


def _make_run(
    pb: Playbook,
    *,
    status: str,
    created_at_utc: datetime,
    trigger_source: str = "manual",
    heartbeat_at_utc: datetime | None = None,
) -> PlaybookRun:
    return PlaybookRun(
        playbook_id=pb.id,
        owner_user_id=pb.owner_user_id,
        snapshot_json=json.dumps({"playbook_id": pb.id, "code": pb.code, "name": pb.name}),
        resolved_roles_json="{}",
        context_vars_json="{}",
        current_step_index=0,
        status=status,
        trigger_source=trigger_source,
        heartbeat_at=heartbeat_at_utc or created_at_utc,
        started_at=created_at_utc,
        created_at=created_at_utc,
    )


@pytest.mark.asyncio
async def test_ac01_daily_and_weekly_quota_window_and_status_counting():
    """AC01: 验证日/周配额窗口计算、仅计 completed+active、跨重置清零及自愈/取消释放配额。"""
    set_runtime_app_timezone("Asia/Shanghai")
    tz = ZoneInfo("Asia/Shanghai")

    # 1. 日配额自定义 04:00 重置窗口边界
    ws1, we1 = compute_quota_window(
        "daily", now_tz=datetime(2026, 12, 23, 3, 59, tzinfo=tz), reset_time="04:00"
    )
    assert ws1 == datetime(2026, 12, 22, 4, 0, tzinfo=tz)
    assert we1 == datetime(2026, 12, 23, 4, 0, tzinfo=tz)

    ws2, we2 = compute_quota_window(
        "daily", now_tz=datetime(2026, 12, 23, 4, 0, tzinfo=tz), reset_time="04:00"
    )
    assert ws2 == datetime(2026, 12, 23, 4, 0, tzinfo=tz)
    assert we2 == datetime(2026, 12, 24, 4, 0, tzinfo=tz)

    # 2. 周配额周一 00:00 重置窗口边界（2026-12-23 为周三）
    wws, wwe = compute_quota_window(
        "weekly", now_tz=datetime(2026, 12, 23, 12, 0, tzinfo=tz), reset_time="00:00", week_start_day=1
    )
    assert wws == datetime(2026, 12, 21, 0, 0, tzinfo=tz)
    assert wwe == datetime(2026, 12, 28, 0, 0, tzinfo=tz)

    # 3. 实库计数：仅统计当期 completed + active，failed/cancelled/human_paused 不扣
    engine, sf = await _make_db()
    try:
        user, group = await _seed_user_and_group(sf)
        async with sf() as db:
            pb_daily = _make_simple_playbook(
                user.id,
                group.id,
                code="daily_6",
                quota_period="daily",
                quota_max_runs=6,
                quota_reset_time="04:00",
            )
            pb_weekly = _make_simple_playbook(
                user.id,
                group.id,
                code="weekly_5",
                quota_period="weekly",
                quota_max_runs=5,
                quota_reset_time="00:00",
                quota_week_start_day=1,
            )
            db.add_all([pb_daily, pb_weekly])
            await db.flush()

            # 2026-12-23 10:00+08:00 == 02:00 UTC；04:00+08:00 == 2026-12-22 20:00 UTC
            now_utc = datetime(2026, 12, 23, 2, 0, tzinfo=timezone.utc)
            before_reset_utc = datetime(2026, 12, 22, 19, 59, tzinfo=timezone.utc)  # 03:59+08 上一周期
            in_period_utc = datetime(2026, 12, 22, 20, 5, tzinfo=timezone.utc)  # 04:05+08 当期

            db.add_all(
                [
                    _make_run(pb_daily, status=PlaybookRunStatus.COMPLETED, created_at_utc=before_reset_utc),
                    _make_run(pb_daily, status=PlaybookRunStatus.COMPLETED, created_at_utc=in_period_utc),
                    _make_run(pb_daily, status=PlaybookRunStatus.RUNNING, created_at_utc=in_period_utc),
                    _make_run(pb_daily, status=PlaybookRunStatus.FAILED, created_at_utc=in_period_utc),
                    _make_run(pb_daily, status=PlaybookRunStatus.CANCELLED, created_at_utc=in_period_utc),
                    _make_run(pb_daily, status=PlaybookRunStatus.HUMAN_PAUSED, created_at_utc=in_period_utc),
                    # 周配额：上周周日 23:59+08 不计入，本周周一 00:05+08 计入
                    _make_run(
                        pb_weekly,
                        status=PlaybookRunStatus.COMPLETED,
                        created_at_utc=datetime(2026, 12, 20, 15, 59, tzinfo=timezone.utc),
                    ),
                    _make_run(
                        pb_weekly,
                        status=PlaybookRunStatus.COMPLETED,
                        created_at_utc=datetime(2026, 12, 20, 16, 5, tzinfo=timezone.utc),
                    ),
                ]
            )
            await db.commit()

            qs_daily = await get_playbook_quota_status(db, pb_daily, now=now_utc)
            assert qs_daily.used_count == 2
            assert qs_daily.completed_count == 1
            assert qs_daily.active_count == 1
            assert qs_daily.remaining_count == 4
            assert qs_daily.is_exhausted is False

            # 跨过下一次 04:00 重置后自动清零
            after_next_reset_utc = datetime(2026, 12, 23, 20, 1, tzinfo=timezone.utc)  # 12-24 04:01+08
            qs_daily_next = await get_playbook_quota_status(db, pb_daily, now=after_next_reset_utc)
            assert qs_daily_next.used_count == 0
            assert qs_daily_next.remaining_count == 6

            qs_weekly = await get_playbook_quota_status(db, pb_weekly, now=now_utc)
            assert qs_weekly.used_count == 1
            assert qs_weekly.remaining_count == 4

            # 批量聚合与单条结果严格一致
            meta_map = await batch_get_playbook_runtime_meta(db, [pb_daily, pb_weekly], now=now_utc)
            assert meta_map[pb_daily.id].quota_status.used_count == 2
            assert meta_map[pb_daily.id].active_run_id is not None
            assert meta_map[pb_weekly.id].quota_status.used_count == 1

        # 4. 重启自愈将僵死 RUNNING 置 FAILED 后自动释放配额占用
        recovery = await PlaybookExecutor.recover_stale_runs_and_locks(sf, lease_seconds=60)
        assert recovery["recovered_runs"] == 1
        async with sf() as db:
            pb_daily_fresh = await db.get(Playbook, pb_daily.id)
            qs_after_recover = await get_playbook_quota_status(db, pb_daily_fresh, now=now_utc)
            assert qs_after_recover.used_count == 1
            assert qs_after_recover.active_count == 0
            assert qs_after_recover.remaining_count == 5
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_ac02_anti_reentrancy_and_concurrent_trigger_race(monkeypatch):
    """AC02: 同剧本防重入拦截 + 配额余 1 时并发 3 路 trigger_run 严格仅放行 1 个。"""
    engine, sf = await _make_db()
    try:
        user, group = await _seed_user_and_group(sf)
        async with sf() as db:
            pb = _make_simple_playbook(
                user.id,
                group.id,
                code="race_pb",
                quota_period="daily",
                quota_max_runs=1,
            )
            db.add(pb)
            await db.commit()
            pb_id = pb.id

        executor = PlaybookExecutor()
        gate = asyncio.Event()

        async def _fake_execute_run(run_id, execution_token, db_factory, cancel_event, admission_handle=None):
            try:
                await gate.wait()
            finally:
                if admission_handle is not None:
                    await admission_handle.release()

        monkeypatch.setattr(executor, "_execute_run", _fake_execute_run)

        # 并发发起 3 个触发请求
        results = await asyncio.gather(
            executor.trigger_run(pb_id, user.id, sf, trigger_source="manual"),
            executor.trigger_run(pb_id, user.id, sf, trigger_source="manual"),
            executor.trigger_run(pb_id, user.id, sf, trigger_source="scheduled"),
            return_exceptions=True,
        )

        succeeded = [r for r in results if isinstance(r, PlaybookRun)]
        blocked_running = [r for r in results if isinstance(r, PlaybookAlreadyRunningError)]
        assert len(succeeded) == 1
        assert len(blocked_running) == 2

        # 验证数据库仅创建 1 条 Run
        async with sf() as db:
            runs = list((await db.execute(select(PlaybookRun).where(PlaybookRun.playbook_id == pb_id))).scalars().all())
            assert len(runs) == 1
            run_id = runs[0].id

        # 手动取消在途运行后释放配额与防重入占用
        ok, _msg, cancelled_run = await executor.cancel_run(run_id, user.id, sf)
        assert ok is True
        assert cancelled_run is not None and cancelled_run.status == PlaybookRunStatus.CANCELLED

        gate.set()
        if executor._running_tasks:
            await asyncio.gather(*executor._running_tasks.values(), return_exceptions=True)

        # 取消后配额回到 0/1，可再次成功触发
        gate2 = asyncio.Event()
        gate2.set()
        run2 = await executor.trigger_run(pb_id, user.id, sf, trigger_source="manual")
        assert run2 is not None
        if executor._running_tasks:
            await asyncio.gather(*executor._running_tasks.values(), return_exceptions=True)
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_ac03_scheduled_strict_skip_and_manual_force_override_api(monkeypatch, tmp_path: Path):
    """AC03: 手动计次 + 定时满额严格跳过落库 + 手动普通触发拦截返回 quota_blocked + 勾选强推放行留痕。"""
    set_runtime_app_timezone("Asia/Shanghai")
    register_models()
    db_file = tmp_path / "ac03_quota.db"
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_file}")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    sf = async_sessionmaker(engine, expire_on_commit=False)
    try:
        user, group = await _seed_user_and_group(sf)
        async with sf() as db:
            pb = _make_simple_playbook(
                user.id,
                group.id,
                code="quota_api_pb",
                quota_period="daily",
                quota_max_runs=2,
            )
            db.add(pb)
            await db.commit()
            pb_id = pb.id

        from app.workers.playbook_executor import playbook_executor as global_pe

        async def _instant_complete(run_id, execution_token, db_factory, cancel_event, admission_handle=None):
            try:
                async with db_factory() as db:
                    r = await db.get(PlaybookRun, run_id)
                    if r is not None:
                        r.status = PlaybookRunStatus.COMPLETED
                        r.completed_at = datetime.now(timezone.utc)
                        await db.commit()
            finally:
                if admission_handle is not None:
                    await admission_handle.release()

        monkeypatch.setattr(global_pe, "_execute_run", _instant_complete)

        async def _override_get_db():
            async with sf() as session:
                yield session
                await session.commit()

        app.dependency_overrides[get_db] = _override_get_db
        app.dependency_overrides[get_current_admin_user] = lambda: user
        try:
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                # 1. 手动触发第 1 次（计入 1/2）
                r1 = await client.post(f"/api/playbooks/{pb_id}/run-now", json={})
                assert r1.status_code == 200
                assert r1.json()["success"] is True
                if global_pe._running_tasks:
                    await asyncio.gather(*global_pe._running_tasks.values())

                # 2. 定时调度触发第 2 次（计入 2/2）
                await scheduler_module._execute_playbook(pb_id, db_factory=sf)
                if global_pe._running_tasks:
                    await asyncio.gather(*global_pe._running_tasks.values())

                # 确认配额已满 2/2
                detail = await client.get(f"/api/playbooks/{pb_id}")
                pb_data = detail.json()["data"]
                assert pb_data["quota_status"]["used_count"] == 2
                assert pb_data["quota_status"]["is_exhausted"] is True

                # 3. 满额后定时调度严格跳过，写回 last_schedule_status='skipped_quota'
                await scheduler_module._execute_playbook(pb_id, db_factory=sf)
                detail2 = await client.get(f"/api/playbooks/{pb_id}")
                pb_data2 = detail2.json()["data"]
                assert pb_data2["last_schedule_status"] == "skipped_quota"
                assert "2/2" in (pb_data2["last_schedule_message"] or "")
                assert pb_data2["last_schedule_checked_at"] is not None

                # 4. 手动普通触发被拦截且返回 quota_blocked=True，不新建 Run
                r3 = await client.post(f"/api/playbooks/{pb_id}/run-now", json={})
                body3 = r3.json()
                assert body3["success"] is False
                assert body3["data"]["quota_blocked"] is True
                assert body3["data"]["quota_status"]["used_count"] == 2

                # 5. 携带 ignore_quota_check=True 强推放行并留痕
                r4 = await client.post(
                    f"/api/playbooks/{pb_id}/run-now",
                    json={"ignore_quota_check": True},
                )
                body4 = r4.json()
                assert body4["success"] is True
                run4_id = body4["data"]["run_id"]
                await asyncio.sleep(0.05)

                run4_res = await client.get(f"/api/playbooks/runs/{run4_id}")
                run4_data = run4_res.json()["data"]
                assert run4_data["trigger_source"] == "manual"
                assert run4_data["ignore_quota_check"] is True
        finally:
            app.dependency_overrides.clear()
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_ac04_next_run_at_expired_date_and_timezone_reload(monkeypatch):
    """AC04: 验证 next_run_at 窗口与满额跳期预测、过期 date 启动拦截与时区热重载。"""
    set_runtime_app_timezone("Asia/Shanghai")
    tz = ZoneInfo("Asia/Shanghai")
    engine, sf = await _make_db()
    try:
        user, group = await _seed_user_and_group(sf)
        async with sf() as db:
            pb_win = _make_simple_playbook(
                user.id,
                group.id,
                code="win_pb",
                trigger_type="interval",
                trigger_config='{"seconds": 7200}',
                daily_window_start="08:00",
                daily_window_end="22:00",
                quota_period="daily",
                quota_max_runs=1,
                quota_reset_time="00:00",
            )
            pb_expired = _make_simple_playbook(
                user.id,
                group.id,
                code="expired_date_pb",
                trigger_type="date",
                trigger_config='{"run_date": "2020-01-01T10:00:00+08:00"}',
            )
            pb_future_cron = _make_simple_playbook(
                user.id,
                group.id,
                code="future_cron_pb",
                trigger_type="cron",
                trigger_config='{"hour": 20, "minute": 0}',
            )
            db.add_all([pb_win, pb_expired, pb_future_cron])
            await db.commit()

            # 1. 未满额且处于窗口外（06:30+08）-> next_run_at 落入 08:00~22:00 窗口
            now_early = datetime(2026, 12, 23, 6, 30, tzinfo=tz)
            qs_open = await get_playbook_quota_status(db, pb_win, now=now_early)
            nxt_open = scheduler_module.get_playbook_next_run_at(pb_win, quota_status=qs_open, now=now_early)
            assert nxt_open is not None
            assert nxt_open.date() == datetime(2026, 12, 23).date()
            assert 8 <= nxt_open.hour < 22

            # 2. 满额后（当期 1/1）-> next_run_at 跳至明日 00:00 之后的首个 08:00~22:00 窗口时刻
            db.add(_make_run(pb_win, status=PlaybookRunStatus.COMPLETED, created_at_utc=now_early.astimezone(timezone.utc)))
            await db.commit()
            qs_full = await get_playbook_quota_status(db, pb_win, now=now_early)
            assert qs_full.is_exhausted is True
            nxt_full = scheduler_module.get_playbook_next_run_at(pb_win, quota_status=qs_full, now=now_early)
            assert nxt_full is not None
            assert nxt_full.date() == datetime(2026, 12, 24).date()
            assert 8 <= nxt_full.hour < 22

            # 3. 过期 date 剧本 next_run_at 为 None
            assert scheduler_module.get_playbook_next_run_at(pb_expired, now=now_early) is None

        # 4. 启动加载跳过过期 date 剧本并记录 expired 状态
        added_ids: list[int] = []

        async def _fake_add(pb):
            added_ids.append(pb.id)
            return True

        monkeypatch.setattr("app.main.add_playbook_job", _fake_add)
        await _load_active_playbooks(db_factory=sf)
        assert pb_expired.id not in added_ids
        assert pb_win.id in added_ids
        assert pb_future_cron.id in added_ids

        async with sf() as db:
            expired_row = await db.get(Playbook, pb_expired.id)
            assert expired_row.last_schedule_status == "expired"

        # 5. 时区更新后尽力重载活跃剧本 Job
        reloaded_ids: list[int] = []

        async def _fake_sched_add(pb):
            reloaded_ids.append(pb.id)
            return True

        monkeypatch.setattr(scheduler_module, "add_playbook_job", _fake_sched_add)
        set_runtime_app_timezone("UTC")
        reload_res = await scheduler_module.reload_all_active_playbook_jobs(db_factory=sf)
        assert reload_res["reloaded"] == 2
        assert reload_res["skipped_expired"] == 1
        assert pb_expired.id not in reloaded_ids
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_ac05_command_set_v1_compat_roundtrip_and_template():
    """AC05: 历史 v1.0 无配额 JSON 兼容导入、含配额导出回导无损、预置模板配额校验。"""
    engine, sf = await _make_db()
    try:
        user, group = await _seed_user_and_group(sf, group_name="修仙主群")

        # 1. 老版无配额字段 JSON 导入
        legacy_bundle = CommandSetBundleV1.model_validate(
            {
                "schema_version": "1.0",
                "pack_name": "legacy-pack",
                "defaults": {"group_name": "修仙主群"},
                "tasks": [],
                "playbooks": [
                    {
                        "code": "legacy_pb",
                        "name": "旧版无配额剧本",
                        "trigger_type": "manual",
                        "roles": {"r1": {"selector": {"mode": "by_tags", "required_tags": ["A"], "limit": 1}, "min_count": 1}},
                        "steps": [{"id": "w1", "type": "wait", "mode": "fixed", "duration_seconds": 1}],
                    }
                ],
            }
        )
        async with sf() as db:
            res = await CommandSetService.import_bundle(db, user.id, legacy_bundle, dry_run=False)
            assert res.playbooks_created == 1
            pb = await PlaybookService.get_by_code(db, user.id, "legacy_pb")
            assert pb is not None
            assert pb.quota_period == "none"
            assert pb.quota_max_runs is None

        # 2. 预置模板 JSON 校验与导入（验证古修秘匣日配额 6、出海猎妖周配额 5 且均为 manual）
        tpl_path = Path("docs/command-sets/fanren-xiuxian-template.v1.json")
        tpl_raw = json.loads(tpl_path.read_text(encoding="utf-8"))
        tpl_bundle = CommandSetBundleV1.model_validate(tpl_raw)
        by_code = {p.code: p for p in tpl_bundle.playbooks}
        assert by_code["activity_guxiu_mixia"].trigger_type == "manual"
        assert by_code["activity_guxiu_mixia"].quota_period == "daily"
        assert by_code["activity_guxiu_mixia"].quota_max_runs == 6
        assert by_code["activity_chuhai_lieyao"].trigger_type == "manual"
        assert by_code["activity_chuhai_lieyao"].quota_period == "weekly"
        assert by_code["activity_chuhai_lieyao"].quota_max_runs == 5
        assert by_code["activity_chuhai_lieyao"].quota_week_start_day == 1

        async with sf() as db:
            db.add(
                Group(
                    owner_user_id=user.id,
                    name="修仙",
                    chat_id="-100999002",
                    is_active=True,
                )
            )
            await db.commit()

        async with sf() as db:
            await CommandSetService.import_bundle(db, user.id, tpl_bundle, dry_run=False)
            exported = await CommandSetService.export_bundle(db, user.id, pack_name="roundtrip")
            exp_bundle = CommandSetBundleV1.model_validate(exported)
            exp_by_code = {p.code: p for p in exp_bundle.playbooks}
            assert exp_by_code["activity_guxiu_mixia"].quota_period == "daily"
            assert exp_by_code["activity_guxiu_mixia"].quota_max_runs == 6
            assert exp_by_code["activity_chuhai_lieyao"].quota_period == "weekly"
            assert exp_by_code["activity_chuhai_lieyao"].quota_max_runs == 5

            dry_res = await CommandSetService.import_bundle(db, user.id, exp_bundle, dry_run=True)
            assert dry_res.playbooks_updated == len(exp_bundle.playbooks)
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_ac08_and_ac09_stats_permissions_validation_and_bootstrap_idempotency():
    """AC08 & AC09: /api/playbooks/stats 聚合与隔离、401/跨用户零写入、非法配额表单校验、bootstrap 重复执行幂等。"""
    set_runtime_app_timezone("Asia/Shanghai")
    engine, sf = await _make_db()
    try:
        u1, g1 = await _seed_user_and_group(sf, username="admin", group_name="群1")
        u2, g2 = await _seed_user_and_group(sf, username="operator2", group_name="群2")

        async with sf() as db:
            pb1 = _make_simple_playbook(
                u1.id,
                g1.id,
                code="u1_sched",
                trigger_type="interval",
                trigger_config='{"seconds": 3600}',
                quota_period="daily",
                quota_max_runs=1,
            )
            pb2 = _make_simple_playbook(
                u2.id,
                g2.id,
                code="u2_only",
                trigger_type="manual",
                quota_period="none",
            )
            db.add_all([pb1, pb2])
            await db.flush()
            now_utc = datetime.now(timezone.utc)
            db.add(_make_run(pb1, status=PlaybookRunStatus.COMPLETED, created_at_utc=now_utc))
            db.add(_make_run(pb1, status=PlaybookRunStatus.FAILED, created_at_utc=now_utc))
            await db.commit()
            pb1_id, pb2_id = pb1.id, pb2.id

        async def _override_get_db():
            async with sf() as session:
                yield session
                await session.commit()

        # 1. 未登录请求返回 401
        app.dependency_overrides[get_db] = _override_get_db
        try:
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                unauth = await client.get("/api/playbooks/stats")
                assert unauth.status_code == 401
                unauth_run = await client.post(f"/api/playbooks/{pb1_id}/run-now", json={})
                assert unauth_run.status_code == 401

            # 2. u1 查询 stats 准确统计且不串 u2 数据
            app.dependency_overrides[get_current_admin_user] = lambda: u1
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                st_res = await client.get("/api/playbooks/stats")
                assert st_res.status_code == 200
                st = st_res.json()["data"]
                assert st["total_playbooks"] == 1
                assert st["active_scheduled_playbooks"] == 1
                assert st["quota_enabled_playbooks"] == 1
                assert st["quota_exhausted_playbooks"] == 1
                assert st["today_completed_runs"] == 1
                assert st["today_failed_runs"] == 1
                assert len(st["recent_runs"]) == 2

                # 表单边界校验：启用 daily 但缺 quota_max_runs / 0 / 负数 / 非法 reset_time / 非法周起始日
                bad_payloads = [
                    {"quota_period": "daily", "quota_max_runs": None},
                    {"quota_period": "daily", "quota_max_runs": 0},
                    {"quota_period": "weekly", "quota_max_runs": -3},
                    {"quota_period": "daily", "quota_max_runs": 2, "quota_reset_time": "25:00"},
                    {"quota_period": "weekly", "quota_max_runs": 2, "quota_week_start_day": 8},
                    {"quota_period": "daily", "quota_max_runs": True},
                ]
                for idx, bad in enumerate(bad_payloads):
                    resp = await client.post(
                        "/api/playbooks",
                        json={
                            "code": f"bad_pb_{idx}",
                            "name": "非法配额",
                            "group_id": g1.id,
                            "trigger_type": "manual",
                            "roles": {},
                            "steps": [],
                            **bad,
                        },
                    )
                    assert resp.status_code == 422 or resp.json().get("success") is False

                # 跨用户隔离：u1 访问/修改/触发 u2 剧本返回不存在且零写入
                cross_get = await client.get(f"/api/playbooks/{pb2_id}")
                assert cross_get.json()["success"] is False
                cross_put = await client.put(f"/api/playbooks/{pb2_id}", json={"name": "hacked"})
                assert cross_put.json()["success"] is False
                cross_run = await client.post(f"/api/playbooks/{pb2_id}/run-now", json={})
                assert cross_run.json()["success"] is False

            async with sf() as db:
                pb2_after = await db.get(Playbook, pb2_id)
                assert pb2_after.name == "测试定时配额剧本"
        finally:
            app.dependency_overrides.clear()

        # 3. bootstrap 补列与索引重复执行幂等验证（模拟旧库缺列场景）
        legacy_engine = create_async_engine("sqlite+aiosqlite:///:memory:")
        try:
            async with legacy_engine.begin() as conn:
                await conn.execute(
                    text(
                        "CREATE TABLE playbooks (id INTEGER PRIMARY KEY, owner_user_id INTEGER, code VARCHAR(100), name VARCHAR(200))"
                    )
                )
                await conn.execute(
                    text(
                        "CREATE TABLE playbook_runs (id INTEGER PRIMARY KEY, playbook_id INTEGER, status VARCHAR(30), created_at TIMESTAMP)"
                    )
                )
                # 连续执行两次确保严格幂等
                await conn.run_sync(_ensure_playbook_quota_schedule_columns)
                await conn.run_sync(_ensure_playbook_quota_schedule_columns)

                def _check_schema(sync_conn):
                    insp = inspect(sync_conn)
                    pb_cols = {c["name"] for c in insp.get_columns("playbooks")}
                    run_cols = {c["name"] for c in insp.get_columns("playbook_runs")}
                    run_idxs = {idx["name"] for idx in insp.get_indexes("playbook_runs")}
                    return pb_cols, run_cols, run_idxs

                pb_cols, run_cols, run_idxs = await conn.run_sync(_check_schema)
                assert {
                    "quota_period",
                    "quota_max_runs",
                    "quota_reset_time",
                    "quota_week_start_day",
                    "last_schedule_status",
                    "last_schedule_message",
                    "last_schedule_checked_at",
                }.issubset(pb_cols)
                assert {"trigger_source", "ignore_quota_check"}.issubset(run_cols)
                assert "ix_playbook_runs_pb_status_created" in run_idxs
        finally:
            await legacy_engine.dispose()
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr01_strict_playbook_trigger_validation_and_corrupt_row_skip(monkeypatch):
    """CR-01: 拒绝缺 run_date、空 cron {} 与非法 interval；保留合法高级 cron；已有坏记录启动/注册跳过并落库 invalid_config。"""
    set_runtime_app_timezone("Asia/Shanghai")
    engine, sf = await _make_db()
    try:
        user, group = await _seed_user_and_group(sf, group_name="校验群")

        async def _override_get_db():
            async with sf() as session:
                yield session
                await session.commit()

        app.dependency_overrides[get_db] = _override_get_db
        app.dependency_overrides[get_current_admin_user] = lambda: user
        try:
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                # 1. 空列表也必须返回真实系统时区（CR-04）
                empty_list = await client.get("/api/playbooks")
                assert empty_list.status_code == 200
                assert empty_list.json()["data"]["items"] == []
                assert empty_list.json()["data"]["app_timezone"] == "Asia/Shanghai"

                # 2. 保存接口拒绝空 date / 空 cron / 未知 cron 键 / 非法 interval
                invalid_triggers = [
                    ("date", "{}"),
                    ("date", {"run_date": ""}),
                    ("date", {"run_date": "not-a-date"}),
                    ("cron", "{}"),
                    ("cron", {"hour": ""}),
                    ("cron", {"hours": 20}),
                    ("interval", "{}"),
                    ("interval", {"seconds": 0}),
                    ("interval", {"seconds": -10}),
                ]
                for idx, (ttype, tcfg) in enumerate(invalid_triggers):
                    resp = await client.post(
                        "/api/playbooks",
                        json={
                            "code": f"invalid_trig_{idx}",
                            "name": f"非法触发_{idx}",
                            "group_id": group.id,
                            "trigger_type": ttype,
                            "trigger_config": tcfg,
                            "roles": {},
                            "steps": [],
                        },
                    )
                    assert resp.status_code == 422 or resp.json().get("success") is False, (
                        f"Expected rejection for {ttype}={tcfg}, got {resp.status_code} {resp.text}"
                    )

                # 3. 合法高级 Cron（含 */2、mon-fri、month）正常保存放行
                adv_resp = await client.post(
                    "/api/playbooks",
                    json={
                        "code": "adv_cron_ok",
                        "name": "合法高级Cron",
                        "group_id": group.id,
                        "trigger_type": "cron",
                        "trigger_config": {
                            "month": "1-12",
                            "day_of_week": "mon-fri",
                            "hour": "*/2",
                            "minute": 15,
                        },
                        "roles": {},
                        "steps": [],
                    },
                )
                assert adv_resp.status_code == 200
                assert adv_resp.json()["success"] is True

                # 4. 命令集导入同样拒绝空 date 与空 cron
                for bad_type, bad_cfg in [("date", {}), ("cron", {})]:
                    bad_bundle = CommandSetBundleV1.model_validate(
                        {
                            "schema_version": "1.0",
                            "pack_name": "bad-trig-pack",
                            "defaults": {"group_name": "校验群"},
                            "tasks": [],
                            "playbooks": [
                                {
                                    "code": f"imp_bad_{bad_type}",
                                    "name": "导入坏触发",
                                    "trigger_type": bad_type,
                                    "trigger_config": bad_cfg,
                                    "roles": {},
                                    "steps": [],
                                }
                            ],
                        }
                    )
                    async with sf() as db:
                        with pytest.raises(ValueError):
                            await CommandSetService.import_bundle(db, user.id, bad_bundle, dry_run=True)
        finally:
            app.dependency_overrides.clear()

        # 5. 模拟数据库中已有坏记录（date + {} 与 cron + {}）-> 启动加载与 add_playbook_job 均跳过且标记 invalid_config
        async with sf() as db:
            bad_date_pb = _make_simple_playbook(
                user.id,
                group.id,
                code="legacy_bad_date",
                trigger_type="date",
                trigger_config="{}",
            )
            bad_cron_pb = _make_simple_playbook(
                user.id,
                group.id,
                code="legacy_bad_cron",
                trigger_type="cron",
                trigger_config="{}",
            )
            db.add_all([bad_date_pb, bad_cron_pb])
            await db.commit()
            bad_date_id, bad_cron_id = bad_date_pb.id, bad_cron_pb.id

        # 直接调用 add_playbook_job 必须返回 False 且不注册 Job
        assert await scheduler_module.add_playbook_job(bad_date_pb) is False
        assert await scheduler_module.add_playbook_job(bad_cron_pb) is False
        assert scheduler_module.get_playbook_next_run_at(bad_date_pb) is None
        assert scheduler_module.get_playbook_next_run_at(bad_cron_pb) is None

        # 启动加载跳过坏记录并落库 invalid_config 观测原因，仅注册合法的 adv_cron_ok
        loaded_ids: list[int] = []

        async def _capture_add(pb):
            loaded_ids.append(pb.id)
            return True

        monkeypatch.setattr("app.main.add_playbook_job", _capture_add)
        await _load_active_playbooks(db_factory=sf)
        assert bad_date_id not in loaded_ids
        assert bad_cron_id not in loaded_ids
        assert len(loaded_ids) == 1

        async with sf() as db:
            d_row = await db.get(Playbook, bad_date_id)
            c_row = await db.get(Playbook, bad_cron_id)
            assert d_row.last_schedule_status == "invalid_config"
            assert c_row.last_schedule_status == "invalid_config"
            assert "run_date" in (d_row.last_schedule_message or "")
            assert "Cron" in (c_row.last_schedule_message or "")
    finally:
        scheduler_module.scheduler.remove_all_jobs()
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr02_exhausted_date_playbook_next_run_at_boundaries():
    """CR-02: 满额一次性 date 剧本严格过滤早于 next_reset_at 的候选，覆盖重置前/等于/后与活跃窗口。"""
    set_runtime_app_timezone("Asia/Shanghai")
    tz = ZoneInfo("Asia/Shanghai")
    engine, sf = await _make_db()
    try:
        user, group = await _seed_user_and_group(sf)
        # 当前时刻：2026-12-23 12:00+08；日配额 1/1 已满，下次重置：2026-12-24 00:00+08
        now_tz = datetime(2026, 12, 23, 12, 0, tzinfo=tz)
        now_utc = now_tz.astimezone(timezone.utc)

        async with sf() as db:
            cases = [
                # (code, run_date_iso, win_start, win_end, expected_iso_or_none)
                # 1. 重置前（今日 20:00 < 明日 00:00）-> 满额无法跑，必须返回 None！
                ("before_reset", "2026-12-23T20:00:00+08:00", None, None, None),
                # 2. 恰好等于重置时刻（明日 00:00 == next_reset_at），无窗口 -> 可跑
                ("at_reset_no_win", "2026-12-24T00:00:00+08:00", None, None, "2026-12-24T00:00:00+08:00"),
                # 3. 等于重置时刻（明日 00:00），但窗口为 08:00~22:00 -> 窗口外返回 None
                ("at_reset_out_win", "2026-12-24T00:00:00+08:00", "08:00", "22:00", None),
                # 4. 重置后（明日 10:00），且在 08:00~22:00 窗口内 -> 返回明日 10:00
                ("after_reset_in_win", "2026-12-24T10:00:00+08:00", "08:00", "22:00", "2026-12-24T10:00:00+08:00"),
                # 5. 重置后（明日 23:00），但在 08:00~22:00 窗口外 -> 返回 None
                ("after_reset_out_win", "2026-12-24T23:00:00+08:00", "08:00", "22:00", None),
            ]
            for code, run_iso, ws, we, expected_iso in cases:
                pb = _make_simple_playbook(
                    user.id,
                    group.id,
                    code=code,
                    trigger_type="date",
                    trigger_config=json.dumps({"run_date": run_iso}),
                    daily_window_start=ws,
                    daily_window_end=we,
                    quota_period="daily",
                    quota_max_runs=1,
                    quota_reset_time="00:00",
                )
                db.add(pb)
                await db.flush()
                db.add(_make_run(pb, status=PlaybookRunStatus.COMPLETED, created_at_utc=now_utc))
                await db.commit()

                qs = await get_playbook_quota_status(db, pb, now=now_utc)
                assert qs.is_exhausted is True
                nxt = scheduler_module.get_playbook_next_run_at(pb, quota_status=qs, now=now_utc)
                if expected_iso is None:
                    assert nxt is None, f"Case {code}: expected None, got {nxt}"
                else:
                    assert nxt == datetime.fromisoformat(expected_iso), f"Case {code}: got {nxt}"
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr05_scheduled_reentrancy_settings_tz_reload_and_nondefault_roundtrip(monkeypatch, tmp_path: Path):
    """CR-05: 补齐定时重入 skipped_running、HTTP 设置更新时区触发重载与跨时区边界、非默认重置/周起始实际回导无损。"""
    set_runtime_app_timezone("Asia/Shanghai")
    register_models()
    db_file = tmp_path / "cr05_evidence.db"
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_file}")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    sf = async_sessionmaker(engine, expire_on_commit=False)
    try:
        user, group = await _seed_user_and_group(sf, group_name="证据群")

        # 1. 定时调度遇到同剧本在途运行 -> 严格拦截且落库 last_schedule_status='skipped_running'
        async with sf() as db:
            pb_run = _make_simple_playbook(
                user.id,
                group.id,
                code="sched_running_pb",
                trigger_type="interval",
                trigger_config='{"seconds": 3600}',
                quota_period="daily",
                quota_max_runs=5,
            )
            db.add(pb_run)
            await db.flush()
            active_run = _make_run(
                pb_run,
                status=PlaybookRunStatus.RUNNING,
                created_at_utc=datetime.now(timezone.utc),
            )
            db.add(active_run)
            await db.commit()
            pb_run_id = pb_run.id

        await scheduler_module._execute_playbook(pb_run_id, db_factory=sf)
        async with sf() as db:
            pb_after = await db.get(Playbook, pb_run_id)
            assert pb_after.last_schedule_status == "skipped_running"
            assert f"#{active_run.id}" in (pb_after.last_schedule_message or "")
            runs = list((await db.execute(select(PlaybookRun).where(PlaybookRun.playbook_id == pb_run_id))).scalars().all())
            assert len(runs) == 1

        # 2. HTTP PUT /api/system-settings/app-general：改名不触发重载，改时区触发重载 + 跨时区边界验证
        reload_calls: list[str] = []

        async def _spy_reload(db_factory=None):
            reload_calls.append(str(getattr(scheduler_module.get_app_timezone(), "key", "")))
            return {"total": 1, "reloaded": 1, "skipped_expired": 0, "skipped_invalid": 0, "failed": 0}

        monkeypatch.setattr(scheduler_module, "reload_all_active_playbook_jobs", _spy_reload)

        async def _override_get_db():
            async with sf() as session:
                yield session
                await session.commit()

        app.dependency_overrides[get_db] = _override_get_db
        app.dependency_overrides[get_current_admin_user] = lambda: user
        try:
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                # 仅修改应用名（时区不变）-> 不应触发重载
                r_same_tz = await client.put(
                    "/api/system-settings/app-general",
                    json={
                        "app_name": "测试改名不重载",
                        "app_timezone": "Asia/Shanghai",
                        "telegram_api_id": 0,
                        "clear_telegram_api_hash": False,
                        "restore_telegram_api_hash_from_env": False,
                    },
                )
                assert r_same_tz.status_code == 200
                assert reload_calls == []

                # 修改时区 Asia/Shanghai -> UTC -> 触发热重载且生效跨时区边界
                r_new_tz = await client.put(
                    "/api/system-settings/app-general",
                    json={
                        "app_name": "测试改名不重载",
                        "app_timezone": "UTC",
                        "telegram_api_id": 0,
                        "clear_telegram_api_hash": False,
                        "restore_telegram_api_hash_from_env": False,
                    },
                )
                assert r_new_tz.status_code == 200
                assert reload_calls == ["UTC"]
                assert "重载" in r_new_tz.json()["message"]

                # 列表接口立即返回新时区 UTC
                list_res = await client.get("/api/playbooks")
                assert list_res.json()["data"]["app_timezone"] == "UTC"

                # 同一真实时刻 2026-12-23 18:00 UTC（上海为 12-24 02:00，上海零点对应 12-23 16:00 UTC）：
                # 一条 2026-12-23 15:00 UTC（上海 12-23 23:00）的运行在 UTC 当期计数=1，而在 Asia/Shanghai（已过 16:00 UTC 零点）计数=0
                same_instant_utc = datetime(2026, 12, 23, 18, 0, tzinfo=timezone.utc)
                run_at_15_utc = datetime(2026, 12, 23, 15, 0, tzinfo=timezone.utc)
                async with sf() as db:
                    pb_tz = _make_simple_playbook(
                        user.id,
                        group.id,
                        code="cross_tz_pb",
                        quota_period="daily",
                        quota_max_runs=3,
                        quota_reset_time="00:00",
                    )
                    db.add(pb_tz)
                    await db.flush()
                    db.add(_make_run(pb_tz, status=PlaybookRunStatus.COMPLETED, created_at_utc=run_at_15_utc))
                    await db.commit()

                    qs_utc = await get_playbook_quota_status(db, pb_tz, now=same_instant_utc)
                    assert qs_utc.timezone == "UTC"
                    assert qs_utc.used_count == 1

                    set_runtime_app_timezone("Asia/Shanghai")
                    qs_sh = await get_playbook_quota_status(db, pb_tz, now=same_instant_utc)
                    assert qs_sh.timezone == "Asia/Shanghai"
                    assert qs_sh.used_count == 0
        finally:
            app.dependency_overrides.clear()

        # 3. 导出并实际回导（dry_run=False）含非默认重置时间 04:30 与周起始周五(5)的剧本，验证删后重建无损
        async with sf() as db:
            pb_custom = _make_simple_playbook(
                user.id,
                group.id,
                code="custom_reset_weekly",
                name="自定义重置周配额",
                trigger_type="cron",
                trigger_config='{"day_of_week": "fri,sat", "hour": 21, "minute": 30}',
                quota_period="weekly",
                quota_max_runs=4,
                quota_reset_time="04:30",
                quota_week_start_day=5,
            )
            db.add(pb_custom)
            await db.commit()

            exported = await CommandSetService.export_bundle(db, user.id, pack_name="custom-rt")
            # 删掉原记录再执行真实 dry_run=False 回导，确认完整落库还原
            await db.delete(pb_custom)
            await db.commit()

            bundle = CommandSetBundleV1.model_validate(exported)
            apply_res = await CommandSetService.import_bundle(db, user.id, bundle, dry_run=False)
            assert apply_res.playbooks_created >= 1

            restored = await PlaybookService.get_by_code(db, user.id, "custom_reset_weekly")
            assert restored is not None
            assert restored.quota_period == "weekly"
            assert restored.quota_max_runs == 4
            assert restored.quota_reset_time == "04:30"
            assert restored.quota_week_start_day == 5
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr06_blank_cron_field_rejected_and_active_job_stays_consistent(monkeypatch, tmp_path: Path):
    """CR-06: 空白 Cron 字符串在创建/更新/dry-run与真实导入提交前均被拒绝且不写库；合法更新/导入后库与真实 APScheduler Job 一致。"""
    from apscheduler.schedulers.asyncio import AsyncIOScheduler

    set_runtime_app_timezone("Asia/Shanghai")
    local_scheduler = AsyncIOScheduler(timezone=ZoneInfo("Asia/Shanghai"))
    local_scheduler.start()
    monkeypatch.setattr(scheduler_module, "scheduler", local_scheduler)

    register_models()
    db_file = tmp_path / "cr06_cron_sync.db"
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_file}")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    sf = async_sessionmaker(engine, expire_on_commit=False)
    try:
        user, group = await _seed_user_and_group(sf, group_name="CR06群")

        async def _override_get_db():
            async with sf() as session:
                yield session
                await session.commit()

        app.dependency_overrides[get_db] = _override_get_db
        app.dependency_overrides[get_current_admin_user] = lambda: user
        try:
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                # 1. 创建接口提交空白 Cron 字段或空白 interval start_date -> 提交前拒绝且零写入
                for idx, (ttype, tcfg) in enumerate(
                    [
                        ("cron", {"hour": 20, "minute": ""}),
                        ("cron", {"hour": "20", "minute": "   "}),
                        ("interval", {"seconds": 3600, "start_date": "  "}),
                    ]
                ):
                    bad_create = await client.post(
                        "/api/playbooks",
                        json={
                            "code": f"cr06_bad_create_{idx}",
                            "name": f"非法创建_{idx}",
                            "group_id": group.id,
                            "trigger_type": ttype,
                            "trigger_config": tcfg,
                            "roles": {},
                            "steps": [],
                        },
                    )
                    assert bad_create.status_code == 422 or bad_create.json().get("success") is False

                async with sf() as db:
                    rows = list((await db.execute(select(Playbook))).scalars().all())
                    assert rows == []

                # 2. 创建启用中的 09:00 Cron 剧本 -> 库与真实 APScheduler Job 一致
                ok_create = await client.post(
                    "/api/playbooks",
                    json={
                        "code": "cr06_active_cron",
                        "name": "启用中剧本",
                        "group_id": group.id,
                        "is_active": True,
                        "trigger_type": "cron",
                        "trigger_config": {"hour": 9, "minute": 0},
                        "roles": {},
                        "steps": [],
                    },
                )
                assert ok_create.status_code == 200
                assert ok_create.json()["success"] is True
                pb_id = ok_create.json()["data"]["id"]

                job_before = local_scheduler.get_job(f"playbook_{pb_id}")
                assert job_before is not None
                fields_before = {f.name: str(f) for f in job_before.trigger.fields}
                assert fields_before["hour"] == "9"
                assert fields_before["minute"] == "0"

                # 3. 更新为 {"hour": 20, "minute": ""} -> 提交前拒绝，DB 与 Job 均保持 09:00 不变
                bad_update = await client.put(
                    f"/api/playbooks/{pb_id}",
                    json={
                        "trigger_type": "cron",
                        "trigger_config": {"hour": 20, "minute": ""},
                    },
                )
                assert bad_update.status_code == 422 or bad_update.json().get("success") is False

                async with sf() as db:
                    pb_still = await db.get(Playbook, pb_id)
                    assert json.loads(pb_still.trigger_config) == {"hour": 9, "minute": 0}
                job_after_bad = scheduler_module.scheduler.get_job(f"playbook_{pb_id}")
                assert job_after_bad is not None
                fields_after_bad = {f.name: str(f) for f in job_after_bad.trigger.fields}
                assert fields_after_bad["hour"] == "9"
                assert fields_after_bad["minute"] == "0"

                # 4. 更新为合法高级 Cron（含前后空格与步长）-> DB 更新且真实 Job 同步替换
                good_update = await client.put(
                    f"/api/playbooks/{pb_id}",
                    json={
                        "trigger_type": "cron",
                        "trigger_config": {
                            "day_of_week": " mon-fri ",
                            "hour": " */2 ",
                            "minute": " 15 ",
                        },
                    },
                )
                assert good_update.status_code == 200
                assert good_update.json()["success"] is True

                job_after_good = scheduler_module.scheduler.get_job(f"playbook_{pb_id}")
                assert job_after_good is not None
                fields_after_good = {f.name: str(f) for f in job_after_good.trigger.fields}
                assert fields_after_good["day_of_week"] == "mon-fri"
                assert fields_after_good["hour"] == "*/2"
                assert fields_after_good["minute"] == "15"
                assert good_update.json()["data"]["next_run_at"] is not None
        finally:
            app.dependency_overrides.clear()

        # 5. 命令集 dry_run=True 与 dry_run=False 均拒绝含空白字段的 Cron，且不改动 DB/Job
        bad_import_bundle = CommandSetBundleV1.model_validate(
            {
                "schema_version": "1.0",
                "pack_name": "cr06-bad-import",
                "defaults": {"group_name": "CR06群"},
                "tasks": [],
                "playbooks": [
                    {
                        "code": "cr06_active_cron",
                        "name": "启用中剧本-坏覆盖",
                        "trigger_type": "cron",
                        "trigger_config": {"hour": 20, "minute": ""},
                        "roles": {},
                        "steps": [],
                    },
                    {
                        "code": "cr06_new_bad_pb",
                        "name": "新增坏剧本",
                        "trigger_type": "cron",
                        "trigger_config": {"hour": 21, "minute": " "},
                        "roles": {},
                        "steps": [],
                    },
                ],
            }
        )
        for dry_flag in (True, False):
            async with sf() as db:
                with pytest.raises(ValueError, match="空白"):
                    await CommandSetService.import_bundle(db, user.id, bad_import_bundle, dry_run=dry_flag)

        async with sf() as db:
            assert await PlaybookService.get_by_code(db, user.id, "cr06_new_bad_pb") is None
            unchanged = await PlaybookService.get_by_code(db, user.id, "cr06_active_cron")
            assert unchanged is not None
            assert json.loads(unchanged.trigger_config)["minute"].strip() == "15"

        # 6. 合法高级 Cron 真实导入（dry_run=False）-> DB 与实际 APScheduler Job 同步更新
        good_import_bundle = CommandSetBundleV1.model_validate(
            {
                "schema_version": "1.0",
                "pack_name": "cr06-good-import",
                "defaults": {"group_name": "CR06群"},
                "tasks": [],
                "playbooks": [
                    {
                        "code": "cr06_active_cron",
                        "name": "启用中剧本-导入更新",
                        "is_active": True,
                        "trigger_type": "cron",
                        "trigger_config": {"day_of_week": "mon-fri", "hour": 20, "minute": 30},
                        "roles": {},
                        "steps": [],
                    }
                ],
            }
        )
        async with sf() as db:
            imp_res = await CommandSetService.import_bundle(
                db, user.id, good_import_bundle, dry_run=False, conflict_mode="overwrite"
            )
            assert imp_res.playbooks_updated == 1

        job_after_import = scheduler_module.scheduler.get_job(f"playbook_{pb_id}")
        assert job_after_import is not None
        fields_after_import = {f.name: str(f) for f in job_after_import.trigger.fields}
        assert fields_after_import["day_of_week"] == "mon-fri"
        assert fields_after_import["hour"] == "20"
        assert fields_after_import["minute"] == "30"
    finally:
        local_scheduler.shutdown(wait=False)
        await engine.dispose()
