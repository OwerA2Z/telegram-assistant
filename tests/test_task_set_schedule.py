import json
from datetime import datetime, timedelta
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.db.base import Base, register_models
from app.models.account import Account, AccountStatus
from app.models.admin_user import AdminUser
from app.models.group import Group
from app.models.task import Task, TaskStatus, TriggerType
from app.models.task_set import TaskSet
from app.models.task_set_account import TaskSetAccount
from app.models.task_set_item import TaskSetItem
from app.services.task_set_schedule import (
    resolve_effective_schedule,
    validate_daily_window,
    validate_offset_minutes,
    validate_trigger_spec,
)
from app.workers import scheduler as scheduler_module

SHANGHAI = ZoneInfo("Asia/Shanghai")


def test_ac04_invalid_inputs_rejected():
    """AC04 / RISK-09 / 建议 2: 非法 interval、cron（含未知键）、非 HH:MM、单边窗口、空 date、复杂 cron 偏移均拒绝。"""
    # interval 非法
    for bad in (0, -10, True, False, "60", None, float("nan"), float("inf")):
        with pytest.raises(ValueError):
            validate_trigger_spec("interval", {"seconds": bad}, tz=SHANGHAI)

    # cron 未知键（如 week）、空字典、布尔值
    with pytest.raises(ValueError, match="不支持的字段"):
        validate_trigger_spec("cron", {"hour": 8, "minute": 0, "week": "1"}, tz=SHANGHAI)
    with pytest.raises(ValueError):
        validate_trigger_spec("cron", {}, tz=SHANGHAI)
    with pytest.raises(ValueError):
        validate_trigger_spec("cron", {"hour": True, "minute": 0}, tz=SHANGHAI)
    with pytest.raises(ValueError):
        validate_trigger_spec("cron", {"hour": 25, "minute": 0}, tz=SHANGHAI)

    # date 缺失/非法
    with pytest.raises(ValueError):
        validate_trigger_spec("date", {}, tz=SHANGHAI)
    with pytest.raises(ValueError):
        validate_trigger_spec("date", {"run_date": "not-a-date"}, tz=SHANGHAI)

    # 每日窗口非法与单边
    with pytest.raises(ValueError):
        validate_daily_window("08:00", None)
    with pytest.raises(ValueError):
        validate_daily_window("8:00", "23:00")
    with pytest.raises(ValueError):
        validate_daily_window("24:00", "23:00")

    # 偏移超范围/布尔
    with pytest.raises(ValueError):
        validate_offset_minutes(721)
    with pytest.raises(ValueError):
        validate_offset_minutes(-721)
    with pytest.raises(ValueError):
        validate_offset_minutes(True)

    # 复杂 cron 叠加非零偏移必须拒绝（但偏移为 0 允许）
    for complex_cfg in (
        {"hour": "*/2", "minute": 0},
        {"hour": "8,12", "minute": 0},
        {"hour": 8, "minute": 0, "day_of_week": "mon-fri"},
        {"hour": 8, "minute": "*/15"},
    ):
        res0 = resolve_effective_schedule(
            default_trigger_type="cron",
            default_trigger_config=complex_cfg,
            offset_minutes=0,
            tz=SHANGHAI,
        )
        assert res0.effective_trigger_config == complex_cfg
        with pytest.raises(ValueError, match="复杂 cron"):
            resolve_effective_schedule(
                default_trigger_type="cron",
                default_trigger_config=complex_cfg,
                offset_minutes=10,
                tz=SHANGHAI,
            )

    # 覆写触发器不成对必须拒绝
    with pytest.raises(ValueError, match="成对"):
        resolve_effective_schedule(
            default_trigger_type="interval",
            default_trigger_config={"seconds": 1500},
            override_trigger_type="cron",
            override_trigger_config=None,
            tz=SHANGHAI,
        )


def test_ac03_ac04_offset_override_cross_day_and_window_shift():
    """AC03 / AC04 / D02: 显式覆写不叠加偏移；23:55 +10m 跨日；继承窗口同步平移；整周期偏移提示。"""
    now = datetime(2026, 6, 1, 7, 0, tzinfo=SHANGHAI)

    # 1. 23:55 + 10m -> 00:05 (+1 天) 且继承窗口同步平移
    res_cross = resolve_effective_schedule(
        default_trigger_type="cron",
        default_trigger_config={"hour": 23, "minute": 55},
        default_daily_window_start="07:50",
        default_daily_window_end="23:55",
        offset_minutes=10,
        now=now,
        tz=SHANGHAI,
    )
    assert res_cross.effective_trigger_config == {"hour": 0, "minute": 5}
    assert res_cross.cross_day_shift == 1
    assert res_cross.effective_daily_window_start == "08:00"
    assert res_cross.effective_daily_window_end == "00:05"
    assert res_cross.source_mode == "offset"
    assert any("跨日" in w for w in res_cross.warnings)

    # 2. 显式覆写不叠加账号 +10m 偏移，且显式窗口不平移
    res_ov = resolve_effective_schedule(
        default_trigger_type="cron",
        default_trigger_config={"hour": 8, "minute": 0},
        default_daily_window_start="07:00",
        default_daily_window_end="22:00",
        offset_minutes=10,
        override_trigger_type="cron",
        override_trigger_config={"hour": 8, "minute": 30},
        now=now,
        tz=SHANGHAI,
    )
    assert res_ov.applied_offset_minutes == 0
    assert res_ov.effective_trigger_config == {"hour": 8, "minute": 30}
    assert res_ov.effective_daily_window_start == "07:00"
    assert res_ov.effective_daily_window_end == "22:00"
    assert res_ov.source_mode == "custom"

    # 3. interval 固定相位锚点与整周期提示（20m 周期 +20m 偏移）
    res_int_0 = resolve_effective_schedule(
        default_trigger_type="interval",
        default_trigger_config={"seconds": 1500},  # 25m
        offset_minutes=0,
        now=now,
        tz=SHANGHAI,
    )
    res_int_10 = resolve_effective_schedule(
        default_trigger_type="interval",
        default_trigger_config={"seconds": 1500},
        offset_minutes=10,
        now=now,
        tz=SHANGHAI,
    )
    assert res_int_0.next_run_at is not None and res_int_10.next_run_at is not None
    # 两次独立重启计算（同样 now）相位保持稳定且差值确定
    diff_seconds = (res_int_10.next_run_at - res_int_0.next_run_at).total_seconds() % 1500
    assert diff_seconds == 600

    res_same_phase = resolve_effective_schedule(
        default_trigger_type="interval",
        default_trigger_config={"seconds": 1200},  # 20m
        offset_minutes=20,
        now=now,
        tz=SHANGHAI,
    )
    assert any("整数倍" in w for w in res_same_phase.warnings)


def test_ac04_expired_date_rejection_and_failed_priority():
    """AC04 / 建议 3: 保存/启用拒绝过期 date；重载遇 FAILED 保留熔断优先级。"""
    now = datetime(2026, 6, 1, 10, 0, tzinfo=SHANGHAI)
    past = (now - timedelta(minutes=5)).isoformat()

    with pytest.raises(ValueError, match="已过期"):
        resolve_effective_schedule(
            default_trigger_type="date",
            default_trigger_config={"run_date": past},
            reject_expired_date=True,
            now=now,
            tz=SHANGHAI,
        )

    # 非拒绝模式（如重载/预览）：同时命中熔断与过期 date 时保留 circuit_broken
    res_cb = resolve_effective_schedule(
        default_trigger_type="date",
        default_trigger_config={"run_date": past},
        circuit_broken=True,
        reject_expired_date=False,
        now=now,
        tz=SHANGHAI,
    )
    assert res_cb.is_expired_date is True
    assert res_cb.block_reason == "circuit_broken"
    assert res_cb.effective_enabled is False

    res_exp = resolve_effective_schedule(
        default_trigger_type="date",
        default_trigger_config={"run_date": past},
        circuit_broken=False,
        reject_expired_date=False,
        now=now,
        tz=SHANGHAI,
    )
    assert res_exp.block_reason == "expired_date"
    assert res_exp.next_run_at is None


def test_build_trigger_legacy_interval_ignores_start_date_while_managed_uses_it():
    """建议 2 / RISK-04: 旧手动任务即使含 start_date 也不改变原行为；受管任务使用固定相位 start_date。"""
    start_iso = "2026-01-01T00:10:00+08:00"
    legacy_task = SimpleNamespace(
        task_set_id=None,
        trigger_type=TriggerType.INTERVAL,
        trigger_config=json.dumps({"seconds": 1500, "start_date": start_iso}),
    )
    managed_task = SimpleNamespace(
        task_set_id=1,
        trigger_type=TriggerType.INTERVAL,
        trigger_config=json.dumps({"seconds": 1500, "start_date": start_iso}),
    )

    legacy_trigger = scheduler_module.build_trigger(legacy_task)
    managed_trigger = scheduler_module.build_trigger(managed_task)

    assert managed_trigger.start_date == datetime.fromisoformat(start_iso)
    assert legacy_trigger.start_date != datetime.fromisoformat(start_iso)


@pytest.mark.asyncio
async def test_reconcile_task_jobs_serializes_and_reads_latest_committed_state():
    """CR-04 / RISK-13: reconcile_task_jobs 按最新已提交 DB 状态决定增删 Job，且受管 Job 携带 managed_version。"""
    register_models()
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    session_factory = async_sessionmaker(engine, expire_on_commit=False)

    async with session_factory() as db:
        admin = AdminUser(username="admin", password_hash="h", is_active=True)
        db.add(admin)
        await db.flush()
        acc = Account(
            owner_user_id=admin.id,
            name="大号",
            api_id=1,
            api_hash="h",
            session_data="sess",
            status=AccountStatus.ACTIVE,
            is_active=True,
        )
        grp = Group(owner_user_id=admin.id, name="主群", chat_id=-1001)
        db.add_all([acc, grp])
        await db.flush()
        ts = TaskSet(owner_user_id=admin.id, name="日常", group_id=grp.id, is_active=True)
        db.add(ts)
        await db.flush()
        item = TaskSetItem(
            task_set_id=ts.id,
            name="道务",
            default_trigger_type=TriggerType.INTERVAL,
            default_trigger_config='{"seconds": 600}',
            message_content=".道务",
        )
        binding = TaskSetAccount(task_set_id=ts.id, account_id=acc.id, is_active=True, offset_minutes=10)
        db.add_all([item, binding])
        await db.flush()
        task = Task(
            owner_user_id=admin.id,
            task_set_id=ts.id,
            task_set_item_id=item.id,
            managed_version=3,
            name="[日常] 道务 - 大号",
            trigger_type=TriggerType.INTERVAL,
            trigger_config='{"seconds": 600, "start_date": "2026-01-01T00:10:00+08:00"}',
            message_content=".道务",
            account_id=acc.id,
            group_id=grp.id,
            status=TaskStatus.ACTIVE,
            is_active=True,
        )
        db.add(task)
        await db.commit()
        task_id = task.id

    try:
        res1 = await scheduler_module.reconcile_task_jobs([task_id], db_factory=session_factory)
        assert res1.ok is True
        job = scheduler_module.scheduler.get_job(f"task_{task_id}")
        assert job is not None
        assert list(job.args) == [task_id, 3]

        # 停用集合后再对账 -> Job 被移除
        async with session_factory() as db:
            ts_row = await db.get(TaskSet, ts.id)
            ts_row.is_active = False
            await db.commit()

        res2 = await scheduler_module.reconcile_task_jobs([task_id], db_factory=session_factory)
        assert res2.ok is True
        assert scheduler_module.scheduler.get_job(f"task_{task_id}") is None
    finally:
        await scheduler_module.remove_task_job(task_id)
        await engine.dispose()


def test_cr_c03_compute_next_windowed_fire_time_dense_interval_cron_phase_and_date():
    """CR-C03: 修复 APScheduler 3.11 非空 prev 陷阱；验证高频 interval/cron 正确跳窗、保留相位与 date/不可达窗外判定。"""
    from apscheduler.triggers.cron import CronTrigger
    from apscheduler.triggers.date import DateTrigger
    from apscheduler.triggers.interval import IntervalTrigger

    from app.services.task_set_schedule import compute_next_windowed_fire_time

    now = datetime(2026, 12, 22, 0, 0, tzinfo=SHANGHAI)

    # 1. 复现用例 1：60 秒 interval + 09:00-10:00 窗口 -> 必返 09:00:00（绝非 None）
    t_60s = IntervalTrigger(seconds=60, start_date=now, timezone=SHANGHAI)
    nxt_60s, skipped_60s = compute_next_windowed_fire_time(
        t_60s, now_tz=now, window_start="09:00", window_end="10:00", tz=SHANGHAI
    )
    assert skipped_60s is False
    assert nxt_60s == datetime(2026, 12, 22, 9, 0, 0, tzinfo=SHANGHAI)

    # 2. 复现用例 2：minute="*" cron + 09:00-10:00 窗口 -> 必返 09:00:00（绝非 None）
    t_cron_star = CronTrigger(minute="*", timezone=SHANGHAI)
    nxt_star, skipped_star = compute_next_windowed_fire_time(
        t_cron_star, now_tz=now, window_start="09:00", window_end="10:00", tz=SHANGHAI
    )
    assert skipped_star is False
    assert nxt_star == datetime(2026, 12, 22, 9, 0, 0, tzinfo=SHANGHAI)

    # 3. 非整除相位保留：37 分钟 interval 从 00:05 起步 -> 00:05 + 15*37m = 09:20:00
    t_37m = IntervalTrigger(
        seconds=2220,
        start_date=datetime(2026, 12, 22, 0, 5, tzinfo=SHANGHAI),
        timezone=SHANGHAI,
    )
    nxt_37m, skipped_37m = compute_next_windowed_fire_time(
        t_37m, now_tz=now, window_start="09:00", window_end="10:00", tz=SHANGHAI
    )
    assert skipped_37m is False
    assert nxt_37m == datetime(2026, 12, 22, 9, 20, 0, tzinfo=SHANGHAI)

    # 4. 非零秒相位保留：60s interval 从 00:00:15 起步 -> 09:00:15
    t_sec_phase = IntervalTrigger(
        seconds=60,
        start_date=datetime(2026, 12, 22, 0, 0, 15, tzinfo=SHANGHAI),
        timezone=SHANGHAI,
    )
    nxt_sec, skipped_sec = compute_next_windowed_fire_time(
        t_sec_phase, now_tz=now, window_start="09:00", window_end="10:00", tz=SHANGHAI
    )
    assert skipped_sec is False
    assert nxt_sec == datetime(2026, 12, 22, 9, 0, 15, tzinfo=SHANGHAI)

    # 5. 跨午夜窗口 23:50-00:30 从 01:00 起跳 -> 当晚 23:50:00
    nxt_cm, skipped_cm = compute_next_windowed_fire_time(
        t_cron_star,
        now_tz=datetime(2026, 12, 22, 1, 0, tzinfo=SHANGHAI),
        window_start="23:50",
        window_end="00:30",
        tz=SHANGHAI,
    )
    assert skipped_cm is False
    assert nxt_cm == datetime(2026, 12, 22, 23, 50, 0, tzinfo=SHANGHAI)

    # 6. 真正落于窗外不可达：08:00 cron / 24h interval(08:00) / 窗外 date -> (None, True)；窗内 date -> 返回该时间
    t_08 = CronTrigger(hour=8, minute=0, timezone=SHANGHAI)
    assert compute_next_windowed_fire_time(
        t_08, now_tz=now, window_start="09:00", window_end="10:00", tz=SHANGHAI
    ) == (None, True)

    t_24h = IntervalTrigger(
        seconds=86400,
        start_date=datetime(2026, 12, 22, 8, 0, tzinfo=SHANGHAI),
        timezone=SHANGHAI,
    )
    assert compute_next_windowed_fire_time(
        t_24h, now_tz=now, window_start="09:00", window_end="10:00", tz=SHANGHAI
    ) == (None, True)

    t_date_out = DateTrigger(
        run_date=datetime(2026, 12, 23, 8, 0, tzinfo=SHANGHAI), timezone=SHANGHAI
    )
    assert compute_next_windowed_fire_time(
        t_date_out, now_tz=now, window_start="09:00", window_end="10:00", tz=SHANGHAI
    ) == (None, True)

    t_date_in = DateTrigger(
        run_date=datetime(2026, 12, 23, 9, 30, tzinfo=SHANGHAI), timezone=SHANGHAI
    )
    assert compute_next_windowed_fire_time(
        t_date_in, now_tz=now, window_start="09:00", window_end="10:00", tz=SHANGHAI
    ) == (datetime(2026, 12, 23, 9, 30, tzinfo=SHANGHAI), False)
