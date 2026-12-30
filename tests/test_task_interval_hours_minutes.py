from __future__ import annotations

from contextlib import asynccontextmanager
from datetime import datetime, timedelta
import json
from types import SimpleNamespace

import httpx
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.core.security import get_current_admin_user
from app.db.base import Base, register_models
from app.db.session import get_db
from app.main import app
from app.models.account import Account, AccountStatus, AccountType
from app.models.admin_user import AdminUser
from app.models.group import Group
from app.models.playbook import Playbook, PlaybookTriggerType
from app.models.task import Task, TaskStatus, TriggerType
from app.services.task_set_schedule import (
    MAX_INTERVAL_SECONDS,
    build_apscheduler_trigger,
    normalize_manual_interval_config,
    resolve_effective_schedule,
)
from app.services.template_renderer import get_app_timezone
from app.workers import scheduler as scheduler_module
from app.workers.scheduler import (
    add_playbook_job,
    build_trigger,
    get_playbook_next_run_at,
    get_task_next_send_window,
    remove_playbook_job,
)


@asynccontextmanager
async def _api_env():
    register_models()
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

    async with factory() as seed:
        admin = AdminUser(username="interval_tester", password_hash="x")
        seed.add(admin)
        await seed.flush()

        acc = Account(
            owner_user_id=admin.id,
            account_type=AccountType.USER,
            name="测试号",
            phone="+8613800000099",
            status=AccountStatus.ACTIVE,
            is_active=True,
            session_data="fake_session",
        )
        grp = Group(
            owner_user_id=admin.id,
            name="修仙主群",
            chat_id=-100999888,
            is_active=True,
        )
        seed.add_all([acc, grp])
        await seed.commit()
        admin_id, acc_id, grp_id = admin.id, acc.id, grp.id

    async def override_get_db():
        async with factory() as session:
            yield session

    async def override_admin():
        async with factory() as session:
            return await session.get(AdminUser, admin_id)

    app.dependency_overrides[get_db] = override_get_db
    app.dependency_overrides[get_current_admin_user] = override_admin
    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            yield client, factory, admin_id, acc_id, grp_id
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()


# =========================================================================
# 1. 纯函数 normalize_manual_interval_config 边界校验（AC03 / AC04）
# =========================================================================

@pytest.mark.parametrize(
    "raw, expected",
    [
        ({"hours": 2}, {"seconds": 7200}),
        ({"minutes": 45}, {"seconds": 2700}),
        ({"hours": 1, "minutes": 30, "seconds": 15}, {"seconds": 5415}),
        ({"seconds": 1}, {"seconds": 1}),
        ({"hours": 720}, {"seconds": MAX_INTERVAL_SECONDS}),
        ({"hours": 0, "minutes": 15, "seconds": 0}, {"seconds": 900}),
        ({"hours": 1, "minutes": None, "seconds": 30}, {"seconds": 3630}),
    ],
)
def test_normalize_manual_interval_config_valid(raw, expected):
    assert normalize_manual_interval_config(raw) == expected


@pytest.mark.parametrize(
    "raw",
    [
        {},
        {"hours": None, "minutes": None, "seconds": None},
        {"hours": 0},
        {"hours": 0, "minutes": 0, "seconds": 0},
        {"seconds": -1},
        {"minutes": -5},
        {"hours": -1, "seconds": 3601},
        {"seconds": 1.5},
        {"minutes": 0.5},
        {"hours": 1.0},
        {"seconds": "60"},
        {"seconds": True},
        {"hours": False, "seconds": 10},
        {"seconds": float("nan")},
        {"seconds": float("inf")},
        {"hours": 720, "seconds": 1},
        {"seconds": MAX_INTERVAL_SECONDS + 1},
        {"days": 1},
        {"foo": 1},
        {"seconds": 60, "start_date": "2026-01-01T00:00:00+08:00"},
    ],
)
def test_normalize_manual_interval_config_rejects_invalid(raw):
    with pytest.raises(ValueError):
        normalize_manual_interval_config(raw)


# =========================================================================
# 2. 调度器触发器与下次发送窗口计算（AC05）
# =========================================================================

def test_build_trigger_and_next_send_window_hours_minutes():
    tz = get_app_timezone()
    for cfg in ({"seconds": 5400}, {"hours": 1, "minutes": 30}):
        task = Task(
            id=9001,
            name="间隔测试",
            trigger_type=TriggerType.INTERVAL,
            trigger_config=json.dumps(cfg),
            random_delay_min=5.0,
            random_delay_max=15.0,
            status=TaskStatus.ACTIVE,
            is_active=True,
        )
        trigger = build_trigger(task)
        assert trigger.interval == timedelta(seconds=5400)

        # 验证相邻两次触发严格间隔 5400 秒
        now = datetime(2026, 6, 1, 10, 0, 0, tzinfo=tz)
        first = trigger.get_next_fire_time(None, now)
        assert first is not None
        second = trigger.get_next_fire_time(first, first + timedelta(microseconds=1))
        assert second is not None
        assert second - first == timedelta(seconds=5400)

        # 无每日窗口
        base, win_start, win_end = get_task_next_send_window(task)
        assert base is not None
        assert win_start == base + timedelta(seconds=5.0)
        assert win_end == base + timedelta(seconds=15.0)

        # 带每日窗口（全天覆盖，确保窗口感知路径也能正确解析 hours/minutes）
        task.daily_window_start = "00:00"
        task.daily_window_end = "23:59"
        w_base, w_start, w_end = get_task_next_send_window(task)
        assert w_base is not None
        assert w_start == w_base + timedelta(seconds=5.0)
        assert w_end == w_base + timedelta(seconds=15.0)


def test_build_apscheduler_trigger_compat_and_guards():
    # 存量老库空 {} 读兼容仍兜底 3600s
    t_empty = build_apscheduler_trigger(TriggerType.INTERVAL, {})
    assert t_empty.interval == timedelta(seconds=3600)

    # 任务集合 float 秒数 + start_date 保持零回归
    t_managed = build_apscheduler_trigger(
        TriggerType.INTERVAL,
        {"seconds": 12.5, "start_date": "2026-01-01T00:00:00+08:00"},
        allow_interval_start_date=True,
    )
    assert t_managed.interval == timedelta(seconds=12.5)

    # 普通任务传 start_date 保持忽略不报错（兼容既有 legacy_interval_ignores_start_date）
    t_legacy = build_apscheduler_trigger(
        TriggerType.INTERVAL,
        {"seconds": 120, "start_date": "2026-01-01T00:00:00+08:00"},
        allow_interval_start_date=False,
    )
    assert t_legacy.interval == timedelta(seconds=120)

    # 非法值拒绝（含 max_interval_seconds 显式上限控制与溢出保护）
    for bad in (
        {"seconds": float("nan")},
        {"seconds": float("inf")},
        {"days": 1},
        {"hours": None, "minutes": None},
        {"hours": 0, "minutes": 0},
        {"minutes": -1},
        {"seconds": True},
        {"seconds": 1e30},
    ):
        with pytest.raises(ValueError):
            build_apscheduler_trigger(TriggerType.INTERVAL, bad)

    # CR-01：普通任务显式传 max_interval_seconds 时拒绝 31 天，未传时不误伤集合/剧本
    with pytest.raises(ValueError):
        build_apscheduler_trigger(
            TriggerType.INTERVAL,
            {"seconds": 2678400},
            max_interval_seconds=MAX_INTERVAL_SECONDS,
        )
    t_31d = build_apscheduler_trigger(TriggerType.INTERVAL, {"seconds": 2678400})
    assert t_31d.interval == timedelta(seconds=2678400)


@pytest.mark.asyncio
async def test_task_set_and_playbook_31_day_interval_not_blocked_by_manual_cap():
    """CR-01：任务集合预览与协同剧本注册/预览允许 31 天（2678400s），不受普通任务 30 天上限误伤。"""
    tz = get_app_timezone()
    now = datetime(2026, 6, 1, 10, 0, 0, tzinfo=tz)
    thirty_one_days = 31 * 86400  # 2678400

    # 1. 任务集合真实入口：resolve_effective_schedule
    eff = resolve_effective_schedule(
        default_trigger_type=TriggerType.INTERVAL,
        default_trigger_config={"seconds": thirty_one_days},
        now=now,
        tz=tz,
    )
    assert eff.effective_enabled is True
    assert eff.effective_trigger_config["seconds"] == thirty_one_days
    assert eff.next_run_at is not None

    # 2. 协同剧本真实入口：add_playbook_job（allow_interval_start_date=False）与 get_playbook_next_run_at
    pb = Playbook(
        id=987654,
        code="pb_31d_test",
        name="31天周期剧本",
        trigger_type=PlaybookTriggerType.INTERVAL,
        trigger_config=json.dumps({"seconds": thirty_one_days}),
        is_active=True,
    )
    next_run = get_playbook_next_run_at(pb, now=now)
    assert next_run is not None

    try:
        added = await add_playbook_job(pb)
        assert added is True
        job = scheduler_module.scheduler.get_job(f"playbook_{pb.id}")
        assert job is not None
        assert job.trigger.interval == timedelta(seconds=thirty_one_days)
    finally:
        await remove_playbook_job(pb.id)


# =========================================================================
# 3. 普通任务 POST / PUT API 归一化、边界拦截与失败零副作用（AC03 / AC04 / R06）
# =========================================================================

@pytest.mark.asyncio
async def test_tasks_api_create_update_interval_normalization_and_validation(monkeypatch):
    reconciled_ids: list[int] = []

    async def fake_reconcile(task_ids, **kwargs):
        reconciled_ids.extend(task_ids)
        return scheduler_module.ReconcileResult(ok=True, reconciled_task_ids=list(task_ids))

    monkeypatch.setattr("app.api.tasks.reconcile_task_jobs", fake_reconcile)

    async with _api_env() as (client, factory, admin_id, acc_id, grp_id):
        # AC03：多种合法时/分/秒组合创建并归一化
        valid_cases = [
            ({"hours": 2}, 7200),
            ({"minutes": 45}, 2700),
            ({"hours": 1, "minutes": 30, "seconds": 15}, 5415),
            ({"seconds": 1}, 1),
            ({"hours": 720}, MAX_INTERVAL_SECONDS),
        ]
        created_ids: list[int] = []
        for idx, (cfg, expected_sec) in enumerate(valid_cases):
            resp = await client.post(
                "/api/tasks",
                json={
                    "name": f"合法周期-{idx}",
                    "account_id": acc_id,
                    "group_id": grp_id,
                    "trigger_type": "interval",
                    "trigger_config": json.dumps(cfg),
                    "messages": [{"content": ".闭关修炼"}],
                },
            )
            assert resp.status_code == 200
            body = resp.json()
            assert body["success"] is True, body
            assert json.loads(body["data"]["trigger_config"]) == {"seconds": expected_sec}
            created_ids.append(body["data"]["id"])

        # R06：省略 trigger_config 向后兼容默认 3600s
        resp_omitted = await client.post(
            "/api/tasks",
            json={
                "name": "省略配置兼容",
                "account_id": acc_id,
                "group_id": grp_id,
                "trigger_type": "interval",
                "messages": [{"content": ".打坐"}],
            },
        )
        assert resp_omitted.status_code == 200
        omitted_body = resp_omitted.json()
        assert omitted_body["success"] is True
        assert json.loads(omitted_body["data"]["trigger_config"]) == {"seconds": 3600}

        # AC04：POST 非法值全部拦截且 DB 零写入
        invalid_payloads = [
            None,
            "",
            "{}",
            json.dumps({"hours": 0, "minutes": 0, "seconds": 0}),
            json.dumps({"seconds": -1}),
            json.dumps({"seconds": 1.5}),
            json.dumps({"seconds": "60"}),
            json.dumps({"seconds": True}),
            '{"seconds": NaN}',
            '{"seconds": Infinity}',
            json.dumps({"hours": 720, "seconds": 1}),
            json.dumps({"seconds": MAX_INTERVAL_SECONDS + 1}),
            json.dumps({"days": 1}),
            json.dumps({"foo": 1}),
        ]
        async with factory() as db:
            before_count = len((await db.execute(select(Task))).scalars().all())

        for bad_cfg in invalid_payloads:
            resp = await client.post(
                "/api/tasks",
                json={
                    "name": "非法任务",
                    "account_id": acc_id,
                    "group_id": grp_id,
                    "trigger_type": "interval",
                    "trigger_config": bad_cfg,
                    "messages": [{"content": ".闭关修炼"}],
                },
            )
            assert resp.status_code == 200
            body = resp.json()
            assert body["success"] is False, f"应拦截非法配置: {bad_cfg!r}"

        async with factory() as db:
            after_count = len((await db.execute(select(Task))).scalars().all())
        assert after_count == before_count

        # AC03 / CR-03：PUT 合法更新覆盖与 POST 一致的全部五组输入并校验 DB 落库值
        target_id = created_ids[0]
        for cfg, expected_sec in valid_cases:
            reconciled_ids.clear()
            put_ok = await client.put(
                f"/api/tasks/{target_id}",
                json={
                    "trigger_type": "interval",
                    "trigger_config": json.dumps(cfg),
                },
            )
            assert put_ok.status_code == 200
            assert put_ok.json()["success"] is True, put_ok.json()
            assert json.loads(put_ok.json()["data"]["trigger_config"]) == {"seconds": expected_sec}
            assert reconciled_ids == [target_id]
            async with factory() as db:
                saved = await db.get(Task, target_id)
                assert saved is not None
                assert json.loads(saved.trigger_config) == {"seconds": expected_sec}

        # 再设回 5400s 用于下方非法 PUT 零副作用校验
        reconciled_ids.clear()
        put_5400 = await client.put(
            f"/api/tasks/{target_id}",
            json={
                "trigger_type": "interval",
                "trigger_config": json.dumps({"hours": 1, "minutes": 30}),
            },
        )
        assert put_5400.status_code == 200
        assert put_5400.json()["success"] is True
        assert json.loads(put_5400.json()["data"]["trigger_config"]) == {"seconds": 5400}
        assert reconciled_ids == [target_id]

        # AC04 / CR-03：PUT 非法更新（含显式 trigger_config: null 有无 trigger_type、31 天超限）必须拒绝且 DB/对账不变
        reconciled_ids.clear()
        invalid_put_bodies = [
            {"name": "不应被写入的新名称", "trigger_config": None},
            {"name": "不应被写入的新名称", "trigger_type": "interval", "trigger_config": None},
            {"name": "不应被写入的新名称", "trigger_type": "interval", "trigger_config": ""},
            {"name": "不应被写入的新名称", "trigger_type": "interval", "trigger_config": "{}"},
            {"name": "不应被写入的新名称", "trigger_type": "interval", "trigger_config": json.dumps({"hours": 0})},
            {"name": "不应被写入的新名称", "trigger_type": "interval", "trigger_config": json.dumps({"hours": 720, "seconds": 1})},
            {"name": "不应被写入的新名称", "trigger_type": "interval", "trigger_config": json.dumps({"seconds": 2678400})},
            {"name": "不应被写入的新名称", "trigger_type": "interval", "trigger_config": json.dumps({"minutes": 1.5})},
            {"name": "不应被写入的新名称", "trigger_type": "interval", "trigger_config": json.dumps({"days": 1})},
        ]
        for bad_body in invalid_put_bodies:
            put_bad = await client.put(f"/api/tasks/{target_id}", json=bad_body)
            assert put_bad.status_code == 200
            assert put_bad.json()["success"] is False, f"PUT 应拦截: {bad_body!r}"

        assert reconciled_ids == []
        async with factory() as db:
            kept = await db.get(Task, target_id)
            assert kept is not None
            assert kept.name == "合法周期-0"
            assert json.loads(kept.trigger_config) == {"seconds": 5400}

        # 存量老库 trigger_config='{}' 仅编辑非周期字段（如名称）不被阻断
        async with factory() as db:
            legacy = Task(
                owner_user_id=admin_id,
                account_id=acc_id,
                group_id=grp_id,
                name="老库空配置任务",
                trigger_type=TriggerType.INTERVAL,
                trigger_config="{}",
                message_content=".打坐",
                status=TaskStatus.ACTIVE,
                is_active=True,
            )
            db.add(legacy)
            await db.commit()
            legacy_id = legacy.id

        put_name_only = await client.put(
            f"/api/tasks/{legacy_id}",
            json={"name": "老库改名不改周期"},
        )
        assert put_name_only.status_code == 200
        assert put_name_only.json()["success"] is True
        assert put_name_only.json()["data"]["name"] == "老库改名不改周期"


# =========================================================================
# 4. 命令集 JSON 导入 / 预检 / 导出回导幂等测试（AC06）
# =========================================================================

@pytest.mark.asyncio
async def test_command_set_import_export_interval_hours_minutes(monkeypatch):
    async def fake_reconcile(task_ids, **kwargs):
        return scheduler_module.ReconcileResult(ok=True, reconciled_task_ids=list(task_ids))

    monkeypatch.setattr("app.workers.scheduler.reconcile_task_jobs", fake_reconcile)

    async with _api_env() as (client, factory, admin_id, acc_id, grp_id):
        valid_bundle = {
            "schema_version": "1.0",
            "pack_name": "时分周期命令集测试",
            "defaults": {"group_name": "修仙主群"},
            "tasks": [
                {
                    "code": "interval_hm",
                    "name": "时分组合任务",
                    "account_id": acc_id,
                    "trigger_type": "interval",
                    "trigger_config": {"hours": 1, "minutes": 30},
                    "messages": [{"content": ".闭关修炼"}],
                },
                {
                    "code": "interval_sec",
                    "name": "纯秒数兼容任务",
                    "account_id": acc_id,
                    "trigger_type": "interval",
                    "trigger_config": {"seconds": 1800},
                    "messages": [{"content": ".宗门点卯"}],
                },
                {
                    "code": "interval_omitted",
                    "name": "省略配置兼容任务",
                    "account_id": acc_id,
                    "trigger_type": "interval",
                    "messages": [{"content": ".打坐"}],
                },
            ],
            "playbooks": [],
        }

        # (1) dry_run=true 预检成功且零落库
        dry_resp = await client.post("/api/command-sets/import?dry_run=true", json=valid_bundle)
        assert dry_resp.status_code == 200
        assert dry_resp.json()["success"] is True
        assert dry_resp.json()["data"]["tasks_created"] == 3
        async with factory() as db:
            assert len((await db.execute(select(Task))).scalars().all()) == 0

        # 正式导入成功并归一化
        imp_resp = await client.post("/api/command-sets/import?dry_run=false", json=valid_bundle)
        assert imp_resp.status_code == 200
        assert imp_resp.json()["success"] is True
        async with factory() as db:
            rows = {
                t.code: json.loads(t.trigger_config)
                for t in (await db.execute(select(Task))).scalars().all()
            }
        assert rows == {
            "interval_hm": {"seconds": 5400},
            "interval_sec": {"seconds": 1800},
            "interval_omitted": {"seconds": 3600},
        }

        # (2) 非法包在 dry_run 与正式导入均拒绝且零落库
        for bad_cfg in ({}, {"hours": 0}, {"hours": 721}, {"days": 1}, {"seconds": 1.5}, None):
            bad_bundle = {
                "schema_version": "1.0",
                "pack_name": "非法包",
                "defaults": {"group_name": "修仙主群"},
                "tasks": [
                    {
                        "code": "bad_interval_task",
                        "name": "非法周期任务",
                        "account_id": acc_id,
                        "trigger_type": "interval",
                        "trigger_config": bad_cfg,
                        "messages": [{"content": ".打坐"}],
                    }
                ],
                "playbooks": [],
            }
            for dry_flag in ("true", "false"):
                r = await client.post(f"/api/command-sets/import?dry_run={dry_flag}", json=bad_bundle)
                assert r.status_code == 200
                assert r.json()["success"] is False, f"应拒绝 dry_run={dry_flag}, cfg={bad_cfg!r}"

        async with factory() as db:
            codes = {t.code for t in (await db.execute(select(Task))).scalars().all()}
        assert "bad_interval_task" not in codes

        # (3) 导出并回导幂等一致
        exp_resp = await client.get("/api/command-sets/export")
        assert exp_resp.status_code == 200
        exported = exp_resp.json()["data"]
        exported_by_code = {t["code"]: t["trigger_config"] for t in exported["tasks"]}
        assert exported_by_code == {
            "interval_hm": {"seconds": 5400},
            "interval_sec": {"seconds": 1800},
            "interval_omitted": {"seconds": 3600},
        }

        reimp_resp = await client.post(
            "/api/command-sets/import?dry_run=false&conflict_mode=overwrite", json=exported
        )
        assert reimp_resp.status_code == 200
        assert reimp_resp.json()["success"] is True
        assert reimp_resp.json()["data"]["tasks_created"] == 0
        assert reimp_resp.json()["data"]["tasks_updated"] == 3


@pytest.mark.asyncio
async def test_command_set_export_and_reimport_legacy_db_rows(monkeypatch):
    """CR-02：直接存量 DB 行（{}、时分组合、损坏 JSON）导出语义与预检/正式回导兼容测试。"""
    async def fake_reconcile(task_ids, **kwargs):
        return scheduler_module.ReconcileResult(ok=True, reconciled_task_ids=list(task_ids))

    monkeypatch.setattr("app.workers.scheduler.reconcile_task_jobs", fake_reconcile)

    async with _api_env() as (client, factory, admin_id, acc_id, grp_id):
        async with factory() as db:
            db.add_all(
                [
                    Task(
                        owner_user_id=admin_id,
                        code="legacy_empty_cfg",
                        name="历史空配置任务",
                        account_id=acc_id,
                        group_id=grp_id,
                        trigger_type=TriggerType.INTERVAL,
                        trigger_config="{}",
                        message_content=".打坐",
                        status=TaskStatus.ACTIVE,
                        is_active=True,
                    ),
                    Task(
                        owner_user_id=admin_id,
                        code="legacy_hm_cfg",
                        name="历史时分组合任务",
                        account_id=acc_id,
                        group_id=grp_id,
                        trigger_type=TriggerType.INTERVAL,
                        trigger_config=json.dumps({"hours": 1, "minutes": 30}),
                        message_content=".闭关修炼",
                        status=TaskStatus.ACTIVE,
                        is_active=True,
                    ),
                    Task(
                        owner_user_id=admin_id,
                        code="legacy_corrupt_cfg",
                        name="历史损坏JSON任务",
                        account_id=acc_id,
                        group_id=grp_id,
                        trigger_type=TriggerType.INTERVAL,
                        trigger_config="{corrupt-json",
                        message_content=".异常测试",
                        status=TaskStatus.PAUSED,
                        is_active=False,
                    ),
                ]
            )
            await db.commit()

        exp_resp = await client.get("/api/command-sets/export")
        assert exp_resp.status_code == 200
        exported = exp_resp.json()["data"]
        exported_map = {t["code"]: t["trigger_config"] for t in exported["tasks"]}

        # 历史 {} 按运行语义导出 3600s；合法时分组合归一为 5400s；损坏 JSON 绝不洗白为 3600s
        assert exported_map["legacy_empty_cfg"] == {"seconds": 3600}
        assert exported_map["legacy_hm_cfg"] == {"seconds": 5400}
        assert exported_map["legacy_corrupt_cfg"] == {}

        # 包含损坏 JSON 的完整包覆盖回导仍应被拒绝（不把损坏 JSON 当有效）
        for dry_flag in ("true", "false"):
            corrupt_reimp = await client.post(
                f"/api/command-sets/import?dry_run={dry_flag}&conflict_mode=overwrite",
                json=exported,
            )
            assert corrupt_reimp.status_code == 200
            assert corrupt_reimp.json()["success"] is False

        # 仅含合法存量行（{} 与时分组合）的导出包：覆盖预检与正式回导均成功并归一化落库
        valid_legacy_bundle = {
            **exported,
            "tasks": [t for t in exported["tasks"] if t["code"] != "legacy_corrupt_cfg"],
        }
        dry_ok = await client.post(
            "/api/command-sets/import?dry_run=true&conflict_mode=overwrite",
            json=valid_legacy_bundle,
        )
        assert dry_ok.status_code == 200
        assert dry_ok.json()["success"] is True
        assert dry_ok.json()["data"]["tasks_updated"] == 2

        real_ok = await client.post(
            "/api/command-sets/import?dry_run=false&conflict_mode=overwrite",
            json=valid_legacy_bundle,
        )
        assert real_ok.status_code == 200
        assert real_ok.json()["success"] is True
        assert real_ok.json()["data"]["tasks_updated"] == 2

        async with factory() as db:
            rows = {
                t.code: t.trigger_config
                for t in (await db.execute(select(Task))).scalars().all()
            }
        assert json.loads(rows["legacy_empty_cfg"]) == {"seconds": 3600}
        assert json.loads(rows["legacy_hm_cfg"]) == {"seconds": 5400}
