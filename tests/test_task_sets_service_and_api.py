import asyncio
import json
from datetime import datetime, timedelta, timezone

import httpx
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.security import get_current_admin_user
from app.db.base import Base, register_models
from app.db.session import get_db
from app.main import app
from app.models.account import Account, AccountStatus
from app.models.admin_user import AdminUser
from app.models.group import Group
from app.models.task import Task, TaskStatus, TriggerType
from app.models.task_queue_item import TaskQueueItem, TaskQueueStatus
from app.schemas.command_set import CommandSetBundleV1
from app.services.command_set_service import CommandSetService, CommandSetValidationError
from app.services.task_queue_service import TaskQueueService
from app.workers import scheduler as scheduler_module


async def _setup_env(monkeypatch):
    register_models()
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    session_factory = async_sessionmaker(engine, expire_on_commit=False)

    scheduled_jobs: dict[int, list] = {}

    async def fake_add_job(task: Task) -> bool:
        args = (
            [task.id, int(task.managed_version or 0)]
            if task.task_set_id is not None
            else [task.id]
        )
        scheduled_jobs[task.id] = args
        return True

    async def fake_remove_job(task_id: int) -> bool:
        scheduled_jobs.pop(task_id, None)
        return True

    monkeypatch.setattr(scheduler_module, "add_task_job", fake_add_job)
    monkeypatch.setattr(scheduler_module, "remove_task_job", fake_remove_job)
    monkeypatch.setattr("app.services.task_service.add_task_job", fake_add_job)
    monkeypatch.setattr("app.services.task_service.remove_task_job", fake_remove_job)

    async with session_factory() as db:
        u1 = AdminUser(id=1, username="adminA", password_hash="h", is_active=True)
        u2 = AdminUser(id=2, username="adminB", password_hash="h", is_active=True)
        db.add_all([u1, u2])
        db.add_all(
            [
                Account(
                    id=1,
                    owner_user_id=1,
                    name="大号",
                    phone="+8610001",
                    session_data="sess1",
                    status=AccountStatus.ACTIVE,
                    is_active=True,
                    tags_json='["挂机"]',
                ),
                Account(
                    id=2,
                    owner_user_id=1,
                    name="小号A",
                    phone="+8610002",
                    session_data="sess2",
                    status=AccountStatus.ACTIVE,
                    is_active=True,
                    tags_json='["挂机"]',
                ),
                Account(
                    id=3,
                    owner_user_id=1,
                    name="小号B",
                    phone="+8610003",
                    session_data=None,
                    status=AccountStatus.LOGGED_OUT,
                    is_active=True,
                    tags_json='["挂机"]',
                ),
                Account(
                    id=4,
                    owner_user_id=2,
                    name="B的账号",
                    phone="+8620001",
                    session_data="sess4",
                    status=AccountStatus.ACTIVE,
                    is_active=True,
                ),
            ]
        )
        db.add_all(
            [
                Group(id=1, owner_user_id=1, name="A主群", chat_id=-1001, is_active=True),
                Group(id=2, owner_user_id=1, name="A副群", chat_id=-1002, is_active=True),
                Group(id=3, owner_user_id=2, name="B主群", chat_id=-1003, is_active=True),
            ]
        )
        await db.commit()

    current_user_holder = {"id": 1}

    async def override_get_db():
        async with session_factory() as session:
            try:
                yield session
                await session.commit()
            except Exception:
                await session.rollback()
                raise

    async def override_current_user():
        async with session_factory() as db:
            return await db.get(AdminUser, current_user_holder["id"])

    app.dependency_overrides[get_db] = override_get_db
    app.dependency_overrides[get_current_admin_user] = override_current_user

    transport = httpx.ASGITransport(app=app)
    client = httpx.AsyncClient(transport=transport, base_url="http://test")
    return engine, session_factory, client, current_user_holder, scheduled_jobs


@pytest.mark.asyncio
async def test_ac01_ac02_ac03_ownership_templates_stagger_overrides_and_in_place_sync(monkeypatch):
    """覆盖 AC01 / AC02 / AC03 / 建议 3（200 字符截断、round_robin 游标连续、显式覆写保留与单项恢复）。"""
    engine, session_factory, client, user_holder, scheduled_jobs = await _setup_env(monkeypatch)
    try:
        # 1. 创建三账号修仙集合（含未登录小号B预绑定 + 200字符超长名测试）
        create_payload = {
            "name": "修仙挂机方案_" + "长" * 120,
            "code": "xiuxian_daily",
            "description": "日常三账号错峰方案",
            "group_id": 1,
            "is_active": True,
            "items": [
                {
                    "name": "道务_" + "项" * 90,
                    "default_trigger_type": "cron",
                    "default_trigger_config": {"hour": 8, "minute": 0},
                    "default_daily_window_start": "07:30",
                    "default_daily_window_end": "23:00",
                    "messages": [
                        {"content": "。道务", "delay_after_min": 1, "delay_after_max": 2},
                        {"content": ".领取道务", "delay_after_min": 0, "delay_after_max": 0},
                    ],
                    "send_strategy": "round_robin",
                    "capture_reply": True,
                    "bot_identifier": "@xiuxian_bot",
                    "pause_keywords": "验证,自证",
                },
                {
                    "name": "闭关修炼",
                    "default_trigger_type": "interval",
                    "default_trigger_config": {"seconds": 1500},
                    "messages": [{"content": ".闭关修炼", "delay_after_min": 0, "delay_after_max": 0}],
                },
                {
                    "name": "野外历练",
                    "default_trigger_type": "interval",
                    "default_trigger_config": {"seconds": 1800},
                    "messages": [{"content": ".野外历练", "delay_after_min": 0, "delay_after_max": 0}],
                },
            ],
            "accounts": [
                {"account_id": 1, "is_active": True, "offset_minutes": 0},
                {"account_id": 2, "is_active": True, "offset_minutes": 10},
                {"account_id": 3, "is_active": True, "offset_minutes": 20},
            ],
            "overrides": [
                {
                    "item_index": 0,
                    "account_id": 2,
                    "trigger_type": "cron",
                    "trigger_config": {"hour": 8, "minute": 30},
                },
                {
                    "item_index": 1,
                    "account_id": 2,
                    "trigger_type": "interval",
                    "trigger_config": {"seconds": 1800},
                },
                {
                    "item_index": 2,
                    "account_id": 3,
                    "enabled": False,
                },
            ],
        }
        r1 = await client.post("/api/task-sets", json=create_payload)
        assert r1.status_code == 200
        body1 = r1.json()
        assert body1["success"] is True, body1
        detail = body1["data"]
        set_a_id = detail["id"]
        assert detail["item_count"] == 3
        assert detail["account_count"] == 3
        assert detail["unlogged_account_count"] == 1
        # AC02 默认值回读校验
        item0 = detail["items"][0]
        assert item0["conflict_policy"] == "block_when_busy"
        assert item0["skip_duplicate_enqueue"] is True
        assert item0["normalize_dot_prefix"] is True
        assert item0["send_strategy"] == "round_robin"
        assert item0["capture_reply"] is True
        assert item0["pause_keywords"] == "验证,自证"

        # 校验三账号生效时间矩阵（显式覆写不叠加 +10m，未登录小号B不注册 Job）
        cell_map = {(c["account_id"], c["item_index"]): c for c in detail["matrix"]}
        assert cell_map[(1, 0)]["effective_trigger_config"] == {"hour": 8, "minute": 0}
        assert cell_map[(2, 0)]["effective_trigger_config"] == {"hour": 8, "minute": 30}
        assert cell_map[(2, 0)]["applied_offset_minutes"] == 0
        assert cell_map[(2, 0)]["source_mode"] == "custom"
        assert cell_map[(2, 1)]["effective_trigger_config"]["seconds"] == 1800
        assert cell_map[(3, 0)]["effective_trigger_config"] == {"hour": 8, "minute": 20}
        assert cell_map[(3, 0)]["block_reason"] == "account_unlogged_in"
        assert cell_map[(3, 2)]["desired_enabled"] is False
        assert cell_map[(3, 2)]["block_reason"] == "override_disabled"

        # 派生任务名 <= 200 字符、code=None、未登录号无调度 Job
        acc1_item0_task_id = cell_map[(1, 0)]["derived_task_id"]
        acc3_item0_task_id = cell_map[(3, 0)]["derived_task_id"]
        assert acc1_item0_task_id in scheduled_jobs
        assert acc3_item0_task_id not in scheduled_jobs
        async with session_factory() as db:
            t_check = await db.get(Task, acc1_item0_task_id)
            assert len(t_check.name) <= 200
            assert t_check.code is None
            v_before = t_check.managed_version

        # 2. AC01 同管理员重 code 拒绝；跨管理员允许同 code；越权读写/混入他人账号或群组均拒绝
        dup_r = await client.post(
            "/api/task-sets",
            json={"name": "重码测试", "code": "xiuxian_daily", "group_id": 1},
        )
        assert dup_r.json()["success"] is False

        mix_grp = await client.post(
            "/api/task-sets",
            json={"name": "越权群", "group_id": 3},
        )
        assert mix_grp.json()["success"] is False

        mix_acc = await client.post(
            "/api/task-sets",
            json={
                "name": "越权号",
                "group_id": 1,
                "accounts": [{"account_id": 4, "is_active": True, "offset_minutes": 0}],
            },
        )
        assert mix_acc.json()["success"] is False

        # 切换为管理员 B
        user_holder["id"] = 2
        b_create = await client.post(
            "/api/task-sets",
            json={"name": "B集合", "code": "xiuxian_daily", "group_id": 3},
        )
        assert b_create.json()["success"] is True
        # B 越权读取/修改/停用/删除/预览 A 的集合全部拒绝
        assert (await client.get(f"/api/task-sets/{set_a_id}")).json()["success"] is False
        assert (await client.put(f"/api/task-sets/{set_a_id}", json={"name": "偷改"})).json()["success"] is False
        assert (await client.post(f"/api/task-sets/{set_a_id}/status", json={"is_active": False})).json()["success"] is False
        assert (await client.delete(f"/api/task-sets/{set_a_id}")).json()["success"] is False
        assert (
            await client.post(
                "/api/task-sets/preview",
                json={"task_set_id": set_a_id, "items": [], "accounts": []},
            )
        ).json()["success"] is False

        # 切回管理员 A，验证原地同步保留 task.id、推进 managed_version、保留显式覆写、round_robin 连续
        user_holder["id"] = 1
        # 先让 round_robin 跑一次（取第 0 条），再改命令项与群组，验证 task.id 不变且下次取第 1 条
        async with session_factory() as db:
            enq1 = await TaskQueueService.enqueue_for_task(db, acc1_item0_task_id, require_active=True)
            assert enq1["enqueued_count"] == 1
            assert enq1["items"][0].message_content == "。道务"
            old_q_id = enq1["items"][0].id
            await db.commit()

        # 更新默认项（改时间 08:05 + 改命令内容），再改集合目标群到 2
        updated_items = []
        for it in detail["items"]:
            cfg = dict(it["default_trigger_config"])
            msgs = list(it["messages"])
            if it["id"] == item0["id"]:
                cfg = {"hour": 8, "minute": 5}
                msgs = [
                    {"content": ".新道务1", "delay_after_min": 1, "delay_after_max": 2},
                    {"content": ".新道务2", "delay_after_min": 0, "delay_after_max": 0},
                ]
            updated_items.append(
                {
                    "id": it["id"],
                    "name": it["name"],
                    "default_trigger_type": it["default_trigger_type"],
                    "default_trigger_config": cfg,
                    "default_daily_window_start": it["default_daily_window_start"],
                    "default_daily_window_end": it["default_daily_window_end"],
                    "messages": msgs,
                    "send_strategy": it["send_strategy"],
                    "random_delay_min": it["random_delay_min"],
                    "random_delay_max": it["random_delay_max"],
                    "conflict_policy": it["conflict_policy"],
                    "skip_duplicate_enqueue": it["skip_duplicate_enqueue"],
                    "capture_reply": it["capture_reply"],
                    "bot_identifier": it["bot_identifier"],
                    "pause_keywords": it["pause_keywords"],
                    "normalize_dot_prefix": it["normalize_dot_prefix"],
                    "max_retries": it["max_retries"],
                    "is_active": it["is_active"],
                }
            )
        r_upd_items = await client.put(
            f"/api/task-sets/{set_a_id}/items", json={"items": updated_items}
        )
        assert r_upd_items.json()["success"] is True
        d2 = r_upd_items.json()["data"]
        cm2 = {(c["account_id"], c["item_index"]): c for c in d2["matrix"]}
        # 原地更新保留 task.id，且小号 A 显式覆写 08:30 保留不被默认 08:05 覆盖！
        assert cm2[(1, 0)]["derived_task_id"] == acc1_item0_task_id
        assert cm2[(1, 0)]["effective_trigger_config"] == {"hour": 8, "minute": 5}
        assert cm2[(2, 0)]["effective_trigger_config"] == {"hour": 8, "minute": 30}

        async with session_factory() as db:
            t_after = await db.get(Task, acc1_item0_task_id)
            assert t_after.managed_version > v_before
            old_q = await db.get(TaskQueueItem, old_q_id)
            assert old_q.status == TaskQueueStatus.CANCELLED  # 旧版本待发项已被取消
            # round_robin 游标连续：下一次入队应选 index 1 (".新道务2")
            enq2 = await TaskQueueService.enqueue_for_task(db, acc1_item0_task_id, require_active=True)
            assert enq2["enqueued_count"] == 1
            assert enq2["items"][0].message_content == ".新道务2"
            await db.commit()

        # 3. AC03 单项恢复继承：仅恢复小号 A 的道务项（回到 08:05 + 10m = 08:15），小号 A 闭关修炼 1800s 保留！
        r_del_ov = await client.delete(
            f"/api/task-sets/{set_a_id}/overrides/2/{item0['id']}"
        )
        assert r_del_ov.json()["success"] is True
        cm3 = {(c["account_id"], c["item_index"]): c for c in r_del_ov.json()["data"]["matrix"]}
        assert cm3[(2, 0)]["effective_trigger_config"] == {"hour": 8, "minute": 15}
        assert cm3[(2, 0)]["source_mode"] == "offset"
        assert cm3[(2, 1)]["effective_trigger_config"]["seconds"] == 1800
        assert cm3[(2, 1)]["source_mode"] == "custom"

        # 4. 账号总开关不影响其他账号
        r_acc_off = await client.put(
            f"/api/task-sets/{set_a_id}/accounts/2", json={"is_active": False}
        )
        assert r_acc_off.json()["success"] is True
        cm4 = {(c["account_id"], c["item_index"]): c for c in r_acc_off.json()["data"]["matrix"]}
        assert cm4[(2, 0)]["effective_enabled"] is False
        assert cm4[(1, 0)]["effective_enabled"] is True
    finally:
        await client.aclose()
        app.dependency_overrides.clear()
        await engine.dispose()


@pytest.mark.asyncio
async def test_ac05_idempotent_status_group_account_delete_login_sync_and_reconcile_error(monkeypatch):
    """覆盖 AC05 / CR-04 / CR-05 / D06 / 建议 3：幂等停用、删群拒、删号清、登录对账与对账异常可见报错。"""
    engine, session_factory, client, _user_holder, scheduled_jobs = await _setup_env(monkeypatch)
    try:
        r = await client.post(
            "/api/task-sets",
            json={
                "name": "生命周期测试集",
                "group_id": 1,
                "is_active": True,
                "items": [
                    {
                        "name": "签到",
                        "default_trigger_type": "interval",
                        "default_trigger_config": {"seconds": 600},
                        "messages": [{"content": ".签到"}],
                    }
                ],
                "accounts": [
                    {"account_id": 1, "is_active": True, "offset_minutes": 0},
                    {"account_id": 3, "is_active": True, "offset_minutes": 10},  # 未登录号
                ],
            },
        )
        assert r.json()["success"] is True
        ts_id = r.json()["data"]["id"]
        cm = {(c["account_id"], c["item_index"]): c for c in r.json()["data"]["matrix"]}
        t1_id = cm[(1, 0)]["derived_task_id"]
        t3_id = cm[(3, 0)]["derived_task_id"]
        assert t1_id in scheduled_jobs
        assert t3_id not in scheduled_jobs

        # 1. CR-05 幂等停用：连续重放两次 is_active=False 始终保持停用且零 Job
        s1 = await client.post(f"/api/task-sets/{ts_id}/status", json={"is_active": False})
        s2 = await client.post(f"/api/task-sets/{ts_id}/status", json={"is_active": False})
        assert s1.json()["success"] is True and s1.json()["data"]["is_active"] is False
        assert s2.json()["success"] is True and s2.json()["data"]["is_active"] is False
        assert t1_id not in scheduled_jobs

        # 重新启用
        s3 = await client.post(f"/api/task-sets/{ts_id}/status", json={"is_active": True})
        assert s3.json()["success"] is True and t1_id in scheduled_jobs

        # 2. 建议 3：未登录号 3 登录成功（verify-code）自动激活调度；登出（logout）自动撤除
        async def fake_sign_in(phone, code, password=""):
            return {"success": True, "session_data": "enc_sess_3", "user_info": {"first_name": "小号B"}}

        async def fake_disconnect(phone):
            return None

        monkeypatch.setattr("app.services.account_service.telethon_manager.sign_in", fake_sign_in)
        monkeypatch.setattr("app.services.account_service.telethon_manager.disconnect_phone", fake_disconnect)

        v_res = await client.post("/api/accounts/3/verify-code", json={"code": "12345"})
        assert v_res.json()["success"] is True
        assert t3_id in scheduled_jobs

        l_res = await client.post("/api/accounts/3/logout")
        assert l_res.json()["success"] is True
        assert t3_id not in scheduled_jobs

        # 3. D06 删群被拒并返回引用集合；删号原子清理绑定/覆写/派生任务与 Job
        del_g = await client.delete("/api/groups/1")
        assert del_g.json()["success"] is False
        assert del_g.json()["data"]["referencing_task_sets"][0]["id"] == ts_id

        del_a = await client.delete("/api/accounts/1")
        assert del_a.json()["success"] is True
        assert t1_id not in scheduled_jobs
        async with session_factory() as db:
            assert await db.get(Task, t1_id) is None

        # 4. CR-04 对账失败返回可见错误体，随后 /sync 恢复
        original_add = scheduler_module.add_task_job

        async def broken_add(task):
            raise RuntimeError("mock scheduler boom")

        # 先把账号 2 绑定上来，测试对账异常与 /sync 恢复
        monkeypatch.setattr(scheduler_module, "add_task_job", broken_add)
        r_fail_sync = await client.put(
            f"/api/task-sets/{ts_id}/accounts",
            json={"accounts": [{"account_id": 2, "is_active": True, "offset_minutes": 5}]},
        )
        fail_body = r_fail_sync.json()
        assert fail_body["success"] is False
        assert fail_body["data"]["scheduler_sync_failed"] is True
        assert len(fail_body["data"]["failed_task_ids"]) == 1

        monkeypatch.setattr(scheduler_module, "add_task_job", original_add)
        r_recover = await client.post(f"/api/task-sets/{ts_id}/sync")
        assert r_recover.json()["success"] is True
        t2_id = r_recover.json()["data"]["matrix"][0]["derived_task_id"]
        assert t2_id in scheduled_jobs
    finally:
        await client.aclose()
        app.dependency_overrides.clear()
        await engine.dispose()


@pytest.mark.asyncio
async def test_ac07_pagination_100_101_110_managed_readonly_and_command_set_isolation(monkeypatch):
    """覆盖 AC07 / RISK-01 / RISK-03 / RISK-06 / D04 / D07 / 建议 1：100/101/110 混合分页、受管只读隔离、命令集导出过滤与 legacy 回绑双拒。"""
    engine, session_factory, client, _user_holder, _scheduled_jobs = await _setup_env(monkeypatch)
    try:
        # 1. 创建 5 条普通手动任务
        manual_ids: list[int] = []
        for idx in range(5):
            r = await client.post(
                "/api/tasks",
                json={
                    "name": f"普通任务-{idx}",
                    "trigger_type": "interval",
                    "trigger_config": '{"seconds": 600}',
                    "message_content": f".普通{idx}",
                    "account_id": 1,
                    "group_id": 1,
                },
            )
            assert r.json()["success"] is True
            manual_ids.append(r.json()["data"]["id"])

        # 2. 创建含 35 项 × 3 账号 = 105 条受管派生任务（总计 110 条，跨 100/101/110 边界）
        items_35 = [
            {
                "name": f"项{i}",
                "default_trigger_type": "interval",
                "default_trigger_config": {"seconds": 1800},
                "messages": [{"content": f".命令{i}"}],
            }
            for i in range(35)
        ]
        r_set = await client.post(
            "/api/task-sets",
            json={
                "name": "大集合105",
                "group_id": 1,
                "is_active": True,
                "items": items_35,
                "accounts": [
                    {"account_id": 1, "is_active": True, "offset_minutes": 0},
                    {"account_id": 2, "is_active": True, "offset_minutes": 10},
                    {"account_id": 3, "is_active": True, "offset_minutes": 20},  # 未登录
                ],
            },
        )
        assert r_set.json()["success"] is True
        managed_task_id = r_set.json()["data"]["matrix"][0]["derived_task_id"]

        # 校验 100 / 101 / 110 边界分页与 /api/tasks/stats 精确统计
        st = (await client.get("/api/tasks/stats")).json()["data"]
        assert st["total"] == 110
        assert st["manual_total"] == 5
        assert st["managed_total"] == 105
        assert st["managed_active"] == 70  # 账号 1 和 2 已登录 (35 * 2)，账号 3 未登录
        assert st["task_sets_total"] == 1
        assert st["task_sets_active"] == 1

        # 全部列表按 100 分页：前 100 条全是受管任务（因为按 id desc），普通任务落在第 2 页；
        # 切换 source=manual 可立即找回全部 5 条普通任务
        p1 = (await client.get("/api/tasks?skip=0&limit=100&source=all")).json()["data"]
        p2 = (await client.get("/api/tasks?skip=100&limit=100&source=all")).json()["data"]
        assert p1["total"] == 110 and len(p1["items"]) == 100
        assert len(p2["items"]) == 10
        manual_list = (await client.get("/api/tasks?skip=0&limit=20&source=manual")).json()["data"]
        assert manual_list["total"] == 5
        assert {it["id"] for it in manual_list["items"]} == set(manual_ids)
        assert all(it["is_managed"] is False for it in manual_list["items"])

        managed_list = (await client.get("/api/tasks?skip=0&limit=10&source=task_set")).json()["data"]
        assert managed_list["total"] == 105
        assert all(it["is_managed"] is True and it["task_set_name"] == "大集合105" for it in managed_list["items"])

        # 3. D04 受管任务在 /api/tasks 直改/直删/直启停/混合批删全部拒绝（混合批删零删除）
        assert (await client.put(f"/api/tasks/{managed_task_id}", json={"name": "绕过改"})).json()["success"] is False
        assert (await client.delete(f"/api/tasks/{managed_task_id}")).json()["success"] is False
        assert (await client.post(f"/api/tasks/{managed_task_id}/pause")).json()["success"] is False
        assert (await client.post(f"/api/tasks/{managed_task_id}/resume")).json()["success"] is False
        mix_del = await client.post(
            "/api/tasks/batch-delete", json={"ids": [manual_ids[0], managed_task_id]}
        )
        assert mix_del.json()["success"] is False
        # 验证普通任务 manual_ids[0] 未被部分删除
        assert (await client.get(f"/api/tasks/{manual_ids[0]}")).json()["success"] is True

        # 4. D07 / 建议 1 命令集导出排除受管任务、回导零重复，legacy 回绑受管任务 dry_run 与正式均拒
        async with session_factory() as db:
            exported = await CommandSetService.export_bundle(db, 1, pack_name="roundtrip")
            assert len(exported["tasks"]) == 5  # 仅 5 条普通手动任务，105 条受管任务全部排除

            # 往返导入不产生新普通任务（默认 preserve 模式跳过已有普通任务）
            bundle = CommandSetBundleV1.model_validate(exported)
            imp_res = await CommandSetService.import_bundle(db, 1, bundle, dry_run=False)
            assert imp_res.tasks_created == 0
            assert imp_res.tasks_updated == 0
            assert imp_res.tasks_skipped == 5

            # 伪造 legacy_task_id 指向受管任务：dry_run=True 与 dry_run=False 均一致拒绝
            managed_obj = await db.get(Task, managed_task_id)
            forged_bundle = CommandSetBundleV1.model_validate(
                {
                    "schema_version": "1.0",
                    "pack_name": "forged",
                    "defaults": {"group_id": 1},
                    "tasks": [
                        {
                            "code": f"legacy_task_{managed_task_id}",
                            "legacy_task_id": managed_task_id,
                            "legacy_source_fingerprint": CommandSetService._legacy_task_fingerprint(managed_obj),
                            "name": "企图回绑受管任务",
                            "account_id": 1,
                            "trigger_type": "interval",
                            "trigger_config": {"seconds": 600},
                            "messages": [{"content": ".恶意覆盖"}],
                        }
                    ],
                }
            )
            with pytest.raises(CommandSetValidationError, match="受管派生任务"):
                await CommandSetService.import_bundle(db, 1, forged_bundle, dry_run=True)
            with pytest.raises(CommandSetValidationError, match="受管派生任务"):
                await CommandSetService.import_bundle(db, 1, forged_bundle, dry_run=False)
    finally:
        await client.aclose()
        app.dependency_overrides.clear()
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr_c01_c03_c04_c06_full_regressions_and_reconcile_propagation(monkeypatch):
    """CR-C01/C03/C04/C06/C10: 严苛归属校验、窗口外预览与过期 date、发码失败保旧态、提交回滚、受管 run-now、改群/改时/停后即启与全入口对账报错。"""
    from datetime import datetime, timedelta, timezone

    engine, session_factory, client, user_holder, scheduled_jobs = await _setup_env(monkeypatch)
    try:
        # 先在管理员 B (user=2) 下建一个集合，获取他人命令项 ID
        user_holder["id"] = 2
        r_b = await client.post(
            "/api/task-sets",
            json={
                "name": "B私有集合",
                "group_id": 3,
                "is_active": True,
                "items": [
                    {
                        "name": "B项",
                        "default_trigger_type": "interval",
                        "default_trigger_config": {"seconds": 600},
                        "messages": [{"content": ".B"}],
                    }
                ],
                "accounts": [{"account_id": 4, "is_active": True, "offset_minutes": 0}],
            },
        )
        assert r_b.json()["success"] is True
        b_item_id = r_b.json()["data"]["items"][0]["id"]

        # 切回管理员 A (user=1) 测试 CR-C01 全入口拒绝混入他人/非法项 ID
        user_holder["id"] = 1
        # 1a. 不带 task_set_id 预览传入他人 item.id -> 整批拒绝
        r_prev_bad1 = await client.post(
            "/api/task-sets/preview",
            json={
                "is_active": True,
                "items": [
                    {
                        "id": b_item_id,
                        "name": "伪造",
                        "default_trigger_type": "interval",
                        "default_trigger_config": {"seconds": 600},
                        "messages": [{"content": ".x"}],
                    }
                ],
                "accounts": [{"account_id": 1, "is_active": True, "offset_minutes": 0}],
            },
        )
        assert r_prev_bad1.json()["success"] is False

        # 1b. create_set 传入 item.id 或 override.task_set_item_id -> 拒绝
        r_crt_bad = await client.post(
            "/api/task-sets",
            json={
                "name": "非法创建",
                "group_id": 1,
                "items": [
                    {
                        "id": b_item_id,
                        "name": "混入项",
                        "default_trigger_type": "interval",
                        "default_trigger_config": {"seconds": 600},
                        "messages": [{"content": ".x"}],
                    }
                ],
            },
        )
        assert r_crt_bad.json()["success"] is False

        # 2. CR-C03：0 绑定下启用态过期 date 命令项保存必被拒
        past_iso = (datetime.now(timezone.utc) - timedelta(hours=1)).isoformat()
        r_exp0 = await client.post(
            "/api/task-sets",
            json={
                "name": "零绑定过期date",
                "group_id": 1,
                "is_active": True,
                "items": [
                    {
                        "name": "过期一次",
                        "default_trigger_type": "date",
                        "default_trigger_config": {"run_date": past_iso},
                        "messages": [{"content": ".过期"}],
                    }
                ],
                "accounts": [],
            },
        )
        assert r_exp0.json()["success"] is False and "过期" in r_exp0.json()["message"]

        # 3. CR-C03：08:00 cron 配 09:00~10:00 每日窗口 -> 预览返回 next_run_at=None 且明确告警；跨日有效窗口返回窗口内时间
        future_iso = (datetime.now(timezone.utc) + timedelta(days=2)).replace(hour=0, minute=5, second=0, microsecond=0).isoformat()
        r_win_prev = await client.post(
            "/api/task-sets/preview",
            json={
                "is_active": True,
                "items": [
                    {
                        "name": "窗外cron",
                        "default_trigger_type": "cron",
                        "default_trigger_config": {"hour": 8, "minute": 0},
                        "default_daily_window_start": "09:00",
                        "default_daily_window_end": "10:00",
                        "messages": [{"content": ".w"}],
                    },
                    {
                        "name": "跨日窗内cron",
                        "default_trigger_type": "cron",
                        "default_trigger_config": {"hour": 23, "minute": 55},
                        "default_daily_window_start": "23:50",
                        "default_daily_window_end": "00:30",
                        "messages": [{"content": ".cd"}],
                    },
                    {
                        "name": "窗外一次性date",
                        "default_trigger_type": "date",
                        "default_trigger_config": {"run_date": future_iso},
                        "default_daily_window_start": "12:00",
                        "default_daily_window_end": "13:00",
                        "messages": [{"content": ".d"}],
                    },
                ],
                "accounts": [{"account_id": 1, "is_active": True, "offset_minutes": 10}],
            },
        )
        assert r_win_prev.json()["success"] is True
        mat = {c["item_index"]: c for c in r_win_prev.json()["data"]["matrix"]}
        assert mat[0]["next_run_at"] is None and any("窗口外" in w for w in mat[0]["warnings"])
        assert mat[1]["next_run_at"] is not None  # 23:55+10m=00:05 落在平移后的 00:00~00:40 窗内
        assert mat[2]["next_run_at"] is None and any("窗口外" in w for w in mat[2]["warnings"])

        # 4. 正常建集合测试：CR-C01 add_item 带 id 拒 / update_item 路径体冲突拒；改群/改时/停后即启/受管 run-now
        # 给管理员 A 再建第 2 个群用于改群验证
        async with session_factory() as db:
            db.add(Group(id=10, owner_user_id=1, name="A新群", chat_id=-10010, is_active=True))
            await db.commit()

        r_ok = await client.post(
            "/api/task-sets",
            json={
                "name": "完整生命周期集",
                "group_id": 1,
                "is_active": True,
                "items": [
                    {
                        "name": "定时项",
                        "default_trigger_type": "cron",
                        "default_trigger_config": {"hour": 8, "minute": 0},
                        "messages": [{"content": ".初始"}],
                    }
                ],
                "accounts": [{"account_id": 1, "is_active": True, "offset_minutes": 0}],
            },
        )
        assert r_ok.json()["success"] is True
        ts_id = r_ok.json()["data"]["id"]
        a_item_id = r_ok.json()["data"]["items"][0]["id"]
        dt_id = r_ok.json()["data"]["matrix"][0]["derived_task_id"]

        # CR-C01: add_item 带 id 拒；update_item 体 id 与路径冲突拒；带 task_set_id 预览混入 b_item_id 拒
        assert (
            await client.post(
                f"/api/task-sets/{ts_id}/items",
                json={
                    "id": b_item_id,
                    "name": "坏增",
                    "default_trigger_type": "interval",
                    "default_trigger_config": {"seconds": 600},
                    "messages": [{"content": ".x"}],
                },
            )
        ).json()["success"] is False
        assert (
            await client.put(
                f"/api/task-sets/{ts_id}/items/{a_item_id}",
                json={
                    "id": b_item_id,
                    "name": "冲突改",
                    "default_trigger_type": "interval",
                    "default_trigger_config": {"seconds": 600},
                    "messages": [{"content": ".x"}],
                },
            )
        ).json()["success"] is False
        assert (
            await client.post(
                "/api/task-sets/preview",
                json={
                    "task_set_id": ts_id,
                    "items": [
                        {
                            "id": b_item_id,
                            "name": "混入他项",
                            "default_trigger_type": "interval",
                            "default_trigger_config": {"seconds": 600},
                            "messages": [{"content": ".x"}],
                        }
                    ],
                    "accounts": [{"account_id": 1, "is_active": True, "offset_minutes": 0}],
                },
            )
        ).json()["success"] is False

        # 改群 + 改时 + 停后即启 + 受管 run-now
        r_chg_grp = await client.put(f"/api/task-sets/{ts_id}", json={"group_id": 10})
        assert r_chg_grp.json()["success"] is True and r_chg_grp.json()["data"]["group_id"] == 10
        async with session_factory() as db:
            assert (await db.get(Task, dt_id)).group_id == 10

        r_run_active = await client.post(f"/api/tasks/{dt_id}/run-now")
        assert r_run_active.json()["success"] is True and r_run_active.json()["data"]["enqueued_count"] == 1
        # 停用后立即 run-now 被拒，随后立刻启用恢复 Job
        assert (await client.post(f"/api/task-sets/{ts_id}/status", json={"is_active": False})).json()["success"] is True
        assert dt_id not in scheduled_jobs
        assert (await client.post(f"/api/tasks/{dt_id}/run-now")).json()["success"] is False
        assert (await client.post(f"/api/task-sets/{ts_id}/status", json={"is_active": True})).json()["success"] is True
        assert dt_id in scheduled_jobs

        # 5. CR-C03 运行期到期 date：合法到期触发不误杀在途实例，后续 run-now 标 COMPLETED 并拒绝再入队
        soon_iso = (datetime.now(timezone.utc) + timedelta(seconds=30)).isoformat()
        r_add_date = await client.post(
            f"/api/task-sets/{ts_id}/items",
            json={
                "name": "一次性测试",
                "default_trigger_type": "date",
                "default_trigger_config": {"run_date": soon_iso},
                "messages": [{"content": ".once"}],
            },
        )
        assert r_add_date.json()["success"] is True
        date_cell = next(c for c in r_add_date.json()["data"]["matrix"] if c["item_name"] == "一次性测试")
        date_tid = date_cell["derived_task_id"]

        # 模拟到期后由调度器合法触发（allow_due_date_trigger=True）-> 入队成功且 task 收口为 COMPLETED，且在途实例仍存活不被误杀
        from app.services.task_queue_service import TaskQueueService

        async with session_factory() as db:
            dt_obj = await db.get(Task, date_tid)
            dt_obj.trigger_config = json.dumps({"run_date": past_iso})
            await db.commit()

        async with session_factory() as db:
            enq_due = await TaskQueueService.enqueue_for_task(
                db, date_tid, require_active=True, allow_due_date_trigger=True
            )
            await db.commit()
            assert enq_due["enqueued_count"] == 1
            assert enq_due["expired_date_completed"] is True
            q_once = enq_due["items"][0]
            dt_after = await db.get(Task, date_tid)
            assert dt_after.status == TaskStatus.COMPLETED and dt_after.is_active is False
            # 已合法触发的队列实例通过 validate_managed_queue_item_live（绝不误杀！）
            ok_live, _ = await TaskQueueService.validate_managed_queue_item_live(db, q_once)
            assert ok_live is True

        # 已过期一次性任务再次 run-now 被拒
        assert (await client.post(f"/api/tasks/{date_tid}/run-now")).json()["success"] is False

        # 6. CR-C04：send-code 远端失败保旧态（绝不污染为 PENDING_CODE）；成功才切 PENDING_CODE 并停调度；check-status 同步调度
        async def fake_send_code_fail(phone):
            return {"success": False, "message": "Telegram flood"}

        async def fake_send_code_ok(phone):
            return {"success": True, "message": "Code sent"}

        async def fake_check_status_out(sess):
            return {"status": "logged_out", "user_info": None}

        async def fake_check_status_ok(sess):
            return {"status": "active", "user_info": None}

        monkeypatch.setattr("app.services.account_service.telethon_manager.send_code", fake_send_code_fail)
        r_sc_fail = await client.post("/api/accounts/1/send-code")
        assert r_sc_fail.json()["success"] is False
        async with session_factory() as db:
            acc1 = await db.get(Account, 1)
            assert acc1.status == AccountStatus.ACTIVE  # 失败保旧态！
        assert dt_id in scheduled_jobs

        monkeypatch.setattr("app.services.account_service.telethon_manager.send_code", fake_send_code_ok)
        r_sc_ok = await client.post("/api/accounts/1/send-code")
        assert r_sc_ok.json()["success"] is True
        async with session_factory() as db:
            acc1 = await db.get(Account, 1)
            assert acc1.status == AccountStatus.PENDING_CODE
        assert dt_id not in scheduled_jobs

        monkeypatch.setattr("app.services.account_service.telethon_manager.check_status", fake_check_status_ok)
        r_cs_ok = await client.post("/api/accounts/1/check-status")
        assert r_cs_ok.json()["success"] is True
        assert dt_id in scheduled_jobs

        monkeypatch.setattr("app.services.account_service.telethon_manager.check_status", fake_check_status_out)
        r_cs_out = await client.post("/api/accounts/1/check-status")
        assert r_cs_out.json()["success"] is True
        assert dt_id not in scheduled_jobs

        # 恢复账号 1 为已登录用于后续测试
        monkeypatch.setattr("app.services.account_service.telethon_manager.check_status", fake_check_status_ok)
        await client.post("/api/accounts/1/check-status")
        assert dt_id in scheduled_jobs

        # 7. CR-C06 / CR-C10：提交失败回滚保旧配置与旧调度 + accounts/tasks/command_sets 对账失败显式回传 failed_task_ids
        from app.services.task_set_service import TaskSetService

        orig_commit = None

        async def broken_update_commit():
            raise RuntimeError("simulated commit failure")

        async with session_factory() as db:
            orig_commit = db.commit
            monkeypatch.setattr(db, "commit", broken_update_commit)
            with pytest.raises(RuntimeError, match="simulated commit failure"):
                from app.schemas.task_set import TaskSetUpdateRequest

                await TaskSetService.update_set(db, 1, ts_id, TaskSetUpdateRequest(name="不应落库"))
            monkeypatch.setattr(db, "commit", orig_commit)

        async with session_factory() as db:
            ts_after_rb = await TaskSetService.get_owned_set(db, ts_id, 1)
            assert ts_after_rb.name == "完整生命周期集"
        assert dt_id in scheduled_jobs

        # 对账失败在 tasks / accounts / command_sets 全入口均返回 scheduler_sync_failed + failed_task_ids
        orig_add = scheduler_module.add_task_job
        orig_rm = scheduler_module.remove_task_job

        async def boom_add(task):
            raise RuntimeError("sched add boom")

        async def boom_rm(task_id):
            raise RuntimeError("sched rm boom")

        monkeypatch.setattr(scheduler_module, "add_task_job", boom_add)
        r_t_crt_fail = await client.post(
            "/api/tasks",
            json={
                "name": "普通对账失败",
                "trigger_type": "interval",
                "trigger_config": '{"seconds": 600}',
                "message_content": ".m",
                "account_id": 1,
                "group_id": 1,
            },
        )
        assert r_t_crt_fail.json()["success"] is False
        assert r_t_crt_fail.json()["data"]["scheduler_sync_failed"] is True
        created_manual_id = r_t_crt_fail.json()["data"]["task"]["id"]
        assert created_manual_id in r_t_crt_fail.json()["data"]["failed_task_ids"]

        # command-sets import 同样透传 scheduler_sync_failed
        r_cs_imp = await client.post(
            "/api/command-sets/import?dry_run=false",
            json={
                "schema_version": "1.0",
                "pack_name": "sync_fail_pack",
                "defaults": {"group_id": 1},
                "tasks": [
                    {
                        "code": "imp_fail_1",
                        "name": "导入对账失败",
                        "account_id": 1,
                        "trigger_type": "interval",
                        "trigger_config": {"seconds": 600},
                        "messages": [{"content": ".imp"}],
                    }
                ],
            },
        )
        assert r_cs_imp.json()["success"] is False
        assert r_cs_imp.json()["data"]["scheduler_sync_failed"] is True
        assert len(r_cs_imp.json()["data"]["failed_task_ids"]) == 1

        monkeypatch.setattr(scheduler_module, "remove_task_job", boom_rm)
        r_acc_off_fail = await client.put("/api/accounts/1", json={"is_active": False})
        assert r_acc_off_fail.json()["success"] is False
        assert r_acc_off_fail.json()["data"]["scheduler_sync_failed"] is True
        assert dt_id in r_acc_off_fail.json()["data"]["failed_task_ids"]

        monkeypatch.setattr(scheduler_module, "add_task_job", orig_add)
        monkeypatch.setattr(scheduler_module, "remove_task_job", orig_rm)
    finally:
        await client.aclose()
        app.dependency_overrides.clear()
        await engine.dispose()
