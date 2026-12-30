import asyncio
from contextlib import asynccontextmanager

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
from app.models.playbook import Playbook
from app.models.playbook_run import PlaybookRun, PlaybookRunStatus
from app.models.task import Task, TaskStatus
from app.services.account_lock_service import AccountLockService
from app.services.message_engine import InteractiveResult, SendResult
from app.services.playbook_service import PlaybookService
from app.workers.playbook_executor import playbook_executor as global_playbook_executor
from app.workers.task_executor import task_executor as global_task_executor


# 主仓 V2 完整样例（含 2 个任务 + 2 个剧本：dungeon_xiaojigong & pair_dual_cultivation）
V2_FULL_BUNDLE = {
    "schema_version": "1.0",
    "pack_name": "凡人修仙-多小号命令集",
    "defaults": {
        "group_name": "修仙主群",
        "bot_identifier": "@your_xiuxian_bot",
        "normalize_dot_prefix": True,
        "human_verify_keywords": ["自证", "验证码", "举报机器人"],
    },
    "tasks": [
        {
            "code": "daily_cultivation",
            "name": "常规闭关修炼",
            "account_selector": {
                "mode": "by_tags",
                "required_tags": ["挂机号"],
                "exclude_tags": ["休眠"],
                "only_active": True,
            },
            "trigger_type": "interval",
            "trigger_config": {"seconds": 1800},
            "daily_window_start": "07:30",
            "daily_window_end": "23:45",
            "stagger_min_seconds": 12,
            "stagger_max_seconds": 35,
            "conflict_policy": "block_when_busy",
            "skip_duplicate_enqueue": True,
            "send_strategy": "all",
            "normalize_dot_prefix": False,
            "messages": [{"content": ".闭关修炼", "delay_after_min": 0, "delay_after_max": 0}],
        },
        {
            "code": "daily_sect_checkin",
            "name": "宗门与洞府日常收菜",
            "account_selector": {"mode": "by_tags", "required_tags": ["挂机号"]},
            "trigger_type": "cron",
            "trigger_config": {"hour": 8, "minute": 10},
            "stagger_min_seconds": 15,
            "stagger_max_seconds": 40,
            "conflict_policy": "block_when_busy",
            "messages": [
                {"content": ".宗门点卯", "delay_after_min": 3, "delay_after_max": 6},
                {"content": ".宗门传功", "delay_after_min": 3, "delay_after_max": 6},
                {"content": ".掌天瓶 凝液", "delay_after_min": 2, "delay_after_max": 5},
            ],
        },
    ],
    "playbooks": [
        {
            "code": "dungeon_xiaojigong",
            "name": "北冥小极宫 5人队",
            "trigger_type": "manual",
            "exclusive_lock": True,
            "max_lock_ttl_seconds": 900,
            "vars": {},
            "roles": {
                "leader": {
                    "selector": {"mode": "by_tags", "required_tags": ["大号"], "limit": 1, "only_idle": True},
                    "min_count": 1,
                },
                "members": {
                    "selector": {"mode": "by_tags", "required_tags": ["元婴小号"], "limit": 4, "only_idle": True},
                    "min_count": 3,
                },
            },
            "steps": [
                {
                    "id": "create_room",
                    "type": "send_command",
                    "target_role": "leader",
                    "execution_mode": "single",
                    "command": ".开启小极宫",
                    "wait_reply": {
                        "timeout_seconds": 15,
                        "extract_vars": {"room_id": r"(?:房间[号ID]*|编号)[：:\s#]*([A-Za-z0-9_-]+)"},
                        "required_vars": ["room_id"],
                        "failure_keywords": ["冷却", "不足", "已在副本", "正在闭关"],
                    },
                    "on_error": "abort",
                },
                {
                    "id": "members_join",
                    "type": "send_command",
                    "target_role": "members",
                    "execution_mode": "sequential",
                    "command": ".加入小极宫 {{ctx.room_id}}",
                    "delay_between_members": [2.5, 5.0],
                    "wait_reply": {
                        "timeout_seconds": 12,
                        "success_keywords": ["加入成功", "已加入"],
                        "failure_keywords": ["已满", "不存在", "正在闭关", "境界不足"],
                    },
                    "min_success": 3,
                    "on_error": "abort",
                },
                {
                    "id": "enter_dungeon",
                    "type": "send_command",
                    "target_role": "leader",
                    "execution_mode": "single",
                    "command": ".进入小极宫",
                    "wait_reply": {
                        "timeout_seconds": 15,
                        "failure_keywords": ["人数不足", "无法进入", "失败"],
                    },
                    "on_error": "abort",
                },
                {
                    "id": "wait_settle",
                    "type": "wait",
                    "mode": "bot_keyword_or_timeout",
                    "observer_role": "leader",
                    "duration_seconds": 360,
                    "poll_interval_seconds": 15,
                    "keywords": ["副本通关", "副本结算", "挑战失败", "全军覆没"],
                },
            ],
            "on_failure_steps": [
                {
                    "id": "cleanup_disband",
                    "type": "send_command",
                    "target_role": "leader",
                    "execution_mode": "single",
                    "command": ".解散小极宫",
                    "wait_reply": None,
                    "on_error": "continue",
                }
            ],
        },
        {
            "code": "pair_dual_cultivation",
            "name": "双人闭关双修示例",
            "trigger_type": "manual",
            "exclusive_lock": True,
            "max_lock_ttl_seconds": 120,
            "roles": {
                "initiator": {
                    "selector": {"mode": "by_tags", "required_tags": ["大号"], "limit": 1, "only_idle": True},
                    "min_count": 1,
                },
                "partner": {
                    "selector": {"mode": "by_tags", "required_tags": ["道侣号"], "limit": 1, "only_idle": True},
                    "min_count": 1,
                },
            },
            "steps": [
                {
                    "id": "invite",
                    "type": "send_command",
                    "target_role": "initiator",
                    "execution_mode": "single",
                    "command": ".闭关双修",
                    "wait_reply": {"timeout_seconds": 10, "failure_keywords": ["冷却", "失败"]},
                    "on_error": "abort",
                },
                {
                    "id": "accept",
                    "type": "send_command",
                    "target_role": "partner",
                    "execution_mode": "single",
                    "command": ".我愿意",
                    "wait_reply": {"timeout_seconds": 10, "failure_keywords": ["失败", "过期"]},
                    "on_error": "abort",
                },
            ],
            "on_failure_steps": [],
        },
    ],
}


@asynccontextmanager
async def _mock_send_lock(_aid, timeout_seconds=0.5):
    yield "tok-send", asyncio.Event()


@pytest.mark.asyncio
async def test_ac02_ac03_ac10_ac11_api_routes_isolation_and_command_set_import_export(monkeypatch):
    """AC02/AC03/AC10/AC11 & CR-C02/C06/C08/C09：完整 HTTP API 集成与回归验证。"""
    register_models()
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    session_factory = async_sessionmaker(engine, expire_on_commit=False)

    synced_jobs: list[tuple[str, int]] = []

    async def fake_add_task_job(task):
        synced_jobs.append(("add_task", task.id))
        return True

    async def fake_remove_task_job(task_id):
        synced_jobs.append(("rm_task", task_id))
        return True

    async def fake_add_pb_job(pb):
        synced_jobs.append(("add_pb", pb.id))
        return True

    async def fake_remove_pb_job(pb_id):
        synced_jobs.append(("rm_pb", pb_id))
        return True

    monkeypatch.setattr("app.services.task_service.add_task_job", fake_add_task_job)
    monkeypatch.setattr("app.services.task_service.remove_task_job", fake_remove_task_job)
    monkeypatch.setattr("app.services.playbook_service.add_playbook_job", fake_add_pb_job)
    monkeypatch.setattr("app.services.playbook_service.remove_playbook_job", fake_remove_pb_job)
    monkeypatch.setattr("app.api.tasks.async_session_factory", session_factory)
    monkeypatch.setattr("app.api.playbooks.async_session_factory", session_factory)
    monkeypatch.setattr("app.api.tasks.task_executor.account_send_lock", _mock_send_lock)

    async with session_factory() as db:
        u1 = AdminUser(id=1, username="admin1", password_hash="x", is_active=True)
        u2 = AdminUser(id=2, username="admin2", password_hash="x", is_active=True)
        db.add_all([u1, u2])
        db.add_all(
            [
                Account(id=1, owner_user_id=1, name="A1", is_active=True, status=AccountStatus.ACTIVE),
                Account(id=2, owner_user_id=1, name="A2_disabled", is_active=False, status=AccountStatus.ACTIVE),
                Account(id=3, owner_user_id=2, name="B1", is_active=True, status=AccountStatus.ACTIVE),
            ]
        )
        db.add_all(
            [
                Group(id=1, owner_user_id=1, chat_id=-1001, name="修仙主群", is_active=True),
                Group(id=2, owner_user_id=2, chat_id=-1002, name="别人群", is_active=True),
                Group(id=3, owner_user_id=1, chat_id=-1003, name="副本分群", is_active=True),
            ]
        )
        await db.commit()

    current_user_holder = {"user": AdminUser(id=1, username="admin1", password_hash="x", is_active=True)}

    async def override_get_db():
        async with session_factory() as db:
            try:
                yield db
                await db.commit()
            except Exception:
                await db.rollback()
                raise

    async def override_user():
        return current_user_holder["user"]

    app.dependency_overrides[get_db] = override_get_db
    app.dependency_overrides[get_current_admin_user] = override_user

    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            # 1. 账号 tags / custom_vars 维护与 GET /api/accounts/locks 静态路由优先
            r_upd = await client.put(
                "/api/accounts/1",
                json={"tags": ["大号", "挂机号"], "custom_vars": {"realm": "元婴"}},
            )
            assert r_upd.status_code == 200 and r_upd.json()["success"] is True
            assert r_upd.json()["data"]["tags"] == ["大号", "挂机号"]

            async with session_factory() as db:
                await AccountLockService.acquire_locks(db, 1, [1], holder_id=5, ttl_seconds=120)

            assert (await client.get("/api/accounts/locks")).json()["data"]["total"] == 1
            current_user_holder["user"] = AdminUser(id=2, username="admin2", password_hash="x", is_active=True)
            assert (await client.get("/api/accounts/locks")).json()["data"]["total"] == 0
            assert (await client.delete("/api/accounts/1/lock")).json()["success"] is False

            current_user_holder["user"] = AdminUser(id=1, username="admin1", password_hash="x", is_active=True)
            assert (await client.delete("/api/accounts/1/lock")).json()["success"] is True
            assert (await client.get("/api/accounts/locks")).json()["data"]["total"] == 0

            # 2. 多账号任务创建、越权拒绝、PUT 置空（同时创建一个无 code 的暂停历史任务用于 CR-C06 回导测试）
            r_bad_owner = await client.post(
                "/api/tasks",
                json={
                    "name": "越权任务",
                    "group_id": 1,
                    "account_selector": {"mode": "explicit", "account_ids": [3]},
                    "messages": [{"content": ".test"}],
                },
            )
            assert r_bad_owner.json()["success"] is False

            r_create = await client.post(
                "/api/tasks",
                json={
                    "name": "历史无code暂停任务",
                    "group_id": 1,
                    "account_selector": {"mode": "by_tags", "required_tags": ["挂机号"]},
                    "daily_window_start": "08:00",
                    "daily_window_end": "22:00",
                    "messages": [{"content": ".闭关"}],
                },
            )
            assert r_create.json()["success"] is True
            tid = r_create.json()["data"]["id"]
            assert r_create.json()["data"]["normalize_dot_prefix"] is False

            # PUT 显式置空可空字段（R07）
            r_clear_win = await client.put(
                f"/api/tasks/{tid}",
                json={"daily_window_start": None, "daily_window_end": None},
            )
            assert r_clear_win.json()["data"]["daily_window_start"] is None

            # 暂停该历史无 code 任务（status=paused, is_active=True）
            r_pause = await client.post(f"/api/tasks/{tid}/pause")
            assert r_pause.json()["success"] is True and r_pause.json()["data"]["status"] == "paused"

            # 3. CR-C02：test-send 拦截已停用账号，且批内第 1 条发出后若账号被停用，第 2 条立即拦截 0 发送
            r_test_disabled = await client.post(
                "/api/tasks/test-send",
                json={"account_id": 2, "group_id": 1, "message_content": ".hi"},
            )
            assert r_test_disabled.json()["success"] is False
            assert "停用" in r_test_disabled.json()["message"]

            test_sent_msgs: list[str] = []

            class _DummyBatch:
                async def __aenter__(self):
                    return self

                async def __aexit__(self, *a):
                    return False

            async def send_and_disable_after_first(account, group, content, **kwargs):
                test_sent_msgs.append(content)
                async with session_factory() as db:
                    a = await db.get(Account, account.id)
                    a.is_active = False
                    await db.commit()
                return SendResult(success=True, message_id=1, execution_time_ms=1.0)

            monkeypatch.setattr("app.api.tasks.message_engine.batch_session", lambda acc: _DummyBatch())
            monkeypatch.setattr("app.api.tasks.message_engine.send", send_and_disable_after_first)
            r_test_mid = await client.post(
                "/api/tasks/test-send",
                json={
                    "account_id": 1,
                    "group_id": 1,
                    "messages": [{"content": ".first"}, {"content": ".second"}],
                },
            )
            assert r_test_mid.json()["success"] is False
            assert test_sent_msgs == [".first"]  # 第 2 条被批内复核拦截 0 发送
            # 恢复账号 1
            async with session_factory() as db:
                (await db.get(Account, 1)).is_active = True
                await db.commit()

            # 4. AC11 / CR-05 / CR-C06：完整 V2 样例（2 任务 + 2 剧本）导入导出与边界
            # (a) 拒绝包装体与空白 code
            assert (
                await client.post("/api/command-sets/import", json={"bundle": V2_FULL_BUNDLE, "dry_run": True})
            ).status_code == 422

            blank_code_bundle = {
                "schema_version": "1.0",
                "pack_name": "blank",
                "defaults": {"group_name": "修仙主群"},
                "tasks": [{"code": "   ", "name": "x", "account_id": 1, "messages": [{"content": ".a"}]}],
                "playbooks": [],
            }
            assert (await client.post("/api/command-sets/import?dry_run=true", json=blank_code_bundle)).status_code == 422

            # (b) CR-C06：条目指定 group_name 必须压过 defaults.group_id
            group_prio_bundle = {
                "schema_version": "1.0",
                "pack_name": "group-prio",
                "defaults": {"group_id": 1},
                "tasks": [
                    {
                        "code": "task_sub_group",
                        "name": "分群任务",
                        "group_name": "副本分群",
                        "account_id": 1,
                        "messages": [{"content": ".sub"}],
                    }
                ],
                "playbooks": [],
            }
            r_gp = await client.post("/api/command-sets/import?dry_run=false", json=group_prio_bundle)
            assert r_gp.json()["success"] is True
            async with session_factory() as db:
                t_sub = (await db.execute(select(Task).where(Task.code == "task_sub_group"))).scalar_one()
                assert t_sub.group_id == 3  # 精准命中“副本分群”(id=3) 而非 defaults.group_id=1

            # (c) 完整 V2 样例 dry_run=true 纯只读预览
            synced_jobs.clear()
            r_dry = await client.post("/api/command-sets/import?dry_run=true", json=V2_FULL_BUNDLE)
            assert r_dry.status_code == 200 and r_dry.json()["success"] is True
            dry_data = r_dry.json()["data"]
            assert dry_data["tasks_created"] == 2
            assert dry_data["playbooks_created"] == 2
            assert synced_jobs == []

            # (d) CR-C09：真实写入中途异常回滚（写入第 2 个剧本时抛错 -> 第 1/2 任务与第 1 剧本全回滚，调度器零脏 job）
            orig_pb_create = PlaybookService.create
            pb_create_calls = {"n": 0}

            async def failing_second_pb_create(db, owner_user_id, *, sync_scheduler=True, **kwargs):
                pb_create_calls["n"] += 1
                if pb_create_calls["n"] == 2:
                    raise RuntimeError("Simulated DB crash on 2nd playbook write")
                return await orig_pb_create(db, owner_user_id, sync_scheduler=sync_scheduler, **kwargs)

            monkeypatch.setattr(PlaybookService, "create", staticmethod(failing_second_pb_create))
            r_mid_fail = await client.post("/api/command-sets/import?dry_run=false", json=V2_FULL_BUNDLE)
            assert r_mid_fail.json()["success"] is False
            assert synced_jobs == []
            async with session_factory() as db:
                assert len((await db.execute(select(Playbook))).scalars().all()) == 0
                assert (
                    await db.execute(select(Task).where(Task.code == "daily_cultivation"))
                ).scalar_one_or_none() is None

            # 恢复 PlaybookService.create
            monkeypatch.setattr(PlaybookService, "create", staticmethod(orig_pb_create))

            # (e) 完整 V2 样例正式导入 -> 2 任务 + 2 剧本提交后刷新调度
            r_imp = await client.post("/api/command-sets/import?dry_run=false", json=V2_FULL_BUNDLE)
            assert r_imp.status_code == 200 and r_imp.json()["success"] is True
            assert r_imp.json()["data"]["tasks_created"] == 2
            assert r_imp.json()["data"]["playbooks_created"] == 2
            assert len(synced_jobs) >= 2

            # (f) CR-C06 & CR-C09：
            #     1) 异源普通 code 携带数字 id=tid -> 绝不覆盖本地无 code 旧任务 tid，必须新建任务；
            #     2) 异源同号 legacy_task_id 指纹不匹配或缺失指纹或普通 code 挂 legacy_task_id -> 均拒绝；
            #     3) 导出后正式回导同库（dry_run=false）：总任务数/剧本数不变，且原暂停任务 tid 仍保持 paused / is_active=False 不复活！
            foreign_normal_with_id = {
                "schema_version": "1.0",
                "pack_name": "foreign-env",
                "defaults": {"group_name": "修仙主群"},
                "tasks": [
                    {
                        "id": tid,
                        "code": "foreign_daily_should_not_overwrite",
                        "name": "异源普通任务",
                        "group_name": "副本分群",
                        "account_id": 1,
                        "messages": [{"content": ".异源消息"}],
                    }
                ],
                "playbooks": [],
            }
            r_foreign_norm = await client.post(
                "/api/command-sets/import?dry_run=false", json=foreign_normal_with_id
            )
            assert r_foreign_norm.json()["success"] is True
            assert r_foreign_norm.json()["data"]["tasks_created"] == 1
            assert r_foreign_norm.json()["data"]["tasks_updated"] == 0
            async with session_factory() as db:
                legacy_untouched = await db.get(Task, tid)
                assert legacy_untouched.code is None
                assert legacy_untouched.name == "历史无code暂停任务"
                assert legacy_untouched.group_id == 1
                assert legacy_untouched.status == TaskStatus.PAUSED

            # 异源同 ID 历史任务：指纹不匹配 / 缺失指纹 / 普通 code 携带 legacy_task_id -> 均拒绝
            for bad_legacy_item in [
                {
                    "code": f"legacy_task_{tid}",
                    "legacy_task_id": tid,
                    "legacy_source_fingerprint": "0000deadbeef0000",
                    "name": "异源旧任务",
                    "account_id": 1,
                    "messages": [{"content": ".bad"}],
                },
                {
                    "code": f"legacy_task_{tid}",
                    "legacy_task_id": tid,
                    "name": "缺指纹旧任务",
                    "account_id": 1,
                    "messages": [{"content": ".bad"}],
                },
                {
                    "code": "normal_code_hijack",
                    "legacy_task_id": tid,
                    "legacy_source_fingerprint": "any",
                    "name": "普通code借壳",
                    "account_id": 1,
                    "messages": [{"content": ".bad"}],
                },
            ]:
                r_bad_leg = await client.post(
                    "/api/command-sets/import?dry_run=false",
                    json={
                        "schema_version": "1.0",
                        "pack_name": "bad-legacy",
                        "defaults": {"group_name": "修仙主群"},
                        "tasks": [bad_legacy_item],
                        "playbooks": [],
                    },
                )
                assert r_bad_leg.json()["success"] is False

            async with session_factory() as db:
                task_count_before = len((await db.execute(select(Task).where(Task.owner_user_id == 1))).scalars().all())
                pb_count_before = len((await db.execute(select(Playbook).where(Playbook.owner_user_id == 1))).scalars().all())

            r_exp = await client.get("/api/command-sets/export")
            assert r_exp.status_code == 200 and r_exp.json()["success"] is True
            exported = r_exp.json()["data"]
            assert exported["schema_version"] == "1.0"
            assert len(exported["tasks"]) == task_count_before
            assert len(exported["playbooks"]) == pb_count_before
            # 确认普通带 code 任务不导出 id / legacy_task_id，历史无 code 任务携带 legacy_task_id 与同源指纹
            coded_exported = next(t for t in exported["tasks"] if t["code"] == "daily_cultivation")
            assert "id" not in coded_exported and "legacy_task_id" not in coded_exported
            legacy_exported = next(t for t in exported["tasks"] if t.get("legacy_task_id") == tid)
            assert legacy_exported.get("legacy_source_fingerprint")

            r_reimp_apply = await client.post("/api/command-sets/import?dry_run=false", json=exported)
            assert r_reimp_apply.json()["success"] is True
            assert r_reimp_apply.json()["data"]["tasks_created"] == 0
            assert r_reimp_apply.json()["data"]["tasks_updated"] == 0
            assert r_reimp_apply.json()["data"]["tasks_skipped"] == task_count_before
            assert r_reimp_apply.json()["data"]["playbooks_created"] == 0
            assert r_reimp_apply.json()["data"]["playbooks_updated"] == pb_count_before
            assert r_reimp_apply.json()["data"]["playbooks_skipped"] == 0

            async with session_factory() as db:
                assert len((await db.execute(select(Task).where(Task.owner_user_id == 1))).scalars().all()) == task_count_before
                paused_after = await db.get(Task, tid)
                assert paused_after.status == TaskStatus.PAUSED
                assert paused_after.is_active is False

            # (f2) CR-C08：Task POST / PUT 非法 cron 触发器（hour=99）在提交前拦截回滚，DB 与旧调度均不变
            synced_jobs.clear()
            r_bad_task_post = await client.post(
                "/api/tasks",
                json={
                    "name": "非法定时任务",
                    "group_id": 1,
                    "account_id": 1,
                    "trigger_type": "cron",
                    "trigger_config": '{"hour": 99}',
                    "messages": [{"content": ".bad"}],
                },
            )
            assert r_bad_task_post.json()["success"] is False
            assert synced_jobs == []

            async with session_factory() as db:
                active_task = (
                    await db.execute(select(Task).where(Task.code == "daily_cultivation"))
                ).scalar_one()
                active_tid = active_task.id
                orig_t_name = active_task.name
                orig_t_type = active_task.trigger_type
                orig_t_cfg = active_task.trigger_config

            r_bad_task_put = await client.put(
                f"/api/tasks/{active_tid}",
                json={
                    "name": "不应落库的任务名",
                    "trigger_type": "cron",
                    "trigger_config": '{"hour": 99}',
                },
            )
            assert r_bad_task_put.json()["success"] is False
            assert synced_jobs == []  # 未触发 rm_task / add_task，旧调度完全未丢失
            async with session_factory() as db:
                t_after_bad = await db.get(Task, active_tid)
                assert t_after_bad.name == orig_t_name
                assert t_after_bad.trigger_type == orig_t_type
                assert t_after_bad.trigger_config == orig_t_cfg

            # (g) CR-C08：PUT /api/playbooks/{id} 含非法清理正则或非法触发器返回错误后，DB 原主步骤与触发器完全未被半改
            async with session_factory() as db:
                pb_obj = (await db.execute(select(Playbook).where(Playbook.code == "dungeon_xiaojigong"))).scalar_one()
                pb_id = pb_obj.id
                orig_steps_json = pb_obj.steps_json
                orig_trigger_type = pb_obj.trigger_type

            r_bad_pb_upd = await client.put(
                f"/api/playbooks/{pb_id}",
                json={
                    "steps": [
                        {
                            "id": "mutated_step",
                            "type": "send_command",
                            "target_role": "leader",
                            "command": ".不应落库",
                        }
                    ],
                    "on_failure_steps": [
                        {
                            "id": "bad_cleanup",
                            "type": "send_command",
                            "target_role": "leader",
                            "command": ".清理",
                            "wait_reply": {
                                "extract_vars": {"bad": "(a+)+b"}  # 高危 ReDoS 正则
                            },
                        }
                    ],
                },
            )
            assert r_bad_pb_upd.json()["success"] is False

            r_bad_trig = await client.put(
                f"/api/playbooks/{pb_id}",
                json={
                    "name": "不应落库的名称",
                    "trigger_type": "cron",
                    "trigger_config": '{"hour": 99}',  # 非法 cron 小时
                },
            )
            assert r_bad_trig.json()["success"] is False

            async with session_factory() as db:
                pb_check = await db.get(Playbook, pb_id)
                assert pb_check.steps_json == orig_steps_json
                assert pb_check.trigger_type == orig_trigger_type
                assert pb_check.name == "北冥小极宫 5人队"

            # (h) CR-C09：恢复 HTTP 静态路由与正则接口断言（GET /api/playbooks/runs、POST /api/playbooks/test-regex、POST /api/playbooks/runs/{id}/cancel）
            r_regex_ok = await client.post(
                "/api/playbooks/test-regex",
                json={
                    "sample_text": "房间已创建，房间号：AB-7788",
                    "extract_vars": {"room_id": r"房间号[：:\s]*([A-Za-z0-9_-]+)"},
                    "required_vars": ["room_id"],
                },
            )
            assert r_regex_ok.status_code == 200 and r_regex_ok.json()["success"] is True
            assert r_regex_ok.json()["data"]["matched_status"] == "success"
            assert r_regex_ok.json()["data"]["extracted_vars"] == {"room_id": "AB-7788"}

            r_regex_bad = await client.post(
                "/api/playbooks/test-regex",
                json={
                    "sample_text": "aaaa!",
                    "extract_vars": {"bad": "(a+)+b"},
                },
            )
            assert r_regex_bad.status_code == 200 and r_regex_bad.json()["success"] is True
            assert r_regex_bad.json()["data"]["matched_status"] == "error"

            # 创建一条含运行中状态和独占锁的剧本运行，验证 GET /api/playbooks/runs 与 POST /api/playbooks/runs/{id}/cancel + 跨管理员隔离
            async with session_factory() as db:
                run_row = PlaybookRun(
                    playbook_id=pb_id,
                    owner_user_id=1,
                    snapshot_json="{}",
                    status=PlaybookRunStatus.RUNNING,
                )
                db.add(run_row)
                await db.flush()
                run_id = run_row.id
                ok_lock, lock_tok, _ = await AccountLockService.acquire_locks(
                    db, 1, [1], holder_id=run_id, ttl_seconds=120
                )
                assert ok_lock is True and lock_tok
                run_row.lock_token = lock_tok
                await db.commit()

            r_runs_u1 = await client.get("/api/playbooks/runs")
            assert r_runs_u1.status_code == 200 and r_runs_u1.json()["success"] is True
            assert any(item["id"] == run_id for item in r_runs_u1.json()["data"]["items"])

            # 跨管理员隔离：admin2 既查不到 admin1 的 runs，也无法 cancel admin1 的 run
            current_user_holder["user"] = AdminUser(id=2, username="admin2", password_hash="x", is_active=True)
            assert (await client.get("/api/playbooks/runs")).json()["data"]["total"] == 0
            assert (await client.post(f"/api/playbooks/runs/{run_id}/cancel")).json()["success"] is False

            # 切回 admin1 紧急中止并验证解锁 + CANCELLED
            current_user_holder["user"] = AdminUser(id=1, username="admin1", password_hash="x", is_active=True)
            r_cancel_http = await client.post(f"/api/playbooks/runs/{run_id}/cancel")
            assert r_cancel_http.status_code == 200 and r_cancel_http.json()["success"] is True
            assert (await client.get("/api/accounts/locks")).json()["data"]["total"] == 0
            async with session_factory() as db:
                r_cancelled = await db.get(PlaybookRun, run_id)
                assert r_cancelled.status == PlaybookRunStatus.CANCELLED

            # (i) CR-C09：共享可控异步锁验证同账号剧本执行与 POST /api/tasks/test-send 串行互斥（无真实 Redis）
            account_locks: dict[int, asyncio.Lock] = {}

            @asynccontextmanager
            async def shared_in_memory_send_lock(account_id: int, timeout_seconds: float = 5.0):
                lock = account_locks.setdefault(account_id, asyncio.Lock())
                acquired = False
                try:
                    await asyncio.wait_for(lock.acquire(), timeout=max(timeout_seconds, 0.01))
                    acquired = True
                except TimeoutError:
                    yield None, asyncio.Event()
                    return
                try:
                    yield f"mem-lock-{account_id}", asyncio.Event()
                finally:
                    if acquired and lock.locked():
                        lock.release()

            monkeypatch.setattr(global_task_executor, "account_send_lock", shared_in_memory_send_lock)
            monkeypatch.setattr(
                "app.workers.playbook_executor.rate_limiter.check_all",
                lambda _a, _g: asyncio.sleep(0, result={"allowed": True, "reason": ""}),
            )

            # 创建仅使用账号 1 的测试剧本
            async with session_factory() as db:
                pb_race = Playbook(
                    owner_user_id=1,
                    code="pb_lock_contention",
                    name="发信锁竞争验证",
                    group_id=1,
                    bot_identifier="@game_bot",
                    trigger_type="manual",
                    exclusive_lock=True,
                    max_lock_ttl_seconds=120,
                    roles_json='{"leader": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1}}',
                    steps_json='[{"id":"s1","type":"send_command","target_role":"leader","execution_mode":"single","command":".占锁","wait_reply":{"timeout_seconds":5},"on_error":"abort"}]',
                    on_failure_steps_json="[]",
                )
                db.add(pb_race)
                await db.commit()
                pb_race_id = pb_race.id

            pb_entered_send = asyncio.Event()
            pb_release_send = asyncio.Event()
            concurrent_test_sends: list[str] = []

            async def _holding_pb_send(account, group, content, **kwargs):
                pb_entered_send.set()
                await pb_release_send.wait()
                return InteractiveResult(success=True, status="success", sent_message_id=501, bot_reply_text="ok")

            async def _record_test_send(account, group, content, **kwargs):
                concurrent_test_sends.append(content)
                return SendResult(success=True, message_id=502, execution_time_ms=1.0)

            monkeypatch.setattr("app.workers.playbook_executor.message_engine.send_and_wait_reply", _holding_pb_send)
            monkeypatch.setattr("app.api.tasks.message_engine.send", _record_test_send)

            run_race = await global_playbook_executor.trigger_run(
                pb_race_id, 1, session_factory, wait_completion=False
            )
            await asyncio.wait_for(pb_entered_send.wait(), timeout=2.0)

            # 剧本正持有账号 1 的共享发信锁，此时 test-send 必被阻塞拒绝（0 并发发送）
            r_blocked_ts = await client.post(
                "/api/tasks/test-send",
                json={"account_id": 1, "group_id": 1, "message_content": ".不应并发发出"},
            )
            assert r_blocked_ts.json()["success"] is False
            assert concurrent_test_sends == []

            # 放行剧本完成并释放共享发信锁后，test-send 立即成功
            pb_release_send.set()
            bg_race = global_playbook_executor._running_tasks.get(run_race.id)
            if bg_race:
                await bg_race
            r_after_ts = await client.post(
                "/api/tasks/test-send",
                json={"account_id": 1, "group_id": 1, "message_content": ".释放后发送"},
            )
            assert r_after_ts.json()["success"] is True
            assert concurrent_test_sends == [".释放后发送"]

            # (j) 跨管理员隔离
            current_user_holder["user"] = AdminUser(id=2, username="admin2", password_hash="x", is_active=True)
            r_cross = await client.post("/api/command-sets/import?dry_run=true", json=V2_FULL_BUNDLE)
            assert r_cross.json()["success"] is False
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()
