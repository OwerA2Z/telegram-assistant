from contextlib import asynccontextmanager
import json

import httpx
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.security import get_current_admin_user
from app.db.base import Base
from app.db.session import get_db
from app.main import app
from app.models.account import Account, AccountStatus
from app.models.admin_user import AdminUser
from app.models.group import Group
from app.models.playbook import Playbook
from app.models.task import Task, TaskStatus, TriggerType
from app.models.task_set import TaskSet
from app.schemas.command_set import CommandSetBundleV1
from app.services.command_set_service import CommandSetService, CommandSetValidationError
from app.services.playbook_output_template_service import (
    PlaybookOutputTemplateService,
    parse_playbook_mounts,
)
from app.services.playbook_service import PlaybookService
from app.services.task_service import TaskService
from app.workers import scheduler as scheduler_module


@asynccontextmanager
async def _api_env():
    engine = create_async_engine("sqlite+aiosqlite:///:memory:", echo=False)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)

    async with factory() as db:
        admin = AdminUser(username="reimp_admin", password_hash="x", is_active=True)
        db.add(admin)
        await db.flush()

        g_default = Group(
            owner_user_id=admin.id,
            chat_id=-1001001,
            name="修仙",
            is_active=True,
        )
        g_custom = Group(
            owner_user_id=admin.id,
            chat_id=-1002002,
            name="自用私密群",
            is_active=True,
        )
        a1 = Account(
            owner_user_id=admin.id,
            name="主号A",
            phone="+8613800001111",
            status=AccountStatus.ACTIVE,
            is_active=True,
            tags_json=json.dumps(["大号", "主号"], ensure_ascii=False),
        )
        a2 = Account(
            owner_user_id=admin.id,
            name="小号B",
            phone="+8613800002222",
            status=AccountStatus.ACTIVE,
            is_active=True,
            tags_json=json.dumps(["小号"], ensure_ascii=False),
        )
        db.add_all([g_default, g_custom, a1, a2])
        await db.flush()
        ts1 = TaskSet(
            owner_user_id=admin.id,
            name="副本小队集合",
            group_id=g_custom.id,
            is_active=True,
        )
        db.add(ts1)
        await db.flush()
        await db.commit()
        ids = {
            "admin_id": admin.id,
            "default_group_id": g_default.id,
            "custom_group_id": g_custom.id,
            "a1_id": a1.id,
            "a2_id": a2.id,
            "ts1_id": ts1.id,
        }

    async def override_get_db():
        async with factory() as session:
            yield session

    async def override_current_user():
        return AdminUser(id=ids["admin_id"], username="reimp_admin", password_hash="x", is_active=True)

    app.dependency_overrides[get_db] = override_get_db
    app.dependency_overrides[get_current_admin_user] = override_current_user
    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            yield client, factory, ids
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()


@pytest.mark.asyncio
async def test_ac01_preserve_existing_playbook_runtime_config_and_skip_scheduler(monkeypatch):
    """AC01：默认及显式 preserve 模式重导已有剧本时保留全部运行配置与名称，仅升级逻辑，且零调度器调用。"""
    pb_sync_calls: list[int] = []
    reconcile_calls: list[list[int]] = []

    async def fake_pb_sync(pb):
        pb_sync_calls.append(pb.id)

    async def fake_reconcile(task_ids, **kwargs):
        reconcile_calls.append(list(task_ids))
        return scheduler_module.ReconcileResult(ok=True, reconciled_task_ids=list(task_ids))

    monkeypatch.setattr(PlaybookService, "sync_scheduler_job", staticmethod(fake_pb_sync))
    monkeypatch.setattr("app.workers.scheduler.reconcile_task_jobs", fake_reconcile)

    async with _api_env() as (client, factory, ids):
        async with factory() as db:
            tpl = await PlaybookOutputTemplateService.create(
                db,
                ids["admin_id"],
                code="warm_local",
                name="本地预热模板",
                description="",
                template_type="pre_send_warmup",
                default_mount_point="before_first_send",
                config={"pre_send_command": ".唤醒"},
            )
            pb = await PlaybookService.create(
                db,
                owner_user_id=ids["admin_id"],
                sync_scheduler=False,
                code="pb_daily_dungeon",
                name="我的自定义日常副本",
                description="旧版说明",
                group_id=ids["custom_group_id"],
                bot_identifier="@my_custom_bot",
                trigger_type="cron",
                trigger_config={"hour": 19, "minute": 45},
                daily_window_start="08:00",
                daily_window_end="22:00",
                schedule_run_count=3,
                schedule_run_interval_seconds=90,
                schedule_continue_on_error=True,
                quota_period="daily",
                quota_max_runs=3,
                quota_reset_time="06:00",
                quota_week_start_day=2,
                is_active=False,
                exclusive_lock=False,
                max_lock_ttl_seconds=900,
                cancel_queued_conflict_tasks=True,
                normalize_dot_prefix=False,
                human_verify_keywords=["自定义风控"],
                vars={"stake": 50000, "custom_local_only": "keep_me"},
                roles={
                    "leader": {
                        "selector": {"mode": "explicit", "account_ids": [ids["a1_id"]]},
                        "min_count": 1,
                    },
                    "member": {
                        "selector": {"mode": "by_task_set", "task_set_id": ids["ts1_id"]},
                        "min_count": 1,
                    },
                },
                steps=[
                    {"id": "s1", "type": "send_command", "target_role": "leader", "command": ".旧命令"}
                ],
                on_failure_steps=[
                    {"id": "c1", "type": "send_command", "target_role": "leader", "command": ".旧清理"}
                ],
                output_template_mounts=[
                    {"template_id": tpl.id, "mount_point": "before_first_send", "enabled": True}
                ],
            )
            await db.commit()
            pb_id = pb.id
            tpl_id = tpl.id

        template_bundle = {
            "schema_version": "1.0",
            "pack_name": "official-v2",
            "defaults": {"group_name": "修仙", "bot_identifier": "@template_bot"},
            "tasks": [],
            "playbooks": [
                {
                    "code": "pb_daily_dungeon",
                    "name": "官方模板名称（不应覆盖）",
                    "description": "新版说明 v2",
                    "group_name": "修仙",
                    "bot_identifier": "@template_bot",
                    "trigger_type": "manual",
                    "trigger_config": {},
                    "daily_window_start": "09:00",
                    "daily_window_end": "18:00",
                    "schedule_run_count": 1,
                    "schedule_run_interval_seconds": 60,
                    "schedule_continue_on_error": False,
                    "quota_period": "none",
                    "quota_max_runs": None,
                    "is_active": True,
                    "exclusive_lock": True,
                    "max_lock_ttl_seconds": 600,
                    "cancel_queued_conflict_tasks": False,
                    "normalize_dot_prefix": True,
                    "human_verify_keywords": ["自证"],
                    "vars": {"stake": 10000},
                    "roles": {
                        "leader": {"selector": {"mode": "by_tags", "required_tags": ["大号"]}, "min_count": 1},
                        "member": {"selector": {"mode": "by_tags", "required_tags": ["小号"]}, "min_count": 1},
                    },
                    "steps": [
                        {"id": "s1", "type": "send_command", "target_role": "leader", "command": ".新命令 v2"},
                        {"id": "s2", "type": "send_command", "target_role": "member", "command": ".队员跟进 v2"},
                    ],
                    "on_failure_steps": [
                        {"id": "c1", "type": "send_command", "target_role": "leader", "command": ".新清理 v2"}
                    ],
                    "output_template_mounts": [],
                }
            ],
        }

        # 1) 不传 conflict_mode 的 dry_run 预览（默认 preserve）
        r_dry = await client.post("/api/command-sets/import?dry_run=true", json=template_bundle)
        assert r_dry.status_code == 200 and r_dry.json()["success"] is True
        dry_data = r_dry.json()["data"]
        assert dry_data["conflict_mode"] == "preserve"
        assert dry_data["playbooks_created"] == 0
        assert dry_data["playbooks_updated"] == 1
        assert dry_data["playbooks_skipped"] == 0
        assert len(dry_data["items"]) == 1
        assert dry_data["items"][0]["action"] == "update"
        assert dry_data["items"][0]["name"] == "我的自定义日常副本"
        assert set(dry_data["items"][0]["preserved_fields"]) >= {
            "name",
            "schedule",
            "roles",
            "group_bot",
            "is_active",
            "quota",
            "vars",
            "lock_policy",
            "output_template_mounts",
        }
        assert pb_sync_calls == []

        # 2) 不传 conflict_mode 正式导入 + 显式 conflict_mode=preserve 二次幂等导入
        for query in ("?dry_run=false", "?dry_run=false&conflict_mode=preserve"):
            r_apply = await client.post(f"/api/command-sets/import{query}", json=template_bundle)
            assert r_apply.status_code == 200 and r_apply.json()["success"] is True
            data = r_apply.json()["data"]
            assert data["conflict_mode"] == "preserve"
            assert data["playbooks_updated"] == 1
            assert data["playbooks_created"] == 0
            assert data["playbooks_skipped"] == 0
            assert data["items"][0]["id"] == pb_id
            assert data["items"][0]["action"] == "update"

        assert pb_sync_calls == []
        assert reconcile_calls == []

        async with factory() as db:
            pb_after = await db.get(Playbook, pb_id)
            assert pb_after is not None
            # 运行配置与名称全部完整保留
            assert pb_after.name == "我的自定义日常副本"
            assert pb_after.group_id == ids["custom_group_id"]
            assert pb_after.bot_identifier == "@my_custom_bot"
            assert pb_after.trigger_type == "cron"
            assert json.loads(pb_after.trigger_config) == {"hour": 19, "minute": 45}
            assert pb_after.daily_window_start == "08:00"
            assert pb_after.daily_window_end == "22:00"
            assert pb_after.schedule_run_count == 3
            assert pb_after.schedule_run_interval_seconds == 90
            assert pb_after.schedule_continue_on_error is True
            assert pb_after.is_active is False
            assert pb_after.quota_period == "daily"
            assert pb_after.quota_max_runs == 3
            assert pb_after.quota_reset_time == "06:00"
            assert pb_after.quota_week_start_day == 2
            assert pb_after.exclusive_lock is False
            assert pb_after.max_lock_ttl_seconds == 900
            assert pb_after.cancel_queued_conflict_tasks is True
            assert pb_after.normalize_dot_prefix is False
            assert json.loads(pb_after.human_verify_keywords_json) == ["自定义风控"]
            assert json.loads(pb_after.roles_json)["leader"]["selector"] == {
                "mode": "explicit",
                "account_ids": [ids["a1_id"]],
            }
            assert json.loads(pb_after.roles_json)["member"]["selector"]["mode"] == "by_task_set"
            assert json.loads(pb_after.roles_json)["member"]["selector"]["task_set_id"] == ids["ts1_id"]
            assert json.loads(pb_after.vars_json) == {
                "stake": 50000,
                "custom_local_only": "keep_me",
            }
            assert parse_playbook_mounts(pb_after.output_template_mounts_json) == [
                {"template_id": tpl_id, "mount_point": "before_first_send", "enabled": True}
            ]
            # 模板逻辑与描述已升级
            assert pb_after.description == "新版说明 v2"
            steps_after = json.loads(pb_after.steps_json)
            assert [s["command"] for s in steps_after] == [".新命令 v2", ".队员跟进 v2"]
            cleanup_after = json.loads(pb_after.on_failure_steps_json)
            assert [s["command"] for s in cleanup_after] == [".新清理 v2"]


@pytest.mark.asyncio
async def test_ac02_preserve_merges_roles_vars_and_validates_mounts_and_roles_consistency(monkeypatch):
    """AC02 & R-IMP-01/R-IMP-03：新增角色补入提醒、变量按键合并、无新增角色不误触历史 explicit、本地挂载展开 dry_run 与 apply 一致拦截。"""
    pb_sync_calls: list[int] = []

    async def fake_pb_sync(pb):
        pb_sync_calls.append(pb.id)

    monkeypatch.setattr(PlaybookService, "sync_scheduler_job", staticmethod(fake_pb_sync))

    async with _api_env() as (client, factory, ids):
        async with factory() as db:
            frag_tpl = await PlaybookOutputTemplateService.create(
                db,
                ids["admin_id"],
                code="frag_conflict_check",
                name="冲突检测片段",
                description="",
                template_type="step_snippet",
                default_mount_point="after_steps",
                config={
                    "steps": [
                        {
                            "id": "frag_reserved_id",
                            "type": "send_command",
                            "target_group": "party",
                            "command": ".收尾",
                        }
                    ]
                },
            )
            pb = await PlaybookService.create(
                db,
                owner_user_id=ids["admin_id"],
                sync_scheduler=False,
                code="pb_merge_check",
                name="合并测试剧本",
                group_id=ids["custom_group_id"],
                vars={"stake": 50000},
                roles={
                    "leader": {
                        "selector": {"mode": "explicit", "account_ids": [ids["a1_id"]]},
                        "min_count": 1,
                    }
                },
                steps=[
                    {
                        "id": "s1",
                        "type": "send_command",
                        "target_role": "leader",
                        "command": ".初始",
                        "save_success_accounts_to": "party",
                    }
                ],
                output_template_mounts=[
                    {"template_id": frag_tpl.id, "mount_point": "after_steps", "enabled": True}
                ],
            )
            await db.commit()
            pb_id = pb.id

        # 1) 新版新增角色 helper 与变量 retry_limit，同时尝试覆盖 stake=20000
        upgrade_bundle = {
            "schema_version": "1.0",
            "pack_name": "merge-v2",
            "defaults": {"group_name": "修仙"},
            "tasks": [],
            "playbooks": [
                {
                    "code": "pb_merge_check",
                    "name": "模板新名",
                    "description": "新增助战角色",
                    "vars": {"stake": 20000, "retry_limit": 5},
                    "roles": {
                        "leader": {"selector": {"mode": "by_tags", "required_tags": ["大号"]}, "min_count": 1},
                        "helper": {"selector": {"mode": "by_tags", "required_tags": ["小号"]}, "min_count": 1},
                    },
                    "steps": [
                        {
                            "id": "s1",
                            "type": "send_command",
                            "target_role": "leader",
                            "command": ".开团",
                            "save_success_accounts_to": "party",
                        },
                        {"id": "s2", "type": "send_command", "target_role": "helper", "command": ".助战"},
                    ],
                }
            ],
        }
        r_dry = await client.post("/api/command-sets/import?dry_run=true", json=upgrade_bundle)
        assert r_dry.status_code == 200 and r_dry.json()["success"] is True
        assert any("helper" in w for w in r_dry.json()["data"]["warnings"])

        r_apply = await client.post("/api/command-sets/import?dry_run=false", json=upgrade_bundle)
        assert r_apply.status_code == 200 and r_apply.json()["success"] is True
        assert any("helper" in w for w in r_apply.json()["data"]["warnings"])
        assert pb_sync_calls == []

        async with factory() as db:
            pb_after = await db.get(Playbook, pb_id)
            assert pb_after is not None
            roles_after = json.loads(pb_after.roles_json)
            assert roles_after["leader"]["selector"]["mode"] == "explicit"
            assert roles_after["leader"]["selector"]["account_ids"] == [ids["a1_id"]]
            assert roles_after["helper"]["selector"]["mode"] == "by_tags"
            assert roles_after["helper"]["selector"]["required_tags"] == ["小号"]
            assert json.loads(pb_after.vars_json) == {"stake": 50000, "retry_limit": 5}
            saved_steps_snapshot = pb_after.steps_json

        # 2) 本地保留的 output_template_mounts 依赖前序 save_success_accounts_to="party"，
        #    新版 steps 去掉该声明后展开校验必失败 -> dry_run 与 apply 均拒绝且零写入
        incompatible_mount_bundle = {
            "schema_version": "1.0",
            "pack_name": "mount-conflict",
            "defaults": {"group_name": "修仙"},
            "tasks": [],
            "playbooks": [
                {
                    "code": "pb_merge_check",
                    "name": "冲突剧本",
                    "roles": {
                        "leader": {"selector": {"mode": "by_tags", "required_tags": ["大号"]}, "min_count": 1},
                    },
                    "steps": [
                        {
                            "id": "s_missing_party",
                            "type": "send_command",
                            "target_role": "leader",
                            "command": ".去掉party声明",
                        }
                    ],
                }
            ],
        }
        for dry_flag in ("true", "false"):
            r_bad = await client.post(
                f"/api/command-sets/import?dry_run={dry_flag}",
                json=incompatible_mount_bundle,
            )
            assert r_bad.status_code == 200
            assert r_bad.json()["success"] is False
            assert "展开共用输出模板后" in r_bad.json()["message"]

        async with factory() as db:
            pb_unchanged = await db.get(Playbook, pb_id)
            assert pb_unchanged is not None
            assert pb_unchanged.steps_json == saved_steps_snapshot

        # 3) R-IMP-03：本地已有 explicit 角色指向已删除账号且模板无新增角色 -> dry_run 与 apply 均一致放行且不改 roles_json
        async with factory() as db:
            pb_row = await db.get(Playbook, pb_id)
            stale_roles = json.loads(pb_row.roles_json)
            stale_roles["leader"]["selector"]["account_ids"] = [999999]
            pb_row.roles_json = json.dumps(stale_roles, ensure_ascii=False)
            await db.commit()

        no_new_role_bundle = {
            "schema_version": "1.0",
            "pack_name": "no-new-role",
            "defaults": {"group_name": "修仙"},
            "tasks": [],
            "playbooks": [
                {
                    "code": "pb_merge_check",
                    "name": "无新角色升级",
                    "description": "仅改步骤",
                    "roles": {
                        "leader": {"selector": {"mode": "by_tags", "required_tags": ["大号"]}, "min_count": 1},
                    },
                    "steps": [
                        {
                            "id": "s_ok",
                            "type": "send_command",
                            "target_role": "leader",
                            "command": ".安全升级",
                            "save_success_accounts_to": "party",
                        }
                    ],
                }
            ],
        }
        for dry_flag in ("true", "false"):
            r_ok = await client.post(
                f"/api/command-sets/import?dry_run={dry_flag}", json=no_new_role_bundle
            )
            assert r_ok.status_code == 200 and r_ok.json()["success"] is True

        async with factory() as db:
            pb_final = await db.get(Playbook, pb_id)
            assert pb_final is not None
            assert json.loads(pb_final.roles_json)["leader"]["selector"]["account_ids"] == [999999]
            assert json.loads(pb_final.steps_json)[0]["command"] == ".安全升级"


@pytest.mark.asyncio
async def test_ac03_preserve_skips_existing_tasks_and_syncs_only_new_items(monkeypatch):
    """AC03：默认 preserve 跳过已有普通任务（含暂停态），正常创建新任务与新剧本，调度器仅同步新增项。"""
    reconcile_calls: list[list[int]] = []
    pb_sync_calls: list[int] = []

    async def fake_reconcile(task_ids, **kwargs):
        reconcile_calls.append(list(task_ids))
        return scheduler_module.ReconcileResult(ok=True, reconciled_task_ids=list(task_ids))

    async def fake_pb_sync(pb):
        pb_sync_calls.append(pb.id)

    monkeypatch.setattr("app.workers.scheduler.reconcile_task_jobs", fake_reconcile)
    monkeypatch.setattr(PlaybookService, "sync_scheduler_job", staticmethod(fake_pb_sync))

    async with _api_env() as (client, factory, ids):
        async with factory() as db:
            t1 = await TaskService.create(
                db,
                owner_user_id=ids["admin_id"],
                sync_scheduler=False,
                code="task_cron_custom",
                name="我的定制打坐",
                group_id=ids["custom_group_id"],
                account_id=ids["a1_id"],
                trigger_type="cron",
                trigger_config=json.dumps({"hour": 7, "minute": 30}),
                messages=[{"content": ".定制打坐"}],
                status=TaskStatus.ACTIVE,
                is_active=True,
            )
            t2 = await TaskService.create(
                db,
                owner_user_id=ids["admin_id"],
                sync_scheduler=False,
                code="task_paused_keep",
                name="已暂停任务",
                group_id=ids["custom_group_id"],
                account_id=ids["a2_id"],
                trigger_type="interval",
                trigger_config=json.dumps({"seconds": 7200}),
                messages=[{"content": ".暂停消息"}],
                status=TaskStatus.PAUSED,
                is_active=False,
            )
            await db.commit()
            t1_id, t2_id = t1.id, t2.id

        mixed_bundle = {
            "schema_version": "1.0",
            "pack_name": "mixed-reimport",
            "defaults": {"group_name": "修仙"},
            "tasks": [
                {
                    "code": "task_cron_custom",
                    "name": "模板默认打坐",
                    "account_id": ids["a2_id"],
                    "trigger_type": "interval",
                    "trigger_config": {"seconds": 600},
                    "messages": [{"content": ".模板打坐"}],
                    "is_active": True,
                },
                {
                    "code": "task_paused_keep",
                    "name": "模板试图复活",
                    "account_id": ids["a1_id"],
                    "trigger_type": "interval",
                    "trigger_config": {"seconds": 300},
                    "messages": [{"content": ".模板复活"}],
                    "status": "active",
                    "is_active": True,
                },
                {
                    "code": "task_brand_new",
                    "name": "新增定时任务",
                    "account_id": ids["a1_id"],
                    "trigger_type": "interval",
                    "trigger_config": {"seconds": 1800},
                    "messages": [{"content": ".新增签到"}],
                },
            ],
            "playbooks": [
                {
                    "code": "pb_brand_new",
                    "name": "新增协同剧本",
                    "trigger_type": "cron",
                    "trigger_config": {"hour": 21, "minute": 0},
                    "roles": {
                        "leader": {"selector": {"mode": "explicit", "account_ids": [ids["a1_id"]]}, "min_count": 1}
                    },
                    "steps": [
                        {"id": "s1", "type": "send_command", "target_role": "leader", "command": ".新剧本"}
                    ],
                }
            ],
        }

        r_dry = await client.post("/api/command-sets/import?dry_run=true", json=mixed_bundle)
        assert r_dry.status_code == 200 and r_dry.json()["success"] is True
        dry_data = r_dry.json()["data"]
        assert dry_data["tasks_created"] == 1
        assert dry_data["tasks_updated"] == 0
        assert dry_data["tasks_skipped"] == 2
        assert dry_data["playbooks_created"] == 1
        assert dry_data["playbooks_updated"] == 0
        assert dry_data["playbooks_skipped"] == 0
        assert reconcile_calls == []
        assert pb_sync_calls == []

        r_apply = await client.post("/api/command-sets/import?dry_run=false", json=mixed_bundle)
        assert r_apply.status_code == 200 and r_apply.json()["success"] is True
        data = r_apply.json()["data"]
        assert data["tasks_created"] == 1
        assert data["tasks_updated"] == 0
        assert data["tasks_skipped"] == 2
        assert data["playbooks_created"] == 1
        assert data["playbooks_updated"] == 0
        assert data["playbooks_skipped"] == 0

        items_by_code = {(it["resource_type"], it["code"]): it for it in data["items"]}
        assert items_by_code[("task", "task_cron_custom")]["action"] == "skip"
        assert items_by_code[("task", "task_cron_custom")]["preserved_fields"] == ["all_task_config"]
        assert items_by_code[("task", "task_cron_custom")]["id"] == t1_id
        assert items_by_code[("task", "task_paused_keep")]["action"] == "skip"
        assert items_by_code[("task", "task_paused_keep")]["id"] == t2_id

        new_task_id = items_by_code[("task", "task_brand_new")]["id"]
        new_pb_id = items_by_code[("playbook", "pb_brand_new")]["id"]
        assert isinstance(new_task_id, int) and new_task_id not in (t1_id, t2_id)
        assert isinstance(new_pb_id, int)

        # 调度器精准只同步新增条目，绝不触碰跳过任务
        assert reconcile_calls == [[new_task_id]]
        assert pb_sync_calls == [new_pb_id]

        async with factory() as db:
            t1_after = await db.get(Task, t1_id)
            t2_after = await db.get(Task, t2_id)
            assert t1_after is not None
            assert t1_after.name == "我的定制打坐"
            assert t1_after.group_id == ids["custom_group_id"]
            assert t1_after.account_id == ids["a1_id"]
            assert t1_after.trigger_type == TriggerType.CRON
            assert json.loads(t1_after.trigger_config) == {"hour": 7, "minute": 30}
            assert t1_after.message_content == ".定制打坐"

            assert t2_after is not None
            assert t2_after.name == "已暂停任务"
            assert t2_after.status == TaskStatus.PAUSED
            assert t2_after.is_active is False
            assert json.loads(t2_after.trigger_config) == {"seconds": 7200}


@pytest.mark.asyncio
async def test_ac04_skip_overwrite_deleted_default_group_legacy_security_and_invalid_mode(monkeypatch):
    """AC04 & R-IMP-02：skip/overwrite 模式、删除默认群重导不误报、全模式 legacy 防越权、非法 conflict_mode 422。"""
    reconcile_calls: list[list[int]] = []
    pb_sync_calls: list[int] = []

    async def fake_reconcile(task_ids, **kwargs):
        reconcile_calls.append(list(task_ids))
        return scheduler_module.ReconcileResult(ok=True, reconciled_task_ids=list(task_ids))

    async def fake_pb_sync(pb):
        pb_sync_calls.append(pb.id)

    monkeypatch.setattr("app.workers.scheduler.reconcile_task_jobs", fake_reconcile)
    monkeypatch.setattr(PlaybookService, "sync_scheduler_job", staticmethod(fake_pb_sync))

    async with _api_env() as (client, factory, ids):
        async with factory() as db:
            t_exist = await TaskService.create(
                db,
                owner_user_id=ids["admin_id"],
                sync_scheduler=False,
                code="task_existing",
                name="已有任务",
                group_id=ids["custom_group_id"],
                account_id=ids["a1_id"],
                trigger_type="interval",
                trigger_config=json.dumps({"seconds": 3600}),
                messages=[{"content": ".已有任务"}],
            )
            pb_exist = await PlaybookService.create(
                db,
                owner_user_id=ids["admin_id"],
                sync_scheduler=False,
                code="pb_existing",
                name="已有剧本",
                description="旧说明",
                group_id=ids["custom_group_id"],
                roles={
                    "leader": {"selector": {"mode": "explicit", "account_ids": [ids["a1_id"]]}, "min_count": 1}
                },
                steps=[
                    {"id": "s1", "type": "send_command", "target_role": "leader", "command": ".旧剧本步骤"}
                ],
            )
            managed_task = Task(
                owner_user_id=ids["admin_id"],
                task_set_id=ids["ts1_id"],
                code=None,
                name="受管派生任务",
                group_id=ids["custom_group_id"],
                account_id=ids["a2_id"],
                trigger_type=TriggerType.INTERVAL,
                trigger_config=json.dumps({"seconds": 600}),
                message_content=".受管",
                status=TaskStatus.ACTIVE,
                is_active=True,
            )
            legacy_plain = Task(
                owner_user_id=ids["admin_id"],
                code=None,
                name="历史无code普通任务",
                group_id=ids["custom_group_id"],
                account_id=ids["a1_id"],
                trigger_type=TriggerType.INTERVAL,
                trigger_config=json.dumps({"seconds": 1200}),
                message_content=".旧任务",
                status=TaskStatus.ACTIVE,
                is_active=True,
            )
            db.add_all([managed_task, legacy_plain])
            await db.commit()
            t_exist_id = t_exist.id
            pb_exist_id = pb_exist.id
            managed_id = managed_task.id
            managed_fp = CommandSetService._legacy_task_fingerprint(managed_task)
            legacy_plain_id = legacy_plain.id

        # 1) conflict_mode=skip：跳过全部已有任务与剧本，仅创建新增条目
        skip_bundle = {
            "schema_version": "1.0",
            "pack_name": "skip-pack",
            "defaults": {"group_name": "修仙"},
            "tasks": [
                {
                    "code": "task_existing",
                    "name": "试图改已有任务",
                    "account_id": ids["a2_id"],
                    "messages": [{"content": ".覆盖任务"}],
                },
                {
                    "code": "task_skip_new",
                    "name": "skip模式新增任务",
                    "account_id": ids["a1_id"],
                    "messages": [{"content": ".新增"}],
                },
            ],
            "playbooks": [
                {
                    "code": "pb_existing",
                    "name": "试图改已有剧本",
                    "description": "不应写入",
                    "roles": {
                        "leader": {"selector": {"mode": "by_tags", "required_tags": ["大号"]}, "min_count": 1}
                    },
                    "steps": [
                        {"id": "s1", "type": "send_command", "target_role": "leader", "command": ".不应覆盖步骤"}
                    ],
                },
                {
                    "code": "pb_skip_new",
                    "name": "skip模式新增剧本",
                    "roles": {
                        "leader": {"selector": {"mode": "explicit", "account_ids": [ids["a1_id"]]}, "min_count": 1}
                    },
                    "steps": [
                        {"id": "s1", "type": "send_command", "target_role": "leader", "command": ".新剧本"}
                    ],
                },
            ],
        }
        r_skip = await client.post(
            "/api/command-sets/import?dry_run=false&conflict_mode=skip", json=skip_bundle
        )
        assert r_skip.status_code == 200 and r_skip.json()["success"] is True
        skip_data = r_skip.json()["data"]
        assert skip_data["conflict_mode"] == "skip"
        assert skip_data["tasks_created"] == 1
        assert skip_data["tasks_updated"] == 0
        assert skip_data["tasks_skipped"] == 1
        assert skip_data["playbooks_created"] == 1
        assert skip_data["playbooks_updated"] == 0
        assert skip_data["playbooks_skipped"] == 1
        assert len(reconcile_calls) == 1 and t_exist_id not in reconcile_calls[0]
        assert len(pb_sync_calls) == 1 and pb_exist_id not in pb_sync_calls

        async with factory() as db:
            pb_still_old = await db.get(Playbook, pb_exist_id)
            assert pb_still_old is not None
            assert pb_still_old.description == "旧说明"
            assert json.loads(pb_still_old.steps_json)[0]["command"] == ".旧剧本步骤"

        # 2) conflict_mode=overwrite：显式全量覆盖并触发调度同步
        reconcile_calls.clear()
        pb_sync_calls.clear()
        overwrite_bundle = {
            "schema_version": "1.0",
            "pack_name": "overwrite-pack",
            "defaults": {"group_name": "修仙"},
            "tasks": [
                {
                    "code": "task_existing",
                    "name": "覆盖后任务",
                    "account_id": ids["a2_id"],
                    "trigger_type": "interval",
                    "trigger_config": {"seconds": 900},
                    "messages": [{"content": ".覆盖任务"}],
                }
            ],
            "playbooks": [
                {
                    "code": "pb_existing",
                    "name": "覆盖后剧本名",
                    "description": "覆盖说明",
                    "trigger_type": "cron",
                    "trigger_config": {"hour": 22, "minute": 15},
                    "roles": {
                        "leader": {"selector": {"mode": "by_tags", "required_tags": ["大号"]}, "min_count": 1}
                    },
                    "steps": [
                        {"id": "s1", "type": "send_command", "target_role": "leader", "command": ".覆盖步骤"}
                    ],
                }
            ],
        }
        r_over = await client.post(
            "/api/command-sets/import?dry_run=false&conflict_mode=overwrite",
            json=overwrite_bundle,
        )
        assert r_over.status_code == 200 and r_over.json()["success"] is True
        over_data = r_over.json()["data"]
        assert over_data["conflict_mode"] == "overwrite"
        assert over_data["tasks_updated"] == 1
        assert over_data["playbooks_updated"] == 1
        assert reconcile_calls == [[t_exist_id]]
        assert pb_sync_calls == [pb_exist_id]

        async with factory() as db:
            t_over = await db.get(Task, t_exist_id)
            pb_over = await db.get(Playbook, pb_exist_id)
            assert t_over is not None and t_over.name == "覆盖后任务" and t_over.account_id == ids["a2_id"]
            assert pb_over is not None and pb_over.name == "覆盖后剧本名" and pb_over.trigger_type == "cron"
            # 把二者改回自用私密群，准备测删除默认群「修仙」
            t_over.group_id = ids["custom_group_id"]
            pb_over.group_id = ids["custom_group_id"]
            default_grp = await db.get(Group, ids["default_group_id"])
            await db.delete(default_grp)
            await db.commit()

        # 3) R-IMP-02：删除默认群「修仙」后，preserve / skip 模式重导已改群的任务与剧本均不报错
        reconcile_calls.clear()
        pb_sync_calls.clear()
        no_xiuxian_bundle = {
            "schema_version": "1.0",
            "pack_name": "no-default-group",
            "defaults": {"group_name": "修仙"},
            "tasks": [
                {
                    "code": "task_existing",
                    "name": "默认群已删的任务",
                    "account_id": 999999,  # 不存在账号，被跳过时不应阻断
                    "messages": [{"content": ".略"}],
                }
            ],
            "playbooks": [
                {
                    "code": "pb_existing",
                    "name": "默认群已删的剧本",
                    "description": "删修仙群后升级",
                    "roles": {
                        "leader": {"selector": {"mode": "by_tags", "required_tags": ["大号"]}, "min_count": 1}
                    },
                    "steps": [
                        {"id": "s1", "type": "send_command", "target_role": "leader", "command": ".删默认群后步骤"}
                    ],
                }
            ],
        }
        for mode in ("preserve", "skip"):
            for dry_flag in ("true", "false"):
                r_ok = await client.post(
                    f"/api/command-sets/import?dry_run={dry_flag}&conflict_mode={mode}",
                    json=no_xiuxian_bundle,
                )
                assert r_ok.status_code == 200
                assert r_ok.json()["success"] is True, r_ok.json()
        assert reconcile_calls == []
        assert pb_sync_calls == []

        async with factory() as db:
            pb_upgraded = await db.get(Playbook, pb_exist_id)
            assert pb_upgraded is not None
            assert pb_upgraded.group_id == ids["custom_group_id"]
            assert json.loads(pb_upgraded.steps_json)[0]["command"] == ".删默认群后步骤"

        # 4) 全部模式下 legacy_task_id 越权/受管任务/篡改指纹均强制拒绝
        bad_legacy_cases = [
            {
                "code": f"legacy_task_{managed_id}",
                "legacy_task_id": managed_id,
                "legacy_source_fingerprint": managed_fp,
                "name": "企图回绑受管任务",
                "group_id": ids["custom_group_id"],
                "account_id": ids["a1_id"],
                "messages": [{"content": ".bad"}],
            },
            {
                "code": f"legacy_task_{legacy_plain_id}",
                "legacy_task_id": legacy_plain_id,
                "legacy_source_fingerprint": "0000deadbeef0000",
                "name": "篡改指纹",
                "group_id": ids["custom_group_id"],
                "account_id": ids["a1_id"],
                "messages": [{"content": ".bad"}],
            },
            {
                "code": f"legacy_task_{legacy_plain_id}",
                "legacy_task_id": legacy_plain_id,
                "name": "缺失指纹",
                "group_id": ids["custom_group_id"],
                "account_id": ids["a1_id"],
                "messages": [{"content": ".bad"}],
            },
            {
                "code": "normal_hijack_code",
                "legacy_task_id": legacy_plain_id,
                "legacy_source_fingerprint": "any",
                "name": "普通code借壳",
                "group_id": ids["custom_group_id"],
                "account_id": ids["a1_id"],
                "messages": [{"content": ".bad"}],
            },
        ]
        for mode in ("preserve", "skip", "overwrite"):
            for bad_item in bad_legacy_cases:
                r_bad = await client.post(
                    f"/api/command-sets/import?dry_run=true&conflict_mode={mode}",
                    json={
                        "schema_version": "1.0",
                        "pack_name": "bad-legacy",
                        "defaults": {"group_id": ids["custom_group_id"]},
                        "tasks": [bad_item],
                        "playbooks": [],
                    },
                )
                assert r_bad.status_code == 200
                assert r_bad.json()["success"] is False

        # 5) 非法 conflict_mode：HTTP 返回 422，服务层直调抛出 CommandSetValidationError
        r_422 = await client.post(
            "/api/command-sets/import?conflict_mode=invalid",
            json={
                "schema_version": "1.0",
                "pack_name": "invalid-mode",
                "tasks": [],
                "playbooks": [],
            },
        )
        assert r_422.status_code == 422

        async with factory() as db:
            empty_bundle = CommandSetBundleV1.model_validate(
                {"schema_version": "1.0", "pack_name": "invalid-svc", "tasks": [], "playbooks": []}
            )
            with pytest.raises(CommandSetValidationError, match="不支持的冲突处理模式"):
                await CommandSetService.import_bundle(
                    db,
                    ids["admin_id"],
                    empty_bundle,
                    dry_run=True,
                    conflict_mode="invalid",  # type: ignore[arg-type]
                )


@pytest.mark.asyncio
async def test_cr01_overwrite_omitted_mounts_validates_expanded_steps_consistently(monkeypatch):
    """CR-01（R04/R05，AC02/AC04）：overwrite 省略 output_template_mounts 时，dry_run 与 apply 统一展开本地挂载校验。"""
    pb_sync_calls: list[int] = []

    async def fake_pb_sync(pb):
        pb_sync_calls.append(pb.id)

    monkeypatch.setattr(PlaybookService, "sync_scheduler_job", staticmethod(fake_pb_sync))

    async with _api_env() as (client, factory, ids):
        async with factory() as db:
            frag_tpl = await PlaybookOutputTemplateService.create(
                db,
                ids["admin_id"],
                code="frag_overwrite_party",
                name="依赖party收尾片段",
                description="",
                template_type="step_snippet",
                default_mount_point="after_steps",
                config={
                    "steps": [
                        {
                            "id": "frag_party_tail",
                            "type": "send_command",
                            "target_group": "party",
                            "command": ".收尾",
                        }
                    ]
                },
            )
            pb = await PlaybookService.create(
                db,
                owner_user_id=ids["admin_id"],
                sync_scheduler=False,
                code="pb_overwrite_mount_check",
                name="原始剧本名",
                group_id=ids["custom_group_id"],
                roles={
                    "leader": {
                        "selector": {"mode": "explicit", "account_ids": [ids["a1_id"]]},
                        "min_count": 1,
                    }
                },
                vars={"stake": 1000},
                steps=[
                    {
                        "id": "s1",
                        "type": "send_command",
                        "target_role": "leader",
                        "command": ".初始开团",
                        "save_success_accounts_to": "party",
                    }
                ],
                output_template_mounts=[
                    {"template_id": frag_tpl.id, "mount_point": "after_steps", "enabled": True}
                ],
            )
            await db.commit()
            pb_id = pb.id
            frag_tpl_id = frag_tpl.id
            orig_steps_json = pb.steps_json
            orig_mounts_json = pb.output_template_mounts_json

        # 1) overwrite 且省略 output_template_mounts，新 steps 去掉 party 声明 -> dry_run 与 apply 均拒绝、零写入、零调度
        incompatible_overwrite_bundle = {
            "schema_version": "1.0",
            "pack_name": "overwrite-omitted-mount-bad",
            "defaults": {"group_name": "修仙"},
            "tasks": [],
            "playbooks": [
                {
                    "code": "pb_overwrite_mount_check",
                    "name": "不应落库的新名",
                    "roles": {
                        "leader": {
                            "selector": {"mode": "by_tags", "required_tags": ["大号"]},
                            "min_count": 1,
                        }
                    },
                    "vars": {"stake": 9999},
                    "steps": [
                        {
                            "id": "s_no_party",
                            "type": "send_command",
                            "target_role": "leader",
                            "command": ".去掉party声明",
                        }
                    ],
                }
            ],
        }
        for dry_flag in ("true", "false"):
            r_bad = await client.post(
                f"/api/command-sets/import?dry_run={dry_flag}&conflict_mode=overwrite",
                json=incompatible_overwrite_bundle,
            )
            assert r_bad.status_code == 200
            assert r_bad.json()["success"] is False
            assert "展开共用输出模板后" in r_bad.json()["message"]

        assert pb_sync_calls == []
        async with factory() as db:
            pb_unchanged = await db.get(Playbook, pb_id)
            assert pb_unchanged is not None
            assert pb_unchanged.name == "原始剧本名"
            assert pb_unchanged.steps_json == orig_steps_json
            assert pb_unchanged.output_template_mounts_json == orig_mounts_json

        # 2) overwrite 且省略 output_template_mounts，新 steps 保留 party 声明 -> 两阶段均通过，覆盖剧本字段但保留本地挂载
        compatible_overwrite_bundle = {
            "schema_version": "1.0",
            "pack_name": "overwrite-omitted-mount-ok",
            "defaults": {"group_name": "修仙"},
            "tasks": [],
            "playbooks": [
                {
                    "code": "pb_overwrite_mount_check",
                    "name": "覆盖兼容新名",
                    "roles": {
                        "leader": {
                            "selector": {"mode": "by_tags", "required_tags": ["大号"]},
                            "min_count": 1,
                        }
                    },
                    "vars": {"stake": 2000},
                    "steps": [
                        {
                            "id": "s_keep_party",
                            "type": "send_command",
                            "target_role": "leader",
                            "command": ".保留party覆盖",
                            "save_success_accounts_to": "party",
                        }
                    ],
                }
            ],
        }
        r_ok_dry = await client.post(
            "/api/command-sets/import?dry_run=true&conflict_mode=overwrite",
            json=compatible_overwrite_bundle,
        )
        assert r_ok_dry.status_code == 200 and r_ok_dry.json()["success"] is True
        assert r_ok_dry.json()["data"]["playbooks_updated"] == 1
        assert pb_sync_calls == []

        r_ok_apply = await client.post(
            "/api/command-sets/import?dry_run=false&conflict_mode=overwrite",
            json=compatible_overwrite_bundle,
        )
        assert r_ok_apply.status_code == 200 and r_ok_apply.json()["success"] is True
        assert r_ok_apply.json()["data"]["playbooks_updated"] == 1
        assert pb_sync_calls == [pb_id]

        async with factory() as db:
            pb_compat = await db.get(Playbook, pb_id)
            assert pb_compat is not None
            assert pb_compat.name == "覆盖兼容新名"
            assert json.loads(pb_compat.vars_json) == {"stake": 2000}
            assert json.loads(pb_compat.steps_json)[0]["command"] == ".保留party覆盖"
            assert parse_playbook_mounts(pb_compat.output_template_mounts_json) == [
                {"template_id": frag_tpl_id, "mount_point": "after_steps", "enabled": True}
            ]

        # 3) overwrite 且显式传 output_template_mounts: [] -> 清空本地挂载，去掉 party 声明后两阶段均可成功
        pb_sync_calls.clear()
        clear_mounts_overwrite_bundle = {
            "schema_version": "1.0",
            "pack_name": "overwrite-clear-mounts",
            "defaults": {"group_name": "修仙"},
            "tasks": [],
            "playbooks": [
                {
                    "code": "pb_overwrite_mount_check",
                    "name": "清空挂载后覆盖",
                    "roles": {
                        "leader": {
                            "selector": {"mode": "by_tags", "required_tags": ["大号"]},
                            "min_count": 1,
                        }
                    },
                    "steps": [
                        {
                            "id": "s_no_party_cleared",
                            "type": "send_command",
                            "target_role": "leader",
                            "command": ".清空挂载后无party",
                        }
                    ],
                    "output_template_mounts": [],
                }
            ],
        }
        r_clr_dry = await client.post(
            "/api/command-sets/import?dry_run=true&conflict_mode=overwrite",
            json=clear_mounts_overwrite_bundle,
        )
        assert r_clr_dry.status_code == 200 and r_clr_dry.json()["success"] is True

        r_clr_apply = await client.post(
            "/api/command-sets/import?dry_run=false&conflict_mode=overwrite",
            json=clear_mounts_overwrite_bundle,
        )
        assert r_clr_apply.status_code == 200 and r_clr_apply.json()["success"] is True
        assert pb_sync_calls == [pb_id]

        async with factory() as db:
            pb_cleared = await db.get(Playbook, pb_id)
            assert pb_cleared is not None
            assert pb_cleared.name == "清空挂载后覆盖"
            assert parse_playbook_mounts(pb_cleared.output_template_mounts_json) == []
            assert json.loads(pb_cleared.steps_json)[0]["command"] == ".清空挂载后无party"
