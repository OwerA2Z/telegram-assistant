import asyncio
from contextlib import asynccontextmanager
import importlib
import json

import httpx
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.security import get_current_admin_user
from app.db.base import Base, register_models
from app.db.session import get_db
from app.main import app
from app.models.account import Account, AccountStatus, AccountType
from app.models.admin_user import AdminUser
from app.models.group import Group
from app.models.playbook import Playbook
from app.models.playbook_output_template import PlaybookOutputTemplate
from app.models.playbook_run import PlaybookRunStatus
from app.schemas.command_set import CommandSetBundleV1
from app.services.command_set_service import CommandSetService, CommandSetValidationError
from app.services.message_engine import SendResult
from app.services.owner_lock import owner_write_guard
from app.services.playbook_output_template_service import (
    OutputTemplateReferencedByPlaybookError,
    PlaybookOutputTemplateService,
    expand_playbook_with_output_templates,
    parse_playbook_mounts,
)
from app.services.playbook_service import PlaybookService
from app.workers.playbook_executor import PlaybookCapacityBlockedError, PlaybookExecutor

pe_module = importlib.import_module("app.workers.playbook_executor")


async def _make_db():
    register_models()
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    return engine, async_sessionmaker(engine, expire_on_commit=False)


async def _seed_owner_env(sf, *, username: str = "admin1"):
    async with sf() as db:
        user = AdminUser(username=username, password_hash="x", is_active=True)
        db.add(user)
        await db.flush()
        grp = Group(
            owner_user_id=user.id,
            name=f"{username}-群",
            chat_id=-1005000 - user.id,
            is_active=True,
        )
        db.add(grp)
        await db.flush()
        a1 = Account(
            owner_user_id=user.id,
            phone=f"+861390001{user.id:04d}",
            name="大号A",
            account_type=AccountType.USER,
            status=AccountStatus.ACTIVE,
            session_data="sess_a",
            tags_json='["A"]',
            is_active=True,
        )
        a2 = Account(
            owner_user_id=user.id,
            phone=f"+861390002{user.id:04d}",
            name="小号B",
            account_type=AccountType.USER,
            status=AccountStatus.ACTIVE,
            session_data="sess_b",
            tags_json='["B"]',
            is_active=True,
        )
        db.add_all([a1, a2])
        await db.commit()
        return user, grp, a1, a2


@asynccontextmanager
async def _ok_send_lock(_aid, timeout_seconds=5.0):
    yield "rlock-tok", asyncio.Event()


@pytest.mark.asyncio
async def test_output_template_preset_seed_delete_no_resurrect_and_restore():
    """AC07：首次自动播种预设、删后不复活、点恢复预设按 code 幂等补齐且不覆盖已修改模板。"""
    engine, sf = await _make_db()
    try:
        user_a, _, _, _ = await _seed_owner_env(sf, username="tpl_a")
        user_b, _, _, _ = await _seed_owner_env(sf, username="tpl_b")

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
                r1 = await client.get("/api/output-templates")
                assert r1.status_code == 200
                items = r1.json()["data"]["items"]
                assert len(items) == 1
                preset = items[0]
                assert preset["code"] == "builtin_warmup_prevent_swallow"
                assert preset["is_preset"] is True
                assert preset["config"]["pre_send_command"] == "1"

                # 越权隔离：user_b 无法操作 user_a 的模板
                app.dependency_overrides[get_current_admin_user] = lambda: user_b
                r_forbid = await client.delete(f"/api/output-templates/{preset['id']}")
                assert r_forbid.status_code == 200 and r_forbid.json()["success"] is False

                # user_a 删除预设 -> 再次查询绝不复活
                app.dependency_overrides[get_current_admin_user] = lambda: user_a
                r_del = await client.delete(f"/api/output-templates/{preset['id']}")
                assert r_del.status_code == 200 and r_del.json()["success"] is True

                r2 = await client.get("/api/output-templates")
                assert r2.json()["data"]["total"] == 0

                # 点击恢复内置预设 -> 补齐缺失预设
                r_rest = await client.post("/api/output-templates/restore-presets")
                assert r_rest.status_code == 200
                assert r_rest.json()["data"]["restored_count"] == 1
                restored_id = r_rest.json()["data"]["restored"][0]["id"]

                # 编辑预设后再次点击恢复 -> 跳过不覆盖用户改动
                r_upd = await client.put(
                    f"/api/output-templates/{restored_id}",
                    json={"name": "我的自定义唤醒", "config": {"pre_send_command": "0", "pre_send_delay_seconds": 2.0}},
                )
                assert r_upd.status_code == 200 and r_upd.json()["success"] is True

                r_rest2 = await client.post("/api/output-templates/restore-presets")
                assert r_rest2.json()["data"]["restored_count"] == 0
                assert "builtin_warmup_prevent_swallow" in r_rest2.json()["data"]["skipped_codes"]

                r_after = await client.get(f"/api/output-templates/{restored_id}")
                assert r_after.json()["data"]["name"] == "我的自定义唤醒"
                assert r_after.json()["data"]["config"]["pre_send_command"] == "0"
        finally:
            app.dependency_overrides.clear()
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr04_concurrent_template_delete_vs_playbook_mount_both_orders():
    """AC07 / CR-04：双向交错并发测试同 owner 模板删除与剧本挂载（挂载先赢拒删 / 删先赢挂载失败回滚）。"""
    engine, sf = await _make_db()
    try:
        user, grp, a1, _ = await _seed_owner_env(sf, username="cr04_user")
        async with sf() as db:
            tpl1 = await PlaybookOutputTemplateService.create(
                db,
                user.id,
                code="warm_1",
                name="唤醒模板1",
                description="",
                template_type="pre_send_warmup",
                default_mount_point="before_first_send",
                config={"pre_send_command": "1", "pre_send_delay_seconds": 1.0},
            )
            tpl2 = await PlaybookOutputTemplateService.create(
                db,
                user.id,
                code="warm_2",
                name="唤醒模板2",
                description="",
                template_type="pre_send_warmup",
                default_mount_point="before_first_send",
                config={"pre_send_command": "1", "pre_send_delay_seconds": 1.0},
            )
            await db.commit()
            tpl1_id, tpl2_id = tpl1.id, tpl2.id

        roles_cfg = {"A": {"selector": {"mode": "explicit", "account_ids": [a1.id]}, "min_count": 1}}
        steps_cfg = [{"id": "s1", "type": "send_command", "target_role": "A", "command": ".签到"}]

        # 方向 1：挂载先拿到 owner_write_guard 并提交 -> 并发删除随后进入锁内重查被拒
        mount_entered = asyncio.Event()

        async def _mount_first():
            async with sf() as db:
                async with owner_write_guard(db, user.id, scope="output_template_mounts"):
                    mount_entered.set()
                    await asyncio.sleep(0.04)
                    pb = await PlaybookService.create(
                        db,
                        owner_user_id=user.id,
                        sync_scheduler=False,
                        code="pb_mount_first",
                        name="先挂载剧本",
                        group_id=grp.id,
                        roles=roles_cfg,
                        steps=steps_cfg,
                        output_template_mounts=[
                            {"template_id": tpl1_id, "mount_point": "before_first_send", "enabled": True}
                        ],
                    )
                    await db.commit()
                    return pb.id

        async def _delete_second():
            await mount_entered.wait()
            async with sf() as db:
                async with owner_write_guard(db, user.id, scope="output_template_mounts"):
                    with pytest.raises(OutputTemplateReferencedByPlaybookError):
                        await PlaybookOutputTemplateService.delete(db, tpl1_id, user.id)
                    await db.rollback()
                    return "blocked"

        pb1_id, del_res = await asyncio.gather(_mount_first(), _delete_second())
        assert pb1_id > 0 and del_res == "blocked"
        async with sf() as db:
            assert await db.get(PlaybookOutputTemplate, tpl1_id) is not None

        # 方向 2：删除先拿到 owner_write_guard 并提交 -> 并发挂载随后进入锁内校验失败并回滚（零部分写入）
        del_entered = asyncio.Event()

        async def _delete_first():
            async with sf() as db:
                async with owner_write_guard(db, user.id, scope="output_template_mounts"):
                    del_entered.set()
                    await asyncio.sleep(0.04)
                    ok = await PlaybookOutputTemplateService.delete(db, tpl2_id, user.id)
                    await db.commit()
                    return ok

        async def _mount_second():
            await del_entered.wait()
            async with sf() as db:
                async with owner_write_guard(db, user.id, scope="output_template_mounts"):
                    with pytest.raises(ValueError, match="不存在"):
                        await PlaybookService.create(
                            db,
                            owner_user_id=user.id,
                            sync_scheduler=False,
                            code="pb_mount_second",
                            name="后挂载剧本",
                            group_id=grp.id,
                            roles=roles_cfg,
                            steps=steps_cfg,
                            output_template_mounts=[
                                {"template_id": tpl2_id, "mount_point": "before_first_send", "enabled": True}
                            ],
                        )
                    await db.rollback()
                    return "mount_rejected"

        del_ok, mount_res = await asyncio.gather(_delete_first(), _mount_second())
        assert del_ok is True and mount_res == "mount_rejected"
        async with sf() as db:
            assert await db.get(PlaybookOutputTemplate, tpl2_id) is None
            assert await PlaybookService.get_by_code(db, user.id, "pb_mount_second") is None
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_ac08_steps_json_untouched_and_unmounted_legacy_unchanged():
    """AC08：挂载前后 playbook.steps_json 原样不变；自定义 step_snippet + warmup 正确展开。"""
    engine, sf = await _make_db()
    try:
        user, grp, a1, _ = await _seed_owner_env(sf, username="ac08_u")
        async with sf() as db:
            t_warm = await PlaybookOutputTemplateService.create(
                db,
                user.id,
                code="w1",
                name="唤醒",
                description="",
                template_type="pre_send_warmup",
                default_mount_point="before_first_send",
                config={"pre_send_command": "1", "pre_send_delay_seconds": 0.5},
            )
            t_after = await PlaybookOutputTemplateService.create(
                db,
                user.id,
                code="after_snip",
                name="收尾打坐",
                description="",
                template_type="step_snippet",
                default_mount_point="after_steps",
                config={
                    "steps": [
                        {"id": "end_cmd", "type": "send_command", "target_role": "A", "command": ".收功"}
                    ]
                },
            )
            orig_steps = [{"id": "main_1", "type": "send_command", "target_role": "A", "command": ".主指令"}]
            pb = await PlaybookService.create(
                db,
                owner_user_id=user.id,
                sync_scheduler=False,
                code="pb_non_destructive",
                name="无损测试",
                group_id=grp.id,
                roles={"A": {"selector": {"mode": "explicit", "account_ids": [a1.id]}, "min_count": 1}},
                steps=orig_steps,
                output_template_mounts=[
                    {"template_id": t_warm.id, "mount_point": "before_first_send", "enabled": True},
                    {"template_id": t_after.id, "mount_point": "after_steps", "enabled": True},
                ],
            )
            await db.commit()
            saved_steps = json.loads(pb.steps_json)
            assert len(saved_steps) == 1
            assert saved_steps[0]["id"] == "main_1"
            assert saved_steps[0]["command"] == ".主指令"
            assert saved_steps[0].get("pre_send_command") is None
            mounts = parse_playbook_mounts(pb.output_template_mounts_json)
            assert len(mounts) == 2

            expanded = expand_playbook_with_output_templates(
                json.loads(pb.steps_json), [(mounts[0], t_warm), (mounts[1], t_after)]
            )
            assert len(expanded["effective_steps"]) == 2
            assert expanded["effective_steps"][0]["id"] == "main_1"
            assert expanded["effective_steps"][1]["command"] == ".收功"
            assert expanded["output_template_warmup"]["pre_send_command"] == "1"
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr03_runtime_five_scenarios_and_mid_run_template_edit_isolation(monkeypatch):
    """AC09 / CR-03：真实引擎实跑 5 大发信场景 + 运行中途改模板不影响在途快照。"""
    engine, sf = await _make_db()
    try:
        user, grp, a1, a2 = await _seed_owner_env(sf, username="ac09_u")
        executor = PlaybookExecutor()

        async def _allow_rl(_aid, _gid):
            return {"allowed": True, "reason": ""}

        monkeypatch.setattr(pe_module.rate_limiter, "check_all", _allow_rl)
        monkeypatch.setattr(pe_module.task_executor, "account_send_lock", _ok_send_lock)

        sent_records: list[tuple[int, str]] = []
        msg_seq = 100

        async def _fake_send(account, group, text, **kwargs):
            nonlocal msg_seq
            if kwargs.get("before_send_check"):
                err = await kwargs["before_send_check"]()
                if err:
                    return SendResult(success=False, error=err)
            msg_seq += 1
            sent_records.append((account.id, text))
            return SendResult(success=True, message_id=msg_seq, execution_time_ms=2.0)

        monkeypatch.setattr(pe_module.message_engine, "send", _fake_send)

        async with sf() as db:
            t_warm = await PlaybookOutputTemplateService.create(
                db,
                user.id,
                code="warm_rt",
                name="防吞唤醒",
                description="",
                template_type="pre_send_warmup",
                default_mount_point="before_first_send",
                config={"pre_send_command": "1", "pre_send_delay_seconds": 0.0},
            )
            t_before = await PlaybookOutputTemplateService.create(
                db,
                user.id,
                code="before_rt",
                name="前置片段",
                description="",
                template_type="step_snippet",
                default_mount_point="before_steps",
                config={
                    "steps": [
                        {"id": "pre_s", "type": "send_command", "target_role": "A", "command": ".前置片段"}
                    ]
                },
            )
            await db.commit()
            t_warm_id, t_before_id = t_warm.id, t_before.id

        roles_ab = {
            "A": {"selector": {"mode": "explicit", "account_ids": [a1.id]}, "min_count": 1},
            "B": {"selector": {"mode": "explicit", "account_ids": [a2.id]}, "min_count": 1},
        }

        async def _run_pb(code: str, steps: list[dict], mounts: list[dict], vars_map: dict | None = None):
            sent_records.clear()
            async with sf() as db:
                pb = await PlaybookService.create(
                    db,
                    owner_user_id=user.id,
                    sync_scheduler=False,
                    code=code,
                    name=code,
                    group_id=grp.id,
                    roles=roles_ab,
                    steps=steps,
                    vars=vars_map or {},
                    output_template_mounts=mounts,
                )
                await db.commit()
                pb_id = pb.id
            run = await executor.trigger_run(pb_id, user.id, sf, wait_completion=True)
            assert run is not None and run.status == PlaybookRunStatus.COMPLETED
            return list(sent_records)

        # 场景 1：首步 when 跳过、次步实际首发 -> 次步前正确唤醒 1 次不漏
        res1 = await _run_pb(
            "sc1_when_skip",
            [
                {
                    "id": "skipped_first",
                    "type": "send_command",
                    "target_role": "A",
                    "command": ".不该发",
                    "when": {"var": "vars.flag", "op": "eq", "value": "yes"},
                },
                {"id": "real_first", "type": "send_command", "target_role": "A", "command": ".真正首发"},
                {"id": "second_cmd", "type": "send_command", "target_role": "A", "command": ".第二条"},
            ],
            [{"template_id": t_warm_id, "mount_point": "before_first_send", "enabled": True}],
            vars_map={"flag": "no"},
        )
        assert res1 == [(a1.id, "1"), (a1.id, ".真正首发"), (a1.id, ".第二条")]

        # 场景 2：两轮内层 loop -> 仅首轮唤醒 1 次
        res2 = await _run_pb(
            "sc2_inner_loop",
            [
                {
                    "id": "lp",
                    "type": "loop",
                    "max_iterations": 2,
                    "steps": [
                        {"id": "in_send", "type": "send_command", "target_role": "A", "command": ".循环发"}
                    ],
                }
            ],
            [{"template_id": t_warm_id, "mount_point": "before_first_send", "enabled": True}],
        )
        assert res2 == [(a1.id, "1"), (a1.id, ".循环发"), (a1.id, ".循环发")]

        # 场景 3：挂载 before_steps 含发信步骤 -> 唤醒早于 before_steps 首发，且主步骤不重复唤醒
        res3 = await _run_pb(
            "sc3_before_steps",
            [{"id": "m1", "type": "send_command", "target_role": "A", "command": ".主指令"}],
            [
                {"template_id": t_warm_id, "mount_point": "before_first_send", "enabled": True},
                {"template_id": t_before_id, "mount_point": "before_steps", "enabled": True},
            ],
        )
        assert res3 == [(a1.id, "1"), (a1.id, ".前置片段"), (a1.id, ".主指令")]

        # 场景 4：步骤自带 pre_send_command（2 轮循环内）+ 模板唤醒 -> 步骤自带优先不重发且保持旧循环次数，后续普通步骤也不补发模板
        res4 = await _run_pb(
            "sc4_step_pre_send_priority",
            [
                {
                    "id": "lp_pre",
                    "type": "loop",
                    "max_iterations": 2,
                    "steps": [
                        {
                            "id": "own_pre",
                            "type": "send_command",
                            "target_role": "A",
                            "pre_send_command": "step_wake",
                            "pre_send_delay_seconds": 0.0,
                            "command": ".自带唤醒命令",
                        }
                    ],
                },
                {"id": "after_normal", "type": "send_command", "target_role": "A", "command": ".后续普通命令"},
            ],
            [{"template_id": t_warm_id, "mount_point": "before_first_send", "enabled": True}],
        )
        assert res4 == [
            (a1.id, "step_wake"),
            (a1.id, ".自带唤醒命令"),
            (a1.id, "step_wake"),
            (a1.id, ".自带唤醒命令"),
            (a1.id, ".后续普通命令"),
        ]

        # 场景 5：多账号跨步骤 -> 每个账号首次实际发信前各唤醒 1 次
        res5 = await _run_pb(
            "sc5_multi_acc",
            [
                {"id": "s_a1", "type": "send_command", "target_role": "A", "command": ".A1"},
                {"id": "s_b1", "type": "send_command", "target_role": "B", "command": ".B1"},
                {"id": "s_ab2", "type": "send_command", "target_roles": ["A", "B"], "execution_mode": "sequential", "command": ".AB2"},
            ],
            [{"template_id": t_warm_id, "mount_point": "before_first_send", "enabled": True}],
        )
        assert res5 == [
            (a1.id, "1"),
            (a1.id, ".A1"),
            (a2.id, "1"),
            (a2.id, ".B1"),
            (a1.id, ".AB2"),
            (a2.id, ".AB2"),
        ]

        # 场景 6：在途快照隔离（运行中途修改模板不影响已在途快照，后续新运行生效）
        first_sent_evt = asyncio.Event()
        release_second_evt = asyncio.Event()

        async def _gated_send(account, group, text, **kwargs):
            res = await _fake_send(account, group, text, **kwargs)
            if text == ".快照第一步":
                first_sent_evt.set()
                await release_second_evt.wait()
            return res

        monkeypatch.setattr(pe_module.message_engine, "send", _gated_send)
        sent_records.clear()
        async with sf() as db:
            pb_snap = await PlaybookService.create(
                db,
                owner_user_id=user.id,
                sync_scheduler=False,
                code="sc6_snap",
                name="快照隔离",
                group_id=grp.id,
                roles=roles_ab,
                steps=[
                    {"id": "s1", "type": "send_command", "target_role": "A", "command": ".快照第一步"},
                    {"id": "s2", "type": "send_command", "target_role": "B", "command": ".快照第二步"},
                ],
                output_template_mounts=[
                    {"template_id": t_warm_id, "mount_point": "before_first_send", "enabled": True}
                ],
            )
            await db.commit()
            pb_snap_id = pb_snap.id

        run_task = asyncio.create_task(
            executor.trigger_run(pb_snap_id, user.id, sf, wait_completion=True)
        )
        await asyncio.wait_for(first_sent_evt.wait(), timeout=5.0)
        # 中途把模板唤醒命令改成 "999"
        async with sf() as db:
            await PlaybookOutputTemplateService.update(
                db,
                t_warm_id,
                user.id,
                config={"pre_send_command": "999", "pre_send_delay_seconds": 0.0},
            )
            await db.commit()
        release_second_evt.set()
        run_snap = await run_task
        assert run_snap is not None and run_snap.status == PlaybookRunStatus.COMPLETED
        # 在途快照 B 仍使用旧唤醒词 "1"
        assert sent_records == [(a1.id, "1"), (a1.id, ".快照第一步"), (a2.id, "1"), (a2.id, ".快照第二步")]

        # 后续新运行使用新唤醒词 "999"
        monkeypatch.setattr(pe_module.message_engine, "send", _fake_send)
        sent_records.clear()
        run_new = await executor.trigger_run(pb_snap_id, user.id, sf, wait_completion=True)
        assert run_new is not None and run_new.status == PlaybookRunStatus.COMPLETED
        assert sent_records == [(a1.id, "999"), (a1.id, ".快照第一步"), (a2.id, "999"), (a2.id, ".快照第二步")]
    finally:
        await engine.dispose()


def _build_cr03_over64_counterexample():
    """
    构造 Rev 3 评审复算的精确临界案例：
    - 6 组条件（各自产生 2 种分支，共 2^6 = 64 态，各含不同发信/错峰形成前段峰值 <= 24）；
    - wait 35s；
    - 条件 A 首次发信（模板延迟 30s），触发 64 -> 128 态超 64 前沿压缩（env_must_warmed 不含 A#0，env_may_warmed 含 A#0）；
    - wait 61s 清空 60s 滑窗但保留双集合；
    - B 连续发 26 条（相对 t=0）；
    - wait 40s；
    - A 连发 2 条普通命令：
      * 若 A 已唤醒（直接发信分支）：第 40s 直接发 2 条 -> 60s 群/全局峰值 = 26 + 2 = 28；
      * 若 A 未唤醒（先唤醒分支）：第 40s 发 1 条唤醒（27），+30s 至第 70s（B 的 26 条已过 60s 窗）再发 2 条 -> 仅 27；
      * 单账号峰值 = B 的 26。
    """
    roles = {
        "A": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1},
        "B": {"selector": {"mode": "explicit", "account_ids": [2]}, "min_count": 1},
    }
    for i in range(1, 7):
        roles[f"C{i}"] = {
            "selector": {"mode": "explicit", "account_ids": [100 + i]},
            "min_count": 1,
        }

    steps: list[dict] = []
    # 6 组独立条件发信（每组发 1 条且带 1s 错峰，共 2^6 = 64 个不同相对时间组合，均为前段小流量）
    for i in range(1, 7):
        steps.append(
            {
                "id": f"cond_group_{i}",
                "type": "send_command",
                "target_role": f"C{i}",
                "command": f".c{i}",
                "when": {"var": f"vars.f{i}", "op": "eq", "value": 1},
                "pre_send_command": "x",
                "pre_send_delay_seconds": float(i),
            }
        )
    steps.append({"id": "w35", "type": "wait", "mode": "fixed", "duration_seconds": 35})
    # 条件 A 首次发信：令前沿膨胀到 128 态触发超 64 态压缩
    steps.append(
        {
            "id": "a_opt_first",
            "type": "send_command",
            "target_role": "A",
            "command": ".a_first",
            "when": {"var": "vars.a_go", "op": "eq", "value": 1},
        }
    )
    # 跨 61s 清空所有前段消息窗口，但唤醒状态必须保留
    steps.append({"id": "w61", "type": "wait", "mode": "fixed", "duration_seconds": 61})
    # B 连发 26 条（步骤自带 pre_send=None，通过 loop 25 + 1? 用 26 步无 warmup 误差：首步自带 pre_send 或设 B 先发 25 + 1）
    # 注意 B 若本身未唤醒，第 1 条会触发 1 条模板唤醒(+30s)导致间隔；为了让 B 在 t=0 瞬间发满 26 条，先让 B 唤醒后 wait 61s，
    # 或者将 B 的 26 条设为普通发送前先唤醒一次！这里在 w61 前加入 B 的确定唤醒步骤，使 w61 后 B 已必然唤醒，
    # 于是 B 连续 26 条精准落在同一时刻 t=0，与评审复算完全一致！
    steps.insert(
        -1,
        {"id": "b_pre_warm_before_clear", "type": "send_command", "target_role": "B", "command": ".b_init"},
    )
    steps.append(
        {
            "id": "b_burst_26",
            "type": "loop",
            "max_iterations": 20,
            "steps": [{"id": "b_msg_a", "type": "send_command", "target_role": "B", "command": ".b"}],
        }
    )
    steps.append(
        {
            "id": "b_burst_rest_6",
            "type": "loop",
            "max_iterations": 6,
            "steps": [{"id": "b_msg_b", "type": "send_command", "target_role": "B", "command": ".b2"}],
        }
    )
    steps.append({"id": "w40", "type": "wait", "mode": "fixed", "duration_seconds": 40})
    steps.append({"id": "a_tail_1", "type": "send_command", "target_role": "A", "command": ".a_t1"})
    steps.append({"id": "a_tail_2", "type": "send_command", "target_role": "A", "command": ".a_t2"})

    warmup = {
        "template_id": 1,
        "template_name": "长延迟唤醒",
        "pre_send_command": "1",
        "pre_send_delay_seconds": 30.0,
    }
    return roles, steps, warmup


@pytest.mark.asyncio
async def test_cr03_capacity_over64_compression_28_vs_27_static_and_dynamic():
    """AC10 / CR-03：超 64 态压缩跨 61s 清窗，验证静态与动态估算群/全局 27 阻断 vs 28 放行、单账号 25 阻断 vs 26 放行。"""
    roles, steps, warmup = _build_cr03_over64_counterexample()

    # 1. 静态估算 + trace 核验压缩前后状态数与双分支峰值
    trace: dict = {}
    cap_grp_27 = PlaybookService.estimate_rate_capacity(
        roles,
        steps,
        rate_limit_enabled=True,
        group_rate_limit=27,
        global_rate_limit=100,
        account_rate_limit=100,
        rate_window_seconds=60,
        output_template_warmup=warmup,
        trace=trace,
    )
    assert cap_grp_27.is_sufficient is False
    assert cap_grp_27.estimated_peak_group_messages == 28
    assert cap_grp_27.estimated_peak_account_messages == 26
    assert len(trace["compression_events"]) >= 1
    # 确认确实发生超 64 态压缩，且包络满足 A#0 not in env_must_warmed 且 A#0 in env_may_warmed
    assert any(
        ev["pre_count"] > 64
        and ev["post_count"] == 64
        and "A#0" not in ev["env_must_warmed"]
        and "A#0" in ev["env_may_warmed"]
        for ev in trace["compression_events"]
    ), trace["compression_events"]
    # 确认不确定槽确实分裂推演了直接发送与先唤醒两条分支
    assert any(sp["slot"] == "A#0" for sp in trace["uncertain_splits"]), trace["uncertain_splits"]

    # 2. 群上限 28 放行对照
    cap_grp_28 = PlaybookService.estimate_rate_capacity(
        roles,
        steps,
        rate_limit_enabled=True,
        group_rate_limit=28,
        global_rate_limit=100,
        account_rate_limit=100,
        rate_window_seconds=60,
        output_template_warmup=warmup,
    )
    assert cap_grp_28.is_sufficient is True
    assert cap_grp_28.estimated_peak_group_messages == 28

    # 3. 全局限流 27 阻断 vs 28 放行
    cap_glb_27 = PlaybookService.estimate_rate_capacity(
        roles,
        steps,
        rate_limit_enabled=True,
        group_rate_limit=100,
        global_rate_limit=27,
        account_rate_limit=100,
        rate_window_seconds=60,
        output_template_warmup=warmup,
    )
    cap_glb_28 = PlaybookService.estimate_rate_capacity(
        roles,
        steps,
        rate_limit_enabled=True,
        group_rate_limit=100,
        global_rate_limit=28,
        account_rate_limit=100,
        rate_window_seconds=60,
        output_template_warmup=warmup,
    )
    assert cap_glb_27.is_sufficient is False
    assert cap_glb_28.is_sufficient is True

    # 4. 单账号限流 25 阻断 vs 26 放行
    cap_acc_25 = PlaybookService.estimate_rate_capacity(
        roles,
        steps,
        rate_limit_enabled=True,
        group_rate_limit=100,
        global_rate_limit=100,
        account_rate_limit=25,
        rate_window_seconds=60,
        output_template_warmup=warmup,
    )
    cap_acc_26 = PlaybookService.estimate_rate_capacity(
        roles,
        steps,
        rate_limit_enabled=True,
        group_rate_limit=100,
        global_rate_limit=100,
        account_rate_limit=26,
        rate_window_seconds=60,
        output_template_warmup=warmup,
    )
    assert cap_acc_25.is_sufficient is False
    assert cap_acc_26.is_sufficient is True

    # 5. 动态启动预检（trigger_run enforce_rate_limit_check=True）同步命中 27 阻断
    engine, sf = await _make_db()
    try:
        user, grp, a1, a2 = await _seed_owner_env(sf, username="dyn_cap")
        async with sf() as db:
            extra_accounts = []
            for i in range(1, 7):
                acc = Account(
                    owner_user_id=user.id,
                    phone=f"+861399999000{i}",
                    name=f"C{i}",
                    account_type=AccountType.USER,
                    status=AccountStatus.ACTIVE,
                    session_data=f"s{i}",
                    is_active=True,
                )
                db.add(acc)
                extra_accounts.append(acc)
            await db.flush()
            dyn_roles = {
                "A": {"selector": {"mode": "explicit", "account_ids": [a1.id]}, "min_count": 1},
                "B": {"selector": {"mode": "explicit", "account_ids": [a2.id]}, "min_count": 1},
            }
            for idx, acc in enumerate(extra_accounts, start=1):
                dyn_roles[f"C{idx}"] = {
                    "selector": {"mode": "explicit", "account_ids": [acc.id]},
                    "min_count": 1,
                }
            tpl = await PlaybookOutputTemplateService.create(
                db,
                user.id,
                code="warm_30s",
                name="30s唤醒",
                description="",
                template_type="pre_send_warmup",
                default_mount_point="before_first_send",
                config={"pre_send_command": "1", "pre_send_delay_seconds": 30.0},
            )
            pb = await PlaybookService.create(
                db,
                owner_user_id=user.id,
                sync_scheduler=False,
                code="pb_over64_dyn",
                name="动态超64预检",
                group_id=grp.id,
                roles=dyn_roles,
                steps=steps,
                output_template_mounts=[
                    {"template_id": tpl.id, "mount_point": "before_first_send", "enabled": True}
                ],
            )
            from app.models.system_setting import SystemSetting
            from app.services.system_setting_service import SystemSettingService

            for k, v in (
                (SystemSettingService.RATE_LIMIT_ENABLED, "true"),
                (SystemSettingService.RATE_LIMIT_GROUP, "27"),
                (SystemSettingService.RATE_LIMIT_GLOBAL, "100"),
                (SystemSettingService.RATE_LIMIT_ACCOUNT, "100"),
                (SystemSettingService.RATE_LIMIT_WINDOW_SECONDS, "60"),
            ):
                await db.merge(SystemSetting(key=k, value=v, description="test"))
            await db.commit()
            pb_id = pb.id

        executor = PlaybookExecutor()
        with pytest.raises(PlaybookCapacityBlockedError) as exc_info:
            await executor.trigger_run(
                pb_id, user.id, sf, enforce_rate_limit_check=True, ignore_rate_limit_check=False
            )
        assert exc_info.value.capacity_check.estimated_peak_group_messages == 28
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr03_capacity_matrix_basic_scenarios():
    """AC10：基础矩阵验证（两轮循环仅加 1 条唤醒、before_steps 计入、步骤自带优先不叠加、无挂载零变化）。"""
    roles = {
        "A": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1},
        "B": {"selector": {"mode": "explicit", "account_ids": [2]}, "min_count": 1},
    }
    warmup = {"pre_send_command": "1", "pre_send_delay_seconds": 1.0}

    # 2 轮循环各发 1 条 -> 无模板 2 条；有模板仅多 1 条唤醒 = 3 条（不是 4 条）
    loop_steps = [
        {
            "id": "lp",
            "type": "loop",
            "max_iterations": 2,
            "steps": [{"id": "s", "type": "send_command", "target_role": "A", "command": ".go"}],
        }
    ]
    cap_no_tpl = PlaybookService.estimate_rate_capacity(roles, loop_steps, rate_window_seconds=60)
    cap_with_tpl = PlaybookService.estimate_rate_capacity(
        roles, loop_steps, rate_window_seconds=60, output_template_warmup=warmup
    )
    assert cap_no_tpl.estimated_peak_group_messages == 2
    assert cap_with_tpl.estimated_peak_group_messages == 3

    # 步骤自带 pre_send_command -> 不叠加模板（1 条唤醒 + 1 条主命令 = 2 条）
    own_pre_steps = [
        {
            "id": "s_pre",
            "type": "send_command",
            "target_role": "A",
            "pre_send_command": "hi",
            "pre_send_delay_seconds": 1.0,
            "command": ".go",
        },
        {"id": "s_next", "type": "send_command", "target_role": "A", "command": ".go2"},
    ]
    cap_own = PlaybookService.estimate_rate_capacity(
        roles, own_pre_steps, rate_window_seconds=60, output_template_warmup=warmup
    )
    assert cap_own.estimated_peak_group_messages == 3  # hi + .go + .go2（后续不再加模板）


@pytest.mark.asyncio
async def test_ac11_command_set_export_import_backwards_compatibility():
    """AC11 / R09：导出按 template_code 无损回导；旧版 JSON 省略字段保留原挂载；显式 [] 清空挂载；缺失模板报错。"""
    engine, sf = await _make_db()
    try:
        user, grp, a1, _ = await _seed_owner_env(sf, username="cs_u")
        async with sf() as db:
            t_warm = await PlaybookOutputTemplateService.create(
                db,
                user.id,
                code="warm_cs",
                name="命令集唤醒模板",
                description="",
                template_type="pre_send_warmup",
                default_mount_point="before_first_send",
                config={"pre_send_command": "1", "pre_send_delay_seconds": 1.5},
            )
            pb = await PlaybookService.create(
                db,
                owner_user_id=user.id,
                sync_scheduler=False,
                code="pb_cs",
                name="命令集剧本",
                group_id=grp.id,
                roles={"A": {"selector": {"mode": "explicit", "account_ids": [a1.id]}, "min_count": 1}},
                steps=[{"id": "s1", "type": "send_command", "target_role": "A", "command": ".签到"}],
                output_template_mounts=[
                    {"template_id": t_warm.id, "mount_point": "before_first_send", "enabled": True}
                ],
            )
            await db.commit()

            # 1. 导出含 template_code
            exported = await CommandSetService.export_bundle(db, user.id, pack_name="pack1")
            pb_exp = exported["playbooks"][0]
            assert pb_exp["output_template_mounts"] == [
                {"template_code": "warm_cs", "mount_point": "before_first_send", "enabled": True}
            ]

            # 2. 旧版 JSON 省略 output_template_mounts 覆盖更新已有剧本 -> 保留原挂载！
            legacy_bundle_dict = json.loads(json.dumps(exported))
            legacy_bundle_dict["playbooks"][0].pop("output_template_mounts", None)
            legacy_bundle_dict["playbooks"][0]["name"] = "命令集剧本-旧包更新"
            res_dry = await CommandSetService.import_bundle(
                db,
                user.id,
                CommandSetBundleV1.model_validate(legacy_bundle_dict),
                dry_run=True,
                conflict_mode="overwrite",
            )
            assert res_dry.playbooks_updated == 1
            await CommandSetService.import_bundle(
                db,
                user.id,
                CommandSetBundleV1.model_validate(legacy_bundle_dict),
                dry_run=False,
                conflict_mode="overwrite",
            )
            pb_reloaded = await PlaybookService.get_by_code(db, user.id, "pb_cs")
            assert pb_reloaded is not None and pb_reloaded.name == "命令集剧本-旧包更新"
            assert len(parse_playbook_mounts(pb_reloaded.output_template_mounts_json)) == 1

            # 3. 显式传 output_template_mounts: [] -> 清空原挂载！
            clear_bundle_dict = json.loads(json.dumps(exported))
            clear_bundle_dict["playbooks"][0]["output_template_mounts"] = []
            await CommandSetService.import_bundle(
                db,
                user.id,
                CommandSetBundleV1.model_validate(clear_bundle_dict),
                dry_run=False,
                conflict_mode="overwrite",
            )
            pb_cleared = await PlaybookService.get_by_code(db, user.id, "pb_cs")
            assert pb_cleared is not None
            assert parse_playbook_mounts(pb_cleared.output_template_mounts_json) == []

            # 4. 再用导出包回导 -> 无损恢复挂载
            await CommandSetService.import_bundle(
                db,
                user.id,
                CommandSetBundleV1.model_validate(exported),
                dry_run=False,
                conflict_mode="overwrite",
            )
            pb_restored = await PlaybookService.get_by_code(db, user.id, "pb_cs")
            assert pb_restored is not None
            assert parse_playbook_mounts(pb_restored.output_template_mounts_json) == [
                {"template_id": t_warm.id, "mount_point": "before_first_send", "enabled": True}
            ]

            # 5. 引用不存在的 template_code -> 报明确中文错
            bad_bundle_dict = json.loads(json.dumps(exported))
            bad_bundle_dict["playbooks"][0]["output_template_mounts"] = [
                {"template_code": "non_existent_tpl", "mount_point": "before_first_send", "enabled": True}
            ]
            with pytest.raises(CommandSetValidationError, match="non_existent_tpl"):
                await CommandSetService.import_bundle(
                    db,
                    user.id,
                    CommandSetBundleV1.model_validate(bad_bundle_dict),
                    dry_run=True,
                    conflict_mode="overwrite",
                )
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_output_template_crud_validation_errors():
    """AC07：非法模板类型、空唤醒命令、不匹配挂载点、非法步骤片段与重复代码均被拒绝。"""
    engine, sf = await _make_db()
    try:
        user, _, _, _ = await _seed_owner_env(sf, username="tpl_val")
        async with sf() as db:
            with pytest.raises(ValueError, match="模板类型"):
                await PlaybookOutputTemplateService.create(
                    db, user.id, code="t1", name="错类型", description="",
                    template_type="unknown_type", default_mount_point="before_first_send", config={},
                )
            with pytest.raises(ValueError, match="唤醒命令"):
                await PlaybookOutputTemplateService.create(
                    db, user.id, code="t2", name="空唤醒", description="",
                    template_type="pre_send_warmup", default_mount_point="before_first_send",
                    config={"pre_send_command": "   "},
                )
            with pytest.raises(ValueError, match="挂载在"):
                await PlaybookOutputTemplateService.create(
                    db, user.id, code="t3", name="错挂载点", description="",
                    template_type="pre_send_warmup", default_mount_point="after_steps",
                    config={"pre_send_command": "1"},
                )
            with pytest.raises(ValueError, match="步骤"):
                await PlaybookOutputTemplateService.create(
                    db, user.id, code="t4", name="空步骤片段", description="",
                    template_type="step_snippet", default_mount_point="before_steps",
                    config={"steps": []},
                )
            await PlaybookOutputTemplateService.create(
                db, user.id, code="dup_code", name="首条", description="",
                template_type="pre_send_warmup", default_mount_point="before_first_send",
                config={"pre_send_command": "1"},
            )
            await db.commit()
            with pytest.raises(ValueError, match="已存在"):
                await PlaybookOutputTemplateService.create(
                    db, user.id, code="dup_code", name="重复", description="",
                    template_type="pre_send_warmup", default_mount_point="before_first_send",
                    config={"pre_send_command": "2"},
                )
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_output_template_mount_cross_owner_and_duplicate_warmup_rejected():
    """AC07/AC08：跨用户挂载模板或重复启用多个唤醒模板均被拒绝。"""
    engine, sf = await _make_db()
    try:
        user_a, grp_a, a1, _ = await _seed_owner_env(sf, username="mnt_a")
        user_b, _, _, _ = await _seed_owner_env(sf, username="mnt_b")
        async with sf() as db:
            tpl_b = await PlaybookOutputTemplateService.create(
                db, user_b.id, code="b_warm", name="B唤醒", description="",
                template_type="pre_send_warmup", default_mount_point="before_first_send",
                config={"pre_send_command": "1"},
            )
            tpl_a1 = await PlaybookOutputTemplateService.create(
                db, user_a.id, code="a_warm1", name="A唤醒1", description="",
                template_type="pre_send_warmup", default_mount_point="before_first_send",
                config={"pre_send_command": "1"},
            )
            tpl_a2 = await PlaybookOutputTemplateService.create(
                db, user_a.id, code="a_warm2", name="A唤醒2", description="",
                template_type="pre_send_warmup", default_mount_point="before_first_send",
                config={"pre_send_command": "2"},
            )
            await db.commit()

            roles = {"A": {"selector": {"mode": "explicit", "account_ids": [a1.id]}, "min_count": 1}}
            steps = [{"id": "s1", "type": "send_command", "target_role": "A", "command": ".签到"}]

            with pytest.raises(ValueError, match="不存在"):
                await PlaybookService.create(
                    db, owner_user_id=user_a.id, sync_scheduler=False, code="pb_x", name="越权",
                    group_id=grp_a.id, roles=roles, steps=steps,
                    output_template_mounts=[{"template_id": tpl_b.id, "mount_point": "before_first_send", "enabled": True}],
                )

            with pytest.raises(ValueError, match="仅允许启用 1 个"):
                await PlaybookService.create(
                    db, owner_user_id=user_a.id, sync_scheduler=False, code="pb_dup_w", name="双唤醒",
                    group_id=grp_a.id, roles=roles, steps=steps,
                    output_template_mounts=[
                        {"template_id": tpl_a1.id, "mount_point": "before_first_send", "enabled": True},
                        {"template_id": tpl_a2.id, "mount_point": "before_first_send", "enabled": True},
                    ],
                )
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_output_template_custom_update_and_unreferenced_delete():
    """AC07：自定义模板支持完整更新及无引用时正常删除。"""
    engine, sf = await _make_db()
    try:
        user, _, _, _ = await _seed_owner_env(sf, username="crud_ok")
        async with sf() as db:
            tpl = await PlaybookOutputTemplateService.create(
                db, user.id, code="custom_snip", name="初版片段", description="desc1",
                template_type="step_snippet", default_mount_point="after_steps",
                config={"steps": [{"id": "s1", "type": "wait", "mode": "fixed", "duration_seconds": 2}]},
            )
            await db.commit()
            updated = await PlaybookOutputTemplateService.update(
                db, tpl.id, user.id, name="改版片段", description="desc2", is_active=False
            )
            await db.commit()
            assert updated is not None and updated.name == "改版片段" and updated.is_active is False
            deleted = await PlaybookOutputTemplateService.delete(db, tpl.id, user.id)
            await db.commit()
            assert deleted is True
            assert await db.get(PlaybookOutputTemplate, tpl.id) is None
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_disabled_mount_ignored_in_runtime_and_capacity(monkeypatch):
    """AC08/AC09：挂载项 enabled=False 时，运行时与容量预检均不生效。"""
    engine, sf = await _make_db()
    try:
        user, grp, a1, _ = await _seed_owner_env(sf, username="dis_mnt")
        sent: list[str] = []

        async def _allow_rl(_aid, _gid):
            return {"allowed": True, "reason": ""}

        async def _fake_send(account, group, text, **kwargs):
            sent.append(text)
            return SendResult(success=True, message_id=len(sent) + 1, execution_time_ms=1.0)

        monkeypatch.setattr(pe_module.rate_limiter, "check_all", _allow_rl)
        monkeypatch.setattr(pe_module.task_executor, "account_send_lock", _ok_send_lock)
        monkeypatch.setattr(pe_module.message_engine, "send", _fake_send)

        async with sf() as db:
            tpl = await PlaybookOutputTemplateService.create(
                db, user.id, code="warm_off", name="关闭唤醒", description="",
                template_type="pre_send_warmup", default_mount_point="before_first_send",
                config={"pre_send_command": "1", "pre_send_delay_seconds": 0.0},
            )
            pb = await PlaybookService.create(
                db, owner_user_id=user.id, sync_scheduler=False, code="pb_dis_mnt", name="关闭挂载",
                group_id=grp.id,
                roles={"A": {"selector": {"mode": "explicit", "account_ids": [a1.id]}, "min_count": 1}},
                steps=[{"id": "s1", "type": "send_command", "target_role": "A", "command": ".本体"}],
                output_template_mounts=[
                    {"template_id": tpl.id, "mount_point": "before_first_send", "enabled": False}
                ],
            )
            await db.commit()
            pb_id = pb.id

        executor = PlaybookExecutor()
        run = await executor.trigger_run(pb_id, user.id, sf, wait_completion=True)
        assert run is not None and run.status == PlaybookRunStatus.COMPLETED
        assert sent == [".本体"]
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr03_capacity_step_snippets_counted_before_and_after():
    """AC10：before_steps 与 after_steps 步骤片段中的发信步骤均纳入容量预检统计。"""
    roles = {"A": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1}}
    t_before = PlaybookOutputTemplate(
        id=10, owner_user_id=1, code="b", name="b", template_type="step_snippet",
        default_mount_point="before_steps", is_active=True,
        config_json=json.dumps({"steps": [{"id": "pre1", "type": "send_command", "target_role": "A", "command": ".b"}]}),
    )
    t_after = PlaybookOutputTemplate(
        id=11, owner_user_id=1, code="a", name="a", template_type="step_snippet",
        default_mount_point="after_steps", is_active=True,
        config_json=json.dumps({"steps": [{"id": "post1", "type": "send_command", "target_role": "A", "command": ".a"}]}),
    )
    expanded = expand_playbook_with_output_templates(
        [{"id": "m1", "type": "send_command", "target_role": "A", "command": ".m"}],
        [
            ({"template_id": 10, "mount_point": "before_steps", "enabled": True}, t_before),
            ({"template_id": 11, "mount_point": "after_steps", "enabled": True}, t_after),
        ],
    )
    cap = PlaybookService.estimate_rate_capacity(roles, expanded["effective_steps"], rate_window_seconds=60)
    assert cap.estimated_peak_group_messages == 3
    assert cap.estimated_peak_account_messages == 3


@pytest.mark.asyncio
async def test_cr03_capacity_conditional_first_send_small_dual_branch():
    """AC10 / CR-03：无压缩小状态空间中，条件首发 + 后续发信精确追踪双分支最大值。"""
    roles = {"A": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1}}
    steps = [
        {"id": "c1", "type": "send_command", "target_role": "A", "command": ".c1", "when": {"var": "vars.x", "op": "eq", "value": 1}},
        {"id": "m1", "type": "send_command", "target_role": "A", "command": ".m1"},
    ]
    warmup = {"pre_send_command": "1", "pre_send_delay_seconds": 1.0}
    cap = PlaybookService.estimate_rate_capacity(roles, steps, rate_window_seconds=60, output_template_warmup=warmup)
    # 若 c1 执行：1(唤醒) + .c1 + .m1 = 3；若 c1 跳过：1(唤醒) + .m1 = 2 -> 峰值 3
    assert cap.estimated_peak_group_messages == 3


@pytest.mark.asyncio
async def test_cr03_capacity_dynamic_over64_passes_at_limit_28(monkeypatch):
    """AC10 / CR-03：动态启动预检在群限流为 28 时放行超 64 态临界案例并正常执行完成。"""
    _, steps, _ = _build_cr03_over64_counterexample()
    engine, sf = await _make_db()
    try:
        user, grp, a1, a2 = await _seed_owner_env(sf, username="dyn_cap_28")
        async with sf() as db:
            extra_accounts = []
            for i in range(1, 7):
                acc = Account(
                    owner_user_id=user.id, phone=f"+861388888000{i}", name=f"D{i}",
                    account_type=AccountType.USER, status=AccountStatus.ACTIVE,
                    session_data=f"sd{i}", is_active=True,
                )
                db.add(acc)
                extra_accounts.append(acc)
            await db.flush()
            dyn_roles = {
                "A": {"selector": {"mode": "explicit", "account_ids": [a1.id]}, "min_count": 1},
                "B": {"selector": {"mode": "explicit", "account_ids": [a2.id]}, "min_count": 1},
            }
            for idx, acc in enumerate(extra_accounts, start=1):
                dyn_roles[f"C{idx}"] = {"selector": {"mode": "explicit", "account_ids": [acc.id]}, "min_count": 1}
            tpl = await PlaybookOutputTemplateService.create(
                db, user.id, code="warm_30s_ok", name="30s唤醒", description="",
                template_type="pre_send_warmup", default_mount_point="before_first_send",
                config={"pre_send_command": "1", "pre_send_delay_seconds": 30.0},
            )
            pb = await PlaybookService.create(
                db, owner_user_id=user.id, sync_scheduler=False, code="pb_over64_ok28", name="放行28",
                group_id=grp.id, roles=dyn_roles, steps=steps,
                output_template_mounts=[{"template_id": tpl.id, "mount_point": "before_first_send", "enabled": True}],
            )
            from app.models.system_setting import SystemSetting
            from app.services.system_setting_service import SystemSettingService
            for k, v in (
                (SystemSettingService.RATE_LIMIT_ENABLED, "true"),
                (SystemSettingService.RATE_LIMIT_GROUP, "28"),
                (SystemSettingService.RATE_LIMIT_GLOBAL, "28"),
                (SystemSettingService.RATE_LIMIT_ACCOUNT, "26"),
                (SystemSettingService.RATE_LIMIT_WINDOW_SECONDS, "60"),
            ):
                await db.merge(SystemSetting(key=k, value=v, description="test"))
            await db.commit()
            pb_id = pb.id

        async def _allow_rl(_aid, _gid):
            return {"allowed": True, "reason": ""}

        async def _fast_send(account, group, text, **kwargs):
            return SendResult(success=True, message_id=99, execution_time_ms=1.0)

        async def _fast_watch(*args, **kwargs):
            from types import SimpleNamespace
            return SimpleNamespace(
                status="ok", human_verify_account_id=None, error=None,
                bot_reply_text=None, bot_reply_msg_id=None, execution_time_ms=0.1,
                max_seen_msg_id=None,
            )

        monkeypatch.setattr(pe_module.rate_limiter, "check_all", _allow_rl)
        monkeypatch.setattr(pe_module.task_executor, "account_send_lock", _ok_send_lock)
        monkeypatch.setattr(pe_module.message_engine, "send", _fast_send)
        monkeypatch.setattr(pe_module.message_engine, "watch_human_verify", _fast_watch)
        executor = PlaybookExecutor()
        orig_sleep = executor._interruptible_sleep
        fake_mono = [0.0]

        async def _slow_hb_cfg(_dbf):
            return {
                "playbook_heartbeat_interval_seconds": 99.0,
                "playbook_running_lease_seconds": 300,
                "playbook_drain_timeout_seconds": 5.0,
                "playbook_poll_interval_seconds": 5.0,
            }

        async def _fast_step_sleep(s, *evts):
            if abs(float(s) - 99.0) < 0.01:
                return await orig_sleep(s, *evts)
            fake_mono[0] += float(s) + 0.001
            await asyncio.sleep(0)
            return True

        monkeypatch.setattr(executor, "_now_mono", lambda: fake_mono[0])
        monkeypatch.setattr(executor, "_resolve_playbook_engine_config", _slow_hb_cfg)
        monkeypatch.setattr(executor, "_interruptible_sleep", _fast_step_sleep)

        run = await executor.trigger_run(
            pb_id, user.id, sf, enforce_rate_limit_check=True, ignore_rate_limit_check=False, wait_completion=True
        )
        assert run is not None and run.status == PlaybookRunStatus.COMPLETED
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr03_capacity_rate_limit_disabled_allows():
    """AC10：关闭限流开关时，即使高并发发信也直接标记 is_sufficient=True。"""
    roles, steps, warmup = _build_cr03_over64_counterexample()
    cap = PlaybookService.estimate_rate_capacity(
        roles, steps, rate_limit_enabled=False, group_rate_limit=5, output_template_warmup=warmup
    )
    assert cap.is_sufficient is True


@pytest.mark.asyncio
async def test_ac08_legacy_playbook_unmounted_runs_identically(monkeypatch):
    """AC08：未挂载任何输出模板的存量剧本行为与历史完全一致。"""
    engine, sf = await _make_db()
    try:
        user, grp, a1, _ = await _seed_owner_env(sf, username="legacy_pb")
        sent: list[str] = []

        async def _allow_rl(_aid, _gid):
            return {"allowed": True, "reason": ""}

        async def _fake_send(account, group, text, **kwargs):
            sent.append(text)
            return SendResult(success=True, message_id=len(sent) + 1, execution_time_ms=1.0)

        monkeypatch.setattr(pe_module.rate_limiter, "check_all", _allow_rl)
        monkeypatch.setattr(pe_module.task_executor, "account_send_lock", _ok_send_lock)
        monkeypatch.setattr(pe_module.message_engine, "send", _fake_send)

        async with sf() as db:
            pb = await PlaybookService.create(
                db, owner_user_id=user.id, sync_scheduler=False, code="pb_legacy", name="存量",
                group_id=grp.id,
                roles={"A": {"selector": {"mode": "explicit", "account_ids": [a1.id]}, "min_count": 1}},
                steps=[{"id": "s1", "type": "send_command", "target_role": "A", "command": ".老指令"}],
            )
            await db.commit()
            pb_id = pb.id

        executor = PlaybookExecutor()
        run = await executor.trigger_run(pb_id, user.id, sf, wait_completion=True)
        assert run is not None and run.status == PlaybookRunStatus.COMPLETED
        assert sent == [".老指令"]
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_command_set_import_incompatible_mount_point_rejected():
    """AC11：命令集导入中模板类型与挂载点不兼容时 dry_run 即拦截报错。"""
    engine, sf = await _make_db()
    try:
        user, grp, a1, _ = await _seed_owner_env(sf, username="cs_err")
        async with sf() as db:
            await PlaybookOutputTemplateService.create(
                db, user.id, code="warm_only", name="唤醒", description="",
                template_type="pre_send_warmup", default_mount_point="before_first_send",
                config={"pre_send_command": "1"},
            )
            await db.commit()
            bundle = CommandSetBundleV1.model_validate({
                "schema_version": "1.0",
                "pack_name": "bad_mount_pack",
                "playbooks": [{
                    "code": "pb_bad_mp",
                    "name": "错误挂载点",
                    "group_id": grp.id,
                    "roles": {"A": {"selector": {"mode": "explicit", "account_ids": [a1.id]}, "min_count": 1}},
                    "steps": [{"id": "s1", "type": "send_command", "target_role": "A", "command": ".ok"}],
                    "output_template_mounts": [
                        {"template_code": "warm_only", "mount_point": "after_steps", "enabled": True}
                    ],
                }],
            })
            with pytest.raises(CommandSetValidationError, match="挂载"):
                await CommandSetService.import_bundle(db, user.id, bundle, dry_run=True)
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr_c03_template_update_and_reenable_rejects_incompatible_mounted_playbook():
    """CR-C03：更新或重新启用已被挂载的 step_snippet 模板时，若会导致引用剧本存在未定义 target_role，立即拒绝保存并零脏写。"""
    engine, sf = await _make_db()
    try:
        user, grp, a1, _ = await _seed_owner_env(sf, username="crc03_upd")
        async with sf() as db:
            tpl = await PlaybookOutputTemplateService.create(
                db, user.id, code="after_ok", name="收尾模板", description="",
                template_type="step_snippet", default_mount_point="after_steps",
                config={"steps": [{"id": "post_1", "type": "send_command", "target_role": "A", "command": ".收尾"}]},
            )
            await PlaybookService.create(
                db, owner_user_id=user.id, sync_scheduler=False, code="pb_ref_after", name="引用收尾剧本",
                group_id=grp.id,
                roles={"A": {"selector": {"mode": "explicit", "account_ids": [a1.id]}, "min_count": 1}},
                steps=[{"id": "main_1", "type": "send_command", "target_role": "A", "command": ".主指令"}],
                output_template_mounts=[{"template_id": tpl.id, "mount_point": "after_steps", "enabled": True}],
            )
            await db.commit()
            tpl_id = tpl.id

        # 1. 直接把已挂载启用模板改为不存在的 target_role="GHOST" -> 保存即被拒
        async with sf() as db:
            with pytest.raises(ValueError, match="引用该模板的剧本"):
                await PlaybookOutputTemplateService.update(
                    db, tpl_id, user.id,
                    config={"steps": [{"id": "post_1", "type": "send_command", "target_role": "GHOST", "command": ".收尾"}]},
                )
            await db.rollback()

        # 2. 先停用再修改（停用态允许编辑），但随后尝试重新启用 -> 立即被拒并保持停用态
        async with sf() as db:
            await PlaybookOutputTemplateService.update(
                db, tpl_id, user.id,
                is_active=False,
                config={"steps": [{"id": "post_1", "type": "send_command", "target_role": "GHOST", "command": ".收尾"}]},
            )
            await db.commit()

        async with sf() as db:
            with pytest.raises(ValueError, match="引用该模板的剧本"):
                await PlaybookOutputTemplateService.update(db, tpl_id, user.id, is_active=True)
            await db.rollback()

        async with sf() as db:
            fresh = await db.get(PlaybookOutputTemplate, tpl_id)
            assert fresh is not None and fresh.is_active is False
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr_c03_prelaunch_rejects_invalid_expanded_snapshot_zero_messages_sent(monkeypatch):
    """CR-C03：即使底层数据被越过保存校验改坏（如 after_steps 指向不存在角色），手动单次/定时/循环续轮均在发射前零发信拒绝。"""
    from app.workers import scheduler as scheduler_module
    from app.workers.playbook_executor import PlaybookInvalidConfigError
    from app.models.playbook_manual_batch import PlaybookManualBatchStatus

    engine, sf = await _make_db()
    try:
        user, grp, a1, _ = await _seed_owner_env(sf, username="crc03_launch")
        sent: list[str] = []

        async def _allow_rl(_aid, _gid):
            return {"allowed": True, "reason": ""}

        async def _fake_send(account, group, text, **kwargs):
            sent.append(text)
            return SendResult(success=True, message_id=len(sent) + 10, execution_time_ms=1.0)

        monkeypatch.setattr(pe_module.rate_limiter, "check_all", _allow_rl)
        monkeypatch.setattr(pe_module.task_executor, "account_send_lock", _ok_send_lock)
        monkeypatch.setattr(pe_module.message_engine, "send", _fake_send)

        async with sf() as db:
            tpl = await PlaybookOutputTemplateService.create(
                db, user.id, code="after_corrupt", name="后置片段", description="",
                template_type="step_snippet", default_mount_point="after_steps",
                config={"steps": [{"id": "post_1", "type": "send_command", "target_role": "A", "command": ".收尾"}]},
            )
            pb = await PlaybookService.create(
                db, owner_user_id=user.id, sync_scheduler=False, code="pb_corrupt", name="校验防线剧本",
                group_id=grp.id,
                roles={"A": {"selector": {"mode": "explicit", "account_ids": [a1.id]}, "min_count": 1}},
                steps=[{"id": "main_1", "type": "send_command", "target_role": "A", "command": ".前置真实命令"}],
                output_template_mounts=[{"template_id": tpl.id, "mount_point": "after_steps", "enabled": True}],
            )
            await db.commit()
            tpl_id, pb_id = tpl.id, pb.id

        # 绕过服务校验直接篡改 DB 里的模板 JSON，模拟脏数据/历史异常快照
        async with sf() as db:
            t_raw = await db.get(PlaybookOutputTemplate, tpl_id)
            assert t_raw is not None
            t_raw.config_json = json.dumps(
                {"steps": [{"id": "post_1", "type": "send_command", "target_role": "NO_SUCH_ROLE", "command": ".炸"}]},
                ensure_ascii=False,
            )
            await db.commit()

        executor = PlaybookExecutor()
        monkeypatch.setattr(pe_module, "playbook_executor", executor)

        # 1. 手动单次 trigger_run -> 发射前直接抛 PlaybookInvalidConfigError 且零发信
        with pytest.raises(PlaybookInvalidConfigError):
            await executor.trigger_run(pb_id, user.id, sf, wait_completion=True)
        assert sent == []

        # 2. 定时调度 _execute_playbook -> 记录 trigger_error 且零发信
        await scheduler_module._execute_playbook(pb_id, db_factory=sf)
        assert sent == []
        async with sf() as db:
            p_chk = await db.get(Playbook, pb_id)
            assert p_chk is not None and p_chk.last_schedule_status == "trigger_error"

        # 3. 改回合法模板先跑第 1 轮，在轮间再改坏模板 -> 第 2 轮发射前拒绝并 FAILED 收口（第 2 轮零发信）
        async with sf() as db:
            t_raw = await db.get(PlaybookOutputTemplate, tpl_id)
            assert t_raw is not None
            t_raw.config_json = json.dumps(
                {"steps": [{"id": "post_1", "type": "send_command", "target_role": "A", "command": ".正常收尾"}]},
                ensure_ascii=False,
            )
            await db.commit()

        orig_sleep = executor._interruptible_sleep

        async def _fast_batch_sleep(s, *evts):
            from app.services.maintenance_state import maintenance_gate
            if maintenance_gate.drain_started_event in evts:
                return await orig_sleep(0.01, *evts)
            return await orig_sleep(s, *evts)

        async def _corrupt_before_r2(stage: str, batch_id: int, round_index: int):
            if stage == "after_sleep_before_lock" and round_index == 2:
                async with sf() as db:
                    t_r = await db.get(PlaybookOutputTemplate, tpl_id)
                    assert t_r is not None
                    t_r.config_json = json.dumps(
                        {"steps": [{"id": "post_1", "type": "send_command", "target_role": "NO_SUCH_ROLE", "command": ".炸"}]},
                        ensure_ascii=False,
                    )
                    await db.commit()

        monkeypatch.setattr(executor, "_interruptible_sleep", _fast_batch_sleep)
        monkeypatch.setattr(executor, "_batch_sync_hook", _corrupt_before_r2)
        res = await executor.start_manual_batch(
            pb_id, user.id, sf, loop_count=2, interval_seconds=1, wait_completion=True
        )
        assert res is not None
        batch, _ = res
        assert batch.status == PlaybookManualBatchStatus.FAILED
        assert batch.executed_rounds == 1
        # 仅第 1 轮发了 2 条，第 2 轮零发信
        assert sent == [".前置真实命令", ".正常收尾"]
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr_c07_ac10_five_scenarios_static_and_dynamic_capacity_enforcement(monkeypatch):
    """CR-C07 / AC10：5 大场景（when 跳过、两轮循环、before_steps 发信、步骤自带优先、多账号）同时验证静态估算与动态 enforce_rate_limit_check 精确边界阻断/放行。"""
    from app.models.system_setting import SystemSetting
    from app.services.system_setting_service import SystemSettingService

    engine, sf = await _make_db()
    try:
        user, grp, a1, a2 = await _seed_owner_env(sf, username="ac10_5sc")
        executor = PlaybookExecutor()
        sent: list[tuple[int, str]] = []

        async def _allow_rl(_aid, _gid):
            return {"allowed": True, "reason": ""}

        async def _fake_send(account, group, text, **kwargs):
            sent.append((account.id, text))
            return SendResult(success=True, message_id=len(sent) + 1, execution_time_ms=1.0)

        monkeypatch.setattr(pe_module.rate_limiter, "check_all", _allow_rl)
        monkeypatch.setattr(pe_module.task_executor, "account_send_lock", _ok_send_lock)
        monkeypatch.setattr(pe_module.message_engine, "send", _fake_send)

        async with sf() as db:
            t_warm = await PlaybookOutputTemplateService.create(
                db, user.id, code="w_ac10", name="唤醒", description="",
                template_type="pre_send_warmup", default_mount_point="before_first_send",
                config={"pre_send_command": "1", "pre_send_delay_seconds": 0.0},
            )
            t_before = await PlaybookOutputTemplateService.create(
                db, user.id, code="b_ac10", name="前置", description="",
                template_type="step_snippet", default_mount_point="before_steps",
                config={"steps": [{"id": "pre_s", "type": "send_command", "target_role": "A", "command": ".前置"}]},
            )
            await db.commit()
            tw_id, tb_id = t_warm.id, t_before.id

        roles_ab = {
            "A": {"selector": {"mode": "explicit", "account_ids": [a1.id]}, "min_count": 1},
            "B": {"selector": {"mode": "explicit", "account_ids": [a2.id]}, "min_count": 1},
        }
        cases = [
            # (code, steps, mounts, expected_group_peak)
            (
                "ac10_sc1_when",
                [
                    {"id": "skip1", "type": "send_command", "target_role": "A", "command": ".c1", "when": {"var": "vars.f", "op": "eq", "value": "y"}},
                    {"id": "main1", "type": "send_command", "target_role": "A", "command": ".m1"},
                ],
                [{"template_id": tw_id, "mount_point": "before_first_send", "enabled": True}],
                3,  # 最坏路径：唤醒(1) + c1 + m1 = 3
            ),
            (
                "ac10_sc2_loop2",
                [{"id": "lp", "type": "loop", "max_iterations": 2, "steps": [{"id": "s", "type": "send_command", "target_role": "A", "command": ".l"}]}],
                [{"template_id": tw_id, "mount_point": "before_first_send", "enabled": True}],
                3,  # 唤醒(1) + 2 轮发信 = 3（绝非 4）
            ),
            (
                "ac10_sc3_before",
                [{"id": "m1", "type": "send_command", "target_role": "A", "command": ".m"}],
                [
                    {"template_id": tw_id, "mount_point": "before_first_send", "enabled": True},
                    {"template_id": tb_id, "mount_point": "before_steps", "enabled": True},
                ],
                3,  # 唤醒(1) + .前置 + .m = 3
            ),
            (
                "ac10_sc4_own_pre",
                [
                    {"id": "lp", "type": "loop", "max_iterations": 2, "steps": [{"id": "p", "type": "send_command", "target_role": "A", "pre_send_command": "w", "pre_send_delay_seconds": 0.0, "command": ".p"}]},
                    {"id": "after", "type": "send_command", "target_role": "A", "command": ".after"},
                ],
                [{"template_id": tw_id, "mount_point": "before_first_send", "enabled": True}],
                5,  # (w + .p) * 2 + .after = 5（不叠加模板）
            ),
            (
                "ac10_sc5_multi_acc",
                [
                    {"id": "sa", "type": "send_command", "target_role": "A", "command": ".a"},
                    {"id": "sb", "type": "send_command", "target_role": "B", "command": ".b"},
                ],
                [{"template_id": tw_id, "mount_point": "before_first_send", "enabled": True}],
                4,  # A(唤醒+.a) + B(唤醒+.b) = 4
            ),
        ]

        for code, steps, mounts, exp_peak in cases:
            async with sf() as db:
                pb = await PlaybookService.create(
                    db, owner_user_id=user.id, sync_scheduler=False, code=code, name=code,
                    group_id=grp.id, roles=roles_ab, steps=steps, output_template_mounts=mounts,
                )
                # 1. 静态估算命中精确峰值
                tmap = await PlaybookOutputTemplateService.load_templates_map_for_playbooks(db, user.id, [pb])
                entries = [(m, tmap[m["template_id"]]) for m in mounts]
                exp = expand_playbook_with_output_templates(steps, entries)
                cap_static = PlaybookService.estimate_rate_capacity(
                    roles_ab, exp["effective_steps"], rate_limit_enabled=True,
                    group_rate_limit=exp_peak - 1, global_rate_limit=100, account_rate_limit=100,
                    rate_window_seconds=60, output_template_warmup=exp["output_template_warmup"],
                )
                assert cap_static.estimated_peak_group_messages == exp_peak, code
                assert cap_static.is_sufficient is False, code

                # 2. 动态预检 group=exp_peak-1 -> 阻断且零发信
                for k, v in (
                    (SystemSettingService.RATE_LIMIT_ENABLED, "true"),
                    (SystemSettingService.RATE_LIMIT_GROUP, str(exp_peak - 1)),
                    (SystemSettingService.RATE_LIMIT_GLOBAL, "100"),
                    (SystemSettingService.RATE_LIMIT_ACCOUNT, "100"),
                    (SystemSettingService.RATE_LIMIT_WINDOW_SECONDS, "60"),
                ):
                    await db.merge(SystemSetting(key=k, value=v, description="test"))
                await db.commit()
                pb_id = pb.id

            sent.clear()
            with pytest.raises(PlaybookCapacityBlockedError) as exc_blk:
                await executor.trigger_run(pb_id, user.id, sf, enforce_rate_limit_check=True, wait_completion=True)
            assert exc_blk.value.capacity_check.estimated_peak_group_messages == exp_peak
            assert sent == []

            # 3. 动态预检 group=exp_peak -> 放行并完成
            async with sf() as db:
                await db.merge(SystemSetting(key=SystemSettingService.RATE_LIMIT_GROUP, value=str(exp_peak), description="test"))
                await db.commit()
            run = await executor.trigger_run(pb_id, user.id, sf, enforce_rate_limit_check=True, wait_completion=True)
            assert run is not None and run.status == PlaybookRunStatus.COMPLETED
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr_c07_over64_dynamic_isolated_single_layer_thresholds(monkeypatch):
    """CR-C07 / AC10：超 64 态动态预检逐层独立验证（单群 27拒/28放、全局 27拒/28放、单账号 25拒/26放，每次隔离其余两层为 100）。"""
    from app.models.system_setting import SystemSetting
    from app.services.system_setting_service import SystemSettingService

    _, steps, _ = _build_cr03_over64_counterexample()
    engine, sf = await _make_db()
    try:
        user, grp, a1, a2 = await _seed_owner_env(sf, username="dyn_iso_layers")
        async with sf() as db:
            extra_accounts = []
            for i in range(1, 7):
                acc = Account(
                    owner_user_id=user.id, phone=f"+861377777000{i}", name=f"L{i}",
                    account_type=AccountType.USER, status=AccountStatus.ACTIVE,
                    session_data=f"sl{i}", is_active=True,
                )
                db.add(acc)
                extra_accounts.append(acc)
            await db.flush()
            dyn_roles = {
                "A": {"selector": {"mode": "explicit", "account_ids": [a1.id]}, "min_count": 1},
                "B": {"selector": {"mode": "explicit", "account_ids": [a2.id]}, "min_count": 1},
            }
            for idx, acc in enumerate(extra_accounts, start=1):
                dyn_roles[f"C{idx}"] = {"selector": {"mode": "explicit", "account_ids": [acc.id]}, "min_count": 1}
            tpl = await PlaybookOutputTemplateService.create(
                db, user.id, code="warm_30s_iso", name="30s唤醒", description="",
                template_type="pre_send_warmup", default_mount_point="before_first_send",
                config={"pre_send_command": "1", "pre_send_delay_seconds": 30.0},
            )
            pb = await PlaybookService.create(
                db, owner_user_id=user.id, sync_scheduler=False, code="pb_over64_iso", name="三层独立动态验证",
                group_id=grp.id, roles=dyn_roles, steps=steps,
                output_template_mounts=[{"template_id": tpl.id, "mount_point": "before_first_send", "enabled": True}],
            )
            await db.commit()
            pb_id = pb.id

        async def _allow_rl(_aid, _gid):
            return {"allowed": True, "reason": ""}

        async def _fast_send(account, group, text, **kwargs):
            return SendResult(success=True, message_id=99, execution_time_ms=1.0)

        async def _fast_watch(*args, **kwargs):
            from types import SimpleNamespace
            return SimpleNamespace(
                status="ok", human_verify_account_id=None, error=None,
                bot_reply_text=None, bot_reply_msg_id=None, execution_time_ms=0.1,
                max_seen_msg_id=None,
            )

        monkeypatch.setattr(pe_module.rate_limiter, "check_all", _allow_rl)
        monkeypatch.setattr(pe_module.task_executor, "account_send_lock", _ok_send_lock)
        monkeypatch.setattr(pe_module.message_engine, "send", _fast_send)
        monkeypatch.setattr(pe_module.message_engine, "watch_human_verify", _fast_watch)
        executor = PlaybookExecutor()
        orig_sleep = executor._interruptible_sleep
        fake_mono = [0.0]

        async def _slow_hb_cfg(_dbf):
            return {
                "playbook_heartbeat_interval_seconds": 99.0,
                "playbook_running_lease_seconds": 300,
                "playbook_drain_timeout_seconds": 5.0,
                "playbook_poll_interval_seconds": 5.0,
            }

        async def _fast_step_sleep(s, *evts):
            if abs(float(s) - 99.0) < 0.01:
                return await orig_sleep(s, *evts)
            fake_mono[0] += float(s) + 0.001
            await asyncio.sleep(0)
            return True

        monkeypatch.setattr(executor, "_now_mono", lambda: fake_mono[0])
        monkeypatch.setattr(executor, "_resolve_playbook_engine_config", _slow_hb_cfg)
        monkeypatch.setattr(executor, "_interruptible_sleep", _fast_step_sleep)

        async def _set_limits(grp_lim: int, glb_lim: int, acc_lim: int):
            async with sf() as db:
                for k, v in (
                    (SystemSettingService.RATE_LIMIT_ENABLED, "true"),
                    (SystemSettingService.RATE_LIMIT_GROUP, str(grp_lim)),
                    (SystemSettingService.RATE_LIMIT_GLOBAL, str(glb_lim)),
                    (SystemSettingService.RATE_LIMIT_ACCOUNT, str(acc_lim)),
                    (SystemSettingService.RATE_LIMIT_WINDOW_SECONDS, "60"),
                ):
                    await db.merge(SystemSetting(key=k, value=v, description="test"))
                await db.commit()

        # 1. 仅单群层卡界（全局=100, 单号=100）：27 阻断 vs 28 放行
        await _set_limits(27, 100, 100)
        with pytest.raises(PlaybookCapacityBlockedError):
            await executor.trigger_run(pb_id, user.id, sf, enforce_rate_limit_check=True, wait_completion=True)
        await _set_limits(28, 100, 100)
        r_grp = await executor.trigger_run(pb_id, user.id, sf, enforce_rate_limit_check=True, wait_completion=True)
        assert r_grp is not None and r_grp.status == PlaybookRunStatus.COMPLETED

        # 2. 仅全局层卡界（单群=100, 单号=100）：27 阻断 vs 28 放行
        await _set_limits(100, 27, 100)
        with pytest.raises(PlaybookCapacityBlockedError):
            await executor.trigger_run(pb_id, user.id, sf, enforce_rate_limit_check=True, wait_completion=True)
        await _set_limits(100, 28, 100)
        r_glb = await executor.trigger_run(pb_id, user.id, sf, enforce_rate_limit_check=True, wait_completion=True)
        assert r_glb is not None and r_glb.status == PlaybookRunStatus.COMPLETED

        # 3. 仅单账号层卡界（单群=100, 全局=100）：25 阻断 vs 26 放行
        await _set_limits(100, 100, 25)
        with pytest.raises(PlaybookCapacityBlockedError):
            await executor.trigger_run(pb_id, user.id, sf, enforce_rate_limit_check=True, wait_completion=True)
        await _set_limits(100, 100, 26)
        r_acc = await executor.trigger_run(pb_id, user.id, sf, enforce_rate_limit_check=True, wait_completion=True)
        assert r_acc is not None and r_acc.status == PlaybookRunStatus.COMPLETED
    finally:
        await engine.dispose()
