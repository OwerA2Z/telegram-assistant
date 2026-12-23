import asyncio
from contextlib import asynccontextmanager
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import httpx
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.security import get_current_admin_user
from app.db.base import Base, register_models
from app.db.session import get_db
from app.main import app
from app.models.account import Account, AccountStatus
from app.models.account_exclusive_lock import AccountExclusiveLock
from app.models.admin_user import AdminUser
from app.models.group import Group
from app.models.playbook import Playbook
from app.models.playbook_run import PlaybookRun, PlaybookRunStatus
from app.models.task_set import TaskSet
from app.models.task_set_account import TaskSetAccount
from app.services.account_selector_service import AccountSelectorService, TaskSetSelectorError
from app.services.message_engine import SendResult
from app.services.playbook_service import PlaybookService
from app.services.task_set_service import TaskSetService
from app.workers.playbook_executor import (
    PlaybookCapacityBlockedError,
    PlaybookExecutor,
    playbook_executor as global_playbook_executor,
)
from app.workers.scheduler import _execute_playbook


async def _make_db():
    register_models()
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    return engine, async_sessionmaker(engine, expire_on_commit=False)


@asynccontextmanager
async def _mock_send_lock(_aid, timeout_seconds=0.5):
    yield "tok-send", asyncio.Event()


def _make_playbook_payload(
    *,
    code: str,
    name: str,
    group_id: int,
    roles: dict,
    steps: list | None = None,
) -> dict:
    return {
        "code": code,
        "name": name,
        "group_id": group_id,
        "trigger_type": "manual",
        "is_active": True,
        "exclusive_lock": True,
        "roles": roles,
        "steps": steps
        if steps is not None
        else [
            {
                "id": "s1",
                "type": "send_command",
                "target_role": next(iter(roles.keys())),
                "execution_mode": "single",
                "command": ".ping",
            }
        ],
        "on_failure_steps": [],
    }


@pytest.mark.asyncio
async def test_ac01_task_set_selector_filtering_locks_order_and_limit():
    """AC01：两级风控、禁用绑定、未登录、停用、排除标签、有效/过期互斥锁、异序绑定顺序与 limit 截取。"""
    engine, session_factory = await _make_db()
    now = datetime.now(timezone.utc)
    try:
        async with session_factory() as db:
            u1 = AdminUser(id=1, username="admin1", password_hash="x", is_active=True)
            g1 = Group(id=1, owner_user_id=1, name="G1", chat_id=-1001)
            db.add_all([u1, g1])
            # 刻意让 A10 拥有更大 Account.id=100、A1 拥有最小 Account.id=1，且先绑定 A10 后绑定 A1
            accounts = [
                Account(id=100, owner_user_id=1, name="A10", is_active=True, status=AccountStatus.ACTIVE, risk_paused=False, tags_json="[]"),
                Account(id=2, owner_user_id=1, name="A2_logged_out", is_active=True, status=AccountStatus.LOGGED_OUT, risk_paused=False, tags_json="[]"),
                Account(id=3, owner_user_id=1, name="A3_inactive", is_active=False, status=AccountStatus.ACTIVE, risk_paused=False, tags_json="[]"),
                Account(id=4, owner_user_id=1, name="A4_acc_risk", is_active=True, status=AccountStatus.ACTIVE, risk_paused=True, tags_json="[]"),
                Account(id=5, owner_user_id=1, name="A5_set_risk", is_active=True, status=AccountStatus.ACTIVE, risk_paused=False, tags_json="[]"),
                Account(id=6, owner_user_id=1, name="A6_bind_off", is_active=True, status=AccountStatus.ACTIVE, risk_paused=False, tags_json="[]"),
                Account(id=7, owner_user_id=1, name="A7_excl_tag", is_active=True, status=AccountStatus.ACTIVE, risk_paused=False, tags_json='["blocked"]'),
                Account(id=8, owner_user_id=1, name="A8_active_lock", is_active=True, status=AccountStatus.ACTIVE, risk_paused=False, tags_json="[]"),
                Account(id=9, owner_user_id=1, name="A9_expired_lock", is_active=True, status=AccountStatus.ACTIVE, risk_paused=False, tags_json="[]"),
                Account(id=1, owner_user_id=1, name="A1", is_active=True, status=AccountStatus.ACTIVE, risk_paused=False, tags_json="[]"),
            ]
            db.add_all(accounts)
            ts = TaskSet(id=1, owner_user_id=1, name="S1", group_id=1, is_active=True)
            db.add(ts)
            await db.flush()

            # 按刻意异于 Account.id 升序的绑定顺序写入 TaskSetAccount
            binding_specs = [
                (100, True, False),
                (2, True, False),
                (3, True, False),
                (4, True, False),
                (5, True, True),   # 集合级风控冻结
                (6, False, False), # 集合内禁用绑定
                (7, True, False),
                (8, True, False),
                (9, True, False),
                (1, True, False),
            ]
            for aid, b_active, b_risk in binding_specs:
                db.add(
                    TaskSetAccount(
                        task_set_id=ts.id,
                        account_id=aid,
                        is_active=b_active,
                        risk_paused=b_risk,
                    )
                )
            db.add_all(
                [
                    AccountExclusiveLock(
                        account_id=8,
                        owner_user_id=1,
                        holder_type="playbook_run",
                        holder_id=1,
                        lock_token="tok-live",
                        acquired_at=now - timedelta(minutes=1),
                        expires_at=now + timedelta(minutes=10),
                    ),
                    AccountExclusiveLock(
                        account_id=9,
                        owner_user_id=1,
                        holder_type="playbook_run",
                        holder_id=2,
                        lock_token="tok-expired",
                        acquired_at=now - timedelta(minutes=10),
                        expires_at=now - timedelta(minutes=1),
                    ),
                ]
            )
            await db.commit()

        async with session_factory() as db:
            # 步骤 1：only_idle=True，默认按 TaskSetAccount.id ASC（应为 [100, 9, 1]，非 [1, 9, 100]）
            res1 = await AccountSelectorService.resolve(
                db,
                1,
                {
                    "mode": "by_task_set",
                    "task_set_id": 1,
                    "exclude_tags": ["blocked"],
                    "only_idle": True,
                    "selection_order": None,
                    "limit": None,
                },
                enforce_active=True,
                require_logged_in=True,
                allow_task_set=True,
            )
            assert [a.id for a in res1] == [100, 9, 1]

            # 步骤 2：only_idle=False，仅放开有效锁 A8，风控与禁用绑定仍排除
            res2 = await AccountSelectorService.resolve(
                db,
                1,
                {
                    "mode": "by_task_set",
                    "task_set_id": 1,
                    "exclude_tags": ["blocked"],
                    "only_idle": False,
                    "selection_order": None,
                    "limit": None,
                },
                enforce_active=True,
                require_logged_in=True,
                allow_task_set=True,
            )
            assert [a.id for a in res2] == [100, 8, 9, 1]

            # 步骤 3：id_asc / id_desc / random + limit=2
            res_asc = await AccountSelectorService.resolve(
                db,
                1,
                {
                    "mode": "by_task_set",
                    "task_set_id": 1,
                    "exclude_tags": ["blocked"],
                    "only_idle": True,
                    "selection_order": "id_asc",
                    "limit": 2,
                },
                enforce_active=True,
                require_logged_in=True,
                allow_task_set=True,
            )
            assert [a.id for a in res_asc] == [1, 9]

            res_desc = await AccountSelectorService.resolve(
                db,
                1,
                {
                    "mode": "by_task_set",
                    "task_set_id": 1,
                    "exclude_tags": ["blocked"],
                    "only_idle": True,
                    "selection_order": "id_desc",
                    "limit": 2,
                },
                enforce_active=True,
                require_logged_in=True,
                allow_task_set=True,
            )
            assert [a.id for a in res_desc] == [100, 9]

            res_rand = await AccountSelectorService.resolve(
                db,
                1,
                {
                    "mode": "by_task_set",
                    "task_set_id": 1,
                    "exclude_tags": ["blocked"],
                    "only_idle": True,
                    "selection_order": "random",
                    "limit": 2,
                },
                enforce_active=True,
                require_logged_in=True,
                allow_task_set=True,
            )
            assert len(res_rand) == 2
            assert set(a.id for a in res_rand).issubset({1, 9, 100})
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_ac02_isolation_strict_int_validation_and_task_boundary(monkeypatch):
    """AC02 & CR-02：跨管理员隔离防枚举、真实同主 ID 严格类型前置拒绝、Task 与默认 resolve 隔离。"""
    engine, session_factory = await _make_db()
    monkeypatch.setattr("app.services.playbook_service.add_playbook_job", lambda pb: asyncio.sleep(0))
    monkeypatch.setattr("app.services.playbook_service.remove_playbook_job", lambda pb_id: asyncio.sleep(0))
    monkeypatch.setattr("app.services.task_service.add_task_job", lambda t: asyncio.sleep(0))
    monkeypatch.setattr("app.services.task_service.remove_task_job", lambda t_id: asyncio.sleep(0))

    async with session_factory() as db:
        u1 = AdminUser(id=1, username="admin_a", password_hash="x", is_active=True)
        u2 = AdminUser(id=2, username="admin_b", password_hash="x", is_active=True)
        g1 = Group(id=1, owner_user_id=1, name="G_A", chat_id=-1001)
        g2 = Group(id=2, owner_user_id=2, name="G_B", chat_id=-1002)
        acc1 = Account(id=1, owner_user_id=1, name="A1", is_active=True, status=AccountStatus.ACTIVE)
        acc2 = Account(id=2, owner_user_id=2, name="B1", is_active=True, status=AccountStatus.ACTIVE)
        # 真实同主 ID = 1（使 "1" / 1.0 / True 都与真实存在且启用的同主集合冲突，严格验证 CR-02）
        s1 = TaskSet(id=1, owner_user_id=1, name="S_A", group_id=1, is_active=True)
        s_b = TaskSet(id=2, owner_user_id=2, name="S_B", group_id=2, is_active=True)
        db.add_all([u1, u2, g1, g2, acc1, acc2, s1, s_b])
        await db.flush()
        db.add_all(
            [
                TaskSetAccount(task_set_id=1, account_id=1, is_active=True),
                TaskSetAccount(task_set_id=2, account_id=2, is_active=True),
            ]
        )
        await db.commit()

    current_user_box = {"user": SimpleNamespace(id=1, username="admin_a", is_active=True)}

    async def override_get_db():
        async with session_factory() as session:
            yield session

    async def override_get_user():
        return current_user_box["user"]

    app.dependency_overrides[get_db] = override_get_db
    app.dependency_overrides[get_current_admin_user] = override_get_user

    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            # 1. 对照：合法整数 task_set_id=1 创建成功
            ok_payload = _make_playbook_payload(
                code="pb_ok_int",
                name="合法整数集合剧本",
                group_id=1,
                roles={"leader": {"selector": {"mode": "by_task_set", "task_set_id": 1}, "min_count": 1}},
            )
            r_ok = await client.post("/api/playbooks", json=ok_payload)
            assert r_ok.status_code == 200 and r_ok.json()["success"] is True
            pb_id = r_ok.json()["data"]["id"]

            # 2. 跨管理员他人集合 id=2 与不存在集合 id=999999：POST / PUT / import / resolve 统一防枚举拒绝
            r_other_post = await client.post(
                "/api/playbooks",
                json=_make_playbook_payload(
                    code="pb_cross",
                    name="越权集合",
                    group_id=1,
                    roles={"leader": {"selector": {"mode": "by_task_set", "task_set_id": 2}, "min_count": 1}},
                ),
            )
            r_missing_post = await client.post(
                "/api/playbooks",
                json=_make_playbook_payload(
                    code="pb_missing",
                    name="不存在集合",
                    group_id=1,
                    roles={"leader": {"selector": {"mode": "by_task_set", "task_set_id": 999999}, "min_count": 1}},
                ),
            )
            assert r_other_post.status_code == 200 and r_other_post.json()["success"] is False
            assert r_missing_post.status_code == 200 and r_missing_post.json()["success"] is False
            # 两者错误文案模式一致（不泄露归属）
            assert r_other_post.json()["message"].replace("#2", "#X") == r_missing_post.json()["message"].replace("#999999", "#X")
            assert "不存在或无权访问" in r_other_post.json()["message"]

            r_other_put = await client.put(
                f"/api/playbooks/{pb_id}",
                json={"roles": {"leader": {"selector": {"mode": "by_task_set", "task_set_id": 2}, "min_count": 1}}},
            )
            r_missing_put = await client.put(
                f"/api/playbooks/{pb_id}",
                json={"roles": {"leader": {"selector": {"mode": "by_task_set", "task_set_id": 999999}, "min_count": 1}}},
            )
            assert r_other_put.json()["success"] is False
            assert r_missing_put.json()["success"] is False
            assert r_other_put.json()["message"].replace("#2", "#X") == r_missing_put.json()["message"].replace("#999999", "#X")

            async with session_factory() as db:
                with pytest.raises(TaskSetSelectorError) as e_other:
                    await AccountSelectorService.resolve(
                        db, 1, {"mode": "by_task_set", "task_set_id": 2}, allow_task_set=True
                    )
                with pytest.raises(TaskSetSelectorError) as e_missing:
                    await AccountSelectorService.resolve(
                        db, 1, {"mode": "by_task_set", "task_set_id": 999999}, allow_task_set=True
                    )
                assert str(e_other.value).replace("#2", "#X") == str(e_missing.value).replace("#999999", "#X")
                assert e_other.value.reason == e_missing.value.reason == "not_found_or_forbidden"

            # 3. CR-02：使用真实同主 ID=1 构造非法原始类型，验证 POST / PUT / import(dry_run & commit) / validate_playbook_config 全部前置拦截
            invalid_selectors = [
                {"mode": "by_task_set", "task_set_id": "1"},
                {"mode": "by_task_set", "task_set_id": 1.0},
                {"mode": "by_task_set", "task_set_id": True},
                {"mode": "by_task_set", "task_set_id": 0},
                {"mode": "by_task_set", "task_set_id": -1},
                {"mode": "by_task_set"},  # 缺失 task_set_id
                {"mode": "by_task_set", "task_set_id": None},
                {"mode": "by_tags", "task_set_id": 1, "required_tags": ["x"]},
                {"mode": "explicit", "task_set_id": 1, "account_ids": [1]},
                {"mode": "by_task_set", "task_set_id": 1, "account_ids": [1]},
                {"mode": "by_task_set", "task_set_id": 1, "required_tags": ["x"]},
            ]
            for idx, bad_sel in enumerate(invalid_selectors):
                bad_pb = _make_playbook_payload(
                    code=f"pb_bad_{idx}",
                    name="非法类型",
                    group_id=1,
                    roles={"leader": {"selector": bad_sel, "min_count": 1}},
                )
                r_post_bad = await client.post("/api/playbooks", json=bad_pb)
                assert r_post_bad.status_code == 422, f"POST should reject {bad_sel}, got {r_post_bad.status_code}: {r_post_bad.text}"

                r_put_bad = await client.put(
                    f"/api/playbooks/{pb_id}",
                    json={"roles": {"leader": {"selector": bad_sel, "min_count": 1}}},
                )
                assert r_put_bad.status_code == 422, f"PUT should reject {bad_sel}"

                bundle = {
                    "schema_version": "1.0",
                    "pack_name": "bad-pack",
                    "defaults": {"group_id": 1},
                    "tasks": [],
                    "playbooks": [bad_pb],
                }
                for dry in ("true", "false"):
                    r_imp_bad = await client.post(f"/api/command-sets/import?dry_run={dry}", json=bundle)
                    assert r_imp_bad.status_code == 422, f"import(dry_run={dry}) should reject {bad_sel}"

                with pytest.raises(ValueError):
                    PlaybookService.validate_playbook_config(
                        code=f"pb_bad_{idx}",
                        trigger_type="manual",
                        trigger_config="{}",
                        roles={"leader": {"selector": bad_sel, "min_count": 1}},
                        steps=bad_pb["steps"],
                        on_failure_steps=[],
                    )

            # 确认无非法剧本落库
            async with session_factory() as db:
                pbs = (await db.execute(select(Playbook))).scalars().all()
                assert [p.code for p in pbs] == ["pb_ok_int"]

            # 4. D1 隔离：Task API、CommandSet.tasks 与默认 resolve 严格拒绝 by_task_set
            r_task_post = await client.post(
                "/api/tasks",
                json={
                    "name": "bad-task",
                    "group_id": 1,
                    "message_content": "hi",
                    "account_selector": {"mode": "by_task_set", "task_set_id": 1},
                },
            )
            assert r_task_post.status_code == 422

            # 先创建一个合法普通任务，再用 PUT 试图切到 by_task_set
            r_task_ok = await client.post(
                "/api/tasks",
                json={
                    "name": "good-task",
                    "group_id": 1,
                    "message_content": "hi",
                    "account_id": 1,
                },
            )
            assert r_task_ok.status_code == 200 and r_task_ok.json()["success"] is True
            tid = r_task_ok.json()["data"]["id"]

            r_task_put = await client.put(
                f"/api/tasks/{tid}",
                json={"account_selector": {"mode": "by_task_set", "task_set_id": 1}},
            )
            assert r_task_put.status_code == 422

            r_cs_task = await client.post(
                "/api/command-sets/import?dry_run=true",
                json={
                    "schema_version": "1.0",
                    "pack_name": "bad-task-cs",
                    "defaults": {"group_id": 1},
                    "tasks": [
                        {
                            "code": "t1",
                            "name": "T1",
                            "account_selector": {"mode": "by_task_set", "task_set_id": 1},
                            "messages": [{"content": "hi"}],
                        }
                    ],
                    "playbooks": [],
                },
            )
            assert r_cs_task.status_code == 422

            async with session_factory() as db:
                with pytest.raises(ValueError, match="不支持 by_task_set"):
                    await AccountSelectorService.resolve(
                        db, 1, {"mode": "by_task_set", "task_set_id": 1}
                    )
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()


@pytest.mark.asyncio
async def test_ac03_cross_role_dedup_and_three_tier_rate_limit_boundaries(monkeypatch):
    """AC03：跨角色去重、静态/实查容量估算、群/全局/单账号三层分别峰值±1/等值、人数不足不发消息。"""
    engine, session_factory = await _make_db()
    sent_calls: list[tuple[int, str]] = []

    async def fake_send(account, _group, text, **_kwargs):
        sent_calls.append((account.id, text))
        return SendResult(success=True, message_id=len(sent_calls), execution_time_ms=5.0)

    monkeypatch.setattr("app.workers.playbook_executor.message_engine.send", fake_send)
    monkeypatch.setattr(
        "app.workers.playbook_executor.rate_limiter.check_all",
        lambda _a, _g: asyncio.sleep(0, result={"allowed": True, "reason": ""}),
    )
    monkeypatch.setattr("app.workers.playbook_executor.task_executor.account_send_lock", _mock_send_lock)
    monkeypatch.setattr("app.services.playbook_service.add_playbook_job", lambda pb: asyncio.sleep(0))
    monkeypatch.setattr("app.services.playbook_service.remove_playbook_job", lambda pb_id: asyncio.sleep(0))

    async with session_factory() as db:
        db.add(AdminUser(id=1, username="admin1", password_hash="x", is_active=True))
        db.add(Group(id=1, owner_user_id=1, name="G1", chat_id=-1001))
        db.add_all(
            [
                Account(id=1, owner_user_id=1, name="A1", is_active=True, status=AccountStatus.ACTIVE, tags_json='["tag_extra"]'),
                Account(id=2, owner_user_id=1, name="A2", is_active=True, status=AccountStatus.ACTIVE, tags_json="[]"),
                Account(id=3, owner_user_id=1, name="A3", is_active=True, status=AccountStatus.ACTIVE, tags_json="[]"),
                Account(id=4, owner_user_id=1, name="A4_tag", is_active=True, status=AccountStatus.ACTIVE, tags_json='["tag_extra"]'),
            ]
        )
        s1 = TaskSet(id=1, owner_user_id=1, name="S1", group_id=1, is_active=True)
        db.add(s1)
        await db.flush()
        for aid in (1, 2, 3):
            db.add(TaskSetAccount(task_set_id=1, account_id=aid, is_active=True))

        # 剧本：leader(by_task_set S1, limit=1) 发 2 条 + members(by_task_set S1, limit=None, min_count=2) 各发 1 条 + helper(by_tags ["tag_extra"], limit=None) 发 1 条
        # 去重实查后：leader=[1](发2条), members=[2,3](共发2条), helper=[4](1已在leader中去重, 发1条)
        # => 预计 60s 群/全局峰值 = 2 + 2 + 1 = 5 条；单账号峰值 = 2 条（leader 发 2 条）
        pb = await PlaybookService.create(
            db,
            owner_user_id=1,
            sync_scheduler=False,
            code="pb_ac03",
            name="跨角色去重与三层限流",
            group_id=1,
            trigger_type="manual",
            exclusive_lock=False,
            roles={
                "leader": {"selector": {"mode": "by_task_set", "task_set_id": 1, "limit": 1}, "min_count": 1},
                "members": {"selector": {"mode": "by_task_set", "task_set_id": 1, "limit": None}, "min_count": 2},
                "helper": {"selector": {"mode": "by_tags", "required_tags": ["tag_extra"], "limit": None}, "min_count": 1},
            },
            steps=[
                {"id": "s1", "type": "send_command", "target_role": "leader", "execution_mode": "single", "command": ".l1"},
                {"id": "s2", "type": "send_command", "target_role": "leader", "execution_mode": "single", "command": ".l2"},
                {"id": "s3", "type": "send_command", "target_role": "members", "execution_mode": "sequential", "command": ".m1"},
                {"id": "s4", "type": "send_command", "target_role": "helper", "execution_mode": "sequential", "command": ".h1"},
            ],
            on_failure_steps=[],
        )
        # 静态限流对比剧本：设 limit=2
        pb_bounded = await PlaybookService.create(
            db,
            owner_user_id=1,
            sync_scheduler=False,
            code="pb_ac03_bounded",
            name="有上限集合剧本",
            group_id=1,
            trigger_type="manual",
            exclusive_lock=False,
            roles={
                "leader": {"selector": {"mode": "by_task_set", "task_set_id": 1, "limit": 1}, "min_count": 1},
                "members": {"selector": {"mode": "by_task_set", "task_set_id": 1, "limit": 2}, "min_count": 2},
            },
            steps=[
                {"id": "s1", "type": "send_command", "target_role": "leader", "execution_mode": "single", "command": ".l1"},
                {"id": "s2", "type": "send_command", "target_role": "members", "execution_mode": "sequential", "command": ".m1"},
            ],
            on_failure_steps=[],
        )
        await db.commit()
        pb_id = pb.id
        pb_bounded_id = pb_bounded.id

    try:
        # 1. 静态容量估算核对（列表页口径）
        async with session_factory() as db:
            out_unbounded = PlaybookService.build_playbook_out(await PlaybookService.get_by_id(db, pb_id, 1))
            assert out_unbounded.capacity_check is not None
            assert set(out_unbounded.capacity_check.count_unknown_roles) == {"members", "helper"}
            assert out_unbounded.capacity_check.is_sufficient is False

            out_bounded = PlaybookService.build_playbook_out(await PlaybookService.get_by_id(db, pb_bounded_id, 1))
            assert out_bounded.capacity_check is not None
            assert out_bounded.capacity_check.count_unknown_roles == []
            assert out_bounded.capacity_check.estimated_peak_group_messages == 3

        executor = PlaybookExecutor()

        def _patch_limits(grp: int, glb: int, acc: int):
            monkeypatch.setattr(
                "app.services.playbook_service.get_settings",
                lambda: SimpleNamespace(
                    GROUP_RATE_LIMIT=grp,
                    GLOBAL_RATE_LIMIT=glb,
                    ACCOUNT_RATE_LIMIT=acc,
                    RATE_WINDOW_SECONDS=60,
                ),
            )

        # 2. 分别对群（峰值=5）、全局（峰值=5）、单账号（峰值=2）测 峰值-1 / 等值 / 峰值+1
        # 2a. 群限流：4(阻断), 5(放行), 6(放行)
        _patch_limits(grp=4, glb=50, acc=50)
        sent_calls.clear()
        with pytest.raises(PlaybookCapacityBlockedError) as exc_grp:
            await executor.trigger_run(pb_id, 1, session_factory, wait_completion=True, enforce_rate_limit_check=True)
        assert exc_grp.value.capacity_check.estimated_peak_group_messages == 5
        assert sent_calls == []

        for grp_val in (5, 6):
            _patch_limits(grp=grp_val, glb=50, acc=50)
            sent_calls.clear()
            run = await executor.trigger_run(pb_id, 1, session_factory, wait_completion=True, enforce_rate_limit_check=True)
            assert run is not None and run.status == PlaybookRunStatus.COMPLETED
            resolved = PlaybookService.build_run_out(run).resolved_roles
            assert resolved["leader"] == [1]
            assert resolved["members"] == [2, 3]
            assert resolved["helper"] == [4]
            assert set(resolved["leader"]).isdisjoint(set(resolved["members"]))
            assert len(sent_calls) == 5

        # 2b. 全局限流：4(阻断), 5(放行), 6(放行)
        _patch_limits(grp=50, glb=4, acc=50)
        sent_calls.clear()
        with pytest.raises(PlaybookCapacityBlockedError):
            await executor.trigger_run(pb_id, 1, session_factory, wait_completion=True, enforce_rate_limit_check=True)
        assert sent_calls == []

        for glb_val in (5, 6):
            _patch_limits(grp=50, glb=glb_val, acc=50)
            run = await executor.trigger_run(pb_id, 1, session_factory, wait_completion=True, enforce_rate_limit_check=True)
            assert run is not None and run.status == PlaybookRunStatus.COMPLETED

        # 2c. 单账号限流：1(阻断), 2(放行), 3(放行)
        _patch_limits(grp=50, glb=50, acc=1)
        sent_calls.clear()
        with pytest.raises(PlaybookCapacityBlockedError) as exc_acc:
            await executor.trigger_run(pb_id, 1, session_factory, wait_completion=True, enforce_rate_limit_check=True)
        assert exc_acc.value.capacity_check.estimated_peak_account_messages == 2
        assert sent_calls == []

        for acc_val in (2, 3):
            _patch_limits(grp=50, glb=50, acc=acc_val)
            run = await executor.trigger_run(pb_id, 1, session_factory, wait_completion=True, enforce_rate_limit_check=True)
            assert run is not None and run.status == PlaybookRunStatus.COMPLETED

        # 3. 缩减 S1 到仅 2 个可用账号（停用 A3 绑定）：leader 占 1 个后 members 仅剩 1 < min_count=2 -> 运行失败、零发送
        async with session_factory() as db:
            b3 = (
                await db.execute(
                    select(TaskSetAccount).where(TaskSetAccount.task_set_id == 1, TaskSetAccount.account_id == 3)
                )
            ).scalar_one()
            b3.is_active = False
            await db.commit()

        _patch_limits(grp=50, glb=50, acc=50)
        sent_calls.clear()
        run_short = await executor.trigger_run(pb_id, 1, session_factory, wait_completion=True, enforce_rate_limit_check=True)
        assert run_short is not None
        assert run_short.status == PlaybookRunStatus.FAILED
        assert "members" in (run_short.error_message or "")
        assert "可用在线账号不足" in (run_short.error_message or "")
        assert sent_calls == []
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_ac04_lifecycle_partial_update_pause_force_retry_and_race_safe_failure(monkeypatch):
    """AC04 & CR-03：停用/删除/空集合、部分 PUT 复核、修复、独立 pause、强放前停用、定时路径与并发竞态安全失败。"""
    engine, session_factory = await _make_db()
    sent_calls: list[tuple[int, str]] = []

    async def fake_send(account, _group, text, **_kwargs):
        sent_calls.append((account.id, text))
        return SendResult(success=True, message_id=len(sent_calls), execution_time_ms=5.0)

    monkeypatch.setattr("app.workers.playbook_executor.message_engine.send", fake_send)
    monkeypatch.setattr(
        "app.workers.playbook_executor.rate_limiter.check_all",
        lambda _a, _g: asyncio.sleep(0, result={"allowed": True, "reason": ""}),
    )
    monkeypatch.setattr("app.workers.playbook_executor.task_executor.account_send_lock", _mock_send_lock)
    monkeypatch.setattr("app.services.playbook_service.add_playbook_job", lambda pb: asyncio.sleep(0))
    monkeypatch.setattr("app.services.playbook_service.remove_playbook_job", lambda pb_id: asyncio.sleep(0))
    monkeypatch.setattr("app.services.playbook_service.pause_playbook_job", lambda pb_id: asyncio.sleep(0))
    monkeypatch.setattr("app.services.playbook_service.resume_playbook_job", lambda pb_id: asyncio.sleep(0))
    monkeypatch.setattr("app.services.task_service.remove_task_job", lambda tid: asyncio.sleep(0))
    monkeypatch.setattr("app.workers.scheduler.async_session_factory", session_factory)

    async with session_factory() as db:
        db.add(AdminUser(id=1, username="admin1", password_hash="x", is_active=True))
        db.add(Group(id=1, owner_user_id=1, name="G1", chat_id=-1001))
        db.add_all(
            [
                Account(id=1, owner_user_id=1, name="A1", is_active=True, status=AccountStatus.ACTIVE),
                Account(id=2, owner_user_id=1, name="A2", is_active=True, status=AccountStatus.ACTIVE),
            ]
        )
        s_active = TaskSet(id=1, owner_user_id=1, name="S1_active", group_id=1, is_active=True)
        s_off = TaskSet(id=2, owner_user_id=1, name="S2_off", group_id=1, is_active=False)
        s_empty = TaskSet(id=3, owner_user_id=1, name="S3_empty", group_id=1, is_active=True)
        s_alt = TaskSet(id=4, owner_user_id=1, name="S4_alt", group_id=1, is_active=True)
        # SQLite 高 ID 哨兵集合，确保删除 S1 后不因自增复用产生夹具干扰
        s_sentinel = TaskSet(id=9000, owner_user_id=1, name="S_sentinel", group_id=1, is_active=True)
        db.add_all([s_active, s_off, s_empty, s_alt, s_sentinel])
        await db.flush()
        db.add_all(
            [
                TaskSetAccount(task_set_id=1, account_id=1, is_active=True),
                TaskSetAccount(task_set_id=4, account_id=2, is_active=True),
            ]
        )
        await db.commit()

    async def override_get_db():
        async with session_factory() as session:
            yield session

    async def override_get_user():
        return SimpleNamespace(id=1, username="admin1", is_active=True)

    app.dependency_overrides[get_db] = override_get_db
    app.dependency_overrides[get_current_admin_user] = override_get_user

    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            # 1. 停用集合 S_off 拒绝创建；启用空集合 S_empty 允许保存草稿但运行以人数不足失败
            r_off = await client.post(
                "/api/playbooks",
                json=_make_playbook_payload(
                    code="pb_off",
                    name="停用集合剧本",
                    group_id=1,
                    roles={"leader": {"selector": {"mode": "by_task_set", "task_set_id": 2}, "min_count": 1}},
                ),
            )
            assert r_off.status_code == 200 and r_off.json()["success"] is False
            assert "已停用" in r_off.json()["message"]

            r_empty = await client.post(
                "/api/playbooks",
                json=_make_playbook_payload(
                    code="pb_empty",
                    name="空集合草稿",
                    group_id=1,
                    roles={"leader": {"selector": {"mode": "by_task_set", "task_set_id": 3}, "min_count": 1}},
                ),
            )
            assert r_empty.status_code == 200 and r_empty.json()["success"] is True
            empty_pb_id = r_empty.json()["data"]["id"]

            run_empty = await global_playbook_executor.trigger_run(
                empty_pb_id, 1, session_factory, wait_completion=True, enforce_rate_limit_check=True
            )
            assert run_empty is not None and run_empty.status == PlaybookRunStatus.FAILED
            assert "可用在线账号不足" in (run_empty.error_message or "")
            assert sent_calls == []

            # 2. 用启用集合 S1 创建剧本 P
            r_p = await client.post(
                "/api/playbooks",
                json=_make_playbook_payload(
                    code="pb_life",
                    name="原名称",
                    group_id=1,
                    roles={"leader": {"selector": {"mode": "by_task_set", "task_set_id": 1}, "min_count": 1}},
                ),
            )
            assert r_p.status_code == 200 and r_p.json()["success"] is True
            p_id = r_p.json()["data"]["id"]

            # 2a. 停用 S1 后验证：部分 PUT(省略 roles / roles=null) / 完整 PUT / 独立 pause / run-now(普通+强放) / 定时路径 / 修复引用
            async with session_factory() as db:
                ts1 = await db.get(TaskSet, 1)
                ts1.is_active = False
                await db.commit()

            for body in (
                {"name": "仅改名-省略roles"},
                {"name": "仅改名-roles为null", "roles": None},
                {"name": "提交失效roles", "roles": {"leader": {"selector": {"mode": "by_task_set", "task_set_id": 1}, "min_count": 1}}},
            ):
                r_upd = await client.put(f"/api/playbooks/{p_id}", json=body)
                assert r_upd.status_code == 200 and r_upd.json()["success"] is False
                assert "已停用" in r_upd.json()["message"]

            async with session_factory() as db:
                pb_db = await db.get(Playbook, p_id)
                assert pb_db.name == "原名称"

            # 独立 pause 必须放行
            r_pause = await client.post(f"/api/playbooks/{p_id}/pause")
            assert r_pause.status_code == 200 and r_pause.json()["success"] is True
            assert r_pause.json()["data"]["is_active"] is False

            # 手动 run-now（普通与 ignore_rate_limit_check=True 强放前停用）均被拒绝且零发送
            for ignore_flag in (False, True):
                r_run = await client.post(
                    f"/api/playbooks/{p_id}/run-now",
                    json={"ignore_rate_limit_check": ignore_flag},
                )
                assert r_run.status_code == 200 and r_run.json()["success"] is False
                assert "已停用" in r_run.json()["message"]
            assert sent_calls == []

            # 重新激活剧本以便测试定时路径安全吞下 TaskSetSelectorError
            await client.post(f"/api/playbooks/{p_id}/resume")
            await _execute_playbook(p_id)
            assert sent_calls == []

            # 改选合法启用集合 S4_alt 可恢复保存
            r_fix = await client.put(
                f"/api/playbooks/{p_id}",
                json={
                    "name": "改选有效集合",
                    "roles": {"leader": {"selector": {"mode": "by_task_set", "task_set_id": 4}, "min_count": 1}},
                },
            )
            assert r_fix.status_code == 200 and r_fix.json()["success"] is True

            # 2b. 切回重新启用的 S1，再调用 TaskSetService.delete_set 自由删除 S1
            async with session_factory() as db:
                ts1 = await db.get(TaskSet, 1)
                ts1.is_active = True
                await db.commit()
            r_back = await client.put(
                f"/api/playbooks/{p_id}",
                json={"name": "绑定S1", "roles": {"leader": {"selector": {"mode": "by_task_set", "task_set_id": 1}, "min_count": 1}}},
            )
            assert r_back.json()["success"] is True

            async with session_factory() as db:
                deleted_ok, _ = await TaskSetService.delete_set(db, 1, 1)
                await db.commit()
                assert deleted_ok is True

            # 删除后：省略 roles / roles=null / 完整 PUT 全部拒绝且 DB 不变
            for body in (
                {"name": "删除后省略roles"},
                {"name": "删除后roles为null", "roles": None},
                {"name": "删除后提交失效roles", "roles": {"leader": {"selector": {"mode": "by_task_set", "task_set_id": 1}, "min_count": 1}}},
            ):
                r_upd_del = await client.put(f"/api/playbooks/{p_id}", json=body)
                assert r_upd_del.status_code == 200 and r_upd_del.json()["success"] is False
                assert "不存在或无权访问" in r_upd_del.json()["message"]

            async with session_factory() as db:
                assert (await db.get(Playbook, p_id)).name == "绑定S1"

            # 独立 pause 依然放行
            r_pause2 = await client.post(f"/api/playbooks/{p_id}/pause")
            assert r_pause2.status_code == 200 and r_pause2.json()["success"] is True

            # 手动 run-now（普通与 ignore_rate_limit_check=True）均报不存在或无权访问
            for ignore_flag in (False, True):
                r_run_del = await client.post(
                    f"/api/playbooks/{p_id}/run-now",
                    json={"ignore_rate_limit_check": ignore_flag},
                )
                assert r_run_del.status_code == 200 and r_run_del.json()["success"] is False
                assert "不存在或无权访问" in r_run_del.json()["message"]
            assert sent_calls == []

            # 定时路径也不崩溃
            await client.post(f"/api/playbooks/{p_id}/resume")
            await _execute_playbook(p_id)
            assert sent_calls == []

            # 改为 by_tags 可成功修复保存
            r_fix2 = await client.put(
                f"/api/playbooks/{p_id}",
                json={"roles": {"leader": {"selector": {"mode": "by_tags", "required_tags": ["ok"]}, "min_count": 1}}},
            )
            assert r_fix2.json()["success"] is True

        # 3. 并发竞态场景：trigger_run 建单后、_execute_run 短事务 1 前发生集合删除/停用/禁用全部绑定
        executor = PlaybookExecutor()

        async def _create_pending_run(ts_id: int, suffix: str) -> tuple[int, str]:
            async with session_factory() as db:
                pb = await PlaybookService.create(
                    db,
                    owner_user_id=1,
                    sync_scheduler=False,
                    code=f"pb_race_{ts_id}_{suffix}",
                    name="竞态测试",
                    group_id=1,
                    trigger_type="manual",
                    exclusive_lock=False,
                    roles={"leader": {"selector": {"mode": "by_task_set", "task_set_id": ts_id}, "min_count": 1}},
                    steps=[{"id": "s1", "type": "send_command", "target_role": "leader", "execution_mode": "single", "command": ".race"}],
                    on_failure_steps=[],
                )
                snap = executor._build_snapshot(pb)
                import json
                run = PlaybookRun(
                    playbook_id=pb.id,
                    owner_user_id=1,
                    snapshot_json=json.dumps(snap, ensure_ascii=False),
                    resolved_roles_json="{}",
                    context_vars_json="{}",
                    current_step_index=0,
                    status=PlaybookRunStatus.PENDING,
                    execution_token=f"tok-{pb.id}",
                    heartbeat_at=datetime.now(timezone.utc),
                    started_at=datetime.now(timezone.utc),
                )
                db.add(run)
                await db.commit()
                return run.id, run.execution_token

        # 3a. 建单后停用 S4_alt -> _execute_run 标记 FAILED 且区分「账号来源失效」与「已停用」
        run_a, tok_a = await _create_pending_run(4, "inactive")
        async with session_factory() as db:
            ts4 = await db.get(TaskSet, 4)
            ts4.is_active = False
            await db.commit()
        await executor._execute_run(run_a, tok_a, session_factory, asyncio.Event())
        async with session_factory() as db:
            r = await db.get(PlaybookRun, run_a)
            assert r.status == PlaybookRunStatus.FAILED
            assert "账号来源失效" in (r.error_message or "")
            assert "已停用" in (r.error_message or "")
        assert sent_calls == []

        # 3b. 恢复 S4_alt，建单后禁用其全部绑定 -> _execute_run 区分报「可用在线账号不足」（非账号来源失效）
        async with session_factory() as db:
            ts4 = await db.get(TaskSet, 4)
            ts4.is_active = True
            await db.commit()
        run_b, tok_b = await _create_pending_run(4, "empty_bind")
        async with session_factory() as db:
            b = (await db.execute(select(TaskSetAccount).where(TaskSetAccount.task_set_id == 4))).scalar_one()
            b.is_active = False
            await db.commit()
        await executor._execute_run(run_b, tok_b, session_factory, asyncio.Event())
        async with session_factory() as db:
            r = await db.get(PlaybookRun, run_b)
            assert r.status == PlaybookRunStatus.FAILED
            assert "可用在线账号不足" in (r.error_message or "")
            assert "账号来源失效" not in (r.error_message or "")
        assert sent_calls == []

        # 3c. 建单后删除 S4_alt -> _execute_run 报「账号来源失效」+「不存在或无权访问」，绝不回退全账号
        run_c, tok_c = await _create_pending_run(4, "deleted")
        async with session_factory() as db:
            deleted_ok_4, _ = await TaskSetService.delete_set(db, 1, 4)
            await db.commit()
            assert deleted_ok_4 is True
        await executor._execute_run(run_c, tok_c, session_factory, asyncio.Event())
        async with session_factory() as db:
            r = await db.get(PlaybookRun, run_c)
            assert r.status == PlaybookRunStatus.FAILED
            assert "账号来源失效" in (r.error_message or "")
            assert "不存在或无权访问" in (r.error_message or "")
        assert sent_calls == []
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()


@pytest.mark.asyncio
async def test_ac07_command_set_export_import_warnings_and_validation(monkeypatch):
    """AC07 & D6-2 & CR-02：命令集导出无损、同 ID 异名夹具 warnings 提示、缺失/越权/停用/非严格类型整包拒绝不落库。"""
    engine, session_factory = await _make_db()
    monkeypatch.setattr("app.services.playbook_service.add_playbook_job", lambda pb: asyncio.sleep(0))
    monkeypatch.setattr("app.services.playbook_service.remove_playbook_job", lambda pb_id: asyncio.sleep(0))

    async with session_factory() as db:
        db.add_all(
            [
                AdminUser(id=1, username="admin1", password_hash="x", is_active=True),
                AdminUser(id=2, username="admin2", password_hash="x", is_active=True),
                Group(id=1, owner_user_id=1, name="修仙主群", chat_id=-1001),
                Account(id=1, owner_user_id=1, name="A1", is_active=True, status=AccountStatus.ACTIVE),
                TaskSet(id=1, owner_user_id=1, name="集合A", group_id=1, is_active=True),
                TaskSet(id=2, owner_user_id=1, name="停用集合", group_id=1, is_active=False),
                TaskSet(id=3, owner_user_id=2, name="他人集合", group_id=1, is_active=True),
            ]
        )
        await db.flush()
        db.add(TaskSetAccount(task_set_id=1, account_id=1, is_active=True))
        await db.commit()

    async def override_get_db():
        async with session_factory() as session:
            yield session

    async def override_get_user():
        return SimpleNamespace(id=1, username="admin1", is_active=True)

    app.dependency_overrides[get_db] = override_get_db
    app.dependency_overrides[get_current_admin_user] = override_get_user

    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            # 1. 创建含 by_task_set 全部过滤字段的剧本并导出
            r_create = await client.post(
                "/api/playbooks",
                json=_make_playbook_payload(
                    code="pb_export_ts",
                    name="集合导出剧本",
                    group_id=1,
                    roles={
                        "leader": {
                            "selector": {
                                "mode": "by_task_set",
                                "task_set_id": 1,
                                "exclude_tags": ["skip_me"],
                                "only_idle": True,
                                "limit": 3,
                                "selection_order": "id_desc",
                            },
                            "min_count": 1,
                        }
                    },
                ),
            )
            assert r_create.status_code == 200 and r_create.json()["success"] is True

            r_exp = await client.get("/api/command-sets/export")
            assert r_exp.status_code == 200 and r_exp.json()["success"] is True
            bundle = r_exp.json()["data"]
            assert bundle["schema_version"] == "1.0"
            assert len(bundle["playbooks"]) == 1
            sel = bundle["playbooks"][0]["roles"]["leader"]["selector"]
            assert sel["mode"] == "by_task_set"
            assert sel["task_set_id"] == 1
            assert sel["exclude_tags"] == ["skip_me"]
            assert sel["only_idle"] is True
            assert sel["limit"] == 3
            assert sel["selection_order"] == "id_desc"

            # 2. 同 ID 异名夹具：将目标环境集合 #1 改名为「集合B」，回导为新 code 核验 dry_run & commit 的 warnings
            async with session_factory() as db:
                ts1 = await db.get(TaskSet, 1)
                ts1.name = "集合B"
                await db.commit()

            import_bundle = deepcopy(bundle)
            import_bundle["playbooks"][0]["code"] = "pb_imported_from_b"

            r_dry = await client.post("/api/command-sets/import?dry_run=true", json=import_bundle)
            assert r_dry.status_code == 200 and r_dry.json()["success"] is True
            dry_data = r_dry.json()["data"]
            assert dry_data["dry_run"] is True
            assert dry_data["playbooks_created"] == 1
            assert any("#1（集合B）" in w for w in dry_data["warnings"])

            r_apply = await client.post("/api/command-sets/import?dry_run=false", json=import_bundle)
            assert r_apply.status_code == 200 and r_apply.json()["success"] is True
            apply_data = r_apply.json()["data"]
            assert apply_data["playbooks_created"] == 1
            assert any("#1（集合B）" in w for w in apply_data["warnings"])

            # 3. 篡改 task_set_id 为不存在 / 他人 / 已停用 -> 均整包拒绝不落库
            for bad_tid, expected_kw in (
                (999999, "不存在或无权访问"),
                (3, "不存在或无权访问"),
                (2, "已停用"),
            ):
                tampered = deepcopy(bundle)
                tampered["playbooks"][0]["code"] = f"pb_tampered_{bad_tid}"
                tampered["playbooks"][0]["roles"]["leader"]["selector"]["task_set_id"] = bad_tid
                for dry in ("true", "false"):
                    r_bad = await client.post(f"/api/command-sets/import?dry_run={dry}", json=tampered)
                    assert r_bad.status_code == 200 and r_bad.json()["success"] is False
                    assert expected_kw in r_bad.json()["message"]

            # 核对被拒剧本零落库
            async with session_factory() as db:
                codes = sorted(p.code for p in (await db.execute(select(Playbook))).scalars().all())
                assert codes == ["pb_export_ts", "pb_imported_from_b"]
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr_code_r1_01_runtime_capacity_recheck_on_shuffle_and_binding_growth(monkeypatch):
    """CR-CODE-R1-01：确定性两次随机异序与预检后新增绑定，验证执行期实查三层容量阻断/等值/强放语义。"""
    import json
    import app.services.account_selector_service as selector_mod

    engine, session_factory = await _make_db()
    sent_calls: list[tuple[int, str]] = []

    async def fake_send(account, _group, text, **_kwargs):
        sent_calls.append((account.id, text))
        return SendResult(success=True, message_id=len(sent_calls), execution_time_ms=5.0)

    monkeypatch.setattr("app.workers.playbook_executor.message_engine.send", fake_send)
    monkeypatch.setattr(
        "app.workers.playbook_executor.rate_limiter.check_all",
        lambda _a, _g: asyncio.sleep(0, result={"allowed": True, "reason": ""}),
    )
    monkeypatch.setattr("app.workers.playbook_executor.task_executor.account_send_lock", _mock_send_lock)
    monkeypatch.setattr("app.services.playbook_service.add_playbook_job", lambda pb: asyncio.sleep(0))
    monkeypatch.setattr("app.services.playbook_service.remove_playbook_job", lambda pb_id: asyncio.sleep(0))

    async with session_factory() as db:
        db.add(AdminUser(id=1, username="admin1", password_hash="x", is_active=True))
        db.add(Group(id=1, owner_user_id=1, name="G1", chat_id=-1001))
        db.add_all(
            [
                Account(id=1, owner_user_id=1, name="A", is_active=True, status=AccountStatus.ACTIVE),
                Account(id=2, owner_user_id=1, name="B", is_active=True, status=AccountStatus.ACTIVE),
                Account(id=3, owner_user_id=1, name="C", is_active=True, status=AccountStatus.ACTIVE),
            ]
        )
        # S_leader={A(1), B(2)}, S_members={B(2), C(3)}, S_grow={A(1), B(2)}
        db.add_all(
            [
                TaskSet(id=1, owner_user_id=1, name="S_leader", group_id=1, is_active=True),
                TaskSet(id=2, owner_user_id=1, name="S_members", group_id=1, is_active=True),
                TaskSet(id=3, owner_user_id=1, name="S_grow", group_id=1, is_active=True),
            ]
        )
        await db.flush()
        db.add_all(
            [
                TaskSetAccount(task_set_id=1, account_id=1, is_active=True),
                TaskSetAccount(task_set_id=1, account_id=2, is_active=True),
                TaskSetAccount(task_set_id=2, account_id=2, is_active=True),
                TaskSetAccount(task_set_id=2, account_id=3, is_active=True),
                TaskSetAccount(task_set_id=3, account_id=1, is_active=True),
                TaskSetAccount(task_set_id=3, account_id=2, is_active=True),
            ]
        )

        pb_shuffle = await PlaybookService.create(
            db,
            owner_user_id=1,
            sync_scheduler=False,
            code="pb_shuffle_diverge",
            name="随机异序容量复核",
            group_id=1,
            trigger_type="manual",
            exclusive_lock=False,
            roles={
                "leader": {
                    "selector": {
                        "mode": "by_task_set",
                        "task_set_id": 1,
                        "limit": 1,
                        "selection_order": "random",
                    },
                    "min_count": 1,
                },
                "members": {
                    "selector": {
                        "mode": "by_task_set",
                        "task_set_id": 2,
                        "limit": None,
                    },
                    "min_count": 1,
                },
            },
            steps=[
                {"id": "s1", "type": "send_command", "target_role": "leader", "execution_mode": "single", "command": ".l"},
                {"id": "s2", "type": "send_command", "target_role": "members", "execution_mode": "sequential", "command": ".m"},
            ],
            on_failure_steps=[],
        )
        pb_grow = await PlaybookService.create(
            db,
            owner_user_id=1,
            sync_scheduler=False,
            code="pb_binding_grow",
            name="预检后绑定增加复核",
            group_id=1,
            trigger_type="manual",
            exclusive_lock=False,
            roles={
                "members": {
                    "selector": {"mode": "by_task_set", "task_set_id": 3, "limit": None},
                    "min_count": 1,
                }
            },
            steps=[
                {"id": "s1", "type": "send_command", "target_role": "members", "execution_mode": "sequential", "command": ".g"},
            ],
            on_failure_steps=[],
        )
        await db.commit()
        pb_shuffle_id = pb_shuffle.id
        pb_grow_id = pb_grow.id

    def _patch_limits(grp: int, glb: int = 50, acc: int = 50):
        monkeypatch.setattr(
            "app.services.playbook_service.get_settings",
            lambda: SimpleNamespace(
                GROUP_RATE_LIMIT=grp,
                GLOBAL_RATE_LIMIT=glb,
                ACCOUNT_RATE_LIMIT=acc,
                RATE_WINDOW_SECONDS=60,
            ),
        )

    try:
        executor = PlaybookExecutor()

        # 场景 1：确定性两次随机异序 —— 预检选 B(共2人<=2通过)，执行选 A(共3人>2拦截，零发送)
        shuffle_calls = {"n": 0}

        def deterministic_shuffle(seq):
            shuffle_calls["n"] += 1
            if shuffle_calls["n"] == 1:
                # 第 1 次（trigger_run 预检）：把 B(id=2) 放首位 -> leader=[2], members=[3]，总 2 人
                seq.sort(key=lambda a: 0 if a.id == 2 else 1)
            else:
                # 第 2 次（_execute_run 执行）：把 A(id=1) 放首位 -> leader=[1], members=[2, 3]，总 3 人
                seq.sort(key=lambda a: 0 if a.id == 1 else 1)

        monkeypatch.setattr(selector_mod.random, "shuffle", deterministic_shuffle)

        # 1a. 群上限=2，未强放 -> 预检通过但执行期实查阻断，零发送
        _patch_limits(grp=2)
        sent_calls.clear()
        shuffle_calls["n"] = 0
        run_blocked = await executor.trigger_run(
            pb_shuffle_id,
            1,
            session_factory,
            wait_completion=True,
            enforce_rate_limit_check=True,
            ignore_rate_limit_check=False,
        )
        assert shuffle_calls["n"] == 2
        assert run_blocked is not None and run_blocked.status == PlaybookRunStatus.FAILED
        assert "执行期实查限流容量不足" in (run_blocked.error_message or "")
        assert sent_calls == []

        # 1b. 群上限=3（等值边界），未强放 -> 执行期 3 == 3 放行并发送 3 条
        _patch_limits(grp=3)
        sent_calls.clear()
        shuffle_calls["n"] = 0
        run_equal = await executor.trigger_run(
            pb_shuffle_id,
            1,
            session_factory,
            wait_completion=True,
            enforce_rate_limit_check=True,
            ignore_rate_limit_check=False,
        )
        assert run_equal is not None and run_equal.status == PlaybookRunStatus.COMPLETED
        assert len(sent_calls) == 3

        # 1c. 群上限=2，明确强放 ignore_rate_limit_check=True -> 保留强放语义，执行期放行并发送 3 条
        _patch_limits(grp=2)
        sent_calls.clear()
        shuffle_calls["n"] = 1  # 使执行期直接选 A -> 共 3 人
        run_force = await executor.trigger_run(
            pb_shuffle_id,
            1,
            session_factory,
            wait_completion=True,
            enforce_rate_limit_check=True,
            ignore_rate_limit_check=True,
        )
        assert run_force is not None and run_force.status == PlaybookRunStatus.COMPLETED
        assert len(sent_calls) == 3

        # 场景 2：预检建单时 S_grow 仅 2 人（<=2），执行前新增绑定 C(id=3) 变为 3 人
        async def _seed_run_after_precheck(*, ignore_flag: bool, tok: str) -> int:
            async with session_factory() as db:
                pb = await db.get(Playbook, pb_grow_id)
                snap = executor._build_snapshot(pb)
                snap["enforce_rate_limit_check"] = True
                snap["ignore_rate_limit_check"] = ignore_flag
                run = PlaybookRun(
                    playbook_id=pb.id,
                    owner_user_id=1,
                    snapshot_json=json.dumps(snap, ensure_ascii=False),
                    resolved_roles_json="{}",
                    context_vars_json="{}",
                    current_step_index=0,
                    status=PlaybookRunStatus.PENDING,
                    execution_token=tok,
                    heartbeat_at=datetime.now(timezone.utc),
                    started_at=datetime.now(timezone.utc),
                )
                db.add(run)
                await db.commit()
                return run.id

        run_grow_block_id = await _seed_run_after_precheck(ignore_flag=False, tok="tok-grow-block")
        run_grow_eq_id = await _seed_run_after_precheck(ignore_flag=False, tok="tok-grow-eq")
        run_grow_force_id = await _seed_run_after_precheck(ignore_flag=True, tok="tok-grow-force")

        # 预检之后新增绑定 C(id=3)，S_grow 由 2 人增至 3 人
        async with session_factory() as db:
            db.add(TaskSetAccount(task_set_id=3, account_id=3, is_active=True))
            await db.commit()

        # 2a. 群上限=2，未强放 -> 执行期拦截、零发送
        _patch_limits(grp=2)
        sent_calls.clear()
        await executor._execute_run(run_grow_block_id, "tok-grow-block", session_factory, asyncio.Event())
        async with session_factory() as db:
            r_blk = await db.get(PlaybookRun, run_grow_block_id)
            assert r_blk.status == PlaybookRunStatus.FAILED
            assert "执行期实查限流容量不足" in (r_blk.error_message or "")
        assert sent_calls == []

        # 2b. 群上限=3（等值）-> 放行并发送 3 条
        _patch_limits(grp=3)
        sent_calls.clear()
        await executor._execute_run(run_grow_eq_id, "tok-grow-eq", session_factory, asyncio.Event())
        async with session_factory() as db:
            r_eq = await db.get(PlaybookRun, run_grow_eq_id)
            assert r_eq.status == PlaybookRunStatus.COMPLETED
        assert len(sent_calls) == 3

        # 2c. 群上限=2 + 明确强放 -> 放行并发送 3 条
        _patch_limits(grp=2)
        sent_calls.clear()
        await executor._execute_run(run_grow_force_id, "tok-grow-force", session_factory, asyncio.Event())
        async with session_factory() as db:
            r_frc = await db.get(PlaybookRun, run_grow_force_id)
            assert r_frc.status == PlaybookRunStatus.COMPLETED
        assert len(sent_calls) == 3
    finally:
        await engine.dispose()
