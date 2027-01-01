import asyncio
from datetime import datetime, timezone
import importlib
import json
import time
from types import SimpleNamespace
import uuid

from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
import pytest
from redis.asyncio import Redis as AsyncRedis
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.api.playbooks import router as playbooks_router
from app.api.system_settings import router as system_settings_router
from app.core.config import get_settings
from app.core.security import create_access_token
from app.db.base import Base, register_models
from app.db.session import get_db
from app.models.account import Account, AccountStatus, AccountType
from app.models.admin_user import AdminUser
from app.models.group import Group
from app.models.playbook import Playbook, PlaybookTriggerType
from app.models.playbook_run import PlaybookRun, PlaybookRunStatus
from app.models.system_setting import SystemSetting
from app.models.task import Task, TaskStatus, TriggerType
from app.models.task_queue_item import TaskQueueItem, TaskQueueStatus
from app.models.task_set import TaskSet
from app.models.task_set_account import TaskSetAccount
from app.schemas.system_setting import (
    RateLimitSettingsUpdate,
    TelegramTaskQueueSettingsUpdate,
)
from app.services.message_engine import SendResult
from app.services.playbook_service import PlaybookService
from app.services.system_setting_service import (
    RATE_LIMIT_CACHE_TTL_SECONDS,
    SystemSettingService,
    normalize_rate_limit_from_env,
)
from app.workers.playbook_executor import PlaybookCapacityBlockedError, PlaybookExecutor
from app.workers.rate_limiter import RateLimiter, bind_rate_limit_db_factory
from app.workers.task_executor import TaskExecutor

ss_module = importlib.import_module("app.services.system_setting_service")
pb_service_module = importlib.import_module("app.services.playbook_service")
rl_module = importlib.import_module("app.workers.rate_limiter")
te_module = importlib.import_module("app.workers.task_executor")
pe_module = importlib.import_module("app.workers.playbook_executor")


async def _create_test_db():
    register_models()
    engine = create_async_engine("sqlite+aiosqlite:///:memory:", future=True)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    session_factory = async_sessionmaker(
        engine, class_=AsyncSession, expire_on_commit=False
    )
    return engine, session_factory


def _build_test_app(session_factory):
    app = FastAPI()
    app.include_router(system_settings_router)
    app.include_router(playbooks_router)

    async def override_get_db():
        async with session_factory() as session:
            try:
                yield session
                await session.commit()
            except Exception:
                await session.rollback()
                raise
            finally:
                await session.close()

    app.dependency_overrides[get_db] = override_get_db
    return app


class _TrackingSessionFactory:
    """追踪活跃 DB Session 数量，断言 I/O 或 sleep 期间活跃会话数恒为 0。"""

    def __init__(self, inner_factory):
        self._inner = inner_factory
        self.active_sessions = 0
        self.max_active_sessions = 0
        self.total_opened = 0

    @property
    def kw(self):
        return self._inner.kw

    def __call__(self):
        tracker = self

        class _Ctx:
            def __init__(self):
                self._cm = tracker._inner()

            async def __aenter__(self):
                tracker.active_sessions += 1
                tracker.total_opened += 1
                if tracker.active_sessions > tracker.max_active_sessions:
                    tracker.max_active_sessions = tracker.active_sessions
                return await self._cm.__aenter__()

            async def __aexit__(self, exc_type, exc, tb):
                try:
                    return await self._cm.__aexit__(exc_type, exc, tb)
                finally:
                    tracker.active_sessions -= 1

        return _Ctx()


async def _seed_admin(session_factory, username="admin_rl", is_active=True) -> tuple[AdminUser, str]:
    async with session_factory() as db:
        user = AdminUser(
            username=username,
            password_hash="not-used-in-jwt-test",
            is_active=is_active,
        )
        db.add(user)
        await db.commit()
        await db.refresh(user)
        token = create_access_token({"uid": user.id, "sub": user.username})
        return user, token


def _make_simple_playbook_data(
    *,
    role_mode: str = "explicit",
    account_ids: list[int] | None = None,
    limit: int | None = None,
    task_set_id: int | None = None,
    step_count: int = 2,
):
    if role_mode == "explicit":
        roles = {
            "members": {
                "selector": {
                    "mode": "explicit",
                    "account_ids": account_ids or [1, 2, 3],
                    "only_active": True,
                },
                "min_count": 1,
            }
        }
    elif role_mode == "by_task_set":
        sel = {"mode": "by_task_set", "task_set_id": task_set_id, "only_active": True}
        if limit is not None:
            sel["limit"] = limit
        roles = {"members": {"selector": sel, "min_count": 1}}
    else:
        sel = {"mode": "by_tags", "required_tags": ["小号"], "only_active": True}
        if limit is not None:
            sel["limit"] = limit
        roles = {"members": {"selector": sel, "min_count": 1}}

    steps = [
        {
            "id": f"s{i + 1}",
            "type": "send_command",
            "target_role": "members",
            "execution_mode": "sequential",
            "command": f".指令{i + 1}",
        }
        for i in range(step_count)
    ]
    return roles, steps


# ── AC01：初始化幂等、队列路径隔离与跨入口合法化一致 ─────────────────────────


@pytest.mark.asyncio
async def test_ac01_init_idempotent_queue_isolation_and_unified_normalization(monkeypatch):
    SystemSettingService.invalidate_rate_limit_cache()
    engine, sf = await _create_test_db()
    try:
        # 1) 缺限流键库先执行队列读写，绝不隐式写入任何 rate_limit_* 键（CR-02）
        async with sf() as db:
            q_out = await SystemSettingService.get_telegram_task_queue_settings(db)
            assert q_out.queue_delay_min == 0
            assert q_out.queue_delay_max == 0
            await SystemSettingService.update_telegram_task_queue_settings(
                db, TelegramTaskQueueSettingsUpdate(queue_delay_min=1, queue_delay_max=3)
            )
            await db.commit()

        async with sf() as db:
            rows = (
                await db.execute(
                    select(SystemSetting.key).where(
                        SystemSetting.key.in_(SystemSettingService.RATE_LIMIT_KEYS)
                    )
                )
            ).scalars().all()
            assert rows == []
            assert await SystemSettingService.get_rate_limit_overrides(db) == {}

        # 2) ensure_defaults 幂等初始化 5 限流键且不覆盖已有值
        async with sf() as db:
            await SystemSettingService.ensure_defaults(db)
            await db.commit()

        async with sf() as db:
            cur = await SystemSettingService.get_rate_limit_settings(db)
            expected = normalize_rate_limit_from_env(get_settings())
            assert cur.enabled is True
            assert cur.global_limit == expected.global_limit
            assert cur.account_limit == expected.account_limit
            assert cur.group_limit == expected.group_limit
            assert cur.window_seconds == expected.window_seconds

            await SystemSettingService.update_rate_limit_settings(
                db,
                RateLimitSettingsUpdate(
                    enabled=True,
                    global_limit=88,
                    account_limit=12,
                    group_limit=0,
                    window_seconds=45,
                ),
            )
            await db.commit()

        async with sf() as db:
            await SystemSettingService.ensure_defaults(db)
            await db.commit()
            after = await SystemSettingService.get_rate_limit_settings(db)
            assert after.global_limit == 88
            assert after.group_limit == 0
            assert after.window_seconds == 45

        # 3) 越界 .env + DB 脏值跨入口合法化完全同值，且 PUT(env_defaults) 必返回 200（CR-04）
        bad_env = SimpleNamespace(
            GLOBAL_RATE_LIMIT=100001,  # 超上限 -> 裁剪至 100000
            ACCOUNT_RATE_LIMIT=0,  # 显式 0 -> 保留 0
            GROUP_RATE_LIMIT=-1,  # 负值 -> 回退正默认 5（绝不变 0）
            RATE_WINDOW_SECONDS=0,  # 非正 -> 回退正默认 60
        )
        monkeypatch.setattr(ss_module, "get_settings", lambda: bad_env)
        monkeypatch.setattr(pb_service_module, "get_settings", lambda: bad_env)
        SystemSettingService.invalidate_rate_limit_cache()

        # 向 DB 写入混合脏值：enabled 非法、global 超上限、account 负数、group=0、window="abc"
        async with sf() as db:
            dirty_map = {
                SystemSettingService.RATE_LIMIT_ENABLED: "not-a-bool",
                SystemSettingService.RATE_LIMIT_GLOBAL: "999999",
                SystemSettingService.RATE_LIMIT_ACCOUNT: "-5",
                SystemSettingService.RATE_LIMIT_GROUP: "0",
                SystemSettingService.RATE_LIMIT_WINDOW_SECONDS: "abc",
            }
            for k, v in dirty_map.items():
                row = await db.get(SystemSetting, k)
                assert row is not None
                row.value = v
            await db.commit()

        _user, token = await _seed_admin(sf, username="ac01_admin")
        app = _build_test_app(sf)
        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as client:
            resp = await client.get(
                "/api/system-settings/rate-limit",
                headers={"Authorization": f"Bearer {token}"},
            )
            assert resp.status_code == 200
            body = resp.json()
            assert body["success"] is True
            data = body["data"]

            # 核对 env_defaults 合法化结果
            assert data["env_defaults"] == {
                "enabled": True,
                "global_limit": 100000,
                "account_limit": 0,
                "group_limit": 5,
                "window_seconds": 60,
            }
            # 核对 DB 脏值按统一规则合法化（account=-5 回退 env_defaults.account_limit=0；group=0 保留；window="abc" 回退 60）
            assert data["enabled"] is True
            assert data["global_limit"] == 100000
            assert data["account_limit"] == 0
            assert data["group_limit"] == 0
            assert data["window_seconds"] == 60

            # 核对 RateLimiter 与 PlaybookService 产出与 GET 完全同值
            limiter = RateLimiter(db_factory=sf)
            rl_cfg = await limiter._get_effective_config()
            assert rl_cfg.enabled == data["enabled"]
            assert rl_cfg.global_limit == data["global_limit"]
            assert rl_cfg.account_limit == data["account_limit"]
            assert rl_cfg.group_limit == data["group_limit"]
            assert rl_cfg.window_seconds == data["window_seconds"]

            async with sf() as db:
                overrides = await SystemSettingService.get_rate_limit_overrides(db)
            roles, steps = _make_simple_playbook_data(account_ids=[1, 2], step_count=1)
            cap = PlaybookService.estimate_rate_capacity(roles, steps, **overrides)
            assert cap.rate_limit_enabled == data["enabled"]
            assert cap.global_rate_limit == data["global_limit"]
            assert cap.account_rate_limit == data["account_limit"]
            assert cap.group_rate_limit == data["group_limit"]
            assert cap.rate_window_seconds == data["window_seconds"]

            # 无覆盖缺参调用 PlaybookService 也与 env_defaults 完全同值
            cap_env = PlaybookService.estimate_rate_capacity(roles, steps)
            assert cap_env.global_rate_limit == 100000
            assert cap_env.account_rate_limit == 0
            assert cap_env.group_rate_limit == 5
            assert cap_env.rate_window_seconds == 60

            # PUT(env_defaults) 必然返回 200（恢复默认永不 422）
            put_res = await client.put(
                "/api/system-settings/rate-limit",
                headers={"Authorization": f"Bearer {token}"},
                json=data["env_defaults"],
            )
            assert put_res.status_code == 200
            assert put_res.json()["data"]["group_limit"] == 5
    finally:
        await engine.dispose()
        SystemSettingService.invalidate_rate_limit_cache()


# ── AC02：API 读写、鉴权（含停用管理员）与参数强校验 ─────────────────────────


@pytest.mark.asyncio
async def test_ac02_api_auth_strict_validation_and_persistence():
    SystemSettingService.invalidate_rate_limit_cache()
    engine, sf = await _create_test_db()
    try:
        _active_user, active_token = await _seed_admin(sf, username="active_adm", is_active=True)
        _inactive_user, inactive_token = await _seed_admin(sf, username="disabled_adm", is_active=False)
        app = _build_test_app(sf)

        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as client:
            # 未登录 401
            assert (await client.get("/api/system-settings/rate-limit")).status_code == 401
            assert (
                await client.put(
                    "/api/system-settings/rate-limit",
                    json={
                        "enabled": True,
                        "global_limit": 30,
                        "account_limit": 10,
                        "group_limit": 5,
                        "window_seconds": 60,
                    },
                )
            ).status_code == 401

            # 停用管理员 401
            assert (
                await client.get(
                    "/api/system-settings/rate-limit",
                    headers={"Authorization": f"Bearer {inactive_token}"},
                )
            ).status_code == 401
            assert (
                await client.put(
                    "/api/system-settings/rate-limit",
                    headers={"Authorization": f"Bearer {inactive_token}"},
                    json={
                        "enabled": True,
                        "global_limit": 30,
                        "account_limit": 10,
                        "group_limit": 5,
                        "window_seconds": 60,
                    },
                )
            ).status_code == 401

            # 严格参数校验：各种非法值均返回 422
            base_valid = {
                "enabled": True,
                "global_limit": 30,
                "account_limit": 10,
                "group_limit": 5,
                "window_seconds": 60,
            }
            invalid_patches = [
                {"window_seconds": 0},
                {"window_seconds": -1},
                {"window_seconds": 86401},
                {"window_seconds": 1.5},
                {"window_seconds": True},
                {"group_limit": -1},
                {"group_limit": 100001},
                {"group_limit": "5"},
                {"group_limit": True},
                {"global_limit": -2},
                {"account_limit": 100001},
                {"enabled": "true"},
                {"enabled": 1},
            ]
            for patch in invalid_patches:
                payload = {**base_valid, **patch}
                res = await client.put(
                    "/api/system-settings/rate-limit",
                    headers={"Authorization": f"Bearer {active_token}"},
                    json=payload,
                )
                assert res.status_code == 422, f"Expected 422 for {payload}, got {res.status_code}"

            # 合法整组保存与回读
            valid_update = {
                "enabled": True,
                "global_limit": 60,
                "account_limit": 15,
                "group_limit": 0,
                "window_seconds": 90,
            }
            put_resp = await client.put(
                "/api/system-settings/rate-limit",
                headers={"Authorization": f"Bearer {active_token}"},
                json=valid_update,
            )
            assert put_resp.status_code == 200
            assert put_resp.json()["success"] is True

            get_resp = await client.get(
                "/api/system-settings/rate-limit",
                headers={"Authorization": f"Bearer {active_token}"},
            )
            assert get_resp.status_code == 200
            d = get_resp.json()["data"]
            assert d["enabled"] is True
            assert d["global_limit"] == 60
            assert d["account_limit"] == 15
            assert d["group_limit"] == 0
            assert d["window_seconds"] == 90
    finally:
        await engine.dispose()
        SystemSettingService.invalidate_rate_limit_cache()


# ── AC03：真实 Lua / 隔离 Redis（总开关、0=不限、三层独立阻断、扩窗拒绝保活、缩窗）─


@pytest.mark.asyncio
async def test_ac03_real_lua_redis_semantics_and_expand_window_ttl_keepalive(monkeypatch):
    SystemSettingService.invalidate_rate_limit_cache()
    prefix = f"test_rl:{uuid.uuid4().hex[:8]}:"
    raw_redis = AsyncRedis.from_url("redis://127.0.0.1:6379/0", decode_responses=True)
    await raw_redis.ping()

    class _PrefixedRedisProxy:
        """透明将 rate:* 键重定向到隔离测试前缀，运行真实 Redis Lua 引擎。"""

        def __init__(self, client: AsyncRedis, key_prefix: str):
            self._client = client
            self._prefix = key_prefix
            self.eval_calls = 0

        def k(self, name: str) -> str:
            return f"{self._prefix}{name}"

        async def eval(self, script, numkeys, *args):
            self.eval_calls += 1
            num = int(numkeys)
            prefixed_keys = [self.k(str(a)) for a in args[:num]]
            rest = args[num:]
            return await self._client.eval(script, num, *prefixed_keys, *rest)

    proxy = _PrefixedRedisProxy(raw_redis, prefix)
    monkeypatch.setattr(rl_module, "redis", proxy)

    engine, sf = await _create_test_db()
    try:
        limiter = RateLimiter(db_factory=sf)

        async def _set_cfg(enabled, glb, acc, grp, win):
            async with sf() as db:
                await SystemSettingService.update_rate_limit_settings(
                    db,
                    RateLimitSettingsUpdate(
                        enabled=enabled,
                        global_limit=glb,
                        account_limit=acc,
                        group_limit=grp,
                        window_seconds=win,
                    ),
                )
                await db.commit()
            SystemSettingService.invalidate_rate_limit_cache()

        # 1) 总开关关或三层全 0 -> 免调 Redis 直接放行
        await _set_cfg(False, 1, 1, 1, 60)
        r = await limiter.check_all_detailed(101, 201)
        assert r == {"allowed": True, "reason": "", "level": None}
        assert proxy.eval_calls == 0

        await _set_cfg(True, 0, 0, 0, 60)
        r = await limiter.check_all_detailed(101, 201)
        assert r == {"allowed": True, "reason": "", "level": None}
        assert proxy.eval_calls == 0

        # 2) 部分层 0（group=0, account=2, global=10）：同群不限且不写 rate:group Key；第3条拦 account 且不误扣 global
        await _set_cfg(True, 10, 2, 0, 60)
        assert (await limiter.check_all_detailed(101, 201))["allowed"] is True
        assert (await limiter.check_all_detailed(101, 201))["allowed"] is True
        assert await raw_redis.exists(proxy.k("rate:group:201")) == 0
        assert await raw_redis.zcard(proxy.k("rate:global")) == 2
        assert await raw_redis.zcard(proxy.k("rate:account:101")) == 2

        r_acc_blk = await limiter.check_all_detailed(101, 201)
        assert r_acc_blk == {
            "allowed": False,
            "reason": "Account 101 rate limit",
            "level": "account",
        }
        # 拒绝零扣额
        assert await raw_redis.zcard(proxy.k("rate:global")) == 2
        assert await raw_redis.zcard(proxy.k("rate:account:101")) == 2
        assert await raw_redis.exists(proxy.k("rate:group:201")) == 0

        # 3) 三层各自独立触发阻断（先清键）
        keys_now = await raw_redis.keys(f"{prefix}*")
        if keys_now:
            await raw_redis.delete(*keys_now)

        # 3a) group 独立阻断（不误扣 global / account）
        await _set_cfg(True, 10, 10, 1, 60)
        assert (await limiter.check_all_detailed(102, 202))["allowed"] is True
        r_grp_blk = await limiter.check_all_detailed(103, 202)
        assert r_grp_blk == {
            "allowed": False,
            "reason": "Group 202 rate limit",
            "level": "group",
        }
        assert await raw_redis.zcard(proxy.k("rate:global")) == 1
        assert await raw_redis.zcard(proxy.k("rate:account:103")) == 0

        # 3b) global 独立阻断
        keys_now = await raw_redis.keys(f"{prefix}*")
        if keys_now:
            await raw_redis.delete(*keys_now)
        await _set_cfg(True, 1, 10, 10, 60)
        assert (await limiter.check_all_detailed(104, 204))["allowed"] is True
        r_glb_blk = await limiter.check_all_detailed(105, 205)
        assert r_glb_blk == {
            "allowed": False,
            "reason": "Global rate limit",
            "level": "global",
        }
        assert await raw_redis.zcard(proxy.k("rate:account:105")) == 0
        assert await raw_redis.zcard(proxy.k("rate:group:205")) == 0

        # 4) CR-03 扩窗拒绝保活时间线（单键 _lua_check 与多键 _lua_check_all）
        keys_now = await raw_redis.keys(f"{prefix}*")
        if keys_now:
            await raw_redis.delete(*keys_now)

        # 4a) 单键真实时间线 t=0 / t=5 扩窗 10->60s / t=11 仍拒绝 / t=61 恢复放行
        fake_now = [1000.0]
        monkeypatch.setattr(rl_module.time, "time", lambda: fake_now[0])

        assert await limiter.check_rate("rate:single:1", limit=1, window=10) is True
        ttl_t0 = await raw_redis.ttl(proxy.k("rate:single:1"))
        assert 1 <= ttl_t0 <= 10

        # t=5 扩窗至 60s -> 被拒，且真实 Redis TTL 被刷新至 ~60s
        fake_now[0] = 1005.0
        assert await limiter.check_rate("rate:single:1", limit=1, window=60) is False
        ttl_t5 = await raw_redis.ttl(proxy.k("rate:single:1"))
        assert ttl_t5 >= 55
        assert await raw_redis.zcard(proxy.k("rate:single:1")) == 1

        # t=11 仍被拒
        fake_now[0] = 1011.0
        assert await limiter.check_rate("rate:single:1", limit=1, window=60) is False
        assert await raw_redis.zcard(proxy.k("rate:single:1")) == 1

        # t=61 到期恢复放行
        fake_now[0] = 1061.0
        assert await limiter.check_rate("rate:single:1", limit=1, window=60) is True
        assert await raw_redis.zcard(proxy.k("rate:single:1")) == 1

        # 4b) 多键场景：全局层在 t=5 拒绝时，单号/单群层同样完成 EXPIRE 保活且零扣额
        keys_now = await raw_redis.keys(f"{prefix}*")
        if keys_now:
            await raw_redis.delete(*keys_now)

        fake_now[0] = 2000.0
        await _set_cfg(True, 1, 5, 5, 10)
        assert (await limiter.check_all_detailed(301, 401))["allowed"] is True
        assert await raw_redis.ttl(proxy.k("rate:global")) <= 10
        assert await raw_redis.ttl(proxy.k("rate:account:301")) <= 10
        assert await raw_redis.ttl(proxy.k("rate:group:401")) <= 10

        # t=5 扩窗至 60s -> global 拒绝，但 account & group 均同步刷 EXPIRE 至 >=55s 且零新增计数
        fake_now[0] = 2005.0
        await _set_cfg(True, 1, 5, 5, 60)
        r_exp = await limiter.check_all_detailed(301, 401)
        assert r_exp["allowed"] is False
        assert r_exp["level"] == "global"
        assert await raw_redis.ttl(proxy.k("rate:global")) >= 55
        assert await raw_redis.ttl(proxy.k("rate:account:301")) >= 55
        assert await raw_redis.ttl(proxy.k("rate:group:401")) >= 55
        assert await raw_redis.zcard(proxy.k("rate:global")) == 1
        assert await raw_redis.zcard(proxy.k("rate:account:301")) == 1
        assert await raw_redis.zcard(proxy.k("rate:group:401")) == 1

        # t=11 仍被拒，各层有效计数仍在
        fake_now[0] = 2011.0
        r_t11 = await limiter.check_all_detailed(301, 401)
        assert r_t11["allowed"] is False
        assert r_t11["level"] == "global"

        # 5) 缩窗（60s -> 10s）于 t=11 立即裁剪旧记录放行
        await _set_cfg(True, 1, 5, 5, 10)
        r_shrink = await limiter.check_all_detailed(301, 401)
        assert r_shrink["allowed"] is True

        # 6) 真实时钟短 TTL 核验：window=2s 写入 -> 0.5s 后扩窗 10s 被拒 -> 真实等待 2.1s（超过旧 2s TTL）-> 键未丢仍被拒
        keys_now = await raw_redis.keys(f"{prefix}*")
        if keys_now:
            await raw_redis.delete(*keys_now)
        monkeypatch.setattr(rl_module.time, "time", time.time)
        await _set_cfg(True, 1, 5, 5, 2)
        assert (await limiter.check_all_detailed(501, 601))["allowed"] is True
        await asyncio.sleep(0.5)
        await _set_cfg(True, 1, 5, 5, 10)
        assert (await limiter.check_all_detailed(501, 601))["allowed"] is False
        await asyncio.sleep(2.1)
        # 已经过了最初 2s TTL，若拒绝路径未刷新 EXPIRE 则键会已消失；保活生效故仍被拒且三层计数均存
        r_real_wait = await limiter.check_all_detailed(501, 601)
        assert r_real_wait["allowed"] is False
        assert r_real_wait["level"] == "global"
        assert await raw_redis.zcard(proxy.k("rate:account:501")) == 1
        assert await raw_redis.zcard(proxy.k("rate:group:601")) == 1
    finally:
        keys_left = await raw_redis.keys(f"{prefix}*")
        if keys_left:
            await raw_redis.delete(*keys_left)
        await raw_redis.aclose()
        await engine.dispose()
        SystemSettingService.invalidate_rate_limit_cache()


# ── AC04：执行器联动、ContextVar 工厂隔离与无 db_factory 兼容 ─────────────────


@pytest.mark.asyncio
async def test_ac04_contextvar_isolation_and_executor_hot_config(monkeypatch):
    SystemSettingService.invalidate_rate_limit_cache()
    eng_a, sf_a = await _create_test_db()
    eng_b, sf_b = await _create_test_db()
    try:
        # 1) 双独立引擎并发通过 ContextVar 绑定互不串味，退出后恢复 None
        async with sf_a() as db:
            await SystemSettingService.update_rate_limit_settings(
                db,
                RateLimitSettingsUpdate(
                    enabled=True, global_limit=11, account_limit=22, group_limit=33, window_seconds=44
                ),
            )
            await db.commit()
        async with sf_b() as db:
            await SystemSettingService.update_rate_limit_settings(
                db,
                RateLimitSettingsUpdate(
                    enabled=False, global_limit=77, account_limit=88, group_limit=99, window_seconds=55
                ),
            )
            await db.commit()
        SystemSettingService.invalidate_rate_limit_cache()

        limiter = RateLimiter()  # 无默认 db_factory

        async def _worker(factory, delay):
            with bind_rate_limit_db_factory(factory):
                await asyncio.sleep(delay)
                return await limiter._get_effective_config()

        cfg_a, cfg_b = await asyncio.gather(_worker(sf_a, 0.02), _worker(sf_b, 0.01))
        assert (cfg_a.enabled, cfg_a.global_limit, cfg_a.group_limit) == (True, 11, 33)
        assert (cfg_b.enabled, cfg_b.global_limit, cfg_b.group_limit) == (False, 77, 99)
        assert rl_module._rate_limit_db_factory_var.get() is None

        # 无 db_factory 独立 RateLimiter 零报错通过（回退合法化 env 默认）
        cfg_default = await limiter._get_effective_config()
        assert cfg_default.enabled is True
        assert cfg_default.window_seconds >= 1

        # 2) TaskExecutor 真实调用链：group 限流顺延，account 限流直接失败，DB 热改 group=0 后正常发送
        async with sf_a() as db:
            user = AdminUser(username="te_owner", password_hash="x", is_active=True)
            db.add(user)
            await db.flush()
            acc = Account(
                owner_user_id=user.id,
                name="a1",
                phone="+10001",
                account_type=AccountType.USER,
                status=AccountStatus.ACTIVE,
                is_active=True,
                session_data="enc",
            )
            grp = Group(owner_user_id=user.id, name="g1", chat_id=-1001)
            db.add_all([acc, grp])
            await db.flush()
            task = Task(
                owner_user_id=user.id,
                name="t1",
                account_id=acc.id,
                group_id=grp.id,
                trigger_type=TriggerType.INTERVAL,
                trigger_config="{}",
                status=TaskStatus.ACTIVE,
                is_active=True,
            )
            db.add(task)
            await db.flush()
            q_item = TaskQueueItem(
                owner_user_id=user.id,
                task_id=task.id,
                account_id=acc.id,
                group_id=grp.id,
                message_content=".测试",
                available_at=datetime.now(timezone.utc),
                status=TaskQueueStatus.RUNNING,
                execution_token="tok-1",
            )
            db.add(q_item)
            await db.commit()
            owner_id, acc_id, grp_id, task_id, item_id = (
                user.id,
                acc.id,
                grp.id,
                task.id,
                q_item.id,
            )

        # 用隔离内存 Redis 替身验证真实 RateLimiter 走 ContextVar 读 sf_a DB 热配置
        sent_messages: list[str] = []

        class _FakeSendSession:
            async def __aenter__(self):
                return self

            async def __aexit__(self, *a):
                return False

        async def _fake_send(account, group, content, **kwargs):
            sent_messages.append(content)
            return SendResult(success=True, message_id=1001)

        monkeypatch.setattr(te_module.message_engine, "batch_session", lambda acc: _FakeSendSession())
        monkeypatch.setattr(te_module.message_engine, "send", _fake_send)

        # 使用真实 RateLimiter + 模拟 Redis eval 根据传入的 limit 判定（验证传入的确实是 DB 热配置，并断言 Redis I/O 期间零活跃 DB Session）
        observed_limits: list[tuple[int, int, int, int]] = []
        tracker_a = _TrackingSessionFactory(sf_a)
        sessions_during_te_redis: list[int] = []

        class _LimitAwareFakeRedis:
            async def eval(self, script, numkeys, *args):
                sessions_during_te_redis.append(tracker_a.active_sessions)
                # KEYS[1..3], ARGV[1..4] = glb, acc, grp, win
                glb, acc_l, grp_l, win = int(args[3]), int(args[4]), int(args[5]), int(args[6])
                observed_limits.append((glb, acc_l, grp_l, win))
                if glb == 1:
                    return 1  # 触发 global 限流
                if acc_l == 1:
                    return 2  # 触发 account 限流
                if grp_l == 1:
                    return 3  # 触发 group 限流
                return 0

        real_rl = RateLimiter()
        monkeypatch.setattr(rl_module, "redis", _LimitAwareFakeRedis())
        monkeypatch.setattr(te_module, "rate_limiter", real_rl)

        executor = TaskExecutor()

        # 2a) DB 设 group_limit=1 -> 触发 group 限流，首条顺延（deferred=True）
        async with sf_a() as db:
            await SystemSettingService.update_rate_limit_settings(
                db,
                RateLimitSettingsUpdate(
                    enabled=True, global_limit=30, account_limit=10, group_limit=1, window_seconds=60
                ),
            )
            await db.commit()
        SystemSettingService.invalidate_rate_limit_cache()

        out_defer = await executor._run(item_id, tracker_a)
        assert out_defer.deferred is True
        assert out_defer.success is False
        assert observed_limits[-1] == (30, 10, 1, 60)

        # 2a-2) DB 设 global_limit=1 -> 触发 global 限流，首条同样顺延（deferred=True）
        async with sf_a() as db:
            await SystemSettingService.update_rate_limit_settings(
                db,
                RateLimitSettingsUpdate(
                    enabled=True, global_limit=1, account_limit=10, group_limit=10, window_seconds=60
                ),
            )
            await db.commit()
        SystemSettingService.invalidate_rate_limit_cache()

        out_global_defer = await executor._run(item_id, tracker_a)
        assert out_global_defer.deferred is True
        assert out_global_defer.success is False
        assert observed_limits[-1] == (1, 10, 10, 60)

        # 2b) DB 设 account_limit=1, group_limit=10 -> 触发 account 限流直接失败（不顺延）
        async with sf_a() as db:
            await SystemSettingService.update_rate_limit_settings(
                db,
                RateLimitSettingsUpdate(
                    enabled=True, global_limit=30, account_limit=1, group_limit=10, window_seconds=60
                ),
            )
            await db.commit()
        SystemSettingService.invalidate_rate_limit_cache()

        out_acc_fail = await executor._run(item_id, tracker_a)
        assert out_acc_fail.deferred is False
        assert out_acc_fail.success is False
        assert "触发限流" in (out_acc_fail.error_message or "")

        # 2c) DB 热改为 group_limit=0（不限） -> 直接放行发送成功，且 Redis/发信 I/O 期间活跃 DB Session 恒为 0
        async with sf_a() as db:
            await SystemSettingService.update_rate_limit_settings(
                db,
                RateLimitSettingsUpdate(
                    enabled=True, global_limit=30, account_limit=10, group_limit=0, window_seconds=60
                ),
            )
            await db.commit()
        SystemSettingService.invalidate_rate_limit_cache()

        sessions_during_te_send: list[int] = []

        async def _fake_send_tracked(account, group, content, **kwargs):
            sessions_during_te_send.append(tracker_a.active_sessions)
            sent_messages.append(content)
            return SendResult(success=True, message_id=1001)

        monkeypatch.setattr(te_module.message_engine, "send", _fake_send_tracked)

        out_ok = await executor._run(item_id, tracker_a)
        assert out_ok.success is True
        assert observed_limits[-1] == (30, 10, 0, 60)
        assert sent_messages == [".测试"]
        assert sessions_during_te_redis and all(s == 0 for s in sessions_during_te_redis)
        assert sessions_during_te_send == [0]
        assert tracker_a.active_sessions == 0

        # 3) PlaybookExecutor 真实调用链：group/global 退避重试、account 直接失败、总开关关闭免 Redis 直通，且全程 I/O/sleep 零活跃 DB Session
        pe = PlaybookExecutor()
        pe_sleeps: list[tuple[float, int]] = []
        pe_sent: list[str] = []
        pe_redis_sessions: list[int] = []
        pe_send_sessions: list[int] = []

        class _DummyLock:
            async def __aenter__(self):
                return asyncio.Event()

            async def __aexit__(self, *a):
                return False

        orig_pe_sleep = pe._interruptible_sleep

        async def _fake_pe_sleep(sec, *events):
            if sec <= 0.1:
                pe_sleeps.append((sec, tracker_a.active_sessions))
                return True
            return await orig_pe_sleep(sec, *events)

        async def _fake_pe_send(account, group, content, **kwargs):
            pe_send_sessions.append(tracker_a.active_sessions)
            pe_sent.append(content)
            return SendResult(success=True, message_id=2002)

        pe_redis_seq: list[int] = []
        pe_redis_calls = 0

        class _SeqRedis:
            async def eval(self, script, numkeys, *args):
                nonlocal pe_redis_calls
                pe_redis_calls += 1
                pe_redis_sessions.append(tracker_a.active_sessions)
                return pe_redis_seq.pop(0)

        async def _fake_acquire_lock(*a, **kw):
            return "fake-lock-tok"

        async def _fake_release_lock(*a, **kw):
            return True

        async def _fake_renew_lock(*a, **kw):
            return True

        monkeypatch.setattr(pe_module, "three_level_serial_guard", lambda *a, **kw: _DummyLock())
        monkeypatch.setattr(pe_module.task_executor, "acquire_account_lock_with_wait", _fake_acquire_lock)
        monkeypatch.setattr(pe_module.task_executor, "release_account_lock", _fake_release_lock)
        monkeypatch.setattr(pe_module.task_executor, "renew_account_lock", _fake_renew_lock)
        monkeypatch.setattr(pe, "_sample_rate_limit_backoff", lambda: 0.05)
        monkeypatch.setattr(pe, "_interruptible_sleep", _fake_pe_sleep)
        monkeypatch.setattr(pe_module.message_engine, "send", _fake_pe_send)
        monkeypatch.setattr(rl_module, "redis", _SeqRedis())
        monkeypatch.setattr(pe_module, "rate_limiter", RateLimiter())

        async def _seed_pe_run(token_str: str, cmd: str) -> int:
            async with sf_a() as db:
                pb_run = PlaybookRun(
                    playbook_id=None,
                    owner_user_id=owner_id,
                    snapshot_json=json.dumps(
                        {
                            "group_id": grp_id,
                            "roles": {
                                "members": {
                                    "selector": {
                                        "mode": "explicit",
                                        "account_ids": [acc_id],
                                        "only_active": True,
                                    },
                                    "min_count": 1,
                                }
                            },
                            "steps": [
                                {
                                    "id": "s_backoff",
                                    "type": "send_command",
                                    "target_role": "members",
                                    "execution_mode": "single",
                                    "command": cmd,
                                }
                            ],
                            "on_failure_steps": [],
                            "vars": {},
                            "exclusive_lock": False,
                        },
                        ensure_ascii=False,
                    ),
                    resolved_roles_json="{}",
                    context_vars_json="{}",
                    status=PlaybookRunStatus.PENDING,
                    execution_token=token_str,
                )
                db.add(pb_run)
                await db.commit()
                return pb_run.id

        async with sf_a() as db:
            await SystemSettingService.update_rate_limit_settings(
                db,
                RateLimitSettingsUpdate(
                    enabled=True, global_limit=30, account_limit=10, group_limit=5, window_seconds=60
                ),
            )
            await db.commit()
        SystemSettingService.invalidate_rate_limit_cache()

        # 3a) group 限流（3 -> 0）退避重试成功
        pe_redis_seq.extend([3, 0])
        r_grp_id = await _seed_pe_run("pe-grp-tok", ".群限退避")
        await pe._execute_run(r_grp_id, "pe-grp-tok", tracker_a, asyncio.Event())
        assert len(pe_sleeps) == 1
        assert pe_sleeps[-1][1] == 0
        assert pe_sent[-1] == ".群限退避"
        async with sf_a() as db:
            assert (await db.get(PlaybookRun, r_grp_id)).status == PlaybookRunStatus.COMPLETED

        # 3b) global 限流（1 -> 0）退避重试成功
        pe_redis_seq.extend([1, 0])
        r_glb_id = await _seed_pe_run("pe-glb-tok", ".全局退避")
        await pe._execute_run(r_glb_id, "pe-glb-tok", tracker_a, asyncio.Event())
        assert len(pe_sleeps) == 2
        assert pe_sleeps[-1][1] == 0
        assert pe_sent[-1] == ".全局退避"
        async with sf_a() as db:
            assert (await db.get(PlaybookRun, r_glb_id)).status == PlaybookRunStatus.COMPLETED

        # 3c) account 限流（2）直接失败不退避
        pe_redis_seq.extend([2])
        r_acc_id = await _seed_pe_run("pe-acc-tok", ".单号直败")
        await pe._execute_run(r_acc_id, "pe-acc-tok", tracker_a, asyncio.Event())
        assert len(pe_sleeps) == 2  # 未新增退避 sleep
        async with sf_a() as db:
            r_acc_obj = await db.get(PlaybookRun, r_acc_id)
            assert r_acc_obj.status == PlaybookRunStatus.FAILED
            assert "触发限流" in (r_acc_obj.error_message or "")

        # 3d) DB 关闭总开关（enabled=False）-> 免调 Redis 直通发送成功
        async with sf_a() as db:
            await SystemSettingService.update_rate_limit_settings(
                db,
                RateLimitSettingsUpdate(
                    enabled=False, global_limit=1, account_limit=1, group_limit=1, window_seconds=60
                ),
            )
            await db.commit()
        SystemSettingService.invalidate_rate_limit_cache()

        redis_calls_before_off = pe_redis_calls
        r_off_id = await _seed_pe_run("pe-off-tok", ".关限直通")
        await pe._execute_run(r_off_id, "pe-off-tok", tracker_a, asyncio.Event())
        assert pe_redis_calls == redis_calls_before_off  # 总开关关闭零调 Redis
        assert pe_sent[-1] == ".关限直通"
        async with sf_a() as db:
            assert (await db.get(PlaybookRun, r_off_id)).status == PlaybookRunStatus.COMPLETED

        assert pe_redis_sessions and all(s == 0 for s in pe_redis_sessions)
        assert pe_send_sessions and all(s == 0 for s in pe_send_sessions)
        assert tracker_a.active_sessions == 0
    finally:
        await eng_a.dispose()
        await eng_b.dispose()
        SystemSettingService.invalidate_rate_limit_cache()


# ── AC05：热刷新即时生效、回滚不发布、epoch 防旧回填、TTL 过期重载与零跨 I/O ──


@pytest.mark.asyncio
async def test_ac05_hot_refresh_rollback_epoch_ttl_and_zero_session_across_io(monkeypatch):
    SystemSettingService.invalidate_rate_limit_cache()
    engine, sf = await _create_test_db()
    tracker = _TrackingSessionFactory(sf)
    try:
        _user, token = await _seed_admin(sf, username="ac05_admin")
        app = _build_test_app(sf)

        async with sf() as db:
            await SystemSettingService.ensure_defaults(db)
            await db.commit()

        # 1) PUT 提交后立即生效（不等待 3s TTL）
        limiter = RateLimiter(db_factory=tracker)
        cfg1 = await limiter._get_effective_config()
        assert cfg1.group_limit == 5

        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as client:
            res = await client.put(
                "/api/system-settings/rate-limit",
                headers={"Authorization": f"Bearer {token}"},
                json={
                    "enabled": True,
                    "global_limit": 50,
                    "account_limit": 20,
                    "group_limit": 0,
                    "window_seconds": 60,
                },
            )
            assert res.status_code == 200

        cfg2 = await limiter._get_effective_config()
        assert (cfg2.global_limit, cfg2.account_limit, cfg2.group_limit) == (50, 20, 0)

        # 2) 事务异常回滚时不提前失效、不发布未提交值
        async with sf() as db:
            try:
                await SystemSettingService.update_rate_limit_settings(
                    db,
                    RateLimitSettingsUpdate(
                        enabled=False,
                        global_limit=1,
                        account_limit=1,
                        group_limit=1,
                        window_seconds=10,
                    ),
                )
                raise RuntimeError("simulated commit failure")
            except RuntimeError:
                await db.rollback()
        # 缓存仍为已提交值且 DB 未变
        cfg_after_rb = await limiter._get_effective_config()
        assert cfg_after_rb.enabled is True
        assert cfg_after_rb.global_limit == 50

        # 3) 并发交错读 + commit invalidate：_rate_limit_cache_epoch 防止旧读回填覆盖新值
        SystemSettingService.invalidate_rate_limit_cache()
        read_started = asyncio.Event()
        allow_read_finish = asyncio.Event()
        orig_get_overrides = SystemSettingService.get_rate_limit_overrides

        async def _slow_once_get(db):
            res_out = await orig_get_overrides(db)
            if not read_started.is_set():
                read_started.set()
                await allow_read_finish.wait()
            return res_out

        monkeypatch.setattr(SystemSettingService, "get_rate_limit_overrides", staticmethod(_slow_once_get))
        reader_task = asyncio.create_task(limiter._get_effective_config())
        await read_started.wait()

        # 并发期间管理员更新并 commit + invalidate（epoch 递增）
        async with sf() as db:
            await SystemSettingService.update_rate_limit_settings(
                db,
                RateLimitSettingsUpdate(
                    enabled=True,
                    global_limit=77,
                    account_limit=11,
                    group_limit=44,
                    window_seconds=30,
                ),
            )
            await db.commit()
        SystemSettingService.invalidate_rate_limit_cache()

        allow_read_finish.set()
        stale_returned = await reader_task
        assert stale_returned.global_limit == 50  # 本次调用读到的是旧快照

        # 恢复正常读取后，因 epoch 守卫丢弃了旧回填，下一次调用必须拿到最新值 77
        monkeypatch.setattr(SystemSettingService, "get_rate_limit_overrides", staticmethod(orig_get_overrides))
        fresh = await limiter._get_effective_config()
        assert (fresh.global_limit, fresh.group_limit, fresh.window_seconds) == (77, 44, 30)

        # 4) 推进 monotonic 时钟超过 3s TTL -> 绕过 API 直改 DB 后自动重载
        fake_mono = [100.0]
        monkeypatch.setattr(ss_module.time, "monotonic", lambda: fake_mono[0])
        SystemSettingService.invalidate_rate_limit_cache()
        c_t0 = await limiter._get_effective_config()
        assert c_t0.group_limit == 44

        # 绕过 API 直接 SQL 修改 DB（不清缓存）
        async with sf() as db:
            row = await db.get(SystemSetting, SystemSettingService.RATE_LIMIT_GROUP)
            assert row is not None
            row.value = "88"
            await db.commit()

        # 未超 TTL：仍命中旧缓存
        fake_mono[0] = 101.5
        assert (await limiter._get_effective_config()).group_limit == 44

        # 超过 TTL（>3s）：自动重新查 DB 拿到 88
        fake_mono[0] = 100.0 + RATE_LIMIT_CACHE_TTL_SECONDS + 0.5
        assert (await limiter._get_effective_config()).group_limit == 88

        # 5) Redis eval 期间活跃 DB Session 恒为 0（无跨 I/O 持 Session）
        SystemSettingService.invalidate_rate_limit_cache()
        sessions_during_redis: list[int] = []

        class _CheckZeroSessionRedis:
            async def eval(self, script, numkeys, *args):
                sessions_during_redis.append(tracker.active_sessions)
                return 0

        monkeypatch.setattr(rl_module, "redis", _CheckZeroSessionRedis())
        assert (await limiter.check_all(1, 2))["allowed"] is True
        assert sessions_during_redis == [0]
        assert tracker.active_sessions == 0
    finally:
        await engine.dispose()
        SystemSettingService.invalidate_rate_limit_cache()


# ── AC06：Playbook 静态预检（已知/未知双分支）、列表零 N+1 与运行期复核联动 ───


@pytest.mark.asyncio
async def test_ac06_playbook_api_precheck_runtime_recheck_and_ignore_flag(monkeypatch):
    SystemSettingService.invalidate_rate_limit_cache()
    engine, sf = await _create_test_db()
    try:
        user, token = await _seed_admin(sf, username="pb_admin")
        async with sf() as db:
            grp = Group(owner_user_id=user.id, name="修仙群", chat_id=-10099)
            db.add(grp)
            await db.flush()
            accs = []
            for idx in range(4):
                a = Account(
                    owner_user_id=user.id,
                    name=f"小号{idx + 1}",
                    phone=f"+861000{idx}",
                    account_type=AccountType.USER,
                    status=AccountStatus.ACTIVE,
                    is_active=True,
                    session_data="enc",
                )
                db.add(a)
                accs.append(a)
            await db.flush()
            ts = TaskSet(owner_user_id=user.id, name="集合A", group_id=grp.id, is_active=True)
            db.add(ts)
            await db.flush()
            for a in accs:
                db.add(TaskSetAccount(task_set_id=ts.id, account_id=a.id, is_active=True))

            # 剧本 1：已知人数 4 人 × 2 步 = 峰值 8 条（默认群限流 5 超限）
            roles_known, steps_known = _make_simple_playbook_data(
                role_mode="explicit", account_ids=[a.id for a in accs], step_count=2
            )
            pb_known = Playbook(
                owner_user_id=user.id,
                code="pb_known",
                name="已知人数剧本",
                group_id=grp.id,
                trigger_type=PlaybookTriggerType.MANUAL,
                roles_json=json.dumps(roles_known, ensure_ascii=False),
                steps_json=json.dumps(steps_known, ensure_ascii=False),
                vars_json="{}",
            )
            # 剧本 2：无 limit 动态任务集合角色（未知人数分支）
            roles_unk, steps_unk = _make_simple_playbook_data(
                role_mode="by_task_set", task_set_id=ts.id, limit=None, step_count=2
            )
            pb_unk = Playbook(
                owner_user_id=user.id,
                code="pb_unknown",
                name="未知人数集合剧本",
                group_id=grp.id,
                trigger_type=PlaybookTriggerType.MANUAL,
                roles_json=json.dumps(roles_unk, ensure_ascii=False),
                steps_json=json.dumps(steps_unk, ensure_ascii=False),
                vars_json="{}",
            )
            db.add_all([pb_known, pb_unk])
            await db.commit()
            pb_known_id, pb_unk_id = pb_known.id, pb_unk.id

        app = _build_test_app(sf)

        # 统计 GET /api/playbooks 循环内只调用 1 次 get_rate_limit_overrides（零 N+1）
        override_calls = 0
        orig_get_overrides = SystemSettingService.get_rate_limit_overrides

        async def _counted_overrides(db):
            nonlocal override_calls
            override_calls += 1
            return await orig_get_overrides(db)

        monkeypatch.setattr(
            SystemSettingService, "get_rate_limit_overrides", staticmethod(_counted_overrides)
        )

        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as client:
            # 1) 默认 DB（无覆盖回退 30/10/5/60）：pb_known 群峰值 8 > 5 超限，文案指向系统设置而非 .env
            override_calls = 0
            r_list = await client.get(
                "/api/playbooks", headers={"Authorization": f"Bearer {token}"}
            )
            assert r_list.status_code == 200
            assert override_calls == 1  # 2 个剧本只查 1 次
            by_code = {it["code"]: it for it in r_list.json()["data"]["items"]}
            cap_k = by_code["pb_known"]["capacity_check"]
            assert cap_k["is_sufficient"] is False
            assert cap_k["rate_limit_enabled"] is True
            assert "系统设置" in (cap_k["warning"] or "")
            assert ".env" not in (cap_k["warning"] or "")

            cap_u = by_code["pb_unknown"]["capacity_check"]
            assert cap_u["is_sufficient"] is False
            assert cap_u["count_unknown_roles"] == ["members"]

            # 2) DB 热改为 group_limit=0（单群不限，account=10, global=30）：
            #    pb_known 变为充足；pb_unknown 因仍有 global/account > 0 维持保守预检 False
            put1 = await client.put(
                "/api/system-settings/rate-limit",
                headers={"Authorization": f"Bearer {token}"},
                json={
                    "enabled": True,
                    "global_limit": 30,
                    "account_limit": 10,
                    "group_limit": 0,
                    "window_seconds": 60,
                },
            )
            assert put1.status_code == 200

            r_list2 = await client.get(
                "/api/playbooks", headers={"Authorization": f"Bearer {token}"}
            )
            by_code2 = {it["code"]: it for it in r_list2.json()["data"]["items"]}
            assert by_code2["pb_known"]["capacity_check"]["is_sufficient"] is True
            assert by_code2["pb_known"]["capacity_check"]["group_rate_limit"] == 0
            assert by_code2["pb_unknown"]["capacity_check"]["is_sufficient"] is False

            # 3) DB 热改为总开关关闭（enabled=False）：未知人数剧本亦直接 is_sufficient=True（D05）
            put2 = await client.put(
                "/api/system-settings/rate-limit",
                headers={"Authorization": f"Bearer {token}"},
                json={
                    "enabled": False,
                    "global_limit": 30,
                    "account_limit": 10,
                    "group_limit": 5,
                    "window_seconds": 60,
                },
            )
            assert put2.status_code == 200

            r_get_u = await client.get(
                f"/api/playbooks/{pb_unk_id}",
                headers={"Authorization": f"Bearer {token}"},
            )
            cap_u_off = r_get_u.json()["data"]["capacity_check"]
            assert cap_u_off["rate_limit_enabled"] is False
            assert cap_u_off["is_sufficient"] is True
            assert cap_u_off["warning"] is None

            # 4) DB 热改为三层全 0（enabled=True, 0/0/0）：未知人数剧本同样 is_sufficient=True（D05）
            put3 = await client.put(
                "/api/system-settings/rate-limit",
                headers={"Authorization": f"Bearer {token}"},
                json={
                    "enabled": True,
                    "global_limit": 0,
                    "account_limit": 0,
                    "group_limit": 0,
                    "window_seconds": 60,
                },
            )
            assert put3.status_code == 200
            r_get_u0 = await client.get(
                f"/api/playbooks/{pb_unk_id}",
                headers={"Authorization": f"Bearer {token}"},
            )
            assert r_get_u0.json()["data"]["capacity_check"]["is_sufficient"] is True

        # 5) PlaybookExecutor.trigger_run 与 _execute_run TX 1 复核正反双向严格验证 DB 热配置（非 .env 碰巧一致）
        pe = PlaybookExecutor()

        class _DummyLock:
            async def __aenter__(self):
                return asyncio.Event()

            async def __aexit__(self, *a):
                return False

        async def _fake_acquire_lock2(*a, **kw):
            return "fake-lock-tok-2"

        async def _fake_release_lock2(*a, **kw):
            return True

        async def _fake_renew_lock2(*a, **kw):
            return True

        monkeypatch.setattr(pe_module, "three_level_serial_guard", lambda *a, **kw: _DummyLock())
        monkeypatch.setattr(pe_module.task_executor, "acquire_account_lock_with_wait", _fake_acquire_lock2)
        monkeypatch.setattr(pe_module.task_executor, "release_account_lock", _fake_release_lock2)
        monkeypatch.setattr(pe_module.task_executor, "renew_account_lock", _fake_renew_lock2)

        # 5a) 反向证死：将 .env 设宽为 GROUP_RATE_LIMIT=50，而 DB 收紧为 group_limit=5 ->
        #     同一动态池剧本（4人×2步=8条）在 trigger_run 与 TX 1 均按 DB=5 拦截（若漏读 DB 走 .env=50 则不会拦！）
        loose_env = SimpleNamespace(
            GLOBAL_RATE_LIMIT=50,
            ACCOUNT_RATE_LIMIT=50,
            GROUP_RATE_LIMIT=50,
            RATE_WINDOW_SECONDS=60,
        )
        monkeypatch.setattr(ss_module, "get_settings", lambda: loose_env)
        monkeypatch.setattr(pb_service_module, "get_settings", lambda: loose_env)

        async with sf() as db:
            await SystemSettingService.update_rate_limit_settings(
                db,
                RateLimitSettingsUpdate(
                    enabled=True, global_limit=30, account_limit=10, group_limit=5, window_seconds=60
                ),
            )
            await db.commit()
        SystemSettingService.invalidate_rate_limit_cache()

        with pytest.raises(PlaybookCapacityBlockedError) as exc_blk:
            await pe.trigger_run(
                playbook_id=pb_unk_id,
                owner_user_id=user.id,
                db_factory=sf,
                wait_completion=False,
                enforce_rate_limit_check=True,
                ignore_rate_limit_check=False,
            )
        assert "系统设置" in str(exc_blk.value)

        # 同一动态池剧本（非忽略、强制预检）建 PENDING run，在 .env=50 / DB=5 下经 TX 1 动态池复核被拦截标 FAILED
        async with sf() as db:
            pb_u_obj = await db.get(Playbook, pb_unk_id)
            assert pb_u_obj is not None
            snap_dyn = {
                "playbook_id": pb_u_obj.id,
                "group_id": pb_u_obj.group_id,
                "roles": json.loads(pb_u_obj.roles_json),
                "steps": json.loads(pb_u_obj.steps_json),
                "on_failure_steps": [],
                "vars": {},
                "exclusive_lock": False,
                "enforce_rate_limit_check": True,
                "ignore_rate_limit_check": False,
            }
            run1 = PlaybookRun(
                playbook_id=pb_u_obj.id,
                owner_user_id=user.id,
                snapshot_json=json.dumps(snap_dyn, ensure_ascii=False),
                resolved_roles_json="{}",
                context_vars_json="{}",
                status=PlaybookRunStatus.PENDING,
                execution_token="tx1-tok-1",
            )
            db.add(run1)
            await db.commit()
            run1_id = run1.id

        await pe._execute_run(run1_id, "tx1-tok-1", sf, asyncio.Event())
        async with sf() as db:
            r1 = await db.get(PlaybookRun, run1_id)
            assert r1 is not None
            assert r1.status == PlaybookRunStatus.FAILED
            assert "执行期实查限流容量不足" in (r1.error_message or "")

        # 5b) 正向证死：将 .env 设严为 GROUP_RATE_LIMIT=5，而 DB 热改为 group_limit=0（其余层充足 30/10）->
        #     同一动态池剧本（非忽略 ignore=False、强制预检 enforce=True）顺利通过 trigger_run 与 TX 1 动态池复核并完成 8 条发信！
        strict_env = SimpleNamespace(
            GLOBAL_RATE_LIMIT=30,
            ACCOUNT_RATE_LIMIT=10,
            GROUP_RATE_LIMIT=5,
            RATE_WINDOW_SECONDS=60,
        )
        monkeypatch.setattr(ss_module, "get_settings", lambda: strict_env)
        monkeypatch.setattr(pb_service_module, "get_settings", lambda: strict_env)

        async with sf() as db:
            await SystemSettingService.update_rate_limit_settings(
                db,
                RateLimitSettingsUpdate(
                    enabled=True, global_limit=30, account_limit=10, group_limit=0, window_seconds=60
                ),
            )
            await db.commit()
        SystemSettingService.invalidate_rate_limit_cache()

        dyn_sent: list[str] = []
        dyn_rl_args: list[tuple[int, int, int, int]] = []
        tracker_pb = _TrackingSessionFactory(sf)
        dyn_send_sessions: list[int] = []

        class _AllowRedis:
            async def eval(self, script, numkeys, *args):
                dyn_rl_args.append((int(args[3]), int(args[4]), int(args[5]), int(args[6])))
                return 0

        async def _allow_send(account, group, content, **kwargs):
            dyn_send_sessions.append(tracker_pb.active_sessions)
            dyn_sent.append(content)
            return SendResult(success=True, message_id=len(dyn_sent))

        monkeypatch.setattr(rl_module, "redis", _AllowRedis())
        monkeypatch.setattr(pe_module, "rate_limiter", RateLimiter())
        monkeypatch.setattr(pe_module.message_engine, "send", _allow_send)

        # 将 pb_unk 置为非独占锁后直接经 trigger_run(wait_completion=True) 走完 启动预检 + TX 1 动态池复核(:927-939) + 8条发信全链路
        async with sf() as db:
            pb_u_obj2 = await db.get(Playbook, pb_unk_id)
            assert pb_u_obj2 is not None
            pb_u_obj2.exclusive_lock = False
            await db.commit()

        run_dyn_pass = await pe.trigger_run(
            playbook_id=pb_unk_id,
            owner_user_id=user.id,
            db_factory=tracker_pb,
            wait_completion=True,
            enforce_rate_limit_check=True,
            ignore_rate_limit_check=False,
        )
        assert run_dyn_pass is not None
        assert run_dyn_pass.status == PlaybookRunStatus.COMPLETED
        assert len(dyn_sent) == 8  # 4人×2步全部发信成功
        assert all(a == (30, 10, 0, 60) for a in dyn_rl_args)
        assert all(s == 0 for s in dyn_send_sessions)

        # 5c) 总开关关闭（enabled=False）与三层全 0（0/0/0）时，含未知人数动态角色剧本允许启动并完成（D05）
        for cfg_allow in (
            RateLimitSettingsUpdate(
                enabled=False, global_limit=5, account_limit=5, group_limit=5, window_seconds=60
            ),
            RateLimitSettingsUpdate(
                enabled=True, global_limit=0, account_limit=0, group_limit=0, window_seconds=60
            ),
        ):
            async with sf() as db:
                await SystemSettingService.update_rate_limit_settings(db, cfg_allow)
                await db.commit()
            SystemSettingService.invalidate_rate_limit_cache()

            run_allowed = await pe.trigger_run(
                playbook_id=pb_unk_id,
                owner_user_id=user.id,
                db_factory=sf,
                wait_completion=True,
                enforce_rate_limit_check=True,
                ignore_rate_limit_check=False,
            )
            assert run_allowed is not None
            assert run_allowed.status == PlaybookRunStatus.COMPLETED

        # 5d) 保留 ignore_rate_limit_check=True 仅跳过启动/TX1 预检，运行期仍严格受真实 RateLimiter 保护
        async with sf() as db:
            await SystemSettingService.update_rate_limit_settings(
                db,
                RateLimitSettingsUpdate(
                    enabled=True, global_limit=30, account_limit=1, group_limit=0, window_seconds=60
                ),
            )
            await db.commit()
        SystemSettingService.invalidate_rate_limit_cache()

        async with sf() as db:
            pb_k_obj = await db.get(Playbook, pb_known_id)
            assert pb_k_obj is not None
            snap_ign = {
                "playbook_id": pb_k_obj.id,
                "group_id": pb_k_obj.group_id,
                "roles": {
                    "members": {
                        "selector": {
                            "mode": "explicit",
                            "account_ids": [accs[0].id],
                            "only_active": True,
                        },
                        "min_count": 1,
                    }
                },
                "steps": [
                    {
                        "id": "step_force",
                        "type": "send_command",
                        "target_role": "members",
                        "execution_mode": "single",
                        "command": ".强放测试",
                    }
                ],
                "on_failure_steps": [],
                "vars": {},
                "exclusive_lock": False,
                "enforce_rate_limit_check": True,
                "ignore_rate_limit_check": True,
            }
            run_ign = PlaybookRun(
                playbook_id=pb_k_obj.id,
                owner_user_id=user.id,
                snapshot_json=json.dumps(snap_ign, ensure_ascii=False),
                resolved_roles_json="{}",
                context_vars_json="{}",
                status=PlaybookRunStatus.PENDING,
                execution_token="ign-tok-1",
            )
            db.add(run_ign)
            await db.commit()
            run_ign_id = run_ign.id

        seen_rl_args: list[tuple[int, int, int, int]] = []

        class _BlockAccountRedis:
            async def eval(self, script, numkeys, *args):
                seen_rl_args.append((int(args[3]), int(args[4]), int(args[5]), int(args[6])))
                return 2  # account rate limit

        monkeypatch.setattr(rl_module, "redis", _BlockAccountRedis())
        monkeypatch.setattr(pe_module, "rate_limiter", RateLimiter())

        send_called = []

        async def _should_not_send(*a, **kw):
            send_called.append(True)
            return SendResult(success=True, message_id=1)

        monkeypatch.setattr(pe_module.message_engine, "send", _should_not_send)

        await pe._execute_run(run_ign_id, "ign-tok-1", sf, asyncio.Event())
        assert seen_rl_args == [(30, 1, 0, 60)]
        assert send_called == []
        async with sf() as db:
            r_ign = await db.get(PlaybookRun, run_ign_id)
            assert r_ign is not None
            assert r_ign.status == PlaybookRunStatus.FAILED
            assert "触发限流" in (r_ign.error_message or "")
    finally:
        await engine.dispose()
        SystemSettingService.invalidate_rate_limit_cache()


@pytest.mark.asyncio
async def test_ac04_default_account_rate_limit_is_15_and_env_db_override_precedence(monkeypatch):
    """AC04：核验默认 ACCOUNT_RATE_LIMIT / SAFE_RATE_LIMIT_ACCOUNT 为 15，且 DB 覆盖优先于默认。"""
    from app.core.config import Settings
    from app.services.system_setting_service import (
        SAFE_RATE_LIMIT_ACCOUNT,
        normalize_rate_limit_from_env,
    )

    assert SAFE_RATE_LIMIT_ACCOUNT == 15
    assert Settings.model_fields["ACCOUNT_RATE_LIMIT"].default == 15

    clean_env = SimpleNamespace(
        GLOBAL_RATE_LIMIT=30,
        ACCOUNT_RATE_LIMIT=15,
        GROUP_RATE_LIMIT=5,
        RATE_WINDOW_SECONDS=60,
    )
    monkeypatch.setattr(ss_module, "get_settings", lambda: clean_env)
    assert normalize_rate_limit_from_env(clean_env).account_limit == 15

    SystemSettingService.invalidate_rate_limit_cache()
    engine, sf = await _create_test_db()
    try:
        async with sf() as db:
            empty_out = await SystemSettingService.get_rate_limit_settings(db)
            assert empty_out.account_limit == 15
            assert empty_out.env_defaults.account_limit == 15

            await SystemSettingService.update_rate_limit_settings(
                db,
                RateLimitSettingsUpdate(
                    enabled=True,
                    global_limit=40,
                    account_limit=10,
                    group_limit=40,
                    window_seconds=60,
                ),
            )
            await db.commit()

        async with sf() as db:
            saved_out = await SystemSettingService.get_rate_limit_settings(db)
            assert saved_out.account_limit == 10
            assert saved_out.env_defaults.account_limit == 15
    finally:
        await engine.dispose()
        SystemSettingService.invalidate_rate_limit_cache()
