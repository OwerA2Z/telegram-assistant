import asyncio
from datetime import datetime, timezone
from types import SimpleNamespace

import httpx
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from telethon.errors import FloodWaitError
from telethon.tl.types import Channel, Chat

from app.core.security import create_access_token, get_current_admin_user
from app.db.base import Base, register_models
from app.db.session import get_db, get_db_session_factory
from app.main import app
from app.models.account import Account, AccountStatus, AccountType
from app.models.admin_user import AdminUser
from app.models.group import Group
from app.services.group_service import GroupService
from app.services.session_store import encrypt_session
from app.services.telethon_client import telethon_manager


async def _make_db():
    register_models()
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    return engine, async_sessionmaker(engine, expire_on_commit=False)


class _TrackingSessionFactory:
    """跟踪活跃 DB Session 数量及总开启次数，用于 CR-01 真实依赖链零跨 I/O 会话断言。"""

    def __init__(self, inner):
        self._inner = inner
        self.active_sessions = 0
        self.total_opened = 0

    def __call__(self):
        factory = self

        class _Ctx:
            async def __aenter__(self):
                factory.active_sessions += 1
                factory.total_opened += 1
                self._cm = factory._inner()
                return await self._cm.__aenter__()

            async def __aexit__(self, exc_type, exc, tb):
                try:
                    return await self._cm.__aexit__(exc_type, exc, tb)
                finally:
                    factory.active_sessions -= 1

        return _Ctx()


async def _seed_user_and_account(
    sf,
    *,
    username: str = "admin1",
    is_active_user: bool = True,
    account_active: bool = True,
    with_session: bool = True,
):
    async with sf() as db:
        user = AdminUser(
            username=username,
            password_hash="not-a-real-hash",
            is_active=is_active_user,
        )
        db.add(user)
        await db.flush()
        acc = Account(
            owner_user_id=user.id,
            phone=f"+861380000{user.id:04d}",
            name=f"测试号-{username}",
            account_type=AccountType.USER,
            status=AccountStatus.ACTIVE if with_session else AccountStatus.LOGGED_OUT,
            session_data=encrypt_session("fake-telethon-session") if with_session else None,
            is_active=account_active,
        )
        db.add(acc)
        await db.commit()
        return user, acc


def _make_fake_dialog(
    *,
    entity,
    name: str,
    is_group: bool = True,
    is_channel: bool = False,
):
    return SimpleNamespace(
        entity=entity,
        name=name,
        title=name,
        is_group=is_group,
        is_channel=is_channel,
    )


def _make_supergroup_entity(cid: int, title: str, username: str | None = None, forum: bool = False):
    return Channel(
        id=cid,
        title=title,
        photo=None,
        date=datetime.now(timezone.utc),
        megagroup=True,
        broadcast=False,
        forum=forum,
        username=username,
    )


def _make_channel_entity(cid: int, title: str, username: str | None = None, creator: bool = False):
    return Channel(
        id=cid,
        title=title,
        photo=None,
        date=datetime.now(timezone.utc),
        megagroup=False,
        broadcast=True,
        creator=creator,
        username=username,
    )


def _make_basic_group_entity(cid: int, title: str):
    return Chat(
        id=cid,
        title=title,
        photo=None,
        participants_count=10,
        date=datetime.now(timezone.utc),
        version=1,
    )


@pytest.mark.asyncio
async def test_cr01_telegram_dialogs_zero_db_sessions_during_all_io_stages(monkeypatch):
    """AC03 / CR-01：走真实 FastAPI 路由依赖链（真实 JWT + TrackingSessionFactory），全阶段活跃 DB Session 恒为 0。"""
    engine, raw_sf = await _make_db()
    tracker = _TrackingSessionFactory(raw_sf)
    try:
        user, acc = await _seed_user_and_account(raw_sf, username="owner_a")
        async with raw_sf() as db:
            existing_grp = Group(
                owner_user_id=user.id,
                name="本地别名-仙界群",
                chat_id=-1001234567890,
                username="xianjie_old",
                invite_link="https://t.me/c/1234567890/99",
                is_active=True,
            )
            db.add(existing_grp)
            await db.commit()
            existing_grp_id = existing_grp.id

        observed_sessions: list[tuple[str, int]] = []
        disconnected = False

        class _FakeClient:
            async def connect(self):
                observed_sessions.append(("connect", tracker.active_sessions))
                await asyncio.sleep(0.01)

            async def is_user_authorized(self):
                observed_sessions.append(("is_user_authorized", tracker.active_sessions))
                return True

            async def get_dialogs(self, limit=None):
                observed_sessions.append(("get_dialogs", tracker.active_sessions))
                await asyncio.sleep(0.01)
                return [
                    # 私聊应被过滤掉
                    _make_fake_dialog(
                        entity=SimpleNamespace(id=999),
                        name="路人私聊",
                        is_group=False,
                        is_channel=False,
                    ),
                    _make_fake_dialog(
                        entity=_make_supergroup_entity(1234567890, "仙界修行群", "xianjie", forum=True),
                        name="仙界修行群",
                        is_group=True,
                        is_channel=True,
                    ),
                    _make_fake_dialog(
                        entity=_make_basic_group_entity(555666, "普通宗门小群"),
                        name="普通宗门小群",
                        is_group=True,
                        is_channel=False,
                    ),
                    _make_fake_dialog(
                        entity=_make_channel_entity(222333444, "只读公告频道", "notice_ch", creator=False),
                        name="只读公告频道",
                        is_group=False,
                        is_channel=True,
                    ),
                ]

            async def disconnect(self):
                nonlocal disconnected
                observed_sessions.append(("disconnect", tracker.active_sessions))
                disconnected = True

        async def _fake_resolve():
            return 12345, "fake_hash"

        monkeypatch.setattr(telethon_manager, "_resolve_api_credentials", _fake_resolve)
        monkeypatch.setattr(telethon_manager, "_create_client", lambda *a, **kw: _FakeClient())

        app.dependency_overrides[get_db_session_factory] = lambda: tracker
        try:
            token = create_access_token({"uid": user.id, "sub": user.username})
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                resp = await client.post(
                    "/api/groups/telegram-dialogs",
                    json={"account_id": acc.id, "limit": 200},
                    headers={"Authorization": f"Bearer {token}"},
                )
        finally:
            app.dependency_overrides.clear()

        assert resp.status_code == 200
        body = resp.json()
        assert body["success"] is True
        data = body["data"]
        assert data["account_id"] == acc.id
        assert data["total"] == 3
        assert data["truncated"] is False

        by_cid = {item["chat_id"]: item for item in data["items"]}
        assert -1001234567890 in by_cid
        assert by_cid[-1001234567890]["already_imported"] is True
        assert by_cid[-1001234567890]["existing_group_id"] == existing_grp_id
        assert by_cid[-1001234567890]["existing_group_name"] == "本地别名-仙界群"
        assert by_cid[-1001234567890]["is_forum"] is True
        assert by_cid[-1001234567890]["chat_type"] == "supergroup"

        assert -555666 in by_cid
        assert by_cid[-555666]["already_imported"] is False
        assert by_cid[-555666]["chat_type"] == "group"

        assert -1000222333444 in by_cid
        assert by_cid[-1000222333444]["chat_type"] == "channel"
        assert by_cid[-1000222333444]["can_send_hint"] is False

        assert disconnected is True
        assert [stage for stage, _ in observed_sessions] == [
            "connect",
            "is_user_authorized",
            "get_dialogs",
            "disconnect",
        ]
        # 核心断言：鉴权与业务会话均已在联网前关闭，全 I/O 阶段活跃 DB Session 恒为 0
        assert all(cnt == 0 for _, cnt in observed_sessions), observed_sessions
        assert tracker.total_opened == 1
        assert tracker.active_sessions == 0
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr01_telegram_dialogs_auth_isolation_and_inactive_zero_network(monkeypatch):
    """AC03：未登录/停用管理员返回 401，跨归属或停用/未登录账号零网络调用。"""
    engine, raw_sf = await _make_db()
    tracker = _TrackingSessionFactory(raw_sf)
    try:
        user_a, acc_a = await _seed_user_and_account(raw_sf, username="owner_a")
        user_b, acc_b_inactive = await _seed_user_and_account(
            raw_sf, username="owner_b", account_active=False
        )
        user_c, acc_c_no_sess = await _seed_user_and_account(
            raw_sf, username="owner_c", with_session=False
        )
        user_disabled, _ = await _seed_user_and_account(
            raw_sf, username="disabled_u", is_active_user=False
        )

        network_called = False

        async def _should_not_call(*args, **kwargs):
            nonlocal network_called
            network_called = True
            return {"items": [], "truncated": False}

        monkeypatch.setattr(telethon_manager, "list_dialogs", _should_not_call)
        app.dependency_overrides[get_db_session_factory] = lambda: tracker
        try:
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                # 1. 无 Token -> 401
                r0 = await client.post(
                    "/api/groups/telegram-dialogs",
                    json={"account_id": acc_a.id},
                )
                assert r0.status_code == 401

                # 2. 停用管理员 -> 401
                tok_disabled = create_access_token({"uid": user_disabled.id, "sub": user_disabled.username})
                r1 = await client.post(
                    "/api/groups/telegram-dialogs",
                    json={"account_id": acc_a.id},
                    headers={"Authorization": f"Bearer {tok_disabled}"},
                )
                assert r1.status_code == 401

                # 3. 越权访问他人账号 -> 业务拒绝且零网络调用
                tok_b = create_access_token({"uid": user_b.id, "sub": user_b.username})
                r2 = await client.post(
                    "/api/groups/telegram-dialogs",
                    json={"account_id": acc_a.id},
                    headers={"Authorization": f"Bearer {tok_b}"},
                )
                assert r2.status_code == 200 and r2.json()["success"] is False

                # 4. 停用账号 -> 业务拒绝且零网络调用
                r3 = await client.post(
                    "/api/groups/telegram-dialogs",
                    json={"account_id": acc_b_inactive.id},
                    headers={"Authorization": f"Bearer {tok_b}"},
                )
                assert r3.status_code == 200 and r3.json()["success"] is False
                assert "停用" in r3.json()["message"]

                # 5. 无会话账号 -> 业务拒绝且零网络调用
                tok_c = create_access_token({"uid": user_c.id, "sub": user_c.username})
                r4 = await client.post(
                    "/api/groups/telegram-dialogs",
                    json={"account_id": acc_c_no_sess.id},
                    headers={"Authorization": f"Bearer {tok_c}"},
                )
                assert r4.status_code == 200 and r4.json()["success"] is False
                assert "登录" in r4.json()["message"]
        finally:
            app.dependency_overrides.clear()

        assert network_called is False
        assert tracker.active_sessions == 0
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_telegram_dialogs_connect_timeout_floodwait_and_finally_disconnect(monkeypatch):
    """AC03：覆盖 connect 超时、get_dialogs 超时、FloodWaitError 中文透传与未授权，所有异常路径 finally 必断连。"""
    async def _fake_resolve():
        return 12345, "fake_hash"

    monkeypatch.setattr(telethon_manager, "_resolve_api_credentials", _fake_resolve)
    enc_sess = encrypt_session("valid-session")

    # 1. connect 阶段超时
    disc_connect = False

    class _SlowConnectClient:
        async def connect(self):
            await asyncio.sleep(5.0)

        async def disconnect(self):
            nonlocal disc_connect
            disc_connect = True

    monkeypatch.setattr(telethon_manager, "_create_client", lambda *a, **kw: _SlowConnectClient())
    with pytest.raises(Exception) as exc1:
        await telethon_manager.list_dialogs(enc_sess, timeout_seconds=0.05)
    assert "超时" in str(exc1.value)
    assert disc_connect is True

    # 2. get_dialogs 阶段 FloodWaitError
    disc_flood = False

    class _FloodClient:
        async def connect(self):
            return None

        async def is_user_authorized(self):
            return True

        async def get_dialogs(self, limit=None):
            err = FloodWaitError(request=None, capture=42)
            err.seconds = 42
            raise err

        async def disconnect(self):
            nonlocal disc_flood
            disc_flood = True

    monkeypatch.setattr(telethon_manager, "_create_client", lambda *a, **kw: _FloodClient())
    with pytest.raises(Exception) as exc2:
        await telethon_manager.list_dialogs(enc_sess, timeout_seconds=5.0)
    assert "42" in str(exc2.value) and "限流" in str(exc2.value)
    assert disc_flood is True

    # 3. 会话未授权
    disc_unauth = False

    class _UnauthClient:
        async def connect(self):
            return None

        async def is_user_authorized(self):
            return False

        async def disconnect(self):
            nonlocal disc_unauth
            disc_unauth = True

    monkeypatch.setattr(telethon_manager, "_create_client", lambda *a, **kw: _UnauthClient())
    with pytest.raises(Exception) as exc3:
        await telethon_manager.list_dialogs(enc_sess, timeout_seconds=5.0)
    assert "失效" in str(exc3.value) or "未登录" in str(exc3.value)
    assert disc_unauth is True

    # 4. 超过 limit 返回 truncated=True
    disc_trunc = False

    class _TruncClient:
        async def connect(self):
            return None

        async def is_user_authorized(self):
            return True

        async def get_dialogs(self, limit=None):
            assert limit == 3  # limit + 1
            return [
                _make_fake_dialog(entity=_make_basic_group_entity(1, "群1"), name="群1"),
                _make_fake_dialog(entity=_make_basic_group_entity(2, "群2"), name="群2"),
                _make_fake_dialog(entity=_make_basic_group_entity(3, "群3"), name="群3"),
            ]

        async def disconnect(self):
            nonlocal disc_trunc
            disc_trunc = True

    monkeypatch.setattr(telethon_manager, "_create_client", lambda *a, **kw: _TruncClient())
    res = await telethon_manager.list_dialogs(enc_sess, limit=2, timeout_seconds=5.0)
    assert res["truncated"] is True
    assert len(res["items"]) == 2
    assert disc_trunc is True


@pytest.mark.asyncio
async def test_cr02_batch_import_concurrent_idempotent_and_cross_owner_isolated(monkeypatch):
    """AC04 / CR-02：同 owner 双并发批量导入同 chat_id 仅建 1 条且不覆写别名/主题；不同 owner 互不去重。"""
    engine, sf = await _make_db()
    try:
        user_a, _ = await _seed_user_and_account(sf, username="owner_a")
        user_b, _ = await _seed_user_and_account(sf, username="owner_b")

        async with sf() as db:
            # 预先存在一条自定义别名与论坛主题链接的群
            db.add(
                Group(
                    owner_user_id=user_a.id,
                    name="自定义宗门别名",
                    chat_id=-1008888,
                    username="custom_sect",
                    invite_link="https://t.me/c/8888/42",
                )
            )
            await db.commit()

        # 给 batch_import_skip_existing 注入短暂让渡，故意放大无锁时的并发窗口以验证 owner_write_guard 有效
        orig_batch_import = GroupService.batch_import_skip_existing

        async def _slow_batch_import(db, owner_user_id, items):
            await asyncio.sleep(0.03)
            return await orig_batch_import(db, owner_user_id, items)

        monkeypatch.setattr(GroupService, "batch_import_skip_existing", _slow_batch_import)

        async def _override_get_db():
            async with sf() as session:
                try:
                    yield session
                    await session.commit()
                except Exception:
                    await session.rollback()
                    raise

        app.dependency_overrides[get_db] = _override_get_db
        try:
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                # 1. 同 owner 双并发导入同一个新 chat_id + 一个已存在 chat_id
                app.dependency_overrides[get_current_admin_user] = lambda: user_a
                payload = {
                    "items": [
                        {"chat_id": -1009999, "name": "并发新群", "username": "new_grp"},
                        {"chat_id": -1008888, "name": "试图覆盖原别名", "username": "other"},
                        {"chat_id": -1009999, "name": "同批重复项"},
                    ]
                }
                r1, r2 = await asyncio.gather(
                    client.post("/api/groups/batch-import", json=payload),
                    client.post("/api/groups/batch-import", json=payload),
                )
                assert r1.status_code == 200 and r2.status_code == 200
                d1, d2 = r1.json()["data"], r2.json()["data"]
                # 双并发合计仅新增 1 条
                assert d1["created_count"] + d2["created_count"] == 1
                assert sorted([d1["created_count"], d2["created_count"]]) == [0, 1]

                # 2. 不同 owner_b 导入相同 chat_id -> 不受 owner_a 去重影响
                app.dependency_overrides[get_current_admin_user] = lambda: user_b
                rb = await client.post(
                    "/api/groups/batch-import",
                    json={"items": [{"chat_id": -1009999, "name": "B用户自己的群"}]},
                )
                assert rb.status_code == 200
                assert rb.json()["data"]["created_count"] == 1
                assert rb.json()["data"]["skipped_count"] == 0

                # 3. 非法 StrictInt（bool / str）返回 422
                r_bad = await client.post(
                    "/api/groups/batch-import",
                    json={"items": [{"chat_id": True, "name": "非法ID"}]},
                )
                assert r_bad.status_code == 422
        finally:
            app.dependency_overrides.clear()

        # 验证数据库真实落盘：owner_a 仅 2 条且原别名与论坛链接完好无损；owner_b 独立拥有 1 条
        async with sf() as db:
            a_groups = (
                await db.execute(
                    select(Group).where(Group.owner_user_id == user_a.id).order_by(Group.id.asc())
                )
            ).scalars().all()
            assert len(a_groups) == 2
            old_g = next(g for g in a_groups if g.chat_id == -1008888)
            assert old_g.name == "自定义宗门别名"
            assert old_g.invite_link == "https://t.me/c/8888/42"
            new_g = next(g for g in a_groups if g.chat_id == -1009999)
            assert new_g.name == "并发新群"

            b_groups = (
                await db.execute(select(Group).where(Group.owner_user_id == user_b.id))
            ).scalars().all()
            assert len(b_groups) == 1
            assert b_groups[0].chat_id == -1009999
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_list_groups_keyword_search_and_205_pagination():
    """AC05：验证 GET /api/groups 的 q 关键词检索、is_active 筛选及 >200 条跨页全量加载。"""
    engine, sf = await _make_db()
    try:
        user, _ = await _seed_user_and_account(sf, username="owner_many")
        async with sf() as db:
            for i in range(1, 206):
                db.add(
                    Group(
                        owner_user_id=user.id,
                        name=f"测试修行群-{i:03d}",
                        chat_id=-1002000000 - i,
                        username=f"xiuxian_grp_{i:03d}",
                        is_active=(i != 205),
                    )
                )
            await db.commit()

        async with sf() as db:
            # 跨页读取全部 205 条
            p1 = await GroupService.get_all(db, user.id, skip=0, limit=200)
            p2 = await GroupService.get_all(db, user.id, skip=200, limit=200)
            total = await GroupService.count(db, user.id)
            assert total == 205
            assert len(p1) == 200 and len(p2) == 5
            assert len({g.id for g in [*p1, *p2]}) == 205

            # 按名称、@用户名、chat_id 搜索第 205 条
            by_name = await GroupService.get_all(db, user.id, q="群-205")
            assert len(by_name) == 1 and by_name[0].name == "测试修行群-205"

            by_at_user = await GroupService.get_all(db, user.id, q="@xiuxian_grp_205")
            assert len(by_at_user) == 1 and by_at_user[0].name == "测试修行群-205"

            by_cid = await GroupService.get_all(db, user.id, q="1002000205")
            assert len(by_cid) == 1 and by_cid[0].name == "测试修行群-205"

            # 按 is_active 过滤
            active_cnt = await GroupService.count(db, user.id, is_active=True)
            inactive_cnt = await GroupService.count(db, user.id, is_active=False)
            assert active_cnt == 204 and inactive_cnt == 1
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_telegram_dialogs_get_dialogs_timeout_disconnects(monkeypatch):
    """AC03：get_dialogs 阶段超时触发统一中文超时错误且 finally 必断连。"""
    async def _fake_resolve():
        return 12345, "fake_hash"

    monkeypatch.setattr(telethon_manager, "_resolve_api_credentials", _fake_resolve)
    enc_sess = encrypt_session("valid-session")
    disconnected = False

    class _SlowDialogsClient:
        async def connect(self):
            return None

        async def is_user_authorized(self):
            return True

        async def get_dialogs(self, limit=None):
            await asyncio.sleep(5.0)
            return []

        async def disconnect(self):
            nonlocal disconnected
            disconnected = True

    monkeypatch.setattr(telethon_manager, "_create_client", lambda *a, **kw: _SlowDialogsClient())
    with pytest.raises(Exception) as exc:
        await telethon_manager.list_dialogs(enc_sess, timeout_seconds=0.05)
    assert "超时" in str(exc.value)
    assert disconnected is True


@pytest.mark.asyncio
async def test_telegram_dialogs_cross_owner_existing_group_isolated(monkeypatch):
    """AC03：用户 B 拉取同一 Telegram 群时，不会误命中用户 A 已导入群的 existing_group_id。"""
    engine, raw_sf = await _make_db()
    tracker = _TrackingSessionFactory(raw_sf)
    try:
        user_a, _ = await _seed_user_and_account(raw_sf, username="iso_a")
        user_b, acc_b = await _seed_user_and_account(raw_sf, username="iso_b")
        async with raw_sf() as db:
            db.add(Group(owner_user_id=user_a.id, name="A的私密群名", chat_id=-100111222333, is_active=True))
            await db.commit()

        class _SingleGroupClient:
            async def connect(self):
                return None

            async def is_user_authorized(self):
                return True

            async def get_dialogs(self, limit=None):
                return [
                    _make_fake_dialog(
                        entity=_make_supergroup_entity(111222333, "原始群名"),
                        name="原始群名",
                        is_group=True,
                        is_channel=True,
                    )
                ]

            async def disconnect(self):
                return None

        async def _fake_resolve():
            return 12345, "fake_hash"

        monkeypatch.setattr(telethon_manager, "_resolve_api_credentials", _fake_resolve)
        monkeypatch.setattr(telethon_manager, "_create_client", lambda *a, **kw: _SingleGroupClient())
        app.dependency_overrides[get_db_session_factory] = lambda: tracker
        try:
            tok_b = create_access_token({"uid": user_b.id, "sub": user_b.username})
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                resp = await client.post(
                    "/api/groups/telegram-dialogs",
                    json={"account_id": acc_b.id},
                    headers={"Authorization": f"Bearer {tok_b}"},
                )
        finally:
            app.dependency_overrides.clear()

        assert resp.status_code == 200
        item = resp.json()["data"]["items"][0]
        assert item["already_imported"] is False
        assert item["existing_group_id"] is None
        assert item["existing_group_name"] is None
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_batch_import_validation_empty_and_over_limit():
    """AC04：空 items、超 200 条上限与空群名均被 422 拒绝。"""
    engine, sf = await _make_db()
    try:
        user, _ = await _seed_user_and_account(sf, username="val_u")

        async def _override_db():
            async with sf() as s:
                yield s

        app.dependency_overrides[get_db] = _override_db
        app.dependency_overrides[get_current_admin_user] = lambda: user
        try:
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                r1 = await client.post("/api/groups/batch-import", json={"items": []})
                assert r1.status_code == 422

                r2 = await client.post(
                    "/api/groups/batch-import",
                    json={"items": [{"chat_id": -1000 - i, "name": f"g{i}"} for i in range(201)]},
                )
                assert r2.status_code == 422

                r3 = await client.post(
                    "/api/groups/batch-import",
                    json={"items": [{"chat_id": -1001, "name": "   "}]},
                )
                assert r3.status_code == 422
        finally:
            app.dependency_overrides.clear()
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_batch_import_skips_inactive_existing_without_mutating():
    """AC04：批量导入命中已存在但已停用的群时直接跳过，不改名、不擅自重新启用。"""
    engine, sf = await _make_db()
    try:
        user, _ = await _seed_user_and_account(sf, username="skip_inact")
        async with sf() as db:
            g = Group(
                owner_user_id=user.id,
                name="旧停用群名",
                chat_id=-1007654321,
                is_active=False,
            )
            db.add(g)
            await db.commit()
            gid = g.id

        async with sf() as db:
            created, skipped = await GroupService.batch_import_skip_existing(
                db,
                user.id,
                [{"chat_id": -1007654321, "name": "新名不应覆盖", "username": "newu"}],
            )
            await db.commit()
            assert len(created) == 0
            assert len(skipped) == 1

        async with sf() as db:
            g_after = await db.get(Group, gid)
            assert g_after is not None
            assert g_after.name == "旧停用群名"
            assert g_after.is_active is False
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_list_groups_http_api_q_and_is_active():
    """AC05：真实 GET /api/groups HTTP 接口支持 q 与 is_active 组合过滤及 limit=200。"""
    engine, sf = await _make_db()
    try:
        user, _ = await _seed_user_and_account(sf, username="http_list_u")
        async with sf() as db:
            db.add_all([
                Group(owner_user_id=user.id, name="灵界宗门群", chat_id=-1009001, username="lingjie", is_active=True),
                Group(owner_user_id=user.id, name="灵界已停用群", chat_id=-1009002, username="lingjie_old", is_active=False),
                Group(owner_user_id=user.id, name="凡人日常群", chat_id=-1009003, username="fanren", is_active=True),
            ])
            await db.commit()

        async def _override_db():
            async with sf() as s:
                yield s

        app.dependency_overrides[get_db] = _override_db
        app.dependency_overrides[get_current_admin_user] = lambda: user
        try:
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                r_all = await client.get("/api/groups?q=灵界")
                assert r_all.status_code == 200
                assert r_all.json()["data"]["total"] == 2

                r_act = await client.get("/api/groups?q=灵界&is_active=true")
                assert r_act.status_code == 200
                assert r_act.json()["data"]["total"] == 1
                assert r_act.json()["data"]["items"][0]["name"] == "灵界宗门群"
        finally:
            app.dependency_overrides.clear()
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_telegram_dialogs_missing_api_credentials_friendly_error(monkeypatch):
    """AC03：未配置 Telegram API ID/Hash 时返回友好中文错误提示。"""
    async def _missing_creds():
        return 0, ""

    monkeypatch.setattr(telethon_manager, "_resolve_api_credentials", _missing_creds)
    enc_sess = encrypt_session("valid-session")
    with pytest.raises(Exception) as exc:
        await telethon_manager.list_dialogs(enc_sess)
    assert "API" in str(exc.value)
