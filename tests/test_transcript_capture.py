"""群内副本实录只读采集（增量采集与历史回溯）全套离线单测与集成测试（覆盖 AC01~AC12, AC14）。"""

from __future__ import annotations

import asyncio
import json
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
from sqlalchemy import create_engine, inspect, select, text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from telethon.errors import FloodWaitError
from telethon.tl import types as tl_types

from app.core.security import create_access_token
from app.db.base import Base, register_models
from app.db.bootstrap import _ensure_transcript_capture_schema
from app.db.session import get_db, get_db_session_factory
from app.main import app
from app.models.account import Account, AccountStatus, AccountType
from app.models.admin_user import AdminUser
from app.models.group import Group
from app.models.transcript_capture import TranscriptCaptureRule, TranscriptMessage
from app.services.account_lock_service import AccountLockService
from app.services.session_store import encrypt_session
from app.services.telethon_client import telethon_manager
from app.services.transcript_capture_client import (
    GroupTargetSnapshot,
    RawCapturedMessage,
    TranscriptCaptureClient,
    TranscriptFetchBatch,
    transcript_capture_client,
)
from app.services.transcript_capture_service import (
    TranscriptCaptureService,
    TranscriptExportLimitError,
    TranscriptRuleBusyError,
    filter_messages_with_context,
)
from app.workers import scheduler as scheduler_mod
from app.workers.rate_limiter import rate_limiter
from app.workers.task_executor import task_executor

REPO_ROOT = Path(__file__).resolve().parent.parent


async def _make_db():
    register_models()
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    return engine, async_sessionmaker(engine, expire_on_commit=False)


class _TrackingSessionFactory:
    """追踪活跃 DB Session 数，用于验证 Telethon 网络 I/O 期间零持锁（AC08 / V04）。"""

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


async def _seed_admin_account_group(
    sf,
    *,
    username: str = "admin_a",
    group_name: str = "修仙测试群",
    chat_id: int = -1001234567890,
    invite_link: str | None = None,
    risk_paused: bool = False,
    account_active: bool = True,
    group_active: bool = True,
):
    async with sf() as db:
        user = AdminUser(username=username, password_hash="hashed", is_active=True)
        db.add(user)
        await db.flush()

        acc = Account(
            owner_user_id=user.id,
            phone=f"+861380000{user.id:04d}",
            name=f"观察号-{username}",
            account_type=AccountType.USER,
            status=AccountStatus.ACTIVE,
            session_data=encrypt_session(f"session-{username}"),
            is_active=account_active,
            risk_paused=risk_paused,
            risk_paused_reason="测试风控" if risk_paused else None,
        )
        grp = Group(
            owner_user_id=user.id,
            name=group_name,
            chat_id=chat_id,
            username="xiuxian_test_group",
            invite_link=invite_link,
            can_send=True,
            is_active=group_active,
        )
        db.add_all([acc, grp])
        await db.commit()
        return user, acc, grp


def _auth_header(user: AdminUser) -> dict[str, str]:
    token = create_access_token({"sub": user.username, "uid": user.id})
    return {"Authorization": f"Bearer {token}"}


def _make_fake_tg_message(
    msg_id: int,
    text: str,
    *,
    date: datetime,
    sender_id: int = 1001,
    sender_username: str | None = "player_one",
    sender_first_name: str = "韩立",
    is_bot: bool = False,
    reply_to_msg_id: int | None = None,
    reply_to_top_id: int | None = None,
    forum_topic: bool = False,
    edit_date: datetime | None = None,
    media: object | None = None,
):
    sender = SimpleNamespace(
        id=sender_id,
        username=sender_username,
        first_name=sender_first_name,
        last_name="",
        bot=is_bot,
        min=False,
    )
    reply_to = None
    if reply_to_msg_id is not None or reply_to_top_id is not None or forum_topic:
        reply_to = SimpleNamespace(
            reply_to_msg_id=reply_to_msg_id,
            reply_to_top_id=reply_to_top_id,
            forum_topic=forum_topic,
        )

    async def _get_sender():
        return sender

    return SimpleNamespace(
        id=msg_id,
        raw_text=text,
        message=text,
        date=date,
        edit_date=edit_date,
        sender=sender,
        sender_id=sender_id,
        from_id=tl_types.PeerUser(user_id=sender_id),
        reply_to=reply_to,
        media=media,
        get_sender=_get_sender,
    )


class _FakeReadOnlyTelegramClient:
    """严格监控零发信与网络 I/O 期间零 DB Session 的 Mock Telethon 客户端。"""

    def __init__(
        self,
        messages: list,
        *,
        entity_id: int = -1001234567890,
        topic_msg_map: dict[int, object] | None = None,
        flood_on_page: int | None = None,
        flood_seconds: int = 45,
        tracking_sf: _TrackingSessionFactory | None = None,
        io_delay: float = 0.0,
    ):
        self.messages = sorted(messages, key=lambda m: m.id)
        self.entity = SimpleNamespace(id=entity_id, title="修仙测试群")
        self.topic_msg_map = topic_msg_map or {}
        self.flood_on_page = flood_on_page
        self.flood_seconds = flood_seconds
        self.tracking_sf = tracking_sf
        self.io_delay = io_delay

        self.connected = False
        self.disconnected = False
        self.disconnect_count = 0
        # 模拟真实 Telethon 1.38.1 默认 flood_sleep_threshold = 60
        self.flood_sleep_threshold = 60
        self.get_messages_calls: list[dict] = []
        self.active_sessions_during_io: list[int] = []
        self.write_calls: list[str] = []

    def _record_io(self):
        if self.tracking_sf is not None:
            self.active_sessions_during_io.append(self.tracking_sf.active_sessions)

    async def connect(self):
        self._record_io()
        if self.io_delay > 0:
            await asyncio.sleep(self.io_delay)
        self.connected = True

    async def is_user_authorized(self):
        self._record_io()
        return True

    async def disconnect(self):
        self._record_io()
        self.disconnected = True
        self.disconnect_count += 1

    async def get_entity(self, ref):
        self._record_io()
        return self.entity

    async def get_messages(
        self,
        entity,
        *,
        limit: int | None = None,
        min_id: int | None = None,
        offset_id: int | None = None,
        reverse: bool = False,
        ids: int | None = None,
    ):
        self._record_io()
        if self.io_delay > 0:
            await asyncio.sleep(self.io_delay)
        if ids is not None:
            return self.topic_msg_map.get(ids)

        call_no = len(self.get_messages_calls) + 1
        self.get_messages_calls.append(
            {
                "limit": limit,
                "min_id": min_id,
                "offset_id": offset_id,
                "reverse": reverse,
            }
        )
        if self.flood_on_page is not None and call_no == self.flood_on_page:
            # 模拟 Telethon 1.38.1 真实行为：当 seconds <= flood_sleep_threshold 时内部静默 sleep 而不是抛错
            if self.flood_seconds <= self.flood_sleep_threshold:
                await asyncio.sleep(self.flood_seconds)
            exc = FloodWaitError(request=None, capture=self.flood_seconds)
            exc.seconds = self.flood_seconds
            raise exc

        pool = list(self.messages)
        if min_id is not None:
            pool = [m for m in pool if m.id > min_id]
        if offset_id is not None and offset_id > 0:
            pool = [m for m in pool if m.id < offset_id]
        if reverse:
            pool.sort(key=lambda m: m.id)
        else:
            pool.sort(key=lambda m: m.id, reverse=True)
        if limit is not None:
            pool = pool[:limit]
        return pool

    # 监控所有写操作 API（恒为 0 次调用）
    async def send_message(self, *args, **kwargs):
        self.write_calls.append("send_message")
        raise AssertionError("禁止调用 send_message")

    async def send_file(self, *args, **kwargs):
        self.write_calls.append("send_file")
        raise AssertionError("禁止调用 send_file")

    async def edit_message(self, *args, **kwargs):
        self.write_calls.append("edit_message")
        raise AssertionError("禁止调用 edit_message")

    async def delete_messages(self, *args, **kwargs):
        self.write_calls.append("delete_messages")
        raise AssertionError("禁止调用 delete_messages")


# ==============================================================================
# V01 / AC01: 规则 CRUD、参数校验与调度器同步
# ==============================================================================


@pytest.mark.asyncio
async def test_validation_and_crud_rules_and_scheduler(monkeypatch):
    engine, sf = await _make_db()
    user, acc, grp = await _seed_admin_account_group(sf)
    added_jobs: list[int] = []
    removed_jobs: list[int] = []

    async def _fake_add_job(rule):
        added_jobs.append(rule.id)
        return True

    async def _fake_remove_job(rule_id: int):
        removed_jobs.append(rule_id)
        return True

    monkeypatch.setattr("app.api.transcript_captures.add_capture_rule_job", _fake_add_job)
    monkeypatch.setattr("app.api.transcript_captures.remove_capture_rule_job", _fake_remove_job)

    async def _override_get_db():
        async with sf() as db:
            try:
                yield db
                await db.commit()
            except Exception:
                await db.rollback()
                raise

    app.dependency_overrides[get_db] = _override_get_db
    app.dependency_overrides[get_db_session_factory] = lambda: sf
    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            headers = _auth_header(user)

            # 空列表也须返回 app_timezone
            r0 = await client.get("/api/transcript-captures/rules", headers=headers)
            assert r0.status_code == 200
            d0 = r0.json()["data"]
            assert d0["total"] == 0
            assert isinstance(d0["app_timezone"], str) and d0["app_timezone"]

            # 非法参数校验（严格 422 且零脏写入）
            invalid_payloads = [
                {"name": "   ", "account_id": acc.id, "group_id": grp.id},
                {"name": "bad-str-id", "account_id": str(acc.id), "group_id": grp.id},
                {"name": "bad-bool-id", "account_id": True, "group_id": grp.id},
                {"name": "bad-zero-id", "account_id": 0, "group_id": grp.id},
                {"name": "bad-neg-id", "account_id": acc.id, "group_id": -1},
                {
                    "name": "bad-interval",
                    "account_id": acc.id,
                    "group_id": grp.id,
                    "interval_seconds": 10,
                },
                {
                    "name": "bad-before",
                    "account_id": acc.id,
                    "group_id": grp.id,
                    "context_before_count": 51,
                },
                {
                    "name": "bad-after",
                    "account_id": acc.id,
                    "group_id": grp.id,
                    "context_after_seconds": 30,
                },
            ]
            for bad in invalid_payloads:
                rb = await client.post("/api/transcript-captures/rules", json=bad, headers=headers)
                assert rb.status_code == 422, f"Expected 422 for {bad}, got {rb.status_code}"

            # 确认零脏写入
            r_check = await client.get("/api/transcript-captures/rules", headers=headers)
            assert r_check.json()["data"]["total"] == 0

            # 创建合法规则
            r_create = await client.post(
                "/api/transcript-captures/rules",
                json={
                    "name": "修仙群-天澜草原",
                    "account_id": acc.id,
                    "group_id": grp.id,
                    "bot_identifier": "hantianzun*_bot",
                    "keywords_text": "天澜草原",
                    "context_before_count": 10,
                    "context_after_seconds": 600,
                    "interval_seconds": 60,
                    "retention_days": 30,
                    "is_active": True,
                },
                headers=headers,
            )
            assert r_create.status_code == 200
            body = r_create.json()
            assert body["success"] is True
            rule_id = body["data"]["id"]
            assert body["data"]["group_name_snapshot"] == "修仙测试群"
            assert added_jobs == [rule_id]

            # 编辑：清空 keywords_text（切为全量模式）并停用
            r_upd = await client.put(
                f"/api/transcript-captures/rules/{rule_id}",
                json={"keywords_text": "", "is_active": False},
                headers=headers,
            )
            assert r_upd.status_code == 200
            upd_data = r_upd.json()["data"]
            assert upd_data["keywords_text"] is None
            assert upd_data["is_active"] is False
            assert removed_jobs == [rule_id]

            # 回溯非法范围校验（hours > 168 / limit > 2000 / limit < 10）
            for bad_bf in (
                {"mode": "hours", "hours": 169},
                {"mode": "hours", "hours": 0},
                {"mode": "count", "limit": 2001},
                {"mode": "count", "limit": 5},
                {"mode": "hours", "hours": "24"},
            ):
                rbf = await client.post(
                    f"/api/transcript-captures/rules/{rule_id}/backfill",
                    json=bad_bf,
                    headers=headers,
                )
                assert rbf.status_code == 422

            # 未传 rule_id 且未 confirm_all=true 清空被拒
            r_clr_bad = await client.post(
                "/api/transcript-captures/messages/clear",
                json={},
                headers=headers,
            )
            assert r_clr_bad.status_code == 422

            # 删除规则
            r_del = await client.delete(
                f"/api/transcript-captures/rules/{rule_id}", headers=headers
            )
            assert r_del.status_code == 200
            assert r_del.json()["success"] is True
            assert removed_jobs.count(rule_id) == 2
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()


# ==============================================================================
# V02 / AC02: 认证拦截与多管理员租户隔离
# ==============================================================================


@pytest.mark.asyncio
async def test_auth_and_tenant_isolation(monkeypatch):
    engine, sf = await _make_db()
    user_a, acc_a, grp_a = await _seed_admin_account_group(sf, username="admin_a", chat_id=-1001)
    user_b, acc_b, grp_b = await _seed_admin_account_group(sf, username="admin_b", chat_id=-1002)

    async def _noop(*args, **kwargs):
        return True

    monkeypatch.setattr("app.api.transcript_captures.add_capture_rule_job", _noop)
    monkeypatch.setattr("app.api.transcript_captures.remove_capture_rule_job", _noop)

    async def _override_get_db():
        async with sf() as db:
            try:
                yield db
                await db.commit()
            except Exception:
                await db.rollback()
                raise

    app.dependency_overrides[get_db] = _override_get_db
    app.dependency_overrides[get_db_session_factory] = lambda: sf
    try:
        # 种一条管理员 A 的规则和实录
        async with sf() as db:
            rule_a = await TranscriptCaptureService.create_rule(
                db,
                user_a.id,
                name="A的规则",
                account_id=acc_a.id,
                group_id=grp_a.id,
                is_active=True,
            )
            db.add(
                TranscriptMessage(
                    owner_user_id=user_a.id,
                    rule_id=rule_a.id,
                    group_id=grp_a.id,
                    chat_id=grp_a.chat_id,
                    telegram_message_id=9001,
                    sender_id=501,
                    sender_name="A群玩家",
                    is_bot_message=False,
                    text_content="机密副本对话",
                    match_reason="all",
                    message_date=datetime.now(timezone.utc),
                )
            )
            await db.commit()
            rule_a_id = rule_a.id

        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            # 1) 未登录全部 401
            for method, url in (
                ("GET", "/api/transcript-captures/rules"),
                ("GET", "/api/transcript-captures/messages"),
                ("GET", "/api/transcript-captures/messages/export"),
                ("POST", f"/api/transcript-captures/rules/{rule_a_id}/run-now"),
                ("POST", f"/api/transcript-captures/rules/{rule_a_id}/backfill"),
            ):
                resp = await client.request(method, url)
                assert resp.status_code == 401

            # 2) 管理员 B 无法访问/修改/采集/导出/清空/删除管理员 A 的任何数据
            headers_b = _auth_header(user_b)

            # B 列表看不到 A 的规则与实录
            assert (await client.get("/api/transcript-captures/rules", headers=headers_b)).json()["data"]["total"] == 0
            assert (await client.get("/api/transcript-captures/messages", headers=headers_b)).json()["data"]["total"] == 0

            # B 用 A 的 account/group 建规则被拦
            r_cross_create = await client.post(
                "/api/transcript-captures/rules",
                json={"name": "越权", "account_id": acc_a.id, "group_id": grp_b.id},
                headers=headers_b,
            )
            assert r_cross_create.json()["success"] is False

            # B 编辑、立即增量、回溯、查询指定 rule_id、导出指定 rule_id、清空、删除均被拦
            assert (
                await client.put(
                    f"/api/transcript-captures/rules/{rule_a_id}",
                    json={"name": "被篡改"},
                    headers=headers_b,
                )
            ).json()["success"] is False
            assert (
                await client.post(
                    f"/api/transcript-captures/rules/{rule_a_id}/run-now",
                    headers=headers_b,
                )
            ).json()["success"] is False
            assert (
                await client.post(
                    f"/api/transcript-captures/rules/{rule_a_id}/backfill",
                    json={"mode": "count", "limit": 20},
                    headers=headers_b,
                )
            ).json()["success"] is False
            assert (
                await client.get(
                    "/api/transcript-captures/messages",
                    params={"rule_id": rule_a_id},
                    headers=headers_b,
                )
            ).json()["success"] is False
            assert (
                await client.get(
                    "/api/transcript-captures/messages/export",
                    params={"rule_id": rule_a_id, "format": "json"},
                    headers=headers_b,
                )
            ).json()["success"] is False
            assert (
                await client.post(
                    "/api/transcript-captures/messages/clear",
                    json={"rule_id": rule_a_id},
                    headers=headers_b,
                )
            ).json()["success"] is False
            assert (
                await client.delete(
                    f"/api/transcript-captures/rules/{rule_a_id}",
                    headers=headers_b,
                )
            ).json()["success"] is False

            # 确认 A 的规则与实录丝毫无损
            headers_a = _auth_header(user_a)
            ra_rules = (await client.get("/api/transcript-captures/rules", headers=headers_a)).json()["data"]
            assert ra_rules["total"] == 1 and ra_rules["items"][0]["name"] == "A的规则"
            ra_msgs = (await client.get("/api/transcript-captures/messages", headers=headers_a)).json()["data"]
            assert ra_msgs["total"] == 1 and ra_msgs["items"][0]["text_content"] == "机密副本对话"
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()


# ==============================================================================
# V03 / AC03: 首次启用静默锚定 + min_id 单调递增增量
# ==============================================================================


@pytest.mark.asyncio
async def test_cursor_first_anchor_and_incremental_advance(monkeypatch):
    engine, sf = await _make_db()
    user, acc, grp = await _seed_admin_account_group(sf)
    base_time = datetime(2026, 12, 26, 2, 0, 0, tzinfo=timezone.utc)

    history_msgs = [
        _make_fake_tg_message(mid, f"旧历史消息 {mid}", date=base_time + timedelta(seconds=mid))
        for mid in range(100, 151)
    ]
    fake_tg = _FakeReadOnlyTelegramClient(history_msgs)

    async def _fake_creds():
        return 123456, "fake_hash"

    monkeypatch.setattr(telethon_manager, "_resolve_api_credentials", _fake_creds)
    monkeypatch.setattr(telethon_manager, "_create_client", lambda *a, **kw: fake_tg)

    try:
        async with sf() as db:
            rule = await TranscriptCaptureService.create_rule(
                db, user.id, name="锚定测试", account_id=acc.id, group_id=grp.id, keywords_text=None
            )
            await db.commit()
            rule_id = rule.id

        # 第一次定时增量：静默锚定到 150，入库 0 条
        capture_cli = TranscriptCaptureClient(page_delay_seconds=0)
        res1 = await TranscriptCaptureService.run_incremental_capture(
            sf, rule_id=rule_id, trigger_source="scheduled", client=capture_cli
        )
        assert res1 is not None
        assert res1.status == "anchored"
        assert res1.last_message_id == 150
        assert res1.inserted_count == 0

        async with sf() as db:
            msgs1 = (await db.execute(select(TranscriptMessage))).scalars().all()
            assert len(msgs1) == 0

        # 群内新增 151~155，再次增量拉取
        for mid in range(151, 156):
            fake_tg.messages.append(
                _make_fake_tg_message(mid, f"新副本消息 {mid}", date=base_time + timedelta(seconds=mid))
            )

        res2 = await TranscriptCaptureService.run_incremental_capture(
            sf, rule_id=rule_id, trigger_source="scheduled", client=capture_cli
        )
        assert res2 is not None
        assert res2.status == "ok"
        assert res2.inserted_count == 5
        assert res2.last_message_id == 155
        # 确认传递给 get_messages 的 min_id=150
        assert any(c.get("min_id") == 150 and c.get("reverse") is True for c in fake_tg.get_messages_calls)

        async with sf() as db:
            saved_ids = sorted(
                m.telegram_message_id
                for m in (await db.execute(select(TranscriptMessage))).scalars().all()
            )
            assert saved_ids == [151, 152, 153, 154, 155]
    finally:
        await engine.dispose()


# ==============================================================================
# V03 / AC04, AC05: 天澜草原仿真流（换标题+短指令+引用链+Bot续期）与全量模式
# ==============================================================================


@pytest.mark.asyncio
async def test_window_tianlan_simulation_and_all_mode(monkeypatch):
    engine, sf = await _make_db()
    user, acc, grp = await _seed_admin_account_group(sf)
    t0 = datetime(2026, 12, 26, 4, 0, 0, tzinfo=timezone.utc)

    # 构造含天澜草原完整流程（含换标题、短指令、单人回复、超时续期、引用链）与窗口外闲聊
    msgs = [
        _make_fake_tg_message(10, "无关早间闲聊A", date=t0, sender_id=201, sender_username="idle1", sender_first_name="路人甲"),
        _make_fake_tg_message(11, "无关早间闲聊B", date=t0 + timedelta(seconds=10), sender_id=202, sender_username="idle2", sender_first_name="路人乙"),
        _make_fake_tg_message(12, "准备开车了兄弟们", date=t0 + timedelta(seconds=20), sender_id=203, sender_username="lead", sender_first_name="队长"),
        _make_fake_tg_message(13, ".天澜草原", date=t0 + timedelta(seconds=30), sender_id=203, sender_username="lead", sender_first_name="队长"),
        _make_fake_tg_message(
            14,
            "【天澜草原】队伍已创建，输入 .同行 加入",
            date=t0 + timedelta(seconds=32),
            sender_id=9001,
            sender_username="hantianzun2_bot",
            sender_first_name="凡人修仙Bot",
            is_bot=True,
            reply_to_msg_id=13,
        ),
        _make_fake_tg_message(15, ".同行", date=t0 + timedelta(seconds=45), sender_id=204, sender_username="p2", sender_first_name="队友A"),
        _make_fake_tg_message(
            16,
            "【第一站·哨卡】请选择 .潜行 或 .斩哨",
            date=t0 + timedelta(minutes=2),
            sender_id=9001,
            sender_username="hantianzun2_bot",
            sender_first_name="凡人修仙Bot",
            is_bot=True,
        ),
        _make_fake_tg_message(17, ".潜行", date=t0 + timedelta(minutes=2, seconds=10), sender_id=203, sender_username="lead", sender_first_name="队长"),
        # 跨越初始 120s 窗口，但因 16 号 Bot 互动续期而在活跃窗口内：中段换标题（不含“天澜草原”）
        _make_fake_tg_message(
            18,
            "【以鼎收兽 第1/4回合】突兀圣兽咆哮，请选择 .闪避 / .稳心 / .封地",
            date=t0 + timedelta(minutes=3, seconds=30),
            sender_id=9001,
            sender_username="hantianzun2_bot",
            sender_first_name="凡人修仙Bot",
            is_bot=True,
        ),
        _make_fake_tg_message(19, ".稳心", date=t0 + timedelta(minutes=3, seconds=45), sender_id=204, sender_username="p2", sender_first_name="队友A", reply_to_msg_id=18),
        _make_fake_tg_message(
            20,
            "【诱敌】触发圣女追杀，结算获得奖励",
            date=t0 + timedelta(minutes=4, seconds=30),
            sender_id=9001,
            sender_username="hantianzun2_bot",
            sender_first_name="凡人修仙Bot",
            is_bot=True,
            reply_to_msg_id=19,
        ),
        # 窗口早已结束（+30 分钟），但直接引用 20 号结算消息 -> reply_chain 召回
        _make_fake_tg_message(21, "这把稳心触发的文案真全", date=t0 + timedelta(minutes=30), sender_id=204, sender_username="p2", sender_first_name="队友A", reply_to_msg_id=20),
        # 窗口外且无引用的无关闲聊 -> 必须被排除
        _make_fake_tg_message(22, "今晚吃什么外卖", date=t0 + timedelta(minutes=31), sender_id=205, sender_username="idle3", sender_first_name="路人丙"),
    ]
    fake_tg = _FakeReadOnlyTelegramClient(msgs)

    async def _fake_creds():
        return 123456, "fake_hash"

    monkeypatch.setattr(telethon_manager, "_resolve_api_credentials", _fake_creds)
    monkeypatch.setattr(telethon_manager, "_create_client", lambda *a, **kw: fake_tg)

    try:
        async with sf() as db:
            rule = await TranscriptCaptureService.create_rule(
                db,
                user.id,
                name="天澜草原采集",
                account_id=acc.id,
                group_id=grp.id,
                bot_identifier="hantianzun*_bot",
                keywords_text="天澜草原",
                context_before_count=1,
                context_after_seconds=120,
            )
            await db.commit()
            rule_id = rule.id

        cli = TranscriptCaptureClient(page_delay_seconds=0)
        res = await TranscriptCaptureService.run_backfill_capture(
            sf, rule_id=rule_id, owner_user_id=user.id, mode="count", limit=50, client=cli
        )
        assert res is not None and res.status == "ok"

        async with sf() as db:
            saved = list(
                (
                    await db.execute(
                        select(TranscriptMessage)
                        .where(TranscriptMessage.rule_id == rule_id)
                        .order_by(TranscriptMessage.telegram_message_id.asc())
                    )
                )
                .scalars()
                .all()
            )
            saved_ids = [m.telegram_message_id for m in saved]
            # 12 (context_before=1), 13..20 (hit + window + Bot renewal), 21 (reply_chain); 10/11/22 排除
            assert saved_ids == [12, 13, 14, 15, 16, 17, 18, 19, 20, 21]
            by_id = {m.telegram_message_id: m for m in saved}
            assert by_id[12].match_reason == "context_before"
            assert by_id[13].match_reason == "keyword_hit"
            assert by_id[18].match_reason == "context_window"
            assert by_id[21].match_reason == "reply_chain"
            assert by_id[14].is_bot_message is True
            assert by_id[18].is_bot_message is True
            assert by_id[15].is_bot_message is False
            assert by_id[19].reply_to_msg_id == 18

            # AC05：将关键词置空切换为全量模式 -> 全部 13 条消息入库
            await TranscriptCaptureService.update_rule(
                db, rule_id, user.id, {"keywords_text": None}
            )
            await TranscriptCaptureService.clear_messages(db, user.id, rule_id=rule_id)
            await db.commit()

        res_all = await TranscriptCaptureService.run_backfill_capture(
            sf, rule_id=rule_id, owner_user_id=user.id, mode="count", limit=50, client=cli
        )
        assert res_all is not None and res_all.inserted_count == len(msgs)
        async with sf() as db:
            all_saved = (
                await db.execute(
                    select(TranscriptMessage).where(TranscriptMessage.rule_id == rule_id)
                )
            ).scalars().all()
            assert all(m.match_reason == "all" for m in all_saved)
            assert sum(1 for m in all_saved if m.is_bot_message) == 4
    finally:
        await engine.dispose()


def test_filter_reverse_reply_parent_closure():
    t0 = datetime(2026, 12, 26, 5, 0, 0, tzinfo=timezone.utc)
    raw = [
        RawCapturedMessage(1, -1001, None, None, None, 10, "u1", "P1", False, "前导提问", None, t0, None),
        RawCapturedMessage(2, -1001, None, None, None, 11, "u2", "P2", False, "无关消息", None, t0 + timedelta(seconds=5), None),
        RawCapturedMessage(3, -1001, None, 1, None, 99, "hantianzun1_bot", "Bot", True, "天澜草原命中", None, t0 + timedelta(seconds=10), None),
    ]
    filtered, _ = filter_messages_with_context(
        raw, keywords=["天澜草原"], context_before_count=0, context_after_seconds=60
    )
    reasons = {f.raw.telegram_message_id: f.match_reason for f in filtered}
    assert reasons == {1: "reply_parent", 3: "keyword_hit"}


# ==============================================================================
# V03 / AC06: 回溯幂等 Upsert、原地编辑刷新与游标单调不回退
# ==============================================================================


@pytest.mark.asyncio
async def test_backfill_idempotent_upsert_edit_refresh_and_cursor_monotonic(monkeypatch):
    engine, sf = await _make_db()
    user, acc, grp = await _seed_admin_account_group(sf)
    now = datetime.now(timezone.utc)

    msg_bot = _make_fake_tg_message(
        501,
        "【战斗中...】正在结算",
        date=now - timedelta(hours=2),
        sender_id=9001,
        sender_username="hantianzun1_bot",
        sender_first_name="Bot",
        is_bot=True,
    )
    msg_old = _make_fake_tg_message(
        400,
        "超过24小时的旧消息",
        date=now - timedelta(hours=30),
        sender_id=1001,
    )
    msg_new = _make_fake_tg_message(
        502,
        ".闪避",
        date=now - timedelta(hours=1),
        sender_id=1002,
    )
    fake_tg = _FakeReadOnlyTelegramClient([msg_old, msg_bot, msg_new])

    async def _fake_creds():
        return 123456, "fake_hash"

    monkeypatch.setattr(telethon_manager, "_resolve_api_credentials", _fake_creds)
    monkeypatch.setattr(telethon_manager, "_create_client", lambda *a, **kw: fake_tg)

    try:
        async with sf() as db:
            rule = await TranscriptCaptureService.create_rule(
                db, user.id, name="回溯幂等测试", account_id=acc.id, group_id=grp.id
            )
            # 预设更大的已有游标 999，验证回溯绝不回退游标
            rule.last_message_id = 999
            await db.commit()
            rule_id = rule.id

        cli = TranscriptCaptureClient(page_delay_seconds=0)
        # 按最近 24 小时回溯 -> 仅命中 501, 502（400 超过 24h 被排除）
        res_h = await TranscriptCaptureService.run_backfill_capture(
            sf, rule_id=rule_id, owner_user_id=user.id, mode="hours", hours=24, client=cli
        )
        assert res_h is not None
        assert res_h.inserted_count == 2
        assert res_h.last_message_id == 999  # 绝不回退

        # 模拟 Bot 原地编辑 501 正文 + 重复按 count 回溯
        edited_time = now - timedelta(minutes=30)
        msg_bot.raw_text = "【天澜草原结算】成功通关，获得灵石×500"
        msg_bot.message = msg_bot.raw_text
        msg_bot.edit_date = edited_time

        res_c = await TranscriptCaptureService.run_backfill_capture(
            sf, rule_id=rule_id, owner_user_id=user.id, mode="count", limit=100, client=cli
        )
        assert res_c is not None
        assert res_c.inserted_count == 1  # 400 新增
        assert res_c.updated_count == 1   # 501 编辑更新
        assert res_c.last_message_id == 999

        async with sf() as db:
            rows = (
                await db.execute(
                    select(TranscriptMessage).where(TranscriptMessage.rule_id == rule_id)
                )
            ).scalars().all()
            assert len(rows) == 3  # 幂等去重，无重复行
            row_501 = next(r for r in rows if r.telegram_message_id == 501)
            assert "成功通关" in row_501.text_content
            assert row_501.edit_date is not None
    finally:
        await engine.dispose()


# ==============================================================================
# V03 / AC09: 论坛群 General (topic_id=1) 与子主题 (topic_id=42) 精准过滤
# ==============================================================================


@pytest.mark.asyncio
async def test_topic_filtering_general_and_subtopic(monkeypatch):
    engine, sf = await _make_db()
    user, acc, grp_sub = await _seed_admin_account_group(
        sf,
        group_name="论坛子主题42",
        chat_id=-100999888,
        invite_link="https://t.me/c/999888/42",
    )
    async with sf() as db:
        grp_gen = Group(
            owner_user_id=user.id,
            name="论坛General主题1",
            chat_id=-100999888,
            invite_link="https://t.me/c/999888/1",
            is_active=True,
        )
        db.add(grp_gen)
        await db.commit()

    t0 = datetime.now(timezone.utc)
    topic_42_root = SimpleNamespace(
        id=42,
        action=tl_types.MessageActionTopicCreate(title="副本专区", icon_color=0),
        reply_to=None,
    )
    topic_1_root = SimpleNamespace(
        id=1,
        action=tl_types.MessageActionTopicCreate(title="General", icon_color=0),
        reply_to=None,
    )
    mixed_msgs = [
        # General 顶层消息（无 reply_to）
        _make_fake_tg_message(100, "General顶层", date=t0),
        # General 普通回复（forum_topic=False, reply_to_top_id=None）
        _make_fake_tg_message(101, "General回复100", date=t0 + timedelta(seconds=1), reply_to_msg_id=100, forum_topic=False),
        # 子主题 42 顶层消息（reply_to_msg_id=42, forum_topic=True -> reply_to_msg_id 应归一为 None）
        _make_fake_tg_message(200, "子主题42顶层", date=t0 + timedelta(seconds=2), reply_to_msg_id=42, reply_to_top_id=None, forum_topic=True),
        # 子主题 42 内回复 200（reply_to_top_id=42, reply_to_msg_id=200, forum_topic=True）
        _make_fake_tg_message(201, "子主题42回复200", date=t0 + timedelta(seconds=3), reply_to_msg_id=200, reply_to_top_id=42, forum_topic=True),
        # 其他子主题 99 消息 -> 应被排除
        _make_fake_tg_message(300, "其他主题99消息", date=t0 + timedelta(seconds=4), reply_to_msg_id=99, reply_to_top_id=None, forum_topic=True),
    ]
    fake_tg = _FakeReadOnlyTelegramClient(
        mixed_msgs,
        entity_id=-100999888,
        topic_msg_map={42: topic_42_root, 1: topic_1_root},
    )

    async def _fake_creds():
        return 123456, "fake_hash"

    monkeypatch.setattr(telethon_manager, "_resolve_api_credentials", _fake_creds)
    monkeypatch.setattr(telethon_manager, "_create_client", lambda *a, **kw: fake_tg)

    try:
        cli = TranscriptCaptureClient(page_delay_seconds=0)

        # 子主题 42
        async with sf() as db:
            rule_sub = await TranscriptCaptureService.create_rule(
                db, user.id, name="子主题采集", account_id=acc.id, group_id=grp_sub.id
            )
            rule_gen = await TranscriptCaptureService.create_rule(
                db, user.id, name="General采集", account_id=acc.id, group_id=grp_gen.id
            )
            await db.commit()
            sub_id, gen_id = rule_sub.id, rule_gen.id

        await TranscriptCaptureService.run_backfill_capture(
            sf, rule_id=sub_id, owner_user_id=user.id, mode="count", limit=50, client=cli
        )
        await TranscriptCaptureService.run_backfill_capture(
            sf, rule_id=gen_id, owner_user_id=user.id, mode="count", limit=50, client=cli
        )

        async with sf() as db:
            sub_rows = (
                await db.execute(
                    select(TranscriptMessage)
                    .where(TranscriptMessage.rule_id == sub_id)
                    .order_by(TranscriptMessage.telegram_message_id.asc())
                )
            ).scalars().all()
            assert [r.telegram_message_id for r in sub_rows] == [200, 201]
            # 200 的主题根 42 不得误标为普通回复引用
            assert sub_rows[0].topic_id == 42
            assert sub_rows[0].reply_to_top_id == 42
            assert sub_rows[0].reply_to_msg_id is None
            # 201 保留对 200 的真实回复引用
            assert sub_rows[1].topic_id == 42
            assert sub_rows[1].reply_to_top_id == 42
            assert sub_rows[1].reply_to_msg_id == 200

            gen_rows = (
                await db.execute(
                    select(TranscriptMessage)
                    .where(TranscriptMessage.rule_id == gen_id)
                    .order_by(TranscriptMessage.telegram_message_id.asc())
                )
            ).scalars().all()
            assert [r.telegram_message_id for r in gen_rows] == [100, 101]
            assert gen_rows[0].topic_id == 1 and gen_rows[0].reply_to_msg_id is None
            assert gen_rows[1].topic_id == 1 and gen_rows[1].reply_to_msg_id == 100
    finally:
        await engine.dispose()


# ==============================================================================
# V04 / AC08: 严格只读零发信、零占业务锁与限流器、零跨网络 I/O 持有 DB Session
# ==============================================================================


@pytest.mark.asyncio
async def test_readonly_zero_send_zero_locks_and_zero_db_session_across_io(monkeypatch):
    engine, sf_raw = await _make_db()
    sf = _TrackingSessionFactory(sf_raw)
    user, acc, grp = await _seed_admin_account_group(sf_raw)

    t0 = datetime.now(timezone.utc)
    fake_tg = _FakeReadOnlyTelegramClient(
        [_make_fake_tg_message(701, "只读安全验证", date=t0)],
        tracking_sf=sf,
    )

    async def _fake_creds():
        return 123456, "fake_hash"

    business_lock_hits: list[str] = []

    def _forbidden_send_lock(*args, **kwargs):
        business_lock_hits.append("account_send_lock")
        raise AssertionError("禁止占用 account_send_lock")

    async def _forbidden_exclusive_lock(*args, **kwargs):
        business_lock_hits.append("exclusive_lock")
        raise AssertionError("禁止占用 AccountExclusiveLock")

    async def _forbidden_rate_limit(*args, **kwargs):
        business_lock_hits.append("rate_limiter")
        raise AssertionError("禁止消耗发信 RateLimiter")

    monkeypatch.setattr(telethon_manager, "_resolve_api_credentials", _fake_creds)
    monkeypatch.setattr(telethon_manager, "_create_client", lambda *a, **kw: fake_tg)
    # CR-07：严格监控真实业务锁入口（不使用 raising=False）
    monkeypatch.setattr(task_executor, "account_send_lock", _forbidden_send_lock)
    monkeypatch.setattr(AccountLockService, "acquire_locks", staticmethod(_forbidden_exclusive_lock))
    monkeypatch.setattr(rate_limiter, "check_all", _forbidden_rate_limit)
    monkeypatch.setattr(transcript_capture_client, "_page_delay_seconds", 0)

    app.dependency_overrides[get_db_session_factory] = lambda: sf
    try:
        async with sf_raw() as db:
            rule = await TranscriptCaptureService.create_rule(
                db, user.id, name="隔离红线测试", account_id=acc.id, group_id=grp.id
            )
            await db.commit()
            rule_id = rule.id

        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            headers = _auth_header(user)
            # 1) 立即增量（首次锚定）
            r1 = await client.post(
                f"/api/transcript-captures/rules/{rule_id}/run-now", headers=headers
            )
            assert r1.status_code == 200 and r1.json()["success"] is True
            # 2) 历史回溯
            r2 = await client.post(
                f"/api/transcript-captures/rules/{rule_id}/backfill",
                json={"mode": "count", "limit": 20},
                headers=headers,
            )
            assert r2.status_code == 200 and r2.json()["success"] is True

        # 全程零发信、零业务锁/限流器调用、Telethon I/O 期间活跃 DB Session 恒为 0
        assert fake_tg.write_calls == []
        assert business_lock_hits == []
        assert len(fake_tg.active_sessions_during_io) > 0
        assert all(cnt == 0 for cnt in fake_tg.active_sessions_during_io)
        assert sf.active_sessions == 0
        assert fake_tg.disconnected is True
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()


# ==============================================================================
# V04 / AC07: 同规则并发互斥锁、FloodWait 部分落盘冷却与维护排空跳过
# ==============================================================================


@pytest.mark.asyncio
async def test_lock_concurrency_flood_wait_and_maintenance_skip(monkeypatch):
    engine, sf = await _make_db()
    user, acc, grp = await _seed_admin_account_group(sf)
    t0 = datetime.now(timezone.utc)

    # 1) 并发互斥锁测试
    slow_tg = _FakeReadOnlyTelegramClient(
        [_make_fake_tg_message(1001, "并发消息", date=t0)],
        io_delay=0.15,
    )

    async def _fake_creds():
        return 123456, "fake_hash"

    monkeypatch.setattr(telethon_manager, "_resolve_api_credentials", _fake_creds)
    monkeypatch.setattr(telethon_manager, "_create_client", lambda *a, **kw: slow_tg)

    try:
        async with sf() as db:
            rule = await TranscriptCaptureService.create_rule(
                db, user.id, name="并发与限流测试", account_id=acc.id, group_id=grp.id
            )
            await db.commit()
            rule_id = rule.id

        cli = TranscriptCaptureClient(page_delay_seconds=0)
        task1 = asyncio.create_task(
            TranscriptCaptureService.run_backfill_capture(
                sf, rule_id=rule_id, owner_user_id=user.id, mode="count", limit=20, client=cli
            )
        )
        await asyncio.sleep(0.03)
        with pytest.raises(TranscriptRuleBusyError):
            await TranscriptCaptureService.run_backfill_capture(
                sf, rule_id=rule_id, owner_user_id=user.id, mode="count", limit=20, client=cli
            )
        # 定时任务遇锁返回 busy 跳过而非抛错
        sched_busy = await TranscriptCaptureService.run_incremental_capture(
            sf, rule_id=rule_id, trigger_source="scheduled", client=cli
        )
        assert sched_busy is not None and sched_busy.status == "busy"
        await task1

        # 2) FloodWait 第 2 页命中：第 1 页（100 条）落盘、写入 cooldown_until，冷却期内定时轮询跳过
        flood_msgs = [
            _make_fake_tg_message(2000 + i, f"消息 {i}", date=t0 + timedelta(seconds=i))
            for i in range(150)
        ]
        flood_tg = _FakeReadOnlyTelegramClient(flood_msgs, flood_on_page=2, flood_seconds=45)
        monkeypatch.setattr(telethon_manager, "_create_client", lambda *a, **kw: flood_tg)

        res_flood = await TranscriptCaptureService.run_backfill_capture(
            sf, rule_id=rule_id, owner_user_id=user.id, mode="count", limit=150, client=cli
        )
        assert res_flood is not None
        assert res_flood.status == "flood_wait"
        assert res_flood.partial is True
        assert res_flood.flood_wait_seconds == 45
        assert res_flood.cooldown_until is not None
        assert res_flood.inserted_count == 100

        calls_before_cooldown_skip = len(flood_tg.get_messages_calls)
        res_skip = await TranscriptCaptureService.run_incremental_capture(
            sf, rule_id=rule_id, trigger_source="scheduled", client=cli
        )
        assert res_skip is not None and res_skip.status == "flood_wait"
        assert len(flood_tg.get_messages_calls) == calls_before_cooldown_skip

        # 3) maintenance_gate 处于 draining 时定时回调直接跳过不调用服务
        called_when_maint = []

        async def _spy_run(*args, **kwargs):
            called_when_maint.append(True)

        monkeypatch.setattr(
            TranscriptCaptureService, "run_incremental_capture", staticmethod(_spy_run)
        )
        from app.services.maintenance_state import maintenance_gate

        monkeypatch.setattr(maintenance_gate, "is_blocking", lambda: True)
        await scheduler_mod._execute_capture_rule(rule_id, db_factory=sf)
        assert called_when_maint == []
    finally:
        await engine.dispose()


# ==============================================================================
# V05 / AC10, AC11: 过期清理、按筛选清空、风控账号跳过与删号/删群保历史实录
# ==============================================================================


@pytest.mark.asyncio
async def test_retention_cleanup_clear_and_detach_deleted_account_group(monkeypatch):
    engine, sf = await _make_db()
    user, acc, grp = await _seed_admin_account_group(sf)
    now = datetime.now(timezone.utc)

    removed_jobs: list[int] = []

    async def _fake_remove_job(rule_id: int):
        removed_jobs.append(rule_id)
        return True

    monkeypatch.setattr("app.api.accounts.remove_capture_rule_job", _fake_remove_job)
    monkeypatch.setattr("app.api.groups.remove_capture_rule_job", _fake_remove_job)

    async def _override_get_db():
        async with sf() as db:
            try:
                yield db
                await db.commit()
            except Exception:
                await db.rollback()
                raise

    app.dependency_overrides[get_db] = _override_get_db
    app.dependency_overrides[get_db_session_factory] = lambda: sf
    try:
        async with sf() as db:
            rule_30 = await TranscriptCaptureService.create_rule(
                db, user.id, name="保留30天", account_id=acc.id, group_id=grp.id, retention_days=30
            )
            rule_forever = await TranscriptCaptureService.create_rule(
                db, user.id, name="永久保留", account_id=acc.id, group_id=grp.id, retention_days=0
            )
            rule_30.last_message_id = 888
            await db.flush()
            db.add_all(
                [
                    TranscriptMessage(
                        owner_user_id=user.id,
                        rule_id=rule_30.id,
                        group_id=grp.id,
                        telegram_message_id=1,
                        text_content="35天前旧实录",
                        is_bot_message=False,
                        match_reason="all",
                        message_date=now - timedelta(days=35),
                    ),
                    TranscriptMessage(
                        owner_user_id=user.id,
                        rule_id=rule_30.id,
                        group_id=grp.id,
                        telegram_message_id=2,
                        text_content="5天前有效实录",
                        is_bot_message=True,
                        match_reason="all",
                        message_date=now - timedelta(days=5),
                    ),
                    TranscriptMessage(
                        owner_user_id=user.id,
                        rule_id=rule_forever.id,
                        group_id=grp.id,
                        telegram_message_id=10,
                        text_content="100天前永久实录",
                        is_bot_message=False,
                        match_reason="all",
                        message_date=now - timedelta(days=100),
                    ),
                ]
            )
            await db.commit()
            r30_id, r0_id = rule_30.id, rule_forever.id

        # 1) 保留期自动清理
        async with sf() as db:
            deleted = await TranscriptCaptureService.cleanup_expired_messages(db, now=now)
            await db.commit()
            assert deleted == 1
            r30_after = await db.get(TranscriptCaptureRule, r30_id)
            assert r30_after is not None and r30_after.last_message_id == 888  # 游标不变
            r30_msgs = (
                await db.execute(select(TranscriptMessage).where(TranscriptMessage.rule_id == r30_id))
            ).scalars().all()
            assert [m.telegram_message_id for m in r30_msgs] == [2]
            r0_msgs = (
                await db.execute(select(TranscriptMessage).where(TranscriptMessage.rule_id == r0_id))
            ).scalars().all()
            assert [m.telegram_message_id for m in r0_msgs] == [10]

        # 2) 按筛选清空（仅清 rule_30 中含“有效”的记录）
        async with sf() as db:
            # 再插一条非 Bot 以便验证按 bot_only 精确清空
            db.add(
                TranscriptMessage(
                    owner_user_id=user.id,
                    rule_id=r30_id,
                    group_id=grp.id,
                    telegram_message_id=3,
                    text_content="保留的玩家消息",
                    is_bot_message=False,
                    match_reason="all",
                    message_date=now - timedelta(days=1),
                )
            )
            await db.commit()
            cleared = await TranscriptCaptureService.clear_messages(
                db, user.id, rule_id=r30_id, bot_only=True
            )
            await db.commit()
            assert cleared == 1
            left = (
                await db.execute(select(TranscriptMessage).where(TranscriptMessage.rule_id == r30_id))
            ).scalars().all()
            assert [m.telegram_message_id for m in left] == [3]

        # 3) 观察账号 risk_paused=True 时自动跳过且绝不解除风控
        async with sf() as db:
            db_acc = await db.get(Account, acc.id)
            assert db_acc is not None
            db_acc.risk_paused = True
            await db.commit()

        res_risk = await TranscriptCaptureService.run_incremental_capture(
            sf, rule_id=r30_id, trigger_source="scheduled"
        )
        assert res_risk is not None and res_risk.status == "skipped_account"
        async with sf() as db:
            db_acc2 = await db.get(Account, acc.id)
            assert db_acc2 is not None and db_acc2.risk_paused is True

        # 4) 删号：规则自动停用并置空 account_id，移除 Job，历史实录 100% 保留
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            headers = _auth_header(user)
            del_acc_resp = await client.delete(f"/api/accounts/{acc.id}", headers=headers)
            assert del_acc_resp.status_code == 200 and del_acc_resp.json()["success"] is True

            async with sf() as db:
                r30_db = await db.get(TranscriptCaptureRule, r30_id)
                assert r30_db is not None
                assert r30_db.is_active is False
                assert r30_db.account_id is None
                assert r30_db.last_status == "paused_deleted_ref"
            assert r30_id in removed_jobs and r0_id in removed_jobs

            # 5) 删群：规则置空 group_id，保留快照名与 100% 历史实录且仍可查询/导出
            removed_jobs.clear()
            del_grp_resp = await client.delete(f"/api/groups/{grp.id}", headers=headers)
            assert del_grp_resp.status_code == 200 and del_grp_resp.json()["success"] is True

            async with sf() as db:
                r30_db2 = await db.get(TranscriptCaptureRule, r30_id)
                assert r30_db2 is not None
                assert r30_db2.group_id is None
                assert r30_db2.group_name_snapshot == "修仙测试群"
                all_msgs = (await db.execute(select(TranscriptMessage))).scalars().all()
                assert len(all_msgs) == 2
                assert all(m.group_id is None for m in all_msgs)
            assert r30_id in removed_jobs

            # 删号删群后历史实录仍可通过 API 正常查询和导出
            list_res = await client.get("/api/transcript-captures/messages", headers=headers)
            assert list_res.json()["data"]["total"] == 2
            exp_res = await client.get(
                "/api/transcript-captures/messages/export",
                params={"format": "markdown"},
                headers=headers,
            )
            assert exp_res.status_code == 200
            assert "保留的玩家消息" in exp_res.text
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()


# ==============================================================================
# V06 / AC12: Markdown / JSON 导出（原始与匿名化）及单次 5000 条超限保护
# ==============================================================================


@pytest.mark.asyncio
async def test_export_markdown_json_anonymize_and_limit():
    engine, sf = await _make_db()
    user, acc, grp = await _seed_admin_account_group(sf)
    t0 = datetime(2026, 12, 26, 6, 0, 0, tzinfo=timezone.utc)

    try:
        async with sf() as db:
            rule = await TranscriptCaptureService.create_rule(
                db, user.id, name="导出测试", account_id=acc.id, group_id=grp.id
            )
            await db.flush()
            db.add_all(
                [
                    TranscriptMessage(
                        owner_user_id=user.id,
                        rule_id=rule.id,
                        group_id=grp.id,
                        telegram_message_id=101,
                        sender_id=88801,
                        sender_username="real_secret_user_a",
                        sender_name="张三真名",
                        is_bot_message=False,
                        text_content=".天澜草原",
                        match_reason="keyword_hit",
                        message_date=t0,
                    ),
                    TranscriptMessage(
                        owner_user_id=user.id,
                        rule_id=rule.id,
                        group_id=grp.id,
                        telegram_message_id=102,
                        reply_to_msg_id=101,
                        sender_id=99901,
                        sender_username="hantianzun1_bot",
                        sender_name="凡人修仙Bot",
                        is_bot_message=True,
                        text_content="【天澜草原】发起组队",
                        match_reason="keyword_hit",
                        message_date=t0 + timedelta(seconds=2),
                    ),
                    TranscriptMessage(
                        owner_user_id=user.id,
                        rule_id=rule.id,
                        group_id=grp.id,
                        telegram_message_id=103,
                        sender_id=88802,
                        sender_username="real_secret_user_b",
                        sender_name="李四真名",
                        is_bot_message=False,
                        text_content=".同行",
                        match_reason="context_window",
                        message_date=t0 + timedelta(seconds=5),
                    ),
                ]
            )
            await db.commit()
            rule_id = rule.id

        async with sf() as db:
            # 原始 Markdown
            md_raw, ct_md, fn_md = await TranscriptCaptureService.export_messages(
                db, user.id, export_format="markdown", anonymize_players=False, rule_id=rule_id
            )
            assert ct_md.startswith("text/markdown")
            assert fn_md.endswith(".md")
            assert "张三真名" in md_raw and "李四真名" in md_raw
            assert "[Bot] 凡人修仙Bot (@hantianzun1_bot)" in md_raw
            assert "回复 #101" in md_raw

            # 匿名化 Markdown：玩家稳定映射为 玩家1/玩家2，不泄露任何真名/用户名/ID；Bot 保留
            md_anon, _, _ = await TranscriptCaptureService.export_messages(
                db, user.id, export_format="markdown", anonymize_players=True, rule_id=rule_id
            )
            assert "玩家1" in md_anon and "玩家2" in md_anon
            assert "张三真名" not in md_anon and "real_secret_user_a" not in md_anon and "88801" not in md_anon
            assert "李四真名" not in md_anon and "real_secret_user_b" not in md_anon and "88802" not in md_anon
            assert "[Bot] 凡人修仙Bot (@hantianzun1_bot)" in md_anon

            # CR-07：补全 AC12 原始（未匿名化）JSON 内容完整断言
            json_raw_str, ct_json_raw, fn_json_raw = await TranscriptCaptureService.export_messages(
                db, user.id, export_format="json", anonymize_players=False, rule_id=rule_id
            )
            assert ct_json_raw.startswith("application/json")
            assert fn_json_raw.endswith(".json")
            parsed_raw = json.loads(json_raw_str)
            assert parsed_raw["total"] == 3
            assert parsed_raw["anonymize_players"] is False
            assert parsed_raw["filters"]["rule_id"] == rule_id
            assert isinstance(parsed_raw["timezone"], str) and parsed_raw["timezone"]
            rm0, rm1, rm2 = parsed_raw["messages"]
            assert [rm0["telegram_message_id"], rm1["telegram_message_id"], rm2["telegram_message_id"]] == [101, 102, 103]
            assert rm0["sender_id"] == 88801
            assert rm0["sender_username"] == "real_secret_user_a"
            assert rm0["sender_name"] == "张三真名"
            assert rm0["anonymized"] is False
            assert rm1["is_bot_message"] is True and rm1["reply_to_msg_id"] == 101
            assert rm2["sender_id"] == 88802 and rm2["sender_name"] == "李四真名"

            # 匿名化 JSON
            json_anon_str, ct_json, fn_json = await TranscriptCaptureService.export_messages(
                db, user.id, export_format="json", anonymize_players=True, rule_id=rule_id
            )
            assert ct_json.startswith("application/json")
            assert fn_json.endswith(".json")
            parsed = json.loads(json_anon_str)
            assert parsed["total"] == 3
            assert parsed["anonymize_players"] is True
            m0, m1, m2 = parsed["messages"]
            assert m0["sender_name"] == "玩家1" and m0["sender_id"] is None and m0["sender_username"] is None
            assert m1["is_bot_message"] is True and m1["sender_username"] == "hantianzun1_bot" and m1["sender_id"] == 99901
            assert m2["sender_name"] == "玩家2" and m2["sender_id"] is None and m2["sender_username"] is None

            # 超限保护（注入 max_export=2 模拟超过单次 5000 条上限）
            with pytest.raises(TranscriptExportLimitError, match="超出单次导出上限"):
                await TranscriptCaptureService.export_messages(
                    db, user.id, export_format="markdown", rule_id=rule_id, max_export=2
                )
    finally:
        await engine.dispose()


# ==============================================================================
# V06 / AC14: Alembic 单 head、升降级往返与 bootstrap 幂等自检
# ==============================================================================


def test_migration_alembic_single_head_roundtrip_and_bootstrap_idempotent(tmp_path: Path):
    db_file = tmp_path / "tc_migration.db"
    async_url = f"sqlite+aiosqlite:///{db_file}"
    sync_url = f"sqlite:///{db_file}"
    alembic_bin = Path(sys.executable).parent / "alembic"
    env = {
        "PATH": str(Path(sys.executable).parent) + ":/usr/bin:/bin",
        "DATABASE_URL": async_url,
    }

    def _run(*args: str):
        return subprocess.run(
            [str(alembic_bin), *args],
            cwd=str(REPO_ROOT),
            env=env,
            capture_output=True,
            text=True,
        )

    # 1) 单一 head 且 <= 32 字符
    heads = _run("heads")
    assert heads.returncode == 0, heads.stderr
    head_ids = [line.split()[0].strip() for line in heads.stdout.splitlines() if line.strip()]
    assert head_ids == ["20261226_transcript_capture"]
    assert len(head_ids[0]) <= 32

    # 2) 先创建前置表并 stamp 至前驱版本，再执行 upgrade -> downgrade -> upgrade
    register_models()
    sync_engine = create_engine(sync_url)
    try:
        Base.metadata.create_all(sync_engine)
        with sync_engine.begin() as conn:
            conn.execute(text("DROP TABLE IF EXISTS transcript_messages"))
            conn.execute(text("DROP TABLE IF EXISTS transcript_capture_rules"))
    finally:
        sync_engine.dispose()

    stamp = _run("stamp", "20261225_msg_log_indexes")
    assert stamp.returncode == 0, stamp.stderr

    up1 = _run("upgrade", "head")
    assert up1.returncode == 0, f"{up1.stdout}\n{up1.stderr}"

    def _inspect_tables_and_indexes():
        eng = create_engine(sync_url)
        try:
            insp = inspect(eng)
            tables = set(insp.get_table_names())
            rule_idx = (
                {ix["name"] for ix in insp.get_indexes("transcript_capture_rules")}
                if "transcript_capture_rules" in tables
                else set()
            )
            msg_idx = (
                {ix["name"] for ix in insp.get_indexes("transcript_messages")}
                if "transcript_messages" in tables
                else set()
            )
            return tables, rule_idx, msg_idx
        finally:
            eng.dispose()

    tables, rule_idx, msg_idx = _inspect_tables_and_indexes()
    assert "transcript_capture_rules" in tables
    assert "transcript_messages" in tables
    assert {"ix_tc_rules_owner_active", "ix_tc_rules_account_id", "ix_tc_rules_group_id"}.issubset(rule_idx)
    assert {"uq_tc_msg_rule_tg_id", "ix_tc_msg_owner_rule_date", "ix_tc_msg_rule_reply", "ix_tc_msg_rule_bot_date"}.issubset(msg_idx)

    # downgrade 回前驱版本
    down = _run("downgrade", "20261225_msg_log_indexes")
    assert down.returncode == 0, f"{down.stdout}\n{down.stderr}"
    tables_after_down, _, _ = _inspect_tables_and_indexes()
    assert "transcript_capture_rules" not in tables_after_down
    assert "transcript_messages" not in tables_after_down

    # 再次 upgrade head 恢复
    up2 = _run("upgrade", "head")
    assert up2.returncode == 0, f"{up2.stdout}\n{up2.stderr}"
    tables_after_up2, _, _ = _inspect_tables_and_indexes()
    assert "transcript_capture_rules" in tables_after_up2
    assert "transcript_messages" in tables_after_up2

    # bootstrap._ensure_transcript_capture_schema 两次幂等执行无报错
    eng2 = create_engine(sync_url)
    try:
        with eng2.begin() as conn:
            _ensure_transcript_capture_schema(conn)
            _ensure_transcript_capture_schema(conn)
    finally:
        eng2.dispose()

    # CR-06：确认 downgrade 不再在 drop_table 前独立 DROP 命名 UNIQUE 约束索引（兼容 PostgreSQL）
    mig_src = (REPO_ROOT / "alembic" / "versions" / "20261226_transcript_capture.py").read_text(encoding="utf-8")
    downgrade_part = mig_src.split("def downgrade()", 1)[1]
    assert "DROP INDEX IF EXISTS uq_tc_msg_rule_tg_id" not in downgrade_part


# ==============================================================================
# CR-01: 回溯断层保护（条数截断、小时截止不污染 min_seen、FloodWait 断层后恢复）
# ==============================================================================


@pytest.mark.asyncio
async def test_cr01_backfill_cursor_gap_hours_cutoff_and_recovery(monkeypatch):
    engine, sf = await _make_db()
    user, acc, grp = await _seed_admin_account_group(sf)
    now = datetime.now(timezone.utc)

    # 群内有 101~200，其中 101~150 为 3 小时前，151~200 为 10 分钟前
    msgs = []
    for mid in range(101, 201):
        dt = (
            now - timedelta(hours=3, seconds=(200 - mid))
            if mid <= 150
            else now - timedelta(minutes=10, seconds=(200 - mid))
        )
        text_val = "天澜草原触发" if mid == 195 else f"群消息 {mid}"
        msgs.append(_make_fake_tg_message(mid, text_val, date=dt))

    fake_tg = _FakeReadOnlyTelegramClient(msgs)

    async def _fake_creds():
        return 123456, "fake_hash"

    monkeypatch.setattr(telethon_manager, "_resolve_api_credentials", _fake_creds)
    monkeypatch.setattr(telethon_manager, "_create_client", lambda *a, **kw: fake_tg)

    try:
        async with sf() as db:
            rule = await TranscriptCaptureService.create_rule(
                db,
                user.id,
                name="断层保护规则",
                account_id=acc.id,
                group_id=grp.id,
                keywords_text="天澜草原",
                context_before_count=0,
                context_after_seconds=600,
            )
            rule.last_message_id = 100
            await db.commit()
            rule_id = rule.id

        cli = TranscriptCaptureClient(page_delay_seconds=0)

        # 1) 正常条数回溯 10 条（191~200）：与游标 100 存在 101~190 断层 -> 游标与窗口均不得被推进
        res_count = await TranscriptCaptureService.run_backfill_capture(
            sf, rule_id=rule_id, owner_user_id=user.id, mode="count", limit=10, client=cli
        )
        assert res_count is not None and res_count.status == "ok"
        assert res_count.last_message_id == 100
        async with sf() as db:
            r_db = await db.get(TranscriptCaptureRule, rule_id)
            assert r_db is not None
            assert r_db.last_message_id == 100
            assert r_db.window_active_until is None

        # 2) 小时回溯 1h（仅 151~200 在 1h 内，150 为 3h 前触发 cutoff）：
        #    150 不得污染 min_seen_message_id，与游标 100 仍有断层 -> 游标仍保持 100
        res_hours = await TranscriptCaptureService.run_backfill_capture(
            sf, rule_id=rule_id, owner_user_id=user.id, mode="hours", hours=1, client=cli
        )
        assert res_hours is not None and res_hours.status == "ok"
        assert res_hours.last_message_id == 100

        # 3) 随后增量采集从 min_id=100 续采：不漏采 101~190，且单调推进至 200（幂等无重复）
        res_inc = await TranscriptCaptureService.run_incremental_capture(
            sf, rule_id=rule_id, trigger_source="scheduled", client=cli
        )
        assert res_inc is not None and res_inc.status == "ok"
        assert res_inc.last_message_id == 200
        assert any(c.get("min_id") == 100 and c.get("reverse") is True for c in fake_tg.get_messages_calls)

        # 4) 已有增量游标（150）时，即使回溯连续覆盖 200..101，回溯仍保持独立不改写增量游标与窗口，交下轮增量承接
        async with sf() as db:
            r_db = await db.get(TranscriptCaptureRule, rule_id)
            assert r_db is not None
            r_db.last_message_id = 150
            r_db.window_active_until = None
            await db.commit()
        res_indep = await TranscriptCaptureService.run_backfill_capture(
            sf, rule_id=rule_id, owner_user_id=user.id, mode="count", limit=100, client=cli
        )
        assert res_indep is not None and res_indep.last_message_id == 150
        async with sf() as db:
            r_db2 = await db.get(TranscriptCaptureRule, rule_id)
            assert r_db2 is not None
            assert r_db2.last_message_id == 150
            assert r_db2.window_active_until is None

        # 5) 随后增量从 150 承接推进至 200 且幂等无重复
        res_inc2 = await TranscriptCaptureService.run_incremental_capture(
            sf, rule_id=rule_id, trigger_source="scheduled", client=cli
        )
        assert res_inc2 is not None and res_inc2.last_message_id == 200
        async with sf() as db:
            all_ids = [
                m.telegram_message_id
                for m in (
                    await db.execute(
                        select(TranscriptMessage).where(TranscriptMessage.rule_id == rule_id)
                    )
                )
                .scalars()
                .all()
            ]
            assert len(all_ids) == len(set(all_ids))
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr01_active_window_backfill_does_not_skip_commands_or_bot_renewal(monkeypatch):
    """
    CR-01 R2 复审核心场景：
    #100 命中“天澜草原”，游标=100、活跃窗口余 10 分钟；
    定时拉取前手动回溯最近 5 条（恰好覆盖 #101~105，其中 #101~104 为窗口内短指令与换标题 Bot 播报，无关键词与引用）：
    回溯不得推进游标或破坏窗口；下一轮增量从 min_id=100 承接，完整采集 #101~104（含 Bot 续期），
    排除旧消息 #99 与窗口外闲聊 #105，且全程零重复。
    """
    engine, sf = await _make_db()
    user, acc, grp = await _seed_admin_account_group(sf)
    t0 = datetime(2026, 12, 26, 8, 0, 0, tzinfo=timezone.utc)

    msg_99 = _make_fake_tg_message(99, "旧闲聊不应入库", date=t0 - timedelta(minutes=30), sender_id=101)
    msg_100 = _make_fake_tg_message(100, ".天澜草原", date=t0, sender_id=102, sender_first_name="队长")
    # #101~104 均不含主关键词“天澜草原”，也无对 #100 的直接 reply_to
    msg_101 = _make_fake_tg_message(101, ".同行", date=t0 + timedelta(minutes=1), sender_id=103, sender_first_name="队友A")
    msg_102 = _make_fake_tg_message(102, ".潜行", date=t0 + timedelta(minutes=2), sender_id=104, sender_first_name="队友B")
    msg_103 = _make_fake_tg_message(
        103,
        "【以鼎收兽 第1/4回合】突兀圣兽咆哮，请选择 .闪避 / .稳心 / .封地",
        date=t0 + timedelta(minutes=8),
        sender_id=9001,
        sender_username="hantianzun1_bot",
        sender_first_name="凡人修仙Bot",
        is_bot=True,
    )
    # #104 位于 t0+11m，超过初始 10m 窗口，仅靠 #103 Bot 互动续期（+300s 至 t0+13m）保留
    msg_104 = _make_fake_tg_message(104, ".稳心", date=t0 + timedelta(minutes=11), sender_id=103, sender_first_name="队友A")
    # #105 位于续期窗口外（t0+40m），不得被误入
    msg_105 = _make_fake_tg_message(105, "窗口外无关闲聊", date=t0 + timedelta(minutes=40), sender_id=105)

    async def _fake_creds():
        return 123456, "fake_hash"

    monkeypatch.setattr(telethon_manager, "_resolve_api_credentials", _fake_creds)

    try:
        async with sf() as db:
            rule = await TranscriptCaptureService.create_rule(
                db,
                user.id,
                name="活跃窗口回溯交错规则",
                account_id=acc.id,
                group_id=grp.id,
                bot_identifier="hantianzun*_bot",
                keywords_text="天澜草原",
                context_before_count=0,
                context_after_seconds=600,
            )
            rule.last_message_id = 99
            await db.commit()
            rule_id = rule.id

        cli = TranscriptCaptureClient(page_delay_seconds=0)

        # 第 1 轮增量：仅出现 #100（命中“天澜草原”），游标推进至 100，窗口开启至 t0+10m
        tg_step1 = _FakeReadOnlyTelegramClient([msg_99, msg_100])
        monkeypatch.setattr(telethon_manager, "_create_client", lambda *a, **kw: tg_step1)
        res_step1 = await TranscriptCaptureService.run_incremental_capture(
            sf, rule_id=rule_id, trigger_source="scheduled", client=cli
        )
        assert res_step1 is not None and res_step1.last_message_id == 100
        assert res_step1.inserted_count == 1

        # 群内新产生 #101~105；在下轮定时增量前手动回溯最近 5 条（恰好为 #101~105）
        tg_step2 = _FakeReadOnlyTelegramClient([msg_99, msg_100, msg_101, msg_102, msg_103, msg_104, msg_105])
        monkeypatch.setattr(telethon_manager, "_create_client", lambda *a, **kw: tg_step2)

        res_bf = await TranscriptCaptureService.run_backfill_capture(
            sf, rule_id=rule_id, owner_user_id=user.id, mode="count", limit=5, client=cli
        )
        assert res_bf is not None and res_bf.status == "ok"
        assert res_bf.last_message_id == 100  # 绝不推进游标跳过 #101~104

        async with sf() as db:
            r_mid = await db.get(TranscriptCaptureRule, rule_id)
            assert r_mid is not None
            assert r_mid.last_message_id == 100
            assert r_mid.window_active_until is not None
            expected_win = t0 + timedelta(minutes=10)
            actual_win = (
                r_mid.window_active_until.replace(tzinfo=timezone.utc)
                if r_mid.window_active_until.tzinfo is None
                else r_mid.window_active_until.astimezone(timezone.utc)
            )
            assert actual_win == expected_win

        # 第 2 轮增量从 min_id=100 承接：完整捕获 #101~104（含 Bot 续期），排除 #99 与 #105，无重复
        res_inc2 = await TranscriptCaptureService.run_incremental_capture(
            sf, rule_id=rule_id, trigger_source="scheduled", client=cli
        )
        assert res_inc2 is not None and res_inc2.status == "ok"
        assert res_inc2.last_message_id == 105
        assert res_inc2.inserted_count == 4

        async with sf() as db:
            rows = (
                await db.execute(
                    select(TranscriptMessage)
                    .where(TranscriptMessage.rule_id == rule_id)
                    .order_by(TranscriptMessage.telegram_message_id.asc())
                )
            ).scalars().all()
            assert [r.telegram_message_id for r in rows] == [100, 101, 102, 103, 104]
            assert [r.text_content for r in rows[:3]] == [".天澜草原", ".同行", ".潜行"]
            assert rows[3].is_bot_message is True and "以鼎收兽" in rows[3].text_content
            assert rows[4].text_content == ".稳心"

            r_end = await db.get(TranscriptCaptureRule, rule_id)
            assert r_end is not None and r_end.window_active_until is not None
            renewed_win = (
                r_end.window_active_until.replace(tzinfo=timezone.utc)
                if r_end.window_active_until.tzinfo is None
                else r_end.window_active_until.astimezone(timezone.utc)
            )
            # #103 (t0+8m) Bot 续期 +300s = t0+13m
            assert renewed_win == t0 + timedelta(minutes=13)

        # 再次手动回溯（包含 #99~105）验证幂等无重复且 #99 旧消息不误入
        res_bf2 = await TranscriptCaptureService.run_backfill_capture(
            sf, rule_id=rule_id, owner_user_id=user.id, mode="count", limit=10, client=cli
        )
        assert res_bf2 is not None and res_bf2.last_message_id == 105
        async with sf() as db:
            rows_after = (
                await db.execute(
                    select(TranscriptMessage)
                    .where(TranscriptMessage.rule_id == rule_id)
                    .order_by(TranscriptMessage.telegram_message_id.asc())
                )
            ).scalars().all()
            assert [r.telegram_message_id for r in rows_after] == [100, 101, 102, 103, 104]
    finally:
        await engine.dispose()


# ==============================================================================
# CR-02: 存在历史禁跨群复用同一 rule_id & 删群后清空重绑重置源状态
# ==============================================================================


@pytest.mark.asyncio
async def test_cr02_prevent_cross_group_collision_and_reset_on_rebind():
    engine, sf = await _make_db()
    user, acc, grp_a = await _seed_admin_account_group(sf, group_name="群A", chat_id=-10011)
    async with sf() as db:
        grp_b = Group(
            owner_user_id=user.id,
            name="群B",
            chat_id=-10022,
            is_active=True,
        )
        db.add(grp_b)
        await db.commit()
        grp_b_id = grp_b.id

    try:
        async with sf() as db:
            rule = await TranscriptCaptureService.create_rule(
                db, user.id, name="防串群规则", account_id=acc.id, group_id=grp_a.id
            )
            rule.last_message_id = 500
            rule.window_active_until = datetime.now(timezone.utc) + timedelta(minutes=5)
            await db.flush()
            db.add(
                TranscriptMessage(
                    owner_user_id=user.id,
                    rule_id=rule.id,
                    group_id=grp_a.id,
                    chat_id=grp_a.chat_id,
                    telegram_message_id=100,
                    sender_id=7001,
                    sender_name="群A玩家",
                    is_bot_message=False,
                    text_content="群A消息100",
                    match_reason="all",
                    message_date=datetime.now(timezone.utc),
                )
            )
            await db.commit()
            rule_id = rule.id

        # 1) 存在历史实录时直接换绑群 B -> 必须被阻止，群 A 实录不被污染
        from app.services.transcript_capture_service import TranscriptCaptureError

        async with sf() as db:
            with pytest.raises(TranscriptCaptureError, match="禁止直接更换目标群组"):
                await TranscriptCaptureService.update_rule(
                    db, rule_id, user.id, {"group_id": grp_b_id}
                )

        # 2) 删除群 A（group_id 置 NULL，历史保留）后直接重绑群 B -> 仍被阻止
        async with sf() as db:
            await TranscriptCaptureService.detach_deleted_group(db, grp_a.id, user.id)
            await db.commit()

        async with sf() as db:
            with pytest.raises(TranscriptCaptureError, match="禁止直接更换目标群组"):
                await TranscriptCaptureService.update_rule(
                    db, rule_id, user.id, {"group_id": grp_b_id}
                )

        # 3) 清空该规则历史实录后再重绑群 B -> 允许重绑且必须彻底重置游标/窗口/冷却/快照名
        async with sf() as db:
            cleared = await TranscriptCaptureService.clear_messages(db, user.id, rule_id=rule_id)
            assert cleared == 1
            updated = await TranscriptCaptureService.update_rule(
                db, rule_id, user.id, {"group_id": grp_b_id, "is_active": True}
            )
            await db.commit()
            assert updated is not None
            assert updated.group_id == grp_b_id
            assert updated.group_name_snapshot == "群B"
            assert updated.last_message_id is None
            assert updated.window_active_until is None
            assert updated.cooldown_until is None
            assert updated.last_status == "idle"
    finally:
        await engine.dispose()


# ==============================================================================
# CR-03: 慢网络 I/O 交错并发删除/改配置/解绑 -> 丢弃旧回包、零孤儿、零跨 I/O 持库
# ==============================================================================


@pytest.mark.asyncio
async def test_cr03_slow_io_interleaved_with_delete_update_and_detach(monkeypatch):
    engine, sf_raw = await _make_db()
    sf = _TrackingSessionFactory(sf_raw)
    user, acc, grp = await _seed_admin_account_group(sf_raw)
    t0 = datetime.now(timezone.utc)

    async def _fake_creds():
        return 123456, "fake_hash"

    monkeypatch.setattr(telethon_manager, "_resolve_api_credentials", _fake_creds)

    class _GatedFakeClient(_FakeReadOnlyTelegramClient):
        def __init__(self, messages, *, entered: asyncio.Event, release: asyncio.Event, tracking_sf):
            super().__init__(messages, tracking_sf=tracking_sf)
            self._entered = entered
            self._release = release

        async def get_messages(self, entity, **kwargs):
            self._record_io()
            self._entered.set()
            await self._release.wait()
            return await super().get_messages(entity, **kwargs)

    try:
        cli = TranscriptCaptureClient(page_delay_seconds=0)

        # 场景 A：慢回溯 I/O 期间规则被删除 -> 旧回包丢弃，零孤儿 transcript_messages，I/O 期间活跃 DB Session=0
        async with sf_raw() as db:
            r_del = await TranscriptCaptureService.create_rule(
                db, user.id, name="I/O期间被删规则", account_id=acc.id, group_id=grp.id
            )
            await db.commit()
            r_del_id = r_del.id

        entered_a, release_a = asyncio.Event(), asyncio.Event()
        gated_a = _GatedFakeClient(
            [_make_fake_tg_message(3001, "不应成为孤儿", date=t0)],
            entered=entered_a,
            release=release_a,
            tracking_sf=sf,
        )
        monkeypatch.setattr(telethon_manager, "_create_client", lambda *a, **kw: gated_a)

        t_run_a = asyncio.create_task(
            TranscriptCaptureService.run_backfill_capture(
                sf, rule_id=r_del_id, owner_user_id=user.id, mode="count", limit=20, client=cli
            )
        )
        await entered_a.wait()
        assert sf.active_sessions == 0

        # 并发删除规则
        async with sf_raw() as db:
            assert await TranscriptCaptureService.delete_rule(db, r_del_id, user.id) is True
            await db.commit()

        release_a.set()
        res_a = await t_run_a
        assert res_a is not None and res_a.status == "stale_discarded"
        assert all(cnt == 0 for cnt in gated_a.active_sessions_during_io)
        async with sf_raw() as db:
            orphans = (
                await db.execute(select(TranscriptMessage).where(TranscriptMessage.rule_id == r_del_id))
            ).scalars().all()
            assert orphans == []

        # 场景 B：慢增量 I/O 期间规则关键词被修改 -> 旧回包丢弃，不写旧游标也不写旧消息
        async with sf_raw() as db:
            r_upd = await TranscriptCaptureService.create_rule(
                db, user.id, name="I/O期间被改规则", account_id=acc.id, group_id=grp.id, keywords_text="旧词"
            )
            r_upd.last_message_id = 100
            await db.commit()
            r_upd_id = r_upd.id

        entered_b, release_b = asyncio.Event(), asyncio.Event()
        gated_b = _GatedFakeClient(
            [_make_fake_tg_message(3101, "旧词命中消息", date=t0)],
            entered=entered_b,
            release=release_b,
            tracking_sf=sf,
        )
        monkeypatch.setattr(telethon_manager, "_create_client", lambda *a, **kw: gated_b)

        t_run_b = asyncio.create_task(
            TranscriptCaptureService.run_incremental_capture(
                sf, rule_id=r_upd_id, trigger_source="scheduled", client=cli
            )
        )
        await entered_b.wait()
        async with sf_raw() as db:
            await TranscriptCaptureService.update_rule(
                db, r_upd_id, user.id, {"keywords_text": "新词"}
            )
            await db.commit()

        release_b.set()
        res_b = await t_run_b
        assert res_b is not None and res_b.status == "stale_discarded"
        async with sf_raw() as db:
            r_upd_db = await db.get(TranscriptCaptureRule, r_upd_id)
            assert r_upd_db is not None and r_upd_db.last_message_id == 100
            msgs_b = (
                await db.execute(select(TranscriptMessage).where(TranscriptMessage.rule_id == r_upd_id))
            ).scalars().all()
            assert msgs_b == []

        # 场景 C：慢 I/O 期间关联账号被解绑（删号）-> 旧回包丢弃，不覆盖 paused_deleted_ref
        entered_c, release_c = asyncio.Event(), asyncio.Event()
        gated_c = _GatedFakeClient(
            [_make_fake_tg_message(3201, "新词命中消息", date=t0)],
            entered=entered_c,
            release=release_c,
            tracking_sf=sf,
        )
        monkeypatch.setattr(telethon_manager, "_create_client", lambda *a, **kw: gated_c)

        t_run_c = asyncio.create_task(
            TranscriptCaptureService.run_incremental_capture(
                sf, rule_id=r_upd_id, trigger_source="scheduled", client=cli
            )
        )
        await entered_c.wait()
        async with sf_raw() as db:
            await TranscriptCaptureService.detach_deleted_account(db, acc.id, user.id)
            await db.commit()

        release_c.set()
        res_c = await t_run_c
        assert res_c is not None and res_c.status == "stale_discarded"
        async with sf_raw() as db:
            r_c_db = await db.get(TranscriptCaptureRule, r_upd_id)
            assert r_c_db is not None
            assert r_c_db.is_active is False
            assert r_c_db.last_status == "paused_deleted_ref"
    finally:
        await engine.dispose()


# ==============================================================================
# CR-04 & CR-05: 禁用 flood_sleep_threshold、手动冷却拦截与恢复、连接异常/未授权/超时必断连
# ==============================================================================


@pytest.mark.asyncio
async def test_cr04_flood_threshold_zero_manual_cooldown_block_and_recovery(monkeypatch):
    engine, sf = await _make_db()
    user, acc, grp = await _seed_admin_account_group(sf)
    t0 = datetime.now(timezone.utc)

    flood_msgs = [
        _make_fake_tg_message(4000 + i, f"限流消息 {i}", date=t0 + timedelta(seconds=i))
        for i in range(130)
    ]
    flood_tg = _FakeReadOnlyTelegramClient(flood_msgs, flood_on_page=2, flood_seconds=45)

    async def _fake_creds():
        return 123456, "fake_hash"

    monkeypatch.setattr(telethon_manager, "_resolve_api_credentials", _fake_creds)
    monkeypatch.setattr(telethon_manager, "_create_client", lambda *a, **kw: flood_tg)

    try:
        async with sf() as db:
            rule = await TranscriptCaptureService.create_rule(
                db, user.id, name="CR04冷却测试", account_id=acc.id, group_id=grp.id
            )
            await db.commit()
            rule_id = rule.id

        cli = TranscriptCaptureClient(page_delay_seconds=0)
        # 若未禁用 flood_sleep_threshold=0，45s <= 60s 将触发 sleep 导致超时；禁用后应瞬间抛出并部分落盘 100 条
        res1 = await TranscriptCaptureService.run_backfill_capture(
            sf, rule_id=rule_id, owner_user_id=user.id, mode="count", limit=130, client=cli
        )
        assert flood_tg.flood_sleep_threshold == 0
        assert res1 is not None
        assert res1.status == "flood_wait" and res1.partial is True
        assert res1.inserted_count == 100
        assert res1.cooldown_until is not None

        calls_after_flood = len(flood_tg.get_messages_calls)
        # 冷却期内：手动增量、手动回溯、定时增量全部拦截且零 Telegram 请求
        res_man_inc = await TranscriptCaptureService.run_incremental_capture(
            sf, rule_id=rule_id, owner_user_id=user.id, trigger_source="manual", client=cli
        )
        res_man_bf = await TranscriptCaptureService.run_backfill_capture(
            sf, rule_id=rule_id, owner_user_id=user.id, mode="count", limit=20, client=cli
        )
        assert res_man_inc is not None and res_man_inc.status == "flood_wait" and res_man_inc.partial is False
        assert res_man_bf is not None and res_man_bf.status == "flood_wait" and res_man_bf.partial is False
        assert len(flood_tg.get_messages_calls) == calls_after_flood

        # 冷却期满后恢复正常拉取并清除 cooldown_until
        async with sf() as db:
            r_db = await db.get(TranscriptCaptureRule, rule_id)
            assert r_db is not None
            r_db.cooldown_until = datetime.now(timezone.utc) - timedelta(seconds=1)
            await db.commit()

        ok_tg = _FakeReadOnlyTelegramClient(flood_msgs)
        monkeypatch.setattr(telethon_manager, "_create_client", lambda *a, **kw: ok_tg)
        res_recover = await TranscriptCaptureService.run_backfill_capture(
            sf, rule_id=rule_id, owner_user_id=user.id, mode="count", limit=130, client=cli
        )
        assert res_recover is not None and res_recover.status == "ok" and res_recover.inserted_count == 30
        async with sf() as db:
            r_db2 = await db.get(TranscriptCaptureRule, rule_id)
            assert r_db2 is not None and r_db2.cooldown_until is None and r_db2.last_status == "ok"
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr05_disconnect_guaranteed_on_unauthorized_error_timeout_and_cancel(monkeypatch):
    from app.services.transcript_capture_client import TranscriptCaptureClientError

    async def _fake_creds():
        return 123456, "fake_hash"

    monkeypatch.setattr(telethon_manager, "_resolve_api_credentials", _fake_creds)
    enc_sess = encrypt_session("test-sess")
    grp_snap = GroupTargetSnapshot(id=1, name="测试群", chat_id=-1001, username=None, invite_link=None)
    cli = TranscriptCaptureClient(page_delay_seconds=0)

    # 1) 未授权（connect 成功但 is_user_authorized=False）-> 必须断连
    unauth_tg = _FakeReadOnlyTelegramClient([])

    async def _unauth():
        return False

    unauth_tg.is_user_authorized = _unauth  # type: ignore[method-assign]
    monkeypatch.setattr(telethon_manager, "_create_client", lambda *a, **kw: unauth_tg)
    with pytest.raises(TranscriptCaptureClientError, match="已失效或未登录"):
        await cli.fetch_latest_message_id(enc_sess, grp_snap)
    assert unauth_tg.disconnect_count == 1

    # 2) connect 超时取消 -> 必须断连
    slow_connect_tg = _FakeReadOnlyTelegramClient([], io_delay=2.0)
    monkeypatch.setattr(telethon_manager, "_create_client", lambda *a, **kw: slow_connect_tg)
    with pytest.raises(TranscriptCaptureClientError, match="超时"):
        await cli.fetch_messages_incremental(enc_sess, grp_snap, min_id=10, timeout_seconds=0.05)
    assert slow_connect_tg.disconnect_count == 1

    # 3) 外部 CancelledError 取消 -> 必须断连，且后续调用正常恢复
    cancel_tg = _FakeReadOnlyTelegramClient([], io_delay=2.0)
    monkeypatch.setattr(telethon_manager, "_create_client", lambda *a, **kw: cancel_tg)
    task = asyncio.create_task(cli.fetch_messages_backfill(enc_sess, grp_snap, mode="count", limit=10))
    await asyncio.sleep(0.03)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert cancel_tg.disconnect_count == 1

    # 4) 后续正常恢复
    healthy_tg = _FakeReadOnlyTelegramClient(
        [_make_fake_tg_message(5001, "恢复正常", date=datetime.now(timezone.utc))]
    )
    monkeypatch.setattr(telethon_manager, "_create_client", lambda *a, **kw: healthy_tg)
    latest_id, _, _ = await cli.fetch_latest_message_id(enc_sess, grp_snap)
    assert latest_id == 5001
    assert healthy_tg.disconnect_count == 1


@pytest.mark.asyncio
async def test_refresh_only_updates_archived_and_like_escape(monkeypatch):
    """验证活跃窗口回扫仅刷新已归档消息（不拉入无关旧消息）及搜索关键词 %/_ 按字面转义。"""
    engine, sf = await _make_db()
    user, acc, grp = await _seed_admin_account_group(sf)
    now = datetime.now(timezone.utc)

    try:
        async with sf() as db:
            rule = await TranscriptCaptureService.create_rule(
                db,
                user.id,
                name="回扫与转义测试",
                account_id=acc.id,
                group_id=grp.id,
                keywords_text="天澜草原",
            )
            rule.last_message_id = 600
            rule.window_active_until = now + timedelta(minutes=5)
            await db.flush()
            db.add(
                TranscriptMessage(
                    owner_user_id=user.id,
                    rule_id=rule.id,
                    group_id=grp.id,
                    telegram_message_id=599,
                    sender_id=9001,
                    sender_name="Bot",
                    is_bot_message=True,
                    text_content="【结算中...】",
                    match_reason="keyword_hit",
                    message_date=now - timedelta(seconds=30),
                )
            )
            await db.commit()
            rule_id = rule.id

        # 598 是未归档的窗口前无关旧消息；599 是已归档且刚被编辑的消息
        m598 = _make_fake_tg_message(598, "未归档的旧闲聊_100%", date=now - timedelta(hours=2))
        m599 = _make_fake_tg_message(
            599,
            "【结算完成】灵石+50%_bonus",
            date=now - timedelta(seconds=30),
            sender_id=9001,
            sender_username="hantianzun1_bot",
            is_bot=True,
            edit_date=now - timedelta(seconds=5),
        )
        fake_tg = _FakeReadOnlyTelegramClient([m598, m599])

        async def _fake_creds():
            return 123456, "fake_hash"

        monkeypatch.setattr(telethon_manager, "_resolve_api_credentials", _fake_creds)
        monkeypatch.setattr(telethon_manager, "_create_client", lambda *a, **kw: fake_tg)

        cli = TranscriptCaptureClient(page_delay_seconds=0)
        res = await TranscriptCaptureService.run_incremental_capture(
            sf, rule_id=rule_id, trigger_source="scheduled", client=cli
        )
        assert res is not None and res.status == "ok"
        assert res.inserted_count == 0 and res.updated_count == 1

        async with sf() as db:
            saved = (
                await db.execute(select(TranscriptMessage).where(TranscriptMessage.rule_id == rule_id))
            ).scalars().all()
            assert [m.telegram_message_id for m in saved] == [599]
            assert "50%_bonus" in saved[0].text_content

            # LIKE 通配符字面转义：搜索 "%_bonus" 命中，搜索 "___" 不应把所有 >=3 字消息误命中
            items_hit, total_hit = await TranscriptCaptureService.list_messages(
                db, user.id, rule_id=rule_id, keyword="%_bonus"
            )
            assert total_hit == 1 and items_hit[0].telegram_message_id == 599
            _, total_miss = await TranscriptCaptureService.list_messages(
                db, user.id, rule_id=rule_id, keyword="___"
            )
            assert total_miss == 0
    finally:
        await engine.dispose()


# ==============================================================================
# CR-08: 组合版本采集侧 _resolve_entity 异常传播（FloodWait 不回退+落冷却 / CancelledError 必断连+释放锁）
# ==============================================================================


@pytest.mark.asyncio
async def test_cr08_resolve_entity_floodwait_and_cancel_no_fallback_disconnect_and_unlock(
    monkeypatch,
):
    engine, sf_raw = await _make_db()
    sf = _TrackingSessionFactory(sf_raw)
    user, acc, grp = await _seed_admin_account_group(
        sf_raw,
        group_name="私有回退测试群",
        chat_id=-100777888,
        invite_link="https://t.me/+privateInviteHash",
    )
    t0 = datetime.now(timezone.utc)

    async def _fake_creds():
        return 123456, "fake_hash"

    business_lock_hits: list[str] = []

    def _forbidden_send_lock(*args, **kwargs):
        business_lock_hits.append("account_send_lock")
        raise AssertionError("禁止占用 account_send_lock")

    async def _forbidden_exclusive_lock(*args, **kwargs):
        business_lock_hits.append("acquire_locks")
        raise AssertionError("禁止占用 AccountLockService.acquire_locks")

    async def _forbidden_rate_limit(*args, **kwargs):
        business_lock_hits.append("rate_limiter")
        raise AssertionError("禁止消耗 RateLimiter")

    monkeypatch.setattr(telethon_manager, "_resolve_api_credentials", _fake_creds)
    monkeypatch.setattr(task_executor, "account_send_lock", _forbidden_send_lock)
    monkeypatch.setattr(
        AccountLockService, "acquire_locks", staticmethod(_forbidden_exclusive_lock)
    )
    monkeypatch.setattr(rate_limiter, "check_all", _forbidden_rate_limit)

    class _ResolveErrorClient(_FakeReadOnlyTelegramClient):
        def __init__(self, messages, *, mode: str, tracking_sf):
            super().__init__(messages, entity_id=-100777888, tracking_sf=tracking_sf)
            self._mode = mode
            self.get_entity_refs: list[object] = []

        async def get_entity(self, ref):
            self._record_io()
            self.get_entity_refs.append(ref)
            if self._mode == "flood" and ref == -100777888:
                exc = FloodWaitError(request=None, capture=45)
                exc.seconds = 45
                raise exc
            if self._mode == "cancel" and ref == -100777888:
                raise asyncio.CancelledError()
            if self._mode == "fallback_ok" and ref == -100777888:
                raise ValueError("not in local entity cache")
            return self.entity

    try:
        async with sf_raw() as db:
            rule = await TranscriptCaptureService.create_rule(
                db,
                user.id,
                name="CR08解析异常规则",
                account_id=acc.id,
                group_id=grp.id,
            )
            rule.last_message_id = 300
            await db.commit()
            rule_id = rule.id

        cli = TranscriptCaptureClient(page_delay_seconds=0)

        # 1) chat_id 抛 FloodWaitError(45)：绝不回退 username/invite_link、必断连、不推进游标、持久化冷却、零跨 I/O DB Session
        tg_flood = _ResolveErrorClient([], mode="flood", tracking_sf=sf)
        monkeypatch.setattr(telethon_manager, "_create_client", lambda *a, **kw: tg_flood)
        res_flood = await TranscriptCaptureService.run_incremental_capture(
            sf, rule_id=rule_id, owner_user_id=user.id, trigger_source="manual", client=cli
        )
        assert res_flood is not None
        assert res_flood.status == "flood_wait"
        assert res_flood.flood_wait_seconds == 45
        assert res_flood.cooldown_until is not None
        assert res_flood.last_message_id == 300
        assert tg_flood.get_entity_refs == [-100777888]
        assert tg_flood.disconnect_count == 1
        assert tg_flood.write_calls == []
        assert all(cnt == 0 for cnt in tg_flood.active_sessions_during_io)

        async with sf_raw() as db:
            r_db = await db.get(TranscriptCaptureRule, rule_id)
            assert r_db is not None
            assert r_db.last_message_id == 300
            assert r_db.last_status == "flood_wait"
            assert r_db.cooldown_until is not None
            # 清除冷却以便测试 CancelledError 分支
            r_db.cooldown_until = None
            await db.commit()

        # 2) chat_id 抛 CancelledError：绝不回退、必断连、向上传播、不推进游标、且正确释放按 rule_id 互斥锁
        tg_cancel = _ResolveErrorClient([], mode="cancel", tracking_sf=sf)
        monkeypatch.setattr(telethon_manager, "_create_client", lambda *a, **kw: tg_cancel)
        with pytest.raises(asyncio.CancelledError):
            await TranscriptCaptureService.run_incremental_capture(
                sf, rule_id=rule_id, owner_user_id=user.id, trigger_source="manual", client=cli
            )
        assert tg_cancel.get_entity_refs == [-100777888]
        assert tg_cancel.disconnect_count == 1
        assert all(cnt == 0 for cnt in tg_cancel.active_sessions_during_io)

        # 3) 锁已释放且普通异常仍可正常回退 username 并完成增量采集
        tg_ok = _ResolveErrorClient(
            [_make_fake_tg_message(301, "恢复成功消息", date=t0)],
            mode="fallback_ok",
            tracking_sf=sf,
        )
        monkeypatch.setattr(telethon_manager, "_create_client", lambda *a, **kw: tg_ok)
        res_ok = await TranscriptCaptureService.run_incremental_capture(
            sf, rule_id=rule_id, owner_user_id=user.id, trigger_source="manual", client=cli
        )
        assert res_ok is not None and res_ok.status == "ok"
        assert res_ok.inserted_count == 1 and res_ok.last_message_id == 301
        assert tg_ok.get_entity_refs == [-100777888, "xiuxian_test_group"]
        assert tg_ok.disconnect_count == 1
        assert business_lock_hits == []
        assert sf.active_sessions == 0
    finally:
        await engine.dispose()
