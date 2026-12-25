"""
专项单元测试与真实引擎联动测试：MessageEngine 私有群跨连接 InputPeer 实体缓存与失效自愈（AC01–AC11 / CR-01–CR-05）。
"""
import asyncio
from datetime import datetime, timezone
import sys
from types import SimpleNamespace
from typing import Any, Optional

from loguru import logger
import pytest
from sqlalchemy import select
from telethon import functions, types as tl_types
from telethon.errors import (
    ChannelInvalidError,
    ChannelPrivateError,
    ChatIdInvalidError,
    ChatWriteForbiddenError,
    FloodWaitError,
    InviteHashExpiredError,
    InviteHashInvalidError,
    PeerFloodError,
    PeerIdInvalidError,
    TopicDeletedError,
    UserBannedInChannelError,
)

from app.api.accounts import delete_account as api_delete_account
from app.api.groups import delete_group as api_delete_group, update_group as api_update_group
from app.core.config import get_settings
from app.models.account import Account, AccountStatus, AccountType
from app.models.admin_user import AdminUser
from app.models.group import Group
from app.models.playbook_run import PlaybookRunStatus
from app.models.playbook_run_step import PlaybookRunStep, PlaybookStepStatus
from app.schemas.group import GroupUpdate
from app.services.account_service import AccountService
import app.services.message_engine  # ensure module loaded
from app.services.message_engine import (
    MessageEngine,
    TelethonSendSession,
    message_engine as global_message_engine,
)
from app.workers import playbook_executor as pe_module
from app.workers.playbook_executor import PlaybookExecutor

from tests.test_playbook_generic_engine import (
    _assert_all_locks_released,
    _create_pb_from_dict,
    _make_db,
    _ok_send_lock,
)

me_module = sys.modules["app.services.message_engine"]


def _make_tl_channel(channel_id: int, access_hash: int, *, min_flag: bool = False) -> tl_types.Channel:
    return tl_types.Channel(
        id=channel_id,
        title=f"PrivateGroup-{channel_id}",
        photo=tl_types.ChatPhotoEmpty(),
        date=datetime(2026, 1, 1, tzinfo=timezone.utc),
        access_hash=access_hash,
        min=min_flag,
    )


def _make_tl_chat(chat_id: int) -> tl_types.Chat:
    return tl_types.Chat(
        id=chat_id,
        title=f"BasicChat-{chat_id}",
        photo=tl_types.ChatPhotoEmpty(),
        participants_count=5,
        date=datetime(2026, 1, 1, tzinfo=timezone.utc),
        version=1,
    )


def _make_tl_user(
    user_id: int,
    access_hash: int,
    *,
    is_self: bool = False,
    min_flag: bool = False,
) -> tl_types.User:
    return tl_types.User(
        id=user_id,
        access_hash=access_hash,
        is_self=is_self,
        min=min_flag,
        first_name="User",
    )


def _make_account(
    acc_id: int = 1,
    *,
    session_data: Optional[str] = "enc-session-token-A",
    name: str = "账号A",
    account_type: AccountType = AccountType.USER,
    is_active: bool = True,
) -> SimpleNamespace:
    return SimpleNamespace(
        id=acc_id,
        owner_user_id=1,
        name=name,
        phone=f"+861380000{acc_id:04d}",
        session_data=session_data,
        account_type=account_type,
        is_active=is_active,
        status=AccountStatus.ACTIVE,
        custom_vars_json="{}",
    )


def _make_group(
    group_id: int = 10,
    *,
    chat_id: Optional[int] = -100123456,
    username: Optional[str] = None,
    invite_link: Optional[str] = "https://t.me/+privateInviteSecret",
    name: str = "阴冥私有群",
) -> SimpleNamespace:
    return SimpleNamespace(
        id=group_id,
        owner_user_id=1,
        chat_id=chat_id,
        username=username,
        invite_link=invite_link,
        name=name,
        is_active=True,
    )


def _make_bot_msg(msg_id: int, text: str, *, reply_to_msg_id: Optional[int] = None, top_id: Optional[int] = None):
    sender = SimpleNamespace(id=999001, username="hantianzun_bot", bot=True)
    reply_to = None
    if reply_to_msg_id is not None or top_id is not None:
        reply_to = SimpleNamespace(
            reply_to_msg_id=reply_to_msg_id,
            reply_to_top_id=top_id,
            forum_topic=bool(top_id),
        )
    return SimpleNamespace(
        id=msg_id,
        text=text,
        message=text,
        date=datetime(2026, 12, 26, tzinfo=timezone.utc),
        from_id=tl_types.PeerUser(999001),
        sender=sender,
        sender_id=999001,
        reply_to=reply_to,
        entities=[],
    )


def _make_flood_wait(seconds: int = 107) -> FloodWaitError:
    err = FloodWaitError(request=None, capture=seconds)
    err.seconds = seconds
    return err


class _BaseFakeClient:
    def __init__(self, *, me_id: int = 50001):
        self.connected = True
        self.disconnected = False
        self.me_id = me_id
        self.get_entity_calls: list[Any] = []
        self.send_calls: list[tuple[Any, str]] = []
        self.req_calls: list[Any] = []
        self.get_messages_calls: list[tuple[Any, dict[str, Any]]] = []
        self._msg_seq = 100
        self.on_call: Optional[Any] = None

    def is_connected(self) -> bool:
        return self.connected

    async def disconnect(self) -> None:
        self.connected = False
        self.disconnected = True

    async def get_me(self):
        return SimpleNamespace(
            id=self.me_id,
            username=f"user_{self.me_id}",
            first_name="道友",
            last_name=None,
            usernames=[],
        )

    async def get_entity(self, ref: Any):
        self.get_entity_calls.append(ref)
        raise NotImplementedError

    async def send_message(self, entity: Any, content: str):
        self.send_calls.append((entity, content))
        self._msg_seq += 1
        return SimpleNamespace(id=self._msg_seq)

    async def __call__(self, req: Any):
        self.req_calls.append(req)
        if self.on_call is not None:
            return await self.on_call(req)
        self._msg_seq += 1
        return tl_types.UpdateShortSentMessage(
            id=self._msg_seq,
            pts=1,
            pts_count=1,
            date=datetime(2026, 12, 26, tzinfo=timezone.utc),
        )

    async def get_messages(self, entity: Any, **kwargs):
        self.get_messages_calls.append((entity, dict(kwargs)))
        return []


# =====================================================================
# AC01：私有群跨多次独立短连接冷启动与零增量目标解析（CR-05 分项计数）
# =====================================================================
@pytest.mark.asyncio
async def test_ac01_private_group_cross_session_zero_incremental_resolve(monkeypatch):
    engine = MessageEngine()
    acc = _make_account(1, session_data="sess-acc-1")
    grp = _make_group(10, chat_id=-100123456, username=None, invite_link="https://t.me/+yinming")

    entity_call_args: list[Any] = []
    send_peers: list[Any] = []
    get_msg_peers: list[Any] = []
    next_id = {"v": 200}

    class _ShortConnClient(_BaseFakeClient):
        async def get_entity(self, ref: Any):
            entity_call_args.append(ref)
            if ref == grp.chat_id:
                raise ValueError("Could not find the input entity for PeerChannel(channel_id=123456)")
            if ref == grp.invite_link:
                return _make_tl_channel(123456, 987654321)
            if isinstance(ref, str) and "bot" in ref.lower():
                return tl_types.User(id=999001, access_hash=555, bot=True, username="hantianzun_bot")
            raise AssertionError(f"Unexpected get_entity ref={ref!r}")

        async def send_message(self, entity: Any, content: str):
            send_peers.append(entity)
            next_id["v"] += 1
            return SimpleNamespace(id=next_id["v"])

        async def get_messages(self, entity: Any, **kwargs):
            get_msg_peers.append(entity)
            min_id = kwargs.get("min_id", 0)
            if min_id and min_id > 0:
                return [_make_bot_msg(min_id + 1, "已进入阴冥之地", reply_to_msg_id=min_id)]
            return [_make_bot_msg(150, "历史消息")]

    created_clients: list[_ShortConnClient] = []

    async def _fake_get_client(session_data):
        assert session_data == acc.session_data
        c = _ShortConnClient()
        created_clients.append(c)
        return c

    monkeypatch.setattr(me_module.telethon_manager, "get_client", _fake_get_client)

    # 1. 首次冷启动独立短连接 send()
    r1 = await engine.send(acc, grp, ".阴冥之地", max_retries=0)
    assert r1.success is True
    assert entity_call_args.count(grp.chat_id) == 1
    assert entity_call_args.count(grp.invite_link) == 1
    assert send_peers[-1] == tl_types.InputPeerChannel(123456, 987654321)

    # 2. 第 2 次独立短连接 send(max_retries=0)
    r2 = await engine.send(acc, grp, ".进入副本", max_retries=0)
    assert r2.success is True

    # 3. 第 3 次独立短连接 send_and_wait_reply(max_retries=0)
    r3 = await engine.send_and_wait_reply(
        acc,
        grp,
        ".查看状态",
        bot_identifier="hantianzun_bot",
        success_keywords=["阴冥之地"],
        timeout_seconds=1.0,
        poll_interval_seconds=0.05,
        max_retries=0,
    )
    assert r3.success is True and r3.status == "success"

    # 4. 第 4 次独立短连接 watch_human_verify()
    r4 = await engine.watch_human_verify(
        acc,
        grp,
        bot_identifier="hantianzun_bot",
        human_verify_keywords=["自证"],
        duration_seconds=0.05,
        poll_interval_seconds=0.02,
        after_message_id=300,
    )
    assert r4.success is True and r4.status == "completed"

    # 5. 第 5 次独立短连接 wait_for_bot_message()
    r5 = await engine.wait_for_bot_message(
        acc,
        grp,
        bot_identifier="hantianzun_bot",
        keywords=["阴冥之地"],
        duration_seconds=0.5,
        poll_interval_seconds=0.05,
        after_message_id=200,
    )
    assert r5.success is True and r5.status == "success"

    # 核验目标群解析严格仅有冷启动 1 次 chat_id + 1 次 invite_link，后续全部 0 增量
    assert len(created_clients) == 5
    assert entity_call_args.count(grp.chat_id) == 1
    assert entity_call_args.count(grp.invite_link) == 1
    assert all(p == tl_types.InputPeerChannel(123456, 987654321) for p in send_peers)
    assert all(p == tl_types.InputPeerChannel(123456, 987654321) for p in get_msg_peers)


# =====================================================================
# AC02：跨账号严格隔离与同 TelethonSendSession 账号归属防护（CR-01）
# =====================================================================
@pytest.mark.asyncio
async def test_ac02_account_isolation_and_session_ownership_guard(monkeypatch):
    engine = MessageEngine()
    acc_a = _make_account(1, session_data="sess-A", name="号A")
    acc_b = _make_account(2, session_data="sess-B", name="号B")
    grp = _make_group(10, chat_id=-100555, invite_link="https://t.me/+sharedPrivate")

    peers_by_session: dict[str, list[Any]] = {"sess-A": [], "sess-B": []}
    resolve_by_session: dict[str, int] = {"sess-A": 0, "sess-B": 0}

    async def _fake_get_client(session_data):
        c = _BaseFakeClient(me_id=1001 if session_data == "sess-A" else 2002)

        async def _get_entity(ref):
            resolve_by_session[session_data] += 1
            if ref == grp.chat_id:
                raise ValueError("Could not find the input entity")
            return _make_tl_channel(555, 111 if session_data == "sess-A" else 222)

        async def _send_message(entity, content):
            peers_by_session[session_data].append(entity)
            return SimpleNamespace(id=10)

        c.get_entity = _get_entity
        c.send_message = _send_message
        return c

    monkeypatch.setattr(me_module.telethon_manager, "get_client", _fake_get_client)

    # 1. 账号 A/B 同群各自缓存专属 access_hash，零串号
    assert (await engine.send(acc_a, grp, "A1", max_retries=0)).success
    assert (await engine.send(acc_b, grp, "B1", max_retries=0)).success
    assert (await engine.send(acc_a, grp, "A2", max_retries=0)).success
    assert (await engine.send(acc_b, grp, "B2", max_retries=0)).success

    assert peers_by_session["sess-A"] == [
        tl_types.InputPeerChannel(555, 111),
        tl_types.InputPeerChannel(555, 111),
    ]
    assert peers_by_session["sess-B"] == [
        tl_types.InputPeerChannel(555, 222),
        tl_types.InputPeerChannel(555, 222),
    ]
    assert resolve_by_session["sess-A"] == 2  # chat_id miss + invite_link hit
    assert resolve_by_session["sess-B"] == 2

    # 2. 跨账号复用 TelethonSendSession：4 个业务入口一律拒绝、0 解析、0 串写 B 缓存
    engine.clear_entity_cache()
    client_a = _BaseFakeClient(me_id=1001)
    client_a_calls = {"entity": 0, "send": 0, "msgs": 0}

    async def _forbid_entity(ref):
        client_a_calls["entity"] += 1
        return _make_tl_channel(555, 111)

    async def _forbid_send(entity, content):
        client_a_calls["send"] += 1
        return SimpleNamespace(id=11)

    async def _forbid_msgs(entity, **kwargs):
        client_a_calls["msgs"] += 1
        return []

    client_a.get_entity = _forbid_entity
    client_a.send_message = _forbid_send
    client_a.get_messages = _forbid_msgs

    sess_a = TelethonSendSession(account=acc_a, client=client_a)
    res_send = await engine.send(acc_b, grp, "cross", max_retries=1, session=sess_a)
    assert res_send.success is False
    assert "归属不匹配" in (res_send.error or "")

    res_sawr = await engine.send_and_wait_reply(
        acc_b, grp, "cross", timeout_seconds=0.5, session=sess_a
    )
    assert res_sawr.success is False and res_sawr.status == "send_failed"
    assert "归属不匹配" in (res_sawr.error or "")

    res_watch = await engine.watch_human_verify(
        acc_b,
        grp,
        human_verify_keywords=["自证"],
        duration_seconds=0.1,
        session=sess_a,
    )
    assert res_watch.success is False and res_watch.status == "failure"
    assert "归属不匹配" in (res_watch.error or "")

    res_wait = await engine.wait_for_bot_message(
        acc_b, grp, keywords=["ok"], duration_seconds=0.1, session=sess_a
    )
    assert res_wait.success is False and res_wait.status == "failure"
    assert "归属不匹配" in (res_wait.error or "")

    assert client_a_calls == {"entity": 0, "send": 0, "msgs": 0}
    assert (acc_b.id, grp.id) not in engine._entity_cache


# =====================================================================
# AC03：论坛群 topic_id 原子联合缓存（成功复用 + 失败不写半成品）
# =====================================================================
@pytest.mark.asyncio
async def test_ac03_forum_topic_atomic_cache(monkeypatch):
    engine = MessageEngine()
    acc = _make_account(1, session_data="sess-forum")
    grp_ok = _make_group(20, chat_id=-100888, invite_link="https://t.me/c/888/77")
    grp_bad = _make_group(21, chat_id=-100889, invite_link="https://t.me/c/889/99")

    entity_calls = {"n": 0}
    topic_msg_calls = {"n": 0}
    sent_reqs: list[Any] = []
    poll_calls: list[tuple[Any, dict[str, Any]]] = []
    sent_seq = {"v": 500}

    async def _fake_get_client(_sess):
        c = _BaseFakeClient()

        async def _get_entity(ref):
            entity_calls["n"] += 1
            if ref == -100888:
                return _make_tl_channel(888, 777777)
            if ref == -100889:
                return _make_tl_channel(889, 888888)
            raise AssertionError(ref)

        async def _get_messages(entity, **kwargs):
            if "ids" in kwargs:
                topic_msg_calls["n"] += 1
                if kwargs["ids"] == 77:
                    return SimpleNamespace(
                        id=77,
                        reply_to=None,
                        action=tl_types.MessageActionTopicCreate(title="副本区", icon_color=0),
                    )
                if kwargs["ids"] == 99:
                    # 非论坛主题消息 -> _resolve_topic_id 抛 ValueError
                    return SimpleNamespace(id=99, reply_to=None, action=None)
            poll_calls.append((entity, dict(kwargs)))
            min_id = kwargs.get("min_id", 0)
            if min_id and min_id > 0:
                return [
                    _make_bot_msg(
                        min_id + 1,
                        "论坛主题回复成功",
                        reply_to_msg_id=min_id,
                        top_id=77,
                    )
                ]
            return [_make_bot_msg(400, "old", top_id=77)]

        async def _call(req):
            sent_reqs.append(req)
            sent_seq["v"] += 1
            return tl_types.UpdateShortSentMessage(
                id=sent_seq["v"], pts=1, pts_count=1, date=datetime(2026, 12, 26, tzinfo=timezone.utc)
            )

        c.get_entity = _get_entity
        c.get_messages = _get_messages
        c.on_call = _call
        return c

    monkeypatch.setattr(me_module.telethon_manager, "get_client", _fake_get_client)

    # 1. 正常论坛主题群跨 4 次独立短连接（2 次 send + wait_for_bot_message + send_and_wait_reply）：仅首次解析实体与 topic_id
    r1 = await engine.send(acc, grp_ok, "hello topic 1", max_retries=0)
    r2 = await engine.send(acc, grp_ok, "hello topic 2", max_retries=0)
    r3 = await engine.wait_for_bot_message(
        acc,
        grp_ok,
        keywords=["论坛主题回复成功"],
        duration_seconds=0.5,
        poll_interval_seconds=0.05,
        after_message_id=502,
    )
    r4 = await engine.send_and_wait_reply(
        acc,
        grp_ok,
        "hello topic 3",
        success_keywords=["论坛主题回复成功"],
        timeout_seconds=1.0,
        poll_interval_seconds=0.05,
        max_retries=0,
    )
    assert r1.success and r2.success
    assert r3.success and r3.status == "success"
    assert r4.success and r4.status == "success"
    assert entity_calls["n"] == 1
    assert topic_msg_calls["n"] == 1
    assert len(sent_reqs) == 3
    assert all(req.peer == tl_types.InputPeerChannel(888, 777777) for req in sent_reqs)
    assert all(req.reply_to.top_msg_id == 77 for req in sent_reqs)
    topic_poll_calls = [(e, kw) for e, kw in poll_calls if kw.get("reply_to") == 77]
    assert len(topic_poll_calls) >= 2
    assert all(e == tl_types.InputPeerChannel(888, 777777) for e, _ in topic_poll_calls)

    # 2. _resolve_topic_id 失败时绝不写入半成品条目
    r_bad = await engine.send(acc, grp_bad, "hello bad topic", max_retries=0)
    assert r_bad.success is False
    assert (acc.id, grp_bad.id) not in engine._entity_cache


# =====================================================================
# AC04：群字段/会话指纹变化、空批次首用新凭据与同 session 内变更（CR-01）
# =====================================================================
@pytest.mark.asyncio
async def test_ac04_fingerprint_invalidation_and_empty_batch_rebind(monkeypatch):
    engine = MessageEngine()
    log_records: list[str] = []
    sink_id = logger.add(lambda msg: log_records.append(str(msg)), level="DEBUG")
    try:
        secret_v1 = "SUPER_SECRET_FERNET_SESSION_V1_XYZ"
        secret_v2 = "SUPER_SECRET_FERNET_SESSION_V2_ABC"
        acc = _make_account(1, session_data=secret_v1)
        grp = _make_group(30, chat_id=-100300, username="OldUser", invite_link="https://t.me/+inv1")

        hash_seq = {"v": 1000}
        resolve_count = {"n": 0}
        used_sessions: list[Any] = []

        async def _fake_get_client(session_data):
            used_sessions.append(session_data)
            if not session_data:
                return None
            c = _BaseFakeClient()

            async def _get_entity(ref):
                resolve_count["n"] += 1
                hash_seq["v"] += 1
                return _make_tl_channel(300, hash_seq["v"])

            async def _get_messages(entity, **kwargs):
                if "ids" in kwargs and isinstance(kwargs["ids"], int):
                    return SimpleNamespace(
                        id=kwargs["ids"],
                        reply_to=None,
                        action=tl_types.MessageActionTopicCreate(title="T", icon_color=0),
                    )
                min_id = kwargs.get("min_id", 0)
                if min_id > 0:
                    return [_make_bot_msg(min_id + 1, "OK_REPLY", reply_to_msg_id=min_id)]
                return [_make_bot_msg(50, "init")]

            c.get_entity = _get_entity
            c.get_messages = _get_messages
            return c

        monkeypatch.setattr(me_module.telethon_manager, "get_client", _fake_get_client)

        # 1. 跨连接逐项变更 chat_id / username / invite_link / session_data 均触发失效重解析
        assert (await engine.send(acc, grp, "m0", max_retries=0)).success
        assert resolve_count["n"] == 1
        assert (await engine.send(acc, grp, "m0-hit", max_retries=0)).success
        assert resolve_count["n"] == 1  # 命中缓存

        grp.chat_id = -100301
        assert (await engine.send(acc, grp, "m1", max_retries=0)).success
        assert resolve_count["n"] == 2

        grp.username = "NewUser"
        assert (await engine.send(acc, grp, "m2", max_retries=0)).success
        assert resolve_count["n"] == 3

        grp.invite_link = "https://t.me/+inv2"
        assert (await engine.send(acc, grp, "m3", max_retries=0)).success
        assert resolve_count["n"] == 4

        acc.session_data = secret_v2
        assert (await engine.send(acc, grp, "m4", max_retries=0)).success
        assert resolve_count["n"] == 5

        # 严禁任何日志暴露明文/密文 session_data
        combined_logs = "\n".join(log_records)
        assert secret_v1 not in combined_logs
        assert secret_v2 not in combined_logs

        # 2. CR-01 核心：空 batch_session 双对象首发普通 send 与交互 send_and_wait_reply（含预采）
        engine.clear_entity_cache()
        used_sessions.clear()
        acc_old = _make_account(1, session_data="OLD_STALE_CRED")
        acc_new = _make_account(1, session_data="NEW_FRESH_CRED")
        grp_batch = _make_group(31, chat_id=-100310, invite_link="https://t.me/+batch")

        # 2a. 空批次普通首发
        async with engine.batch_session(acc_old) as batch_sess:
            assert batch_sess.client is None and batch_sess.resolved_targets == {}
            res_plain = await engine.send(acc_new, grp_batch, "plain first", max_retries=0, session=batch_sess)
            assert res_plain.success is True
        assert used_sessions == ["NEW_FRESH_CRED"]
        entry_after_plain = engine._entity_cache[(1, 31)]
        assert entry_after_plain.session_fingerprint == engine._build_session_fingerprint(acc_new)
        # 用 acc_new 独立短连接直接命中，0 重解析；用 acc_old 不会误命中
        before_res = resolve_count["n"]
        assert (await engine.send(acc_new, grp_batch, "plain second", max_retries=0)).success
        assert resolve_count["n"] == before_res

        # 2b. 空批次交互预采 + 发送 + 轮询
        engine.clear_entity_cache()
        used_sessions.clear()
        async with engine.batch_session(acc_old) as batch_sess_i:
            assert batch_sess_i.client is None and batch_sess_i.resolved_targets == {}
            res_inter = await engine.send_and_wait_reply(
                acc_new,
                grp_batch,
                ".interactive",
                success_keywords=["OK_REPLY"],
                timeout_seconds=1.0,
                poll_interval_seconds=0.05,
                max_retries=0,
                session=batch_sess_i,
            )
            assert res_inter.success is True and res_inter.status == "success"
        assert used_sessions == ["NEW_FRESH_CRED"]
        assert engine._entity_cache[(1, 31)].session_fingerprint == engine._build_session_fingerprint(acc_new)

        # 2c. 空批次新凭据清空为 None：绝不以旧凭据建连
        used_sessions.clear()
        acc_cleared = _make_account(1, session_data=None)
        async with engine.batch_session(acc_old) as batch_sess_nil:
            res_nil = await engine.send(acc_cleared, grp_batch, "nil", max_retries=0, session=batch_sess_nil)
            assert res_nil.success is False
            assert "Account not authorized" in (res_nil.error or "")
        assert used_sessions == [None]

        # 3. 已建连同 session 内换 session_data（含清空）与换群主题链接
        engine.clear_entity_cache()
        used_sessions.clear()
        grp_topic = _make_group(32, chat_id=-100320, invite_link="https://t.me/c/320/77")
        acc_live = _make_account(1, session_data="LIVE_SESS_1")
        sent_topics: list[int] = []
        created_live_clients: list[_BaseFakeClient] = []

        async def _fake_get_live_client(session_data):
            used_sessions.append(session_data)
            if not session_data:
                return None
            c = _BaseFakeClient()
            created_live_clients.append(c)

            async def _get_entity(ref):
                return _make_tl_channel(320, 4444)

            async def _get_messages(entity, **kwargs):
                if "ids" in kwargs and isinstance(kwargs["ids"], int):
                    return SimpleNamespace(
                        id=kwargs["ids"],
                        reply_to=None,
                        action=tl_types.MessageActionTopicCreate(title="Topic", icon_color=0),
                    )
                return []

            async def _call(req):
                sent_topics.append(req.reply_to.top_msg_id)
                return tl_types.UpdateShortSentMessage(
                    id=600 + len(sent_topics),
                    pts=1,
                    pts_count=1,
                    date=datetime(2026, 12, 26, tzinfo=timezone.utc),
                )

            c.get_entity = _get_entity
            c.get_messages = _get_messages
            c.on_call = _call
            return c

        monkeypatch.setattr(me_module.telethon_manager, "get_client", _fake_get_live_client)

        async with engine.batch_session(acc_live) as live_sess:
            assert (await engine.send(acc_live, grp_topic, "t1", max_retries=0, session=live_sess)).success
            assert sent_topics == [77]
            first_client = created_live_clients[0]

            # 同 session 内改群主题链接 -> 立即失效会话内旧 topic_id=77，改发 88
            grp_topic.invite_link = "https://t.me/c/320/88"
            assert (await engine.send(acc_live, grp_topic, "t2", max_retries=0, session=live_sess)).success
            assert sent_topics == [77, 88]
            assert first_client.disconnected is False  # 同凭据不重连

            # 同 session 内换凭据 -> reset 断开旧连接并新建连接
            acc_live.session_data = "LIVE_SESS_2"
            assert (await engine.send(acc_live, grp_topic, "t3", max_retries=0, session=live_sess)).success
            assert first_client.disconnected is True
            assert used_sessions == ["LIVE_SESS_1", "LIVE_SESS_2"]

            # 同 session 内清空凭据为 None -> reset 断开当前连接并规范失败，不沿用旧连接
            second_client = created_live_clients[1]
            acc_live.session_data = None
            res_after_logout = await engine.send(acc_live, grp_topic, "t4", max_retries=0, session=live_sess)
            assert second_client.disconnected is True
            assert res_after_logout.success is False
            assert "Account not authorized" in (res_after_logout.error or "")
    finally:
        logger.remove(sink_id)


# =====================================================================
# AC05：缓存失效单次自愈与耗尽即止（含 PlaybookExecutor pre_watch/retry_watch）
# =====================================================================
@pytest.mark.asyncio
async def test_ac05_self_heal_recovery_and_exhaustion_all_paths(monkeypatch):
    # --- 1. send(max_retries=0) & send(max_retries=3) 普通群与论坛主题：恢复组 + 持续失效组 ---
    engine = MessageEngine()
    acc = _make_account(1, session_data="sess-heal")
    grp = _make_group(40, chat_id=-100400, invite_link="https://t.me/+heal")
    engine._set_cached_target_entity(acc, grp, tl_types.InputPeerChannel(400, 111), None)

    state = {"resolves": 0, "sends": 0, "mode": "recover"}

    async def _fake_get_client(_sess):
        c = _BaseFakeClient()

        async def _get_entity(ref):
            if ref == grp.chat_id:
                raise ValueError("Could not find the input entity")
            state["resolves"] += 1
            return _make_tl_channel(400, 222 if state["mode"] == "recover" else 333)

        async def _send_message(entity, content):
            state["sends"] += 1
            if state["mode"] == "recover" and entity.access_hash == 111:
                raise ChannelInvalidError(request=None)
            if state["mode"] == "persist":
                raise ChannelInvalidError(request=None)
            return SimpleNamespace(id=701)

        c.get_entity = _get_entity
        c.send_message = _send_message
        return c

    monkeypatch.setattr(me_module.telethon_manager, "get_client", _fake_get_client)

    # 1a. max_retries=0 命中缓存首次失效 -> 单次自愈成功
    res_rec = await engine.send(acc, grp, "heal-ok", max_retries=0)
    assert res_rec.success is True and res_rec.message_id == 701
    assert state["resolves"] == 1 and state["sends"] == 2
    assert engine._entity_cache[(1, 40)].input_peer.access_hash == 222

    # 1b. max_retries=3 持续失效 -> 重解析 <=1、发送 <=2（绝不落入普通重试循环），且无效新条目已驱逐
    state.update({"resolves": 0, "sends": 0, "mode": "persist"})
    res_per = await engine.send(acc, grp, "heal-fail", max_retries=3)
    assert res_per.success is False
    assert state["resolves"] == 1
    assert state["sends"] == 2
    assert (1, 40) not in engine._entity_cache

    # 1c. 论坛主题发送 TopicDeletedError 恢复与持续失效
    grp_forum = _make_group(41, chat_id=-100401, invite_link="https://t.me/c/401/55")
    engine._set_cached_target_entity(acc, grp_forum, tl_types.InputPeerChannel(401, 500), 55)
    forum_state = {"resolves": 0, "calls": 0, "mode": "recover"}

    async def _fake_forum_client(_sess):
        c = _BaseFakeClient()

        async def _get_entity(ref):
            forum_state["resolves"] += 1
            return _make_tl_channel(401, 501)

        async def _get_messages(entity, **kwargs):
            return SimpleNamespace(
                id=56,
                reply_to=SimpleNamespace(forum_topic=True, reply_to_top_id=56, reply_to_msg_id=56),
                action=None,
            )

        async def _call(req):
            forum_state["calls"] += 1
            if forum_state["mode"] == "recover" and req.reply_to.top_msg_id == 55:
                raise TopicDeletedError(request=None)
            if forum_state["mode"] == "persist":
                raise TopicDeletedError(request=None)
            return tl_types.UpdateShortSentMessage(
                id=702, pts=1, pts_count=1, date=datetime(2026, 12, 26, tzinfo=timezone.utc)
            )

        c.get_entity = _get_entity
        c.get_messages = _get_messages
        c.on_call = _call
        return c

    monkeypatch.setattr(me_module.telethon_manager, "get_client", _fake_forum_client)
    assert (await engine.send(acc, grp_forum, "forum-heal", max_retries=0)).success
    assert forum_state["resolves"] == 1 and forum_state["calls"] == 2
    assert engine._entity_cache[(1, 41)].topic_id == 56

    forum_state.update({"resolves": 0, "calls": 0, "mode": "persist"})
    r_fp = await engine.send(acc, grp_forum, "forum-fail", max_retries=3)
    assert r_fp.success is False
    assert forum_state["resolves"] == 1 and forum_state["calls"] == 2
    assert (1, 41) not in engine._entity_cache

    # --- 2. send_and_wait_reply 预采段恢复 + 持续失效（0 次正式发送 & 驱逐无效条目） ---
    grp_pre = _make_group(42, chat_id=-100402, invite_link="https://t.me/+pre")
    engine._set_cached_target_entity(acc, grp_pre, tl_types.InputPeerChannel(402, 111), None)
    pre_state = {"resolves": 0, "sends": 0, "fetches": 0, "mode": "recover"}

    async def _fake_pre_client(_sess):
        c = _BaseFakeClient()

        async def _get_entity(ref):
            if ref == grp_pre.chat_id:
                raise ValueError("Could not find the input entity")
            pre_state["resolves"] += 1
            return _make_tl_channel(402, 222)

        async def _send_message(entity, content):
            pre_state["sends"] += 1
            return SimpleNamespace(id=800)

        async def _get_messages(entity, **kwargs):
            pre_state["fetches"] += 1
            if pre_state["mode"] == "recover":
                if entity.access_hash == 111:
                    raise ChannelPrivateError(request=None)
                if kwargs.get("min_id", 0) > 0:
                    return [_make_bot_msg(801, "ok", reply_to_msg_id=800)]
                return [_make_bot_msg(799, "base")]
            raise ChannelPrivateError(request=None)

        c.get_entity = _get_entity
        c.send_message = _send_message
        c.get_messages = _get_messages
        return c

    monkeypatch.setattr(me_module.telethon_manager, "get_client", _fake_pre_client)
    res_pre_ok = await engine.send_and_wait_reply(
        acc, grp_pre, ".cmd", success_keywords=["ok"], timeout_seconds=1.0, poll_interval_seconds=0.05, max_retries=0
    )
    assert res_pre_ok.success is True and res_pre_ok.status == "success"
    assert pre_state["resolves"] == 1 and pre_state["sends"] == 1

    pre_state.update({"resolves": 0, "sends": 0, "fetches": 0, "mode": "persist"})
    res_pre_fail = await engine.send_and_wait_reply(
        acc, grp_pre, ".cmd", success_keywords=["ok"], timeout_seconds=1.0, max_retries=0
    )
    assert res_pre_fail.success is False and res_pre_fail.status == "send_failed"
    assert pre_state["sends"] == 0  # 预采持续失败绝不进入正式发信
    assert pre_state["resolves"] == 1
    assert pre_state["fetches"] == 2
    assert (1, 42) not in engine._entity_cache

    # --- 3a. send_and_wait_reply 主分页 (_poll_paginated_messages) 定向注错（无 recheck_message_ids） ---
    grp_poll_main = _make_group(43, chat_id=-100403, invite_link="https://t.me/+poll-main")
    engine._set_cached_target_entity(acc, grp_poll_main, tl_types.InputPeerChannel(403, 111), None)
    poll_main_state = {"resolves": 0, "mode": "recover", "triggers": []}

    async def _fake_poll_main_client(_sess):
        c = _BaseFakeClient()

        async def _get_entity(ref):
            if ref == grp_poll_main.chat_id:
                raise ValueError("Could not find the input entity")
            poll_main_state["resolves"] += 1
            return _make_tl_channel(403, 222)

        async def _send_message(entity, content):
            return SimpleNamespace(id=810)

        async def _get_messages(entity, **kwargs):
            assert "ids" not in kwargs
            if kwargs.get("min_id", 0) == 0:
                return [_make_bot_msg(800, "old")]
            if poll_main_state["mode"] == "recover" and entity.access_hash == 111:
                poll_main_state["triggers"].append("main_poll")
                raise ChannelInvalidError(request=None)
            if poll_main_state["mode"] == "persist":
                poll_main_state["triggers"].append("main_poll")
                raise ChannelInvalidError(request=None)
            return [_make_bot_msg(811, "主分页恢复成功", reply_to_msg_id=810)]

        c.get_entity = _get_entity
        c.send_message = _send_message
        c.get_messages = _get_messages
        return c

    monkeypatch.setattr(me_module.telethon_manager, "get_client", _fake_poll_main_client)
    res_pm_ok = await engine.send_and_wait_reply(
        acc,
        grp_poll_main,
        ".go",
        success_keywords=["主分页恢复成功"],
        timeout_seconds=1.0,
        poll_interval_seconds=0.05,
        max_retries=0,
    )
    assert res_pm_ok.success is True and res_pm_ok.status == "success"
    assert poll_main_state["triggers"] == ["main_poll"]
    assert poll_main_state["resolves"] == 1
    assert engine._entity_cache[(1, 43)].input_peer.access_hash == 222

    poll_main_state.update({"resolves": 0, "mode": "persist", "triggers": []})
    res_pm_fail = await engine.send_and_wait_reply(
        acc,
        grp_poll_main,
        ".go",
        success_keywords=["主分页恢复成功"],
        timeout_seconds=1.0,
        poll_interval_seconds=0.05,
        max_retries=0,
    )
    assert res_pm_fail.success is False and res_pm_fail.status == "failure"
    assert poll_main_state["triggers"] == ["main_poll", "main_poll"]
    assert poll_main_state["resolves"] == 1
    assert (1, 43) not in engine._entity_cache

    # --- 3b. send_and_wait_reply 按 ID 复查 (_fetch_messages_by_ids) 定向注错 ---
    grp_poll_rc = _make_group(430, chat_id=-100430, invite_link="https://t.me/+poll-rc")
    engine._set_cached_target_entity(acc, grp_poll_rc, tl_types.InputPeerChannel(430, 111), None)
    poll_rc_state = {"resolves": 0, "mode": "recover", "triggers": []}

    async def _fake_poll_rc_client(_sess):
        c = _BaseFakeClient()

        async def _get_entity(ref):
            if ref == grp_poll_rc.chat_id:
                raise ValueError("Could not find the input entity")
            poll_rc_state["resolves"] += 1
            return _make_tl_channel(430, 222)

        async def _send_message(entity, content):
            return SimpleNamespace(id=810)

        async def _get_messages(entity, **kwargs):
            if "ids" in kwargs:
                if poll_rc_state["mode"] == "recover" and entity.access_hash == 111:
                    poll_rc_state["triggers"].append("recheck_ids")
                    raise PeerIdInvalidError(request=None)
                if poll_rc_state["mode"] == "persist":
                    poll_rc_state["triggers"].append("recheck_ids")
                    raise PeerIdInvalidError(request=None)
                return [_make_bot_msg(805, "复查恢复成功", reply_to_msg_id=810)]
            if kwargs.get("min_id", 0) == 0:
                return [_make_bot_msg(800, "old")]
            return [_make_bot_msg(811, "复查恢复成功", reply_to_msg_id=810)]

        c.get_entity = _get_entity
        c.send_message = _send_message
        c.get_messages = _get_messages
        return c

    monkeypatch.setattr(me_module.telethon_manager, "get_client", _fake_poll_rc_client)
    res_rc_ok = await engine.send_and_wait_reply(
        acc,
        grp_poll_rc,
        ".go",
        success_keywords=["复查恢复成功"],
        recheck_message_ids={805},
        timeout_seconds=1.0,
        poll_interval_seconds=0.05,
        max_retries=0,
    )
    assert res_rc_ok.success is True and res_rc_ok.status == "success"
    assert poll_rc_state["triggers"] == ["recheck_ids"]
    assert poll_rc_state["resolves"] == 1
    assert engine._entity_cache[(1, 430)].input_peer.access_hash == 222

    poll_rc_state.update({"resolves": 0, "mode": "persist", "triggers": []})
    res_rc_fail = await engine.send_and_wait_reply(
        acc,
        grp_poll_rc,
        ".go",
        success_keywords=["复查恢复成功"],
        recheck_message_ids={805},
        timeout_seconds=1.0,
        poll_interval_seconds=0.05,
        max_retries=0,
    )
    assert res_rc_fail.success is False and res_rc_fail.status == "failure"
    assert poll_rc_state["triggers"] == ["recheck_ids", "recheck_ids"]
    assert poll_rc_state["resolves"] == 1
    assert (1, 430) not in engine._entity_cache

    # --- 4. wait_for_bot_message 基线 / 主分页 / 按 ID 复查 三处分别定向注错（恢复 + 耗尽） ---
    # 4a. 基线 (_fetch_recent_messages, after_message_id=None)
    grp_wait_base = _make_group(44, chat_id=-100404, invite_link="https://t.me/+wait-base")
    engine._set_cached_target_entity(acc, grp_wait_base, tl_types.InputPeerChannel(404, 111), None)
    wb_state = {"resolves": 0, "mode": "recover", "triggers": []}

    async def _fake_wb_client(_sess):
        c = _BaseFakeClient()

        async def _get_entity(ref):
            if ref == grp_wait_base.chat_id:
                raise ValueError("Could not find the input entity")
            wb_state["resolves"] += 1
            return _make_tl_channel(404, 222)

        async def _get_messages(entity, **kwargs):
            if kwargs.get("min_id", 0) == 0 and "ids" not in kwargs:
                if wb_state["mode"] == "recover" and entity.access_hash == 111:
                    wb_state["triggers"].append("baseline")
                    raise ChatIdInvalidError(request=None)
                if wb_state["mode"] == "persist":
                    wb_state["triggers"].append("baseline")
                    raise ChatIdInvalidError(request=None)
                return [_make_bot_msg(900, "base")]
            return [_make_bot_msg(902, "副本开启")]

        c.get_entity = _get_entity
        c.get_messages = _get_messages
        return c

    monkeypatch.setattr(me_module.telethon_manager, "get_client", _fake_wb_client)
    r_wb_ok = await engine.wait_for_bot_message(
        acc, grp_wait_base, keywords=["副本开启"], duration_seconds=0.5, poll_interval_seconds=0.05
    )
    assert r_wb_ok.success is True and r_wb_ok.status == "success"
    assert wb_state["triggers"] == ["baseline"] and wb_state["resolves"] == 1

    wb_state.update({"resolves": 0, "mode": "persist", "triggers": []})
    r_wb_fail = await engine.wait_for_bot_message(
        acc, grp_wait_base, keywords=["副本开启"], duration_seconds=0.5, poll_interval_seconds=0.05
    )
    assert r_wb_fail.success is False and r_wb_fail.status == "failure"
    assert wb_state["triggers"] == ["baseline", "baseline"] and wb_state["resolves"] == 1
    assert (1, 44) not in engine._entity_cache

    # 4b. 主分页 (_poll_paginated_messages, after_message_id=900 跳过基线)
    grp_wait_poll = _make_group(441, chat_id=-100441, invite_link="https://t.me/+wait-poll")
    engine._set_cached_target_entity(acc, grp_wait_poll, tl_types.InputPeerChannel(441, 111), None)
    wp_state = {"resolves": 0, "mode": "recover", "triggers": []}

    async def _fake_wp_client(_sess):
        c = _BaseFakeClient()

        async def _get_entity(ref):
            if ref == grp_wait_poll.chat_id:
                raise ValueError("Could not find the input entity")
            wp_state["resolves"] += 1
            return _make_tl_channel(441, 222)

        async def _get_messages(entity, **kwargs):
            assert kwargs.get("min_id", 0) >= 900 and "ids" not in kwargs
            if wp_state["mode"] == "recover" and entity.access_hash == 111:
                wp_state["triggers"].append("main_poll")
                raise ChannelInvalidError(request=None)
            if wp_state["mode"] == "persist":
                wp_state["triggers"].append("main_poll")
                raise ChannelInvalidError(request=None)
            return [_make_bot_msg(905, "分页命中")]

        c.get_entity = _get_entity
        c.get_messages = _get_messages
        return c

    monkeypatch.setattr(me_module.telethon_manager, "get_client", _fake_wp_client)
    r_wp_ok = await engine.wait_for_bot_message(
        acc,
        grp_wait_poll,
        keywords=["分页命中"],
        duration_seconds=0.5,
        poll_interval_seconds=0.05,
        after_message_id=900,
    )
    assert r_wp_ok.success is True and r_wp_ok.status == "success"
    assert wp_state["triggers"] == ["main_poll"] and wp_state["resolves"] == 1

    wp_state.update({"resolves": 0, "mode": "persist", "triggers": []})
    r_wp_fail = await engine.wait_for_bot_message(
        acc,
        grp_wait_poll,
        keywords=["分页命中"],
        duration_seconds=0.5,
        poll_interval_seconds=0.05,
        after_message_id=900,
    )
    assert r_wp_fail.success is False and r_wp_fail.status == "failure"
    assert wp_state["triggers"] == ["main_poll", "main_poll"] and wp_state["resolves"] == 1
    assert (1, 441) not in engine._entity_cache

    # 4c. 按 ID 复查 (_fetch_messages_by_ids, after_message_id=900 + exclude_message_ids={890})
    grp_wait_rc = _make_group(442, chat_id=-100442, invite_link="https://t.me/+wait-rc")
    engine._set_cached_target_entity(acc, grp_wait_rc, tl_types.InputPeerChannel(442, 111), None)
    wrc_state = {"resolves": 0, "mode": "recover", "triggers": []}

    async def _fake_wrc_client(_sess):
        c = _BaseFakeClient()

        async def _get_entity(ref):
            if ref == grp_wait_rc.chat_id:
                raise ValueError("Could not find the input entity")
            wrc_state["resolves"] += 1
            return _make_tl_channel(442, 222)

        async def _get_messages(entity, **kwargs):
            if "ids" in kwargs:
                if wrc_state["mode"] == "recover" and entity.access_hash == 111:
                    wrc_state["triggers"].append("recheck_ids")
                    raise PeerIdInvalidError(request=None)
                if wrc_state["mode"] == "persist":
                    wrc_state["triggers"].append("recheck_ids")
                    raise PeerIdInvalidError(request=None)
                return [_make_bot_msg(890, "请完成 .自证 验证码")]
            return []

        c.get_entity = _get_entity
        c.get_messages = _get_messages
        return c

    monkeypatch.setattr(me_module.telethon_manager, "get_client", _fake_wrc_client)
    r_wrc_ok = await engine.wait_for_bot_message(
        acc,
        grp_wait_rc,
        human_verify_keywords=["自证"],
        duration_seconds=0.5,
        poll_interval_seconds=0.05,
        after_message_id=900,
        exclude_message_ids={890},
    )
    assert r_wrc_ok.status == "human_verify"
    assert wrc_state["triggers"] == ["recheck_ids"] and wrc_state["resolves"] == 1

    wrc_state.update({"resolves": 0, "mode": "persist", "triggers": []})
    r_wrc_fail = await engine.wait_for_bot_message(
        acc,
        grp_wait_rc,
        human_verify_keywords=["自证"],
        duration_seconds=0.5,
        poll_interval_seconds=0.05,
        after_message_id=900,
        exclude_message_ids={890},
    )
    assert r_wrc_fail.success is False and r_wrc_fail.status == "failure"
    assert wrc_state["triggers"] == ["recheck_ids", "recheck_ids"] and wrc_state["resolves"] == 1
    assert (1, 442) not in engine._entity_cache

    # --- 5. watch_human_verify 基线 / 主分页 / 按 ID 复查 三处分别定向注错（恢复检出 P1 + 持续失效 failure） ---
    # 5a. 基线 (_fetch_recent_messages, after_message_id=None)
    grp_hv_base = _make_group(45, chat_id=-100405, invite_link="https://t.me/+hv-base")
    engine._set_cached_target_entity(acc, grp_hv_base, tl_types.InputPeerChannel(405, 111), None)
    hvb_state = {"resolves": 0, "mode": "recover", "triggers": []}

    async def _fake_hvb_client(_sess):
        c = _BaseFakeClient()

        async def _get_entity(ref):
            if ref == grp_hv_base.chat_id:
                raise ValueError("Could not find the input entity")
            hvb_state["resolves"] += 1
            return _make_tl_channel(405, 222)

        async def _get_messages(entity, **kwargs):
            if kwargs.get("min_id", 0) == 0 and "ids" not in kwargs:
                if hvb_state["mode"] == "recover" and entity.access_hash == 111:
                    hvb_state["triggers"].append("baseline")
                    raise ChannelInvalidError(request=None)
                if hvb_state["mode"] == "persist":
                    hvb_state["triggers"].append("baseline")
                    raise ChannelInvalidError(request=None)
                return [_make_bot_msg(900, "base")]
            return [_make_bot_msg(950, "请完成 .自证 验证码")]

        c.get_entity = _get_entity
        c.get_messages = _get_messages
        return c

    monkeypatch.setattr(me_module.telethon_manager, "get_client", _fake_hvb_client)
    r_hvb_ok = await engine.watch_human_verify(
        acc,
        grp_hv_base,
        human_verify_keywords=["自证"],
        duration_seconds=0.2,
        poll_interval_seconds=0.05,
        after_message_id=None,
    )
    assert r_hvb_ok.status == "human_verify"
    assert hvb_state["triggers"] == ["baseline"] and hvb_state["resolves"] == 1

    hvb_state.update({"resolves": 0, "mode": "persist", "triggers": []})
    r_hvb_fail = await engine.watch_human_verify(
        acc,
        grp_hv_base,
        human_verify_keywords=["自证"],
        duration_seconds=0.2,
        poll_interval_seconds=0.05,
        after_message_id=None,
    )
    assert r_hvb_fail.success is False and r_hvb_fail.status == "failure"
    assert hvb_state["triggers"] == ["baseline", "baseline"] and hvb_state["resolves"] == 1
    assert (1, 45) not in engine._entity_cache

    # 5b. 主分页 (_poll_paginated_messages, after_message_id=900 无 recheck)
    grp_hv_poll = _make_group(451, chat_id=-100451, invite_link="https://t.me/+hv-poll")
    engine._set_cached_target_entity(acc, grp_hv_poll, tl_types.InputPeerChannel(451, 111), None)
    hvp_state = {"resolves": 0, "mode": "recover", "triggers": []}

    async def _fake_hvp_client(_sess):
        c = _BaseFakeClient()

        async def _get_entity(ref):
            if ref == grp_hv_poll.chat_id:
                raise ValueError("Could not find the input entity")
            hvp_state["resolves"] += 1
            return _make_tl_channel(451, 222)

        async def _get_messages(entity, **kwargs):
            assert kwargs.get("min_id", 0) >= 900 and "ids" not in kwargs
            if hvp_state["mode"] == "recover" and entity.access_hash == 111:
                hvp_state["triggers"].append("main_poll")
                raise ChannelInvalidError(request=None)
            if hvp_state["mode"] == "persist":
                hvp_state["triggers"].append("main_poll")
                raise ChannelInvalidError(request=None)
            return [_make_bot_msg(951, "请完成 .自证 验证码")]

        c.get_entity = _get_entity
        c.get_messages = _get_messages
        return c

    monkeypatch.setattr(me_module.telethon_manager, "get_client", _fake_hvp_client)
    r_hvp_ok = await engine.watch_human_verify(
        acc,
        grp_hv_poll,
        human_verify_keywords=["自证"],
        duration_seconds=0.2,
        poll_interval_seconds=0.05,
        after_message_id=900,
    )
    assert r_hvp_ok.status == "human_verify"
    assert hvp_state["triggers"] == ["main_poll"] and hvp_state["resolves"] == 1

    hvp_state.update({"resolves": 0, "mode": "persist", "triggers": []})
    r_hvp_fail = await engine.watch_human_verify(
        acc,
        grp_hv_poll,
        human_verify_keywords=["自证"],
        duration_seconds=0.2,
        poll_interval_seconds=0.05,
        after_message_id=900,
    )
    assert r_hvp_fail.success is False and r_hvp_fail.status == "failure"
    assert hvp_state["triggers"] == ["main_poll", "main_poll"] and hvp_state["resolves"] == 1
    assert (1, 451) not in engine._entity_cache

    # 5c. 按 ID 复查 (_fetch_messages_by_ids, after_message_id=900 + recheck_message_ids={895})
    grp_hv_rc = _make_group(452, chat_id=-100452, invite_link="https://t.me/+hv-rc")
    engine._set_cached_target_entity(acc, grp_hv_rc, tl_types.InputPeerChannel(452, 111), None)
    hvrc_state = {"resolves": 0, "mode": "recover", "triggers": []}

    async def _fake_hvrc_client(_sess):
        c = _BaseFakeClient()

        async def _get_entity(ref):
            if ref == grp_hv_rc.chat_id:
                raise ValueError("Could not find the input entity")
            hvrc_state["resolves"] += 1
            return _make_tl_channel(452, 222)

        async def _get_messages(entity, **kwargs):
            if "ids" in kwargs:
                if hvrc_state["mode"] == "recover" and entity.access_hash == 111:
                    hvrc_state["triggers"].append("recheck_ids")
                    raise PeerIdInvalidError(request=None)
                if hvrc_state["mode"] == "persist":
                    hvrc_state["triggers"].append("recheck_ids")
                    raise PeerIdInvalidError(request=None)
                return [_make_bot_msg(895, "请完成 .自证 验证码")]
            return []

        c.get_entity = _get_entity
        c.get_messages = _get_messages
        return c

    monkeypatch.setattr(me_module.telethon_manager, "get_client", _fake_hvrc_client)
    r_hvrc_ok = await engine.watch_human_verify(
        acc,
        grp_hv_rc,
        human_verify_keywords=["自证"],
        duration_seconds=0.2,
        poll_interval_seconds=0.05,
        after_message_id=900,
        recheck_message_ids={895},
    )
    assert r_hvrc_ok.status == "human_verify"
    assert hvrc_state["triggers"] == ["recheck_ids"] and hvrc_state["resolves"] == 1

    hvrc_state.update({"resolves": 0, "mode": "persist", "triggers": []})
    r_hvrc_fail = await engine.watch_human_verify(
        acc,
        grp_hv_rc,
        human_verify_keywords=["自证"],
        duration_seconds=0.2,
        poll_interval_seconds=0.05,
        after_message_id=900,
        recheck_message_ids={895},
    )
    assert r_hvrc_fail.success is False and r_hvrc_fail.status == "failure"
    assert hvrc_state["triggers"] == ["recheck_ids", "recheck_ids"] and hvrc_state["resolves"] == 1
    assert (1, 452) not in engine._entity_cache


@pytest.mark.asyncio
async def test_ac05_self_heal_cr_code_01_deterministic_resolve_failures_and_playbook_stop(monkeypatch):
    """CR-CODE-01：真实 Telethon 非成员 ValueError / 过期失效邀请 / 不可识别论坛主题错误在重解析耗尽时直接失败、预采零发信、监控 failure 停发。"""
    non_member_err = ValueError(
        "Cannot get entity from a channel (or group) that you are not part of. Join the group and retry"
    )
    engine = MessageEngine()
    acc = _make_account(1, session_data="sess-cr01")
    grp = _make_group(460, chat_id=-100460, invite_link="https://t.me/+notMember")

    # 1. send(max_retries=3) & send_and_wait_reply 预采 & watch_human_verify 分别覆盖非成员 / 过期邀请 / 无效邀请
    for resolve_exc in (
        non_member_err,
        InviteHashExpiredError(request=None),
        InviteHashInvalidError(request=None),
    ):
        # 1a. send(max_retries=3)：命中缓存 ChannelPrivateError -> 仅重解析 1 次 -> 直接失败（禁入普通重试）
        engine._set_cached_target_entity(acc, grp, tl_types.InputPeerChannel(460, 111), None)
        st_send = {"resolves": 0, "sends": 0}

        async def _c_send(_sess, _exc=resolve_exc):
            c = _BaseFakeClient()

            async def _get_entity(ref):
                if ref == grp.chat_id:
                    raise ValueError("Could not find the input entity")
                st_send["resolves"] += 1
                raise _exc

            async def _send_message(entity, content):
                st_send["sends"] += 1
                raise ChannelPrivateError(request=None)

            c.get_entity = _get_entity
            c.send_message = _send_message
            return c

        monkeypatch.setattr(me_module.telethon_manager, "get_client", _c_send)
        r_s = await engine.send(acc, grp, ".go", max_retries=3)
        assert r_s.success is False
        assert st_send["resolves"] == 1
        assert st_send["sends"] == 1
        assert (1, 460) not in engine._entity_cache

        # 1b. send_and_wait_reply 预采：命中缓存 ChannelPrivateError -> 仅重解析 1 次 -> send_failed 且 0 次正式发信
        engine._set_cached_target_entity(acc, grp, tl_types.InputPeerChannel(460, 111), None)
        st_pre = {"resolves": 0, "sends": 0}

        async def _c_pre(_sess, _exc=resolve_exc):
            c = _BaseFakeClient()

            async def _get_entity(ref):
                if ref == grp.chat_id:
                    raise ValueError("Could not find the input entity")
                st_pre["resolves"] += 1
                raise _exc

            async def _send_message(entity, content):
                st_pre["sends"] += 1
                return SimpleNamespace(id=1)

            async def _get_messages(entity, **kwargs):
                raise ChannelPrivateError(request=None)

            c.get_entity = _get_entity
            c.send_message = _send_message
            c.get_messages = _get_messages
            return c

        monkeypatch.setattr(me_module.telethon_manager, "get_client", _c_pre)
        r_p = await engine.send_and_wait_reply(
            acc, grp, ".go", success_keywords=["ok"], timeout_seconds=1.0, max_retries=3
        )
        assert r_p.success is False and r_p.status == "send_failed"
        assert st_pre["resolves"] == 1
        assert st_pre["sends"] == 0
        assert (1, 460) not in engine._entity_cache

        # 1c. watch_human_verify：命中缓存 ChannelPrivateError -> 仅重解析 1 次 -> failure（严禁降级 completed）
        engine._set_cached_target_entity(acc, grp, tl_types.InputPeerChannel(460, 111), None)
        st_w = {"resolves": 0}

        async def _c_watch(_sess, _exc=resolve_exc):
            c = _BaseFakeClient()

            async def _get_entity(ref):
                if ref == grp.chat_id:
                    raise ValueError("Could not find the input entity")
                st_w["resolves"] += 1
                raise _exc

            async def _get_messages(entity, **kwargs):
                raise ChannelPrivateError(request=None)

            c.get_entity = _get_entity
            c.get_messages = _get_messages
            return c

        monkeypatch.setattr(me_module.telethon_manager, "get_client", _c_watch)
        r_w = await engine.watch_human_verify(
            acc, grp, human_verify_keywords=["自证"], duration_seconds=0.1, after_message_id=10
        )
        assert r_w.success is False and r_w.status == "failure"
        assert st_w["resolves"] == 1
        assert (1, 460) not in engine._entity_cache

    # 2. 真实论坛主题不可识别（ME._resolve_topic_id 抛 ValueError("给定链接不是论坛主题消息，或主题上下文不可识别")）
    grp_bad_topic = _make_group(461, chat_id=-100461, invite_link="https://t.me/c/461/55")
    engine._set_cached_target_entity(acc, grp_bad_topic, tl_types.InputPeerChannel(461, 111), 55)
    st_topic = {"resolves": 0, "calls": 0}

    async def _c_bad_topic(_sess):
        c = _BaseFakeClient()

        async def _get_entity(ref):
            st_topic["resolves"] += 1
            return _make_tl_channel(461, 222)

        async def _get_messages(entity, **kwargs):
            if kwargs.get("ids") == 55:
                # 触发 ME._resolve_topic_id 真实 ValueError
                return SimpleNamespace(id=55, reply_to=None, action=None)
            raise TopicDeletedError(request=None)

        async def _call(req):
            st_topic["calls"] += 1
            raise TopicDeletedError(request=None)

        c.get_entity = _get_entity
        c.get_messages = _get_messages
        c.on_call = _call
        return c

    monkeypatch.setattr(me_module.telethon_manager, "get_client", _c_bad_topic)
    r_bt_send = await engine.send(acc, grp_bad_topic, ".go", max_retries=3)
    assert r_bt_send.success is False
    assert "论坛主题" in (r_bt_send.error or "")
    assert st_topic["resolves"] == 1 and st_topic["calls"] == 1
    assert (1, 461) not in engine._entity_cache

    engine._set_cached_target_entity(acc, grp_bad_topic, tl_types.InputPeerChannel(461, 111), 55)
    st_topic.update({"resolves": 0, "calls": 0})
    r_bt_watch = await engine.watch_human_verify(
        acc, grp_bad_topic, human_verify_keywords=["自证"], duration_seconds=0.1, after_message_id=10
    )
    assert r_bt_watch.success is False and r_bt_watch.status == "failure"
    assert "论坛主题" in (r_bt_watch.error or "")
    assert st_topic["resolves"] == 1

    # 3. 真实 PlaybookExecutor + 真实 MessageEngine：pre_watch 与 retry_watch 遇非成员 ValueError 停发并落盘 FAILED
    db_engine, raw_factory = await _make_db()
    cfg = get_settings()
    monkeypatch.setattr(cfg, "GROUP_RATE_LIMIT", 60)
    monkeypatch.setattr(cfg, "GLOBAL_RATE_LIMIT", 60)
    monkeypatch.setattr(cfg, "ACCOUNT_RATE_LIMIT", 20)
    monkeypatch.setattr(pe_module.task_executor, "account_send_lock", _ok_send_lock)
    monkeypatch.setattr(
        pe_module.rate_limiter,
        "check_all",
        lambda _a, _g: asyncio.sleep(0, result={"allowed": True, "reason": ""}),
    )
    real_engine = MessageEngine()
    monkeypatch.setattr(pe_module, "message_engine", real_engine)

    try:
        async with raw_factory() as db:
            db.add(AdminUser(id=1, username="admin", password_hash="x", is_active=True))
            db.add(
                Group(
                    id=1,
                    owner_user_id=1,
                    chat_id=-100998,
                    invite_link="https://t.me/+kickedOut",
                    name="被踢私有群",
                    is_active=True,
                )
            )
            db.add(
                Account(
                    id=1,
                    owner_user_id=1,
                    name="号1",
                    session_data="pb-kicked-1",
                    is_active=True,
                    status=AccountStatus.ACTIVE,
                )
            )
            await db.commit()

        # 3a. pre_watch：前置唤醒发完后账号被踢 -> watch 命中缓存 ChannelPrivateError -> 重解析抛真实非成员 ValueError -> 0 正式发信
        pb_pre_nm = await _create_pb_from_dict(
            raw_factory,
            {
                "code": "pre_watch_non_member",
                "name": "前置观察非成员停发",
                "exclusive_lock": True,
                "human_verify_keywords": ["自证"],
                "roles": {"leader": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1}},
                "steps": [
                    {
                        "id": "step_pre_nm",
                        "type": "send_command",
                        "target_role": "leader",
                        "execution_mode": "single",
                        "pre_send_command": "1",
                        "pre_send_delay_seconds": 0.1,
                        "command": ".正式命令",
                        "wait_reply": {"timeout_seconds": 2, "success_keywords": ["完成"]},
                    }
                ],
            },
        )
        sent_pre_nm: list[str] = []
        kicked_a = {"kicked": False, "re_resolves": 0}

        async def _c_pb_pre_nm(_sess):
            c = _BaseFakeClient()

            async def _get_entity(ref):
                if isinstance(ref, str) and "bot" in ref.lower():
                    return tl_types.User(id=999001, access_hash=555, bot=True, username="xiuxian_bot")
                if ref == -100998:
                    raise ValueError("Could not find the input entity")
                if kicked_a["kicked"]:
                    kicked_a["re_resolves"] += 1
                    raise non_member_err
                return _make_tl_channel(998, 12345)

            async def _send_message(entity, content):
                sent_pre_nm.append(content)
                kicked_a["kicked"] = True
                return SimpleNamespace(id=100 + len(sent_pre_nm))

            async def _get_messages(entity, **kwargs):
                raise ChannelPrivateError(request=None)

            c.get_entity = _get_entity
            c.send_message = _send_message
            c.get_messages = _get_messages
            return c

        monkeypatch.setattr(me_module.telethon_manager, "get_client", _c_pb_pre_nm)
        run_pre_nm = await PlaybookExecutor().trigger_run(pb_pre_nm, 1, raw_factory, wait_completion=True)
        assert run_pre_nm is not None and run_pre_nm.status == PlaybookRunStatus.FAILED
        assert sent_pre_nm == ["1"]
        assert kicked_a["re_resolves"] == 1
        async with raw_factory() as db:
            acc1 = await db.get(Account, 1)
            assert acc1.is_active is True
            steps = list(
                (await db.execute(select(PlaybookRunStep).where(PlaybookRunStep.run_id == run_pre_nm.id)))
                .scalars()
                .all()
            )
            assert len(steps) == 1 and steps[0].status == PlaybookStepStatus.FAILED
            assert "not part of" in (steps[0].error_message or "")
        await _assert_all_locks_released(raw_factory)

        # 3b. retry_watch：首轮忙回复后账号被踢 -> retry_watch 命中缓存 ChannelPrivateError -> 重解析抛非成员 ValueError -> 0 重试发送
        real_engine.clear_entity_cache()
        pb_retry_nm = await _create_pb_from_dict(
            raw_factory,
            {
                "code": "retry_watch_non_member",
                "name": "忙重试观察非成员停发",
                "exclusive_lock": True,
                "human_verify_keywords": ["自证"],
                "roles": {"leader": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1}},
                "steps": [
                    {
                        "id": "step_retry_nm",
                        "type": "send_command",
                        "target_role": "leader",
                        "execution_mode": "single",
                        "command": ".开匣",
                        "wait_reply": {
                            "timeout_seconds": 2,
                            "poll_interval_seconds": 0.05,
                            "retry_keywords": ["分赃对峙中"],
                            "retry_default_delay_seconds": 1,
                            "retry_max_delay_seconds": 5,
                            "max_retry_attempts": 2,
                        },
                    }
                ],
            },
        )
        sent_retry_nm: list[str] = []
        kicked_b = {"kicked": False, "re_resolves": 0}

        async def _c_pb_retry_nm(_sess):
            c = _BaseFakeClient()

            async def _get_entity(ref):
                if isinstance(ref, str) and "bot" in ref.lower():
                    return tl_types.User(id=999001, access_hash=555, bot=True, username="xiuxian_bot")
                if ref == -100998:
                    raise ValueError("Could not find the input entity")
                if kicked_b["kicked"]:
                    kicked_b["re_resolves"] += 1
                    raise non_member_err
                return _make_tl_channel(998, 54321)

            async def _send_message(entity, content):
                sent_retry_nm.append(content)
                return SimpleNamespace(id=200 + len(sent_retry_nm))

            async def _get_messages(entity, **kwargs):
                if kicked_b["kicked"]:
                    raise ChannelPrivateError(request=None)
                if kwargs.get("min_id", 0) > 0:
                    kicked_b["kicked"] = True
                    return [_make_bot_msg(202, "本群正在分赃对峙中", reply_to_msg_id=201)]
                return [_make_bot_msg(199, "base")]

            c.get_entity = _get_entity
            c.send_message = _send_message
            c.get_messages = _get_messages
            return c

        monkeypatch.setattr(me_module.telethon_manager, "get_client", _c_pb_retry_nm)
        run_retry_nm = await PlaybookExecutor().trigger_run(pb_retry_nm, 1, raw_factory, wait_completion=True)
        assert run_retry_nm is not None and run_retry_nm.status == PlaybookRunStatus.FAILED
        assert sent_retry_nm == [".开匣"]
        assert kicked_b["re_resolves"] == 1
        async with raw_factory() as db:
            acc1 = await db.get(Account, 1)
            assert acc1.is_active is True
            steps = list(
                (await db.execute(select(PlaybookRunStep).where(PlaybookRunStep.run_id == run_retry_nm.id).order_by(PlaybookRunStep.id)))
                .scalars()
                .all()
            )
            assert steps[-1].status == PlaybookStepStatus.FAILED
            assert "not part of" in (steps[-1].error_message or "")
        await _assert_all_locks_released(raw_factory)
    finally:
        await db_engine.dispose()


@pytest.mark.asyncio
async def test_ac05_self_heal_playbook_executor_pre_watch_and_retry_watch_stop_on_failure(monkeypatch):
    """CR-04 真实引擎联动：pre_watch 与 retry_watch 遇持续 peer 失效返回 failure 后立即停发并落盘 FAILED，不伪造取消/失锁/反挂机。"""
    db_engine, raw_factory = await _make_db()
    cfg = get_settings()
    monkeypatch.setattr(cfg, "GROUP_RATE_LIMIT", 60)
    monkeypatch.setattr(cfg, "GLOBAL_RATE_LIMIT", 60)
    monkeypatch.setattr(cfg, "ACCOUNT_RATE_LIMIT", 20)
    monkeypatch.setattr(pe_module.task_executor, "account_send_lock", _ok_send_lock)
    monkeypatch.setattr(
        pe_module.rate_limiter,
        "check_all",
        lambda _a, _g: asyncio.sleep(0, result={"allowed": True, "reason": ""}),
    )

    real_engine = MessageEngine()
    monkeypatch.setattr(pe_module, "message_engine", real_engine)

    try:
        async with raw_factory() as db:
            db.add(AdminUser(id=1, username="admin", password_hash="x", is_active=True))
            db.add(
                Group(
                    id=1,
                    owner_user_id=1,
                    chat_id=-100999,
                    invite_link="https://t.me/+pbPrivate",
                    name="私有修仙群",
                    is_active=True,
                )
            )
            db.add(
                Account(
                    id=1,
                    owner_user_id=1,
                    name="号1",
                    session_data="pb-sess-1",
                    is_active=True,
                    status=AccountStatus.ACTIVE,
                )
            )
            await db.commit()

        # Case A: pre_watch 阶段遭遇持续 ChannelInvalidError -> 0 正式发信，落盘 FAILED，账号保持 active
        pb_pre = await _create_pb_from_dict(
            raw_factory,
            {
                "code": "pre_watch_peer_failure",
                "name": "前置观察失效停发",
                "exclusive_lock": True,
                "human_verify_keywords": ["自证"],
                "roles": {"leader": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1}},
                "steps": [
                    {
                        "id": "step_pre",
                        "type": "send_command",
                        "target_role": "leader",
                        "execution_mode": "single",
                        "pre_send_command": "1",
                        "pre_send_delay_seconds": 0.1,
                        "command": ".正式命令",
                        "wait_reply": {"timeout_seconds": 2, "success_keywords": ["完成"]},
                    }
                ],
            },
        )

        sent_texts_a: list[str] = []

        async def _fake_client_pre(_sess):
            c = _BaseFakeClient()

            async def _get_entity(ref):
                if ref == -100999:
                    raise ValueError("Could not find the input entity")
                return _make_tl_channel(999, 12345)

            async def _send_message(entity, content):
                sent_texts_a.append(content)
                return SimpleNamespace(id=100 + len(sent_texts_a))

            async def _get_messages(entity, **kwargs):
                # pre_watch 拉取消息持续遭遇 ChannelInvalidError
                raise ChannelInvalidError(request=None)

            c.get_entity = _get_entity
            c.send_message = _send_message
            c.get_messages = _get_messages
            return c

        monkeypatch.setattr(me_module.telethon_manager, "get_client", _fake_client_pre)
        run_pre = await PlaybookExecutor().trigger_run(pb_pre, 1, raw_factory, wait_completion=True)
        assert run_pre is not None and run_pre.status == PlaybookRunStatus.FAILED
        assert sent_texts_a == ["1"]  # 仅发了前置唤醒 "1"，正式命令 ".正式命令" 0 发送！
        async with raw_factory() as db:
            acc1 = await db.get(Account, 1)
            assert acc1.is_active is True
            steps = list(
                (await db.execute(select(PlaybookRunStep).where(PlaybookRunStep.run_id == run_pre.id)))
                .scalars()
                .all()
            )
            assert len(steps) == 1 and steps[0].status == PlaybookStepStatus.FAILED
        await _assert_all_locks_released(raw_factory)

        # Case B: retry_watch 阶段遭遇持续 ChannelInvalidError -> 停止后续重试发送，落盘 FAILED，账号保持 active
        real_engine.clear_entity_cache()
        pb_retry = await _create_pb_from_dict(
            raw_factory,
            {
                "code": "retry_watch_peer_failure",
                "name": "忙重试观察失效停发",
                "exclusive_lock": True,
                "human_verify_keywords": ["自证"],
                "roles": {"leader": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1}},
                "steps": [
                    {
                        "id": "step_retry",
                        "type": "send_command",
                        "target_role": "leader",
                        "execution_mode": "single",
                        "command": ".开匣",
                        "wait_reply": {
                            "timeout_seconds": 2,
                            "poll_interval_seconds": 0.05,
                            "retry_keywords": ["分赃对峙中"],
                            "retry_default_delay_seconds": 1,
                            "retry_max_delay_seconds": 5,
                            "max_retry_attempts": 2,
                        },
                    }
                ],
            },
        )

        sent_texts_b: list[str] = []
        phase_b = {"in_retry_watch": False}

        async def _fake_client_retry(_sess):
            c = _BaseFakeClient()

            async def _get_entity(ref):
                if ref == -100999:
                    raise ValueError("Could not find the input entity")
                return _make_tl_channel(999, 54321)

            async def _send_message(entity, content):
                sent_texts_b.append(content)
                return SimpleNamespace(id=200 + len(sent_texts_b))

            async def _get_messages(entity, **kwargs):
                if phase_b["in_retry_watch"]:
                    raise ChannelInvalidError(request=None)
                if kwargs.get("min_id", 0) > 0:
                    phase_b["in_retry_watch"] = True
                    return [_make_bot_msg(202, "本群正在分赃对峙中", reply_to_msg_id=201)]
                return [_make_bot_msg(199, "base")]

            c.get_entity = _get_entity
            c.send_message = _send_message
            c.get_messages = _get_messages
            return c

        monkeypatch.setattr(me_module.telethon_manager, "get_client", _fake_client_retry)
        run_retry = await PlaybookExecutor().trigger_run(pb_retry, 1, raw_factory, wait_completion=True)
        assert run_retry is not None and run_retry.status == PlaybookRunStatus.FAILED
        assert sent_texts_b == [".开匣"]  # 首轮收到忙后，retry_watch 失效即止，0 次重试发送！
        async with raw_factory() as db:
            acc1 = await db.get(Account, 1)
            assert acc1.is_active is True
            steps = list(
                (await db.execute(select(PlaybookRunStep).where(PlaybookRunStep.run_id == run_retry.id).order_by(PlaybookRunStep.id)))
                .scalars()
                .all()
            )
            assert steps[-1].status == PlaybookStepStatus.FAILED
        await _assert_all_locks_released(raw_factory)
    finally:
        await db_engine.dispose()


# =====================================================================
# AC06：自愈重解析/补发前硬门禁（stop_event / before_send_check / CancelledError）
# =====================================================================
@pytest.mark.asyncio
async def test_ac06_self_heal_abort_gate(monkeypatch):
    engine = MessageEngine()
    acc = _make_account(1, session_data="sess-gate")
    grp = _make_group(50, chat_id=-100500, invite_link="https://t.me/+gate")

    # Case 1: 重解析期间 stop_event 置位 -> 返回 aborted=True，0 二次发送
    engine._set_cached_target_entity(acc, grp, tl_types.InputPeerChannel(500, 111), None)
    stop_ev = asyncio.Event()
    send_count = {"n": 0}

    async def _client_stop(_sess):
        c = _BaseFakeClient()

        async def _get_entity(ref):
            if ref == grp.chat_id:
                raise ValueError("Could not find the input entity")
            stop_ev.set()
            return _make_tl_channel(500, 222)

        async def _send_message(entity, content):
            send_count["n"] += 1
            raise ChannelInvalidError(request=None)

        c.get_entity = _get_entity
        c.send_message = _send_message
        return c

    monkeypatch.setattr(me_module.telethon_manager, "get_client", _client_stop)
    r_stop = await engine.send(acc, grp, "x", max_retries=0, stop_event=stop_ev)
    assert r_stop.success is False and r_stop.aborted is True
    assert send_count["n"] == 1

    # Case 2: 重解析完成后 before_send_check 返回中止原因 -> 返回 aborted=True，0 二次发送
    engine._set_cached_target_entity(acc, grp, tl_types.InputPeerChannel(500, 111), None)
    gate_calls = {"n": 0}
    send_count["n"] = 0

    async def _before_check():
        gate_calls["n"] += 1
        # 第 1/2 次（发信前）通过，第 3 次（重解析前）通过，第 4 次（重解析后补发前）拦截
        if gate_calls["n"] >= 4:
            return "锁已丢失"
        return None

    async def _client_gate(_sess):
        c = _BaseFakeClient()

        async def _get_entity(ref):
            if ref == grp.chat_id:
                raise ValueError("Could not find the input entity")
            return _make_tl_channel(500, 333)

        async def _send_message(entity, content):
            send_count["n"] += 1
            raise ChannelInvalidError(request=None)

        c.get_entity = _get_entity
        c.send_message = _send_message
        return c

    monkeypatch.setattr(me_module.telethon_manager, "get_client", _client_gate)
    r_gate = await engine.send(acc, grp, "x", max_retries=0, before_send_check=_before_check)
    assert r_gate.success is False and r_gate.aborted is True
    assert r_gate.error == "锁已丢失"
    assert send_count["n"] == 1

    # Case 3: 重解析期间抛 CancelledError -> 直接上抛不被吞
    engine._set_cached_target_entity(acc, grp, tl_types.InputPeerChannel(500, 111), None)

    async def _client_cancel(_sess):
        c = _BaseFakeClient()

        async def _get_entity(ref):
            if ref == grp.chat_id:
                raise asyncio.CancelledError()
            return _make_tl_channel(500, 444)

        async def _send_message(entity, content):
            raise ChannelInvalidError(request=None)

        c.get_entity = _get_entity
        c.send_message = _send_message
        return c

    monkeypatch.setattr(me_module.telethon_manager, "get_client", _client_cancel)
    with pytest.raises(asyncio.CancelledError):
        await engine.send(acc, grp, "x", max_retries=0)


# =====================================================================
# AC07：不可自愈异常、频控放行与监控频控停发（CR-02 / CR-04）
# =====================================================================
@pytest.mark.asyncio
async def test_ac07_non_self_heal_errors_and_flood_wait_propagation(monkeypatch):
    engine = MessageEngine()
    acc = _make_account(1, session_data="sess-err")
    grp = _make_group(60, chat_id=-100600, invite_link="https://t.me/+err")

    # 1. _resolve_entity 的 chat_id 阶段遇 FloodWaitError(107) 不回退 invite_link；invite_link 阶段遇 FloodWaitError(107) 透传 107s 且 0 重试
    refs_called: list[Any] = []

    async def _client_chat_flood(_sess):
        c = _BaseFakeClient()

        async def _get_entity(ref):
            refs_called.append(ref)
            if ref == grp.chat_id:
                raise _make_flood_wait(107)
            return _make_tl_channel(600, 111)

        c.get_entity = _get_entity
        return c

    monkeypatch.setattr(me_module.telethon_manager, "get_client", _client_chat_flood)
    r_cf = await engine.send(acc, grp, "x", max_retries=0)
    assert r_cf.success is False
    assert r_cf.flood_wait_seconds == 107
    assert refs_called == [grp.chat_id]  # 0 次 invite_link 调用

    # 1b. invite_link 阶段遇 FloodWaitError(107) 覆盖 send / wait_for_bot_message / watch_human_verify
    inv_refs: list[Any] = []

    async def _client_invite_flood(_sess):
        c = _BaseFakeClient()

        async def _get_entity(ref):
            inv_refs.append(ref)
            if ref == grp.chat_id:
                raise ValueError("Could not find the input entity")
            raise _make_flood_wait(107)

        c.get_entity = _get_entity
        return c

    monkeypatch.setattr(me_module.telethon_manager, "get_client", _client_invite_flood)
    r_if_send = await engine.send(acc, grp, "x", max_retries=0)
    assert r_if_send.success is False and r_if_send.flood_wait_seconds == 107
    assert inv_refs == [grp.chat_id, grp.invite_link]

    inv_refs.clear()
    r_if_wait = await engine.wait_for_bot_message(acc, grp, keywords=["ok"], duration_seconds=0.2)
    assert r_if_wait.success is False and r_if_wait.status == "failure" and r_if_wait.flood_wait_seconds == 107
    assert inv_refs == [grp.chat_id, grp.invite_link]

    inv_refs.clear()
    r_if_watch = await engine.watch_human_verify(
        acc, grp, human_verify_keywords=["自证"], duration_seconds=0.2, after_message_id=10
    )
    assert r_if_watch.success is False and r_if_watch.status == "failure" and r_if_watch.flood_wait_seconds == 107
    assert inv_refs == [grp.chat_id, grp.invite_link]

    # 2. send_and_wait_reply 预采段遇 FloodWaitError(107) / UserBannedInChannelError -> send_failed 且 0 正式发送
    engine._set_cached_target_entity(acc, grp, tl_types.InputPeerChannel(600, 111), None)
    formal_sends = {"n": 0}
    resolves = {"n": 0}

    for protected_exc in (_make_flood_wait(107), UserBannedInChannelError(request=None)):
        formal_sends["n"] = 0
        resolves["n"] = 0

        async def _client_pre_prot(_sess, _exc=protected_exc):
            c = _BaseFakeClient()

            async def _get_entity(ref):
                resolves["n"] += 1
                return _make_tl_channel(600, 222)

            async def _send_message(entity, content):
                formal_sends["n"] += 1
                return SimpleNamespace(id=1)

            async def _get_messages(entity, **kwargs):
                raise _exc

            c.get_entity = _get_entity
            c.send_message = _send_message
            c.get_messages = _get_messages
            return c

        monkeypatch.setattr(me_module.telethon_manager, "get_client", _client_pre_prot)
        r_pp = await engine.send_and_wait_reply(acc, grp, ".go", timeout_seconds=1.0, max_retries=0)
        assert r_pp.success is False and r_pp.status == "send_failed"
        assert formal_sends["n"] == 0
        assert resolves["n"] == 0  # 0 自愈重试
        if isinstance(protected_exc, FloodWaitError):
            assert r_pp.flood_wait_seconds == 107

    # 3. _fetch_messages_by_ids 放行 FloodWaitError(107)（不吞为 []）
    c_recheck = _BaseFakeClient()

    async def _recheck_flood(entity, **kwargs):
        raise _make_flood_wait(107)

    c_recheck.get_messages = _recheck_flood
    with pytest.raises(FloodWaitError) as exc_info:
        await engine._fetch_messages_by_ids(c_recheck, tl_types.InputPeerChannel(600, 111), [123])
    assert exc_info.value.seconds == 107

    # 4. 缓存命中后 send 遇全部不可自愈异常均 0 次自愈重试；CancelledError 直接上抛
    for non_heal_exc in (
        _make_flood_wait(107),
        PeerFloodError(request=None),
        UserBannedInChannelError(request=None),
        ChatWriteForbiddenError(request=None),
        ValueError("business json payload malformed"),
    ):
        engine._set_cached_target_entity(acc, grp, tl_types.InputPeerChannel(600, 111), None)
        resolves["n"] = 0

        async def _client_send_non_heal(_sess, _exc=non_heal_exc):
            c = _BaseFakeClient()

            async def _get_entity(ref):
                resolves["n"] += 1
                return _make_tl_channel(600, 222)

            async def _send_message(entity, content):
                raise _exc

            c.get_entity = _get_entity
            c.send_message = _send_message
            return c

        monkeypatch.setattr(me_module.telethon_manager, "get_client", _client_send_non_heal)
        r_nh = await engine.send(acc, grp, "hi", max_retries=0)
        assert r_nh.success is False
        assert resolves["n"] == 0

    # 5. watch_human_verify 遇 FloodWaitError(107) 返回 status="failure"（不降级 completed）；遇普通网络错保持原降级 completed
    engine._set_cached_target_entity(acc, grp, tl_types.InputPeerChannel(600, 111), None)
    resolves["n"] = 0

    async def _client_watch_flood(_sess):
        c = _BaseFakeClient()

        async def _get_entity(ref):
            resolves["n"] += 1
            return _make_tl_channel(600, 222)

        async def _get_messages(entity, **kwargs):
            raise _make_flood_wait(107)

        c.get_entity = _get_entity
        c.get_messages = _get_messages
        return c

    monkeypatch.setattr(me_module.telethon_manager, "get_client", _client_watch_flood)
    r_wf = await engine.watch_human_verify(
        acc, grp, human_verify_keywords=["自证"], duration_seconds=0.1, after_message_id=10
    )
    assert r_wf.success is False and r_wf.status == "failure" and r_wf.flood_wait_seconds == 107
    assert resolves["n"] == 0

    # 5b. 缓存命中后 wait_for_bot_message 遇 FloodWaitError(107) -> status="failure", flood_wait_seconds=107, 0 自愈重试
    r_wait_f = await engine.wait_for_bot_message(
        acc, grp, keywords=["ok"], duration_seconds=0.2, after_message_id=10
    )
    assert r_wait_f.success is False and r_wait_f.status == "failure" and r_wait_f.flood_wait_seconds == 107
    assert resolves["n"] == 0

    async def _client_watch_transient(_sess):
        c = _BaseFakeClient()

        async def _get_messages(entity, **kwargs):
            raise ConnectionError("temporary socket glitch")

        c.get_messages = _get_messages
        return c

    monkeypatch.setattr(me_module.telethon_manager, "get_client", _client_watch_transient)
    r_wt = await engine.watch_human_verify(
        acc, grp, human_verify_keywords=["自证"], duration_seconds=0.05, after_message_id=10
    )
    assert r_wt.success is True and r_wt.status == "completed"

    # 6. CancelledError 在 wait_for_bot_message 与 watch_human_verify 全链路直接上抛
    async def _client_cancel_msgs(_sess):
        c = _BaseFakeClient()

        async def _get_messages(entity, **kwargs):
            raise asyncio.CancelledError()

        c.get_messages = _get_messages
        return c

    monkeypatch.setattr(me_module.telethon_manager, "get_client", _client_cancel_msgs)
    with pytest.raises(asyncio.CancelledError):
        await engine.wait_for_bot_message(acc, grp, keywords=["ok"], duration_seconds=0.2)
    with pytest.raises(asyncio.CancelledError):
        await engine.watch_human_verify(
            acc, grp, human_verify_keywords=["自证"], duration_seconds=0.2, after_message_id=10
        )


@pytest.mark.asyncio
async def test_ac07_non_self_heal_errors_playbook_flood_wait_stop(monkeypatch):
    """AC07 + CR-04：真实 PlaybookExecutor 的 pre_watch 与 retry_watch 遇 FloodWaitError(107) 时 0 自愈、停发并落盘 FAILED（含 107s）。"""
    db_engine, raw_factory = await _make_db()
    cfg = get_settings()
    monkeypatch.setattr(cfg, "GROUP_RATE_LIMIT", 60)
    monkeypatch.setattr(cfg, "GLOBAL_RATE_LIMIT", 60)
    monkeypatch.setattr(cfg, "ACCOUNT_RATE_LIMIT", 20)
    monkeypatch.setattr(pe_module.task_executor, "account_send_lock", _ok_send_lock)
    monkeypatch.setattr(
        pe_module.rate_limiter,
        "check_all",
        lambda _a, _g: asyncio.sleep(0, result={"allowed": True, "reason": ""}),
    )
    real_engine = MessageEngine()
    monkeypatch.setattr(pe_module, "message_engine", real_engine)

    try:
        async with raw_factory() as db:
            db.add(AdminUser(id=1, username="admin", password_hash="x", is_active=True))
            db.add(
                Group(
                    id=1,
                    owner_user_id=1,
                    chat_id=-100997,
                    invite_link="https://t.me/+pbFlood",
                    name="频控私有群",
                    is_active=True,
                )
            )
            db.add(
                Account(
                    id=1,
                    owner_user_id=1,
                    name="号1",
                    session_data="pb-flood-1",
                    is_active=True,
                    status=AccountStatus.ACTIVE,
                )
            )
            await db.commit()

        # Case A: pre_watch 遇 FloodWaitError(107) -> 0 正式发信，0 重解析自愈，落盘 FAILED 含 107s
        pb_pre_fw = await _create_pb_from_dict(
            raw_factory,
            {
                "code": "pre_watch_flood_107",
                "name": "前置观察频控停发",
                "exclusive_lock": True,
                "human_verify_keywords": ["自证"],
                "roles": {"leader": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1}},
                "steps": [
                    {
                        "id": "step_pre_fw",
                        "type": "send_command",
                        "target_role": "leader",
                        "execution_mode": "single",
                        "pre_send_command": "1",
                        "pre_send_delay_seconds": 0.1,
                        "command": ".正式命令",
                        "wait_reply": {"timeout_seconds": 2, "success_keywords": ["完成"]},
                    }
                ],
            },
        )
        sent_fw_a: list[str] = []
        inv_resolves_a = {"n": 0}

        async def _c_fw_pre(_sess):
            c = _BaseFakeClient()

            async def _get_entity(ref):
                if isinstance(ref, str) and "bot" in ref.lower():
                    return tl_types.User(id=999001, access_hash=555, bot=True, username="xiuxian_bot")
                if ref == -100997:
                    raise ValueError("Could not find the input entity")
                inv_resolves_a["n"] += 1
                return _make_tl_channel(997, 11111)

            async def _send_message(entity, content):
                sent_fw_a.append(content)
                return SimpleNamespace(id=100 + len(sent_fw_a))

            async def _get_messages(entity, **kwargs):
                raise _make_flood_wait(107)

            c.get_entity = _get_entity
            c.send_message = _send_message
            c.get_messages = _get_messages
            return c

        monkeypatch.setattr(me_module.telethon_manager, "get_client", _c_fw_pre)
        run_fw_a = await PlaybookExecutor().trigger_run(pb_pre_fw, 1, raw_factory, wait_completion=True)
        assert run_fw_a is not None and run_fw_a.status == PlaybookRunStatus.FAILED
        assert sent_fw_a == ["1"]
        assert inv_resolves_a["n"] == 1  # 仅前置发送冷启动解析 1 次，watch 频控 0 自愈重解析
        async with raw_factory() as db:
            acc1 = await db.get(Account, 1)
            assert acc1.is_active is True
            steps = list(
                (await db.execute(select(PlaybookRunStep).where(PlaybookRunStep.run_id == run_fw_a.id)))
                .scalars()
                .all()
            )
            assert len(steps) == 1 and steps[0].status == PlaybookStepStatus.FAILED
            assert "107" in (steps[0].error_message or "")
        await _assert_all_locks_released(raw_factory)

        # Case B: retry_watch 遇 FloodWaitError(107) -> 0 重试发送，0 自愈重解析，落盘 FAILED 含 107s
        real_engine.clear_entity_cache()
        pb_retry_fw = await _create_pb_from_dict(
            raw_factory,
            {
                "code": "retry_watch_flood_107",
                "name": "忙重试观察频控停发",
                "exclusive_lock": True,
                "human_verify_keywords": ["自证"],
                "roles": {"leader": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1}},
                "steps": [
                    {
                        "id": "step_retry_fw",
                        "type": "send_command",
                        "target_role": "leader",
                        "execution_mode": "single",
                        "command": ".开匣",
                        "wait_reply": {
                            "timeout_seconds": 2,
                            "poll_interval_seconds": 0.05,
                            "retry_keywords": ["分赃对峙中"],
                            "retry_default_delay_seconds": 1,
                            "retry_max_delay_seconds": 5,
                            "max_retry_attempts": 2,
                        },
                    }
                ],
            },
        )
        sent_fw_b: list[str] = []
        inv_resolves_b = {"n": 0}
        phase_fw = {"in_retry_watch": False}

        async def _c_fw_retry(_sess):
            c = _BaseFakeClient()

            async def _get_entity(ref):
                if isinstance(ref, str) and "bot" in ref.lower():
                    return tl_types.User(id=999001, access_hash=555, bot=True, username="xiuxian_bot")
                if ref == -100997:
                    raise ValueError("Could not find the input entity")
                inv_resolves_b["n"] += 1
                return _make_tl_channel(997, 22222)

            async def _send_message(entity, content):
                sent_fw_b.append(content)
                return SimpleNamespace(id=200 + len(sent_fw_b))

            async def _get_messages(entity, **kwargs):
                if phase_fw["in_retry_watch"]:
                    raise _make_flood_wait(107)
                if kwargs.get("min_id", 0) > 0:
                    phase_fw["in_retry_watch"] = True
                    return [_make_bot_msg(202, "本群正在分赃对峙中", reply_to_msg_id=201)]
                return [_make_bot_msg(199, "base")]

            c.get_entity = _get_entity
            c.send_message = _send_message
            c.get_messages = _get_messages
            return c

        monkeypatch.setattr(me_module.telethon_manager, "get_client", _c_fw_retry)
        run_fw_b = await PlaybookExecutor().trigger_run(pb_retry_fw, 1, raw_factory, wait_completion=True)
        assert run_fw_b is not None and run_fw_b.status == PlaybookRunStatus.FAILED
        assert sent_fw_b == [".开匣"]
        assert inv_resolves_b["n"] == 1
        async with raw_factory() as db:
            acc1 = await db.get(Account, 1)
            assert acc1.is_active is True
            steps = list(
                (await db.execute(select(PlaybookRunStep).where(PlaybookRunStep.run_id == run_fw_b.id).order_by(PlaybookRunStep.id)))
                .scalars()
                .all()
            )
            assert steps[-1].status == PlaybookStepStatus.FAILED
            assert "107" in (steps[-1].error_message or "")
        await _assert_all_locks_released(raw_factory)
    finally:
        await db_engine.dispose()


# =====================================================================
# AC08：validate_target 实时校验、成功刷新、失败/提前失败/不可缓存实体驱逐
# =====================================================================
@pytest.mark.asyncio
async def test_ac08_validate_target_live_refresh_and_all_eviction_branches(monkeypatch):
    engine = MessageEngine()
    acc = _make_account(1, session_data="sess-val")
    grp = _make_group(70, chat_id=-100700, invite_link="https://t.me/+val")

    # 1. 成功且可缓存：跳过旧缓存读，刷新为新 access_hash=333
    engine._set_cached_target_entity(acc, grp, tl_types.InputPeerChannel(700, 111), None)
    live_calls = {"n": 0}

    async def _client_ok(_sess):
        c = _BaseFakeClient()

        async def _get_entity(ref):
            if ref == grp.chat_id:
                raise ValueError("Could not find the input entity")
            live_calls["n"] += 1
            return _make_tl_channel(700, 333)

        c.get_entity = _get_entity
        return c

    monkeypatch.setattr(me_module.telethon_manager, "get_client", _client_ok)
    ok, _msg = await engine.validate_target(acc, grp)
    assert ok is True and live_calls["n"] == 1
    assert engine._entity_cache[(1, 70)].input_peer == tl_types.InputPeerChannel(700, 333)

    # 2. 抛异常驱逐旧缓存
    async def _client_fail(_sess):
        c = _BaseFakeClient()

        async def _get_entity(ref):
            raise ChannelPrivateError(request=None)

        c.get_entity = _get_entity
        return c

    monkeypatch.setattr(me_module.telethon_manager, "get_client", _client_fail)
    ok2, _ = await engine.validate_target(acc, grp)
    assert ok2 is False
    assert (1, 70) not in engine._entity_cache

    # 3. 提前失败 3 分支均驱逐旧缓存：session_data=None / client=None / 非 USER
    engine._set_cached_target_entity(acc, grp, tl_types.InputPeerChannel(700, 111), None)
    acc_no_sess = _make_account(1, session_data=None)
    ok3a, _ = await engine.validate_target(acc_no_sess, grp)
    assert ok3a is False and (1, 70) not in engine._entity_cache

    engine._set_cached_target_entity(acc, grp, tl_types.InputPeerChannel(700, 111), None)
    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=None))
    ok3b, _ = await engine.validate_target(acc, grp)
    assert ok3b is False and (1, 70) not in engine._entity_cache

    engine._set_cached_target_entity(acc, grp, tl_types.InputPeerChannel(700, 111), None)
    acc_bot = _make_account(1, session_data="sess-val", account_type="bot")
    ok3c, _ = await engine.validate_target(acc_bot, grp)
    assert ok3c is False and (1, 70) not in engine._entity_cache

    # 4. 实时返回不可缓存实体（ChannelForbidden / 字符串桩）-> 驱逐旧缓存 111
    for uncacheable in (
        tl_types.ChannelForbidden(id=700, access_hash=999, title="Banned"),
        "mock-str-entity",
    ):
        engine._set_cached_target_entity(acc, grp, tl_types.InputPeerChannel(700, 111), None)

        async def _client_uncacheable(_sess, _ent=uncacheable):
            c = _BaseFakeClient()
            c.get_entity = lambda _ref: asyncio.sleep(0, result=_ent)
            return c

        monkeypatch.setattr(me_module.telethon_manager, "get_client", _client_uncacheable)
        ok4, _ = await engine.validate_target(acc, grp)
        assert ok4 is True
        assert (1, 70) not in engine._entity_cache


# =====================================================================
# AC09：LRU 容量上限、TTL 过期、多协程并发安全与版本安全驱逐
# =====================================================================
@pytest.mark.asyncio
async def test_ac09_lru_ttl_concurrency_and_version_safe_eviction():
    now_holder = {"t": 1000.0}
    engine = MessageEngine(cache_clock=lambda: now_holder["t"])
    engine.ENTITY_CACHE_MAX_SIZE = 3

    acc1 = _make_account(1, session_data="s1")
    g1 = _make_group(1, chat_id=-1001)
    g2 = _make_group(2, chat_id=-1002)
    g3 = _make_group(3, chat_id=-1003)
    g4 = _make_group(4, chat_id=-1004)

    # 1. LRU 淘汰：写入 g1, g2, g3；访问 g1 使其变最新；再写 g4 应淘汰 g2
    engine._set_cached_target_entity(acc1, g1, tl_types.InputPeerChannel(1, 11), None)
    engine._set_cached_target_entity(acc1, g2, tl_types.InputPeerChannel(2, 22), None)
    engine._set_cached_target_entity(acc1, g3, tl_types.InputPeerChannel(3, 33), None)
    assert engine._get_cached_target_entity(acc1, g1) is not None
    engine._set_cached_target_entity(acc1, g4, tl_types.InputPeerChannel(4, 44), None)
    assert list(engine._entity_cache.keys()) == [(1, 3), (1, 1), (1, 4)]

    # 2. TTL 精确边界：< 3600s 命中，>= 3600s 过期驱逐
    now_holder["t"] = 1000.0 + 3599.9
    assert engine._get_cached_target_entity(acc1, g1) is not None
    now_holder["t"] = 1000.0 + 3600.0
    assert engine._get_cached_target_entity(acc1, g1) is None
    assert (1, 1) not in engine._entity_cache

    # 3. 版本安全驱逐：旧请求持有 entry_v1 迟到报错，不误删并发新写入的 entry_v2
    entry_v1 = engine._set_cached_target_entity(acc1, g1, tl_types.InputPeerChannel(1, 100), None)
    entry_v2 = engine._set_cached_target_entity(acc1, g1, tl_types.InputPeerChannel(1, 200), None)
    assert entry_v1 is not None and entry_v2 is not None and entry_v1.version < entry_v2.version
    assert engine._evict_target_cache(acc1, g1, expected_entry=entry_v1) is False
    assert engine._entity_cache[(1, 1)] is entry_v2
    assert engine._evict_target_cache(acc1, g1, expected_entry=entry_v2) is True
    assert (1, 1) not in engine._entity_cache

    # 4. 多协程并发读写与驱逐：同时覆盖「同键 (1, 10) 高并发交错」与「跨账号同群键隔离」
    engine.ENTITY_CACHE_MAX_SIZE = 512
    shared_acc1 = _make_account(1, session_data="sess-shared-1")
    shared_acc2 = _make_account(2, session_data="sess-shared-2")
    shared_grp = _make_group(10, chat_id=-10010)
    shared_fp1 = engine._build_session_fingerprint(shared_acc1)
    shared_fp2 = engine._build_session_fingerprint(shared_acc2)

    async def _same_key_worker(worker_idx: int, acc_obj: Any, expected_base: int, expected_fp: str):
        for i in range(50):
            peer = tl_types.InputPeerChannel(10, expected_base + worker_idx * 100 + i)
            written = engine._set_cached_target_entity(acc_obj, shared_grp, peer, (i % 3) or None)
            await asyncio.sleep(0)
            got = engine._get_cached_target_entity(acc_obj, shared_grp)
            if got is not None:
                assert got.session_fingerprint == expected_fp
                assert got.input_peer.access_hash // 10000 == expected_base // 10000
            if i % 4 == 0:
                # 若期间已被同键兄弟协程覆写，版本安全驱逐必须返回 False 且保留更新版本
                before = engine._get_cached_target_entity(acc_obj, shared_grp)
                evicted = engine._evict_target_cache(acc_obj, shared_grp, expected_entry=written)
                if before is not None and before is not written:
                    assert evicted is False
            await asyncio.sleep(0)

    # 8 个协程并发交错争用同一键 (1, 10) + 4 个协程同时争用 (2, 10)
    await asyncio.gather(
        *(_same_key_worker(idx, shared_acc1, 10000, shared_fp1) for idx in range(8)),
        *(_same_key_worker(idx, shared_acc2, 20000, shared_fp2) for idx in range(4)),
    )

    # 5. 显式异步屏障交错验证：旧协程读取 entry_old 后让出 -> 新协程同键写入 entry_new -> 旧协程迟到驱逐不误删 entry_new
    engine.clear_entity_cache()
    old_read_done = asyncio.Event()
    new_write_done = asyncio.Event()
    holder: dict[str, Any] = {}
    engine._set_cached_target_entity(shared_acc1, shared_grp, tl_types.InputPeerChannel(10, 10001), None)

    async def _stale_coro():
        e_old = engine._get_cached_target_entity(shared_acc1, shared_grp)
        assert e_old is not None
        holder["old"] = e_old
        old_read_done.set()
        await new_write_done.wait()
        holder["stale_evicted"] = engine._evict_target_cache(
            shared_acc1, shared_grp, expected_entry=e_old
        )

    async def _fresh_coro():
        await old_read_done.wait()
        e_new = engine._set_cached_target_entity(
            shared_acc1, shared_grp, tl_types.InputPeerChannel(10, 10002), None
        )
        holder["new"] = e_new
        new_write_done.set()

    await asyncio.gather(_stale_coro(), _fresh_coro())
    assert holder["stale_evicted"] is False
    assert engine._entity_cache[(1, 10)] is holder["new"]


# =====================================================================
# AC10：显式失效 API 与 5 处 post-commit 钩子（含 verify_code 失败/2FA/回滚负向）
# =====================================================================
@pytest.mark.asyncio
async def test_ac10_explicit_invalidation_and_post_commit_hooks(monkeypatch):
    # 1. 显式 API 维度清理
    engine = MessageEngine()
    a1, a2 = _make_account(1, session_data="s1"), _make_account(2, session_data="s2")
    g1, g2 = _make_group(10, chat_id=-10010), _make_group(20, chat_id=-10020)
    for a in (a1, a2):
        for g in (g1, g2):
            engine._set_cached_target_entity(a, g, tl_types.InputPeerChannel(g.id, a.id * 100), None)
    assert len(engine._entity_cache) == 4
    assert engine.invalidate_entity_cache(account_id=1, group_id=10) == 1
    assert engine.invalidate_entity_cache(group_id=20) == 2
    assert engine.invalidate_entity_cache(account_id=2) == 1
    assert len(engine._entity_cache) == 0

    engine._set_cached_target_entity(a1, g1, tl_types.InputPeerChannel(10, 100), None)
    assert engine.clear_entity_cache() == 1
    assert len(engine._entity_cache) == 0

    # 2. 5 处 post-commit 钩子真实 DB 集成（成功提交清理；失败/need_2fa/回滚不误清）
    db_engine, raw_factory = await _make_db()
    monkeypatch.setattr("app.api.groups.remove_capture_rule_job", lambda _rid: asyncio.sleep(0))
    monkeypatch.setattr("app.api.accounts.remove_capture_rule_job", lambda _rid: asyncio.sleep(0))
    monkeypatch.setattr(
        "app.api.accounts.reconcile_task_jobs",
        lambda *_a, **_kw: asyncio.sleep(0, result=SimpleNamespace(ok=True)),
    )

    try:
        async with raw_factory() as db:
            user = AdminUser(id=1, username="admin", password_hash="x", is_active=True)
            db.add(user)
            db.add(Account(id=1, owner_user_id=1, name="号1", phone="+8613800000001", session_data="s1", is_active=True, status=AccountStatus.ACTIVE))
            db.add(Account(id=2, owner_user_id=1, name="号2", phone="+8613800000002", session_data="s2", is_active=True, status=AccountStatus.ACTIVE))
            db.add(Group(id=10, owner_user_id=1, chat_id=-10010, name="群10", is_active=True))
            db.add(Group(id=20, owner_user_id=1, chat_id=-10020, name="群20", is_active=True))
            await db.commit()

        admin_user = SimpleNamespace(id=1)

        def _seed_global():
            global_message_engine.clear_entity_cache()
            global_message_engine._set_cached_target_entity(a1, g1, tl_types.InputPeerChannel(10, 101), None)
            global_message_engine._set_cached_target_entity(a1, g2, tl_types.InputPeerChannel(20, 102), None)
            global_message_engine._set_cached_target_entity(a2, g1, tl_types.InputPeerChannel(10, 201), None)

        # 2a. update_group 回滚负向 -> 不清缓存；成功 commit -> 仅清 group_id=10
        _seed_global()
        async with raw_factory() as db:
            async def _boom_commit():
                raise RuntimeError("db commit failed")

            monkeypatch.setattr(db, "commit", _boom_commit)
            with pytest.raises(RuntimeError, match="db commit failed"):
                await api_update_group(10, GroupUpdate(name="改名失败"), current_user=admin_user, db=db)
        assert (1, 10) in global_message_engine._entity_cache and (2, 10) in global_message_engine._entity_cache

        async with raw_factory() as db:
            resp = await api_update_group(10, GroupUpdate(name="改名成功"), current_user=admin_user, db=db)
            assert resp["success"] is True
        assert (1, 10) not in global_message_engine._entity_cache
        assert (2, 10) not in global_message_engine._entity_cache
        assert (1, 20) in global_message_engine._entity_cache

        # 2b. delete_group 回滚负向不清；成功 commit -> 仅清 group_id=20
        _seed_global()
        async with raw_factory() as db:
            async def _boom_del_g_commit():
                raise RuntimeError("delete_group commit boom")

            monkeypatch.setattr(db, "commit", _boom_del_g_commit)
            with pytest.raises(RuntimeError, match="delete_group commit boom"):
                await api_delete_group(20, current_user=admin_user, db=db)
        assert (1, 20) in global_message_engine._entity_cache

        async with raw_factory() as db:
            resp_del_g = await api_delete_group(20, current_user=admin_user, db=db)
            assert resp_del_g["success"] is True
        assert (1, 20) not in global_message_engine._entity_cache
        assert (1, 10) in global_message_engine._entity_cache

        # 2c. AccountService.verify_code 负向（失败 / need_2fa / commit 回滚）不清；成功 commit 清 account_id=1
        _seed_global()
        monkeypatch.setattr(
            "app.services.account_service.telethon_manager.sign_in",
            lambda *_a, **_kw: asyncio.sleep(0, result={"success": False, "message": "bad code"}),
        )
        async with raw_factory() as db:
            r_vc_fail = await AccountService.verify_code(db, 1, 1, "00000")
            assert r_vc_fail["success"] is False
        assert (1, 10) in global_message_engine._entity_cache

        monkeypatch.setattr(
            "app.services.account_service.telethon_manager.sign_in",
            lambda *_a, **_kw: asyncio.sleep(0, result={"success": False, "need_2fa": True, "message": "need 2fa"}),
        )
        async with raw_factory() as db:
            r_vc_2fa = await AccountService.verify_code(db, 1, 1, "12345")
            assert r_vc_2fa.get("need_2fa") is True
        assert (1, 10) in global_message_engine._entity_cache

        monkeypatch.setattr(
            "app.services.account_service.telethon_manager.sign_in",
            lambda *_a, **_kw: asyncio.sleep(0, result={"success": True, "session_data": "new-s1", "user_info": {}}),
        )
        async with raw_factory() as db:
            async def _boom_vc_commit():
                raise RuntimeError("verify_code commit boom")

            monkeypatch.setattr(db, "commit", _boom_vc_commit)
            with pytest.raises(RuntimeError, match="verify_code commit boom"):
                await AccountService.verify_code(db, 1, 1, "12345")
        assert (1, 10) in global_message_engine._entity_cache

        async with raw_factory() as db:
            r_vc_ok = await AccountService.verify_code(db, 1, 1, "12345")
            assert r_vc_ok["success"] is True
        assert (1, 10) not in global_message_engine._entity_cache
        assert (1, 20) not in global_message_engine._entity_cache
        assert (2, 10) in global_message_engine._entity_cache

        # 2d. AccountService.logout 回滚负向不清；成功 commit 清 account_id=1
        _seed_global()
        monkeypatch.setattr(
            "app.services.account_service.telethon_manager.disconnect_phone",
            lambda *_a, **_kw: asyncio.sleep(0),
        )
        async with raw_factory() as db:
            async def _boom_logout_commit():
                raise RuntimeError("logout commit boom")

            monkeypatch.setattr(db, "commit", _boom_logout_commit)
            with pytest.raises(RuntimeError, match="logout commit boom"):
                await AccountService.logout(db, 1, 1)
        assert (1, 10) in global_message_engine._entity_cache

        async with raw_factory() as db:
            r_lo_ok = await AccountService.logout(db, 1, 1)
            assert r_lo_ok["success"] is True
        assert (1, 10) not in global_message_engine._entity_cache
        assert (2, 10) in global_message_engine._entity_cache

        # 2e. delete_account 回滚负向不清；成功 commit 清 account_id=2
        _seed_global()
        async with raw_factory() as db:
            async def _boom_del_acc():
                raise RuntimeError("delete_account commit boom")

            monkeypatch.setattr(db, "commit", _boom_del_acc)
            with pytest.raises(RuntimeError, match="delete_account commit boom"):
                await api_delete_account(2, current_user=admin_user, db=db)
        assert (2, 10) in global_message_engine._entity_cache

        async with raw_factory() as db:
            resp_da = await api_delete_account(2, current_user=admin_user, db=db)
            assert resp_da["success"] is True
        assert (2, 10) not in global_message_engine._entity_cache
        assert (1, 10) in global_message_engine._entity_cache
    finally:
        global_message_engine.clear_entity_cache()
        await db_engine.dispose()


# =====================================================================
# AC11：非法/受限实体与 Mock 桩安全过滤（不入进程缓存，保持单会话兼容）
# =====================================================================
@pytest.mark.asyncio
async def test_ac11_whitelist_and_mock_compat(monkeypatch):
    engine = MessageEngine()
    acc = _make_account(1, session_data="sess-wl")
    grp = _make_group(80, chat_id=-100800, invite_link="https://t.me/+wl")

    # 1. 白名单正例：Channel / Chat / User / InputPeer*
    assert engine._extract_cacheable_input_peer(_make_tl_channel(10, 999)) == tl_types.InputPeerChannel(10, 999)
    assert engine._extract_cacheable_input_peer(_make_tl_chat(20)) == tl_types.InputPeerChat(20)
    assert engine._extract_cacheable_input_peer(_make_tl_user(30, 888)) == tl_types.InputPeerUser(30, 888)
    assert engine._extract_cacheable_input_peer(tl_types.InputPeerChannel(10, -5)) == tl_types.InputPeerChannel(10, -5)

    # 2. 白名单负例：全部拒绝入进程缓存
    disallowed = [
        tl_types.ChannelForbidden(id=10, access_hash=999, title="Forbidden"),
        tl_types.ChatForbidden(id=20, title="Forbidden"),
        tl_types.ChatEmpty(id=20),
        tl_types.UserEmpty(id=30),
        _make_tl_channel(10, 999, min_flag=True),
        _make_tl_user(30, 888, is_self=True),
        _make_tl_user(30, 888, min_flag=True),
        tl_types.InputPeerEmpty(),
        tl_types.InputPeerSelf(),
        SimpleNamespace(id=10, access_hash=999),
        "mock-entity-string",
    ]
    for bad in disallowed:
        assert engine._extract_cacheable_input_peer(bad) is None

    # 3. 端到端：Mock 桩字符串不入进程缓存（跨连接重新解析），但在同一 TelethonSendSession 内复用
    resolve_n = {"n": 0}

    async def _fake_mock_client(_sess):
        c = _BaseFakeClient()

        async def _get_entity(ref):
            resolve_n["n"] += 1
            return "mock-entity-string"

        c.get_entity = _get_entity
        return c

    monkeypatch.setattr(me_module.telethon_manager, "get_client", _fake_mock_client)
    assert (await engine.send(acc, grp, "m1", max_retries=0)).success
    assert (1, 80) not in engine._entity_cache
    assert (await engine.send(acc, grp, "m2", max_retries=0)).success
    assert resolve_n["n"] == 2  # 跨连接不产生假命中

    resolve_n["n"] = 0
    async with engine.batch_session(acc) as sess:
        assert (await engine.send(acc, grp, "s1", max_retries=0, session=sess)).success
        assert (await engine.send(acc, grp, "s2", max_retries=0, session=sess)).success
    assert resolve_n["n"] == 1  # 同会话 resolved_targets 仍兼容复用
    assert (1, 80) not in engine._entity_cache
