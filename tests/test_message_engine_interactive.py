import asyncio
from datetime import datetime, timezone
import importlib
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from telethon import types

from app.db.base import Base, register_models
from app.models.account import Account, AccountStatus, AccountType
from app.models.admin_user import AdminUser
from app.models.group import Group
from app.models.task import Task, TaskStatus
from app.models.task_message import TaskMessage
from app.models.task_queue_item import TaskQueueItem, TaskQueueStatus
from app.services.message_engine import InteractiveResult, MessageEngine
from app.services.task_queue_service import TaskQueueService
from app.workers import scheduler as scheduler_module
from app.workers.task_executor import TaskExecutor

me_module = importlib.import_module("app.services.message_engine")
executor_module = importlib.import_module("app.workers.task_executor")


class _FakeForumClient:
    def __init__(self, messages_to_return, *, short_sent=True, topic_id=50):
        self.messages = list(messages_to_return)
        self.short_sent = short_sent
        self.topic_id = topic_id
        self.connected = True
        self.sent_payloads: list[str] = []

    def is_connected(self):
        return self.connected

    async def disconnect(self):
        self.connected = False

    async def get_me(self):
        return SimpleNamespace(id=1001)

    async def get_entity(self, target):
        if str(target) == "@game_bot":
            return SimpleNamespace(id=9999, username="game_bot")
        return SimpleNamespace(id=-100123456)

    async def get_messages(self, entity, ids=None, limit=25, min_id=0):
        if ids is not None:
            return SimpleNamespace(
                id=self.topic_id,
                reply_to=SimpleNamespace(forum_topic=True, reply_to_top_id=self.topic_id, reply_to_msg_id=self.topic_id),
            )
        return [m for m in self.messages if m.id > (min_id or 0)]

    async def __call__(self, req):
        self.sent_payloads.append(req.message)
        if self.short_sent:
            return types.UpdateShortSentMessage(
                id=200, pts=1, pts_count=1, date=datetime.now(timezone.utc)
            )
        return SimpleNamespace(id=200, updates=[])

    async def send_message(self, entity, content):
        self.sent_payloads.append(content)
        return SimpleNamespace(id=200)


@pytest.mark.asyncio
async def test_ac07_forum_short_sent_id_anti_cross_room_and_template_dot_prefix(monkeypatch):
    """AC07 / R06 / CR-06：论坛 UpdateShortSentMessage、同 Bot 回复他人防串房、缺变量 0 发送、normalize_dot_prefix 两值。"""
    # 构造混淆消息池：
    # 201: 自身消息
    # 202: 其他 Bot 消息
    # 203: 目标 Bot 在其他论坛帖子(topic 99)里的消息
    # 204: 目标 Bot 回复群内他人(reply_to_msg_id=188)的房间号（必须排除防串房！）
    # 205: 目标 Bot 直接回复我方(reply_to_msg_id=200)且在同一论坛 topic 50 的真正回复
    msgs = [
        SimpleNamespace(id=201, out=True, sender_id=1001, raw_text="房间号：SELF", reply_to=SimpleNamespace(reply_to_top_id=50, reply_to_msg_id=200)),
        SimpleNamespace(id=202, out=False, sender_id=8888, raw_text="房间号：OTHER_BOT", reply_to=SimpleNamespace(reply_to_top_id=50, reply_to_msg_id=200)),
        SimpleNamespace(id=203, out=False, sender_id=9999, raw_text="房间号：WRONG_TOPIC", reply_to=SimpleNamespace(reply_to_top_id=99, reply_to_msg_id=99)),
        SimpleNamespace(id=204, out=False, sender_id=9999, raw_text="房间号：OTHER_PLAYER_999", reply_to=SimpleNamespace(reply_to_top_id=50, reply_to_msg_id=188)),
        SimpleNamespace(id=205, out=False, sender_id=9999, raw_text="开启成功，房间号：REAL_777", reply_to=SimpleNamespace(reply_to_top_id=50, reply_to_msg_id=200)),
    ]
    fake_client = _FakeForumClient(msgs, short_sent=True, topic_id=50)

    async def fake_get_client(_session):
        fake_client.connected = True
        return fake_client

    monkeypatch.setattr(me_module.telethon_manager, "get_client", fake_get_client)

    me = MessageEngine()
    acc = Account(id=1, account_type=AccountType.USER, session_data="enc", is_active=True, custom_vars_json='{"realm":"元婴"}')
    group = Group(id=1, chat_id=-100123456, invite_link="https://t.me/c/123456/50")

    # 1. 缺模板变量：直接报错且 0 发送
    missing_res = await me.send_and_wait_reply(
        acc,
        group,
        ".加入 {{ctx.missing_id}}",
        render=True,
        ctx={},
    )
    assert missing_res.status == "send_failed"
    assert len(fake_client.sent_payloads) == 0

    # 2. normalize_dot_prefix=True + 论坛直接回复优先 + 变量提取
    res = await me.send_and_wait_reply(
        acc,
        group,
        "。开启 {{account.realm}}",
        bot_identifier="@game_bot",
        timeout_seconds=1.0,
        poll_interval_seconds=0.05,
        extract_vars={"room_id": r"房间号[：:\s]*([A-Za-z0-9_-]+)"},
        required_vars=["room_id"],
        normalize_dot_prefix=True,
        render=True,
    )
    assert res.success is True
    assert res.status == "success"
    assert res.sent_message_id == 200
    assert fake_client.sent_payloads[-1] == ".开启 元婴"
    assert res.extracted_vars["room_id"] == "REAL_777"
    assert res.bot_reply_msg_id == 205

    # 3. 仅有“同 Bot 回复他人”消息时，不得误抓（超时而非返回 OTHER_PLAYER_999）
    fake_client_only_other = _FakeForumClient([msgs[3]], short_sent=True, topic_id=50)
    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=fake_client_only_other))
    res_anti = await me.send_and_wait_reply(
        acc,
        group,
        "。保留原样",
        bot_identifier="@game_bot",
        timeout_seconds=0.15,
        poll_interval_seconds=0.05,
        extract_vars={"room_id": r"房间号[：:\s]*([A-Za-z0-9_-]+)"},
        required_vars=["room_id"],
        normalize_dot_prefix=False,
        render=True,
    )
    assert res_anti.success is False
    assert res_anti.status == "timeout"
    assert fake_client_only_other.sent_payloads[-1] == "。保留原样"

    # 4. 直接回复但缺必填变量 -> extract_failed
    no_room_msg = SimpleNamespace(
        id=206, out=False, sender_id=9999, raw_text="开启成功但无编号", reply_to=SimpleNamespace(reply_to_top_id=50, reply_to_msg_id=200)
    )
    fake_client_missing_var = _FakeForumClient([no_room_msg], short_sent=True, topic_id=50)
    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=fake_client_missing_var))
    res_miss_var = await me.send_and_wait_reply(
        acc,
        group,
        ".开启",
        bot_identifier="@game_bot",
        timeout_seconds=0.3,
        poll_interval_seconds=0.05,
        extract_vars={"room_id": r"房间号[：:\s]*([A-Za-z0-9_-]+)"},
        required_vars=["room_id"],
    )
    assert res_miss_var.success is False
    assert res_miss_var.status == "extract_failed"

    # 5. CR-C03 & CR-C09：普通非论坛群 + 空捕获拒绝 + 非直接回复含反挂机词优先于 match_contains + 无新鲜边界 Fail-Closed
    class _NormalGroupClient:
        def __init__(self, reply_msgs, *, sent_id=500, pre_msgs=None):
            self.reply_msgs = list(reply_msgs)
            self.pre_msgs = list(pre_msgs or [])
            self.sent_id = sent_id
            self.connected = True
            self.sent = False

        def is_connected(self):
            return self.connected

        async def disconnect(self):
            self.connected = False

        async def get_me(self):
            return SimpleNamespace(id=1001)

        async def get_entity(self, target):
            if str(target) == "@game_bot":
                return SimpleNamespace(id=9999, username="game_bot")
            return SimpleNamespace(id=-100999)

        async def send_message(self, entity, content):
            self.sent = True
            return SimpleNamespace(id=self.sent_id)

        async def get_messages(self, entity, limit=25, min_id=0):
            if not self.sent:
                return self.pre_msgs
            return [m for m in self.reply_msgs if m.id > (min_id or 0)]

    normal_group = Group(id=2, chat_id=-100999, invite_link=None)

    # 5a. 普通非论坛群直接回复提取
    norm_client = _NormalGroupClient(
        [
            SimpleNamespace(id=501, out=False, sender_id=9999, raw_text="房间号：NORM_88", reply_to=SimpleNamespace(reply_to_msg_id=500)),
        ]
    )
    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=norm_client))
    norm_res = await me.send_and_wait_reply(
        acc,
        normal_group,
        ".开房",
        bot_identifier="@game_bot",
        timeout_seconds=0.5,
        poll_interval_seconds=0.05,
        extract_vars={"room_id": r"房间号[：:\s]*([A-Za-z0-9_-]+)"},
        required_vars=["room_id"],
    )
    assert norm_res.success is True and norm_res.extracted_vars["room_id"] == "NORM_88"

    # 5b. CR-C03：空捕获 "" 不得满足 required_vars
    empty_cap_client = _NormalGroupClient(
        [
            SimpleNamespace(id=502, out=False, sender_id=9999, raw_text="房间号：   ", reply_to=SimpleNamespace(reply_to_msg_id=500)),
        ]
    )
    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=empty_cap_client))
    empty_cap_res = await me.send_and_wait_reply(
        acc,
        normal_group,
        ".开房",
        bot_identifier="@game_bot",
        timeout_seconds=0.3,
        poll_interval_seconds=0.05,
        extract_vars={"room_id": r"房间号[：:\s]*(.*)"},
        required_vars=["room_id"],
    )
    assert empty_cap_res.success is False and empty_cap_res.status == "extract_failed"

    # 5c. CR-C03：非直接回复含反挂机词但不含 match_contains -> 仍优先触发 human_verify
    hv_non_direct = _NormalGroupClient(
        [
            SimpleNamespace(id=503, out=False, sender_id=9999, raw_text="系统提示：请输入验证码完成自证", reply_to=None),
        ]
    )
    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=hv_non_direct))
    hv_res = await me.send_and_wait_reply(
        acc,
        normal_group,
        ".开房",
        bot_identifier="@game_bot",
        timeout_seconds=0.5,
        poll_interval_seconds=0.05,
        match_contains="房间号",
        human_verify_keywords=["自证", "验证码"],
    )
    assert hv_res.success is False and hv_res.status == "human_verify"

    # 5d. CR-C03：无 sent_id 且无发送前基线时 Fail-Closed，绝不从 min_id=0 抓历史旧开房消息
    old_history_client = _NormalGroupClient(
        [SimpleNamespace(id=10, out=False, sender_id=9999, raw_text="房间号：OLD_ROOM", reply_to=None)],
        sent_id=None,
        pre_msgs=[],
    )
    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=old_history_client))
    fc_res = await me.send_and_wait_reply(
        acc,
        normal_group,
        ".开房",
        bot_identifier="@game_bot",
        timeout_seconds=0.3,
        poll_interval_seconds=0.05,
        extract_vars={"room_id": r"房间号[：:\s]*([A-Za-z0-9_-]+)"},
        required_vars=["room_id"],
    )
    assert fc_res.success is False and fc_res.status == "timeout"
    assert "新鲜边界" in (fc_res.error or "")


@pytest.mark.asyncio
async def test_ac08_daily_task_human_verify_disables_account_and_blocks_all_sends(monkeypatch):
    """AC08 / CR-01 / D03：日常任务命中反挂机词立即停用账号、取消待执行队列并暂停单号任务，停用期间全入口 0 发送。"""
    register_models()
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    session_factory = async_sessionmaker(engine, expire_on_commit=False)

    try:
        async with session_factory() as db:
            db.add(AdminUser(id=1, username="admin", password_hash="x"))
            db.add(
                Account(
                    id=1,
                    owner_user_id=1,
                    name="风控测试号",
                    account_type=AccountType.USER,
                    status=AccountStatus.ACTIVE,
                    is_active=True,
                )
            )
            db.add(Group(id=1, owner_user_id=1, chat_id=-1001, name="G1"))
            t = Task(
                id=1,
                owner_user_id=1,
                name="单号闭关",
                account_id=1,
                group_id=1,
                capture_reply=True,
                bot_identifier="@game_bot",
                random_delay_min=0,
                random_delay_max=0,
                status=TaskStatus.ACTIVE,
                is_active=True,
            )
            t.messages = [TaskMessage(sort_order=0, content=".闭关修炼")]
            db.add(t)
            await db.commit()

            # 入队 2 条（第 1 条执行触发反挂机，第 2 条应被自动取消）
            q1 = await TaskQueueService.enqueue(db, t)
            q2 = await TaskQueueService.enqueue(db, t)
            await db.commit()
            q1_id, q2_id = q1.id, q2.id

        executor = TaskExecutor()
        send_calls = 0

        class _DummySession:
            async def __aenter__(self):
                return self

            async def __aexit__(self, *a):
                return False

        async def fake_send_and_wait(*args, **kwargs):
            nonlocal send_calls
            send_calls += 1
            return InteractiveResult(
                success=False,
                status="human_verify",
                sent_message_id=301,
                bot_reply_text="触发反挂机，请输入 .自证 1234",
                bot_reply_msg_id=302,
                matched_keywords=["自证"],
                error="命中反挂机验证关键词: 自证",
                execution_time_ms=10.0,
            )

        monkeypatch.setattr(executor_module.message_engine, "batch_session", lambda acc: _DummySession())
        monkeypatch.setattr(executor_module.message_engine, "send_and_wait_reply", fake_send_and_wait)
        monkeypatch.setattr(executor_module.rate_limiter, "check_all", lambda _a, _g: asyncio.sleep(0, result={"allowed": True, "reason": ""}))
        monkeypatch.setattr(executor, "acquire_account_lock", lambda _a: asyncio.sleep(0, result="tok"))
        monkeypatch.setattr(executor, "release_account_lock", lambda _a, _t: asyncio.sleep(0))
        monkeypatch.setattr(scheduler_module, "remove_task_job", lambda _tid: asyncio.sleep(0, result=True))

        async with session_factory() as db:
            claimed = await TaskQueueService.claim(db, q1_id)
        await executor._run_queue_item(claimed.id, session_factory, execution_token=claimed.execution_token)

        # 验证账号已停用、单账号任务已暂停、同账号待执行队列项已取消
        async with session_factory() as db:
            acc = await db.get(Account, 1)
            assert acc.is_active is False
            t1 = await db.get(Task, 1)
            assert t1.status == TaskStatus.PAUSED
            assert t1.is_active is False
            q2_row = await db.get(TaskQueueItem, q2_id)
            assert q2_row.status == TaskQueueStatus.CANCELLED

            # 停用期间：retry_item 被拒、enqueue_for_task 跳过、MessageEngine.send 被拦截
            ok_retry, msg_retry, _ = await TaskQueueService.retry_item(db, q2_id, 1)
            assert ok_retry is False
            assert "停用" in msg_retry

            enq_res = await TaskQueueService.enqueue_for_task(db, 1)
            assert enq_res["enqueued_count"] == 0

            me = MessageEngine()
            direct_res = await me.send(acc, Group(id=1, chat_id=-1001), ".试探发送")
            assert direct_res.success is False
            assert "inactive" in (direct_res.error or "").lower()

        assert send_calls == 1

        # 人工恢复账号启用状态后可正常重试与发信
        async with session_factory() as db:
            acc = await db.get(Account, 1)
            acc.is_active = True
            await db.commit()
            ok_retry2, _, retried = await TaskQueueService.retry_item(db, q2_id, 1)
            assert ok_retry2 is True and retried is not None
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_send_and_wait_reply_prefers_direct_reply_over_broadcast_and_returns_reply_date(monkeypatch):
    """AC03-3：旧公共路径 send_and_wait_reply 同批直接回复优先于非 Reply 广播，并透传 bot_reply_date。"""
    reply_ts = datetime(2026, 12, 22, 10, 0, 0, tzinfo=timezone.utc)
    msgs = [
        SimpleNamespace(
            id=601,
            out=False,
            sender_id=9999,
            raw_text="房间号：BROADCAST_NOISE",
            date=reply_ts,
            reply_to=None,
        ),
        SimpleNamespace(
            id=602,
            out=False,
            sender_id=9999,
            raw_text="房间号：DIRECT_REAL",
            date=reply_ts,
            reply_to=SimpleNamespace(reply_to_msg_id=600),
        ),
    ]

    class _DirectPriorityClient:
        def __init__(self):
            self.connected = True
            self.sent = False

        def is_connected(self):
            return self.connected

        async def disconnect(self):
            self.connected = False

        async def get_me(self):
            return SimpleNamespace(id=1001)

        async def get_entity(self, target):
            if str(target) == "@game_bot":
                return SimpleNamespace(id=9999, username="game_bot")
            return SimpleNamespace(id=-100999)

        async def send_message(self, entity, content):
            self.sent = True
            return SimpleNamespace(id=600)

        async def get_messages(self, entity, limit=25, min_id=0):
            if not self.sent:
                return []
            # 刻意让广播排在前面，校验直接回复优先
            return [m for m in msgs if m.id > (min_id or 0)]

    client = _DirectPriorityClient()
    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=client))

    me = MessageEngine()
    acc = Account(id=1, account_type=AccountType.USER, session_data="enc", is_active=True)
    group = Group(id=2, chat_id=-100999)
    res = await me.send_and_wait_reply(
        acc,
        group,
        ".开房",
        bot_identifier="@game_bot",
        timeout_seconds=0.5,
        poll_interval_seconds=0.05,
        extract_vars={"room_id": r"房间号[：:\s]*([A-Za-z0-9_-]+)"},
        required_vars=["room_id"],
    )
    assert res.success is True
    assert res.bot_reply_msg_id == 602
    assert res.extracted_vars["room_id"] == "DIRECT_REAL"
    assert res.bot_reply_date == reply_ts


REAL_GUXIU_RECRUIT_TEXT = (
    "🗝️ 【古修秘匣·召集】（灵石豪赌场（每人押 20,000 灵石））\n"
    "@hallopey（今日 0/6） 在荒冢深处摸出一座流转禁纹的古修秘匣，正寻 3–4 位不同主魂道友 合力破禁！\n"
    "60 秒内发 .共探秘匣 入局（满 4 人秒开，满 3 人发起人可 .破匣；集结中发起人可 .请离 @道友，人数不足自动退还筹码）。\n"
    "每主魂每日限 6 局（打满不可再入）。当前入局（1/4）：@hallopey（今日 0/6）"
)


def _utf16_span(text: str, needle: str) -> tuple[int, int]:
    idx = text.index(needle)
    offset = len(text[:idx].encode("utf-16-le")) // 2
    length = len(needle.encode("utf-16-le")) // 2
    return offset, length


def _load_guxiu_open_box_wait_reply() -> dict:
    tpl_path = (
        Path(__file__).resolve().parent.parent
        / "docs"
        / "command-sets"
        / "fanren-xiuxian-template.v1.json"
    )
    bundle = json.loads(tpl_path.read_text(encoding="utf-8"))
    for pb in bundle["playbooks"]:
        if pb["code"] == "activity_guxiu_mixia":
            for step in pb["steps"]:
                if step["id"] == "open_box":
                    return dict(step["wait_reply"])
    raise AssertionError("activity_guxiu_mixia.open_box not found")


class _FlexibleReplyClient:
    """可控客户端 mock：支持自定义 get_me、多轮编辑消息与自定义发送返回。"""

    def __init__(
        self,
        *,
        me_obj: Any,
        poll_batches: list[list[Any]],
        sent_id: int | None = 500,
        pre_msgs: list[Any] | None = None,
        forum_updates: Any = None,
        topic_id: int | None = None,
    ):
        self.me_obj = me_obj
        self.poll_batches = list(poll_batches)
        self.poll_idx = 0
        self.sent_id = sent_id
        self.pre_msgs = list(pre_msgs or [])
        self.forum_updates = forum_updates
        self.topic_id = topic_id
        self.connected = True
        self.sent = False

    def is_connected(self):
        return self.connected

    async def disconnect(self):
        self.connected = False

    async def get_me(self):
        return self.me_obj

    async def get_entity(self, target):
        if str(target) == "@game_bot":
            return SimpleNamespace(id=9999, username="game_bot")
        return SimpleNamespace(id=-100999)

    async def send_message(self, entity, content):
        self.sent = True
        return SimpleNamespace(id=self.sent_id)

    async def __call__(self, req):
        self.sent = True
        if self.forum_updates is not None:
            return self.forum_updates
        return types.UpdateShortSentMessage(
            id=self.sent_id or 500, pts=1, pts_count=1, date=datetime.now(timezone.utc)
        )

    async def get_messages(self, entity, ids=None, limit=25, min_id=0):
        if ids is not None and self.topic_id is not None:
            return SimpleNamespace(
                id=self.topic_id,
                reply_to=SimpleNamespace(
                    forum_topic=True,
                    reply_to_top_id=self.topic_id,
                    reply_to_msg_id=self.topic_id,
                ),
            )
        if not self.sent:
            return self.pre_msgs
        if not self.poll_batches:
            return []
        idx = min(self.poll_idx, len(self.poll_batches) - 1)
        self.poll_idx += 1
        return [m for m in self.poll_batches[idx] if m.id > (min_id or 0)]


@pytest.mark.asyncio
async def test_guxiu_mixia_real_bot_reply_mentions_utf16_text_url_identities_and_negative_cases(
    monkeypatch,
):
    """覆盖古修秘匣真实 Bot 回复：TextUrl、UTF-16 emoji 偏移、扩展本方身份、编辑重评及防误匹配负例。"""
    me = MessageEngine()
    open_box_cfg = _load_guxiu_open_box_wait_reply()
    normal_group = Group(id=10, chat_id=-100999, invite_link=None)
    off, ln = _utf16_span(REAL_GUXIU_RECRUIT_TEXT, "@hallopey")

    # 确认 UTF-16 偏移确实与 Python str 索引不同（因首行含 🗝️ surrogate pair）
    assert off != REAL_GUXIU_RECRUIT_TEXT.index("@hallopey")
    assert MessageEngine._slice_utf16(REAL_GUXIU_RECRUIT_TEXT, off, ln) == "@hallopey"

    async def _run_case(
        *,
        acc: Account,
        me_obj: Any,
        poll_batches: list[list[Any]],
        timeout_seconds: float = 0.4,
    ) -> InteractiveResult:
        client = _FlexibleReplyClient(me_obj=me_obj, poll_batches=poll_batches)
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda _s: asyncio.sleep(0, result=client),
        )
        return await me.send_and_wait_reply(
            acc,
            normal_group,
            ".古修秘匣 20000",
            bot_identifier="@game_bot",
            timeout_seconds=timeout_seconds,
            poll_interval_seconds=0.05,
            reply_match_mode=open_box_cfg["reply_match_mode"],
            success_keywords=open_box_cfg["success_keywords"],
            failure_keywords=open_box_cfg["failure_keywords"],
        )

    # 1. 非 Reply + MessageEntityTextUrl("tg://user?id=1001")（即使 username 为空、昵称完全不同）
    for url in ("tg://user?id=1001", "tg://openmessage?user_id=1001&src=bot"):
        msg_text_url = SimpleNamespace(
            id=501,
            out=False,
            sender_id=9999,
            raw_text=REAL_GUXIU_RECRUIT_TEXT,
            reply_to=None,
            entities=[types.MessageEntityTextUrl(offset=off, length=ln, url=url)],
        )
        res_tu = await _run_case(
            acc=Account(id=1, name="无关备注名", account_type=AccountType.USER, session_data="enc", is_active=True),
            me_obj=SimpleNamespace(id=1001, username=None, first_name="玄冥"),
            poll_batches=[[msg_text_url]],
        )
        assert res_tu.success is True and res_tu.status == "success", url
        assert res_tu.bot_reply_msg_id == 501

    # 2. 非 Reply + MessageEntityMention（🗝️ 后真实 UTF-16 offset）+ 各类本方身份来源
    msg_utf16_mention = SimpleNamespace(
        id=502,
        out=False,
        sender_id=9999,
        raw_text=REAL_GUXIU_RECRUIT_TEXT,
        reply_to=None,
        entities=[types.MessageEntityMention(offset=off, length=ln)],
    )
    identity_cases = [
        # 2a. me.username
        (
            "username",
            Account(id=1, name="大号", account_type=AccountType.USER, session_data="enc", is_active=True),
            SimpleNamespace(id=1001, username="hallopey", first_name="甲"),
        ),
        # 2b. me.usernames 活跃附加用户名
        (
            "extra_usernames",
            Account(id=1, name="大号", account_type=AccountType.USER, session_data="enc", is_active=True),
            SimpleNamespace(
                id=1001,
                username="other_main",
                first_name="甲",
                usernames=[
                    SimpleNamespace(username="disabled_old", active=False),
                    SimpleNamespace(username="hallopey", active=True),
                ],
            ),
        ),
        # 2c. first_name + last_name（无空格拼接）
        (
            "first_last_concat",
            Account(id=1, name="大号", account_type=AccountType.USER, session_data="enc", is_active=True),
            SimpleNamespace(id=1001, username=None, first_name="hallo", last_name="pey"),
        ),
        # 2d. custom_vars_json.dao_name
        (
            "custom_vars_dao_name",
            Account(
                id=1,
                name="大号",
                account_type=AccountType.USER,
                session_data="enc",
                is_active=True,
                custom_vars_json='{"dao_name": "@hallopey", "realm": "元婴"}',
            ),
            SimpleNamespace(id=1001, username=None, first_name="乙"),
        ),
    ]
    for label, acc_obj, me_obj in identity_cases:
        res_id = await _run_case(acc=acc_obj, me_obj=me_obj, poll_batches=[[msg_utf16_mention]])
        assert res_id.success is True and res_id.status == "success", label

    # 2e. 停用附加用户名（active=False）和非法 custom_vars_json 不得误命中或抛异常
    res_inactive_extra = await _run_case(
        acc=Account(
            id=1,
            name="大号",
            account_type=AccountType.USER,
            session_data="enc",
            is_active=True,
            custom_vars_json="{broken-json",
        ),
        me_obj=SimpleNamespace(
            id=1001,
            username="unrelated_user",
            first_name="丙",
            usernames=[SimpleNamespace(username="hallopey", active=False)],
        ),
        poll_batches=[[msg_utf16_mention]],
        timeout_seconds=0.15,
    )
    assert res_inactive_extra.success is False and res_inactive_extra.status == "timeout"

    # 3. Bot 先发占位消息后编辑为真实召集消息（同一 msg_id=503 文本变化 -> 重新评估成功）
    placeholder_msg = SimpleNamespace(
        id=503,
        out=False,
        sender_id=9999,
        raw_text="正在推演禁纹，请稍候...",
        reply_to=SimpleNamespace(reply_to_msg_id=500),
    )
    edited_recruit_msg = SimpleNamespace(
        id=503,
        out=False,
        sender_id=9999,
        raw_text=REAL_GUXIU_RECRUIT_TEXT,
        reply_to=SimpleNamespace(reply_to_msg_id=500),
        entities=[types.MessageEntityTextUrl(offset=off, length=ln, url="tg://user?id=1001")],
    )
    res_edited = await _run_case(
        acc=Account(id=1, name="大号", account_type=AccountType.USER, session_data="enc", is_active=True),
        me_obj=SimpleNamespace(id=1001, username="hallopey", first_name="甲"),
        poll_batches=[[placeholder_msg], [edited_recruit_msg]],
    )
    assert res_edited.success is True and res_edited.status == "success"
    assert res_edited.bot_reply_msg_id == 503

    # 4. 负例防误匹配：他人发起同款古修秘匣召集（@other_player + tg://user?id=2002）-> 严格超时忽略
    other_recruit_text = REAL_GUXIU_RECRUIT_TEXT.replace("@hallopey", "@other_player")
    other_off, other_ln = _utf16_span(other_recruit_text, "@other_player")
    msg_other_recruit = SimpleNamespace(
        id=504,
        out=False,
        sender_id=9999,
        raw_text=other_recruit_text,
        reply_to=None,
        entities=[types.MessageEntityTextUrl(offset=other_off, length=other_ln, url="tg://user?id=2002")],
    )
    res_other = await _run_case(
        acc=Account(id=1, name="大号", account_type=AccountType.USER, session_data="enc", is_active=True),
        me_obj=SimpleNamespace(id=1001, username="hallopey", first_name="甲"),
        poll_batches=[[msg_other_recruit]],
        timeout_seconds=0.15,
    )
    assert res_other.success is False and res_other.status == "timeout"

    # 5. 负例防误匹配：普通网页 TextUrl 不应触发本方归属命中
    msg_http_url = SimpleNamespace(
        id=505,
        out=False,
        sender_id=9999,
        raw_text="【古修秘匣·召集】查看活动说明",
        reply_to=None,
        entities=[types.MessageEntityTextUrl(offset=0, length=4, url="https://example.com/box")],
    )
    res_http = await _run_case(
        acc=Account(id=1, name="大号", account_type=AccountType.USER, session_data="enc", is_active=True),
        me_obj=SimpleNamespace(id=1001, username="hallopey", first_name="甲"),
        poll_batches=[[msg_http_url]],
        timeout_seconds=0.15,
    )
    assert res_http.success is False and res_http.status == "timeout"

    # 6. 真实失败文案仍准确返回 failure（不因移除裸“不足”而漏判）
    for fail_text in (
        "灵石不足，无法发起古修秘匣",
        "筹码不足，无法入局",
        "古修秘匣冷却中，请稍后再试",
        "同一主魂不可重复入局",
        "道友正在闭关，无法开启古修秘匣",
    ):
        msg_fail = SimpleNamespace(
            id=506,
            out=False,
            sender_id=9999,
            raw_text=fail_text,
            reply_to=SimpleNamespace(reply_to_msg_id=500),
        )
        res_fail = await _run_case(
            acc=Account(id=1, name="大号", account_type=AccountType.USER, session_data="enc", is_active=True),
            me_obj=SimpleNamespace(id=1001, username="hallopey", first_name="甲"),
            poll_batches=[[msg_fail]],
        )
        assert res_fail.success is False and res_fail.status == "failure", fail_text


@pytest.mark.asyncio
async def test_forum_updates_extract_sent_id_general_topic_and_pre_send_fallback(monkeypatch):
    """覆盖活跃群 Updates 混入他人消息、General 主题（topic_id=1）顶层消息及 sent_msg_id 缺失回退。"""
    me = MessageEngine()
    open_box_cfg = _load_guxiu_open_box_wait_reply()
    acc = Account(id=1, name="大号", account_type=AccountType.USER, session_data="enc", is_active=True)

    # 1. _extract_sent_message_id 优先 UpdateMessageID 与 out=True，不被前面他人消息(out=False)污染
    other_ch_upd = types.UpdateNewChannelMessage(
        message=SimpleNamespace(id=199, out=False), pts=1, pts_count=1
    )
    own_msg_id_upd = types.UpdateMessageID(id=200, random_id=123456)
    own_ch_upd = types.UpdateNewChannelMessage(
        message=SimpleNamespace(id=201, out=True), pts=2, pts_count=1
    )
    assert (
        MessageEngine._extract_sent_message_id(
            SimpleNamespace(updates=[other_ch_upd, own_msg_id_upd, own_ch_upd])
        )
        == 200
    )
    assert (
        MessageEngine._extract_sent_message_id(
            SimpleNamespace(updates=[other_ch_upd, own_ch_upd])
        )
        == 201
    )
    assert (
        MessageEngine._extract_sent_message_id(SimpleNamespace(updates=[other_ch_upd]))
        is None
    )

    # 端到端论坛活跃群发送：Updates 夹带他人消息(199) + 我方 UpdateMessageID(200) -> 识别对 200 的直接回复
    forum_group = Group(id=20, chat_id=-100999, invite_link="https://t.me/c/999/50")
    direct_reply_200 = SimpleNamespace(
        id=205,
        out=False,
        sender_id=9999,
        raw_text=REAL_GUXIU_RECRUIT_TEXT,
        reply_to=SimpleNamespace(reply_to_top_id=50, reply_to_msg_id=200),
    )
    client_forum = _FlexibleReplyClient(
        me_obj=SimpleNamespace(id=1001, username="hallopey"),
        poll_batches=[[direct_reply_200]],
        forum_updates=SimpleNamespace(updates=[other_ch_upd, own_msg_id_upd]),
        topic_id=50,
    )
    monkeypatch.setattr(
        me_module.telethon_manager,
        "get_client",
        lambda _s: asyncio.sleep(0, result=client_forum),
    )
    res_forum = await me.send_and_wait_reply(
        acc,
        forum_group,
        ".古修秘匣 20000",
        bot_identifier="@game_bot",
        timeout_seconds=0.4,
        poll_interval_seconds=0.05,
        reply_match_mode=open_box_cfg["reply_match_mode"],
        success_keywords=open_box_cfg["success_keywords"],
        failure_keywords=open_box_cfg["failure_keywords"],
    )
    assert res_forum.success is True and res_forum.sent_message_id == 200 and res_forum.bot_reply_msg_id == 205

    # 2. 论坛 General 主题（topic_id=1）顶层无 reply_to 召集消息应放行；非 General 主题（topic_id=50）仍拦截
    off, ln = _utf16_span(REAL_GUXIU_RECRUIT_TEXT, "@hallopey")
    top_level_recruit = SimpleNamespace(
        id=305,
        out=False,
        sender_id=9999,
        raw_text=REAL_GUXIU_RECRUIT_TEXT,
        reply_to=None,
        entities=[types.MessageEntityTextUrl(offset=off, length=ln, url="tg://user?id=1001")],
    )
    general_group = Group(id=21, chat_id=-100999, invite_link="https://t.me/c/999/1")
    client_general = _FlexibleReplyClient(
        me_obj=SimpleNamespace(id=1001, username=None),
        poll_batches=[[top_level_recruit]],
        sent_id=300,
        topic_id=1,
    )
    monkeypatch.setattr(
        me_module.telethon_manager,
        "get_client",
        lambda _s: asyncio.sleep(0, result=client_general),
    )
    res_general = await me.send_and_wait_reply(
        acc,
        general_group,
        ".古修秘匣 20000",
        bot_identifier="@game_bot",
        timeout_seconds=0.4,
        poll_interval_seconds=0.05,
        reply_match_mode=open_box_cfg["reply_match_mode"],
        success_keywords=open_box_cfg["success_keywords"],
        failure_keywords=open_box_cfg["failure_keywords"],
    )
    assert res_general.success is True and res_general.bot_reply_msg_id == 305

    # 非 General 主题（topic_id=50）无 reply_to 仍严格拦截，不串入其他主题
    client_other_topic = _FlexibleReplyClient(
        me_obj=SimpleNamespace(id=1001, username="hallopey"),
        poll_batches=[[top_level_recruit]],
        sent_id=300,
        topic_id=50,
    )
    monkeypatch.setattr(
        me_module.telethon_manager,
        "get_client",
        lambda _s: asyncio.sleep(0, result=client_other_topic),
    )
    res_other_topic = await me.send_and_wait_reply(
        acc,
        forum_group,
        ".古修秘匣 20000",
        bot_identifier="@game_bot",
        timeout_seconds=0.15,
        poll_interval_seconds=0.05,
        reply_match_mode=open_box_cfg["reply_match_mode"],
        success_keywords=open_box_cfg["success_keywords"],
        failure_keywords=open_box_cfg["failure_keywords"],
    )
    assert res_other_topic.success is False and res_other_topic.status == "timeout"

    # 3. sent_msg_id 缺失回退 pre_send_min_id=150：
    #    - 回复发送后新消息(reply_to_msg_id=151 > 150)且提及本方 -> 放行并匹配成功
    #    - 回复发送前旧消息(reply_to_msg_id=140 <= 150)或仅提及他人 -> 仍严格拦截
    normal_group = Group(id=22, chat_id=-100999, invite_link=None)
    pre_msg = SimpleNamespace(id=150)
    reply_old_msg = SimpleNamespace(
        id=155,
        out=False,
        sender_id=9999,
        raw_text=REAL_GUXIU_RECRUIT_TEXT,
        reply_to=SimpleNamespace(reply_to_msg_id=140),
        entities=[types.MessageEntityTextUrl(offset=off, length=ln, url="tg://user?id=1001")],
    )
    other_text = REAL_GUXIU_RECRUIT_TEXT.replace("@hallopey", "@other_player")
    other_off, other_ln = _utf16_span(other_text, "@other_player")
    reply_new_other_msg = SimpleNamespace(
        id=156,
        out=False,
        sender_id=9999,
        raw_text=other_text,
        reply_to=SimpleNamespace(reply_to_msg_id=152),
        entities=[types.MessageEntityTextUrl(offset=other_off, length=other_ln, url="tg://user?id=2002")],
    )
    reply_new_self_msg = SimpleNamespace(
        id=157,
        out=False,
        sender_id=9999,
        raw_text=REAL_GUXIU_RECRUIT_TEXT,
        reply_to=SimpleNamespace(reply_to_msg_id=151),
        entities=[types.MessageEntityTextUrl(offset=off, length=ln, url="tg://user?id=1001")],
    )

    client_fb_blocked = _FlexibleReplyClient(
        me_obj=SimpleNamespace(id=1001, username="hallopey"),
        poll_batches=[[reply_old_msg, reply_new_other_msg]],
        sent_id=None,
        pre_msgs=[pre_msg],
    )
    monkeypatch.setattr(
        me_module.telethon_manager,
        "get_client",
        lambda _s: asyncio.sleep(0, result=client_fb_blocked),
    )
    res_fb_blocked = await me.send_and_wait_reply(
        acc,
        normal_group,
        ".古修秘匣 20000",
        bot_identifier="@game_bot",
        timeout_seconds=0.15,
        poll_interval_seconds=0.05,
        reply_match_mode=open_box_cfg["reply_match_mode"],
        success_keywords=open_box_cfg["success_keywords"],
        failure_keywords=open_box_cfg["failure_keywords"],
    )
    assert res_fb_blocked.success is False and res_fb_blocked.status == "timeout"

    client_fb_ok = _FlexibleReplyClient(
        me_obj=SimpleNamespace(id=1001, username="hallopey"),
        poll_batches=[[reply_old_msg, reply_new_other_msg, reply_new_self_msg]],
        sent_id=None,
        pre_msgs=[pre_msg],
    )
    monkeypatch.setattr(
        me_module.telethon_manager,
        "get_client",
        lambda _s: asyncio.sleep(0, result=client_fb_ok),
    )
    res_fb_ok = await me.send_and_wait_reply(
        acc,
        normal_group,
        ".古修秘匣 20000",
        bot_identifier="@game_bot",
        timeout_seconds=0.4,
        poll_interval_seconds=0.05,
        reply_match_mode=open_box_cfg["reply_match_mode"],
        success_keywords=open_box_cfg["success_keywords"],
        failure_keywords=open_box_cfg["failure_keywords"],
    )
    assert res_fb_ok.success is True and res_fb_ok.bot_reply_msg_id == 157


@pytest.mark.asyncio
async def test_r1_unknown_target_reply_isolation_in_any_broadcast_and_hv(monkeypatch):
    """R1：sent_msg_id=None 回退 pre_send_min_id=150 时，回复他人(152)在 any/广播词/共享反挂机均严格隔离，仅可靠本方证据可回退。"""
    me = MessageEngine()
    acc = Account(id=1, name="大号", account_type=AccountType.USER, session_data="enc", is_active=True)
    normal_group = Group(id=30, chat_id=-100999, invite_link=None)
    pre_msg = SimpleNamespace(id=150)

    other_success_msg = SimpleNamespace(
        id=160,
        out=False,
        sender_id=9999,
        raw_text="开启成功，房间号：OTHER_999",
        reply_to=SimpleNamespace(reply_to_msg_id=152),
    )
    other_fail_msg = SimpleNamespace(
        id=161,
        out=False,
        sender_id=9999,
        raw_text="操作失败：冷却中",
        reply_to=SimpleNamespace(reply_to_msg_id=152),
    )
    other_bcast_kw_msg = SimpleNamespace(
        id=162,
        out=False,
        sender_id=9999,
        raw_text="禁制轰开！秘匣已开！",
        reply_to=SimpleNamespace(reply_to_msg_id=152),
    )
    other_hv_msg = SimpleNamespace(
        id=163,
        out=False,
        sender_id=9999,
        raw_text="触发风控，请输入验证码完成自证",
        reply_to=SimpleNamespace(reply_to_msg_id=152),
    )

    # _is_reply_to_other_message 自身对未知目标回复必须严格返回 True
    assert MessageEngine._is_reply_to_other_message(other_success_msg, None, None) is True

    async def _run_fallback(batch_msgs, **kwargs) -> InteractiveResult:
        client = _FlexibleReplyClient(
            me_obj=SimpleNamespace(id=1001, username="hallopey", first_name="甲"),
            poll_batches=[batch_msgs],
            sent_id=None,
            pre_msgs=[pre_msg],
        )
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda _s: asyncio.sleep(0, result=client),
        )
        return await me.send_and_wait_reply(
            acc,
            normal_group,
            ".开房",
            bot_identifier="@game_bot",
            timeout_seconds=0.15,
            poll_interval_seconds=0.05,
            **kwargs,
        )

    # 1. any 模式无 ownership：他人成功消息不得误认成功
    res_any_succ = await _run_fallback(
        [other_success_msg],
        reply_match_mode="any",
        success_keywords=["开启成功"],
    )
    assert res_any_succ.success is False and res_any_succ.status == "timeout"

    # 2. any 模式无 ownership：他人失败消息不得误判本方失败
    res_any_fail = await _run_fallback(
        [other_fail_msg],
        reply_match_mode="any",
        success_keywords=["开启成功"],
        failure_keywords=["冷却", "失败"],
    )
    assert res_any_fail.success is False and res_any_fail.status == "timeout"

    # 3. direct_or_mention + allow_broadcast_keywords：回复他人的消息不得凭广播词放行
    res_bcast = await _run_fallback(
        [other_bcast_kw_msg],
        reply_match_mode="direct_or_mention",
        allow_broadcast_keywords=["禁制轰开", "秘匣已开"],
        success_keywords=["禁制轰开"],
    )
    assert res_bcast.success is False and res_bcast.status == "timeout"

    # 4. 共享反挂机（ownership_match=None）：回复他人的验证码不得误触发本方 human_verify
    res_hv = await _run_fallback(
        [other_hv_msg],
        reply_match_mode="direct_or_mention",
        success_keywords=["开启成功"],
        human_verify_keywords=["自证", "验证码"],
    )
    assert res_hv.success is False and res_hv.status == "timeout"

    # 5. 正例保留：any 与 direct_or_mention 下，明确提及本方或命中本方 ownership_match 的新回复正常回退成功
    off, ln = _utf16_span(REAL_GUXIU_RECRUIT_TEXT, "@hallopey")
    self_mentioned_reply = SimpleNamespace(
        id=164,
        out=False,
        sender_id=9999,
        raw_text=REAL_GUXIU_RECRUIT_TEXT,
        reply_to=SimpleNamespace(reply_to_msg_id=151),
        entities=[types.MessageEntityTextUrl(offset=off, length=ln, url="tg://user?id=1001")],
    )
    res_any_self_ok = await _run_fallback(
        [other_success_msg, self_mentioned_reply],
        reply_match_mode="any",
        success_keywords=["古修秘匣"],
    )
    assert res_any_self_ok.success is True and res_any_self_ok.bot_reply_msg_id == 164

    owned_reply = SimpleNamespace(
        id=165,
        out=False,
        sender_id=9999,
        raw_text="【青舟号】开启成功",
        reply_to=SimpleNamespace(reply_to_msg_id=151),
    )
    res_owned_ok = await _run_fallback(
        [other_success_msg, owned_reply],
        reply_match_mode="direct_or_mention",
        ownership_match="青舟号",
        success_keywords=["开启成功"],
    )
    assert res_owned_ok.success is True and res_owned_ok.bot_reply_msg_id == 165


@pytest.mark.asyncio
async def test_r2_r3_uid_span_priority_placeholder_exclusion_mixed_mentions_and_cross_activity(
    monkeypatch,
):
    """R2 & R3：UID 跨度优先防别名覆盖、排除 .请离 @道友 占位符、保留混合/独立本方提及及跨活动负例。"""
    me = MessageEngine()
    open_box_cfg = _load_guxiu_open_box_wait_reply()
    normal_group = Group(id=31, chat_id=-100999, invite_link=None)

    # 1. R2 冲突反例：他人 tg://user?id=2002 的文本恰好与本方用户名/别名同名 -> 按 UID 采信返回 (False, True)
    conflict_text = REAL_GUXIU_RECRUIT_TEXT.replace("@hallopey", "@other_player")
    c_off1, c_ln1 = _utf16_span(conflict_text, "@other_player")
    second_idx = conflict_text.rindex("@other_player")
    c_off2 = len(conflict_text[:second_idx].encode("utf-16-le")) // 2
    conflict_msg = SimpleNamespace(
        id=701,
        out=False,
        sender_id=9999,
        raw_text=conflict_text,
        reply_to=None,
        entities=[
            # 刻意将无 UID Mention 放在前面，校验第一遍 UID 锁定仍占绝对优先
            types.MessageEntityMention(offset=c_off1, length=c_ln1),
            types.MessageEntityTextUrl(offset=c_off1, length=c_ln1, url="tg://user?id=2002"),
            types.MessageEntityTextUrl(offset=c_off2, length=c_ln1, url="tg://user?id=2002"),
        ],
    )
    assert MessageEngine._classify_sender_mention(
        conflict_msg,
        conflict_text,
        self_user_id=1001,
        self_username="other_player",
        account_name="other_player",
    ) == (False, True)

    # 2. R2 占位符反例：本方昵称为“道友”，他人召集文案中的 `.请离 @道友` 不得认领他人召集
    assert MessageEngine._classify_sender_mention(
        conflict_msg,
        conflict_text,
        self_user_id=1001,
        self_username="my_real_user",
        self_first_name="道友",
        account_name="道友",
    ) == (False, True)

    # 3. R2 正例：本方昵称为“道友”且本方发起召集（含独立真实 @道友 与 `.请离 @道友`）-> 正常认领 (True, False)
    self_daoyou_text = REAL_GUXIU_RECRUIT_TEXT.replace("@hallopey", "@道友")
    self_daoyou_msg = SimpleNamespace(
        id=702,
        out=False,
        sender_id=9999,
        raw_text=self_daoyou_text,
        reply_to=None,
        entities=[],
    )
    assert MessageEngine._classify_sender_mention(
        self_daoyou_msg,
        self_daoyou_text,
        self_user_id=1001,
        self_username="my_real_user",
        self_first_name="道友",
        account_name="道友",
    ) == (True, False)

    # 4. R2 边界正例：上一行命令后换行紧接真实 @道友，不得误判为命令占位符
    newline_after_cmd_text = "60 秒内发 .共探秘匣\n@道友 加入古修秘匣成功"
    newline_msg = SimpleNamespace(id=703, raw_text=newline_after_cmd_text, entities=[])
    assert MessageEngine._classify_sender_mention(
        newline_msg,
        newline_after_cmd_text,
        self_user_id=1001,
        self_first_name="道友",
    ) == (True, False)

    # 5. R2 混合提及正例：他人 tg://user?id=2002（同名碰撞）+ 另一独立位置真实提及本方 -> 保留独立真实提及返回 (True, False)
    mixed_text = (
        "🗝️ 【古修秘匣·召集】@other_player（今日 0/6）发起秘匣，"
        "集结中发起人可 .请离 @道友；当前入局（2/4）：@other_player、@hallopey（今日 0/6）"
    )
    m_off1, m_ln1 = _utf16_span(mixed_text, "@other_player")
    m_off2 = len(mixed_text[: mixed_text.rindex("@other_player")].encode("utf-16-le")) // 2
    mixed_msg = SimpleNamespace(
        id=704,
        out=False,
        sender_id=9999,
        raw_text=mixed_text,
        reply_to=None,
        entities=[
            types.MessageEntityTextUrl(offset=m_off1, length=m_ln1, url="tg://user?id=2002"),
            types.MessageEntityTextUrl(offset=m_off2, length=m_ln1, url="tg://user?id=2002"),
        ],
    )
    assert MessageEngine._classify_sender_mention(
        mixed_msg,
        mixed_text,
        self_user_id=1001,
        self_username="hallopey",
        account_name="other_player",
    ) == (True, False)

    # 6. R2 端到端验证：冲突/占位符反例均超时忽略，混合提及正常成功
    async def _run_open_box(acc_obj, me_obj, msg_obj, timeout_seconds=0.15):
        client = _FlexibleReplyClient(me_obj=me_obj, poll_batches=[[msg_obj]])
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda _s: asyncio.sleep(0, result=client),
        )
        return await me.send_and_wait_reply(
            acc_obj,
            normal_group,
            ".古修秘匣 20000",
            bot_identifier="@game_bot",
            timeout_seconds=timeout_seconds,
            poll_interval_seconds=0.05,
            reply_match_mode=open_box_cfg["reply_match_mode"],
            success_keywords=open_box_cfg["success_keywords"],
            failure_keywords=open_box_cfg["failure_keywords"],
        )

    res_uid_conflict = await _run_open_box(
        Account(id=1, name="other_player", account_type=AccountType.USER, session_data="enc", is_active=True),
        SimpleNamespace(id=1001, username="other_player", first_name="道友"),
        conflict_msg,
    )
    assert res_uid_conflict.success is False and res_uid_conflict.status == "timeout"

    res_mixed_ok = await _run_open_box(
        Account(id=1, name="other_player", account_type=AccountType.USER, session_data="enc", is_active=True),
        SimpleNamespace(id=1001, username="hallopey", first_name="道友"),
        mixed_msg,
        timeout_seconds=0.4,
    )
    assert res_mixed_ok.success is True and res_mixed_ok.bot_reply_msg_id == 704

    # 7. R3 跨活动负例：同 Bot 的「越京夜行召集成功」不得通过古修秘匣 open_box
    cross_activity_msg = SimpleNamespace(
        id=705,
        out=False,
        sender_id=9999,
        raw_text="@hallopey 越京夜行召集成功",
        reply_to=SimpleNamespace(reply_to_msg_id=500),
    )
    res_cross = await _run_open_box(
        Account(id=1, name="大号", account_type=AccountType.USER, session_data="enc", is_active=True),
        SimpleNamespace(id=1001, username="hallopey", first_name="甲"),
        cross_activity_msg,
    )
    assert res_cross.success is False and res_cross.status == "timeout"

