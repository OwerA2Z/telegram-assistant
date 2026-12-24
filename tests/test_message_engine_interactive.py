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
            if callable(self.forum_updates):
                return self.forum_updates(req)
            return self.forum_updates
        return types.UpdateShortSentMessage(
            id=self.sent_id or 500, pts=1, pts_count=1, date=datetime.now(timezone.utc)
        )

    async def get_messages(self, entity, ids=None, limit=25, min_id=0):
        if ids is not None:
            if isinstance(ids, int) and self.topic_id is not None:
                return SimpleNamespace(
                    id=self.topic_id,
                    reply_to=SimpleNamespace(
                        forum_topic=True,
                        reply_to_top_id=self.topic_id,
                        reply_to_msg_id=self.topic_id,
                    ),
                )
            if isinstance(ids, (list, tuple, set)):
                if not self.poll_batches:
                    return []
                idx = min(self.poll_idx, len(self.poll_batches) - 1)
                target_set = set(ids)
                return [m for m in self.poll_batches[idx] if getattr(m, "id", None) in target_set]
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
        forum_updates=lambda req: SimpleNamespace(
            updates=[other_ch_upd, types.UpdateMessageID(id=200, random_id=req.random_id)]
        ),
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


# =============================================================================
# 高风险 V1 加固验收矩阵：AC01 ~ AC11
# =============================================================================


class _StreamPaginationClient:
    """支持升序分页、Topic(reply_to) 流隔离、按 ID 刷新、自定义实体解析与时钟推进的可控客户端。"""

    def __init__(
        self,
        *,
        me_obj: Any = None,
        entity_map: dict[str, Any] | None = None,
        topic_id: int | None = None,
        sent_id: int | None = 200,
        pre_msgs: list[Any] | None = None,
        topic_messages: list[Any] | None = None,
        global_messages: list[Any] | None = None,
        messages_by_id: dict[int, Any] | None = None,
        forum_updates: Any = None,
        on_get_messages=None,
        on_get_entity=None,
    ):
        self.me_obj = me_obj or SimpleNamespace(id=1001, username="hallopey", first_name="甲")
        self.entity_map = dict(entity_map or {})
        self.topic_id = topic_id
        self.sent_id = sent_id
        self.pre_msgs = list(pre_msgs or [])
        self.topic_messages = list(topic_messages or [])
        self.global_messages = list(global_messages or [])
        self.messages_by_id = dict(messages_by_id or {})
        self.forum_updates = forum_updates
        self.on_get_messages = on_get_messages
        self.on_get_entity = on_get_entity
        self.connected = True
        self.sent = False
        self.sent_count = 0
        self.get_entity_calls: list[Any] = []
        self.get_messages_calls: list[dict[str, Any]] = []

    def is_connected(self):
        return self.connected

    async def disconnect(self):
        self.connected = False

    async def get_me(self):
        return self.me_obj

    async def get_entity(self, target):
        self.get_entity_calls.append(target)
        if self.on_get_entity is not None:
            res = self.on_get_entity(target)
            if asyncio.iscoroutine(res):
                return await res
            return res
        key = str(target)
        if key in self.entity_map:
            val = self.entity_map[key]
            if isinstance(val, Exception):
                raise val
            return val
        if key.lstrip("@").lower() in self.entity_map:
            val = self.entity_map[key.lstrip("@").lower()]
            if isinstance(val, Exception):
                raise val
            return val
        if key == "@game_bot":
            return types.User(id=9999, bot=True, username="game_bot")
        return SimpleNamespace(id=-100999)

    async def send_message(self, entity, content):
        self.sent = True
        self.sent_count += 1
        return SimpleNamespace(id=self.sent_id)

    async def __call__(self, req):
        self.sent = True
        self.sent_count += 1
        if self.forum_updates is not None:
            if callable(self.forum_updates):
                return self.forum_updates(req)
            return self.forum_updates
        return types.UpdateShortSentMessage(
            id=self.sent_id or 200, pts=1, pts_count=1, date=datetime.now(timezone.utc)
        )

    async def get_messages(
        self, entity, ids=None, limit=30, min_id=0, reverse=False, reply_to=None
    ):
        self.get_messages_calls.append(
            {
                "ids": ids,
                "limit": limit,
                "min_id": min_id,
                "reverse": reverse,
                "reply_to": reply_to,
            }
        )
        if ids is not None:
            if isinstance(ids, int) and self.topic_id is not None:
                return SimpleNamespace(
                    id=self.topic_id,
                    reply_to=SimpleNamespace(
                        forum_topic=True,
                        reply_to_top_id=self.topic_id,
                        reply_to_msg_id=self.topic_id,
                    ),
                )
            if isinstance(ids, (list, tuple, set)):
                if self.on_get_messages is not None:
                    self.on_get_messages(self, ids=ids, min_id=min_id, reply_to=reply_to)
                return [self.messages_by_id[i] for i in ids if i in self.messages_by_id]
        if not self.sent and min_id == 0 and limit == 1 and reply_to is None:
            return self.pre_msgs
        if self.on_get_messages is not None:
            self.on_get_messages(self, ids=None, min_id=min_id, reply_to=reply_to)
        pool = self.topic_messages if reply_to is not None else self.global_messages
        rows = [m for m in pool if getattr(m, "id", 0) > (min_id or 0)]
        rows.sort(key=lambda m: m.id, reverse=not reverse)
        return rows[:limit]


@pytest.mark.asyncio
async def test_ac01_ascending_pagination_page1_and_page2_under_burst(monkeypatch):
    """AC01：活跃群单轮涌入 >35 条消息（跨两页 page_limit=30），Bot 直回落在第 1 页前段与第 2 页均在单轮命中。"""
    acc = Account(id=1, name="大号", account_type=AccountType.USER, session_data="enc", is_active=True)
    group = Group(id=101, chat_id=-100999, invite_link=None)
    bot_user = types.User(id=9999, bot=True, username="game_bot")

    def _build_burst(bot_pos: int) -> list[Any]:
        msgs = []
        for idx in range(1, 41):
            mid = 200 + idx
            if idx == bot_pos:
                msgs.append(
                    SimpleNamespace(
                        id=mid,
                        out=False,
                        from_id=types.PeerUser(user_id=9999),
                        sender=bot_user,
                        raw_text=REAL_GUXIU_RECRUIT_TEXT,
                        reply_to=SimpleNamespace(reply_to_msg_id=200),
                    )
                )
            else:
                msgs.append(
                    SimpleNamespace(
                        id=mid,
                        out=False,
                        from_id=types.PeerUser(user_id=5000 + idx),
                        raw_text=f"活跃群聊天噪声 {idx}",
                        reply_to=None,
                    )
                )
        return msgs

    # (a) 第 1 页第 2 条（旧 25 条倒序滑窗会被冲出遗漏）
    me = MessageEngine()
    client_p1 = _StreamPaginationClient(sent_id=200, global_messages=_build_burst(2))
    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=client_p1))
    res_p1 = await me.send_and_wait_reply(
        acc,
        group,
        ".古修秘匣 20000",
        bot_identifier="@game_bot",
        timeout_seconds=0.5,
        poll_interval_seconds=0.05,
        reply_match_mode="direct_or_mention",
        success_keywords=["古修秘匣", "共探秘匣"],
    )
    assert res_p1.success is True and res_p1.status == "success"
    assert res_p1.bot_reply_msg_id == 202

    # (b) 第 2 页第 33 条（单轮升序分页第 2 页命中）
    me2 = MessageEngine()
    client_p2 = _StreamPaginationClient(sent_id=200, global_messages=_build_burst(33))
    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=client_p2))
    res_p2 = await me2.send_and_wait_reply(
        acc,
        group,
        ".古修秘匣 20000",
        bot_identifier="@game_bot",
        timeout_seconds=0.5,
        poll_interval_seconds=0.05,
        reply_match_mode="direct_or_mention",
        success_keywords=["古修秘匣", "共探秘匣"],
    )
    assert res_p2.success is True and res_p2.status == "success"
    assert res_p2.bot_reply_msg_id == 233
    # 确认发出了跨两页升序拉取（min_id=200 与 min_id=230）
    poll_min_ids = [c["min_id"] for c in client_p2.get_messages_calls if c["reverse"] is True]
    assert 200 in poll_min_ids and 230 in poll_min_ids


@pytest.mark.asyncio
async def test_ac02_non_general_topic_continuous_noise_dual_cursors_and_direct_reply_priority(
    monkeypatch,
):
    """AC02：非 General 论坛主题持续噪声下按未命中触发全群兜底、直回优先于 top_id 且双游标独立推进。"""
    acc = Account(id=1, name="大号", account_type=AccountType.USER, session_data="enc", is_active=True)
    forum_group = Group(id=102, chat_id=-100999, invite_link="https://t.me/c/999/50")
    bot_user = types.User(id=9999, bot=True, username="game_bot")
    direct_out_of_topic = SimpleNamespace(
        id=205,
        out=False,
        from_id=types.PeerUser(user_id=9999),
        sender=bot_user,
        raw_text=REAL_GUXIU_RECRUIT_TEXT,
        # 刻意将 reply_to_top_id 设为异常值 99，校验直回优先于 top_id
        reply_to=SimpleNamespace(reply_to_top_id=99, reply_to_msg_id=200),
    )

    topic_round = {"n": 0}

    def _inject_continuous_noise(client: _StreamPaginationClient, *, ids, min_id, reply_to):
        if ids is None and reply_to == 50:
            topic_round["n"] += 1
            base = 210 + topic_round["n"] * 10
            # 每轮主题流始终持续返回无关噪声（永不为空）
            client.topic_messages.append(
                SimpleNamespace(
                    id=base,
                    out=False,
                    from_id=types.PeerUser(user_id=6001),
                    raw_text=f"主题内持续噪声 round={topic_round['n']}",
                    reply_to=SimpleNamespace(reply_to_top_id=50, reply_to_msg_id=50),
                )
            )
            client.global_messages.append(client.topic_messages[-1])

    now = {"t": 100.0}

    def _clock() -> float:
        return now["t"]

    client = _StreamPaginationClient(
        topic_id=50,
        sent_id=200,
        global_messages=[direct_out_of_topic],
        on_get_messages=_inject_continuous_noise,
    )
    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=client))

    me = MessageEngine()
    res = await me.send_and_wait_reply(
        acc,
        forum_group,
        ".古修秘匣 20000",
        bot_identifier="@game_bot",
        timeout_seconds=10.0,
        poll_interval_seconds=0.05,
        clock=_clock,
        reply_match_mode="direct_or_mention",
        success_keywords=["古修秘匣", "共探秘匣"],
    )
    assert res.success is True and res.status == "success"
    assert res.bot_reply_msg_id == 205
    # 断言第 1 轮仅扫 topic(reply_to=50)，第 2 轮因未命中计数触发全群补扫(reply_to=None)且双游标互不覆盖
    topic_calls = [c for c in client.get_messages_calls if c["reply_to"] == 50]
    global_calls = [c for c in client.get_messages_calls if c["reply_to"] is None and c["reverse"] is True]
    assert len(topic_calls) == 2
    assert topic_calls[0]["min_id"] == 200 and topic_calls[1]["min_id"] == 220
    assert len(global_calls) == 1
    assert global_calls[0]["min_id"] == 200  # 未被 topic_scan_cursor=220/230 覆盖！


@pytest.mark.asyncio
async def test_ac03_absolute_deadline_rejects_late_business_but_catches_p1(monkeypatch):
    """AC03：普通轮询/全群兜底/占位编辑晚到越过 absolute_deadline 一律拒收业务成功，但仍检出本方 P1 反挂机。"""
    acc = Account(id=1, name="大号", account_type=AccountType.USER, session_data="enc", is_active=True)
    normal_group = Group(id=103, chat_id=-100999, invite_link=None)
    forum_group = Group(id=104, chat_id=-100999, invite_link="https://t.me/c/999/50")
    bot_user = types.User(id=9999, bot=True, username="game_bot")

    # (a1) 普通轮询晚到越窗 -> timeout
    clock_a1 = {"t": 100.0}

    def _advance_past_deadline_a1(_c, *, ids, min_id, reply_to):
        clock_a1["t"] = 106.0

    late_ok = SimpleNamespace(
        id=205,
        out=False,
        from_id=types.PeerUser(user_id=9999),
        sender=bot_user,
        raw_text=REAL_GUXIU_RECRUIT_TEXT,
        reply_to=SimpleNamespace(reply_to_msg_id=200),
    )
    c_a1 = _StreamPaginationClient(sent_id=200, global_messages=[late_ok], on_get_messages=_advance_past_deadline_a1)
    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=c_a1))
    res_a1 = await MessageEngine().send_and_wait_reply(
        acc,
        normal_group,
        ".古修秘匣 20000",
        bot_identifier="@game_bot",
        timeout_seconds=10.0,
        poll_interval_seconds=0.05,
        absolute_deadline=105.0,
        clock=lambda: clock_a1["t"],
        success_keywords=["古修秘匣"],
        human_verify_keywords=["自证", "验证码"],
    )
    assert res_a1.success is False and res_a1.status == "timeout"

    # (a2) 全群兜底晚到越窗 -> timeout
    clock_a2 = {"t": 100.0}

    def _advance_on_global_a2(_c, *, ids, min_id, reply_to):
        if ids is None and reply_to is None:
            clock_a2["t"] = 106.0

    c_a2 = _StreamPaginationClient(
        topic_id=50,
        sent_id=200,
        topic_messages=[],
        global_messages=[late_ok],
        on_get_messages=_advance_on_global_a2,
    )
    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=c_a2))
    res_a2 = await MessageEngine().send_and_wait_reply(
        acc,
        forum_group,
        ".古修秘匣 20000",
        bot_identifier="@game_bot",
        timeout_seconds=10.0,
        poll_interval_seconds=0.05,
        absolute_deadline=105.0,
        clock=lambda: clock_a2["t"],
        success_keywords=["古修秘匣"],
        human_verify_keywords=["自证", "验证码"],
    )
    assert res_a2.success is False and res_a2.status == "timeout"

    # (a3) 占位编辑晚到越窗 -> timeout
    clock_a3 = {"t": 100.0}
    ph_msg = SimpleNamespace(
        id=205,
        out=False,
        from_id=types.PeerUser(user_id=9999),
        sender=bot_user,
        raw_text="推演中...",
        reply_to=SimpleNamespace(reply_to_msg_id=200),
    )

    def _edit_and_expire_a3(c: _StreamPaginationClient, *, ids, min_id, reply_to):
        if ids is not None:
            c.messages_by_id[205] = late_ok
            clock_a3["t"] = 106.0

    c_a3 = _StreamPaginationClient(
        sent_id=200,
        global_messages=[ph_msg],
        messages_by_id={205: ph_msg},
        on_get_messages=_edit_and_expire_a3,
    )
    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=c_a3))
    res_a3 = await MessageEngine().send_and_wait_reply(
        acc,
        normal_group,
        ".古修秘匣 20000",
        bot_identifier="@game_bot",
        timeout_seconds=10.0,
        poll_interval_seconds=0.05,
        absolute_deadline=105.0,
        clock=lambda: clock_a3["t"],
        success_keywords=["古修秘匣"],
        human_verify_keywords=["自证", "验证码"],
    )
    assert res_a3.success is False and res_a3.status == "timeout"

    # (b) 越过 absolute_deadline 时出现本方 P1 反挂机 -> 仍检出 human_verify
    clock_b = {"t": 100.0}

    def _advance_past_deadline_b(_c, *, ids, min_id, reply_to):
        clock_b["t"] = 106.0

    late_hv = SimpleNamespace(
        id=206,
        out=False,
        from_id=types.PeerUser(user_id=9999),
        sender=bot_user,
        raw_text="触发风控，请发送 .自证 8899",
        reply_to=SimpleNamespace(reply_to_msg_id=200),
    )
    c_b = _StreamPaginationClient(sent_id=200, global_messages=[late_hv], on_get_messages=_advance_past_deadline_b)
    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=c_b))
    res_b = await MessageEngine().send_and_wait_reply(
        acc,
        normal_group,
        ".古修秘匣 20000",
        bot_identifier="@game_bot",
        timeout_seconds=10.0,
        poll_interval_seconds=0.05,
        absolute_deadline=105.0,
        clock=lambda: clock_b["t"],
        success_keywords=["古修秘匣"],
        human_verify_keywords=["自证", "验证码"],
    )
    assert res_b.success is False and res_b.status == "human_verify"
    assert res_b.human_verify_account_id == 1


@pytest.mark.asyncio
async def test_ac04_typed_peer_isolation_and_self_peer_type(monkeypatch):
    """AC04：强类型 Peer 严格隔离 User/Channel/Chat 同号异类，且 self_user_id 不误跳过同号频道消息。"""
    acc = Account(id=1, name="大号", account_type=AccountType.USER, session_data="enc", is_active=True)
    group = Group(id=105, chat_id=-100999, invite_link=None)

    # (a) 目标 Bot 解析为 PeerUser(123456789)，同号 Channel(-1000123456789) 与 Chat(-123456789) 均严格拒收
    impostor_channel_msg = SimpleNamespace(
        id=201,
        out=False,
        from_id=types.PeerChannel(channel_id=123456789),
        sender_id=-1000123456789,
        raw_text=REAL_GUXIU_RECRUIT_TEXT,
        reply_to=SimpleNamespace(reply_to_msg_id=200),
    )
    impostor_chat_msg = SimpleNamespace(
        id=202,
        out=False,
        from_id=types.PeerChat(chat_id=123456789),
        sender_id=-123456789,
        raw_text=REAL_GUXIU_RECRUIT_TEXT,
        reply_to=SimpleNamespace(reply_to_msg_id=200),
    )
    client_a = _StreamPaginationClient(
        sent_id=200,
        entity_map={"@real_bot": types.User(id=123456789, bot=True, username="real_bot")},
        global_messages=[impostor_channel_msg, impostor_chat_msg],
    )
    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=client_a))
    res_a = await MessageEngine().send_and_wait_reply(
        acc,
        group,
        ".古修秘匣 20000",
        bot_identifier="@real_bot",
        timeout_seconds=0.15,
        poll_interval_seconds=0.05,
        success_keywords=["古修秘匣"],
    )
    assert res_a.success is False and res_a.status == "timeout"

    # (b) 目标配置为 Channel(-1001234567890)，收到 PeerUser(1234567890) 拒收，收到 PeerChannel(1234567890) 放行
    impostor_user_msg = SimpleNamespace(
        id=203,
        out=False,
        from_id=types.PeerUser(user_id=1234567890),
        sender_id=1234567890,
        raw_text=REAL_GUXIU_RECRUIT_TEXT,
        reply_to=SimpleNamespace(reply_to_msg_id=200),
    )
    client_b_rej = _StreamPaginationClient(sent_id=200, global_messages=[impostor_user_msg])
    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=client_b_rej))
    res_b_rej = await MessageEngine().send_and_wait_reply(
        acc,
        group,
        ".古修秘匣 20000",
        bot_identifier="-1001234567890",
        timeout_seconds=0.15,
        poll_interval_seconds=0.05,
        success_keywords=["古修秘匣"],
    )
    assert res_b_rej.success is False and res_b_rej.status == "timeout"

    real_channel_msg = SimpleNamespace(
        id=204,
        out=False,
        from_id=types.PeerChannel(channel_id=1234567890),
        sender_id=-1001234567890,
        raw_text=REAL_GUXIU_RECRUIT_TEXT,
        reply_to=SimpleNamespace(reply_to_msg_id=200),
    )
    client_b_ok = _StreamPaginationClient(sent_id=200, global_messages=[impostor_user_msg, real_channel_msg])
    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=client_b_ok))
    res_b_ok = await MessageEngine().send_and_wait_reply(
        acc,
        group,
        ".古修秘匣 20000",
        bot_identifier="-1001234567890",
        timeout_seconds=0.3,
        poll_interval_seconds=0.05,
        success_keywords=["古修秘匣"],
    )
    assert res_b_ok.success is True and res_b_ok.bot_reply_msg_id == 204

    # (c) self_user_id=1001 时收到 PeerChannel(1001) 的目标 Bot 频道消息，不误判自身跳过
    channel_same_raw_id = SimpleNamespace(
        id=205,
        out=False,
        from_id=types.PeerChannel(channel_id=1001),
        sender_id=-1000000001001,
        raw_text=REAL_GUXIU_RECRUIT_TEXT,
        reply_to=SimpleNamespace(reply_to_msg_id=200),
    )
    client_c = _StreamPaginationClient(
        me_obj=SimpleNamespace(id=1001, username="hallopey"),
        sent_id=200,
        global_messages=[channel_same_raw_id],
    )
    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=client_c))
    res_c = await MessageEngine().send_and_wait_reply(
        acc,
        group,
        ".古修秘匣 20000",
        bot_identifier="-1000000001001",
        timeout_seconds=0.3,
        poll_interval_seconds=0.05,
        success_keywords=["古修秘匣"],
    )
    assert res_c.success is True and res_c.bot_reply_msg_id == 205


@pytest.mark.asyncio
async def test_ac05_strict_username_no_display_name_invalid_fail_closed_min_sender_and_linear_wildcard(
    monkeypatch,
):
    """AC05：禁显示名/频道标题、非法配置 Fail-Closed、min=True 去重补拉、通配符三重门禁与无回溯线性边界。"""
    import time as _time
    from loguru import logger as loguru_logger

    acc = Account(id=1, name="大号", account_type=AccountType.USER, session_data="enc", is_active=True)
    group = Group(id=106, chat_id=-100999, invite_link=None)

    # (a) 裸用户名解析失败时，同名 first_name / 频道 title 严格拒收
    fake_first_name = SimpleNamespace(
        id=201,
        out=False,
        from_id=types.PeerUser(user_id=7001),
        sender=SimpleNamespace(id=7001, bot=True, username="other_bot", first_name="han_tianzun_bot"),
        raw_text=REAL_GUXIU_RECRUIT_TEXT,
        reply_to=SimpleNamespace(reply_to_msg_id=200),
    )
    fake_channel_title = SimpleNamespace(
        id=202,
        out=False,
        from_id=types.PeerChannel(channel_id=7002),
        sender=SimpleNamespace(id=7002, broadcast=True, username=None, title="han_tianzun_bot"),
        raw_text=REAL_GUXIU_RECRUIT_TEXT,
        reply_to=SimpleNamespace(reply_to_msg_id=200),
    )
    c_a = _StreamPaginationClient(
        sent_id=200,
        entity_map={"@han_tianzun_bot": ValueError("cannot resolve")},
        global_messages=[fake_first_name, fake_channel_title],
    )
    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=c_a))
    res_a = await MessageEngine().send_and_wait_reply(
        acc,
        group,
        ".古修秘匣 20000",
        bot_identifier="han_tianzun_bot",
        timeout_seconds=0.15,
        poll_interval_seconds=0.05,
        success_keywords=["古修秘匣"],
    )
    assert res_a.success is False and res_a.status == "timeout"

    # (b) 全非法配置（中文显示名、裸 *、a*）Fail-Closed，不调 get_entity 且日志标出 invalid_bot_tokens
    for bad_cfg in ("韩天尊", "*", "a*"):
        captured_logs: list[str] = []
        sink_id = loguru_logger.add(lambda m: captured_logs.append(str(m)), level="WARNING")
        try:
            c_b = _StreamPaginationClient(
                sent_id=200,
                global_messages=[
                    SimpleNamespace(
                        id=203,
                        out=False,
                        from_id=types.PeerUser(user_id=9999),
                        sender=types.User(id=9999, bot=True, username="game_bot", first_name="韩天尊"),
                        raw_text=REAL_GUXIU_RECRUIT_TEXT,
                        reply_to=SimpleNamespace(reply_to_msg_id=200),
                    )
                ],
            )
            monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=c_b))
            res_b = await MessageEngine().send_and_wait_reply(
                acc,
                group,
                ".古修秘匣 20000",
                bot_identifier=bad_cfg,
                timeout_seconds=0.15,
                poll_interval_seconds=0.05,
                success_keywords=["古修秘匣"],
            )
            assert res_b.success is False and res_b.status == "timeout", bad_cfg
            # 仅 group 解析调用 1 次 get_entity，绝不拿非法 bot token 调 get_entity
            assert all(str(t) != bad_cfg and str(t) != f"@{bad_cfg}" for t in c_b.get_entity_calls)
            assert any("invalid_bot_tokens" in line and bad_cfg in line for line in captured_logs), captured_logs
        finally:
            loguru_logger.remove(sink_id)

    # (c) https://t.me/game_bot 或裸 game_bot 解析失败，min=True 发送者去重补拉一次命中活跃附加用户名
    for bot_id_expr in ("https://t.me/game_bot", "game_bot"):
        get_sender_calls = {"n": 0}
        full_sender = SimpleNamespace(
            id=8888,
            bot=True,
            min=False,
            username="primary_other",
            usernames=[
                SimpleNamespace(username="inactive_name", active=False),
                SimpleNamespace(username="game_bot", active=True),
            ],
        )

        async def _fetch_sender():
            get_sender_calls["n"] += 1
            return full_sender

        min_msg_1 = SimpleNamespace(
            id=204,
            out=False,
            from_id=types.PeerUser(user_id=8888),
            sender=SimpleNamespace(id=8888, min=True, username=None),
            get_sender=_fetch_sender,
            raw_text="普通提示无关键词",
            reply_to=SimpleNamespace(reply_to_msg_id=200),
        )
        min_msg_2 = SimpleNamespace(
            id=205,
            out=False,
            from_id=types.PeerUser(user_id=8888),
            sender=SimpleNamespace(id=8888, min=True, username=None),
            get_sender=_fetch_sender,
            raw_text=REAL_GUXIU_RECRUIT_TEXT,
            reply_to=SimpleNamespace(reply_to_msg_id=200),
        )
        c_c = _StreamPaginationClient(
            sent_id=200,
            entity_map={"@game_bot": ValueError("resolve failed")},
            global_messages=[min_msg_1, min_msg_2],
        )
        monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=c_c))
        res_c = await MessageEngine().send_and_wait_reply(
            acc,
            group,
            ".古修秘匣 20000",
            bot_identifier=bot_id_expr,
            timeout_seconds=0.3,
            poll_interval_seconds=0.05,
            success_keywords=["古修秘匣"],
        )
        assert res_c.success is True and res_c.bot_reply_msg_id == 205, bot_id_expr
        assert get_sender_calls["n"] == 1, bot_id_expr

    # (d) @hantianzun*_bot 拒收 User(bot=False)、Channel、first_name 冒充
    impostors = [
        SimpleNamespace(
            id=206,
            out=False,
            from_id=types.PeerUser(user_id=9101),
            sender=types.User(id=9101, bot=False, username="hantianzun16_bot"),
            raw_text=REAL_GUXIU_RECRUIT_TEXT,
            reply_to=SimpleNamespace(reply_to_msg_id=200),
        ),
        SimpleNamespace(
            id=207,
            out=False,
            from_id=types.PeerChannel(channel_id=9102),
            sender=SimpleNamespace(id=9102, broadcast=True, bot=True, username="hantianzun16_bot"),
            raw_text=REAL_GUXIU_RECRUIT_TEXT,
            reply_to=SimpleNamespace(reply_to_msg_id=200),
        ),
        SimpleNamespace(
            id=208,
            out=False,
            from_id=types.PeerUser(user_id=9103),
            sender=types.User(id=9103, bot=True, username="unrelated_bot", first_name="hantianzun16_bot"),
            raw_text=REAL_GUXIU_RECRUIT_TEXT,
            reply_to=SimpleNamespace(reply_to_msg_id=200),
        ),
    ]
    c_d = _StreamPaginationClient(sent_id=200, global_messages=impostors)
    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=c_d))
    res_d = await MessageEngine().send_and_wait_reply(
        acc,
        group,
        ".古修秘匣 20000",
        bot_identifier="@hantianzun*_bot",
        timeout_seconds=0.15,
        poll_interval_seconds=0.05,
        success_keywords=["古修秘匣"],
    )
    assert res_d.success is False and res_d.status == "timeout"

    # (e) 有界线性通配符（防回溯卡顿 + 非重叠边界）
    bf_repeat = MessageEngine._parse_bot_identifiers("a*a*a*a*b")
    assert len(bf_repeat.username_patterns) == 1
    t0 = _time.perf_counter()
    assert MessageEngine._match_username_wildcard("a" * 28 + "c", bf_repeat.username_patterns[0][1]) is False
    elapsed_ms = (_time.perf_counter() - t0) * 1000
    assert elapsed_ms < 50.0

    bf_overlap = MessageEngine._parse_bot_identifiers("ab*bc")
    assert MessageEngine._match_username_wildcard("abc", bf_overlap.username_patterns[0][1]) is False
    assert MessageEngine._match_username_wildcard("abbc", bf_overlap.username_patterns[0][1]) is True


@pytest.mark.asyncio
async def test_ac06_multi_bot_whitelist_wildcard_and_legacy_compat(monkeypatch):
    """AC06：多 Bot 白名单、通配符分身集群（含零长度 *）与存量单值/留空 100% 兼容。"""
    acc = Account(id=1, name="大号", account_type=AccountType.USER, session_data="enc", is_active=True)
    group = Group(id=107, chat_id=-100999, invite_link=None)

    # (a) @bot_a, @bot_b；123456
    for sender_peer, sender_obj in (
        (types.PeerUser(user_id=2222), types.User(id=2222, bot=True, username="bot_b")),
        (types.PeerUser(user_id=123456), types.User(id=123456, bot=True, username="bot_num")),
    ):
        msg = SimpleNamespace(
            id=201,
            out=False,
            from_id=sender_peer,
            sender=sender_obj,
            raw_text=REAL_GUXIU_RECRUIT_TEXT,
            reply_to=SimpleNamespace(reply_to_msg_id=200),
        )
        c = _StreamPaginationClient(
            sent_id=200,
            entity_map={
                "@bot_a": types.User(id=1111, bot=True, username="bot_a"),
                "@bot_b": types.User(id=2222, bot=True, username="bot_b"),
            },
            global_messages=[msg],
        )
        monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=c))
        res = await MessageEngine().send_and_wait_reply(
            acc,
            group,
            ".古修秘匣 20000",
            bot_identifier="@bot_a, @bot_b；123456",
            timeout_seconds=0.3,
            poll_interval_seconds=0.05,
            success_keywords=["古修秘匣"],
        )
        assert res.success is True and res.bot_reply_msg_id == 201

    # (b) @hantianzun*_bot, @backup_bot：合法分身与零长度 * 命中，未列入 other99_bot 拒收
    for idx, uname in enumerate(("hantianzun14_bot", "hantianzun16_bot", "hantianzun_bot", "backup_bot"), start=1):
        msg = SimpleNamespace(
            id=200 + idx,
            out=False,
            from_id=types.PeerUser(user_id=3000 + idx),
            sender=types.User(id=3000 + idx, bot=True, username=uname),
            raw_text=REAL_GUXIU_RECRUIT_TEXT,
            reply_to=SimpleNamespace(reply_to_msg_id=200),
        )
        c = _StreamPaginationClient(
            sent_id=200,
            entity_map={"@backup_bot": types.User(id=3004, bot=True, username="backup_bot")},
            global_messages=[msg],
        )
        monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=c))
        res = await MessageEngine().send_and_wait_reply(
            acc,
            group,
            ".古修秘匣 20000",
            bot_identifier="@hantianzun*_bot, @backup_bot",
            timeout_seconds=0.3,
            poll_interval_seconds=0.05,
            success_keywords=["古修秘匣"],
        )
        assert res.success is True, uname

    unlisted_msg = SimpleNamespace(
        id=210,
        out=False,
        from_id=types.PeerUser(user_id=3999),
        sender=types.User(id=3999, bot=True, username="other99_bot"),
        raw_text=REAL_GUXIU_RECRUIT_TEXT,
        reply_to=SimpleNamespace(reply_to_msg_id=200),
    )
    c_unlisted = _StreamPaginationClient(
        sent_id=200,
        entity_map={"@backup_bot": types.User(id=3004, bot=True, username="backup_bot")},
        global_messages=[unlisted_msg],
    )
    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=c_unlisted))
    res_unlisted = await MessageEngine().send_and_wait_reply(
        acc,
        group,
        ".古修秘匣 20000",
        bot_identifier="@hantianzun*_bot, @backup_bot",
        timeout_seconds=0.15,
        poll_interval_seconds=0.05,
        success_keywords=["古修秘匣"],
    )
    assert res_unlisted.success is False and res_unlisted.status == "timeout"

    # (c) 留空 None / "" 及存量单值 @game_bot 100% 兼容
    for legacy_id in (None, "", "@game_bot"):
        msg = SimpleNamespace(
            id=220,
            out=False,
            from_id=types.PeerUser(user_id=9999),
            sender=types.User(id=9999, bot=True, username="game_bot"),
            raw_text=REAL_GUXIU_RECRUIT_TEXT,
            reply_to=SimpleNamespace(reply_to_msg_id=200),
        )
        c_leg = _StreamPaginationClient(sent_id=200, global_messages=[msg])
        monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=c_leg))
        res_leg = await MessageEngine().send_and_wait_reply(
            acc,
            group,
            ".古修秘匣 20000",
            bot_identifier=legacy_id,
            timeout_seconds=0.3,
            poll_interval_seconds=0.05,
            success_keywords=["古修秘匣"],
        )
        assert res_leg.success is True, repr(legacy_id)


@pytest.mark.asyncio
async def test_ac07_instance_ttl_lru_bot_peer_cache_and_no_negative_cache():
    """AC07：实例级有界 TTL 强类型缓存（1800s 过期、256 LRU 淘汰、失败不负缓存立即自愈）。"""
    clock = {"t": 1000.0}
    me = MessageEngine(cache_clock=lambda: clock["t"])
    acc = Account(id=1, name="大号", account_type=AccountType.USER, session_data="enc", is_active=True)

    calls: list[str] = []
    fail_once = {"flaky_bot": True}

    class _CacheClient:
        async def get_entity(self, target):
            calls.append(str(target))
            key = str(target).lstrip("@").lower()
            if key == "flaky_bot" and fail_once["flaky_bot"]:
                fail_once["flaky_bot"] = False
                raise RuntimeError("transient rpc error")
            return types.User(id=abs(hash(key)) % 100000 + 10, bot=True, username=key)

    client = _CacheClient()

    # 1. 有效期内跨 TelethonSendSession 复用，仅 1 次 get_entity
    s1 = me_module.TelethonSendSession(account=acc)
    bf1 = await me._resolve_bot_filter(client, s1, "@game_bot")
    s2 = me_module.TelethonSendSession(account=acc)
    bf2 = await me._resolve_bot_filter(client, s2, "@game_bot")
    assert bf1.resolved_peers == bf2.resolved_peers and len(bf1.resolved_peers) == 1
    assert calls == ["@game_bot"]

    # 2. 推进时钟超 1800s 后自动过期重查
    clock["t"] += 1801.0
    s3 = me_module.TelethonSendSession(account=acc)
    await me._resolve_bot_filter(client, s3, "@game_bot")
    assert calls == ["@game_bot", "@game_bot"]

    # 3. 首次失败不写负缓存，第二次立即自愈
    s_fail = me_module.TelethonSendSession(account=acc)
    bf_fail = await me._resolve_bot_filter(client, s_fail, "@flaky_bot")
    assert "flaky_bot" in bf_fail.unresolved_usernames and not bf_fail.resolved_peers
    s_heal = me_module.TelethonSendSession(account=acc)
    bf_heal = await me._resolve_bot_filter(client, s_heal, "@flaky_bot")
    assert not bf_heal.unresolved_usernames and len(bf_heal.resolved_peers) == 1

    # 4. 超 256 项触发 LRU 淘汰，容量严格 <= 256
    me.clear_bot_peer_cache()
    for i in range(260):
        me._set_cached_bot_peer(f"bot_{i}", ("user", 10000 + i))
    assert len(me._bot_peer_cache) == 256
    assert me._get_cached_bot_peer("bot_0") is None
    assert me._get_cached_bot_peer("bot_259") == ("user", 10259)


@pytest.mark.asyncio
async def test_ac08_extract_sent_message_id_random_id_full_scan_and_safe_fallback(monkeypatch):
    """AC08：random_id 全量扫描、异映射与多出站模糊安全返回 None、UpdateShort 解包及端到端安全回退。"""
    # (a) 异请求 UpdateMessageID + out=True + 容器 id -> 一律返回 None，绝不错绑
    mismatch_upd = SimpleNamespace(
        id=888,
        updates=[
            types.UpdateMessageID(id=999, random_id=111),
            types.UpdateNewChannelMessage(message=SimpleNamespace(id=1000, out=True), pts=1, pts_count=1),
        ],
    )
    assert MessageEngine._extract_sent_message_id(mismatch_upd, expected_random_id=555) is None

    # (b) 混排中正确 UpdateMessageID 在后 -> 精确命中 200；重复冲突映射 -> 返回 None
    mixed_upd = SimpleNamespace(
        updates=[
            types.UpdateMessageID(id=999, random_id=111),
            types.UpdateMessageID(id=200, random_id=555),
        ]
    )
    assert MessageEngine._extract_sent_message_id(mixed_upd, expected_random_id=555) == 200

    dup_conflict = SimpleNamespace(
        updates=[
            types.UpdateMessageID(id=200, random_id=555),
            types.UpdateMessageID(id=201, random_id=555),
        ]
    )
    assert MessageEngine._extract_sent_message_id(dup_conflict, expected_random_id=555) is None

    # (c) 无映射但存在多条 out=True 模糊候选 -> 返回 None；单条 out=True -> 返回该 ID
    ambiguous_out = SimpleNamespace(
        updates=[
            types.UpdateNewChannelMessage(message=SimpleNamespace(id=201, out=True), pts=1, pts_count=1),
            types.UpdateNewChannelMessage(message=SimpleNamespace(id=202, out=True), pts=2, pts_count=1),
        ]
    )
    assert MessageEngine._extract_sent_message_id(ambiguous_out, expected_random_id=555) is None

    unique_out = SimpleNamespace(
        updates=[
            types.UpdateNewChannelMessage(message=SimpleNamespace(id=201, out=False), pts=1, pts_count=1),
            types.UpdateNewChannelMessage(message=SimpleNamespace(id=202, out=True), pts=2, pts_count=1),
        ]
    )
    assert MessageEngine._extract_sent_message_id(unique_out, expected_random_id=555) == 202

    # (d) UpdateShort 与 UpdateShortSentMessage
    short_wrap = types.UpdateShort(
        update=types.UpdateMessageID(id=200, random_id=555),
        date=datetime.now(timezone.utc),
    )
    assert MessageEngine._extract_sent_message_id(short_wrap, expected_random_id=555) == 200
    assert (
        MessageEngine._extract_sent_message_id(
            types.UpdateShortSentMessage(id=205, pts=1, pts_count=1, date=datetime.now(timezone.utc)),
            expected_random_id=555,
        )
        == 205
    )

    # (e) 无 expected_random_id 旧调用兼容
    assert MessageEngine._extract_sent_message_id(mismatch_upd) == 999

    # (f) 端到端回退 None 后的三分支契约
    acc = Account(id=1, name="大号", account_type=AccountType.USER, session_data="enc", is_active=True)
    forum_group = Group(id=108, chat_id=-100999, invite_link="https://t.me/c/999/50")
    bot_user = types.User(id=9999, bot=True, username="game_bot")
    always_mismatch = lambda req: SimpleNamespace(
        updates=[types.UpdateMessageID(id=999, random_id=req.random_id + 1)]
    )

    # f1: 无 pre_send_min_id -> Fail-Closed timeout, sent_message_id=None
    c_f1 = _StreamPaginationClient(topic_id=50, pre_msgs=[], forum_updates=always_mismatch)
    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=c_f1))
    res_f1 = await MessageEngine().send_and_wait_reply(
        acc,
        forum_group,
        ".古修秘匣 20000",
        bot_identifier="@game_bot",
        timeout_seconds=0.2,
        poll_interval_seconds=0.05,
        success_keywords=["古修秘匣"],
    )
    assert res_f1.success is False and res_f1.status == "timeout" and res_f1.sent_message_id is None

    # f2: 有 pre_send_min_id=150，未知引用缺少强本方证据 -> 拒收 timeout
    weak_unknown = SimpleNamespace(
        id=155,
        out=False,
        from_id=types.PeerUser(user_id=9999),
        sender=bot_user,
        raw_text="古修秘匣开启成功（无本方提及）",
        reply_to=SimpleNamespace(reply_to_top_id=50, reply_to_msg_id=152),
    )
    c_f2 = _StreamPaginationClient(
        topic_id=50,
        pre_msgs=[SimpleNamespace(id=150)],
        topic_messages=[weak_unknown],
        global_messages=[weak_unknown],
        forum_updates=always_mismatch,
    )
    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=c_f2))
    res_f2 = await MessageEngine().send_and_wait_reply(
        acc,
        forum_group,
        ".古修秘匣 20000",
        bot_identifier="@game_bot",
        timeout_seconds=0.15,
        poll_interval_seconds=0.05,
        reply_match_mode="any",
        success_keywords=["古修秘匣"],
    )
    assert res_f2.success is False and res_f2.status == "timeout" and res_f2.sent_message_id is None

    # f3: 有 pre_send_min_id=150 且具备强本方证据 -> 成功且 sent_message_id=None
    off, ln = _utf16_span(REAL_GUXIU_RECRUIT_TEXT, "@hallopey")
    strong_unknown = SimpleNamespace(
        id=156,
        out=False,
        from_id=types.PeerUser(user_id=9999),
        sender=bot_user,
        raw_text=REAL_GUXIU_RECRUIT_TEXT,
        reply_to=SimpleNamespace(reply_to_top_id=50, reply_to_msg_id=151),
        entities=[types.MessageEntityTextUrl(offset=off, length=ln, url="tg://user?id=1001")],
    )
    c_f3 = _StreamPaginationClient(
        topic_id=50,
        pre_msgs=[SimpleNamespace(id=150)],
        topic_messages=[strong_unknown],
        global_messages=[strong_unknown],
        forum_updates=always_mismatch,
    )
    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=c_f3))
    res_f3 = await MessageEngine().send_and_wait_reply(
        acc,
        forum_group,
        ".古修秘匣 20000",
        bot_identifier="@game_bot",
        timeout_seconds=0.3,
        poll_interval_seconds=0.05,
        reply_match_mode="direct_or_mention",
        success_keywords=["古修秘匣"],
    )
    assert res_f3.success is True and res_f3.sent_message_id is None and res_f3.bot_reply_msg_id == 156


@pytest.mark.asyncio
async def test_ac09_placeholder_recheck_across_burst_and_same_round_p1_arbitration(monkeypatch):
    """AC09：占位消息跨 35+ 噪声原地编辑按 ID 重查成功；同轮（同页/跨第 2 页/到期全群补扫）出现 P1 一律优先 human_verify。"""
    acc = Account(id=7, name="大号", account_type=AccountType.USER, session_data="enc", is_active=True)
    normal_group = Group(id=109, chat_id=-100999, invite_link=None)
    forum_group = Group(id=110, chat_id=-100999, invite_link="https://t.me/c/999/50")
    bot_user = types.User(id=9999, bot=True, username="game_bot")

    ph_205 = SimpleNamespace(
        id=205,
        out=False,
        from_id=types.PeerUser(user_id=9999),
        sender=bot_user,
        raw_text="正在推演禁纹，请稍候...",
        reply_to=SimpleNamespace(reply_to_msg_id=200),
    )
    edited_205 = SimpleNamespace(
        id=205,
        out=False,
        from_id=types.PeerUser(user_id=9999),
        sender=bot_user,
        raw_text=REAL_GUXIU_RECRUIT_TEXT,
        reply_to=SimpleNamespace(reply_to_msg_id=200),
    )

    # (a) 占位 205 在游标越过 35+ 条新噪声后原地编辑为成功文本 -> 按 ID 刷新成功
    round_a = {"n": 0}
    burst_msgs = [
        SimpleNamespace(id=206 + i, out=False, from_id=types.PeerUser(user_id=5000 + i), raw_text=f"noise {i}")
        for i in range(36)
    ]

    def _on_get_a(c: _StreamPaginationClient, *, ids, min_id, reply_to):
        if ids is not None:
            c.messages_by_id[205] = edited_205
        else:
            round_a["n"] += 1

    c_a = _StreamPaginationClient(
        sent_id=200,
        global_messages=[ph_205] + burst_msgs,
        messages_by_id={205: ph_205},
        on_get_messages=_on_get_a,
    )
    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=c_a))
    res_a = await MessageEngine().send_and_wait_reply(
        acc,
        normal_group,
        ".古修秘匣 20000",
        bot_identifier="@game_bot",
        timeout_seconds=0.5,
        poll_interval_seconds=0.05,
        success_keywords=["古修秘匣"],
        human_verify_keywords=["自证", "验证码"],
    )
    assert res_a.success is True and res_a.bot_reply_msg_id == 205

    # (b1) 占位 205 编辑为成功的同时，同轮同页出现本方 P1 反挂机 206 -> human_verify
    # (b2) 占位 205 编辑为成功的同时，同轮跨第 2 页出现本方 P1 反挂机 242 -> human_verify
    for hv_id, extra_noise_count in ((206, 0), (242, 35)):
        hv_msg = SimpleNamespace(
            id=hv_id,
            out=False,
            from_id=types.PeerUser(user_id=9999),
            sender=bot_user,
            raw_text="大号 请发送 .自证 6688",
            reply_to=None,
        )
        added = {"done": False}

        def _on_get_b(c: _StreamPaginationClient, *, ids, min_id, reply_to, _hv=hv_msg, _nc=extra_noise_count, _flag=added):
            if ids is not None and not _flag["done"]:
                _flag["done"] = True
                c.messages_by_id[205] = edited_205
                for i in range(_nc):
                    c.global_messages.append(
                        SimpleNamespace(
                            id=206 + i,
                            out=False,
                            from_id=types.PeerUser(user_id=5500 + i),
                            raw_text=f"page noise {i}",
                        )
                    )
                c.global_messages.append(_hv)

        c_b = _StreamPaginationClient(
            sent_id=200,
            global_messages=[ph_205],
            messages_by_id={205: ph_205},
            on_get_messages=_on_get_b,
        )
        monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=c_b))
        res_b = await MessageEngine().send_and_wait_reply(
            acc,
            normal_group,
            ".古修秘匣 20000",
            bot_identifier="@game_bot",
            timeout_seconds=0.5,
            poll_interval_seconds=0.05,
            success_keywords=["古修秘匣"],
            human_verify_keywords=["自证", "验证码"],
        )
        assert res_b.success is False and res_b.status == "human_verify", hv_id
        assert res_b.human_verify_account_id == 7

    # (c) 占位 205 在 Topic 流编辑为成功的同时，到期全群补扫中出现本方 P1 反挂机 -> human_verify
    ph_topic_205 = SimpleNamespace(
        id=205,
        out=False,
        from_id=types.PeerUser(user_id=9999),
        sender=bot_user,
        raw_text="正在推演禁纹，请稍候...",
        reply_to=SimpleNamespace(reply_to_top_id=50, reply_to_msg_id=200),
    )
    edited_topic_205 = SimpleNamespace(
        id=205,
        out=False,
        from_id=types.PeerUser(user_id=9999),
        sender=bot_user,
        raw_text=REAL_GUXIU_RECRUIT_TEXT,
        reply_to=SimpleNamespace(reply_to_top_id=50, reply_to_msg_id=200),
    )
    global_only_hv = SimpleNamespace(
        id=208,
        out=False,
        from_id=types.PeerUser(user_id=9999),
        sender=bot_user,
        raw_text="大号 请发送 .自证 9999",
        reply_to=SimpleNamespace(reply_to_top_id=50, reply_to_msg_id=200),
    )

    def _on_get_c(c: _StreamPaginationClient, *, ids, min_id, reply_to):
        if ids is not None:
            c.messages_by_id[205] = edited_topic_205

    c_c = _StreamPaginationClient(
        topic_id=50,
        sent_id=200,
        topic_messages=[ph_topic_205],
        global_messages=[ph_topic_205, global_only_hv],
        messages_by_id={205: ph_topic_205},
        on_get_messages=_on_get_c,
    )
    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=c_c))
    res_c = await MessageEngine().send_and_wait_reply(
        acc,
        forum_group,
        ".古修秘匣 20000",
        bot_identifier="@game_bot",
        timeout_seconds=10.0,
        poll_interval_seconds=0.05,
        clock=lambda: 100.0,
        success_keywords=["古修秘匣"],
        human_verify_keywords=["自证", "验证码"],
    )
    assert res_c.success is False and res_c.status == "human_verify"
    assert res_c.human_verify_account_id == 7


@pytest.mark.asyncio
async def test_ac10_wait_for_bot_message_topic_noise_fallback_wildcard_and_p1_p2_compat(
    monkeypatch,
):
    """AC10：wait_for_bot_message 同步加固（Topic 持续噪声独立双游标全群兜底、线性通配符与身份门禁、旧语义与 P1/P2）。"""
    acc = Account(id=1, name="观察主号", account_type=AccountType.USER, session_data="enc", is_active=True)
    forum_group = Group(id=111, chat_id=-100999, invite_link="https://t.me/c/999/50")
    normal_group = Group(id=112, chat_id=-100999, invite_link=None)

    # 1. 非 General 主题持续噪声 + 全群兜底命中 @hantianzun*_bot（拒收 bot=False 与 Channel 冒充）
    fake_non_bot = SimpleNamespace(
        id=202,
        out=False,
        from_id=types.PeerUser(user_id=8101),
        sender=types.User(id=8101, bot=False, username="hantianzun16_bot"),
        raw_text="禁制轰开！冒充非Bot",
        reply_to=SimpleNamespace(reply_to_top_id=99, reply_to_msg_id=100),
    )
    fake_channel = SimpleNamespace(
        id=203,
        out=False,
        from_id=types.PeerChannel(channel_id=8102),
        sender=SimpleNamespace(id=8102, broadcast=True, bot=True, username="hantianzun16_bot"),
        raw_text="禁制轰开！冒充频道",
        reply_to=SimpleNamespace(reply_to_top_id=99, reply_to_msg_id=100),
    )
    real_clone_bot = SimpleNamespace(
        id=204,
        out=False,
        from_id=types.PeerUser(user_id=8103),
        sender=types.User(id=8103, bot=True, username="hantianzun16_bot"),
        raw_text="【古修秘匣】禁制轰开！请 .分宝",
        reply_to=SimpleNamespace(reply_to_top_id=99, reply_to_msg_id=100),
    )
    noise_round = {"n": 0}

    def _add_topic_noise(c: _StreamPaginationClient, *, ids, min_id, reply_to):
        if ids is None and reply_to == 50:
            noise_round["n"] += 1
            m = SimpleNamespace(
                id=210 + noise_round["n"] * 10,
                out=False,
                from_id=types.PeerUser(user_id=6002),
                raw_text=f"topic noise {noise_round['n']}",
                reply_to=SimpleNamespace(reply_to_top_id=50, reply_to_msg_id=50),
            )
            c.topic_messages.append(m)
            c.global_messages.append(m)

    c1 = _StreamPaginationClient(
        topic_id=50,
        global_messages=[fake_non_bot, fake_channel, real_clone_bot],
        on_get_messages=_add_topic_noise,
    )
    c1.sent = True
    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=c1))
    res1 = await MessageEngine().wait_for_bot_message(
        acc,
        forum_group,
        bot_identifier="@hantianzun*_bot",
        keywords=["禁制轰开"],
        duration_seconds=5.0,
        poll_interval_seconds=0.05,
        after_message_id=200,
        own_sent_msg_ids={100},
        on_timeout="fail",
    )
    assert res1.success is True and res1.status == "success" and res1.bot_reply_msg_id == 204
    topic_calls = [c for c in c1.get_messages_calls if c["reply_to"] == 50]
    global_calls = [c for c in c1.get_messages_calls if c["reply_to"] is None and c["reverse"] is True]
    assert len(topic_calls) >= 2 and len(global_calls) >= 1
    assert global_calls[0]["min_id"] == 200

    # 2. after_message_id=None 旧语义（只看开始后新消息）、P1 精确停发信账号、P2 永拒 reply_to_other
    bot_sender = types.User(id=9999, bot=True, username="hantianzun14_bot")
    old_msg = SimpleNamespace(
        id=300,
        out=False,
        from_id=types.PeerUser(user_id=9999),
        sender=bot_sender,
        raw_text="历史旧消息：禁制轰开",
        reply_to=None,
    )
    p2_other_reply = SimpleNamespace(
        id=301,
        out=False,
        from_id=types.PeerUser(user_id=9999),
        sender=bot_sender,
        raw_text="秘匣已结束",
        reply_to=SimpleNamespace(reply_to_msg_id=999999),  # 回复他人，绝不可触发 P2 early_exit
    )
    c2 = _StreamPaginationClient(
        pre_msgs=[old_msg],
        global_messages=[old_msg, p2_other_reply],
    )
    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=c2))
    res2 = await MessageEngine().wait_for_bot_message(
        acc,
        normal_group,
        bot_identifier="@hantianzun*_bot",
        keywords=["禁制轰开"],
        early_exit_keywords=["秘匣已结束"],
        ignore_replies_to_others=False,
        duration_seconds=0.12,
        poll_interval_seconds=0.05,
        after_message_id=None,
        on_timeout="continue",
    )
    assert res2.success is True and res2.status == "timeout"

    # P1 精确停实际发信账号（own_sent_msg_accounts: 150 -> account 42）
    hv_direct_for_42 = SimpleNamespace(
        id=305,
        out=False,
        from_id=types.PeerUser(user_id=9999),
        sender=bot_sender,
        raw_text="触发风控，请输入验证码完成 .自证",
        reply_to=SimpleNamespace(reply_to_msg_id=150),
    )
    c3 = _StreamPaginationClient(global_messages=[hv_direct_for_42])
    c3.sent = True
    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=c3))
    res3 = await MessageEngine().wait_for_bot_message(
        acc,
        normal_group,
        bot_identifier="@hantianzun*_bot",
        human_verify_keywords=["自证", "验证码"],
        duration_seconds=0.3,
        poll_interval_seconds=0.05,
        after_message_id=300,
        own_sent_msg_accounts={150: 42},
        on_timeout="fail",
    )
    assert res3.success is False and res3.status == "human_verify"
    assert res3.human_verify_account_id == 42


@pytest.mark.asyncio
async def test_ac11_timeout_diagnostic_logging_privacy_and_levels(monkeypatch):
    """AC11：超时诊断日志级别精确且严格脱敏（零短正文、零手机号、零凭据/session_data 泄露）。"""
    from loguru import logger as loguru_logger

    secret_session = "SESSION_SECRET_DO_NOT_LEAK_998877"
    acc = Account(
        id=1,
        name="大号",
        account_type=AccountType.USER,
        session_data=secret_session,
        is_active=True,
    )
    group = Group(id=113, chat_id=-100999, invite_link=None)
    sensitive_msgs = [
        SimpleNamespace(
            id=201 + i,
            out=False,
            from_id=types.PeerUser(user_id=7700 + i),
            sender=types.User(id=7700 + i, bot=True, username=f"other_bot_{i}"),
            raw_text=f"验证码884211 手机号13812345678 token=super_secret_xyz123456 idx={i}",
            reply_to=SimpleNamespace(reply_to_msg_id=200),
        )
        for i in range(8)
    ]

    records: list[tuple[str, str]] = []
    sink_id = loguru_logger.add(
        lambda msg: records.append((msg.record["level"].name, msg.record["message"])),
        level="INFO",
    )
    try:
        # 1. send_and_wait_reply 超时 -> WARNING
        c1 = _StreamPaginationClient(sent_id=200, global_messages=sensitive_msgs)
        monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=c1))
        res1 = await MessageEngine().send_and_wait_reply(
            acc,
            group,
            ".古修秘匣 20000",
            bot_identifier="韩天尊, @hantianzun*_bot, token=leaked_bot_tok",
            timeout_seconds=0.12,
            poll_interval_seconds=0.05,
            success_keywords=["古修秘匣"],
        )
        assert res1.status == "timeout"

        # 2. wait_for_bot_message on_timeout=fail -> WARNING
        c2 = _StreamPaginationClient(global_messages=sensitive_msgs)
        c2.sent = True
        monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=c2))
        res2 = await MessageEngine().wait_for_bot_message(
            acc,
            group,
            bot_identifier="韩天尊, @hantianzun*_bot",
            keywords=["禁制轰开"],
            duration_seconds=0.1,
            poll_interval_seconds=0.05,
            after_message_id=200,
            on_timeout="fail",
        )
        assert res2.success is False and res2.status == "timeout"

        # 3. wait_for_bot_message on_timeout=continue -> INFO
        c3 = _StreamPaginationClient(global_messages=sensitive_msgs)
        c3.sent = True
        monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=c3))
        res3 = await MessageEngine().wait_for_bot_message(
            acc,
            group,
            bot_identifier="@hantianzun*_bot",
            keywords=["禁制轰开"],
            duration_seconds=0.1,
            poll_interval_seconds=0.05,
            after_message_id=200,
            on_timeout="continue",
        )
        assert res3.success is True and res3.status == "timeout"
    finally:
        loguru_logger.remove(sink_id)

    send_logs = [(lvl, m) for lvl, m in records if m.startswith("send_and_wait_reply_timeout ")]
    wait_fail_logs = [
        (lvl, m)
        for lvl, m in records
        if m.startswith("wait_for_bot_message_timeout ") and '"on_timeout": "fail"' in m
    ]
    wait_cont_logs = [
        (lvl, m)
        for lvl, m in records
        if m.startswith("wait_for_bot_message_timeout ") and '"on_timeout": "continue"' in m
    ]
    assert len(send_logs) == 1 and send_logs[0][0] == "WARNING"
    assert len(wait_fail_logs) == 1 and wait_fail_logs[0][0] == "WARNING"
    assert len(wait_cont_logs) == 1 and wait_cont_logs[0][0] == "INFO"

    payload = json.loads(send_logs[0][1].split(" ", 1)[1])
    assert payload["bot_username_patterns"] == ["hantianzun*_bot"]
    assert "韩天尊" in payload["invalid_bot_tokens"]
    assert payload["counts"]["bot_mismatch"] >= 8
    assert len(payload["samples"]) == 5
    for sample in payload["samples"]:
        assert "text_len" in sample and sample["text_len"] > 0
        assert "text" not in sample and "preview" not in sample and "raw_text" not in sample

    # 严格零隐私/凭据泄露断言
    all_raw = "\n".join(m for _, m in records)
    for forbidden in (
        "验证码884211",
        "13812345678",
        "super_secret_xyz123456",
        secret_session,
        "leaked_bot_tok",
    ):
        assert forbidden not in all_raw, f"Diagnostic log leaked sensitive string: {forbidden}"


# =============================================================================
# Code Review R1 退修回归：CR-C01 ~ CR-C04
# =============================================================================


@pytest.mark.asyncio
async def test_cr_c01_same_round_same_id_newer_version_replaces_stale_and_rechecks_p1(
    monkeypatch,
):
    """CR-C01：同轮 Topic/占位刷新先见业务成功、全群补扫同 ID 已编辑为本方反挂机或无关文案时，须覆盖旧候选并重判 P1。"""
    acc = Account(id=9, name="大号", account_type=AccountType.USER, session_data="enc", is_active=True)
    forum_group = Group(id=201, chat_id=-100999, invite_link="https://t.me/c/999/50")
    bot_user = types.User(id=9999, bot=True, username="game_bot")

    # 1. send_and_wait_reply：Topic 先见 205 为业务成功，同轮全群补扫 205 已编辑为本方反挂机 -> human_verify（绝不错放 success）
    msg_205_success = SimpleNamespace(
        id=205,
        out=False,
        from_id=types.PeerUser(user_id=9999),
        sender=bot_user,
        raw_text=REAL_GUXIU_RECRUIT_TEXT,
        reply_to=SimpleNamespace(reply_to_top_id=50, reply_to_msg_id=200),
    )
    msg_205_edited_hv = SimpleNamespace(
        id=205,
        out=False,
        from_id=types.PeerUser(user_id=9999),
        sender=bot_user,
        raw_text="大号 请发送 .自证 6677",
        reply_to=SimpleNamespace(reply_to_top_id=50, reply_to_msg_id=200),
    )
    c_send_hv = _StreamPaginationClient(
        topic_id=50,
        sent_id=200,
        topic_messages=[msg_205_success],
        global_messages=[msg_205_edited_hv],
    )
    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=c_send_hv))
    res_send_hv = await MessageEngine().send_and_wait_reply(
        acc,
        forum_group,
        ".古修秘匣 20000",
        bot_identifier="@game_bot",
        timeout_seconds=0.4,  # <=1.5s 触发同轮全群补扫
        poll_interval_seconds=0.05,
        success_keywords=["古修秘匣"],
        human_verify_keywords=["自证", "验证码"],
    )
    assert res_send_hv.success is False and res_send_hv.status == "human_verify"
    assert res_send_hv.human_verify_account_id == 9 and res_send_hv.bot_reply_msg_id == 205

    # 2. send_and_wait_reply：Topic 先见 205 为业务成功，同轮全群补扫 205 已编辑为无关文本 -> 清除过期成功候选，不误返 success
    msg_205_retracted = SimpleNamespace(
        id=205,
        out=False,
        from_id=types.PeerUser(user_id=9999),
        sender=bot_user,
        raw_text="提示：系统调整中，请稍候",
        reply_to=SimpleNamespace(reply_to_top_id=50, reply_to_msg_id=200),
    )
    c_send_retract = _StreamPaginationClient(
        topic_id=50,
        sent_id=200,
        topic_messages=[msg_205_success],
        global_messages=[msg_205_retracted],
    )
    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=c_send_retract))
    res_send_retract = await MessageEngine().send_and_wait_reply(
        acc,
        forum_group,
        ".古修秘匣 20000",
        bot_identifier="@game_bot",
        timeout_seconds=0.12,
        poll_interval_seconds=0.05,
        success_keywords=["古修秘匣"],
        human_verify_keywords=["自证", "验证码"],
    )
    assert res_send_retract.success is False and res_send_retract.status == "timeout"

    # 3. send_and_wait_reply：占位刷新（Stage 1A）与同轮全群补扫（Stage 2）竞争同一 ID 205
    #    R1 看到占位 205；R2 占位刷新看到 205 变为业务成功，同轮到期全群补扫看到 205 进一步变为 P1 反挂机 -> human_verify
    ph_205 = SimpleNamespace(
        id=205,
        out=False,
        from_id=types.PeerUser(user_id=9999),
        sender=bot_user,
        raw_text="正在推演禁纹...",
        reply_to=SimpleNamespace(reply_to_top_id=50, reply_to_msg_id=200),
    )

    def _on_get_race(c: _StreamPaginationClient, *, ids, min_id, reply_to):
        if ids is not None:
            c.messages_by_id[205] = msg_205_success
            c.global_messages = [msg_205_edited_hv]

    c_race = _StreamPaginationClient(
        topic_id=50,
        sent_id=200,
        topic_messages=[ph_205],
        global_messages=[ph_205],
        messages_by_id={205: ph_205},
        on_get_messages=_on_get_race,
    )
    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=c_race))
    res_race = await MessageEngine().send_and_wait_reply(
        acc,
        forum_group,
        ".古修秘匣 20000",
        bot_identifier="@game_bot",
        timeout_seconds=10.0,
        poll_interval_seconds=0.05,
        clock=lambda: 100.0,
        success_keywords=["古修秘匣"],
        human_verify_keywords=["自证", "验证码"],
    )
    assert res_race.success is False and res_race.status == "human_verify"
    assert res_race.human_verify_account_id == 9

    # 4. wait_for_bot_message：Topic 先见 205 为业务成功，同轮全群补扫 205 已编辑为本方反挂机 -> human_verify（且保留跨轮已消费保护）
    wait_205_ok = SimpleNamespace(
        id=205,
        out=False,
        from_id=types.PeerUser(user_id=9999),
        sender=bot_user,
        raw_text="【古修秘匣】禁制轰开！",
        reply_to=SimpleNamespace(reply_to_top_id=50, reply_to_msg_id=100),
    )
    wait_205_hv = SimpleNamespace(
        id=205,
        out=False,
        from_id=types.PeerUser(user_id=9999),
        sender=bot_user,
        raw_text="大号 请发送 .自证 8899",
        reply_to=SimpleNamespace(reply_to_top_id=50, reply_to_msg_id=100),
    )
    c_wait_hv = _StreamPaginationClient(
        topic_id=50,
        topic_messages=[wait_205_ok],
        global_messages=[wait_205_hv],
    )
    c_wait_hv.sent = True
    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=c_wait_hv))
    res_wait_hv = await MessageEngine().wait_for_bot_message(
        acc,
        forum_group,
        bot_identifier="@game_bot",
        keywords=["禁制轰开"],
        human_verify_keywords=["自证", "验证码"],
        duration_seconds=0.4,
        poll_interval_seconds=0.05,
        after_message_id=200,
        own_sent_msg_accounts={100: 42},
        on_timeout="fail",
    )
    assert res_wait_hv.success is False and res_wait_hv.status == "human_verify"
    assert res_wait_hv.human_verify_account_id == 42 and res_wait_hv.bot_reply_msg_id == 205

    # 5. wait_for_bot_message 跨轮已消费保护：第 1 轮已消费的无关消息 201 即使第 2 轮重复返回也不重复计入过滤/重复评估
    normal_group = Group(id=202, chat_id=-100999, invite_link=None)
    unmatched_201 = SimpleNamespace(
        id=201,
        out=False,
        from_id=types.PeerUser(user_id=9999),
        sender=bot_user,
        raw_text="无关播报",
        reply_to=None,
    )

    class _RepeatClient(_StreamPaginationClient):
        async def get_messages(self, entity, ids=None, limit=30, min_id=0, reverse=False, reply_to=None):
            # 刻意忽略 min_id，验证 consumed_ids 跨轮保护
            return [unmatched_201]

    c_rep = _RepeatClient()
    c_rep.sent = True
    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=c_rep))
    res_rep = await MessageEngine().wait_for_bot_message(
        acc,
        normal_group,
        bot_identifier="@game_bot",
        keywords=["禁制轰开"],
        duration_seconds=0.12,
        poll_interval_seconds=0.05,
        after_message_id=200,
        on_timeout="continue",
    )
    assert res_rep.success is True and res_rep.status == "timeout"


@pytest.mark.asyncio
async def test_cr_c02_wait_for_bot_message_full_round_p1_and_ascending_p2_p3_contract(
    monkeypatch,
):
    """CR-C02（用户拍板保持既有契约）：全轮先判 P1，合并按 msg_id 升序逐条先 P2 再 P3（覆盖跨流升序、同条 P2>P3、既有顺序兼容与负例）。"""
    acc = Account(id=1, name="大号", account_type=AccountType.USER, session_data="enc", is_active=True)
    normal_group = Group(id=203, chat_id=-100999, invite_link=None)
    forum_group = Group(id=204, chat_id=-100999, invite_link="https://t.me/c/999/50")
    bot_user = types.User(id=9999, bot=True, username="game_bot")

    msg_201_p3 = SimpleNamespace(
        id=201,
        out=False,
        from_id=types.PeerUser(user_id=9999),
        sender=bot_user,
        raw_text="【青舟号】第 1 轮出招完成，可继续下一轮",
        reply_to=None,
    )
    msg_202_p2 = SimpleNamespace(
        id=202,
        out=False,
        from_id=types.PeerUser(user_id=9999),
        sender=bot_user,
        raw_text="【青舟号】妖兽已击杀，本场活动结束",
        reply_to=None,
    )

    # 1. 保留既有升序契约：同批 201(P3) 先于 202(P2) 时首调返回 201(success)，续调 after=201 返回 202(early_exit)
    c1 = _StreamPaginationClient(global_messages=[msg_201_p3, msg_202_p2])
    c1.sent = True
    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=c1))
    res1a = await MessageEngine().wait_for_bot_message(
        acc,
        normal_group,
        bot_identifier="@game_bot",
        ownership_match="青舟号",
        early_exit_require_ownership=True,
        keywords=["出招完成"],
        early_exit_keywords=["活动结束", "妖兽已击杀"],
        duration_seconds=0.3,
        poll_interval_seconds=0.05,
        after_message_id=200,
        on_timeout="fail",
    )
    assert res1a.success is True and res1a.status == "success" and res1a.bot_reply_msg_id == 201

    res1b = await MessageEngine().wait_for_bot_message(
        acc,
        normal_group,
        bot_identifier="@game_bot",
        ownership_match="青舟号",
        early_exit_require_ownership=True,
        keywords=["出招完成"],
        early_exit_keywords=["活动结束", "妖兽已击杀"],
        duration_seconds=0.3,
        poll_interval_seconds=0.05,
        after_message_id=201,
        on_timeout="fail",
    )
    assert res1b.success is True and res1b.status == "early_exit" and res1b.bot_reply_msg_id == 202

    # 2. 全轮 P1 绝对优先：201 为 P3 成功、202 为本方 P1 反挂机 -> 全轮先判 P1 返回 human_verify(202)
    msg_202_p1 = SimpleNamespace(
        id=202,
        out=False,
        from_id=types.PeerUser(user_id=9999),
        sender=bot_user,
        raw_text="【青舟号】大号 请发送 .自证 6688",
        reply_to=None,
    )
    c_p1 = _StreamPaginationClient(global_messages=[msg_201_p3, msg_202_p1])
    c_p1.sent = True
    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=c_p1))
    res_p1 = await MessageEngine().wait_for_bot_message(
        acc,
        normal_group,
        bot_identifier="@game_bot",
        ownership_match="青舟号",
        keywords=["出招完成"],
        human_verify_keywords=["自证", "验证码"],
        duration_seconds=0.3,
        poll_interval_seconds=0.05,
        after_message_id=200,
        on_timeout="fail",
    )
    assert res_p1.success is False and res_p1.status == "human_verify" and res_p1.bot_reply_msg_id == 202

    # 3. 跨流合并按 msg_id 升序：全群补扫的更早 201(本方直回 P2) 优先于 Topic 较晚 202(P3)
    global_201_p2 = SimpleNamespace(
        id=201,
        out=False,
        from_id=types.PeerUser(user_id=9999),
        sender=bot_user,
        raw_text="【青舟号】妖兽已击杀，本场活动结束",
        reply_to=SimpleNamespace(reply_to_top_id=99, reply_to_msg_id=100),
    )
    topic_202_p3 = SimpleNamespace(
        id=202,
        out=False,
        from_id=types.PeerUser(user_id=9999),
        sender=bot_user,
        raw_text="【青舟号】第 1 轮出招完成",
        reply_to=SimpleNamespace(reply_to_top_id=50, reply_to_msg_id=50),
    )
    c2 = _StreamPaginationClient(
        topic_id=50,
        topic_messages=[topic_202_p3],
        global_messages=[global_201_p2, topic_202_p3],
    )
    c2.sent = True
    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=c2))
    res2 = await MessageEngine().wait_for_bot_message(
        acc,
        forum_group,
        bot_identifier="@game_bot",
        ownership_match="青舟号",
        early_exit_require_ownership=True,
        keywords=["出招完成"],
        early_exit_keywords=["活动结束"],
        own_sent_msg_ids={100},
        duration_seconds=0.4,
        poll_interval_seconds=0.05,
        after_message_id=200,
        on_timeout="fail",
    )
    assert res2.success is True and res2.status == "early_exit" and res2.bot_reply_msg_id == 201

    # 4. 负例：更早的 201 为回复他人(reply_to_other)含早停词 -> 永拒 P2，正常落回 202 的 P3 success
    msg_201_other_reply = SimpleNamespace(
        id=201,
        out=False,
        from_id=types.PeerUser(user_id=9999),
        sender=bot_user,
        raw_text="【青舟号】活动结束",
        reply_to=SimpleNamespace(reply_to_msg_id=999999),
    )
    msg_202_p3 = SimpleNamespace(
        id=202,
        out=False,
        from_id=types.PeerUser(user_id=9999),
        sender=bot_user,
        raw_text="【青舟号】第 1 轮出招完成",
        reply_to=None,
    )
    c3 = _StreamPaginationClient(global_messages=[msg_201_other_reply, msg_202_p3])
    c3.sent = True
    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=c3))
    res3 = await MessageEngine().wait_for_bot_message(
        acc,
        normal_group,
        bot_identifier="@game_bot",
        ownership_match="青舟号",
        ignore_replies_to_others=False,
        keywords=["出招完成"],
        early_exit_keywords=["活动结束"],
        duration_seconds=0.3,
        poll_interval_seconds=0.05,
        after_message_id=200,
        on_timeout="fail",
    )
    assert res3.success is True and res3.status == "success" and res3.bot_reply_msg_id == 202

    # 5. 负例：更早的 201 命中 early_exit_exclude_keywords -> 排除 P2，正常落回 202 的 P3 success
    msg_201_excluded = SimpleNamespace(
        id=201,
        out=False,
        from_id=types.PeerUser(user_id=9999),
        sender=bot_user,
        raw_text="【青舟号】活动结束前请继续输出（未结束）",
        reply_to=None,
    )
    c4 = _StreamPaginationClient(global_messages=[msg_201_excluded, msg_202_p3])
    c4.sent = True
    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=c4))
    res4 = await MessageEngine().wait_for_bot_message(
        acc,
        normal_group,
        bot_identifier="@game_bot",
        ownership_match="青舟号",
        keywords=["出招完成"],
        early_exit_keywords=["活动结束"],
        early_exit_exclude_keywords=["未结束"],
        duration_seconds=0.3,
        poll_interval_seconds=0.05,
        after_message_id=200,
        on_timeout="fail",
    )
    assert res4.success is True and res4.status == "success" and res4.bot_reply_msg_id == 202


@pytest.mark.asyncio
async def test_cr_c03_diagnostic_logs_redact_derived_fields_and_validate_all_three_paths(
    monkeypatch,
):
    """CR-C03：完整 Authorization: Bearer/Basic <短值>、独立 Bearer、纯数字手机号在拆词零 RPC 与全日志（含 DEBUG）衍生字段严格脱敏，保留相邻合法 Bot。"""
    from loguru import logger as loguru_logger

    secret_session = "SESSION_RAW_SECRET_CR_C03"
    acc = Account(
        id=3,
        name="大号",
        account_type=AccountType.USER,
        session_data=secret_session,
        is_active=True,
    )
    group = Group(id=205, chat_id=-100999, invite_link=None)
    phone_bot_id = "13812345678"
    auth_bearer_secret = "ab12cd"
    auth_basic_secret = "bs98xy"
    compact_auth_secret = "cp77zz"
    standalone_bearer_secret = "sb45ef"
    kv_secret = "kv_tok_99"
    # 覆盖：纯数字手机号 + 完整 3 词 Authorization: Bearer/Basic <短值> + 紧凑 Authorization:Bearer <短值> + 独立 Bearer + 键值 + 空格相邻合法 Bot + 逗号相邻通配符
    bad_bot_identifier = (
        f"{phone_bot_id}, Authorization: Bearer {auth_bearer_secret} @game_bot, "
        f"Authorization: Basic {auth_basic_secret}, Authorization:Bearer {compact_auth_secret}, "
        f"Bearer {standalone_bearer_secret}, token={kv_secret}, @hantianzun*_bot"
    )

    sample_msgs = [
        SimpleNamespace(
            id=201 + i,
            out=False,
            from_id=types.PeerUser(user_id=7700 + i),
            sender=types.User(id=7700 + i, bot=True, username=f"other_bot_{i}"),
            raw_text=(
                f"短敏感正文 验证码554433 手机号13987654321 "
                f"Authorization: Bearer {auth_bearer_secret} Bearer {standalone_bearer_secret} idx={i}"
            ),
            reply_to=SimpleNamespace(reply_to_msg_id=200),
        )
        for i in range(7)
    ]

    records: list[tuple[str, str]] = []
    sink_id = loguru_logger.add(
        lambda msg: records.append((msg.record["level"].name, msg.record["message"])),
        level="DEBUG",
    )
    try:
        c1 = _StreamPaginationClient(sent_id=200, global_messages=sample_msgs)
        monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=c1))
        res1 = await MessageEngine().send_and_wait_reply(
            acc,
            group,
            ".古修秘匣 20000",
            bot_identifier=bad_bot_identifier,
            timeout_seconds=0.12,
            poll_interval_seconds=0.05,
            success_keywords=["古修秘匣"],
        )
        assert res1.status == "timeout"

        c2 = _StreamPaginationClient(global_messages=sample_msgs)
        c2.sent = True
        monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=c2))
        res2 = await MessageEngine().wait_for_bot_message(
            acc,
            group,
            bot_identifier=bad_bot_identifier,
            keywords=["禁制轰开"],
            duration_seconds=0.1,
            poll_interval_seconds=0.05,
            after_message_id=200,
            on_timeout="fail",
        )
        assert res2.success is False and res2.status == "timeout"

        c3 = _StreamPaginationClient(global_messages=sample_msgs)
        c3.sent = True
        monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=c3))
        res3 = await MessageEngine().wait_for_bot_message(
            acc,
            group,
            bot_identifier=bad_bot_identifier,
            keywords=["禁制轰开"],
            duration_seconds=0.1,
            poll_interval_seconds=0.05,
            after_message_id=200,
            on_timeout="continue",
        )
        assert res3.success is True and res3.status == "timeout"

        # 确认相邻合法 Bot (@game_bot) 正常解析命中，而任何凭据短值/方案词绝不触发 get_entity RPC
        for client_obj in (c1, c2, c3):
            rpc_targets = [str(t).lower() for t in client_obj.get_entity_calls]
            assert "@game_bot" in rpc_targets
            for forbidden_rpc in (
                auth_bearer_secret,
                auth_basic_secret,
                compact_auth_secret,
                standalone_bearer_secret,
                kv_secret,
                "bearer",
                "basic",
                "authorization",
            ):
                assert all(forbidden_rpc not in tgt for tgt in rpc_targets), rpc_targets

        # 相邻合法 Bot 在含 3 词 Authorization 凭据的混合配置中仍能正常匹配成功
        valid_bot_msg = SimpleNamespace(
            id=210,
            out=False,
            from_id=types.PeerUser(user_id=9999),
            sender=types.User(id=9999, bot=True, username="game_bot"),
            raw_text=REAL_GUXIU_RECRUIT_TEXT,
            reply_to=SimpleNamespace(reply_to_msg_id=200),
        )
        c_ok = _StreamPaginationClient(sent_id=200, global_messages=[valid_bot_msg])
        monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=c_ok))
        res_ok = await MessageEngine().send_and_wait_reply(
            acc,
            group,
            ".古修秘匣 20000",
            bot_identifier=f"Authorization: Bearer {auth_bearer_secret} @game_bot",
            timeout_seconds=0.3,
            poll_interval_seconds=0.05,
            success_keywords=["古修秘匣"],
        )
        assert res_ok.success is True and res_ok.bot_reply_msg_id == 210
    finally:
        loguru_logger.remove(sink_id)

    expected_keys = {
        "event",
        "account_id",
        "group_id",
        "chat_id",
        "topic_id",
        "sent_msg_id",
        "min_id",
        "bot_identifier",
        "resolved_bot_peers",
        "bot_username_patterns",
        "unresolved_bot_usernames",
        "invalid_bot_tokens",
        "elapsed_ms",
        "deadline_expired",
        "poll_rounds",
        "topic_polls",
        "global_fallback_polls",
        "recheck_polls",
        "total_fetched",
        "counts",
        "samples",
    }

    parsed_logs: dict[str, tuple[str, dict[str, Any]]] = {}
    for lvl, msg in records:
        if msg.startswith("send_and_wait_reply_timeout "):
            parsed_logs["send"] = (lvl, json.loads(msg.split(" ", 1)[1]))
        elif msg.startswith("wait_for_bot_message_timeout "):
            data = json.loads(msg.split(" ", 1)[1])
            parsed_logs[f"wait_{data['on_timeout']}"] = (lvl, data)

    assert set(parsed_logs.keys()) == {"send", "wait_fail", "wait_continue"}
    assert parsed_logs["send"][0] == "WARNING"
    assert parsed_logs["wait_fail"][0] == "WARNING"
    assert parsed_logs["wait_continue"][0] == "INFO"

    for tag, (_lvl, payload) in parsed_logs.items():
        assert expected_keys.issubset(payload.keys()), tag
        assert "user:[REDACTED_PHONE]" in payload["resolved_bot_peers"], tag
        assert "user:9999" in payload["resolved_bot_peers"], tag
        assert payload["unresolved_bot_usernames"] == [], tag
        assert payload["bot_username_patterns"] == ["hantianzun*_bot"], tag
        assert len(payload["samples"]) == 5, tag
        for s in payload["samples"]:
            assert "text_len" in s and s["text_len"] > 0
            assert "text" not in s and "preview" not in s and "raw_text" not in s

    # 全日志（含 DEBUG/INFO/WARNING 及所有衍生字段）严格零凭据/手机号/短正文泄露
    all_raw = "\n".join(m for _, m in records)
    for forbidden in (
        phone_bot_id,
        "13987654321",
        auth_bearer_secret,
        auth_basic_secret,
        compact_auth_secret,
        standalone_bearer_secret,
        kv_secret,
        "验证码554433",
        secret_session,
    ):
        assert forbidden not in all_raw, f"Leaked sensitive token in logs: {forbidden}"


@pytest.mark.asyncio
async def test_cr_c04_telethon_send_session_positional_compat_and_long_session_ttl():
    """CR-C04：TelethonSendSession 保留全部旧位置参数兼容（第 5 位为 self_user_id），且长会话缓存随实例 TTL 同步过期。"""
    acc = Account(id=1, name="大号", account_type=AccountType.USER, session_data="enc", is_active=True)
    # 按旧版 5 位置参数构造：account, client, resolved_targets, resolved_bots, self_user_id
    legacy_session = me_module.TelethonSendSession(acc, None, {}, {}, 1001)
    assert legacy_session.self_user_id == 1001
    assert isinstance(legacy_session.resolved_bot_peers, dict) and legacy_session.resolved_bot_peers == {}

    clock = {"t": 1000.0}
    me = MessageEngine(cache_clock=lambda: clock["t"])
    calls: list[str] = []

    class _SimpleEntityClient:
        async def get_entity(self, target):
            calls.append(str(target))
            return types.User(id=9999, bot=True, username="game_bot")

    client = _SimpleEntityClient()
    bf1 = await me._resolve_bot_filter(client, legacy_session, "@game_bot")
    assert bf1.resolved_peers == {("user", 9999)}
    assert calls == ["@game_bot"]

    # 同一长会话在 TTL 内命中缓存
    bf2 = await me._resolve_bot_filter(client, legacy_session, "@game_bot")
    assert bf2.resolved_peers == {("user", 9999)}
    assert calls == ["@game_bot"]

    # 同一长会话推进超 1800s 后同步过期重查，不永久绕过实例 TTL
    clock["t"] += 1801.0
    bf3 = await me._resolve_bot_filter(client, legacy_session, "@game_bot")
    assert bf3.resolved_peers == {("user", 9999)}
    assert calls == ["@game_bot", "@game_bot"]


@pytest.mark.asyncio
async def test_send_and_wait_reply_retry_keywords_p1_priority_and_late_own_reply(monkeypatch):
    """覆盖 send_and_wait_reply 的 retry_keywords 判定、同轮混合 P1 > retry 及对前置消息的迟到自证直回归因。"""
    me = MessageEngine()
    open_box_cfg = _load_guxiu_open_box_wait_reply()
    acc = Account(id=1, name="队长A", account_type=AccountType.USER, session_data="enc", is_active=True)
    group = Group(id=10, chat_id=-100999, invite_link=None)

    # 1. 古修秘匣直回占用提示 -> status="retry"
    busy_msg = SimpleNamespace(
        id=501,
        out=False,
        sender_id=9999,
        raw_text="本群正在分赃对峙中，稍等 1 分钟翻牌后再开下一匣！",
        reply_to=SimpleNamespace(reply_to_msg_id=500),
    )
    client_busy = _FlexibleReplyClient(
        me_obj=SimpleNamespace(id=1001, username="leaderA", first_name="队长A"),
        poll_batches=[[busy_msg]],
        sent_id=500,
    )
    monkeypatch.setattr(
        me_module.telethon_manager,
        "get_client",
        lambda _s: asyncio.sleep(0, result=client_busy),
    )
    res_busy = await me.send_and_wait_reply(
        acc,
        group,
        ".古修秘匣 20000",
        bot_identifier="@game_bot",
        timeout_seconds=0.4,
        poll_interval_seconds=0.05,
        reply_match_mode=open_box_cfg["reply_match_mode"],
        success_keywords=open_box_cfg["success_keywords"],
        failure_keywords=open_box_cfg["failure_keywords"],
        retry_keywords=open_box_cfg["retry_keywords"],
        human_verify_keywords=["自证", "验证码"],
    )
    assert res_busy.success is False and res_busy.status == "retry"
    assert res_busy.bot_reply_msg_id == 501

    # 2. 同轮同时存在占用直回(501)与对前置消息(498)的迟到自证直回(502) -> P1 严格优先并归因前置消息所属账号(1)
    late_hv_msg = SimpleNamespace(
        id=502,
        out=False,
        sender_id=9999,
        raw_text="请先完成 .自证 验证码！",
        reply_to=SimpleNamespace(reply_to_msg_id=498),
    )
    client_mixed = _FlexibleReplyClient(
        me_obj=SimpleNamespace(id=1001, username="leaderA", first_name="队长A"),
        poll_batches=[[busy_msg, late_hv_msg]],
        sent_id=500,
    )
    monkeypatch.setattr(
        me_module.telethon_manager,
        "get_client",
        lambda _s: asyncio.sleep(0, result=client_mixed),
    )
    res_mixed = await me.send_and_wait_reply(
        acc,
        group,
        ".古修秘匣 20000",
        bot_identifier="@game_bot",
        timeout_seconds=0.4,
        poll_interval_seconds=0.05,
        reply_match_mode=open_box_cfg["reply_match_mode"],
        success_keywords=open_box_cfg["success_keywords"],
        failure_keywords=open_box_cfg["failure_keywords"],
        retry_keywords=open_box_cfg["retry_keywords"],
        human_verify_keywords=["自证", "验证码"],
        p1_after_message_id=498,
        own_sent_msg_ids={498},
        own_sent_msg_accounts={498: 2},
        own_account_names={1: "队长A", 2: "队员B"},
    )
    assert res_mixed.success is False and res_mixed.status == "human_verify"
    assert res_mixed.bot_reply_msg_id == 502
    assert res_mixed.human_verify_account_id == 2




