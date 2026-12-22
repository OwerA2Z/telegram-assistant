import asyncio
from datetime import datetime, timezone
import importlib
from types import SimpleNamespace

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

