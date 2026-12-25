import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
import importlib
import json
from pathlib import Path
import subprocess
import sys
import time
from types import SimpleNamespace
from typing import Any
from zoneinfo import ZoneInfo

import httpx
import pytest
from loguru import logger
from sqlalchemy import create_engine, inspect, select, text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.security import get_current_admin_user
from app.db.base import Base, register_models
from app.db.session import get_db
from app.main import app
from app.models.account import Account, AccountStatus, AccountType
from app.models.admin_user import AdminUser
from app.models.group import Group
from app.models.playbook import Playbook
from app.models.playbook_manual_batch import (
    PlaybookManualBatch,
    PlaybookManualBatchStatus,
)
from app.models.playbook_quota_cooldown import PlaybookQuotaCooldown
from app.models.playbook_run import PlaybookRun, PlaybookRunStatus
from app.models.playbook_run_step import PlaybookRunStep, PlaybookStepStatus
from app.schemas.playbook import PlaybookCreate
from app.services.maintenance_state import maintenance_gate
from app.services.message_engine import InteractiveResult, MessageEngine
from app.services.playbook_quota import (
    batch_get_playbook_runtime_meta,
    clear_playbook_quota_cooldowns,
    compute_cooldown_until,
    get_active_cooldown_account_ids,
    get_playbook_quota_status,
    upsert_playbook_quota_cooldown,
)
from app.services.playbook_service import PlaybookService, _clean_wait_reply_dict
from app.services.regex_matcher import (
    RegexValidationError,
    evaluate_reply_text,
    match_regex_in_subprocess,
    test_regex_in_subprocess as run_regex_in_subprocess,
    validate_regex_pattern,
)
from app.services.template_renderer import set_runtime_app_timezone
from app.workers import scheduler as scheduler_module
from app.workers.playbook_executor import (
    PlaybookExecutor,
    PlaybookQuotaExceededError,
)

pe_module = importlib.import_module("app.workers.playbook_executor")
me_module = importlib.import_module("app.services.message_engine")
rl_module = importlib.import_module("app.workers.rate_limiter")

TEMPLATE_PATH = (
    Path(__file__).resolve().parent.parent
    / "docs"
    / "command-sets"
    / "fanren-xiuxian-template.v1.json"
)

REAL_GUXIU_EXHAUSTED_REPLY = (
    "你的主魂今日古修秘匣已打满（6/6 局），无法再开桌或加入，明日零点再来！"
)


def _load_guxiu_template() -> dict[str, Any]:
    bundle = json.loads(TEMPLATE_PATH.read_text(encoding="utf-8"))
    for pb in bundle["playbooks"]:
        if pb["code"] == "activity_guxiu_mixia":
            return json.loads(json.dumps(pb))
    raise KeyError("activity_guxiu_mixia not found")


async def _make_db(db_url: str = "sqlite+aiosqlite:///:memory:"):
    register_models()
    engine = create_async_engine(db_url)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    return engine, async_sessionmaker(engine, expire_on_commit=False)


class _TrackingSessionFactory:
    def __init__(self, inner):
        self._inner = inner
        self.active_sessions = 0

    def __call__(self):
        factory = self

        class _Ctx:
            async def __aenter__(self):
                factory.active_sessions += 1
                self._cm = factory._inner()
                return await self._cm.__aenter__()

            async def __aexit__(self, exc_type, exc, tb):
                try:
                    return await self._cm.__aexit__(exc_type, exc, tb)
                finally:
                    factory.active_sessions -= 1

        return _Ctx()


@asynccontextmanager
async def _ok_send_lock(_aid, timeout_seconds=5.0):
    yield "rlock-tok", asyncio.Event()


def _patch_no_rate_limit(monkeypatch):
    async def _allow_all(*_args, **_kwargs):
        return {"allowed": True, "reason": None, "tier": None}

    monkeypatch.setattr(rl_module.rate_limiter, "check_all", _allow_all)
    monkeypatch.setattr(pe_module.task_executor, "account_send_lock", _ok_send_lock)


async def _seed_user_group_accounts(
    sf,
    *,
    username: str = "admin",
    account_specs: list[tuple[str, list[str]]] | None = None,
):
    specs = account_specs or [
        ("主魂大号", ["大号"]),
        ("秘匣小号1", ["秘匣小号"]),
        ("秘匣小号2", ["秘匣小号"]),
        ("秘匣小号3", ["秘匣小号"]),
    ]
    async with sf() as db:
        user = AdminUser(username=username, password_hash="x", is_active=True)
        db.add(user)
        await db.flush()
        group = Group(
            owner_user_id=user.id,
            chat_id=-1002000000 - user.id,
            name="古修测试群",
            is_active=True,
        )
        db.add(group)
        await db.flush()
        accounts: list[Account] = []
        for idx, (name, tags) in enumerate(specs, start=1):
            acc = Account(
                owner_user_id=user.id,
                name=name,
                phone=f"+86138{user.id:02d}{idx:06d}",
                account_type=AccountType.USER,
                session_data=f"fake-session-{user.id}-{idx}",
                status=AccountStatus.ACTIVE,
                is_active=True,
                tags_json=json.dumps(tags, ensure_ascii=False),
            )
            db.add(acc)
            accounts.append(acc)
        await db.commit()
        return user, group, accounts


class _FakeBotMsg:
    def __init__(
        self,
        msg_id: int,
        text: str,
        *,
        sender_id: int = 99999,
        sender_username: str = "hantianzun_bot",
        reply_to_msg_id: int | None = None,
        date: datetime | None = None,
    ):
        self.id = msg_id
        self.text = text
        self.raw_text = text
        self.message = text
        self.sender_id = sender_id
        self.from_id = SimpleNamespace(user_id=sender_id)
        self.sender = SimpleNamespace(
            id=sender_id,
            bot=True,
            username=sender_username,
            first_name="韩天尊",
            last_name="",
        )
        self.reply_to = (
            SimpleNamespace(reply_to_msg_id=reply_to_msg_id, reply_to_top_id=None)
            if reply_to_msg_id is not None
            else None
        )
        self.reply_to_msg_id = reply_to_msg_id
        self.entities = []
        self.date = date or datetime.now(timezone.utc)
        self.out = False


class _FakeTelethonTransport:
    """模拟最小 Telethon 群消息流，用于真实 MessageEngine + PlaybookExecutor 集成测试。"""

    def __init__(self, *, bot_id: int = 99999, bot_username: str = "hantianzun_bot"):
        self.bot_id = bot_id
        self.bot_username = bot_username
        self.next_msg_id = 100
        self.messages: list[_FakeBotMsg] = []
        self.sent_log: list[tuple[int, str, int]] = []  # (account_id, text, sent_msg_id)
        self.on_send = None  # callable(account, text, sent_msg_id, transport) -> None
        self.on_poll = None  # callable(account, transport) -> None

    def add_bot_message(
        self,
        text: str,
        *,
        reply_to_msg_id: int | None = None,
        msg_id: int | None = None,
    ) -> _FakeBotMsg:
        mid = msg_id if msg_id is not None else self._alloc_id()
        m = _FakeBotMsg(
            mid,
            text,
            sender_id=self.bot_id,
            sender_username=self.bot_username,
            reply_to_msg_id=reply_to_msg_id,
        )
        self.messages.append(m)
        return m

    def _alloc_id(self) -> int:
        self.next_msg_id += 1
        return self.next_msg_id

    def build_client(self, account: Account):
        transport = self
        self_uid = 50000 + int(account.id)
        acc_name = account.name or f"acc{account.id}"

        class _Client:
            def is_connected(self):
                return True

            async def get_me(self):
                return SimpleNamespace(
                    id=self_uid,
                    username=f"user_{account.id}",
                    first_name=acc_name,
                    last_name="",
                    usernames=[],
                )

            async def get_entity(self, target):
                if isinstance(target, str) and "bot" in target.lower():
                    return SimpleNamespace(
                        id=transport.bot_id,
                        bot=True,
                        username=transport.bot_username,
                    )
                return SimpleNamespace(id=int(getattr(target, "id", 1001)), forum=False)

            async def get_input_entity(self, target):
                return await self.get_entity(target)

            async def send_message(self, entity, message, **kwargs):
                mid = transport._alloc_id()
                transport.sent_log.append((int(account.id), str(message), mid))
                if transport.on_send:
                    transport.on_send(account, str(message), mid, transport)
                return SimpleNamespace(id=mid)

            async def get_messages(
                self,
                entity,
                *,
                ids=None,
                limit: int = 30,
                min_id: int = 0,
                max_id: int = 0,
                reply_to: int | None = None,
            ):
                if transport.on_poll:
                    transport.on_poll(account, transport)
                if ids is not None:
                    id_list = list(ids) if isinstance(ids, (list, tuple, set)) else [ids]
                    by_id = {m.id: m for m in transport.messages}
                    return [by_id.get(i) for i in id_list]
                filtered = [
                    m
                    for m in transport.messages
                    if m.id > (min_id or 0) and (not max_id or m.id < max_id)
                ]
                filtered.sort(key=lambda m: m.id, reverse=True)
                return filtered[:limit]

            async def disconnect(self):
                return None

        return _Client()


def _install_fake_telethon(
    monkeypatch,
    transport: _FakeTelethonTransport,
    accounts: list[Account],
):
    by_session = {acc.session_data: acc for acc in accounts if acc.session_data}

    async def _fake_get_client(session_data: str, db_factory=None):
        acc = by_session[session_data]
        return transport.build_client(acc)

    async def _fake_resolve_entity(self, client, group):
        return SimpleNamespace(id=group.chat_id, forum=False)

    async def _fake_resolve_topic_id(self, client, group, entity):
        return None

    async def _fake_resolve_bot_filter(self, client, session, bot_identifier):
        return me_module.ResolvedBotFilter(
            unrestricted=False,
            raw_identifier=bot_identifier or "@hantianzun_bot",
            resolved_peers={("user", transport.bot_id)},
        )

    monkeypatch.setattr(me_module.telethon_manager, "get_client", _fake_get_client)
    monkeypatch.setattr(MessageEngine, "_resolve_entity", _fake_resolve_entity)
    monkeypatch.setattr(MessageEngine, "_resolve_topic_id", _fake_resolve_topic_id)
    monkeypatch.setattr(MessageEngine, "_resolve_bot_filter", _fake_resolve_bot_filter)


# =====================================================================
# V01: AC01 + AC03 (匹配变体、纯正则路径、防误伤、ReDoS 静态拒绝与子进程超时)
# =====================================================================


@pytest.mark.asyncio
async def test_v01_regex_variants_and_redos():
    guxiu = _load_guxiu_template()
    open_wr = guxiu["steps"][0]["wait_reply"]
    join_wr = guxiu["steps"][1]["wait_reply"]

    assert open_wr["quota_exhausted_keywords"] == ["已打满", "今日次数已满"]
    assert open_wr["quota_exhausted_scope"] == "playbook"
    assert join_wr["quota_exhausted_keywords"] == ["已打满", "今日次数已满"]
    assert join_wr["quota_exhausted_scope"] == "account"

    # 1. 原句与常见动态数字/全半角括号/空格变体均判 quota_exhausted 且不发布提取变量
    variants = [
        REAL_GUXIU_EXHAUSTED_REPLY,
        "你的主魂今日古修秘匣已打满（3/3局），明日零点再来",
        "你的主魂今日古修秘匣已打满(10/10 局)，无法加入",
        "你的主魂今日古修秘匣已打满 (6/6)",
    ]
    for sample in variants:
        for wr in (open_wr, join_wr):
            res = evaluate_reply_text(
                sample,
                extract_vars=wr.get("extract_vars"),
                required_vars=wr.get("required_vars"),
                success_keywords=wr.get("success_keywords"),
                failure_keywords=wr.get("failure_keywords"),
                human_verify_keywords=["自证", "验证码", "举报机器人"],
                quota_exhausted_keywords=wr.get("quota_exhausted_keywords"),
                quota_exhausted_regex=wr.get("quota_exhausted_regex"),
                retry_keywords=wr.get("retry_keywords"),
            )
            assert res["matched_status"] == "quota_exhausted", sample
            assert res["extracted_vars"] == {}

    # 2. 纯正则路径（无关键词）独立命中 quota_exhausted 并返回 matched_quota_regex
    pure_re_res = evaluate_reply_text(
        REAL_GUXIU_EXHAUSTED_REPLY,
        success_keywords=open_wr["success_keywords"],
        failure_keywords=open_wr["failure_keywords"],
        human_verify_keywords=["自证"],
        quota_exhausted_keywords=[],
        quota_exhausted_regex=open_wr["quota_exhausted_regex"],
    )
    assert pure_re_res["matched_status"] == "quota_exhausted"
    assert pure_re_res["matched_quota_regex"] == "今日古修秘匣已打满（6/6 局）"
    assert pure_re_res["extracted_vars"] == {}

    sub_res = await run_regex_in_subprocess(
        REAL_GUXIU_EXHAUSTED_REPLY,
        success_keywords=open_wr["success_keywords"],
        failure_keywords=open_wr["failure_keywords"],
        human_verify_keywords=["自证"],
        quota_exhausted_keywords=[],
        quota_exhausted_regex=open_wr["quota_exhausted_regex"],
    )
    assert sub_res["matched_status"] == "quota_exhausted"
    assert sub_res["matched_quota_regex"] == "今日古修秘匣已打满（6/6 局）"

    # 3. 正常开匣/入局（含第4人“参与人数已满”自动开匣）、普通失败、以及仅含“明日零点再来”的无关提示均不误判
    ok_open = evaluate_reply_text(
        "古修秘匣已发起押注 20000（1/4），等待同道共探秘匣！",
        success_keywords=open_wr["success_keywords"],
        failure_keywords=open_wr["failure_keywords"],
        quota_exhausted_keywords=open_wr["quota_exhausted_keywords"],
        quota_exhausted_regex=open_wr["quota_exhausted_regex"],
    )
    assert ok_open["matched_status"] == "success"

    ok_join = evaluate_reply_text(
        "你已加入共探秘匣（2/4）",
        extract_vars=join_wr["extract_vars"],
        success_keywords=join_wr["success_keywords"],
        failure_keywords=join_wr["failure_keywords"],
        quota_exhausted_keywords=join_wr["quota_exhausted_keywords"],
        quota_exhausted_regex=join_wr["quota_exhausted_regex"],
    )
    assert ok_join["matched_status"] == "success"
    assert ok_join["extracted_vars"].get("join_count") == "2"

    # 第4人入局时 Bot 提示“参与人数已满”属于正常开匣，不可再被 failure_keywords 误杀
    assert "已满" not in join_wr["failure_keywords"]
    fourth_join_full = evaluate_reply_text(
        "你已加入共探秘匣（4/4），参与人数已满，禁制轰开，开启分宝！",
        extract_vars=join_wr["extract_vars"],
        success_keywords=join_wr["success_keywords"],
        failure_keywords=join_wr["failure_keywords"],
        quota_exhausted_keywords=join_wr["quota_exhausted_keywords"],
        quota_exhausted_regex=join_wr["quota_exhausted_regex"],
    )
    assert fourth_join_full["matched_status"] == "success"
    assert fourth_join_full["extracted_vars"].get("join_count") == "4"
    assert fourth_join_full["extracted_vars"].get("box_opened") == "禁制轰开"

    normal_fail = evaluate_reply_text(
        "同一主魂不能重复加入同一古修秘匣",
        success_keywords=join_wr["success_keywords"],
        failure_keywords=join_wr["failure_keywords"],
        quota_exhausted_keywords=join_wr["quota_exhausted_keywords"],
        quota_exhausted_regex=join_wr["quota_exhausted_regex"],
    )
    assert normal_fail["matched_status"] == "failure"

    generic_tomorrow = evaluate_reply_text(
        "宗门签到已领奖，明日零点再来领取！",
        success_keywords=["领奖"],
        failure_keywords=open_wr["failure_keywords"],
        quota_exhausted_keywords=open_wr["quota_exhausted_keywords"],
        quota_exhausted_regex=open_wr["quota_exhausted_regex"],
    )
    assert generic_tomorrow["matched_status"] == "success"

    # 4. AC03：ReDoS 嵌套量词与非法语法静态拒绝；慢正则子进程超时强杀降级 None
    with pytest.raises(RegexValidationError):
        validate_regex_pattern("(a+)+$")
    with pytest.raises(RegexValidationError):
        validate_regex_pattern("[unclosed")

    bad_sub = await run_regex_in_subprocess(
        "aaaaaaaaaaaaaaaaaaaaaaaa!",
        quota_exhausted_regex="(a+)+$",
    )
    assert bad_sub["matched_status"] == "error"
    assert any("quota_exhausted_regex" in e for e in bad_sub["errors"])

    # 运行期子进程沙箱超时强杀降级（放开静态校验仅模拟慢回溯）
    t0 = time.monotonic()
    slow_res = await match_regex_in_subprocess(
        "a" * 30 + "!",
        "(a+)+$",
        timeout_seconds=0.15,
        allow_unsafe_nested=True,
    )
    elapsed = time.monotonic() - t0
    assert slow_res is None
    assert elapsed < 3.0


# =====================================================================
# V02: AC02 + CR-04 (P1 绝对优先、direct_or_mention 归属隔离、跨成员原地改自证)
# =====================================================================


@pytest.mark.asyncio
async def test_v02_p1_ownership_and_cross_member_recheck(monkeypatch):
    _patch_no_rate_limit(monkeypatch)
    engine, sf = await _make_db()
    try:
        user, group, accounts = await _seed_user_group_accounts(
            sf,
            account_specs=[("账号甲", ["t"]), ("账号乙", ["t"])],
        )
        acc_a, acc_b = accounts[0], accounts[1]

        # 1. 同条消息同时含 自证 + 已打满 -> P1 human_verify 优先
        transport1 = _FakeTelethonTransport()

        def _on_send_hv(account, text, mid, tr):
            tr.add_bot_message(
                f"你的主魂今日古修秘匣已打满（6/6 局），请立即发送 .自证 完成核验！",
                reply_to_msg_id=mid,
            )

        transport1.on_send = _on_send_hv
        _install_fake_telethon(monkeypatch, transport1, accounts)

        me = MessageEngine()
        res_hv = await me.send_and_wait_reply(
            acc_a,
            group,
            ".古修秘匣 20000",
            bot_identifier="@hantianzun_bot",
            timeout_seconds=1.0,
            poll_interval_seconds=0.05,
            reply_match_mode="direct_or_mention",
            human_verify_keywords=["自证", "验证码"],
            quota_exhausted_keywords=["已打满"],
        )
        assert res_hv.status == "human_verify"

        # 2. direct_or_mention 归属隔离：他人直回、仅点名他人、无归属广播均忽略不误触
        transport2 = _FakeTelethonTransport()

        def _on_send_others(account, text, mid, tr):
            # 回复别人的消息 (reply_to_msg_id = 1 并非本号发出)
            tr.add_bot_message(REAL_GUXIU_EXHAUSTED_REPLY, reply_to_msg_id=1)
            # 仅点名他人
            tr.add_bot_message("@someone_else " + REAL_GUXIU_EXHAUSTED_REPLY, reply_to_msg_id=None)
            # 无归属广播
            tr.add_bot_message(REAL_GUXIU_EXHAUSTED_REPLY, reply_to_msg_id=None)

        transport2.on_send = _on_send_others
        _install_fake_telethon(monkeypatch, transport2, accounts)

        res_iso = await me.send_and_wait_reply(
            acc_a,
            group,
            ".古修秘匣 20000",
            bot_identifier="@hantianzun_bot",
            timeout_seconds=0.25,
            poll_interval_seconds=0.05,
            reply_match_mode="direct_or_mention",
            human_verify_keywords=["自证"],
            quota_exhausted_keywords=["已打满"],
        )
        assert res_iso.status == "timeout"

        # 3. CR-04：成员 A 命中 account 级次数已满后继续执行成员 B；B 等待期间把 A 原先已满消息编辑为 .自证
        transport3 = _FakeTelethonTransport()
        a_reply_holder: dict[str, Any] = {"msg": None, "edited": False}

        def _on_send_cross(account, text, mid, tr):
            if account.id == acc_a.id:
                a_reply_holder["msg"] = tr.add_bot_message(
                    REAL_GUXIU_EXHAUSTED_REPLY, reply_to_msg_id=mid
                )
            elif account.id == acc_b.id:
                # B 发出命令后暂时无直接回复，在首次轮询时原地编辑 A 的消息为 .自证
                pass

        def _on_poll_cross(account, tr):
            if account.id == acc_b.id and a_reply_holder["msg"] is not None and not a_reply_holder["edited"]:
                a_reply_holder["edited"] = True
                a_reply_holder["msg"].text = "检测到异常行为，请发送 .自证 完成验证！"
                a_reply_holder["msg"].raw_text = a_reply_holder["msg"].text
                a_reply_holder["msg"].message = a_reply_holder["msg"].text

        transport3.on_send = _on_send_cross
        transport3.on_poll = _on_poll_cross
        _install_fake_telethon(monkeypatch, transport3, accounts)

        async with sf() as db:
            pb = await PlaybookService.create(
                db,
                owner_user_id=user.id,
                sync_scheduler=False,
                code="pb_cr04_recheck",
                name="CR04跨成员重查",
                group_id=group.id,
                bot_identifier="@hantianzun_bot",
                trigger_type="manual",
                roles={
                    "members": {
                        "selector": {"mode": "explicit", "account_ids": [acc_a.id, acc_b.id]},
                        "min_count": 2,
                    }
                },
                steps=[
                    {
                        "id": "join",
                        "type": "send_command",
                        "target_role": "members",
                        "execution_mode": "sequential",
                        "command": ".共探秘匣",
                        "min_success": 1,
                        "wait_reply": {
                            "timeout_seconds": 1.0,
                            "poll_interval_seconds": 0.05,
                            "reply_match_mode": "direct_or_mention",
                            "success_keywords": ["加入"],
                            "quota_exhausted_keywords": ["已打满"],
                            "quota_exhausted_scope": "account",
                        },
                    }
                ],
                on_failure_steps=[],
            )
            await db.commit()

        executor = PlaybookExecutor()
        executor.set_db_factory(sf)
        run = await executor.trigger_run(
            playbook_id=pb.id,
            owner_user_id=user.id,
            db_factory=sf,
            wait_completion=True,
            enforce_rate_limit_check=False,
        )
        assert run is not None
        async with sf() as db:
            run_row = await db.get(PlaybookRun, run.id)
            a_row = await db.get(Account, acc_a.id)
            b_row = await db.get(Account, acc_b.id)
            assert run_row.status == PlaybookRunStatus.HUMAN_PAUSED
            # 精准停用原发送者账号 A，不误停观察者 B
            assert a_row.is_active is False
            assert b_row.is_active is True
    finally:
        await engine.dispose()


# =====================================================================
# V03: AC04 + AC05 + CR-03 (古修模板 playbook/account 双层 + 清理双路径)
# =====================================================================


@pytest.mark.asyncio
async def test_v03_guxiu_playbook_and_account_scope_and_cleanup(monkeypatch):
    set_runtime_app_timezone("Asia/Shanghai")
    _patch_no_rate_limit(monkeypatch)
    engine, sf = await _make_db()
    try:
        user, group, accounts = await _seed_user_group_accounts(sf)
        leader, m1, m2, m3 = accounts

        guxiu_def = _load_guxiu_template()
        # 缩短测试超时与延迟以提速，保留真实模板匹配规则与结构
        guxiu_def["steps"][0].pop("pre_send_command", None)
        guxiu_def["steps"][0].pop("pre_send_delay_seconds", None)
        guxiu_def["steps"][0]["wait_reply"]["timeout_seconds"] = 1.0
        guxiu_def["steps"][0]["wait_reply"]["poll_interval_seconds"] = 0.05
        guxiu_def["steps"][1]["delay_between_members"] = [0.0, 0.0]
        guxiu_def["steps"][1]["wait_reply"]["timeout_seconds"] = 1.0
        guxiu_def["steps"][1]["wait_reply"]["poll_interval_seconds"] = 0.05
        # 仅测前两步即可完整验证开匣与成员入局，剩余步在测试里不触发或直接结束
        guxiu_def["steps"] = guxiu_def["steps"][:2]

        async with sf() as db:
            pb = await PlaybookService.create(
                db,
                owner_user_id=user.id,
                sync_scheduler=False,
                group_id=group.id,
                bot_identifier="@hantianzun_bot",
                **guxiu_def,
            )
            await db.commit()

        # --- Case 1: open_box (scope=playbook) 收到次数已满 -> 单轮立即终止，members_join 发 0 次，不计 completed ---
        tr1 = _FakeTelethonTransport()

        def _on_send_open_full(account, text, mid, tr):
            tr.add_bot_message(REAL_GUXIU_EXHAUSTED_REPLY, reply_to_msg_id=mid)

        tr1.on_send = _on_send_open_full
        _install_fake_telethon(monkeypatch, tr1, accounts)

        executor = PlaybookExecutor()
        executor.set_db_factory(sf)
        fixed_now = datetime(2026, 12, 25, 10, 0, tzinfo=ZoneInfo("Asia/Shanghai")).astimezone(
            timezone.utc
        )
        monkeypatch.setattr(executor, "_now_wall", lambda: fixed_now)

        run1 = await executor.trigger_run(
            playbook_id=pb.id,
            owner_user_id=user.id,
            db_factory=sf,
            wait_completion=True,
            enforce_rate_limit_check=False,
        )
        assert len(tr1.sent_log) == 1
        assert tr1.sent_log[0][0] == leader.id
        assert ".古修秘匣 20000" in tr1.sent_log[0][1]

        async with sf() as db:
            r1 = await db.get(PlaybookRun, run1.id)
            assert r1.status == PlaybookRunStatus.QUOTA_EXHAUSTED
            steps1 = (
                await db.execute(select(PlaybookRunStep).where(PlaybookRunStep.run_id == run1.id))
            ).scalars().all()
            assert len(steps1) == 1
            assert steps1[0].status == PlaybookStepStatus.QUOTA_EXHAUSTED
            pb_fresh = await db.get(Playbook, pb.id)
            qs = await get_playbook_quota_status(db, pb_fresh, now=fixed_now)
            assert qs.completed_count == 0
            assert qs.external_cooldown_active is True
            assert qs.is_exhausted is True
            assert qs.cooldown_until == datetime(
                2026, 12, 26, 0, 0, tzinfo=ZoneInfo("Asia/Shanghai")
            )
            # 清除冷却以便进入 Case 2
            cleared = await clear_playbook_quota_cooldowns(
                db, owner_user_id=user.id, playbook_id=pb.id
            )
            assert cleared == 1
            await db.commit()

        # --- Case 2: members_join (scope=account, min_success=2, 3 个小号): 1 人打满补位成功 + 下轮自动排除 ---
        tr2 = _FakeTelethonTransport()

        def _on_send_one_member_full(account, text, mid, tr):
            if account.id == leader.id:
                tr.add_bot_message("古修秘匣已发起（1/4）", reply_to_msg_id=mid)
            elif account.id == m1.id:
                tr.add_bot_message(REAL_GUXIU_EXHAUSTED_REPLY, reply_to_msg_id=mid)
            else:
                tr.add_bot_message("成功加入共探秘匣（2/4）", reply_to_msg_id=mid)

        tr2.on_send = _on_send_one_member_full
        _install_fake_telethon(monkeypatch, tr2, accounts)

        run2 = await executor.trigger_run(
            playbook_id=pb.id,
            owner_user_id=user.id,
            db_factory=sf,
            wait_completion=True,
            enforce_rate_limit_check=False,
        )
        async with sf() as db:
            r2 = await db.get(PlaybookRun, run2.id)
            assert r2.status == PlaybookRunStatus.COMPLETED
            pb_fresh = await db.get(Playbook, pb.id)
            qs2 = await get_playbook_quota_status(db, pb_fresh, now=fixed_now)
            # 3 个小号冷了 1 个还剩 2 个 >= min_count(2)，绝不全局阻断！
            assert qs2.external_cooldown_active is False
            assert qs2.is_exhausted is False
            assert qs2.cooled_account_count == 1
            assert qs2.cooled_account_ids == [m1.id]

        # 下一轮应自动排除 m1，仅用 m2 与 m3；让 m2 也打满 -> 剩 1 人 < 2 硬停！
        tr3 = _FakeTelethonTransport()

        def _on_send_second_member_full(account, text, mid, tr):
            if account.id == leader.id:
                tr.add_bot_message("古修秘匣已发起（1/4）", reply_to_msg_id=mid)
            elif account.id == m2.id:
                tr.add_bot_message(REAL_GUXIU_EXHAUSTED_REPLY, reply_to_msg_id=mid)
            else:
                tr.add_bot_message("成功加入共探秘匣（2/4）", reply_to_msg_id=mid)

        tr3.on_send = _on_send_second_member_full
        _install_fake_telethon(monkeypatch, tr3, accounts)

        run3 = await executor.trigger_run(
            playbook_id=pb.id,
            owner_user_id=user.id,
            db_factory=sf,
            wait_completion=True,
            enforce_rate_limit_check=False,
        )
        sent_member_ids_r3 = [aid for aid, _, _ in tr3.sent_log if aid != leader.id]
        # m1 已被冷却排除，m2 打满后仅剩 m3 不足 min_success=2，立即中止，绝不向 m3 浪费指令！
        assert m1.id not in sent_member_ids_r3
        assert sent_member_ids_r3 == [m2.id]

        async with sf() as db:
            r3 = await db.get(PlaybookRun, run3.id)
            assert r3.status == PlaybookRunStatus.QUOTA_EXHAUSTED
            pb_fresh = await db.get(Playbook, pb.id)
            qs3 = await get_playbook_quota_status(db, pb_fresh, now=fixed_now)
            # m1+m2 冷却后只剩 1 个小号 < min_count(2)，全链路一致判满！
            assert qs3.external_cooldown_active is True
            assert qs3.is_exhausted is True
            assert qs3.cooled_account_ids == sorted([m1.id, m2.id])

        # --- Case 3: CR-03 含非空 on_failure_steps 双路径（主流程打满跳过清理 vs 清理首次打满冒泡） ---
        async with sf() as db:
            pb_clean = await PlaybookService.create(
                db,
                owner_user_id=user.id,
                sync_scheduler=False,
                code="pb_cleanup_dual",
                name="清理双路径测试",
                group_id=group.id,
                bot_identifier="@hantianzun_bot",
                trigger_type="manual",
                roles={
                    "leader": {
                        "selector": {"mode": "explicit", "account_ids": [leader.id]},
                        "min_count": 1,
                    }
                },
                steps=[
                    {
                        "id": "main_step",
                        "type": "send_command",
                        "target_role": "leader",
                        "execution_mode": "single",
                        "command": ".主命令",
                        "wait_reply": {
                            "timeout_seconds": 1.0,
                            "poll_interval_seconds": 0.05,
                            "success_keywords": ["成功"],
                            "failure_keywords": ["普通失败"],
                            "quota_exhausted_keywords": ["已打满"],
                            "quota_exhausted_scope": "playbook",
                        },
                    }
                ],
                on_failure_steps=[
                    {
                        "id": "cleanup_1",
                        "type": "send_command",
                        "target_role": "leader",
                        "execution_mode": "single",
                        "command": ".清理一步",
                        "wait_reply": {
                            "timeout_seconds": 1.0,
                            "poll_interval_seconds": 0.05,
                            "success_keywords": ["已清理"],
                            "quota_exhausted_keywords": ["已打满"],
                            "quota_exhausted_scope": "playbook",
                        },
                    },
                    {
                        "id": "cleanup_2",
                        "type": "send_command",
                        "target_role": "leader",
                        "execution_mode": "single",
                        "command": ".清理二步",
                    },
                ],
            )
            await db.commit()

        # Path (a): 主流程命中 quota_exhausted -> 跳过 on_failure_steps（发送 0 次）
        tr_c1 = _FakeTelethonTransport()
        tr_c1.on_send = lambda acc, txt, mid, tr: tr.add_bot_message(
            REAL_GUXIU_EXHAUSTED_REPLY, reply_to_msg_id=mid
        )
        _install_fake_telethon(monkeypatch, tr_c1, accounts)

        rc1 = await executor.trigger_run(
            playbook_id=pb_clean.id,
            owner_user_id=user.id,
            db_factory=sf,
            wait_completion=True,
            enforce_rate_limit_check=False,
        )
        assert [cmd for _, cmd, _ in tr_c1.sent_log] == [".主命令"]
        async with sf() as db:
            assert (await db.get(PlaybookRun, rc1.id)).status == PlaybookRunStatus.QUOTA_EXHAUSTED
            await clear_playbook_quota_cooldowns(db, owner_user_id=user.id, playbook_id=pb_clean.id)
            await db.commit()

        # Path (b): 主流程普通失败 -> 清理第 1 步首次命中 quota_exhausted -> 清理第 2 步发送 0 次，Run 冒泡 quota_exhausted
        tr_c2 = _FakeTelethonTransport()

        def _on_send_cleanup_full(acc, txt, mid, tr):
            if txt == ".主命令":
                tr.add_bot_message("普通失败，开局未成", reply_to_msg_id=mid)
            elif txt == ".清理一步":
                tr.add_bot_message(REAL_GUXIU_EXHAUSTED_REPLY, reply_to_msg_id=mid)

        tr_c2.on_send = _on_send_cleanup_full
        _install_fake_telethon(monkeypatch, tr_c2, accounts)

        rc2 = await executor.trigger_run(
            playbook_id=pb_clean.id,
            owner_user_id=user.id,
            db_factory=sf,
            wait_completion=True,
            enforce_rate_limit_check=False,
        )
        assert [cmd for _, cmd, _ in tr_c2.sent_log] == [".主命令", ".清理一步"]
        async with sf() as db:
            assert (await db.get(PlaybookRun, rc2.id)).status == PlaybookRunStatus.QUOTA_EXHAUSTED
            pb_c_fresh = await db.get(Playbook, pb_clean.id)
            qs_c = await get_playbook_quota_status(db, pb_c_fresh, now=fixed_now)
            assert qs_c.external_cooldown_active is True
            await clear_playbook_quota_cooldowns(db, owner_user_id=user.id, playbook_id=pb_clean.id)
            await db.commit()

        # Path (c): 清理第 1 步命中 human_verify -> 仍优先于 quota_exhausted 收敛为 HUMAN_PAUSED
        tr_c3 = _FakeTelethonTransport()

        def _on_send_cleanup_hv(acc, txt, mid, tr):
            if txt == ".主命令":
                tr.add_bot_message("普通失败", reply_to_msg_id=mid)
            elif txt == ".清理一步":
                tr.add_bot_message("请发送 .自证 核验（已打满）", reply_to_msg_id=mid)

        tr_c3.on_send = _on_send_cleanup_hv
        _install_fake_telethon(monkeypatch, tr_c3, accounts)

        rc3 = await executor.trigger_run(
            playbook_id=pb_clean.id,
            owner_user_id=user.id,
            db_factory=sf,
            wait_completion=True,
            enforce_rate_limit_check=False,
        )
        async with sf() as db:
            assert (await db.get(PlaybookRun, rc3.id)).status == PlaybookRunStatus.HUMAN_PAUSED
    finally:
        await engine.dispose()


# =====================================================================
# V03 + V05 + V06: CR-02 共享候选池确定性反例全链路一致性与恢复
# =====================================================================


@pytest.mark.asyncio
async def test_v03_v05_shared_pool_counterexample_full_chain(monkeypatch):
    """
    CR-02 共享候选池反例：
    角色一 [A, B] (limit=1, min_count=1)，角色二 [B, C] (min_count=2)，仅 A 冷却。
    验证单查、批查、统计、next_run_at、默认 run-now、定时 skipped_quota、运行期短事务 1、
    以及清除 A / 跨零点恢复与非冷却缺员（含 limit 截断缺员）全部一致。
    """
    set_runtime_app_timezone("Asia/Shanghai")
    tz = ZoneInfo("Asia/Shanghai")
    _patch_no_rate_limit(monkeypatch)
    engine, sf = await _make_db()
    try:
        user, group, accounts = await _seed_user_group_accounts(
            sf,
            account_specs=[("账号A", ["p"]), ("账号B", ["p"]), ("账号C", ["p"])],
        )
        acc_a, acc_b, acc_c = accounts

        async with sf() as db:
            pb = await PlaybookService.create(
                db,
                owner_user_id=user.id,
                sync_scheduler=False,
                code="pb_shared_pool_cr02",
                name="共享候选池反例",
                group_id=group.id,
                trigger_type="interval",
                trigger_config={"seconds": 3600},
                quota_period="daily",
                quota_max_runs=6,
                roles={
                    "role1": {
                        "selector": {
                            "mode": "explicit",
                            "account_ids": [acc_a.id, acc_b.id],
                            "limit": 1,
                        },
                        "min_count": 1,
                    },
                    "role2": {
                        "selector": {
                            "mode": "explicit",
                            "account_ids": [acc_b.id, acc_c.id],
                        },
                        "min_count": 2,
                    },
                },
                steps=[{"id": "w", "type": "wait", "mode": "fixed", "duration_seconds": 0}],
                on_failure_steps=[],
            )
            now_tz = datetime(2026, 12, 25, 14, 0, tzinfo=tz)
            now_utc = now_tz.astimezone(timezone.utc)
            cd_until = compute_cooldown_until(now=now_utc)
            assert cd_until == datetime(2026, 12, 26, 0, 0, tzinfo=tz)
            await upsert_playbook_quota_cooldown(
                db,
                owner_user_id=user.id,
                playbook_id=pb.id,
                scope_type="account",
                account_id=acc_a.id,
                triggered_account_id=acc_a.id,
                triggered_step_id="s1",
                triggered_run_id=None,
                cooldown_until=cd_until,
                reason="账号A已打满",
            )
            await db.commit()

        # 1. 单查、批查、统计、next_run_at 全部一致判满
        async with sf() as db:
            pb_db = await db.get(Playbook, pb.id)
            qs_single = await get_playbook_quota_status(db, pb_db, now=now_utc)
            assert qs_single.external_cooldown_active is True
            assert qs_single.is_exhausted is True
            assert qs_single.cooldown_until == datetime(2026, 12, 26, 0, 0, tzinfo=tz)
            assert qs_single.next_reset_at == datetime(2026, 12, 26, 0, 0, tzinfo=tz)
            assert qs_single.cooled_account_ids == [acc_a.id]

            meta_map = await batch_get_playbook_runtime_meta(db, [pb_db], now=now_utc)
            qs_batch = meta_map[pb.id].quota_status
            assert qs_batch.external_cooldown_active is True
            assert qs_batch.is_exhausted is True
            assert qs_batch.next_reset_at == qs_single.next_reset_at

            stats = await PlaybookService.get_stats(db, user.id, now=now_utc)
            assert stats.quota_exhausted_playbooks == 1

            nrt = scheduler_module.get_playbook_next_run_at(
                pb_db, quota_status=qs_single, now=now_utc
            )
            assert nrt is not None and nrt >= datetime(2026, 12, 26, 0, 0, tzinfo=tz)

        # 2. 默认手动 trigger_run 抛出 PlaybookQuotaExceededError 且零新增 Run
        executor = PlaybookExecutor()
        executor.set_db_factory(sf)
        monkeypatch.setattr(executor, "_now_wall", lambda: now_utc)
        with pytest.raises(PlaybookQuotaExceededError):
            await executor.trigger_run(
                playbook_id=pb.id,
                owner_user_id=user.id,
                db_factory=sf,
                enforce_quota_check=True,
                ignore_quota_check=False,
                enforce_rate_limit_check=False,
            )

        # 3. 定时 _execute_playbook 记 skipped_quota 且零新增 Run
        monkeypatch.setattr(pe_module, "playbook_executor", executor)
        await scheduler_module._execute_playbook(pb.id, db_factory=sf)
        async with sf() as db:
            pb_after_sched = await db.get(Playbook, pb.id)
            assert pb_after_sched.last_schedule_status == "skipped_quota"
            runs = (await db.execute(select(PlaybookRun))).scalars().all()
            assert len(runs) == 0

        # 4. 运行期 _execute_run 短事务 1（绕过发射前预检，但未强推）复用全角色重放收敛为 QUOTA_EXHAUSTED
        run_rt = await executor.trigger_run(
            playbook_id=pb.id,
            owner_user_id=user.id,
            db_factory=sf,
            wait_completion=True,
            enforce_quota_check=False,
            ignore_quota_check=False,
            enforce_rate_limit_check=False,
        )
        async with sf() as db:
            assert (await db.get(PlaybookRun, run_rt.id)).status == PlaybookRunStatus.QUOTA_EXHAUSTED

        # 5. 跨零点自动恢复
        after_midnight_utc = datetime(2026, 12, 26, 0, 0, tzinfo=tz).astimezone(timezone.utc)
        async with sf() as db:
            pb_db = await db.get(Playbook, pb.id)
            qs_after = await get_playbook_quota_status(db, pb_db, now=after_midnight_utc)
            assert qs_after.external_cooldown_active is False
            assert qs_after.is_exhausted is False
            assert qs_after.cooled_account_count == 0

        # 6. 手动清除 A 冷却后即刻恢复
        async with sf() as db:
            cleared = await clear_playbook_quota_cooldowns(
                db, owner_user_id=user.id, playbook_id=pb.id, account_id=acc_a.id
            )
            assert cleared == 1
            await db.commit()
            pb_db = await db.get(Playbook, pb.id)
            qs_cleared = await get_playbook_quota_status(db, pb_db, now=now_utc)
            assert qs_cleared.external_cooldown_active is False
            assert qs_cleared.is_exhausted is False

        # 7. 非冷却本身缺员（角色二另设 limit=1 但 min_count=2）绝不误判为冷却满额
        async with sf() as db:
            pb_impossible = await PlaybookService.create(
                db,
                owner_user_id=user.id,
                sync_scheduler=False,
                code="pb_non_cooldown_short",
                name="本身缺员测试",
                group_id=group.id,
                trigger_type="manual",
                roles={
                    "role1": {
                        "selector": {
                            "mode": "explicit",
                            "account_ids": [acc_a.id, acc_b.id],
                            "limit": 1,
                        },
                        "min_count": 1,
                    },
                    "role2": {
                        "selector": {
                            "mode": "explicit",
                            "account_ids": [acc_b.id, acc_c.id],
                            "limit": 1,
                        },
                        "min_count": 2,
                    },
                },
                steps=[{"id": "w", "type": "wait", "mode": "fixed", "duration_seconds": 0}],
                on_failure_steps=[],
            )
            await upsert_playbook_quota_cooldown(
                db,
                owner_user_id=user.id,
                playbook_id=pb_impossible.id,
                scope_type="account",
                account_id=acc_a.id,
                triggered_account_id=acc_a.id,
                triggered_step_id="s1",
                triggered_run_id=None,
                cooldown_until=cd_until,
                reason="账号A已打满",
            )
            await db.commit()
            qs_imp = await get_playbook_quota_status(db, pb_impossible, now=now_utc)
            assert qs_imp.external_cooldown_active is False
            assert qs_imp.is_exhausted is False

        run_imp = await executor.trigger_run(
            playbook_id=pb_impossible.id,
            owner_user_id=user.id,
            db_factory=sf,
            wait_completion=True,
            enforce_quota_check=False,
            ignore_quota_check=False,
            enforce_rate_limit_check=False,
        )
        async with sf() as db:
            assert (await db.get(PlaybookRun, run_imp.id)).status == PlaybookRunStatus.FAILED
    finally:
        await engine.dispose()


# =====================================================================
# V04: AC06 + CR-03 (手动循环批次主流程与清理阶段零等待硬停)
# =====================================================================


@pytest.mark.asyncio
async def test_v04_manual_batch_hard_stop_main_and_cleanup(monkeypatch):
    maintenance_gate.reset_for_tests()
    _patch_no_rate_limit(monkeypatch)
    engine, sf = await _make_db()
    try:
        user, group, accounts = await _seed_user_group_accounts(
            sf, account_specs=[("大号", ["leader"])]
        )
        leader = accounts[0]

        async with sf() as db:
            pb_main = await PlaybookService.create(
                db,
                owner_user_id=user.id,
                sync_scheduler=False,
                code="pb_batch_main_qe",
                name="批次主流程硬停",
                group_id=group.id,
                bot_identifier="@hantianzun_bot",
                trigger_type="manual",
                roles={
                    "leader": {
                        "selector": {"mode": "explicit", "account_ids": [leader.id]},
                        "min_count": 1,
                    }
                },
                steps=[
                    {
                        "id": "open",
                        "type": "send_command",
                        "target_role": "leader",
                        "execution_mode": "single",
                        "command": ".古修秘匣 20000",
                        "wait_reply": {
                            "timeout_seconds": 1.0,
                            "poll_interval_seconds": 0.05,
                            "success_keywords": ["古修秘匣"],
                            "quota_exhausted_keywords": ["已打满"],
                            "quota_exhausted_scope": "playbook",
                        },
                    }
                ],
                on_failure_steps=[],
            )
            pb_clean = await PlaybookService.create(
                db,
                owner_user_id=user.id,
                sync_scheduler=False,
                code="pb_batch_clean_qe",
                name="批次清理硬停",
                group_id=group.id,
                bot_identifier="@hantianzun_bot",
                trigger_type="manual",
                roles={
                    "leader": {
                        "selector": {"mode": "explicit", "account_ids": [leader.id]},
                        "min_count": 1,
                    }
                },
                steps=[
                    {
                        "id": "main",
                        "type": "send_command",
                        "target_role": "leader",
                        "execution_mode": "single",
                        "command": ".主指令",
                        "wait_reply": {
                            "timeout_seconds": 1.0,
                            "poll_interval_seconds": 0.05,
                            "failure_keywords": ["普通失败"],
                        },
                    }
                ],
                on_failure_steps=[
                    {
                        "id": "cleanup_1",
                        "type": "send_command",
                        "target_role": "leader",
                        "execution_mode": "single",
                        "command": ".清理指令",
                        "wait_reply": {
                            "timeout_seconds": 1.0,
                            "poll_interval_seconds": 0.05,
                            "quota_exhausted_keywords": ["已打满"],
                            "quota_exhausted_scope": "playbook",
                        },
                    }
                ],
            )
            await db.commit()

        # Path 1: 主流程首轮打满（continue_on_error=True 且 ignore_quota_check=True 仍零等待硬停）
        tr1 = _FakeTelethonTransport()
        tr1.on_send = lambda acc, txt, mid, tr: tr.add_bot_message(
            REAL_GUXIU_EXHAUSTED_REPLY, reply_to_msg_id=mid
        )
        _install_fake_telethon(monkeypatch, tr1, accounts)

        executor = PlaybookExecutor()
        executor.set_db_factory(sf)
        t0 = time.monotonic()
        res1 = await executor.start_manual_batch(
            playbook_id=pb_main.id,
            owner_user_id=user.id,
            db_factory=sf,
            loop_count=3,
            interval_seconds=120,
            continue_on_error=True,
            ignore_quota_check=True,
            enforce_rate_limit_check=False,
            wait_completion=True,
        )
        elapsed1 = time.monotonic() - t0
        assert res1 is not None
        batch1, _ = res1
        assert elapsed1 < 2.0
        async with sf() as db:
            b1 = await db.get(PlaybookManualBatch, batch1.id)
            assert b1.status == PlaybookManualBatchStatus.QUOTA_STOPPED
            assert b1.failed_rounds == 0
            assert "次数已满" in (b1.stop_reason or "")
            runs1 = (
                await db.execute(
                    select(PlaybookRun).where(PlaybookRun.manual_batch_id == batch1.id)
                )
            ).scalars().all()
            assert len(runs1) == 1
            assert runs1[0].status == PlaybookRunStatus.QUOTA_EXHAUSTED

        # Path 2: 清理阶段首次打满 -> 同样零等待硬停
        tr2 = _FakeTelethonTransport()

        def _on_send_clean(acc, txt, mid, tr):
            if txt == ".主指令":
                tr.add_bot_message("普通失败", reply_to_msg_id=mid)
            else:
                tr.add_bot_message(REAL_GUXIU_EXHAUSTED_REPLY, reply_to_msg_id=mid)

        tr2.on_send = _on_send_clean
        _install_fake_telethon(monkeypatch, tr2, accounts)

        t1 = time.monotonic()
        res2 = await executor.start_manual_batch(
            playbook_id=pb_clean.id,
            owner_user_id=user.id,
            db_factory=sf,
            loop_count=3,
            interval_seconds=120,
            continue_on_error=True,
            ignore_quota_check=True,
            enforce_rate_limit_check=False,
            wait_completion=True,
        )
        elapsed2 = time.monotonic() - t1
        assert res2 is not None
        batch2, _ = res2
        assert elapsed2 < 2.0
        async with sf() as db:
            b2 = await db.get(PlaybookManualBatch, batch2.id)
            assert b2.status == PlaybookManualBatchStatus.QUOTA_STOPPED
            runs2 = (
                await db.execute(
                    select(PlaybookRun).where(PlaybookRun.manual_batch_id == batch2.id)
                )
            ).scalars().all()
            assert len(runs2) == 1
            assert runs2[0].status == PlaybookRunStatus.QUOTA_EXHAUSTED
    finally:
        await engine.dispose()


# =====================================================================
# V05: AC07 + CR-01 (5 组时区与周期配额边界)
# =====================================================================


@pytest.mark.asyncio
async def test_v05_timezone_and_schedule_boundaries():
    engine, sf = await _make_db()
    try:
        user, group, accounts = await _seed_user_group_accounts(
            sf, account_specs=[("A", ["t"])]
        )

        # 1. quota_reset_time="04:00" 在 01:00 与 05:00 触发 -> 外部冷却恒定截止次日 00:00:00
        set_runtime_app_timezone("Asia/Shanghai")
        sh = ZoneInfo("Asia/Shanghai")
        t_0100 = datetime(2026, 12, 25, 1, 0, tzinfo=sh)
        t_0500 = datetime(2026, 12, 25, 5, 0, tzinfo=sh)
        assert compute_cooldown_until(now=t_0100) == datetime(2026, 12, 26, 0, 0, tzinfo=sh)
        assert compute_cooldown_until(now=t_0500) == datetime(2026, 12, 26, 0, 0, tzinfo=sh)

        # 精确 00:00:00 触发 -> 截止次日 00:00:00
        t_0000 = datetime(2026, 12, 25, 0, 0, tzinfo=sh)
        assert compute_cooldown_until(now=t_0000) == datetime(2026, 12, 26, 0, 0, tzinfo=sh)

        async with sf() as db:
            pb_0400 = await PlaybookService.create(
                db,
                owner_user_id=user.id,
                sync_scheduler=False,
                code="pb_tz_0400",
                name="04点重置剧本",
                group_id=group.id,
                trigger_type="cron",
                trigger_config={"hour": "1,5,10", "minute": "0"},
                quota_period="daily",
                quota_max_runs=6,
                quota_reset_time="04:00",
                roles={"a": {"selector": {"mode": "explicit", "account_ids": [accounts[0].id]}, "min_count": 1}},
                steps=[{"id": "w", "type": "wait", "mode": "fixed", "duration_seconds": 0}],
            )
            cd_0100 = compute_cooldown_until(now=t_0100)
            await upsert_playbook_quota_cooldown(
                db,
                owner_user_id=user.id,
                playbook_id=pb_0400.id,
                scope_type="playbook",
                account_id=None,
                triggered_account_id=accounts[0].id,
                triggered_step_id="s",
                triggered_run_id=None,
                cooldown_until=cd_0100,
                reason="01:00 打满",
            )
            await db.commit()

            # 当天 04:30 仍在外部冷却期（绝不在当天 04:00 提前解禁）
            qs_0430 = await get_playbook_quota_status(
                db, pb_0400, now=datetime(2026, 12, 25, 4, 30, tzinfo=sh)
            )
            assert qs_0430.is_exhausted is True
            assert qs_0430.external_cooldown_active is True
            assert qs_0430.next_reset_at == datetime(2026, 12, 26, 0, 0, tzinfo=sh)

            # 次日 00:00:00 等值边界立即恢复
            qs_eq = await get_playbook_quota_status(
                db, pb_0400, now=datetime(2026, 12, 26, 0, 0, tzinfo=sh)
            )
            assert qs_eq.is_exhausted is False
            assert qs_eq.external_cooldown_active is False

        # 2. quota_period="none" 冷却拦截与次日零点恢复
        async with sf() as db:
            pb_none = await PlaybookService.create(
                db,
                owner_user_id=user.id,
                sync_scheduler=False,
                code="pb_tz_none",
                name="无本地配额",
                group_id=group.id,
                trigger_type="cron",
                trigger_config={"hour": "10", "minute": "0"},
                quota_period="none",
                roles={"a": {"selector": {"mode": "explicit", "account_ids": [accounts[0].id]}, "min_count": 1}},
                steps=[{"id": "w", "type": "wait", "mode": "fixed", "duration_seconds": 0}],
            )
            await upsert_playbook_quota_cooldown(
                db,
                owner_user_id=user.id,
                playbook_id=pb_none.id,
                scope_type="playbook",
                account_id=None,
                triggered_account_id=accounts[0].id,
                triggered_step_id="s",
                triggered_run_id=None,
                cooldown_until=compute_cooldown_until(now=t_0500),
                reason="none 模式打满",
            )
            await db.commit()
            qs_none = await get_playbook_quota_status(db, pb_none, now=t_0500)
            assert qs_none.is_exhausted is True
            assert qs_none.external_cooldown_active is True
            assert qs_none.next_reset_at == datetime(2026, 12, 26, 0, 0, tzinfo=sh)
            nrt_none = scheduler_module.get_playbook_next_run_at(
                pb_none, quota_status=qs_none, now=t_0500
            )
            assert nrt_none == datetime(2026, 12, 26, 10, 0, tzinfo=sh)

        # 3. quota_period="weekly" 未满 (1/5) vs 已满 (5/5)
        async with sf() as db:
            pb_wk = await PlaybookService.create(
                db,
                owner_user_id=user.id,
                sync_scheduler=False,
                code="pb_tz_weekly",
                name="周配额测试",
                group_id=group.id,
                trigger_type="cron",
                trigger_config={"hour": "10", "minute": "0"},
                quota_period="weekly",
                quota_max_runs=5,
                quota_reset_time="00:00",
                quota_week_start_day=1,
                roles={"a": {"selector": {"mode": "explicit", "account_ids": [accounts[0].id]}, "min_count": 1}},
                steps=[{"id": "w", "type": "wait", "mode": "fixed", "duration_seconds": 0}],
            )
            # 2026-12-23 是周三；下周一重置为 2026-12-28 00:00
            wed = datetime(2026, 12, 23, 9, 0, tzinfo=sh)
            db.add(
                PlaybookRun(
                    playbook_id=pb_wk.id,
                    owner_user_id=user.id,
                    snapshot_json="{}",
                    status=PlaybookRunStatus.COMPLETED,
                    created_at=wed.astimezone(timezone.utc).replace(tzinfo=None),
                )
            )
            await upsert_playbook_quota_cooldown(
                db,
                owner_user_id=user.id,
                playbook_id=pb_wk.id,
                scope_type="playbook",
                account_id=None,
                triggered_account_id=accounts[0].id,
                triggered_step_id="s",
                triggered_run_id=None,
                cooldown_until=compute_cooldown_until(now=wed),
                reason="周配额未满但今日打满",
            )
            await db.commit()

            qs_wk_part = await get_playbook_quota_status(db, pb_wk, now=wed)
            assert qs_wk_part.used_count == 1
            assert qs_wk_part.is_exhausted is True
            # CR-01：周配额未满时 next_reset_at 与 next_run_at 必须为次日零点后（绝不拖至下周一！）
            assert qs_wk_part.next_reset_at == datetime(2026, 12, 24, 0, 0, tzinfo=sh)
            nrt_wk_part = scheduler_module.get_playbook_next_run_at(
                pb_wk, quota_status=qs_wk_part, now=wed
            )
            assert nrt_wk_part == datetime(2026, 12, 24, 10, 0, tzinfo=sh)

            # 补满 4 次达到 5/5 -> next_reset_at 应取 max(window_end=12-28, cooldown_until=12-24) = 12-28
            for _ in range(4):
                db.add(
                    PlaybookRun(
                        playbook_id=pb_wk.id,
                        owner_user_id=user.id,
                        snapshot_json="{}",
                        status=PlaybookRunStatus.COMPLETED,
                        created_at=wed.astimezone(timezone.utc).replace(tzinfo=None),
                    )
                )
            await db.commit()
            qs_wk_full = await get_playbook_quota_status(db, pb_wk, now=wed)
            assert qs_wk_full.used_count == 5
            assert qs_wk_full.next_reset_at == datetime(2026, 12, 28, 0, 0, tzinfo=sh)

        # 5. 非本机时区（America/New_York）：实际放行与 next_run_at 均无时区漂移
        set_runtime_app_timezone("America/New_York")
        ny = ZoneInfo("America/New_York")
        ny_now = datetime(2026, 12, 25, 22, 30, tzinfo=ny)
        ny_until = compute_cooldown_until(now=ny_now)
        assert ny_until == datetime(2026, 12, 26, 0, 0, tzinfo=ny)
        async with sf() as db:
            pb_ny = await PlaybookService.create(
                db,
                owner_user_id=user.id,
                sync_scheduler=False,
                code="pb_tz_ny",
                name="纽约时区测试",
                group_id=group.id,
                trigger_type="cron",
                trigger_config={"hour": "1", "minute": "0"},
                quota_period="none",
                roles={"a": {"selector": {"mode": "explicit", "account_ids": [accounts[0].id]}, "min_count": 1}},
                steps=[{"id": "w", "type": "wait", "mode": "fixed", "duration_seconds": 0}],
            )
            await upsert_playbook_quota_cooldown(
                db,
                owner_user_id=user.id,
                playbook_id=pb_ny.id,
                scope_type="playbook",
                account_id=None,
                triggered_account_id=accounts[0].id,
                triggered_step_id="s",
                triggered_run_id=None,
                cooldown_until=ny_until,
                reason="纽约打满",
            )
            await db.commit()
            qs_ny = await get_playbook_quota_status(db, pb_ny, now=ny_now)
            assert qs_ny.is_exhausted is True
            assert qs_ny.cooldown_until == datetime(2026, 12, 26, 0, 0, tzinfo=ny)
            nrt_ny = scheduler_module.get_playbook_next_run_at(pb_ny, quota_status=qs_ny, now=ny_now)
            assert nrt_ny == datetime(2026, 12, 26, 1, 0, tzinfo=ny)
            qs_ny_done = await get_playbook_quota_status(
                db, pb_ny, now=datetime(2026, 12, 26, 0, 0, tzinfo=ny)
            )
            assert qs_ny_done.is_exhausted is False
    finally:
        set_runtime_app_timezone("Asia/Shanghai")
        await engine.dispose()


# =====================================================================
# V06: AC08 (API run-now 拦截/强推、clear-quota-cooldown、越权隔离、审计与并发交错)
# =====================================================================


@pytest.mark.asyncio
async def test_v06_api_clear_cooldown_auth_and_race(monkeypatch):
    set_runtime_app_timezone("Asia/Shanghai")
    _patch_no_rate_limit(monkeypatch)
    engine, sf = await _make_db()
    audit_logs: list[str] = []
    sink_id = logger.add(
        lambda m: audit_logs.append(str(m)),
        filter=lambda r: bool(r["extra"].get("audit")),
    )
    try:
        user_a, group_a, accs_a = await _seed_user_group_accounts(
            sf,
            username="owner_a",
            account_specs=[("A1", ["t"]), ("A2", ["t"]), ("A3", ["t"])],
        )
        user_b, _, _ = await _seed_user_group_accounts(
            sf, username="owner_b", account_specs=[("B1", ["t"])]
        )

        async with sf() as db:
            pb = await PlaybookService.create(
                db,
                owner_user_id=user_a.id,
                sync_scheduler=False,
                code="pb_api_cd",
                name="API冷却测试",
                group_id=group_a.id,
                trigger_type="manual",
                roles={
                    "role1": {
                        "selector": {
                            "mode": "explicit",
                            "account_ids": [accs_a[0].id, accs_a[1].id],
                            "limit": 1,
                        },
                        "min_count": 1,
                    },
                    "role2": {
                        "selector": {
                            "mode": "explicit",
                            "account_ids": [accs_a[1].id, accs_a[2].id],
                        },
                        "min_count": 2,
                    },
                },
                steps=[{"id": "w", "type": "wait", "mode": "fixed", "duration_seconds": 0}],
            )
            await upsert_playbook_quota_cooldown(
                db,
                owner_user_id=user_a.id,
                playbook_id=pb.id,
                scope_type="account",
                account_id=accs_a[0].id,
                triggered_account_id=accs_a[0].id,
                triggered_step_id="s",
                triggered_run_id=None,
                cooldown_until=compute_cooldown_until(),
                reason="A1 今日打满",
            )
            await db.commit()

        active_user_holder = {"user": user_a}

        async def _override_db():
            async with sf() as s:
                try:
                    yield s
                    await s.commit()
                except Exception:
                    await s.rollback()
                    raise

        app.dependency_overrides[get_db] = _override_db
        app.dependency_overrides[get_current_admin_user] = lambda: active_user_holder["user"]

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            # 1. 默认 run-now 被拦截返回 quota_blocked=True
            r_block = await client.post(f"/api/playbooks/{pb.id}/run-now", json={})
            body_block = r_block.json()
            assert body_block["success"] is False
            assert body_block["data"]["quota_blocked"] is True
            assert body_block["data"]["quota_status"]["external_cooldown_active"] is True

            # 2. 越权管理员 B 调用 clear-quota-cooldown 返回 Playbook not found 且零删除
            active_user_holder["user"] = user_b
            r_unauth = await client.post(f"/api/playbooks/{pb.id}/clear-quota-cooldown", json={})
            assert r_unauth.json()["success"] is False
            assert "not found" in r_unauth.json()["message"].lower()

            # 3. 严格整数校验：非 int account_id 被 422 拒绝
            active_user_holder["user"] = user_a
            r_bad_int = await client.post(
                f"/api/playbooks/{pb.id}/clear-quota-cooldown",
                json={"account_id": "1"},
            )
            assert r_bad_int.status_code == 422

            # 4. 忽略配额强推放行
            r_force = await client.post(
                f"/api/playbooks/{pb.id}/run-now",
                json={"ignore_quota_check": True, "ignore_rate_limit_check": True},
            )
            assert r_force.json()["success"] is True
            # 等待后台 run 完成
            await asyncio.sleep(0.2)

            # 5. 按 account_id 清除 A1 冷却 -> 共享池即刻恢复 + 产出 [AUDIT] 日志
            r_clear = await client.post(
                f"/api/playbooks/{pb.id}/clear-quota-cooldown",
                json={"account_id": accs_a[0].id},
            )
            b_clear = r_clear.json()
            assert b_clear["success"] is True
            assert b_clear["data"]["cleared_count"] == 1
            assert b_clear["data"]["playbook"]["quota_status"]["external_cooldown_active"] is False
            assert b_clear["data"]["playbook"]["quota_status"]["is_exhausted"] is False
            assert any("[AUDIT]" in line and f"playbook_id={pb.id}" in line for line in audit_logs)

            # 6. 并发交错执行 clear-quota-cooldown 与 trigger_run（触发锁串行无竞态，严验业务结果与 Run 数量）
            async with sf() as db:
                before_race_runs = len((await db.execute(select(PlaybookRun))).scalars().all())
                await upsert_playbook_quota_cooldown(
                    db,
                    owner_user_id=user_a.id,
                    playbook_id=pb.id,
                    scope_type="playbook",
                    account_id=None,
                    triggered_account_id=accs_a[0].id,
                    triggered_step_id="s",
                    triggered_run_id=None,
                    cooldown_until=compute_cooldown_until(),
                    reason="并发交错测试",
                )
                await db.commit()

            async def _call_clear():
                return await client.post(f"/api/playbooks/{pb.id}/clear-quota-cooldown", json={})

            async def _call_run():
                return await client.post(
                    f"/api/playbooks/{pb.id}/run-now",
                    json={"ignore_rate_limit_check": True},
                )

            c_resp, r_resp = await asyncio.gather(_call_clear(), _call_run())
            assert c_resp.status_code == 200 and c_resp.json()["success"] is True
            assert r_resp.status_code == 200
            r_body = r_resp.json()
            await asyncio.sleep(0.2)
            async with sf() as db:
                after_race_runs = len((await db.execute(select(PlaybookRun))).scalars().all())
            if r_body["success"] is True:
                assert r_body["data"]["run_id"] > 0
                assert after_race_runs == before_race_runs + 1
            else:
                assert r_body["data"]["quota_blocked"] is True
                assert after_race_runs == before_race_runs
    finally:
        logger.remove(sink_id)
        app.dependency_overrides.clear()
        await engine.dispose()


# =====================================================================
# V07: AC09 + AC10 (旧剧本字节一致、非法配置拒、零在途 Session、回滚原子、迁移与并发 UPSERT)
# =====================================================================


@pytest.mark.asyncio
async def test_v07_compat_session_rollback_migration_and_concurrent_upsert(
    monkeypatch, tmp_path: Path
):
    _patch_no_rate_limit(monkeypatch)

    # 1. 旧剧本未启用新字段序列化 100% 字节一致
    legacy_wr = {
        "timeout_seconds": 15.0,
        "poll_interval_seconds": 1.0,
        "extract_vars": {"x": "(\\d+)"},
        "required_vars": ["x"],
        "success_keywords": ["成功"],
        "failure_keywords": ["失败"],
    }
    cleaned_legacy = _clean_wait_reply_dict(legacy_wr)
    assert cleaned_legacy == legacy_wr
    assert "quota_exhausted_keywords" not in cleaned_legacy
    assert "quota_exhausted_regex" not in cleaned_legacy
    assert "quota_exhausted_scope" not in cleaned_legacy

    # 2. 非法配置持久化前全部拒绝
    bad_payloads = [
        # 错放步骤顶层
        {
            "id": "s1",
            "type": "send_command",
            "target_role": "a",
            "command": ".x",
            "quota_exhausted_keywords": ["已打满"],
        },
        # 空白项
        {
            "id": "s1",
            "type": "send_command",
            "target_role": "a",
            "command": ".x",
            "wait_reply": {"quota_exhausted_keywords": ["   "]},
        },
        # 未启用时残留 scope
        {
            "id": "s1",
            "type": "send_command",
            "target_role": "a",
            "command": ".x",
            "wait_reply": {"quota_exhausted_scope": "account"},
        },
        # 非字符串项
        {
            "id": "s1",
            "type": "send_command",
            "target_role": "a",
            "command": ".x",
            "wait_reply": {"quota_exhausted_keywords": [123]},
        },
    ]
    for bad_step in bad_payloads:
        with pytest.raises(ValueError):
            PlaybookCreate(
                code="bad_pb",
                name="Bad",
                roles={"a": {"selector": {"mode": "by_tags", "required_tags": ["t"]}, "min_count": 1}},
                steps=[bad_step],
            )
        with pytest.raises(ValueError):
            PlaybookService.validate_playbook_config(
                code="bad_pb",
                trigger_type="manual",
                trigger_config="{}",
                roles={"a": {"selector": {"mode": "by_tags", "required_tags": ["t"]}, "min_count": 1}},
                steps=[bad_step],
                on_failure_steps=[],
            )

    # 3. _TrackingSessionFactory 验证 I/O 与子进程期间活跃 DB Session 恒为 0
    engine, raw_sf = await _make_db()
    try:
        tsf = _TrackingSessionFactory(raw_sf)
        user, group, accounts = await _seed_user_group_accounts(
            raw_sf, account_specs=[("大号", ["t"])]
        )
        async with raw_sf() as db:
            pb = await PlaybookService.create(
                db,
                owner_user_id=user.id,
                sync_scheduler=False,
                code="pb_zero_sess",
                name="零在途会话",
                group_id=group.id,
                bot_identifier="@hantianzun_bot",
                trigger_type="manual",
                roles={
                    "a": {
                        "selector": {"mode": "explicit", "account_ids": [accounts[0].id]},
                        "min_count": 1,
                    }
                },
                steps=[
                    {
                        "id": "open",
                        "type": "send_command",
                        "target_role": "a",
                        "execution_mode": "single",
                        "command": ".古修秘匣 20000",
                        "wait_reply": {
                            "timeout_seconds": 1.0,
                            "poll_interval_seconds": 0.05,
                            "quota_exhausted_regex": "今日[^。\\n]{0,40}已打满\\s*[（(]\\s*(\\d+)\\s*/\\s*(\\d+)\\s*局?\\s*[)）]",
                            "quota_exhausted_scope": "playbook",
                        },
                    }
                ],
            )
            await db.commit()

        observed_active_during_io: list[int] = []
        observed_active_during_subprocess: list[int] = []
        real_match_sub = me_module.match_regex_in_subprocess

        async def _spy_match_regex_in_subprocess(*args, **kwargs):
            observed_active_during_subprocess.append(tsf.active_sessions)
            res = await real_match_sub(*args, **kwargs)
            observed_active_during_subprocess.append(tsf.active_sessions)
            return res

        monkeypatch.setattr(me_module, "match_regex_in_subprocess", _spy_match_regex_in_subprocess)
        tr = _FakeTelethonTransport()

        def _on_send_check_sess(acc, txt, mid, transport):
            observed_active_during_io.append(tsf.active_sessions)
            transport.add_bot_message(REAL_GUXIU_EXHAUSTED_REPLY, reply_to_msg_id=mid)

        tr.on_send = _on_send_check_sess
        _install_fake_telethon(monkeypatch, tr, accounts)

        executor = PlaybookExecutor()
        executor.set_db_factory(tsf)
        run = await executor.trigger_run(
            playbook_id=pb.id,
            owner_user_id=user.id,
            db_factory=tsf,
            wait_completion=True,
            enforce_rate_limit_check=False,
        )
        assert observed_active_during_io == [0]
        assert observed_active_during_subprocess == [0, 0]
        async with raw_sf() as db:
            assert (await db.get(PlaybookRun, run.id)).status == PlaybookRunStatus.QUOTA_EXHAUSTED

        # 4. 短事务提交失败回滚：步骤与冷却均无半条残留
        async with raw_sf() as db:
            await clear_playbook_quota_cooldowns(db, owner_user_id=user.id, playbook_id=pb.id)
            await db.commit()

        with pytest.raises(RuntimeError, match="simulated commit failure"):
            async with raw_sf() as db:
                step_row = PlaybookRunStep(
                    run_id=run.id,
                    step_index=99,
                    step_id="rollback_probe",
                    step_type="send_command",
                    phase="main",
                    status=PlaybookStepStatus.QUOTA_EXHAUSTED,
                )
                db.add(step_row)
                await upsert_playbook_quota_cooldown(
                    db,
                    owner_user_id=user.id,
                    playbook_id=pb.id,
                    scope_type="playbook",
                    account_id=None,
                    triggered_account_id=accounts[0].id,
                    triggered_step_id="rollback_probe",
                    triggered_run_id=run.id,
                    cooldown_until=compute_cooldown_until(),
                    reason="应随回滚清除",
                )
                raise RuntimeError("simulated commit failure")

        async with raw_sf() as db:
            cd_rows = (
                await db.execute(
                    select(PlaybookQuotaCooldown).where(
                        PlaybookQuotaCooldown.playbook_id == pb.id
                    )
                )
            ).scalars().all()
            probe_steps = (
                await db.execute(
                    select(PlaybookRunStep).where(
                        PlaybookRunStep.step_id == "rollback_probe"
                    )
                )
            ).scalars().all()
            assert cd_rows == []
            assert probe_steps == []
    finally:
        await engine.dispose()

    # 5. 并发首次 UPSERT（独立文件 SQLite 双会话并发写同 (playbook_id, scope_key)）
    file_db = tmp_path / "concurrent_upsert.db"
    c_engine, c_sf = await _make_db(f"sqlite+aiosqlite:///{file_db}")
    try:
        u, g, accs = await _seed_user_group_accounts(c_sf, account_specs=[("C1", ["t"])])
        async with c_sf() as db:
            pb_c = await PlaybookService.create(
                db,
                owner_user_id=u.id,
                sync_scheduler=False,
                code="pb_conc_upsert",
                name="并发UPSERT",
                group_id=g.id,
                trigger_type="manual",
                roles={"a": {"selector": {"mode": "explicit", "account_ids": [accs[0].id]}, "min_count": 1}},
                steps=[{"id": "w", "type": "wait", "mode": "fixed", "duration_seconds": 0}],
            )
            await db.commit()

        t_early = datetime(2026, 12, 26, 0, 0, tzinfo=timezone.utc)
        t_late = datetime(2026, 12, 27, 0, 0, tzinfo=timezone.utc)

        async def _do_upsert(until_dt: datetime, tag: str):
            async with c_sf() as db:
                await upsert_playbook_quota_cooldown(
                    db,
                    owner_user_id=u.id,
                    playbook_id=pb_c.id,
                    scope_type="playbook",
                    account_id=None,
                    triggered_account_id=accs[0].id,
                    triggered_step_id=tag,
                    triggered_run_id=None,
                    cooldown_until=until_dt,
                    reason=tag,
                )
                await db.commit()

        await asyncio.gather(_do_upsert(t_early, "w1"), _do_upsert(t_late, "w2"))
        # 再以更早时间写入一次，验证单调不倒退
        await _do_upsert(t_early, "w3_earlier")

        async with c_sf() as db:
            rows = (
                await db.execute(
                    select(PlaybookQuotaCooldown).where(
                        PlaybookQuotaCooldown.playbook_id == pb_c.id
                    )
                )
            ).scalars().all()
            assert len(rows) == 1
            stored_until = rows[0].cooldown_until
            if stored_until.tzinfo is None:
                stored_until = stored_until.replace(tzinfo=timezone.utc)
            assert stored_until == t_late
    finally:
        await c_engine.dispose()

    # 6. AC10: Alembic 唯一 head + upgrade/downgrade/upgrade 幂等
    repo_root = Path(__file__).resolve().parents[1]
    mig_db = tmp_path / "mig_quota_cooldowns.db"
    async_url = f"sqlite+aiosqlite:///{mig_db}"
    sync_url = f"sqlite:///{mig_db}"
    alembic_bin = Path(sys.executable).parent / "alembic"
    env = {"PATH": str(Path(sys.executable).parent) + ":/usr/bin:/bin", "DATABASE_URL": async_url}

    def _run_alembic(*args: str):
        return subprocess.run(
            [str(alembic_bin), *args],
            cwd=str(repo_root),
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )

    init_eng = create_engine(sync_url)
    try:
        register_models()
        with init_eng.begin() as conn:
            Base.metadata.create_all(conn)
    finally:
        init_eng.dispose()

    heads = _run_alembic("heads")
    assert heads.returncode == 0, heads.stderr
    head_ids = [line.split()[0].strip() for line in heads.stdout.splitlines() if line.strip()]
    assert len(head_ids) == 1, f"Alembic 必须保持唯一 head，实际: {head_ids}"
    expected_head = head_ids[0]
    assert len(expected_head) <= 32

    up1 = _run_alembic("upgrade", "head")
    assert up1.returncode == 0, up1.stderr
    eng = create_engine(sync_url)
    try:
        with eng.connect() as conn:
            assert conn.execute(text("SELECT version_num FROM alembic_version")).scalar() == expected_head
            assert "playbook_quota_cooldowns" in set(inspect(conn).get_table_names())
    finally:
        eng.dispose()

    down1 = _run_alembic("downgrade", "20261224_tpl_manual_batch")
    assert down1.returncode == 0, down1.stderr
    eng = create_engine(sync_url)
    try:
        with eng.connect() as conn:
            assert conn.execute(text("SELECT version_num FROM alembic_version")).scalar() == "20261224_tpl_manual_batch"
            assert "playbook_quota_cooldowns" not in set(inspect(conn).get_table_names())
    finally:
        eng.dispose()

    up2 = _run_alembic("upgrade", "head")
    assert up2.returncode == 0, up2.stderr
    eng = create_engine(sync_url)
    try:
        with eng.connect() as conn:
            assert "playbook_quota_cooldowns" in set(inspect(conn).get_table_names())
    finally:
        eng.dispose()


@pytest.mark.asyncio
async def test_v03_random_order_frozen_and_task_set_error_preserved(monkeypatch):
    """复审 R3 补充：验证 selection_order='random' 单次对照仅洗牌一次复用，以及停用任务集合不被误归为冷却。"""
    import app.services.playbook_quota as pq_module
    from app.models.task_set import TaskSet
    from app.models.task_set_account import TaskSetAccount

    set_runtime_app_timezone("Asia/Shanghai")
    engine, sf = await _make_db()
    try:
        user, group, accounts = await _seed_user_group_accounts(
            sf,
            account_specs=[("R1", ["pool"]), ("R2", ["pool"]), ("R3", ["pool"])],
        )
        acc_a, acc_b, acc_c = accounts

        shuffle_calls = {"count": 0}
        real_shuffle = pq_module.random.shuffle

        def _counting_shuffle(seq):
            shuffle_calls["count"] += 1
            # 固定置为 [A, B] / [B, C] 确定性顺序验证单次调用复用
            seq.sort()

        monkeypatch.setattr(pq_module.random, "shuffle", _counting_shuffle)

        async with sf() as db:
            pb_rand = await PlaybookService.create(
                db,
                owner_user_id=user.id,
                sync_scheduler=False,
                code="pb_rand_frozen",
                name="随机冻结顺序测试",
                group_id=group.id,
                trigger_type="manual",
                roles={
                    "r1": {
                        "selector": {
                            "mode": "explicit",
                            "account_ids": [acc_a.id, acc_b.id],
                            "limit": 1,
                            "selection_order": "random",
                        },
                        "min_count": 1,
                    },
                    "r2": {
                        "selector": {
                            "mode": "explicit",
                            "account_ids": [acc_b.id, acc_c.id],
                            "selection_order": "random",
                        },
                        "min_count": 2,
                    },
                },
                steps=[{"id": "w", "type": "wait", "mode": "fixed", "duration_seconds": 0}],
            )
            await upsert_playbook_quota_cooldown(
                db,
                owner_user_id=user.id,
                playbook_id=pb_rand.id,
                scope_type="account",
                account_id=acc_a.id,
                triggered_account_id=acc_a.id,
                triggered_step_id="s",
                triggered_run_id=None,
                cooldown_until=compute_cooldown_until(),
                reason="A 冷却",
            )
            await db.commit()

            qs = await get_playbook_quota_status(db, pb_rand)
            assert qs.external_cooldown_active is True
            # 2 个 random 角色在一次对照（含 Pass 1 + Pass 2）中各仅洗牌 1 次，合计 2 次（绝不重洗）
            assert shuffle_calls["count"] == 2

            # 停用 TaskSet 即使同剧本存在账号级冷却也不得被误判为冷却满额（保留原 TaskSetSelectorError）
            ts = TaskSet(
                owner_user_id=user.id,
                group_id=group.id,
                name="已停用集合",
                is_active=True,
            )
            db.add(ts)
            await db.flush()
            db.add(TaskSetAccount(task_set_id=ts.id, account_id=acc_a.id, is_active=True))
            await db.flush()
            pb_ts = await PlaybookService.create(
                db,
                owner_user_id=user.id,
                sync_scheduler=False,
                code="pb_inactive_ts",
                name="停用集合保护",
                group_id=group.id,
                trigger_type="manual",
                roles={
                    "ts_role": {
                        "selector": {"mode": "by_task_set", "task_set_id": ts.id},
                        "min_count": 1,
                    }
                },
                steps=[{"id": "w", "type": "wait", "mode": "fixed", "duration_seconds": 0}],
            )
            ts.is_active = False
            await upsert_playbook_quota_cooldown(
                db,
                owner_user_id=user.id,
                playbook_id=pb_ts.id,
                scope_type="account",
                account_id=acc_a.id,
                triggered_account_id=acc_a.id,
                triggered_step_id="s",
                triggered_run_id=None,
                cooldown_until=compute_cooldown_until(),
                reason="A 冷却",
            )
            await db.commit()

            qs_ts = await get_playbook_quota_status(db, pb_ts)
            assert qs_ts.external_cooldown_active is False
            assert qs_ts.is_exhausted is False
    finally:
        monkeypatch.setattr(pq_module.random, "shuffle", real_shuffle)
        await engine.dispose()


# =====================================================================
# R2 复审退修专项回归：CR-C01 / CR-C02 / CR-C03 / CR-C04 / CR-C06 全覆盖
# =====================================================================


@pytest.mark.asyncio
async def test_cr_c01_mixed_broadcast_ownership_zero_cooldown(monkeypatch):
    """CR-C01：direct_or_mention + allow_broadcast_keywords 下无归属混合广播（含次数已满文案）严禁误冷当前账号，且保持正常广播成功语义。"""
    _patch_no_rate_limit(monkeypatch)
    engine, sf = await _make_db()
    try:
        user, group, accounts = await _seed_user_group_accounts(
            sf, account_specs=[("队员1", ["m"])]
        )
        acc = accounts[0]
        me = MessageEngine()

        mixed_text = "禁制轰开！某道友今日古修秘匣已打满（6/6 局），明日零点再来！"

        # 1. 关键词 + 正则同配：无归属混合广播按 allow_broadcast_keywords 走正常 success，绝不判 quota_exhausted
        tr1 = _FakeTelethonTransport()
        tr1.on_send = lambda a, txt, mid, tr: tr.add_bot_message(mixed_text, reply_to_msg_id=None)
        _install_fake_telethon(monkeypatch, tr1, accounts)
        res1 = await me.send_and_wait_reply(
            acc,
            group,
            ".共探秘匣",
            bot_identifier="@hantianzun_bot",
            timeout_seconds=0.5,
            poll_interval_seconds=0.05,
            reply_match_mode="direct_or_mention",
            allow_broadcast_keywords=["禁制轰开"],
            success_keywords=["禁制轰开"],
            quota_exhausted_keywords=["已打满", "今日次数已满"],
            quota_exhausted_regex="今日[^。\\n]{0,40}已打满\\s*[（(]\\s*(\\d+)\\s*/\\s*(\\d+)\\s*局?\\s*[)）]",
        )
        assert res1.status == "success"
        assert res1.matched_via_broadcast is True

        # 2. 纯正则路径同样严禁由无归属广播触发
        tr2 = _FakeTelethonTransport()
        tr2.on_send = lambda a, txt, mid, tr: tr.add_bot_message(mixed_text, reply_to_msg_id=None)
        _install_fake_telethon(monkeypatch, tr2, accounts)
        res2 = await me.send_and_wait_reply(
            acc,
            group,
            ".共探秘匣",
            bot_identifier="@hantianzun_bot",
            timeout_seconds=0.5,
            poll_interval_seconds=0.05,
            reply_match_mode="direct_or_mention",
            allow_broadcast_keywords=["禁制轰开"],
            success_keywords=["禁制轰开"],
            quota_exhausted_keywords=[],
            quota_exhausted_regex="今日[^。\\n]{0,40}已打满\\s*[（(]\\s*(\\d+)\\s*/\\s*(\\d+)\\s*局?\\s*[)）]",
        )
        assert res2.status == "success"

        # 3. 真实执行器端到端：混合广播下写入 0 条冷却记录
        async with sf() as db:
            pb = await PlaybookService.create(
                db,
                owner_user_id=user.id,
                sync_scheduler=False,
                code="pb_cr_c01_bcast",
                name="混合广播零冷却",
                group_id=group.id,
                bot_identifier="@hantianzun_bot",
                trigger_type="manual",
                roles={"m": {"selector": {"mode": "explicit", "account_ids": [acc.id]}, "min_count": 1}},
                steps=[
                    {
                        "id": "members_join",
                        "type": "send_command",
                        "target_role": "m",
                        "execution_mode": "sequential",
                        "command": ".共探秘匣",
                        "wait_reply": {
                            "timeout_seconds": 0.6,
                            "poll_interval_seconds": 0.05,
                            "reply_match_mode": "direct_or_mention",
                            "allow_broadcast_keywords": ["禁制轰开"],
                            "success_keywords": ["禁制轰开"],
                            "quota_exhausted_keywords": ["已打满"],
                            "quota_exhausted_regex": "今日[^。\\n]{0,40}已打满\\s*[（(]\\s*(\\d+)\\s*/\\s*(\\d+)\\s*局?\\s*[)）]",
                            "quota_exhausted_scope": "account",
                        },
                    }
                ],
            )
            await db.commit()

        tr3 = _FakeTelethonTransport()
        tr3.on_send = lambda a, txt, mid, tr: tr.add_bot_message(mixed_text, reply_to_msg_id=None)
        _install_fake_telethon(monkeypatch, tr3, accounts)
        executor = PlaybookExecutor()
        executor.set_db_factory(sf)
        run = await executor.trigger_run(
            playbook_id=pb.id,
            owner_user_id=user.id,
            db_factory=sf,
            wait_completion=True,
            enforce_rate_limit_check=False,
        )
        async with sf() as db:
            assert (await db.get(PlaybookRun, run.id)).status == PlaybookRunStatus.COMPLETED
            cds = (await db.execute(select(PlaybookQuotaCooldown))).scalars().all()
            assert cds == []
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr_c02_pre_watch_rechecks_previous_member_exhausted_msg_edited_to_p1(monkeypatch):
    """CR-C02：成员 A 命中 account 级次数已满后，成员 B 在前置唤醒等待（pre_watch）期间 A 原消息改自证 -> 精准只停 A，且 B 正式命令发 0 次。"""
    _patch_no_rate_limit(monkeypatch)
    engine, sf = await _make_db()
    try:
        user, group, accounts = await _seed_user_group_accounts(
            sf, account_specs=[("账号甲", ["m"]), ("账号乙", ["m"])]
        )
        acc_a, acc_b = accounts
        tr = _FakeTelethonTransport()
        state: dict[str, Any] = {"a_reply": None, "edited": False}

        def _on_send(account, text, mid, transport):
            if account.id == acc_a.id and text == ".共探秘匣":
                state["a_reply"] = transport.add_bot_message(
                    REAL_GUXIU_EXHAUSTED_REPLY, reply_to_msg_id=mid
                )

        def _on_poll(account, transport):
            # 成员 B 发出唤醒词 "1" 后进入 pre_watch，在第一次轮询时原地编辑 A 的已满消息为 .自证
            if (
                account.id == acc_b.id
                and state["a_reply"] is not None
                and not state["edited"]
            ):
                state["edited"] = True
                state["a_reply"].text = "请发送 .自证 完成人机核验！"
                state["a_reply"].raw_text = state["a_reply"].text
                state["a_reply"].message = state["a_reply"].text

        tr.on_send = _on_send
        tr.on_poll = _on_poll
        _install_fake_telethon(monkeypatch, tr, accounts)

        async with sf() as db:
            pb = await PlaybookService.create(
                db,
                owner_user_id=user.id,
                sync_scheduler=False,
                code="pb_cr_c02_pre_watch",
                name="前置唤醒跨成员P1重查",
                group_id=group.id,
                bot_identifier="@hantianzun_bot",
                trigger_type="manual",
                roles={
                    "members": {
                        "selector": {"mode": "explicit", "account_ids": [acc_a.id, acc_b.id]},
                        "min_count": 2,
                    }
                },
                steps=[
                    {
                        "id": "join_with_pre",
                        "type": "send_command",
                        "target_role": "members",
                        "execution_mode": "sequential",
                        "pre_send_command": "1",
                        "pre_send_delay_seconds": 0.25,
                        "command": ".共探秘匣",
                        "min_success": 1,
                        "wait_reply": {
                            "timeout_seconds": 1.0,
                            "poll_interval_seconds": 0.05,
                            "reply_match_mode": "direct_or_mention",
                            "success_keywords": ["加入"],
                            "quota_exhausted_keywords": ["已打满"],
                            "quota_exhausted_scope": "account",
                        },
                    }
                ],
            )
            await db.commit()

        executor = PlaybookExecutor()
        executor.set_db_factory(sf)
        run = await executor.trigger_run(
            playbook_id=pb.id,
            owner_user_id=user.id,
            db_factory=sf,
            wait_completion=True,
            enforce_rate_limit_check=False,
        )
        b_formal_sends = [
            cmd for aid, cmd, _ in tr.sent_log if aid == acc_b.id and cmd == ".共探秘匣"
        ]
        assert b_formal_sends == [], f"B 正式命令应发送 0 次，实际: {tr.sent_log}"
        async with sf() as db:
            assert (await db.get(PlaybookRun, run.id)).status == PlaybookRunStatus.HUMAN_PAUSED
            assert (await db.get(Account, acc_a.id)).is_active is False
            assert (await db.get(Account, acc_b.id)).is_active is True
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr_c03_sqlite_fk_off_delete_and_id_reuse_tenant_isolation():
    """CR-C03：SQLite 外键关闭下，剧本/账号删除后同/异租户重建复用 ID 绝不继承旧冷却或跨租户泄漏。"""
    from app.services.account_service import AccountService

    set_runtime_app_timezone("Asia/Shanghai")
    engine, sf = await _make_db()
    try:
        user_a, grp_a, accs_a = await _seed_user_group_accounts(
            sf, username="tenant_a", account_specs=[("A1", ["t"]), ("A2", ["t"])]
        )
        user_b, grp_b, accs_b = await _seed_user_group_accounts(
            sf, username="tenant_b", account_specs=[("B1", ["t"])]
        )

        # 确认测试 SQLite 连接默认外键关闭（复现生产 SQLite 条件）
        async with sf() as db:
            fk_on = (await db.execute(text("PRAGMA foreign_keys"))).scalar()
            assert fk_on == 0

        # 1. 租户 A 创建剧本并写冷却 -> 删除剧本 -> 同租户与跨租户复用原 ID 均零残留
        async with sf() as db:
            pb_a = await PlaybookService.create(
                db,
                owner_user_id=user_a.id,
                sync_scheduler=False,
                code="pb_del_reuse",
                name="待删剧本",
                group_id=grp_a.id,
                trigger_type="manual",
                roles={"a": {"selector": {"mode": "explicit", "account_ids": [accs_a[0].id]}, "min_count": 1}},
                steps=[{"id": "w", "type": "wait", "mode": "fixed", "duration_seconds": 0}],
            )
            reused_pb_id = pb_a.id
            await upsert_playbook_quota_cooldown(
                db,
                owner_user_id=user_a.id,
                playbook_id=reused_pb_id,
                scope_type="playbook",
                account_id=None,
                triggered_account_id=accs_a[0].id,
                triggered_step_id="s1",
                triggered_run_id=None,
                cooldown_until=compute_cooldown_until(),
                reason="租户A机密冷却原因",
            )
            await db.commit()

        async with sf() as db:
            deleted = await PlaybookService.delete(db, reused_pb_id, user_a.id)
            assert deleted is True
            await db.commit()
            leftovers = (
                await db.execute(
                    select(PlaybookQuotaCooldown).where(
                        PlaybookQuotaCooldown.playbook_id == reused_pb_id
                    )
                )
            ).scalars().all()
            assert leftovers == []

        # 跨租户 B 显式复用同 playbook_id，并再人为注入一条脏旧租户 A 冷却行验证读写层 owner_user_id 双保险
        async with sf() as db:
            pb_b = Playbook(
                id=reused_pb_id,
                owner_user_id=user_b.id,
                code="pb_b_reused",
                name="租户B复用ID剧本",
                group_id=grp_b.id,
                trigger_type="manual",
                trigger_config="{}",
                roles_json=json.dumps(
                    {"b": {"selector": {"mode": "explicit", "account_ids": [accs_b[0].id]}, "min_count": 1}}
                ),
                steps_json=json.dumps([{"id": "w", "type": "wait", "mode": "fixed", "duration_seconds": 0}]),
                on_failure_steps_json="[]",
            )
            db.add(pb_b)
            # 模拟历史遗留孤儿冷却（属于 user_a，恰好同 playbook_id）
            db.add(
                PlaybookQuotaCooldown(
                    owner_user_id=user_a.id,
                    playbook_id=reused_pb_id,
                    scope_type="playbook",
                    account_id=None,
                    scope_key="playbook",
                    cooldown_until=datetime(2099, 1, 1, 0, 0, tzinfo=timezone.utc).replace(tzinfo=None),
                    reason="历史孤儿跨租户原因",
                )
            )
            await db.commit()

            qs_b = await get_playbook_quota_status(db, pb_b)
            assert qs_b.external_cooldown_active is False
            assert qs_b.cooldown_reason is None
            meta_b = await batch_get_playbook_runtime_meta(db, [pb_b])
            assert meta_b[reused_pb_id].quota_status.external_cooldown_active is False
            assert meta_b[reused_pb_id].quota_status.cooldown_reason is None

            # 租户 B 自己写入冷却时覆写该孤儿行且绝不继承 2099 年截止时刻
            b_until = compute_cooldown_until()
            await upsert_playbook_quota_cooldown(
                db,
                owner_user_id=user_b.id,
                playbook_id=reused_pb_id,
                scope_type="playbook",
                account_id=None,
                triggered_account_id=accs_b[0].id,
                triggered_step_id="s_b",
                triggered_run_id=None,
                cooldown_until=b_until,
                reason="租户B新冷却",
            )
            await db.commit()
            qs_b2 = await get_playbook_quota_status(db, pb_b)
            assert qs_b2.external_cooldown_active is True
            assert qs_b2.cooldown_until == b_until
            assert qs_b2.cooldown_reason == "租户B新冷却"

        # 2. 删号后复用原 account_id 绝不继承旧账号级冷却
        async with sf() as db:
            pb_acc = await PlaybookService.create(
                db,
                owner_user_id=user_a.id,
                sync_scheduler=False,
                code="pb_acc_del_reuse",
                name="删号复用测试",
                group_id=grp_a.id,
                trigger_type="manual",
                roles={"a": {"selector": {"mode": "explicit", "account_ids": [accs_a[1].id]}, "min_count": 1}},
                steps=[{"id": "w", "type": "wait", "mode": "fixed", "duration_seconds": 0}],
            )
            reused_acc_id = accs_a[1].id
            await upsert_playbook_quota_cooldown(
                db,
                owner_user_id=user_a.id,
                playbook_id=pb_acc.id,
                scope_type="account",
                account_id=reused_acc_id,
                triggered_account_id=reused_acc_id,
                triggered_step_id="s",
                triggered_run_id=None,
                cooldown_until=compute_cooldown_until(),
                reason="旧账号冷却",
            )
            await db.commit()

        async with sf() as db:
            ok_del, _ = await AccountService.delete_with_cleanup(db, reused_acc_id, user_a.id)
            assert ok_del is True
            await db.commit()
            # 复用同一 account_id 建新号
            new_acc = Account(
                id=reused_acc_id,
                owner_user_id=user_a.id,
                name="新复用账号",
                phone="+8613899998888",
                account_type=AccountType.USER,
                status=AccountStatus.ACTIVE,
                is_active=True,
            )
            db.add(new_acc)
            await db.commit()
            active_cds = await get_active_cooldown_account_ids(
                db, pb_acc.id, owner_user_id=user_a.id
            )
            assert reused_acc_id not in active_cds
            pb_acc_fresh = await db.get(Playbook, pb_acc.id)
            qs_acc = await get_playbook_quota_status(db, pb_acc_fresh)
            assert qs_acc.external_cooldown_active is False
            assert qs_acc.cooled_account_count == 0
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr_c04_and_c06_validation_matrix_legacy_roundtrip_and_post_midnight_schedule(
    monkeypatch,
):
    """
    CR-C04 + CR-C06 补强：
    1. 覆盖 create / update / import(dry_run & apply) / test-regex / _prepare_launch_snapshot 全入口统一拒绝空白词/空白正则/残留 scope/非法正则；
    2. 旧剧本完整 CRUD + 命令集 export/import(dry_run & apply) 字节一致无新键泄漏；
    3. 清理阶段取消（cancelled）优先级、全员 3/3 冷却与清除恢复、以及跨零点后实际定时 _execute_playbook 放行产出真实 Run。
    """
    from app.schemas.command_set import CommandSetBundleV1
    from app.services.command_set_service import CommandSetService
    from app.workers.playbook_executor import PlaybookInvalidConfigError

    set_runtime_app_timezone("Asia/Shanghai")
    tz = ZoneInfo("Asia/Shanghai")
    _patch_no_rate_limit(monkeypatch)
    engine, sf = await _make_db()
    try:
        user, group, accounts = await _seed_user_group_accounts(
            sf,
            username="cr04_admin",
            account_specs=[("大号", ["L"]), ("小号1", ["M"]), ("小号2", ["M"]), ("小号3", ["M"])],
        )

        async def _override_db():
            async with sf() as s:
                try:
                    yield s
                    await s.commit()
                except Exception:
                    await s.rollback()
                    raise

        app.dependency_overrides[get_db] = _override_db
        app.dependency_overrides[get_current_admin_user] = lambda: user

        # --- 1. CR-C04: 全入口一致拒绝空白关键词 / 空白正则 / 残留 scope / 非法正则 ---
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            # test-regex 接口拒绝空白关键词与空白正则（422）
            r_tr_blank_kw = await client.post(
                "/api/playbooks/test-regex",
                json={"sample_text": "test", "quota_exhausted_keywords": ["   "]},
            )
            assert r_tr_blank_kw.status_code == 422

            r_tr_blank_re = await client.post(
                "/api/playbooks/test-regex",
                json={"sample_text": "test", "quota_exhausted_regex": "   "},
            )
            assert r_tr_blank_re.status_code == 422

            # test-regex 接口对 ReDoS 正则返回 matched_status="error"
            r_tr_redos = await client.post(
                "/api/playbooks/test-regex",
                json={"sample_text": "aaa", "quota_exhausted_regex": "(a+)+$"},
            )
            assert r_tr_redos.status_code == 200
            assert r_tr_redos.json()["data"]["matched_status"] == "error"

            # 直接调用子进程函数同样拒绝空白关键词/空白正则（不静默忽略）
            direct_blank_kw = await run_regex_in_subprocess(
                "test", quota_exhausted_keywords=["  "]
            )
            assert direct_blank_kw["matched_status"] == "error"
            direct_blank_re = await run_regex_in_subprocess(
                "test", quota_exhausted_regex="   "
            )
            assert direct_blank_re["matched_status"] == "error"

            # create / update API 拒绝空白正则与残留 scope
            base_pb_payload = {
                "code": "pb_legacy_byte_check",
                "name": "旧剧本字节校验",
                "group_id": group.id,
                "trigger_type": "manual",
                "roles": {
                    "leader": {
                        "selector": {"mode": "explicit", "account_ids": [accounts[0].id]},
                        "min_count": 1,
                    }
                },
                "steps": [
                    {
                        "id": "s1",
                        "type": "send_command",
                        "target_role": "leader",
                        "execution_mode": "single",
                        "command": ".测试",
                        "wait_reply": {
                            "timeout_seconds": 15.0,
                            "poll_interval_seconds": 1.0,
                            "extract_vars": {"rid": "(\\d+)"},
                            "required_vars": ["rid"],
                            "success_keywords": ["成功"],
                            "failure_keywords": ["失败"],
                        },
                    }
                ],
                "on_failure_steps": [],
            }
            r_create_ok = await client.post("/api/playbooks", json=base_pb_payload)
            assert r_create_ok.json()["success"] is True
            pb_id = r_create_ok.json()["data"]["id"]

            bad_update_wr = dict(base_pb_payload["steps"][0]["wait_reply"])
            bad_update_wr["quota_exhausted_scope"] = "account"
            r_upd_bad = await client.put(
                f"/api/playbooks/{pb_id}",
                json={
                    "steps": [{**base_pb_payload["steps"][0], "wait_reply": bad_update_wr}]
                },
            )
            assert r_upd_bad.status_code == 422

        # import dry_run & apply 拒绝非法 quota_exhausted 配置（HTTP API + Schema 层 + Service 层全拦截）
        from app.schemas.command_set import CommandSetDefaults, CommandSetPlaybookItem
        from app.schemas.playbook import PlaybookRoleConfig, PlaybookStepSchema

        bad_pb_dict = {
            "code": "pb_import_bad",
            "name": "非法导入",
            "roles": {
                "leader": {
                    "selector": {"mode": "by_tags", "required_tags": ["L"]},
                    "min_count": 1,
                }
            },
            "steps": [
                {
                    "id": "s1",
                    "type": "send_command",
                    "target_role": "leader",
                    "command": ".x",
                    "wait_reply": {"quota_exhausted_regex": "   "},
                }
            ],
        }
        with pytest.raises(ValueError):
            CommandSetBundleV1(schema_version="1.0", playbooks=[bad_pb_dict])
        # 绕过 Pydantic 构造以直测 Service 层 dry_run / apply 同样拦截
        bad_pb_item = CommandSetPlaybookItem.model_construct(
            code="pb_import_bad",
            name="非法导入",
            description="",
            group_id=group.id,
            group_name=None,
            bot_identifier=None,
            trigger_type="manual",
            trigger_config="{}",
            daily_window_start=None,
            daily_window_end=None,
            quota_period="none",
            quota_max_runs=None,
            quota_reset_time="00:00",
            quota_week_start_day=1,
            is_active=True,
            exclusive_lock=True,
            max_lock_ttl_seconds=600,
            cancel_queued_conflict_tasks=False,
            normalize_dot_prefix=True,
            human_verify_keywords=["自证"],
            vars={},
            roles={
                "leader": PlaybookRoleConfig(
                    selector={"mode": "by_tags", "required_tags": ["L"]},
                    min_count=1,
                )
            },
            steps=[
                PlaybookStepSchema.model_construct(
                    id="s1",
                    type="send_command",
                    target_role="leader",
                    command=".x",
                    wait_reply={"quota_exhausted_regex": "   "},
                )
            ],
            on_failure_steps=[],
            output_template_mounts=[],
        )
        bad_bundle_raw = CommandSetBundleV1.model_construct(
            schema_version="1.0",
            defaults=CommandSetDefaults(),
            tasks=[],
            playbooks=[bad_pb_item],
        )
        for dry_flag in (True, False):
            async with sf() as db:
                with pytest.raises(ValueError):
                    await CommandSetService.import_bundle(
                        db,
                        owner_user_id=user.id,
                        bundle=bad_bundle_raw,
                        dry_run=dry_flag,
                    )

        # _prepare_launch_snapshot 对库内坏配置 fail-closed 拦截
        async with sf() as db:
            bad_stored_pb = Playbook(
                owner_user_id=user.id,
                code="pb_corrupt_launch",
                name="损坏存储校验",
                group_id=group.id,
                trigger_type="manual",
                trigger_config="{}",
                roles_json=json.dumps(
                    {"leader": {"selector": {"mode": "explicit", "account_ids": [accounts[0].id]}, "min_count": 1}}
                ),
                steps_json=json.dumps(
                    [
                        {
                            "id": "s1",
                            "type": "send_command",
                            "target_role": "leader",
                            "command": ".x",
                            "wait_reply": {"quota_exhausted_scope": "account"},
                        }
                    ]
                ),
                on_failure_steps_json="[]",
            )
            db.add(bad_stored_pb)
            await db.commit()
            executor = PlaybookExecutor()
            with pytest.raises(PlaybookInvalidConfigError):
                await executor._prepare_launch_snapshot(
                    db,
                    bad_stored_pb,
                    user.id,
                    override_vars=None,
                    enforce_rate_limit_check=False,
                    ignore_rate_limit_check=True,
                    effective_source="manual",
                    enforce_quota_check=False,
                    effective_ignore_quota=True,
                    now=datetime.now(timezone.utc),
                )

        # --- 2. CR-C06: 旧剧本 CRUD + export + import(dry_run & apply) 字节级一致无新键泄漏 ---
        async with sf() as db:
            pb_before = await db.get(Playbook, pb_id)
            raw_steps_before = pb_before.steps_json
            assert "quota_exhausted" not in raw_steps_before
            exported = await CommandSetService.export_bundle(db, user.id)
            exp_pb = next(p for p in exported["playbooks"] if p["code"] == "pb_legacy_byte_check")
            exp_wr_json = json.dumps(exp_pb["steps"][0]["wait_reply"], sort_keys=True, ensure_ascii=False)
            assert "quota_exhausted" not in exp_wr_json
            # 仅导入该旧剧本（过滤损坏夹具）验证 dry_run + apply 往返 100% 字节一致
            clean_bundle = CommandSetBundleV1(schema_version="1.0", playbooks=[exp_pb])
            await CommandSetService.import_bundle(
                db, owner_user_id=user.id, bundle=clean_bundle, dry_run=True
            )
            await CommandSetService.import_bundle(
                db, owner_user_id=user.id, bundle=clean_bundle, dry_run=False
            )
            await db.commit()
            pb_after = await db.get(Playbook, pb_id)
            assert pb_after.steps_json == raw_steps_before

        # --- 3. CR-C06: 清理阶段取消（cancelled）优先级 + 全员 3/3 冷却清除 + 跨零点真实定时放行 ---
        async with sf() as db:
            pb_cancel = await PlaybookService.create(
                db,
                owner_user_id=user.id,
                sync_scheduler=False,
                code="pb_cleanup_cancel",
                name="清理取消测试",
                group_id=group.id,
                bot_identifier="@hantianzun_bot",
                trigger_type="manual",
                roles={"leader": {"selector": {"mode": "explicit", "account_ids": [accounts[0].id]}, "min_count": 1}},
                steps=[
                    {
                        "id": "m1",
                        "type": "send_command",
                        "target_role": "leader",
                        "command": ".主指令",
                        "wait_reply": {"timeout_seconds": 1.0, "poll_interval_seconds": 0.05, "failure_keywords": ["失败"]},
                    }
                ],
                on_failure_steps=[
                    {"id": "c_wait", "type": "wait", "mode": "fixed", "duration_seconds": 5.0}
                ],
            )
            await db.commit()

        executor2 = PlaybookExecutor()
        executor2.set_db_factory(sf)
        tr_can = _FakeTelethonTransport()

        def _on_send_fail_and_cancel(acc, txt, mid, transport):
            transport.add_bot_message("执行失败", reply_to_msg_id=mid)
            # 触发取消：稍后在进入清理阶段时生效
            for ev in list(executor2._cancel_events.values()):
                asyncio.get_running_loop().call_later(0.08, ev.set)

        tr_can.on_send = _on_send_fail_and_cancel
        _install_fake_telethon(monkeypatch, tr_can, accounts)
        run_can = await executor2.trigger_run(
            playbook_id=pb_cancel.id,
            owner_user_id=user.id,
            db_factory=sf,
            wait_completion=True,
            enforce_rate_limit_check=False,
        )
        async with sf() as db:
            assert (await db.get(PlaybookRun, run_can.id)).status == PlaybookRunStatus.CANCELLED

        # 全员 3/3 账号冷却 -> 全链路阻断 -> 跨零点后真实定时 _execute_playbook 放行产出真实 COMPLETED Run
        async with sf() as db:
            pb_all3 = await PlaybookService.create(
                db,
                owner_user_id=user.id,
                sync_scheduler=False,
                code="pb_all3_sched",
                name="全员冷却与零点定时放行",
                group_id=group.id,
                trigger_type="interval",
                trigger_config={"seconds": 3600},
                quota_period="daily",
                quota_max_runs=6,
                roles={
                    "members": {
                        "selector": {"mode": "explicit", "account_ids": [a.id for a in accounts[1:]]},
                        "min_count": 2,
                    }
                },
                steps=[{"id": "w", "type": "wait", "mode": "fixed", "duration_seconds": 0}],
            )
            day1_utc = datetime(2026, 12, 25, 15, 0, tzinfo=tz).astimezone(timezone.utc)
            cd_until = compute_cooldown_until(now=day1_utc)
            for acc_m in accounts[1:]:
                await upsert_playbook_quota_cooldown(
                    db,
                    owner_user_id=user.id,
                    playbook_id=pb_all3.id,
                    scope_type="account",
                    account_id=acc_m.id,
                    triggered_account_id=acc_m.id,
                    triggered_step_id="join",
                    triggered_run_id=None,
                    cooldown_until=cd_until,
                    reason="全员已打满",
                )
            await db.commit()
            qs_all3 = await get_playbook_quota_status(db, pb_all3, now=day1_utc)
            assert qs_all3.external_cooldown_active is True
            assert qs_all3.cooled_account_count == 3

        # 当日定时触发被拦截 skipped_quota（0 Run）
        executor3 = PlaybookExecutor()
        executor3.set_db_factory(sf)
        monkeypatch.setattr(executor3, "_now_wall", lambda: day1_utc)
        monkeypatch.setattr(pe_module, "playbook_executor", executor3)
        await scheduler_module._execute_playbook(pb_all3.id, db_factory=sf)
        async with sf() as db:
            assert (await db.get(Playbook, pb_all3.id)).last_schedule_status == "skipped_quota"
            runs_day1 = (
                await db.execute(select(PlaybookRun).where(PlaybookRun.playbook_id == pb_all3.id))
            ).scalars().all()
            assert len(runs_day1) == 0

        # 过次日零点后实际定时 _execute_playbook 真正放行并完成真实 Run
        day2_utc = datetime(2026, 12, 26, 0, 1, tzinfo=tz).astimezone(timezone.utc)
        monkeypatch.setattr(executor3, "_now_wall", lambda: day2_utc)
        await scheduler_module._execute_playbook(pb_all3.id, db_factory=sf)
        # 等待异步触发的 run 执行完成
        for _ in range(30):
            async with sf() as db:
                runs_day2 = (
                    await db.execute(
                        select(PlaybookRun).where(PlaybookRun.playbook_id == pb_all3.id)
                    )
                ).scalars().all()
                if runs_day2 and runs_day2[0].status == PlaybookRunStatus.COMPLETED:
                    break
            await asyncio.sleep(0.05)
        async with sf() as db:
            runs_day2 = (
                await db.execute(select(PlaybookRun).where(PlaybookRun.playbook_id == pb_all3.id))
            ).scalars().all()
            assert len(runs_day2) == 1
            assert runs_day2[0].status == PlaybookRunStatus.COMPLETED
            assert runs_day2[0].trigger_source == "scheduled"
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()

