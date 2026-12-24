"""
专项单元与真实引擎集成测试：通用协同剧本前置唤醒与占用延迟重试（AC01–AC07）。
"""
import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Optional

import httpx
import pytest
from pydantic import ValidationError
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from telethon import types as tl_types

from app.core.config import get_settings
from app.db.base import Base
from app.db.session import get_db
from app.main import app as fastapi_app
from app.models.account import Account, AccountStatus, AccountType
from app.models.account_exclusive_lock import AccountExclusiveLock
from app.models.admin_user import AdminUser
from app.models.group import Group
from app.models.message_log import LogStatus, MessageLog
from app.models.playbook import Playbook
from app.models.playbook_run import PlaybookRun, PlaybookRunStatus
from app.models.playbook_run_step import PlaybookRunStep, PlaybookStepStatus
from app.models.task_queue_item import TaskQueueItem, TaskQueueStatus
from app.schemas.command_set import CommandSetBundleV1
from app.schemas.playbook import PlaybookCreate, PlaybookUpdate
import sys
from app.services.account_lock_service import AccountLockService
from app.services.command_set_service import CommandSetService, CommandSetValidationError
import app.services.message_engine  # ensure module loaded
from app.services.message_engine import InteractiveResult, MessageEngine, SendResult

me_module = sys.modules["app.services.message_engine"]
from app.services.playbook_service import PlaybookService, _clean_step_dict
from app.services.regex_matcher import (
    compute_retry_delay_in_subprocess,
    compute_retry_delay_seconds,
    evaluate_reply_text,
    test_regex_in_subprocess as run_regex_sandbox,
)
from app.services.task_queue_service import TaskQueueService
from app.core.security import get_current_admin_user
from app.workers import playbook_executor as pe_module
import app.workers.rate_limiter  # ensure module loaded
from app.workers.playbook_executor import PlaybookCapacityBlockedError, PlaybookExecutor

rl_module = sys.modules["app.workers.rate_limiter"]

from tests.test_playbook_generic_engine import (
    _FakeClock,
    _FakeTelegramGroupBus,
    _SlidingWindowRedisStub,
    _TrackingSessionFactory,
    _assert_all_locks_released,
    _create_pb_from_dict,
    _get_template_playbook,
    _make_db,
    _ok_send_lock,
)

BUSY_REPLY_TEXT = "本群正在分赃对峙中，稍等 1 分钟翻牌后再开下一匣！"


def _speed_up_mixia_template(tpl: dict[str, Any], *, pre_delay: float = 0.05) -> dict[str, Any]:
    for s in tpl["steps"]:
        if s.get("delay_between_members"):
            s["delay_between_members"] = [0.0, 0.0]
        if s.get("pre_send_delay_seconds") is not None:
            s["pre_send_delay_seconds"] = pre_delay
        if s.get("wait_reply"):
            s["wait_reply"]["poll_interval_seconds"] = 0.05
        if s.get("type") == "wait":
            s["poll_interval_seconds"] = 0.05
            s["duration_seconds"] = min(float(s.get("duration_seconds") or 5), 2.0)
    return tpl


# =====================================================================
# AC02：占用识别、优先级仲裁、前导零/捕获组/防溢出与子进程防 ReDoS
# =====================================================================
@pytest.mark.asyncio
async def test_ac02_retry_matcher_delay_parsing_sandbox_and_api(monkeypatch):
    # 1. 基础判定优先级：human_verify > retry > failure > extract > success/no_match
    r_busy = evaluate_reply_text(
        BUSY_REPLY_TEXT,
        success_keywords=["古修秘匣", "发起"],
        failure_keywords=["失败", "冷却"],
        human_verify_keywords=["自证", "验证码"],
        retry_keywords=["分赃对峙中", "翻牌后再开下一匣"],
    )
    assert r_busy["matched_status"] == "retry"
    assert r_busy["extracted_vars"] == {}
    assert "分赃对峙中" in r_busy["matched_keywords"]

    # 同时含宽泛失败词与重试词 -> 命中 retry（不被宽泛 "失败" 吞掉）
    r_retry_over_fail = evaluate_reply_text(
        "开匣失败，本群正在分赃对峙中，稍等 2 分钟翻牌后再开下一匣！",
        failure_keywords=["失败"],
        retry_keywords=["分赃对峙中"],
    )
    assert r_retry_over_fail["matched_status"] == "retry"

    # 同时含反挂机词与重试词 -> 绝对 P1 human_verify
    r_hv_over_retry = evaluate_reply_text(
        "本群正在分赃对峙中，请先完成 .自证 验证码！",
        human_verify_keywords=["自证", "验证码"],
        retry_keywords=["分赃对峙中"],
    )
    assert r_hv_over_retry["matched_status"] == "human_verify"

    # 2. 正整数解析、前导零规范化、可选捕获组 None（按 match.re.groups 不回退 group(0)）、超长数字防溢出
    pat = r"稍等\s*(\d+)\s*分钟"
    assert compute_retry_delay_seconds(BUSY_REPLY_TEXT, retry_delay_regex=pat) == (90.0, 1)
    assert compute_retry_delay_seconds("稍等 3 分钟", retry_delay_regex=pat) == (210.0, 3)
    # CR-PLAN-13：前导零规范化
    assert compute_retry_delay_seconds("稍等 0000000001 分钟", retry_delay_regex=pat) == (90.0, 1)
    assert compute_retry_delay_seconds("稍等 0000000000 分钟", retry_delay_regex=pat) == (150.0, None)
    assert compute_retry_delay_seconds("稍等 0 分钟", retry_delay_regex=pat) == (150.0, None)
    # CR-PLAN-13：30 位超长数字不发生 float 溢出直接钳位 600s
    assert compute_retry_delay_seconds(
        f"稍等 {'9' * 30} 分钟", retry_delay_regex=pat, max_delay_seconds=600.0
    ) == (600.0, None)
    # CR-PLAN-13：可选捕获组未参与匹配时（group(1) is None）严禁回退 group(0)
    assert compute_retry_delay_seconds(
        "99", retry_delay_regex=r"(?:x(\d+))?99", default_delay_seconds=150.0
    ) == (150.0, None)
    # 无捕获组正则使用 group(0)
    assert compute_retry_delay_seconds(
        "等待 2", retry_delay_regex=r"\d+", retry_delay_unit="minutes", buffer_seconds=30.0
    ) == (150.0, 2)
    # 秒单位 + 显式 0 缓冲
    assert compute_retry_delay_seconds(
        "稍等 45 秒",
        retry_delay_regex=r"稍等\s*(\d+)\s*秒",
        retry_delay_unit="seconds",
        buffer_seconds=0.0,
    ) == (45.0, 45)

    # CR-CODE-08：Unicode 全角零与全角前导零规范化 + 非十进制数字拒收
    assert compute_retry_delay_seconds("稍等 ０ 分钟", retry_delay_regex=pat) == (150.0, None)
    assert compute_retry_delay_seconds("稍等 ０００ 分钟", retry_delay_regex=pat) == (150.0, None)
    assert compute_retry_delay_seconds("稍等 ００２ 分钟", retry_delay_regex=pat) == (150.0, 2)
    assert compute_retry_delay_seconds("稍等 ² 分钟", retry_delay_regex=pat) == (150.0, None)

    # 3. 静态漏检的重叠分支回溯正则 (a|aa)+$ -> 分别验证运行期解析与在线测试器均不阻塞主事件循环，且解析期间取消能迅速终止
    evil_pat = r"(a|aa)+$"
    evil_text = "a" * 34 + "!"

    async def _run_with_heartbeat(coro):
        ticks = 0
        stop_ev = asyncio.Event()

        async def _ticker():
            nonlocal ticks
            while not stop_ev.is_set():
                ticks += 1
                await asyncio.sleep(0.02)

        t = asyncio.create_task(_ticker())
        try:
            res = await coro
        finally:
            stop_ev.set()
            await t
        return res, ticks

    (delay_evil, parsed_evil), ticks_delay = await _run_with_heartbeat(
        compute_retry_delay_in_subprocess(
            evil_text,
            retry_delay_regex=evil_pat,
            default_delay_seconds=150.0,
            max_delay_seconds=600.0,
            timeout_seconds=0.2,
        )
    )
    res_evil, ticks_api = await _run_with_heartbeat(
        run_regex_sandbox(
            evil_text,
            retry_keywords=["a"],
            retry_delay_regex=evil_pat,
            timeout_seconds=0.2,
        )
    )
    assert (delay_evil, parsed_evil) == (150.0, None)
    assert res_evil["matched_status"] == "timeout"
    assert ticks_delay >= 3  # 独立证明运行期解析未阻塞事件循环
    assert ticks_api >= 3  # 独立证明在线测试器未阻塞事件循环

    # 解析期间取消任务立即退出并强杀子进程
    cancel_task = asyncio.create_task(
        compute_retry_delay_in_subprocess(
            evil_text,
            retry_delay_regex=evil_pat,
            default_delay_seconds=150.0,
            max_delay_seconds=600.0,
            timeout_seconds=5.0,
        )
    )
    await asyncio.sleep(0.06)
    cancel_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(cancel_task, timeout=1.0)

    # 4. /api/playbooks/test-regex 接口全参数贯通验证
    engine, raw_factory = await _make_db()
    try:
        async def override_get_db():
            async with raw_factory() as db:
                yield db

        fastapi_app.dependency_overrides[get_db] = override_get_db
        fastapi_app.dependency_overrides[get_current_admin_user] = lambda: AdminUser(
            id=1, username="admin", password_hash="x", is_active=True
        )
        transport = httpx.ASGITransport(app=fastapi_app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            resp = await client.post(
                "/api/playbooks/test-regex",
                json={
                    "sample_text": BUSY_REPLY_TEXT,
                    "extract_vars": {},
                    "retry_keywords": ["分赃对峙中"],
                    "retry_delay_regex": r"稍等\s*(\d+)\s*分钟",
                    "retry_delay_unit": "minutes",
                    "retry_delay_buffer_seconds": 30,
                    "retry_default_delay_seconds": 150,
                    "retry_max_delay_seconds": 600,
                },
            )
            assert resp.status_code == 200
            body = resp.json()
            assert body["success"] is True
            assert body["data"]["matched_status"] == "retry"
            assert body["data"]["retry_delay_seconds"] == 90.0
            assert body["data"]["parsed_retry_delay_value"] == 1
    finally:
        fastapi_app.dependency_overrides.clear()
        await engine.dispose()


# =====================================================================
# AC01 & AC03 & AC04：真实引擎古修占用重试全流程 + 游标防串局 + 前置唤醒反例
# =====================================================================
@pytest.mark.asyncio
async def test_ac01_ac03_ac04_real_engine_guxiu_busy_retry_and_cursor_isolation(monkeypatch):
    """真实 PlaybookExecutor + 真实 MessageEngine：前置发 1 仅首轮、占用 90s 等待重试、等待期上一局公告防串局、零 DB Session。"""
    engine, raw_factory = await _make_db()
    tracker = _TrackingSessionFactory(raw_factory)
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

    try:
        async with raw_factory() as db:
            db.add(AdminUser(id=1, username="admin", password_hash="x", is_active=True))
            db.add(Group(id=1, owner_user_id=1, chat_id=-1001, name="修仙主群", is_active=True))
            db.add_all(
                [
                    Account(id=1, owner_user_id=1, name="队长大号", session_data="s1", is_active=True, status=AccountStatus.ACTIVE, tags_json='["大号"]'),
                    Account(id=2, owner_user_id=1, name="队员2", session_data="s2", is_active=True, status=AccountStatus.ACTIVE, tags_json='["秘匣小号"]'),
                    Account(id=3, owner_user_id=1, name="队员3", session_data="s3", is_active=True, status=AccountStatus.ACTIVE, tags_json='["秘匣小号"]'),
                    Account(id=4, owner_user_id=1, name="队员4", session_data="s4", is_active=True, status=AccountStatus.ACTIVE, tags_json='["秘匣小号"]'),
                ]
            )
            await db.commit()

        mixia_tpl = _speed_up_mixia_template(_get_template_playbook("activity_guxiu_mixia"), pre_delay=0.05)
        pb_id = await _create_pb_from_dict(raw_factory, mixia_tpl, bot_identifier="@xiuxian_bot")

        bus = _FakeTelegramGroupBus()
        for i in range(1, 5):
            bus.register_account(i, 90000 + i, f"player{i}", f"Player{i}")
        sess_map = {f"s{i}": i for i in range(1, 5)}
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda sess: asyncio.sleep(0, result=bus.make_client(sess_map[sess])),
        )

        # 拦截 watch_human_verify 记录真实等待参数（90s），压缩实际睡眠并模拟等待期间上一局的公告到达
        observed_watch_durations: list[float] = []
        observed_sessions_in_watch: list[int] = []
        orig_watch = pe_module.message_engine.watch_human_verify

        async def wrapped_watch(account, group, **kwargs):
            dur = float(kwargs.get("duration_seconds") or 0.0)
            observed_watch_durations.append(dur)
            observed_sessions_in_watch.append(tracker.active_sessions)
            if dur >= 60.0:
                # 在占用等待期，群里其他玩家上一局结束并广播了「禁制轰开」与「和平分宝」！
                bus.post_bot_message("【古修秘匣】上一局禁制轰开，请45秒内.分宝！")
                bus.post_bot_message("【古修秘匣】上一局和平分宝结算完成！")
            kwargs["duration_seconds"] = min(dur, 0.05)
            kwargs["poll_interval_seconds"] = 0.02
            return await orig_watch(account, group, **kwargs)

        monkeypatch.setattr(pe_module.message_engine, "watch_human_verify", wrapped_watch)

        open_attempts = {"n": 0}
        join_cnt = {"n": 0}
        loot_cnt = {"n": 0}
        real_settle_id = {"id": None}

        def on_send(b: _FakeTelegramGroupBus, acc_id: int, mid: int, text: str):
            if text == "1":
                # 前置 1 可能收到杂消息，绝不能干扰后续正式开匣的 min_id
                b.post_bot_message("闭关苏醒提示：欢迎回来", reply_to_msg_id=mid)
            elif text.startswith(".古修秘匣"):
                open_attempts["n"] += 1
                if open_attempts["n"] == 1:
                    b.post_bot_message(BUSY_REPLY_TEXT, reply_to_msg_id=mid)
                else:
                    b.post_bot_message("古修秘匣发起成功(1/4)", reply_to_msg_id=mid)
            elif text == ".共探秘匣":
                join_cnt["n"] += 1
                if join_cnt["n"] == 3:
                    b.post_bot_message("入局成功(4/4)", reply_to_msg_id=mid)
                    b.post_bot_message("【古修秘匣】本局禁制轰开，请45秒内.分宝！")
                else:
                    b.post_bot_message(f"入局成功({join_cnt['n'] + 1}/4)", reply_to_msg_id=mid)
            elif text == ".分宝":
                loot_cnt["n"] += 1
                if loot_cnt["n"] < 4:
                    b.post_bot_message("分宝已登记", reply_to_msg_id=mid)
                else:
                    real_settle_id["id"] = b.post_bot_message("【古修秘匣】本局和平分宝结算完成！")

        bus.on_send = on_send

        run = await PlaybookExecutor().trigger_run(
            pb_id, 1, tracker, enforce_rate_limit_check=True, wait_completion=True
        )
        assert run is not None and run.status == PlaybookRunStatus.COMPLETED
        # 精确发送序列：前置 "1" 仅首轮发 1 次，占用重试直接发 ".古修秘匣 20000"
        assert [(a, t) for a, _, t in bus.sent_log] == [
            (1, "1"),
            (1, ".古修秘匣 20000"),
            (1, ".古修秘匣 20000"),
            (2, ".共探秘匣"),
            (3, ".共探秘匣"),
            (4, ".共探秘匣"),
            (1, ".分宝"),
            (2, ".分宝"),
            (3, ".分宝"),
            (4, ".分宝"),
        ]
        # 确认第 2 次 watch 收到精确的 90.0s（1分钟 + 30s 缓冲）且 0 活跃 DB Session
        assert 90.0 in observed_watch_durations
        assert observed_sessions_in_watch and all(s == 0 for s in observed_sessions_in_watch)

        # 验证每轮步骤与日志完备收口 + 游标不串读上一局「和平分宝」
        async with raw_factory() as db:
            steps = list(
                (await db.execute(select(PlaybookRunStep).where(PlaybookRunStep.run_id == run.id).order_by(PlaybookRunStep.id)))
                .scalars()
                .all()
            )
            logs = list(
                (await db.execute(select(MessageLog).where(MessageLog.playbook_run_id == run.id)))
                .scalars()
                .all()
            )
            assert not any(s.status == PlaybookStepStatus.RUNNING for s in steps)
            assert not any(l.status == LogStatus.PENDING for l in logs)
            open_steps = [s for s in steps if s.step_id == "open_box"]
            assert len(open_steps) == 2
            assert open_steps[0].status == PlaybookStepStatus.SKIPPED
            assert "90s" in (open_steps[0].error_message or "")
            assert open_steps[1].status == PlaybookStepStatus.SUCCESS
            ws_steps = [s for s in steps if s.step_id == "wait_settle"]
            assert len(ws_steps) == 1 and ws_steps[0].status == PlaybookStepStatus.SUCCESS
            # 必须命中本局真实和平分宝 ID，绝非等待期上一局公告
            assert ws_steps[0].bot_reply_msg_id == real_settle_id["id"]
        await _assert_all_locks_released(raw_factory)
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_ac01_pre_send_missing_id_fail_closed_zero_delay_and_interval_hv(monkeypatch):
    """AC01：前置发送成功但 message_id=None Fail-Closed、显式 0s 间隔、前置间隔自证与跨参与账号点名广播精准停号。"""
    engine, raw_factory = await _make_db()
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

    try:
        async with raw_factory() as db:
            db.add(AdminUser(id=1, username="admin", password_hash="x", is_active=True))
            db.add(Group(id=1, owner_user_id=1, chat_id=-1001, name="修仙主群", is_active=True))
            db.add_all(
                [
                    Account(id=1, owner_user_id=1, name="队长A", session_data="sa", is_active=True, status=AccountStatus.ACTIVE, tags_json='["A"]'),
                    Account(id=2, owner_user_id=1, name="队员B", session_data="sb", is_active=True, status=AccountStatus.ACTIVE, tags_json='["B"]'),
                ]
            )
            await db.commit()

        # 1. CR-PLAN-01A：前置发送返回 success=True 但 message_id=None -> Fail-Closed，0 正式命令发送
        pb_missing_id = await _create_pb_from_dict(
            raw_factory,
            {
                "code": "pre_missing_id",
                "name": "前置缺失ID",
                "roles": {"leader": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1}},
                "steps": [
                    {
                        "id": "s1",
                        "type": "send_command",
                        "target_role": "leader",
                        "execution_mode": "single",
                        "pre_send_command": "1",
                        "pre_send_delay_seconds": 0.0,
                        "command": ".古修秘匣 20000",
                        "wait_reply": {"timeout_seconds": 5, "success_keywords": ["发起"]},
                    }
                ],
            },
        )
        main_called = {"n": 0}
        monkeypatch.setattr(
            pe_module.message_engine,
            "send",
            lambda *a, **kw: asyncio.sleep(0, result=SendResult(success=True, message_id=None)),
        )

        async def _forbid_main(*a, **kw):
            main_called["n"] += 1
            return InteractiveResult(True, "success", sent_message_id=10, bot_reply_text="发起")

        monkeypatch.setattr(pe_module.message_engine, "send_and_wait_reply", _forbid_main)
        run_miss = await PlaybookExecutor().trigger_run(pb_missing_id, 1, raw_factory, wait_completion=True)
        assert run_miss is not None and run_miss.status == PlaybookRunStatus.FAILED
        assert main_called["n"] == 0
        assert "无法确定可靠消息 ID" in (run_miss.error_message or "")

        # 2. 显式 pre_send_delay_seconds=0.0 精确生效（不调用 watch_human_verify 睡眠 1.5s）
        watch_calls = {"n": 0}
        monkeypatch.setattr(
            pe_module.message_engine,
            "send",
            lambda *a, **kw: asyncio.sleep(0, result=SendResult(success=True, message_id=50)),
        )

        async def _track_watch(*a, **kw):
            watch_calls["n"] += 1
            return InteractiveResult(True, "completed")

        monkeypatch.setattr(pe_module.message_engine, "watch_human_verify", _track_watch)
        monkeypatch.setattr(
            pe_module.message_engine,
            "send_and_wait_reply",
            lambda *a, **kw: asyncio.sleep(
                0,
                result=InteractiveResult(
                    True, "success", sent_message_id=51, bot_reply_text="发起", bot_reply_msg_id=52
                ),
            ),
        )
        run_zero = await PlaybookExecutor().trigger_run(pb_missing_id, 1, raw_factory, wait_completion=True)
        assert run_zero is not None and run_zero.status == PlaybookRunStatus.COMPLETED
        assert watch_calls["n"] == 0

        # 3. 真实总线：前置间隔期间收到 @队员B 请完成自证 广播 -> 立刻 HUMAN_PAUSED，精准停用 B（A 保持 active），0 正式命令发送
        monkeypatch.setattr(pe_module.message_engine, "send", MessageEngine.send.__get__(pe_module.message_engine))
        monkeypatch.setattr(
            pe_module.message_engine,
            "send_and_wait_reply",
            MessageEngine.send_and_wait_reply.__get__(pe_module.message_engine),
        )
        monkeypatch.setattr(
            pe_module.message_engine,
            "watch_human_verify",
            MessageEngine.watch_human_verify.__get__(pe_module.message_engine),
        )

        pb_pre_hv = await _create_pb_from_dict(
            raw_factory,
            {
                "code": "pre_interval_hv_cross_acc",
                "name": "前置间隔跨账号自证",
                "roles": {
                    "leader": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1},
                    "members": {"selector": {"mode": "explicit", "account_ids": [2]}, "min_count": 1},
                },
                "steps": [
                    {
                        "id": "open_box",
                        "type": "send_command",
                        "target_role": "leader",
                        "execution_mode": "single",
                        "pre_send_command": "1",
                        "pre_send_delay_seconds": 0.2,
                        "command": ".古修秘匣 20000",
                        "wait_reply": {"timeout_seconds": 2, "poll_interval_seconds": 0.05, "success_keywords": ["发起"]},
                    }
                ],
            },
            bot_identifier="@xiuxian_bot",
        )
        bus = _FakeTelegramGroupBus()
        bus.register_account(1, 70001, "leaderA", "队长A")
        bus.register_account(2, 70002, "memberB", "队员B")
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda sess: asyncio.sleep(0, result=bus.make_client(1 if sess == "sa" else 2)),
        )

        def on_send_hv(b: _FakeTelegramGroupBus, acc_id: int, mid: int, text: str):
            if text == "1":
                # 仅点名外部非参与者 -> 绝不误停队长 A
                b.post_bot_message("@外部路人甲 请完成 .自证")
                # 随后唯一点名本次参与账号 队员B -> 精准停用 队员B
                b.post_bot_message("@队员B 请完成 .自证 验证！")

        bus.on_send = on_send_hv
        run_hv = await PlaybookExecutor().trigger_run(pb_pre_hv, 1, raw_factory, wait_completion=True)
        assert run_hv is not None and run_hv.status == PlaybookRunStatus.HUMAN_PAUSED
        assert [(a, t) for a, _, t in bus.sent_log] == [(1, "1")]  # 0 条正式命令
        async with raw_factory() as db:
            acc1 = await db.get(Account, 1)
            acc2 = await db.get(Account, 2)
            assert acc1.is_active is True
            assert acc2.is_active is False  # 精准停用实际触发账号 B
        await _assert_all_locks_released(raw_factory)
    finally:
        await engine.dispose()


# =====================================================================
# AC04 反例：失败继续不隐式回退前置 ID + 已消费占用消息原地编辑为自证检出
# =====================================================================
@pytest.mark.asyncio
async def test_ac04_no_implicit_cursor_fallback_and_edited_consumed_busy_msg_p1(monkeypatch):
    engine, raw_factory = await _make_db()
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

    try:
        async with raw_factory() as db:
            db.add(AdminUser(id=1, username="admin", password_hash="x", is_active=True))
            db.add(Group(id=1, owner_user_id=1, chat_id=-1001, name="修仙主群", is_active=True))
            db.add(Account(id=1, owner_user_id=1, name="队长A", session_data="s1", is_active=True, status=AccountStatus.ACTIVE))
            await db.commit()

        # 1. 前置 1 成功、正式命令重试耗尽且 on_error="continue" 进入 wait(continue)：
        #    因 business_sent_msg_ids 为空，wait(continue) 的 after_message_id 必须为 None，绝不回退到前置 1 的 ID！
        pb_continue = await _create_pb_from_dict(
            raw_factory,
            {
                "code": "cursor_no_fallback",
                "name": "游标不回退前置",
                "roles": {"leader": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1}},
                "steps": [
                    {
                        "id": "open_box",
                        "type": "send_command",
                        "target_role": "leader",
                        "execution_mode": "single",
                        "pre_send_command": "1",
                        "pre_send_delay_seconds": 0.0,
                        "command": ".古修秘匣 20000",
                        "on_error": "continue",
                        "wait_reply": {
                            "timeout_seconds": 2,
                            "poll_interval_seconds": 0.05,
                            "retry_keywords": ["分赃对峙中"],
                            "retry_default_delay_seconds": 1,
                            "retry_max_delay_seconds": 5,
                            "max_retry_attempts": 1,
                        },
                    },
                    {
                        "id": "wait_next",
                        "type": "wait",
                        "mode": "bot_keyword_or_timeout",
                        "observer_role": "leader",
                        "duration_seconds": 1,
                        "poll_interval_seconds": 0.05,
                        "cursor_mode": "continue",
                        "keywords": ["后续公告"],
                        "on_timeout": "continue",
                    },
                ],
            },
        )
        observed_after_ids: list[Any] = []
        monkeypatch.setattr(
            pe_module.message_engine,
            "send",
            lambda *a, **kw: asyncio.sleep(0, result=SendResult(success=True, message_id=100)),
        )
        monkeypatch.setattr(
            pe_module.message_engine,
            "send_and_wait_reply",
            lambda *a, **kw: asyncio.sleep(
                0,
                result=InteractiveResult(
                    False,
                    "retry",
                    sent_message_id=101,
                    bot_reply_text=BUSY_REPLY_TEXT,
                    bot_reply_msg_id=102,
                    error="占用",
                ),
            ),
        )
        monkeypatch.setattr(
            pe_module.message_engine,
            "watch_human_verify",
            lambda *a, **kw: asyncio.sleep(0, result=InteractiveResult(True, "completed")),
        )

        async def _capture_wait(*a, **kw):
            observed_after_ids.append(kw.get("after_message_id"))
            return InteractiveResult(True, "success", bot_reply_text="后续公告", bot_reply_msg_id=200)

        monkeypatch.setattr(pe_module.message_engine, "wait_for_bot_message", _capture_wait)

        run_cont = await PlaybookExecutor().trigger_run(pb_continue, 1, raw_factory, wait_completion=True)
        assert run_cont is not None and run_cont.status == PlaybookRunStatus.COMPLETED
        assert observed_after_ids == [None]  # 严禁回退至前置 100 或失败重试 101！

        # 2. 已消费占用消息在 wait_for_bot_message 中被原地编辑为自证 -> 仍被 P1 立即检出停号
        me = MessageEngine()
        edited_once = {"done": False}
        busy_msg_id = 305

        class _EditBusyClient:
            def is_connected(self):
                return True

            async def disconnect(self):
                pass

            async def get_me(self):
                return SimpleNamespace(id=1001, username="leaderA", first_name="队长A")

            async def get_entity(self, target):
                if str(target) == "@game_bot":
                    return SimpleNamespace(id=9999, username="game_bot")
                return SimpleNamespace(id=-1001)

            async def get_messages(self, entity, ids=None, limit=25, min_id=0):
                if ids is not None:
                    if isinstance(ids, (list, tuple, set)) and busy_msg_id in ids:
                        if not edited_once["done"]:
                            edited_once["done"] = True
                            return [
                                SimpleNamespace(
                                    id=busy_msg_id,
                                    out=False,
                                    sender_id=9999,
                                    raw_text="已原地编辑：@队长A 请立即完成 .自证！",
                                    reply_to=SimpleNamespace(reply_to_msg_id=301),
                                )
                            ]
                    return []
                return []

        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda _s: asyncio.sleep(0, result=_EditBusyClient()),
        )
        res_edit = await me.wait_for_bot_message(
            Account(id=1, name="队长A", account_type=AccountType.USER, session_data="s1", is_active=True),
            Group(id=1, chat_id=-1001),
            bot_identifier="@game_bot",
            keywords=["和平分宝"],
            human_verify_keywords=["自证"],
            duration_seconds=0.3,
            poll_interval_seconds=0.05,
            after_message_id=310,
            exclude_message_ids={busy_msg_id},
            own_sent_msg_ids={301},
            own_sent_msg_accounts={301: 1},
            own_account_names={1: "队长A"},
        )
        assert res_edit.status == "human_verify"
        assert res_edit.bot_reply_msg_id == busy_msg_id
        assert res_edit.human_verify_account_id == 1
    finally:
        await engine.dispose()


# =====================================================================
# AC05 & AC06：跨剧本互斥、取消/失锁、最终异步校验拦截、截止窗、重试上限与多成员聚合
# =====================================================================
@pytest.mark.asyncio
async def test_ac05_cross_playbook_lock_cancel_async_gate_and_deadlines(monkeypatch):
    engine, raw_factory = await _make_db()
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

    try:
        async with raw_factory() as db:
            db.add(AdminUser(id=1, username="admin", password_hash="x", is_active=True))
            db.add(Group(id=1, owner_user_id=1, chat_id=-1001, name="修仙主群", is_active=True))
            db.add(Account(id=1, owner_user_id=1, name="主号", session_data="s1", is_active=True, status=AccountStatus.ACTIVE))
            db.add(Account(id=2, owner_user_id=1, name="辅号", session_data="s2", is_active=True, status=AccountStatus.ACTIVE))
            await db.commit()

        # 1. CR-PLAN-03：独占剧本 A 持有账号 1 的 DB 独占锁并释放 Redis 锁进入等待 ->
        #    a) 非独占剧本 B 试图用账号 1 发信 -> 临发被 DB 独占锁拦截（0 发信）
        #    b) 独占剧本 C 尝试加锁账号 1 -> 加锁失败
        #    c) 日常任务队列 claim -> 避让账号 1 不插队
        pb_a = await _create_pb_from_dict(
            raw_factory,
            {
                "code": "pb_a_exclusive_wait",
                "name": "独占等待剧本A",
                "exclusive_lock": True,
                "roles": {"leader": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1}},
                "steps": [
                    {
                        "id": "open",
                        "type": "send_command",
                        "target_role": "leader",
                        "execution_mode": "single",
                        "command": ".古修秘匣 20000",
                        "wait_reply": {
                            "timeout_seconds": 5,
                            "retry_keywords": ["分赃对峙中"],
                            "retry_default_delay_seconds": 5,
                            "retry_max_delay_seconds": 10,
                            "max_retry_attempts": 1,
                        },
                    }
                ],
            },
        )
        pb_b_non_excl = await _create_pb_from_dict(
            raw_factory,
            {
                "code": "pb_b_non_exclusive",
                "name": "非独占竞争剧本B",
                "exclusive_lock": False,
                "roles": {"leader": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1}},
                "steps": [
                    {
                        "id": "send_b",
                        "type": "send_command",
                        "target_role": "leader",
                        "execution_mode": "single",
                        "command": ".插队测试",
                    }
                ],
            },
        )
        pb_c_excl = await _create_pb_from_dict(
            raw_factory,
            {
                "code": "pb_c_exclusive",
                "name": "独占竞争剧本C",
                "exclusive_lock": True,
                "roles": {"leader": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1}},
                "steps": [
                    {
                        "id": "send_c",
                        "type": "send_command",
                        "target_role": "leader",
                        "execution_mode": "single",
                        "command": ".独占竞争",
                    }
                ],
            },
        )

        # 插入一条日常队列项给账号 1，验证等待期日常队列不插队
        async with raw_factory() as db:
            q_item = TaskQueueItem(
                owner_user_id=1,
                task_id=None,
                account_id=1,
                group_id=1,
                message_content=".日常闭关",
                status=TaskQueueStatus.PENDING,
                available_at=datetime.now(timezone.utc) - timedelta(seconds=5),
            )
            db.add(q_item)
            await db.commit()
            q_item_id = q_item.id

        in_redis_lock = {"held": False}

        @asynccontextmanager
        async def _tracking_redis_lock(account_id: int, timeout_seconds: float = 5.0):
            in_redis_lock["held"] = True
            try:
                yield f"rtok-{account_id}", asyncio.Event()
            finally:
                in_redis_lock["held"] = False

        monkeypatch.setattr(pe_module.task_executor, "account_send_lock", _tracking_redis_lock)

        a_waiting = asyncio.Event()
        a_release = asyncio.Event()
        redis_held_during_wait: list[bool] = []
        b_sends: list[str] = []
        a_attempts = {"n": 0}

        async def _mock_send_and_wait(account, group, content, **kwargs):
            a_attempts["n"] += 1
            if a_attempts["n"] == 1:
                return InteractiveResult(False, "retry", sent_message_id=11, bot_reply_text=BUSY_REPLY_TEXT, bot_reply_msg_id=12)
            return InteractiveResult(True, "success", sent_message_id=13, bot_reply_text="发起", bot_reply_msg_id=14)

        async def _mock_send_plain(account, group, content, **kwargs):
            b_sends.append(content)
            return SendResult(success=True, message_id=99)

        async def _mock_watch(account, group, **kwargs):
            redis_held_during_wait.append(in_redis_lock["held"])
            a_waiting.set()
            stop_ev = kwargs.get("stop_event")
            waiters = [asyncio.create_task(a_release.wait())]
            if stop_ev is not None:
                waiters.append(asyncio.create_task(stop_ev.wait()))
            done, pending = await asyncio.wait(waiters, return_when=asyncio.FIRST_COMPLETED)
            for p in pending:
                p.cancel()
            if stop_ev is not None and stop_ev.is_set():
                return InteractiveResult(False, "aborted", error="cancelled")
            return InteractiveResult(True, "completed")

        monkeypatch.setattr(pe_module.message_engine, "send_and_wait_reply", _mock_send_and_wait)
        monkeypatch.setattr(pe_module.message_engine, "send", _mock_send_plain)
        monkeypatch.setattr(pe_module.message_engine, "watch_human_verify", _mock_watch)

        exec_a = PlaybookExecutor()
        task_a = asyncio.create_task(exec_a.trigger_run(pb_a, 1, raw_factory, wait_completion=True))
        await asyncio.wait_for(a_waiting.wait(), timeout=2.0)

        # 验证等待期间 Redis 锁已释放！
        assert redis_held_during_wait == [False]
        # 此时运行非独占竞争剧本 B -> 0 发信，失败原因含独占锁拦截
        run_b = await PlaybookExecutor().trigger_run(pb_b_non_excl, 1, raw_factory, wait_completion=True)
        assert run_b is not None and run_b.status == PlaybookRunStatus.FAILED
        assert b_sends == []
        # 此时运行独占竞争剧本 C -> 加锁失败
        run_c = await PlaybookExecutor().trigger_run(pb_c_excl, 1, raw_factory, wait_completion=True)
        assert run_c is not None and run_c.status == PlaybookRunStatus.FAILED
        # 日常队列认领跳过被锁定的账号 1
        async with raw_factory() as db:
            claimed = await TaskQueueService.claim(db, q_item_id)
            assert claimed is None

        # 释放等待并触发 cancel -> 及时退出且绝不发起第 2 次重试
        async with raw_factory() as db:
            active_run = (await db.execute(select(PlaybookRun).where(PlaybookRun.playbook_id == pb_a))).scalar_one()
        ok_cancel, _, _ = await exec_a.cancel_run(active_run.id, 1, raw_factory)
        assert ok_cancel is True
        run_a_res = await asyncio.wait_for(task_a, timeout=2.0)
        assert run_a_res is not None and run_a_res.status == PlaybookRunStatus.CANCELLED
        assert a_attempts["n"] == 1  # 取消后 0 后续重试
        await _assert_all_locks_released(raw_factory)

        # 1b. CR-PLAN-14：真实 DB 锁在等待期间被强制释放/失效 -> 心跳发现并置位 abort_event 中止等待，0 后续重试
        a_waiting.clear()
        a_release.clear()
        a_attempts["n"] = 0
        exec_hb = PlaybookExecutor()
        monkeypatch.setattr(
            exec_hb,
            "_resolve_playbook_engine_config",
            lambda _dbf: asyncio.sleep(
                0,
                result={
                    "playbook_poll_interval_seconds": 0.1,
                    "playbook_heartbeat_interval_seconds": 0.05,
                    "playbook_running_lease_seconds": 60,
                    "playbook_drain_timeout_seconds": 5,
                    "regex_test_timeout_seconds": 1.0,
                },
            ),
        )
        task_hb = asyncio.create_task(exec_hb.trigger_run(pb_a, 1, raw_factory, wait_completion=True))
        await asyncio.wait_for(a_waiting.wait(), timeout=2.0)
        # 强制移除 DB 独占锁，模拟续租不足/外部释放
        async with raw_factory() as db:
            ok_rel, _ = await AccountLockService.force_release_account_lock(db, 1, 1)
            assert ok_rel is True
        run_hb_res = await asyncio.wait_for(task_hb, timeout=2.0)
        assert run_hb_res is not None and run_hb_res.status == PlaybookRunStatus.FAILED
        assert a_attempts["n"] == 1  # 心跳发现失锁后立即中止，0 后续重试
        await _assert_all_locks_released(raw_factory)

        # 2. CR-PLAN-04：最终异步 DB 预检返回前触发 redis_lock_lost -> 实际 Telegram 发送 0 次
        redis_lost_ev = asyncio.Event()

        @asynccontextmanager
        async def _losing_redis_lock(account_id: int, timeout_seconds: float = 5.0):
            yield f"rtok-{account_id}", redis_lost_ev

        monkeypatch.setattr(pe_module.task_executor, "account_send_lock", _losing_redis_lock)
        exec_gate = PlaybookExecutor()
        orig_preflight = exec_gate._preflight_verify_before_send
        preflight_calls = {"n": 0}

        async def _preflight_triggers_redis_loss(*args, **kwargs):
            preflight_calls["n"] += 1
            res = await orig_preflight(*args, **kwargs)
            if preflight_calls["n"] == 2:
                # 模拟在最终临发异步 DB 预检返回前的一瞬间 Redis 锁续租失效
                redis_lost_ev.set()
            return res

        monkeypatch.setattr(exec_gate, "_preflight_verify_before_send", _preflight_triggers_redis_loss)
        actual_tg_sent = {"n": 0}

        async def _gate_send_and_wait(account, group, content, **kwargs):
            ab = await kwargs["before_send_check"]()
            if ab:
                return InteractiveResult(False, "aborted", error=ab)
            actual_tg_sent["n"] += 1
            return InteractiveResult(True, "success", sent_message_id=77, bot_reply_text="发起")

        monkeypatch.setattr(pe_module.message_engine, "send_and_wait_reply", _gate_send_and_wait)
        run_gate = await exec_gate.trigger_run(pb_a, 1, raw_factory, wait_completion=True)
        assert run_gate is not None and run_gate.status == PlaybookRunStatus.FAILED
        assert actual_tg_sent["n"] == 0
        await _assert_all_locks_released(raw_factory)

        # 3. CR-PLAN-04：重试等待跨截止窗（now + wait_secs >= effective_deadline）立即放弃不白等，且不重置 batch_timeout_seconds
        monkeypatch.setattr(pe_module.task_executor, "account_send_lock", _ok_send_lock)
        pb_dl = await _create_pb_from_dict(
            raw_factory,
            {
                "code": "retry_deadline_breach",
                "name": "重试跨截止窗",
                "exclusive_lock": True,
                "roles": {"leader": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1}},
                "steps": [
                    {
                        "id": "open_dl",
                        "type": "send_command",
                        "target_role": "leader",
                        "execution_mode": "single",
                        "command": ".古修秘匣 20000",
                        "batch_timeout_seconds": 30,
                        "on_deadline_exceeded": "fail",
                        "wait_reply": {
                            "timeout_seconds": 10,
                            "retry_keywords": ["分赃对峙中"],
                            "retry_delay_regex": r"稍等\s*(\d+)\s*分钟",
                            "retry_delay_unit": "minutes",
                            "retry_delay_buffer_seconds": 30,
                            "retry_default_delay_seconds": 150,
                            "retry_max_delay_seconds": 600,
                            "max_retry_attempts": 3,
                        },
                    }
                ],
            },
        )
        watch_called_dl = {"n": 0}
        monkeypatch.setattr(
            pe_module.message_engine,
            "send_and_wait_reply",
            lambda *a, **kw: asyncio.sleep(
                0,
                result=InteractiveResult(False, "retry", sent_message_id=201, bot_reply_text=BUSY_REPLY_TEXT, bot_reply_msg_id=202),
            ),
        )

        async def _forbid_watch_dl(*a, **kw):
            watch_called_dl["n"] += 1
            return InteractiveResult(True, "completed")

        monkeypatch.setattr(pe_module.message_engine, "watch_human_verify", _forbid_watch_dl)
        run_dl = await PlaybookExecutor().trigger_run(pb_dl, 1, raw_factory, wait_completion=True)
        assert run_dl is not None and run_dl.status == PlaybookRunStatus.FAILED
        assert watch_called_dl["n"] == 0  # 需等 90s >= 30s 批次超时，直接拦截绝不白等
        assert "截止时间窗" in (run_dl.error_message or "")
        await _assert_all_locks_released(raw_factory)
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_ac06_retry_exhausted_no_false_hv_and_multi_member_aggregation(monkeypatch):
    """AC06：重试上限耗尽收口 FAILED 且不误停号 + 多成员 sequential 单成员耗尽不阻断后续成员满足 min_success + 等待期自证精准停号。"""
    engine, raw_factory = await _make_db()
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

    try:
        async with raw_factory() as db:
            db.add(AdminUser(id=1, username="admin", password_hash="x", is_active=True))
            db.add(Group(id=1, owner_user_id=1, chat_id=-1001, name="修仙主群", is_active=True))
            db.add_all(
                [
                    Account(id=1, owner_user_id=1, name="账号1", session_data="s1", is_active=True, status=AccountStatus.ACTIVE),
                    Account(id=2, owner_user_id=1, name="账号2", session_data="s2", is_active=True, status=AccountStatus.ACTIVE),
                ]
            )
            await db.commit()

        # 1. 单成员连续 4 次占用（首轮 + 3 次重试）-> FAILED，账号保持 active
        pb_exhaust = await _create_pb_from_dict(
            raw_factory,
            {
                "code": "retry_exhaust_single",
                "name": "单号耗尽",
                "exclusive_lock": True,
                "roles": {"leader": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1}},
                "steps": [
                    {
                        "id": "open",
                        "type": "send_command",
                        "target_role": "leader",
                        "execution_mode": "single",
                        "command": ".古修秘匣 20000",
                        "wait_reply": {
                            "timeout_seconds": 5,
                            "retry_keywords": ["分赃对峙中"],
                            "retry_default_delay_seconds": 1,
                            "retry_max_delay_seconds": 5,
                            "max_retry_attempts": 3,
                        },
                    }
                ],
            },
        )
        attempts_ex = {"n": 0}

        async def _always_busy(account, group, content, **kwargs):
            attempts_ex["n"] += 1
            return InteractiveResult(
                False,
                "retry",
                sent_message_id=100 + attempts_ex["n"],
                bot_reply_text=BUSY_REPLY_TEXT,
                bot_reply_msg_id=200 + attempts_ex["n"],
            )

        monkeypatch.setattr(pe_module.message_engine, "send_and_wait_reply", _always_busy)
        monkeypatch.setattr(
            pe_module.message_engine,
            "watch_human_verify",
            lambda *a, **kw: asyncio.sleep(0, result=InteractiveResult(True, "completed")),
        )

        run_ex = await PlaybookExecutor().trigger_run(pb_exhaust, 1, raw_factory, wait_completion=True)
        assert run_ex is not None and run_ex.status == PlaybookRunStatus.FAILED
        assert attempts_ex["n"] == 4  # 1 首轮 + 3 次重试
        async with raw_factory() as db:
            acc1 = await db.get(Account, 1)
            assert acc1.is_active is True  # 严禁误标反挂机停号
            steps_ex = list(
                (await db.execute(select(PlaybookRunStep).where(PlaybookRunStep.run_id == run_ex.id).order_by(PlaybookRunStep.id)))
                .scalars()
                .all()
            )
            assert [s.status for s in steps_ex] == [
                PlaybookStepStatus.SKIPPED,
                PlaybookStepStatus.SKIPPED,
                PlaybookStepStatus.SKIPPED,
                PlaybookStepStatus.FAILED,
            ]
            assert "最大重试次数" in (steps_ex[-1].error_message or "")

        # 2. CR-PLAN-12：多成员 sequential + min_success=1：账号 1 重试耗尽后继续执行账号 2 成功，整步 COMPLETED
        pb_seq = await _create_pb_from_dict(
            raw_factory,
            {
                "code": "retry_seq_min_success",
                "name": "多成员耗尽聚合",
                "exclusive_lock": True,
                "roles": {"team": {"selector": {"mode": "explicit", "account_ids": [1, 2]}, "min_count": 2}},
                "steps": [
                    {
                        "id": "open_seq",
                        "type": "send_command",
                        "target_role": "team",
                        "execution_mode": "sequential",
                        "min_success": 1,
                        "command": ".测试命令",
                        "wait_reply": {
                            "timeout_seconds": 5,
                            "retry_keywords": ["分赃对峙中"],
                            "retry_default_delay_seconds": 1,
                            "retry_max_delay_seconds": 5,
                            "max_retry_attempts": 1,
                        },
                    }
                ],
            },
        )
        seq_calls: list[int] = []

        async def _acc1_busy_acc2_ok(account, group, content, **kwargs):
            seq_calls.append(account.id)
            if account.id == 1:
                return InteractiveResult(False, "retry", sent_message_id=301, bot_reply_text=BUSY_REPLY_TEXT, bot_reply_msg_id=302)
            return InteractiveResult(True, "success", sent_message_id=303, bot_reply_text="ok", bot_reply_msg_id=304)

        monkeypatch.setattr(pe_module.message_engine, "send_and_wait_reply", _acc1_busy_acc2_ok)
        run_seq = await PlaybookExecutor().trigger_run(pb_seq, 1, raw_factory, wait_completion=True)
        assert run_seq is not None and run_seq.status == PlaybookRunStatus.COMPLETED
        assert seq_calls == [1, 1, 2]  # 账号 1 耗尽 2 次后继续执行账号 2 并达成 min_success=1

        # 3. 占用等待期间 watch_human_verify 命中跨参与账号 B 的自证 -> 立刻 HUMAN_PAUSED 且精准停用 B（A 保持 active）
        monkeypatch.setattr(
            pe_module.message_engine,
            "send_and_wait_reply",
            lambda *a, **kw: asyncio.sleep(
                0,
                result=InteractiveResult(False, "retry", sent_message_id=401, bot_reply_text=BUSY_REPLY_TEXT, bot_reply_msg_id=402),
            ),
        )
        monkeypatch.setattr(
            pe_module.message_engine,
            "watch_human_verify",
            lambda *a, **kw: asyncio.sleep(
                0,
                result=InteractiveResult(
                    False,
                    "human_verify",
                    bot_reply_text="@账号2 请完成 .自证",
                    bot_reply_msg_id=405,
                    human_verify_account_id=2,
                    error="等待期间命中反挂机验证关键词: 自证",
                ),
            ),
        )
        run_wait_hv = await PlaybookExecutor().trigger_run(pb_seq, 1, raw_factory, wait_completion=True)
        assert run_wait_hv is not None and run_wait_hv.status == PlaybookRunStatus.HUMAN_PAUSED
        async with raw_factory() as db:
            acc1 = await db.get(Account, 1)
            acc2 = await db.get(Account, 2)
            assert acc1.is_active is True
            assert acc2.is_active is False
        await _assert_all_locks_released(raw_factory)
    finally:
        await engine.dispose()


# =====================================================================
# AC07：原始强类型校验、导入预演一致、旧剧本零污染与全路径三层容量矩阵
# =====================================================================
@pytest.mark.asyncio
async def test_ac07_strict_validation_import_dry_run_legacy_compat_and_capacity_matrix(monkeypatch):
    # 1. Pydantic 原始模型强类型校验与定向误放拦截（CR-PLAN-06）
    base_role = {"leader": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1}}

    invalid_payloads = [
        # 数字字符串 max_retry_attempts
        {
            "id": "s1",
            "type": "send_command",
            "target_role": "leader",
            "command": ".x",
            "wait_reply": {"retry_keywords": ["占用"], "max_retry_attempts": "3"},
        },
        # 布尔值 retry_delay_buffer_seconds
        {
            "id": "s1",
            "type": "send_command",
            "target_role": "leader",
            "command": ".x",
            "wait_reply": {"retry_keywords": ["占用"], "max_retry_attempts": 3, "retry_delay_buffer_seconds": True},
        },
        # 仅填 retry_keywords 但未设 max_retry_attempts
        {
            "id": "s1",
            "type": "send_command",
            "target_role": "leader",
            "command": ".x",
            "wait_reply": {"retry_keywords": ["占用"]},
        },
        # 仅填 max_retry_attempts 但无 retry_keywords
        {
            "id": "s1",
            "type": "send_command",
            "target_role": "leader",
            "command": ".x",
            "wait_reply": {"max_retry_attempts": 2},
        },
        # 未启用重试但残留 retry_delay_unit（禁止静默丢弃）
        {
            "id": "s1",
            "type": "send_command",
            "target_role": "leader",
            "command": ".x",
            "wait_reply": {"retry_delay_unit": "seconds"},
        },
        # 步骤顶层误放 retry_keywords（CR-PLAN-06：必须在 Pydantic 原始阶段拦截！）
        {
            "id": "s1",
            "type": "send_command",
            "target_role": "leader",
            "command": ".x",
            "retry_keywords": ["占用"],
            "max_retry_attempts": 3,
        },
        # wait_reply 内误放 pre_send_command
        {
            "id": "s1",
            "type": "send_command",
            "target_role": "leader",
            "command": ".x",
            "wait_reply": {"pre_send_command": "1"},
        },
        # 仅配 pre_send_delay_seconds 无 pre_send_command
        {
            "id": "s1",
            "type": "send_command",
            "target_role": "leader",
            "command": ".x",
            "pre_send_delay_seconds": 1.0,
        },
        # 非 send_command 配 pre_send_command
        {
            "id": "w1",
            "type": "wait",
            "mode": "fixed",
            "duration_seconds": 3,
            "pre_send_command": "1",
        },
        # ReDoS 嵌套量词正则
        {
            "id": "s1",
            "type": "send_command",
            "target_role": "leader",
            "command": ".x",
            "wait_reply": {"retry_keywords": ["占用"], "max_retry_attempts": 2, "retry_delay_regex": "(a+)+$"},
        },
        # retry_max_delay_seconds < retry_default_delay_seconds
        {
            "id": "s1",
            "type": "send_command",
            "target_role": "leader",
            "command": ".x",
            "wait_reply": {
                "retry_keywords": ["占用"],
                "max_retry_attempts": 2,
                "retry_default_delay_seconds": 200,
                "retry_max_delay_seconds": 100,
            },
        },
        # NaN / Inf
        {
            "id": "s1",
            "type": "send_command",
            "target_role": "leader",
            "command": ".x",
            "pre_send_command": "1",
            "pre_send_delay_seconds": float("nan"),
        },
    ]
    for bad_step in invalid_payloads:
        with pytest.raises(ValidationError):
            PlaybookCreate(code="bad_pb", name="非法剧本", roles=base_role, steps=[bad_step])
        with pytest.raises(ValidationError):
            PlaybookUpdate(steps=[bad_step])
        with pytest.raises(ValidationError):
            CommandSetBundleV1.model_validate(
                {
                    "schema_version": "1.0",
                    "playbooks": [{"code": "bad_pb", "name": "非法剧本", "roles": base_role, "steps": [bad_step]}],
                }
            )

    # 2. CR-PLAN-03：exclusive_lock=False + max_retry_attempts>0 -> CommandSetBundleV1 导入 dry_run=True 与 False 均拒绝且 0 DB 写入
    engine, raw_factory = await _make_db()
    try:
        async with raw_factory() as db:
            db.add(AdminUser(id=1, username="admin", password_hash="x", is_active=True))
            db.add(Group(id=1, owner_user_id=1, chat_id=-1001, name="修仙主群", is_active=True))
            db.add(Account(id=1, owner_user_id=1, name="主号", is_active=True, status=AccountStatus.ACTIVE))
            await db.commit()

        bad_excl_bundle = CommandSetBundleV1.model_validate(
            {
                "schema_version": "1.0",
                "defaults": {"group_id": 1},
                "playbooks": [
                    {
                        "code": "bad_non_excl_retry",
                        "name": "非独占重试非法",
                        "exclusive_lock": False,
                        "roles": base_role,
                        "steps": [
                            {
                                "id": "open",
                                "type": "send_command",
                                "target_role": "leader",
                                "command": ".古修秘匣 20000",
                                "wait_reply": {"retry_keywords": ["分赃对峙中"], "max_retry_attempts": 3},
                            }
                        ],
                    }
                ],
            }
        )
        for dry_flag in (True, False):
            async with raw_factory() as db:
                with pytest.raises(CommandSetValidationError, match="exclusive_lock"):
                    await CommandSetService.import_bundle(db, 1, bad_excl_bundle, dry_run=dry_flag)
                rows = list((await db.execute(select(Playbook))).scalars().all())
                assert rows == []  # 0 DB 写入
    finally:
        await engine.dispose()

    # 3. 旧剧本未启用新字段 -> _clean_step_dict 输出 0 新键（100% 字节一致）
    legacy_step = {
        "id": "legacy_send",
        "type": "send_command",
        "target_role": "leader",
        "execution_mode": "single",
        "command": ".签到",
        "wait_reply": {
            "timeout_seconds": 15.0,
            "poll_interval_seconds": 1.0,
            "extract_vars": {},
            "required_vars": [],
            "success_keywords": ["成功"],
            "failure_keywords": ["失败"],
        },
        "on_error": "abort",
    }
    cleaned_legacy = _clean_step_dict(legacy_step)
    assert cleaned_legacy == legacy_step
    assert "pre_send_command" not in cleaned_legacy
    assert "retry_keywords" not in cleaned_legacy["wait_reply"]
    assert "max_retry_attempts" not in cleaned_legacy["wait_reply"]

    # 显式 0 值保留验证
    zero_step = _clean_step_dict(
        {
            "id": "z1",
            "type": "send_command",
            "target_role": "leader",
            "execution_mode": "single",
            "pre_send_command": "1",
            "pre_send_delay_seconds": 0.0,
            "command": ".x",
            "wait_reply": {
                "timeout_seconds": 15.0,
                "poll_interval_seconds": 1.0,
                "retry_keywords": ["占用"],
                "retry_delay_buffer_seconds": 0.0,
                "max_retry_attempts": 2,
            },
        }
    )
    assert zero_step["pre_send_delay_seconds"] == 0.0
    assert zero_step["wait_reply"]["retry_delay_buffer_seconds"] == 0.0

    # 4. CR-PLAN-07 数学反例复现：60s 窗口，前置 3 条 + 10s + 重试步骤(30s 间隔，最多 3 次) + 后置 3 条 -> k=1 成功时峰值=8！
    roles_counter = {
        "r1": {"selector": {"mode": "explicit", "account_ids": [1, 2, 3]}, "min_count": 3},
        "leader": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1},
    }
    steps_counter = [
        {"id": "before3", "type": "send_command", "target_role": "r1", "execution_mode": "sequential", "command": ".a"},
        {"id": "w10", "type": "wait", "mode": "fixed", "duration_seconds": 10},
        {
            "id": "mid_retry",
            "type": "send_command",
            "target_role": "leader",
            "execution_mode": "single",
            "command": ".mid",
            "wait_reply": {
                "timeout_seconds": 10,
                "retry_keywords": ["占用"],
                "retry_delay_unit": "seconds",
                "retry_delay_buffer_seconds": 0,
                "retry_default_delay_seconds": 30,
                "retry_max_delay_seconds": 120,
                "max_retry_attempts": 3,
            },
        },
        {"id": "after3", "type": "send_command", "target_role": "r1", "execution_mode": "sequential", "command": ".b"},
    ]
    cap_counter = PlaybookService.estimate_rate_capacity(
        roles_counter,
        steps_counter,
        group_rate_limit=7,
        global_rate_limit=30,
        account_rate_limit=10,
        rate_window_seconds=60,
    )
    assert cap_counter.estimated_peak_group_messages == 8
    assert cap_counter.is_sufficient is False  # 群限流 7 必须拦截！

    cap_counter_8 = PlaybookService.estimate_rate_capacity(
        roles_counter,
        steps_counter,
        group_rate_limit=8,
        global_rate_limit=30,
        account_rate_limit=10,
        rate_window_seconds=60,
    )
    assert cap_counter_8.is_sufficient is True

    # 5. CR-PLAN-08：古修秘匣模板静态保守上界验证（群峰值=10 / 单号峰值=4；群限流 9 拦截、10 放行；90s 重试不叠加上一轮 60s 窗）
    mixia_tpl = _get_template_playbook("activity_guxiu_mixia")
    cap_9 = PlaybookService.estimate_rate_capacity(
        mixia_tpl["roles"],
        mixia_tpl["steps"],
        vars_map=mixia_tpl["vars"],
        group_rate_limit=9,
        global_rate_limit=30,
        account_rate_limit=10,
        rate_window_seconds=60,
    )
    assert cap_9.estimated_peak_group_messages == 10
    assert cap_9.estimated_peak_account_messages == 4
    assert cap_9.is_sufficient is False

    cap_10 = PlaybookService.estimate_rate_capacity(
        mixia_tpl["roles"],
        mixia_tpl["steps"],
        vars_map=mixia_tpl["vars"],
        group_rate_limit=10,
        global_rate_limit=30,
        account_rate_limit=4,
        rate_window_seconds=60,
    )
    assert cap_10.estimated_peak_group_messages == 10
    assert cap_10.estimated_peak_account_messages == 4
    assert cap_10.is_sufficient is True

    # 6. CR-PLAN-07：30/40/60/90/120s 窗口矩阵 + by_task_set 动态人数复检
    # k=0: [0×3, 10×4]=7; k=1: [0×3, 10, 40×4]=8(win=60); k=2: [0×3, 10, 40, 70×4]=9(win=90); k=3: [0×3, 10, 40, 70, 100×4]=10(win=120)
    for win_s, expected_peak in [(30, 7), (40, 7), (60, 8), (90, 9), (120, 10)]:
        cap_w = PlaybookService.estimate_rate_capacity(
            roles_counter,
            steps_counter,
            group_rate_limit=100,
            global_rate_limit=100,
            account_rate_limit=100,
            rate_window_seconds=win_s,
        )
        assert cap_w.estimated_peak_group_messages == expected_peak, f"win={win_s}"

    # 真实 RateLimiter 滑窗对照：60s 窗口、群限流 7、k=1（t=0×3, 10, 40×4）第 8 条在 t=40 撞真实限流！
    from app.schemas.system_setting import RateLimitConfigValues

    clock_rl = _FakeClock()
    monkeypatch.setattr(rl_module, "redis", _SlidingWindowRedisStub(clock_rl))
    monkeypatch.setattr(
        rl_module.rate_limiter,
        "_get_effective_config",
        lambda _dbf=None: asyncio.sleep(
            0,
            result=RateLimitConfigValues(
                enabled=True,
                global_limit=30,
                account_limit=10,
                group_limit=7,
                window_seconds=60,
            ),
        ),
    )
    rl_results: list[bool] = []
    for t_ev, acc_id in [(0, 1), (0, 2), (0, 3), (10, 1), (40, 1), (40, 1), (40, 2), (40, 3)]:
        clock_rl.t = float(t_ev)
        rc = await rl_module.rate_limiter.check_all(acc_id, 1)
        rl_results.append(bool(rc["allowed"]))
    assert rl_results == [True, True, True, True, True, True, True, False]

    # by_task_set 动态人数复检（无 limit，3 人任务集合 × (前置 1 + 正式 1) = 6 > 群限流 5 -> 实查阻断）
    engine2, raw_factory2 = await _make_db()
    try:
        from app.models.task_set import TaskSet
        from app.models.task_set_account import TaskSetAccount

        async with raw_factory2() as db:
            db.add(AdminUser(id=1, username="admin", password_hash="x", is_active=True))
            db.add(Group(id=1, owner_user_id=1, chat_id=-1001, name="修仙主群", is_active=True))
            db.add_all(
                [
                    Account(id=1, owner_user_id=1, name="号1", is_active=True, status=AccountStatus.ACTIVE),
                    Account(id=2, owner_user_id=1, name="号2", is_active=True, status=AccountStatus.ACTIVE),
                    Account(id=3, owner_user_id=1, name="号3", is_active=True, status=AccountStatus.ACTIVE),
                ]
            )
            ts = TaskSet(id=10, owner_user_id=1, group_id=1, name="动态秘匣集", is_active=True)
            db.add(ts)
            await db.flush()
            db.add_all(
                [
                    TaskSetAccount(task_set_id=10, account_id=1),
                    TaskSetAccount(task_set_id=10, account_id=2),
                    TaskSetAccount(task_set_id=10, account_id=3),
                ]
            )
            await db.commit()

        cfg = get_settings()
        monkeypatch.setattr(cfg, "GROUP_RATE_LIMIT", 5)
        from app.services.system_setting_service import SystemSettingService
        SystemSettingService.invalidate_rate_limit_cache()
        pb_ts_id = await _create_pb_from_dict(
            raw_factory2,
            {
                "code": "by_ts_pre_send_cap",
                "name": "任务集合前置容量复检",
                "roles": {"team": {"selector": {"mode": "by_task_set", "task_set_id": 10}, "min_count": 1}},
                "steps": [
                    {
                        "id": "s1",
                        "type": "send_command",
                        "target_role": "team",
                        "execution_mode": "sequential",
                        "pre_send_command": "1",
                        "pre_send_delay_seconds": 0.0,
                        "command": ".ping",
                    }
                ],
            },
        )
        with pytest.raises(PlaybookCapacityBlockedError) as exc_ts:
            await PlaybookExecutor().trigger_run(pb_ts_id, 1, raw_factory2, enforce_rate_limit_check=True)
        assert exc_ts.value.capacity_check.estimated_peak_group_messages == 6
    finally:
        await engine2.dispose()


# =====================================================================
# CR-CODE-01：真实 MessageEngine 统一 P1 广播身份冲突矩阵（4 反例 + 1 正例）
# =====================================================================
@pytest.mark.asyncio
async def test_cr_code_01_unified_p1_broadcast_identity_conflict_matrix(monkeypatch):
    me = MessageEngine()
    acc_a = Account(id=1, name="大号", account_type=AccountType.USER, session_data="sa", is_active=True)
    grp = Group(id=1, chat_id=-1001)
    own_names = {1: "大号", 2: "小号1"}

    def _make_client(bot_messages: list[Any]):
        sent_seq = {"id": 100}

        class _Client:
            def is_connected(self):
                return True

            async def disconnect(self):
                pass

            async def get_me(self):
                return SimpleNamespace(id=101, username="accA", first_name="大号", last_name="")

            async def get_entity(self, target):
                if str(target) == "@game_bot":
                    return SimpleNamespace(id=9999, username="game_bot")
                return SimpleNamespace(id=-1001)

            async def send_message(self, entity, content):
                sent_seq["id"] += 1
                return SimpleNamespace(id=sent_seq["id"])

            async def get_messages(self, entity, ids=None, limit=25, min_id=0, reverse=False, reply_to=None):
                if ids is not None:
                    id_set = set(ids)
                    return [m for m in bot_messages if m.id in id_set]
                if min_id == 0 and limit == 1:
                    return [SimpleNamespace(id=100, out=False, sender_id=9999, raw_text="init")]
                return [m for m in bot_messages if m.id > min_id]

        return _Client()

    # 4 种反例消息（均不得触发误停号）
    uid_conflict_msg = SimpleNamespace(
        id=105,
        out=False,
        sender_id=9999,
        raw_text="@小号1 请完成自证",
        entities=[tl_types.MessageEntityMentionName(offset=0, length=4, user_id=99999)],
        reply_to=None,
    )
    negative_msgs = [
        ("self_plus_external", SimpleNamespace(id=102, out=False, sender_id=9999, raw_text="@accA @extX 请完成自证", entities=[], reply_to=None)),
        ("uid_overrides_text_name", uid_conflict_msg),
        ("external_only_any_mode", SimpleNamespace(id=103, out=False, sender_id=9999, raw_text="@extX 请完成自证", entities=[], reply_to=None)),
    ]

    for case_name, msg in negative_msgs:
        monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s, m=msg: asyncio.sleep(0, result=_make_client([m])))
        # 1) send_and_wait_reply (reply_match_mode="any" 最严格防漏测)
        res_any = await me.send_and_wait_reply(
            acc_a,
            grp,
            ".古修秘匣 20000",
            bot_identifier="@game_bot",
            timeout_seconds=0.12,
            poll_interval_seconds=0.05,
            reply_match_mode="any",
            success_keywords=["开启成功"],
            human_verify_keywords=["自证"],
            own_account_names=own_names,
        )
        assert res_any.status != "human_verify", f"send_and_wait_reply(any) 误停: {case_name}"

        # 2) watch_human_verify
        res_watch = await me.watch_human_verify(
            acc_a,
            grp,
            bot_identifier="@game_bot",
            human_verify_keywords=["自证"],
            duration_seconds=0.12,
            poll_interval_seconds=0.05,
            after_message_id=100,
            own_account_names=own_names,
        )
        assert res_watch.status == "completed", f"watch_human_verify 误停: {case_name}"

        # 3) wait_for_bot_message (无 ownership_match 共享广播)
        res_wait = await me.wait_for_bot_message(
            acc_a,
            grp,
            bot_identifier="@game_bot",
            keywords=["和平分宝"],
            human_verify_keywords=["自证"],
            duration_seconds=0.12,
            poll_interval_seconds=0.05,
            after_message_id=100,
            own_account_names=own_names,
            ownership_match=None,
            on_timeout="continue",
        )
        assert res_wait.status == "timeout", f"wait_for_bot_message 误停: {case_name}"

    # 5) 正例：唯一点名参与账号 B（无冲突 UID、无外部 @）-> 三条入口均精准归因 B(id=2)
    pos_msg = SimpleNamespace(
        id=106,
        out=False,
        sender_id=9999,
        raw_text="@小号1 请完成自证",
        entities=[],
        reply_to=None,
    )
    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=_make_client([pos_msg])))
    r1 = await me.send_and_wait_reply(
        acc_a,
        grp,
        ".古修秘匣 20000",
        bot_identifier="@game_bot",
        timeout_seconds=0.2,
        poll_interval_seconds=0.05,
        reply_match_mode="direct_or_mention",
        success_keywords=["开启成功"],
        human_verify_keywords=["自证"],
        own_account_names=own_names,
    )
    assert r1.status == "human_verify" and r1.human_verify_account_id == 2

    r2 = await me.watch_human_verify(
        acc_a,
        grp,
        bot_identifier="@game_bot",
        human_verify_keywords=["自证"],
        duration_seconds=0.2,
        poll_interval_seconds=0.05,
        after_message_id=100,
        own_account_names=own_names,
    )
    assert r2.status == "human_verify" and r2.human_verify_account_id == 2

    r3 = await me.wait_for_bot_message(
        acc_a,
        grp,
        bot_identifier="@game_bot",
        keywords=["和平分宝"],
        human_verify_keywords=["自证"],
        duration_seconds=0.2,
        poll_interval_seconds=0.05,
        after_message_id=100,
        own_account_names=own_names,
        ownership_match=None,
    )
    assert r3.status == "human_verify" and r3.human_verify_account_id == 2


# =====================================================================
# CR-CODE-02：永久钉选复检抗 >10 条消息淘汰 + 重试正式轮询跨阶段原地编辑检出
# =====================================================================
@pytest.mark.asyncio
async def test_cr_code_02_pinned_recheck_survives_eviction_and_retry_round_edit(monkeypatch):
    me = MessageEngine()
    acc_a = Account(id=1, name="大号", account_type=AccountType.USER, session_data="sa", is_active=True)
    grp = Group(id=1, chat_id=-1001)

    # A. watch_human_verify：初始占用消息 101，同群插入 12 条新消息 (>10) 后原地编辑 101 为自证 -> 必须检出
    busy_msg_state = {"text": BUSY_REPLY_TEXT}
    poll_count = {"n": 0}
    noise_msgs = [
        SimpleNamespace(id=102 + i, out=False, sender_id=9999, raw_text=f"他人普通公告 {i}", reply_to=None)
        for i in range(12)
    ]

    class _EvictionClient:
        def is_connected(self):
            return True

        async def disconnect(self):
            pass

        async def get_me(self):
            return SimpleNamespace(id=101, username="accA", first_name="大号", last_name="")

        async def get_entity(self, target):
            if str(target) == "@game_bot":
                return SimpleNamespace(id=9999, username="game_bot")
            return SimpleNamespace(id=-1001)

        async def send_message(self, entity, content):
            return SimpleNamespace(id=120)

        async def get_messages(self, entity, ids=None, limit=25, min_id=0, reverse=False, reply_to=None):
            if ids is not None:
                id_set = set(ids)
                res = []
                if 101 in id_set:
                    res.append(
                        SimpleNamespace(
                            id=101,
                            out=False,
                            sender_id=9999,
                            raw_text=busy_msg_state["text"],
                            reply_to=SimpleNamespace(reply_to_msg_id=100),
                        )
                    )
                for nm in noise_msgs:
                    if nm.id in id_set:
                        res.append(nm)
                return res
            if min_id == 0 and limit == 1:
                return [SimpleNamespace(id=113, out=False, sender_id=9999, raw_text="latest")]
            poll_count["n"] += 1
            if poll_count["n"] == 1:
                return [m for m in noise_msgs if m.id > min_id]
            # 第 2 轮已超过 10 条新消息后再原地编辑 101 为自证
            busy_msg_state["text"] = "原地编辑：请完成 .自证"
            return []

    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=_EvictionClient()))
    res_w = await me.watch_human_verify(
        acc_a,
        grp,
        bot_identifier="@game_bot",
        human_verify_keywords=["自证"],
        duration_seconds=0.5,
        poll_interval_seconds=0.05,
        after_message_id=101,
        recheck_message_ids={101},
        own_sent_msg_ids={100},
        own_sent_msg_accounts={100: 1},
        own_account_names={1: "大号"},
    )
    assert res_w.status == "human_verify"
    assert res_w.bot_reply_msg_id == 101
    assert res_w.human_verify_account_id == 1

    # B. 重试正式轮询 send_and_wait_reply：透传旧占用消息 101（ID <= scan_floor），第 1 轮未变不重触发 retry，第 2 轮原地编辑为自证立刻检出
    busy_msg_state["text"] = BUSY_REPLY_TEXT
    poll_count["n"] = 0
    res_retry_edit = await me.send_and_wait_reply(
        acc_a,
        grp,
        ".古修秘匣 20000",
        bot_identifier="@game_bot",
        timeout_seconds=0.5,
        poll_interval_seconds=0.05,
        retry_keywords=["分赃对峙中"],
        success_keywords=["开启成功"],
        human_verify_keywords=["自证"],
        p1_after_message_id=113,
        recheck_message_ids={101},
        own_sent_msg_ids={100},
        own_sent_msg_accounts={100: 1},
        own_account_names={1: "大号"},
    )
    assert res_retry_edit.status == "human_verify"
    assert res_retry_edit.bot_reply_msg_id == 101
    assert res_retry_edit.human_verify_account_id == 1

    # C. wait_for_bot_message：exclude_message_ids={101}，经历 12 条新消息淘汰后原地编辑 101 仍检出 P1
    busy_msg_state["text"] = BUSY_REPLY_TEXT
    poll_count["n"] = 0
    res_wait_edit = await me.wait_for_bot_message(
        acc_a,
        grp,
        bot_identifier="@game_bot",
        keywords=["和平分宝"],
        human_verify_keywords=["自证"],
        duration_seconds=0.5,
        poll_interval_seconds=0.05,
        after_message_id=101,
        exclude_message_ids={101},
        own_sent_msg_ids={100},
        own_sent_msg_accounts={100: 1},
        own_account_names={1: "大号"},
    )
    assert res_wait_edit.status == "human_verify"
    assert res_wait_edit.bot_reply_msg_id == 101
    assert res_wait_edit.human_verify_account_id == 1


# =====================================================================
# CR-CODE-03：发信成功后断连异常不触发重发 + 前置唤醒与占用重试均传 max_retries=0
# =====================================================================
@pytest.mark.asyncio
async def test_cr_code_03_pre_send_single_shot_and_post_send_disconnect_no_retry(monkeypatch):
    me = MessageEngine()
    acc = Account(id=1, name="大号", account_type=AccountType.USER, session_data="sa", is_active=True)
    grp = Group(id=1, chat_id=-1001)
    send_calls = {"n": 0}

    class _DisconnectFailClient:
        def is_connected(self):
            return True

        async def get_entity(self, target):
            return SimpleNamespace(id=-1001)

        async def send_message(self, entity, content):
            send_calls["n"] += 1
            return SimpleNamespace(id=501)

        async def disconnect(self):
            raise RuntimeError("disconnect transport glitch")

    monkeypatch.setattr(
        me_module.telethon_manager,
        "get_client",
        lambda _s: asyncio.sleep(0, result=_DisconnectFailClient()),
    )
    res = await me.send(acc, grp, "1", max_retries=2)
    assert res.success is True
    assert res.message_id == 501
    assert send_calls["n"] == 1  # 严禁因 disconnect 异常重发

    # 验证执行器调用前置唤醒和启用 busy retry 的正式命令均显式传递 max_retries=0
    engine, raw_factory = await _make_db()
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
    try:
        async with raw_factory() as db:
            db.add(AdminUser(id=1, username="admin", password_hash="x", is_active=True))
            db.add(Group(id=1, owner_user_id=1, chat_id=-1001, name="修仙主群", is_active=True))
            db.add(Account(id=1, owner_user_id=1, name="大号", session_data="sa", is_active=True, status=AccountStatus.ACTIVE))
            await db.commit()

        pb_id = await _create_pb_from_dict(
            raw_factory,
            {
                "code": "check_zero_transport_retries",
                "name": "检查单次底层发送",
                "exclusive_lock": True,
                "roles": {"leader": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1}},
                "steps": [
                    {
                        "id": "open",
                        "type": "send_command",
                        "target_role": "leader",
                        "execution_mode": "single",
                        "pre_send_command": "1",
                        "pre_send_delay_seconds": 0.0,
                        "command": ".古修秘匣 20000",
                        "wait_reply": {
                            "timeout_seconds": 5,
                            "success_keywords": ["发起"],
                            "retry_keywords": ["分赃对峙中"],
                            "max_retry_attempts": 2,
                        },
                    }
                ],
            },
        )
        observed_pre_retries: list[Any] = []
        observed_main_retries: list[Any] = []

        async def _spy_send(account, group, content, **kwargs):
            observed_pre_retries.append(kwargs.get("max_retries"))
            return SendResult(success=True, message_id=701)

        async def _spy_send_wait(account, group, content, **kwargs):
            observed_main_retries.append(kwargs.get("max_retries"))
            return InteractiveResult(True, "success", sent_message_id=702, bot_reply_text="发起", bot_reply_msg_id=703)

        monkeypatch.setattr(pe_module.message_engine, "send", _spy_send)
        monkeypatch.setattr(pe_module.message_engine, "send_and_wait_reply", _spy_send_wait)
        run_r = await PlaybookExecutor().trigger_run(pb_id, 1, raw_factory, wait_completion=True)
        assert run_r is not None and run_r.status == PlaybookRunStatus.COMPLETED
        assert observed_pre_retries == [0]
        assert observed_main_retries == [0]
    finally:
        await engine.dispose()


# =====================================================================
# CR-CODE-04：阻塞型 Fake Telethon 客户端验证真实 watch_human_verify 立即响应取消与失锁
# =====================================================================
@pytest.mark.asyncio
async def test_cr_code_04_watch_human_verify_blocking_io_cancel_and_lock_loss(monkeypatch):
    me = MessageEngine()
    acc = Account(id=1, name="大号", account_type=AccountType.USER, session_data="sa", is_active=True)
    grp = Group(id=1, chat_id=-1001)

    entered_io = asyncio.Event()
    never_event = asyncio.Event()

    class _BlockingClient:
        def is_connected(self):
            return True

        async def disconnect(self):
            pass

        async def get_me(self):
            return SimpleNamespace(id=101, username="accA", first_name="大号", last_name="")

        async def get_entity(self, target):
            if str(target) == "@game_bot":
                return SimpleNamespace(id=9999, username="game_bot")
            return SimpleNamespace(id=-1001)

        async def get_messages(self, entity, **kwargs):
            entered_io.set()
            await never_event.wait()
            return []

    monkeypatch.setattr(
        me_module.telethon_manager,
        "get_client",
        lambda _s: asyncio.sleep(0, result=_BlockingClient()),
    )

    # 1. 直接验证真实 watch_human_verify 在 get_messages 与 disconnect 同时永久阻塞时：
    #    stop_event 可在有界时间内退出，且 disconnect 超时绝不覆盖已判定的 aborted 结果（CR-CODE-04）
    class _BlockingDisconnectClient(_BlockingClient):
        async def disconnect(self):
            await never_event.wait()

    monkeypatch.setattr(
        me_module.telethon_manager,
        "get_client",
        lambda _s: asyncio.sleep(0, result=_BlockingDisconnectClient()),
    )
    monkeypatch.setattr(me, "WATCH_CLOSE_TIMEOUT_SECONDS", 0.15)

    stop_ev = asyncio.Event()
    t0 = asyncio.get_running_loop().time()
    w_task = asyncio.create_task(
        me.watch_human_verify(
            acc,
            grp,
            bot_identifier="@game_bot",
            human_verify_keywords=["自证"],
            duration_seconds=120.0,
            poll_interval_seconds=2.0,
            after_message_id=100,
            stop_event=stop_ev,
        )
    )
    await asyncio.wait_for(entered_io.wait(), timeout=1.0)
    stop_ev.set()
    res_abort = await asyncio.wait_for(w_task, timeout=1.0)
    elapsed = asyncio.get_running_loop().time() - t0
    assert res_abort.status == "aborted"
    assert elapsed < 0.8

    # 还原无阻塞 disconnect 给子用例 2（保留阻塞 get_messages）
    monkeypatch.setattr(
        me_module.telethon_manager,
        "get_client",
        lambda _s: asyncio.sleep(0, result=_BlockingClient()),
    )

    # 2. 端到端验证执行器在真实 watch_human_verify I/O 阻塞期间遭遇 DB 失锁立即中断且 0 后续重试
    engine, raw_factory = await _make_db()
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
    try:
        async with raw_factory() as db:
            db.add(AdminUser(id=1, username="admin", password_hash="x", is_active=True))
            db.add(Group(id=1, owner_user_id=1, chat_id=-1001, name="修仙主群", is_active=True))
            db.add(Account(id=1, owner_user_id=1, name="大号", session_data="sa", is_active=True, status=AccountStatus.ACTIVE))
            await db.commit()

        pb_id = await _create_pb_from_dict(
            raw_factory,
            {
                "code": "real_watch_io_lock_loss",
                "name": "真实阻塞观察失锁中断",
                "exclusive_lock": True,
                "roles": {"leader": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1}},
                "steps": [
                    {
                        "id": "open",
                        "type": "send_command",
                        "target_role": "leader",
                        "execution_mode": "single",
                        "command": ".古修秘匣 20000",
                        "wait_reply": {
                            "timeout_seconds": 5,
                            "retry_keywords": ["分赃对峙中"],
                            "retry_default_delay_seconds": 120,
                            "retry_max_delay_seconds": 600,
                            "max_retry_attempts": 2,
                        },
                    }
                ],
            },
            bot_identifier="@game_bot",
        )
        entered_io.clear()
        sends_made = {"n": 0}

        async def _busy_once(*a, **kw):
            sends_made["n"] += 1
            return InteractiveResult(False, "retry", sent_message_id=100, bot_reply_text=BUSY_REPLY_TEXT, bot_reply_msg_id=101)

        monkeypatch.setattr(pe_module.message_engine, "send_and_wait_reply", _busy_once)
        monkeypatch.setattr(
            pe_module.message_engine,
            "watch_human_verify",
            MessageEngine.watch_human_verify.__get__(pe_module.message_engine),
        )

        exec_lock = PlaybookExecutor()
        monkeypatch.setattr(
            exec_lock,
            "_resolve_playbook_engine_config",
            lambda _dbf: asyncio.sleep(
                0,
                result={
                    "playbook_poll_interval_seconds": 0.1,
                    "playbook_heartbeat_interval_seconds": 0.05,
                    "playbook_running_lease_seconds": 60,
                    "playbook_drain_timeout_seconds": 5,
                    "regex_test_timeout_seconds": 1.0,
                },
            ),
        )
        run_task = asyncio.create_task(exec_lock.trigger_run(pb_id, 1, raw_factory, wait_completion=True))
        await asyncio.wait_for(entered_io.wait(), timeout=2.0)
        async with raw_factory() as db:
            ok_rel, _ = await AccountLockService.force_release_account_lock(db, 1, 1)
            assert ok_rel is True
        run_res = await asyncio.wait_for(run_task, timeout=2.0)
        assert run_res is not None and run_res.status == PlaybookRunStatus.FAILED
        assert sends_made["n"] == 1
        await _assert_all_locks_released(raw_factory)
    finally:
        await engine.dispose()


# =====================================================================
# CR-CODE-05：补齐 AC01/AC05/AC06/AC07 剩余必测矩阵
# =====================================================================
@pytest.mark.asyncio
async def test_cr_code_05_remaining_ac01_ac05_ac06_ac07_matrix(monkeypatch):
    engine, raw_factory = await _make_db()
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

    try:
        async with raw_factory() as db:
            db.add(AdminUser(id=1, username="admin", password_hash="x", is_active=True))
            db.add(Group(id=1, owner_user_id=1, chat_id=-1001, name="修仙主群", is_active=True))
            db.add_all(
                [
                    Account(id=1, owner_user_id=1, name="大号", session_data="sa", is_active=True, status=AccountStatus.ACTIVE),
                    Account(id=2, owner_user_id=1, name="小号1", session_data="sb", is_active=True, status=AccountStatus.ACTIVE),
                ]
            )
            await db.commit()

        # 1. AC01 专项反例：前置发送失败 / 前置限流拒绝 / 前置剩余窗口不足 / 前置直回自证 -> 0 正式命令发送
        pb_pre = await _create_pb_from_dict(
            raw_factory,
            {
                "code": "pre_neg_cases",
                "name": "前置反例集",
                "exclusive_lock": True,
                "roles": {"leader": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1}},
                "steps": [
                    {
                        "id": "open",
                        "type": "send_command",
                        "target_role": "leader",
                        "execution_mode": "single",
                        "pre_send_command": "1",
                        "pre_send_delay_seconds": 0.1,
                        "command": ".古修秘匣 20000",
                        "wait_reply": {"timeout_seconds": 2, "poll_interval_seconds": 0.05, "success_keywords": ["发起"]},
                    }
                ],
            },
            bot_identifier="@xiuxian_bot",
        )
        main_calls = {"n": 0}

        async def _forbid_main(*a, **kw):
            main_calls["n"] += 1
            return InteractiveResult(True, "success", sent_message_id=99, bot_reply_text="发起")

        monkeypatch.setattr(pe_module.message_engine, "send_and_wait_reply", _forbid_main)

        # 1a. 前置发送直接失败
        monkeypatch.setattr(
            pe_module.message_engine,
            "send",
            lambda *a, **kw: asyncio.sleep(0, result=SendResult(success=False, error="network fail")),
        )
        r_fail = await PlaybookExecutor().trigger_run(pb_pre, 1, raw_factory, wait_completion=True)
        assert r_fail is not None and r_fail.status == PlaybookRunStatus.FAILED
        assert main_calls["n"] == 0

        # 1b. 前置限流拒绝 -> 0 前置与 0 正式发送
        exec_rl = PlaybookExecutor()
        orig_isleep = exec_rl._interruptible_sleep

        async def _fast_rl_sleep(secs, *events):
            # 仅加速限流短退避，不影响后台 15s 心跳循环
            if secs <= 5.0:
                return await orig_isleep(0.005, *events)
            return await orig_isleep(secs, *events)

        monkeypatch.setattr(exec_rl, "_interruptible_sleep", _fast_rl_sleep)
        monkeypatch.setattr(
            pe_module.rate_limiter,
            "check_all",
            lambda _a, _g: asyncio.sleep(0, result={"allowed": False, "reason": "群限流触发"}),
        )
        r_rl = await exec_rl.trigger_run(pb_pre, 1, raw_factory, wait_completion=True)
        assert r_rl is not None and r_rl.status == PlaybookRunStatus.FAILED
        assert "前置唤醒" in (r_rl.error_message or "") and "限流" in (r_rl.error_message or "")
        assert main_calls["n"] == 0
        monkeypatch.setattr(
            pe_module.rate_limiter,
            "check_all",
            lambda _a, _g: asyncio.sleep(0, result={"allowed": True, "reason": ""}),
        )

        # 1c. 前置剩余窗口不足（batch_timeout_seconds=1.0 < pre_send_delay_seconds=5.0）-> 0 前置与 0 正式发送
        pb_win_short = await _create_pb_from_dict(
            raw_factory,
            {
                "code": "pre_window_short",
                "name": "前置窗口不足",
                "exclusive_lock": True,
                "roles": {"leader": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1}},
                "steps": [
                    {
                        "id": "open",
                        "type": "send_command",
                        "target_role": "leader",
                        "execution_mode": "single",
                        "pre_send_command": "1",
                        "pre_send_delay_seconds": 5.0,
                        "batch_timeout_seconds": 1.0,
                        "on_deadline_exceeded": "fail",
                        "command": ".古修秘匣 20000",
                        "wait_reply": {"timeout_seconds": 2, "success_keywords": ["发起"]},
                    }
                ],
            },
        )
        pre_sent_short = {"n": 0}

        async def _count_pre(*a, **kw):
            pre_sent_short["n"] += 1
            return SendResult(success=True, message_id=10)

        monkeypatch.setattr(pe_module.message_engine, "send", _count_pre)
        r_short = await PlaybookExecutor().trigger_run(pb_win_short, 1, raw_factory, wait_completion=True)
        assert r_short is not None and r_short.status == PlaybookRunStatus.FAILED
        assert pre_sent_short["n"] == 0 and main_calls["n"] == 0

        # 1d. 真实总线：前置 "1" 收到直回自证 -> 立刻 HUMAN_PAUSED，停用大号，0 正式发送
        monkeypatch.setattr(pe_module.message_engine, "send", MessageEngine.send.__get__(pe_module.message_engine))
        monkeypatch.setattr(
            pe_module.message_engine,
            "watch_human_verify",
            MessageEngine.watch_human_verify.__get__(pe_module.message_engine),
        )
        bus_direct = _FakeTelegramGroupBus()
        bus_direct.register_account(1, 80001, "accA", "大号")
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda _s: asyncio.sleep(0, result=bus_direct.make_client(1)),
        )

        def _on_pre_direct_hv(b: _FakeTelegramGroupBus, acc_id: int, mid: int, text: str):
            if text == "1":
                b.post_bot_message("请先发 .自证 完成验证", reply_to_msg_id=mid)

        bus_direct.on_send = _on_pre_direct_hv
        r_dir_hv = await PlaybookExecutor().trigger_run(pb_pre, 1, raw_factory, wait_completion=True)
        assert r_dir_hv is not None and r_dir_hv.status == PlaybookRunStatus.HUMAN_PAUSED
        assert [(a, t) for a, _, t in bus_direct.sent_log] == [(1, "1")]
        async with raw_factory() as db:
            a1 = await db.get(Account, 1)
            assert a1.is_active is False
            a1.is_active = True  # 恢复以便后续用例
            await db.commit()

        # 2. AC05 临发异步预检返回【成功】前触发真实事件（redis_lock_lost / cancel_event / 心跳 abort_event）+ DB 直接失效：
        #    同时覆盖【前置唤醒命令】与【正式业务命令】，均严格验证实际发送次数为 0（CR-CODE-05）
        pb_formal_only = await _create_pb_from_dict(
            raw_factory,
            {
                "code": "formal_gate_cases",
                "name": "正式命令临发硬闸矩阵",
                "exclusive_lock": True,
                "roles": {"leader": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1}},
                "steps": [
                    {
                        "id": "open_formal",
                        "type": "send_command",
                        "target_role": "leader",
                        "execution_mode": "single",
                        "command": ".古修秘匣 20000",
                        "wait_reply": {"timeout_seconds": 2, "poll_interval_seconds": 0.05, "success_keywords": ["发起"]},
                    }
                ],
            },
            bot_identifier="@xiuxian_bot",
        )

        for target_kind, target_pb_id in (("pre_send", pb_pre), ("formal_send", pb_formal_only)):
            for mode in ("redis_loss", "cancel_event", "heartbeat_abort_event", "db_direct_fail"):
                actual_sent = {"n": 0}
                redis_ev = asyncio.Event()

                @asynccontextmanager
                async def _gate_lock(account_id: int, timeout_seconds: float = 5.0):
                    yield f"tok-{account_id}", redis_ev

                monkeypatch.setattr(pe_module.task_executor, "account_send_lock", _gate_lock)
                exec_g = PlaybookExecutor()
                if mode == "heartbeat_abort_event":
                    monkeypatch.setattr(
                        exec_g,
                        "_resolve_playbook_engine_config",
                        lambda _dbf: asyncio.sleep(
                            0,
                            result={
                                "playbook_poll_interval_seconds": 0.1,
                                "playbook_heartbeat_interval_seconds": 0.02,
                                "playbook_running_lease_seconds": 60,
                                "playbook_drain_timeout_seconds": 5,
                                "regex_test_timeout_seconds": 1.0,
                            },
                        ),
                    )
                orig_pf = exec_g._preflight_verify_before_send
                pf_n = {"n": 0}

                async def _hook_pf(*args, **kwargs):
                    pf_n["n"] += 1
                    res = await orig_pf(*args, **kwargs)
                    if pf_n["n"] == 2:
                        if mode == "redis_loss":
                            # 保持 DB 预检返回成功 (True, acc, None, None)，仅置位真实 redis_lock_lost
                            assert res[0] is True
                            redis_ev.set()
                        elif mode == "cancel_event":
                            # 保持 DB 预检返回成功 (True, acc, None, None)，仅置位真实关联 cancel_event
                            assert res[0] is True
                            run_id_arg = kwargs["run_id"]
                            ev_cancel = exec_g._cancel_events.get(run_id_arg)
                            assert ev_cancel is not None
                            ev_cancel.set()
                        elif mode == "heartbeat_abort_event":
                            # 保持 DB 预检已返回成功 (True, acc, None, None)，强制释放 DB 锁并等真实心跳置位 abort_event！
                            assert res[0] is True
                            async with raw_factory() as db_rel:
                                ok_rel, _ = await AccountLockService.force_release_account_lock(db_rel, 1, 1)
                                assert ok_rel is True
                            await asyncio.sleep(0.08)
                        elif mode == "db_direct_fail":
                            async with raw_factory() as db_rel:
                                await AccountLockService.force_release_account_lock(db_rel, 1, 1)
                            return False, None, "lock_lost", "DB 独占锁已丢失"
                    return res

                monkeypatch.setattr(exec_g, "_preflight_verify_before_send", _hook_pf)

                async def _spy_send_gate(account, group, content, **kwargs):
                    ab = await kwargs["before_send_check"]()
                    if ab:
                        return SendResult(success=False, error=ab, aborted=True)
                    actual_sent["n"] += 1
                    return SendResult(success=True, message_id=900)

                async def _spy_send_wait_gate(account, group, content, **kwargs):
                    ab = await kwargs["before_send_check"]()
                    if ab:
                        return InteractiveResult(False, "aborted", error=ab)
                    actual_sent["n"] += 1
                    return InteractiveResult(True, "success", sent_message_id=901, bot_reply_text="发起")

                monkeypatch.setattr(pe_module.message_engine, "send", _spy_send_gate)
                monkeypatch.setattr(pe_module.message_engine, "send_and_wait_reply", _spy_send_wait_gate)
                r_g = await exec_g.trigger_run(target_pb_id, 1, raw_factory, wait_completion=True)
                assert r_g is not None
                assert actual_sent["n"] == 0, f"{target_kind} gate failed for {mode}"
                if mode == "cancel_event":
                    assert r_g.status == PlaybookRunStatus.CANCELLED
                else:
                    assert r_g.status == PlaybookRunStatus.FAILED
                await _assert_all_locks_released(raw_factory)

        # 3. AC06 真实 watch_human_verify 归因：占用等待期间真实总线广播 @小号1 请完成自证 -> 精准停用小号1（大号保持 active）
        monkeypatch.setattr(pe_module.task_executor, "account_send_lock", _ok_send_lock)
        pb_real_wait_hv = await _create_pb_from_dict(
            raw_factory,
            {
                "code": "real_wait_hv_attr",
                "name": "真实观察期归因",
                "exclusive_lock": True,
                "roles": {
                    "leader": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1},
                    "members": {"selector": {"mode": "explicit", "account_ids": [2]}, "min_count": 1},
                },
                "steps": [
                    {
                        "id": "open",
                        "type": "send_command",
                        "target_role": "leader",
                        "execution_mode": "single",
                        "command": ".古修秘匣 20000",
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
            bot_identifier="@xiuxian_bot",
        )
        bus_whv = _FakeTelegramGroupBus()
        bus_whv.register_account(1, 81001, "accA", "大号")
        bus_whv.register_account(2, 81002, "accB", "小号1")
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda sess: asyncio.sleep(0, result=bus_whv.make_client(1 if sess == "sa" else 2)),
        )
        monkeypatch.setattr(pe_module.message_engine, "send", MessageEngine.send.__get__(pe_module.message_engine))
        monkeypatch.setattr(pe_module.message_engine, "send_and_wait_reply", MessageEngine.send_and_wait_reply.__get__(pe_module.message_engine))
        orig_real_watch = MessageEngine.watch_human_verify.__get__(pe_module.message_engine)
        watch_entered = {"n": 0}

        async def _watch_and_inject_hv(*args, **kwargs):
            watch_entered["n"] += 1
            # 进入真实 watch_human_verify 跨分钟观察后再投递外部冲突广播 + 参与账号 B 自证，实证等待期归因本身
            bus_whv.post_bot_message("@accA @陌生人 请完成 .自证")
            bus_whv.post_bot_message("@小号1 请完成 .自证")
            return await orig_real_watch(*args, **kwargs)

        monkeypatch.setattr(pe_module.message_engine, "watch_human_verify", _watch_and_inject_hv)

        def _on_busy_then_hv_b(b: _FakeTelegramGroupBus, acc_id: int, mid: int, text: str):
            b.post_bot_message("本群正在分赃对峙中，请稍后再试", reply_to_msg_id=mid)

        bus_whv.on_send = _on_busy_then_hv_b
        r_whv = await PlaybookExecutor().trigger_run(pb_real_wait_hv, 1, raw_factory, wait_completion=True)
        assert watch_entered["n"] == 1
        assert r_whv is not None and r_whv.status == PlaybookRunStatus.HUMAN_PAUSED
        async with raw_factory() as db:
            a1 = await db.get(Account, 1)
            a2 = await db.get(Account, 2)
            assert a1.is_active is True
            assert a2.is_active is False
            a2.is_active = True
            await db.commit()
        await _assert_all_locks_released(raw_factory)

        # 4. AC07 剩余矩阵：Inf / 嵌套 loop / on_failure_steps / Service 直调 / 非空库导入拒绝保活旧剧本与调度 / 完整旧剧本字节一致与旧 wait 默认语义
        base_role = {"leader": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1}}
        for inf_val in (float("inf"), float("-inf")):
            bad_inf_step = {
                "id": "s1",
                "type": "send_command",
                "target_role": "leader",
                "command": ".x",
                "pre_send_command": "1",
                "pre_send_delay_seconds": inf_val,
            }
            with pytest.raises(ValidationError):
                PlaybookCreate(code="bad_inf", name="Inf非法", roles=base_role, steps=[bad_inf_step])
            with pytest.raises(ValueError):
                PlaybookService.validate_playbook_config(
                    code="bad_inf",
                    trigger_type="manual",
                    trigger_config={},
                    roles=base_role,
                    steps=[bad_inf_step],
                    on_failure_steps=[],
                    exclusive_lock=True,
                )

        # 嵌套 loop 与 on_failure_steps 中的非法配置（含 exclusive_lock=False + max_retry_attempts>0）
        nested_loop_steps = [
            {
                "id": "lp",
                "type": "loop",
                "max_iterations": 2,
                "steps": [
                    {
                        "id": "inner_send",
                        "type": "send_command",
                        "target_role": "leader",
                        "command": ".x",
                        "wait_reply": {"retry_keywords": ["占用"], "max_retry_attempts": 2},
                    }
                ],
            }
        ]
        with pytest.raises(ValueError, match="exclusive_lock"):
            PlaybookService.validate_playbook_config(
                code="bad_loop_excl",
                trigger_type="manual",
                trigger_config={},
                roles=base_role,
                steps=nested_loop_steps,
                on_failure_steps=[],
                exclusive_lock=False,
            )

        cleanup_retry_steps = [
            {
                "id": "clean_send",
                "type": "send_command",
                "target_role": "leader",
                "command": ".散船",
                "wait_reply": {"retry_keywords": ["占用"], "max_retry_attempts": 1},
            }
        ]
        with pytest.raises(ValueError, match="exclusive_lock"):
            PlaybookService.validate_playbook_config(
                code="bad_cleanup_excl",
                trigger_type="manual",
                trigger_config={},
                roles=base_role,
                steps=[{"id": "s0", "type": "send_command", "target_role": "leader", "command": ".ok"}],
                on_failure_steps=cleanup_retry_steps,
                exclusive_lock=False,
            )

        # 非空库导入拒绝保留已有剧本与调度任务不动
        from app.services import playbook_service as ps_mod

        sched_calls = {"add": 0}

        async def _spy_add_job(pb):
            sched_calls["add"] += 1
            return True

        monkeypatch.setattr(ps_mod, "add_playbook_job", _spy_add_job)
        async with raw_factory() as db:
            before_ids = sorted(
                pb.id for pb in (await db.execute(select(Playbook))).scalars().all()
            )
            assert len(before_ids) >= 1
            bad_bundle = CommandSetBundleV1.model_validate(
                {
                    "schema_version": "1.0",
                    "defaults": {"group_id": 1},
                    "playbooks": [
                        {
                            "code": "non_empty_reject",
                            "name": "非空库拒绝",
                            "exclusive_lock": False,
                            "roles": base_role,
                            "steps": nested_loop_steps,
                        }
                    ],
                }
            )
            for dry in (True, False):
                with pytest.raises(CommandSetValidationError, match="exclusive_lock"):
                    await CommandSetService.import_bundle(db, 1, bad_bundle, dry_run=dry)
            after_ids = sorted(
                pb.id for pb in (await db.execute(select(Playbook))).scalars().all()
            )
            assert after_ids == before_ids
            assert sched_calls["add"] == 0

        # 完整旧剧本 JSON 字节一致 + 旧 wait 步骤默认语义保持 (cursor_mode=latest, ignore_replies_to_others=False)
        legacy_full_steps = [
            {
                "id": "s_send",
                "type": "send_command",
                "target_role": "leader",
                "execution_mode": "single",
                "command": ".签到",
                "wait_reply": {
                    "timeout_seconds": 15.0,
                    "poll_interval_seconds": 1.0,
                    "extract_vars": {},
                    "required_vars": [],
                    "success_keywords": ["成功"],
                    "failure_keywords": ["失败"],
                },
                "on_error": "abort",
            },
            {
                "id": "s_wait",
                "type": "wait",
                "mode": "bot_keyword_or_timeout",
                "observer_role": "leader",
                "duration_seconds": 30.0,
                "poll_interval_seconds": 2.0,
                "keywords": ["结算"],
                "on_error": "abort",
            },
        ]
        cleaned_full = [_clean_step_dict(s) for s in legacy_full_steps]
        assert json.dumps(cleaned_full, sort_keys=True, ensure_ascii=False) == json.dumps(
            legacy_full_steps, sort_keys=True, ensure_ascii=False
        )
        # 并且对模板库已有旧剧本 dungeon_xutiandian 校验清洗零新增 pre_send_*/retry_* 字段
        old_tpl = _get_template_playbook("dungeon_xutiandian")
        cleaned_old_tpl = [_clean_step_dict(s) for s in old_tpl["steps"]]
        old_tpl_serialized = json.dumps(cleaned_old_tpl, ensure_ascii=False)
        for forbidden_key in (
            "pre_send_command",
            "pre_send_delay_seconds",
            "retry_keywords",
            "retry_delay_regex",
            "retry_delay_unit",
            "retry_delay_buffer_seconds",
            "retry_default_delay_seconds",
            "retry_max_delay_seconds",
            "max_retry_attempts",
        ):
            assert forbidden_key not in old_tpl_serialized
        # 验证旧 wait 步骤缺省字段仍保持 legacy 默认值（无 cursor_mode -> "latest"，无 ignore_replies_to_others -> False）
        assert cleaned_full[1].get("cursor_mode", "latest") == "latest"
        assert cleaned_full[1].get("ignore_replies_to_others", False) is False

        # 5. 真实 RateLimiter 滑窗对照完整 5 窗口矩阵 (30, 40, 60, 90, 120)
        # 场景：before3(t=0×3) + wait10 + mid_retry(30s, max 3) + after3
        # 对应峰值路径事件序列：
        # win=30 (peak 7): k=0 -> [0×3, 10×4]
        # win=40 (peak 7): k=0 -> [0×3, 10×4]
        # win=60 (peak 8): k=1 -> [0×3, 10, 40×4]
        # win=90 (peak 9): k=2 -> [0×3, 10, 40, 70×4]
        # win=120 (peak 10): k=3 -> [0×3, 10, 40, 70, 100×4]
        window_scenarios = [
            (30, 7, [(0, 1), (0, 2), (0, 3), (10, 1), (10, 1), (10, 2), (10, 3)]),
            (40, 7, [(0, 1), (0, 2), (0, 3), (10, 1), (10, 1), (10, 2), (10, 3)]),
            (60, 8, [(0, 1), (0, 2), (0, 3), (10, 1), (40, 1), (40, 1), (40, 2), (40, 3)]),
            (90, 9, [(0, 1), (0, 2), (0, 3), (10, 1), (40, 1), (70, 1), (70, 1), (70, 2), (70, 3)]),
            (120, 10, [(0, 1), (0, 2), (0, 3), (10, 1), (40, 1), (70, 1), (100, 1), (100, 1), (100, 2), (100, 3)]),
        ]
        from app.schemas.system_setting import RateLimitConfigValues

        for win_s, peak_limit, events in window_scenarios:
            # 设限流 = peak_limit - 1 时必在最后一条撞限流；设限流 = peak_limit 时全部放行
            for limit_val, expect_last_ok in ((peak_limit - 1, False), (peak_limit, True)):
                clk = _FakeClock()
                monkeypatch.setattr(rl_module, "redis", _SlidingWindowRedisStub(clk))
                real_rl = rl_module.RateLimiter()
                monkeypatch.setattr(
                    real_rl,
                    "_get_effective_config",
                    lambda _dbf=None, gl=limit_val, ws=win_s: asyncio.sleep(
                        0,
                        result=RateLimitConfigValues(
                            enabled=True,
                            global_limit=50,
                            account_limit=20,
                            group_limit=gl,
                            window_seconds=ws,
                        ),
                    ),
                )
                outcomes = []
                for t_ev, aid in events:
                    clk.t = float(t_ev)
                    r_chk = await real_rl.check_all(aid, 1)
                    outcomes.append(bool(r_chk["allowed"]))
                assert outcomes[-1] is expect_last_ok, f"win={win_s}, limit={limit_val}, outcomes={outcomes}"
                assert all(outcomes[:-1]), f"win={win_s}, limit={limit_val} unexpected early block"
    finally:
        await engine.dispose()


# =====================================================================
# CR-CODE-09：等待最后一个轮询间隔内（临近 wait_deadline）收到直回自证或原地编辑自证，绝不漏检且 0 后续发信
# =====================================================================
@pytest.mark.asyncio
async def test_cr_code_09_final_poll_interval_hv_pre_send_and_busy_edit(monkeypatch):
    engine, raw_factory = await _make_db()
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

    try:
        async with raw_factory() as db:
            db.add(AdminUser(id=1, username="admin", password_hash="x", is_active=True))
            db.add(Group(id=1, owner_user_id=1, chat_id=-1001, name="修仙主群", is_active=True))
            db.add(Account(id=1, owner_user_id=1, name="大号", session_data="sa", is_active=True, status=AccountStatus.ACTIVE))
            await db.commit()

        # 1. 前置最后一个轮询间隔收到直回自证（到达时间位于最后一次睡眠之中）-> 必须检出 HUMAN_PAUSED 且正式命令发送次数严格为 0
        pb_pre_last = await _create_pb_from_dict(
            raw_factory,
            {
                "code": "cr09_pre_last_interval",
                "name": "前置末段自证不漏检",
                "exclusive_lock": True,
                "roles": {"leader": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1}},
                "steps": [
                    {
                        "id": "open",
                        "type": "send_command",
                        "target_role": "leader",
                        "execution_mode": "single",
                        "pre_send_command": "1",
                        "pre_send_delay_seconds": 0.14,
                        "command": ".古修秘匣 20000",
                        "wait_reply": {
                            "timeout_seconds": 2,
                            "poll_interval_seconds": 0.05,
                            "success_keywords": ["发起"],
                        },
                    }
                ],
            },
            bot_identifier="@xiuxian_bot",
        )
        bus_pre = _FakeTelegramGroupBus()
        bus_pre.register_account(1, 91001, "accA", "大号")
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda _s: asyncio.sleep(0, result=bus_pre.make_client(1)),
        )
        monkeypatch.setattr(pe_module.message_engine, "send", MessageEngine.send.__get__(pe_module.message_engine))
        monkeypatch.setattr(
            pe_module.message_engine,
            "watch_human_verify",
            MessageEngine.watch_human_verify.__get__(pe_module.message_engine),
        )
        monkeypatch.setattr(
            pe_module.message_engine,
            "send_and_wait_reply",
            MessageEngine.send_and_wait_reply.__get__(pe_module.message_engine),
        )

        scheduled_tasks: list[asyncio.Task[Any]] = []

        def _on_pre_send_delayed_hv(b: _FakeTelegramGroupBus, acc_id: int, mid: int, text: str):
            if text == "1":
                async def _post_in_last_interval():
                    # 等待 0.115s（严格落在最后一次 0.10s->0.14s 睡眠内，晚于前面所有轮询）
                    await asyncio.sleep(0.115)
                    b.post_bot_message("请完成 .自证 验证", reply_to_msg_id=mid)

                scheduled_tasks.append(asyncio.create_task(_post_in_last_interval()))

        bus_pre.on_send = _on_pre_send_delayed_hv
        run_pre = await PlaybookExecutor().trigger_run(pb_pre_last, 1, raw_factory, wait_completion=True)
        for t in scheduled_tasks:
            await t
        assert run_pre is not None and run_pre.status == PlaybookRunStatus.HUMAN_PAUSED
        assert [(a, t) for a, _, t in bus_pre.sent_log] == [(1, "1")]  # 严禁发送正式命令
        async with raw_factory() as db:
            a1 = await db.get(Account, 1)
            assert a1.is_active is False
            a1.is_active = True
            await db.commit()
        await _assert_all_locks_released(raw_factory)

        # 2. 重试等待最后一个轮询间隔内，已消费占用消息被原地编辑为自证 -> 必须检出 HUMAN_PAUSED 且 0 次重试发信
        pb_busy_last = await _create_pb_from_dict(
            raw_factory,
            {
                "code": "cr09_busy_edit_last_interval",
                "name": "重试末段原地编辑自证不漏检",
                "exclusive_lock": True,
                "roles": {"leader": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1}},
                "steps": [
                    {
                        "id": "open",
                        "type": "send_command",
                        "target_role": "leader",
                        "execution_mode": "single",
                        "command": ".古修秘匣 20000",
                        "wait_reply": {
                            "timeout_seconds": 2,
                            "poll_interval_seconds": 0.05,
                            "retry_keywords": ["分赃对峙中"],
                            "retry_default_delay_seconds": 1,
                            "retry_max_delay_seconds": 5,
                            "max_retry_attempts": 2,
                            "success_keywords": ["发起"],
                        },
                    }
                ],
            },
            bot_identifier="@game_bot",
        )
        # 将计算出的等待时长缩短为 0.14s，使最后一次睡眠覆盖 0.10s->0.14s
        monkeypatch.setattr(
            pe_module,
            "compute_retry_delay_in_subprocess",
            lambda *a, **kw: asyncio.sleep(0, result=(0.14, None)),
        )

        busy_text_holder = {"text": BUSY_REPLY_TEXT}
        formal_send_count = {"n": 0}
        edit_tasks: list[asyncio.Task[Any]] = []
        watch_started = {"done": False}

        class _LastIntervalEditClient:
            def is_connected(self):
                return True

            async def disconnect(self):
                pass

            async def get_me(self):
                return SimpleNamespace(id=91001, username="accA", first_name="大号", last_name="")

            async def get_entity(self, target):
                if str(target) == "@game_bot":
                    return SimpleNamespace(id=9999, username="game_bot")
                return SimpleNamespace(id=-1001)

            async def send_message(self, entity, content):
                formal_send_count["n"] += 1
                return SimpleNamespace(id=100 + formal_send_count["n"])

            async def get_messages(self, entity, ids=None, limit=25, min_id=0, reverse=False, reply_to=None):
                if ids is not None:
                    if not watch_started["done"]:
                        watch_started["done"] = True

                        async def _edit_in_last_interval():
                            # 严格落在最后一次 0.10s->0.14s 睡眠期间原地编辑已消费的占用消息 201
                            await asyncio.sleep(0.115)
                            busy_text_holder["text"] = "原地编辑：请完成 .自证"

                        edit_tasks.append(asyncio.create_task(_edit_in_last_interval()))
                    if 201 in set(ids):
                        return [
                            SimpleNamespace(
                                id=201,
                                out=False,
                                sender_id=9999,
                                raw_text=busy_text_holder["text"],
                                reply_to=SimpleNamespace(reply_to_msg_id=101),
                            )
                        ]
                    return []
                if min_id == 0 and limit == 1:
                    return [SimpleNamespace(id=100, out=False, sender_id=9999, raw_text="init")]
                if min_id == 101:
                    return [
                        SimpleNamespace(
                            id=201,
                            out=False,
                            sender_id=9999,
                            raw_text=busy_text_holder["text"],
                            reply_to=SimpleNamespace(reply_to_msg_id=101),
                        )
                    ]
                return []

        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda _s: asyncio.sleep(0, result=_LastIntervalEditClient()),
        )
        run_busy = await PlaybookExecutor().trigger_run(pb_busy_last, 1, raw_factory, wait_completion=True)
        for t in edit_tasks:
            await t
        assert run_busy is not None and run_busy.status == PlaybookRunStatus.HUMAN_PAUSED
        assert formal_send_count["n"] == 1  # 首轮后在等待末段检出编辑自证，绝不发起第 2 次重试！
        async with raw_factory() as db:
            a1 = await db.get(Account, 1)
            assert a1.is_active is False
            a1.is_active = True
            await db.commit()
        await _assert_all_locks_released(raw_factory)

        # 3. CR-CODE-09（第 3 轮补充）：轮询 I/O 自身跨过 wait_deadline（历史占用 201 在 89.85s 读完后、分页请求 90.10s 返回前被原地编辑为自证）
        #    断言不直接返回 completed，立即补跑最终复检并检出 HUMAN_PAUSED，严格 0 次后续重试发信
        fake_clk = _FakeClock()
        fake_clk.t = 0.0
        monkeypatch.setattr(
            pe_module,
            "compute_retry_delay_in_subprocess",
            lambda *a, **kw: asyncio.sleep(0, result=(90.0, 1)),
        )
        io_cross_busy_text = {"text": BUSY_REPLY_TEXT}
        io_cross_sends = {"n": 0}
        watch_poll_round = {"n": 0}
        recheck_calls = {"n": 0}

        class _IoCrossDeadlineClient:
            def is_connected(self):
                return True

            async def disconnect(self):
                pass

            async def get_me(self):
                return SimpleNamespace(id=91001, username="accA", first_name="大号", last_name="")

            async def get_entity(self, target):
                if str(target) == "@game_bot":
                    return SimpleNamespace(id=9999, username="game_bot")
                return SimpleNamespace(id=-1001)

            async def send_message(self, entity, content):
                io_cross_sends["n"] += 1
                return SimpleNamespace(id=300 + io_cross_sends["n"])

            async def get_messages(self, entity, ids=None, limit=25, min_id=0, reverse=False, reply_to=None):
                if ids is not None:
                    recheck_calls["n"] += 1
                    if 401 in set(ids):
                        return [
                            SimpleNamespace(
                                id=401,
                                out=False,
                                sender_id=9999,
                                raw_text=io_cross_busy_text["text"],
                                reply_to=SimpleNamespace(reply_to_msg_id=301),
                            )
                        ]
                    return []
                if min_id == 0 and limit == 1:
                    return [SimpleNamespace(id=300, out=False, sender_id=9999, raw_text="init")]
                if min_id == 301:
                    # send_and_wait_reply 收到占用回复 401
                    return [
                        SimpleNamespace(
                            id=401,
                            out=False,
                            sender_id=9999,
                            raw_text=io_cross_busy_text["text"],
                            reply_to=SimpleNamespace(reply_to_msg_id=301),
                        )
                    ]
                # watch_human_verify 的分页拉取（min_id >= 401）
                watch_poll_round["n"] += 1
                if watch_poll_round["n"] == 2:
                    # 精确复现 89.80s 启动复检(读到未编辑 401) -> 89.95s 原地编辑 401 -> 90.10s 分页返回跨过 wait_deadline(90.0)
                    io_cross_busy_text["text"] = "原地编辑：请完成 .自证"
                    fake_clk.t = 90.10
                return []

        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda _s: asyncio.sleep(0, result=_IoCrossDeadlineClient()),
        )

        async def _fake_watch_sleep(seconds: float, stop_event=None):
            # 第 1 轮睡眠后将时钟推进至 89.80s（临近 wait_deadline=90.0）
            fake_clk.t = 89.80
            return True

        monkeypatch.setattr(pe_module.message_engine, "_interruptible_sleep", _fake_watch_sleep)
        exec_io_cross = PlaybookExecutor()
        monkeypatch.setattr(exec_io_cross, "_now_mono", lambda: fake_clk.t)
        run_io_cross = await exec_io_cross.trigger_run(pb_busy_last, 1, raw_factory, wait_completion=True)
        assert run_io_cross is not None and run_io_cross.status == PlaybookRunStatus.HUMAN_PAUSED
        assert io_cross_sends["n"] == 1  # 严禁发起第 2 次重试发信
        assert recheck_calls["n"] >= 3  # 确认第 2 轮跨窗后触发了第 3 次（最终复检轮）历史消息重查
        async with raw_factory() as db:
            a1 = await db.get(Account, 1)
            assert a1.is_active is False
        await _assert_all_locks_released(raw_factory)
    finally:
        await engine.dispose()
