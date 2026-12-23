import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
import importlib
import json
import time

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.db.base import Base, register_models
from app.models.account import Account, AccountStatus, AccountType
from app.models.account_exclusive_lock import AccountExclusiveLock
from app.models.admin_user import AdminUser
from app.models.group import Group
from app.models.message_log import LogStatus, MessageLog
from app.models.playbook import Playbook
from app.models.playbook_run import PlaybookRun, PlaybookRunStatus
from app.models.playbook_run_step import PlaybookRunStep, PlaybookStepStatus
from app.services import regex_matcher
from app.services.account_lock_service import AccountLockService
from app.services.message_engine import InteractiveResult, SendResult
from app.workers import scheduler as scheduler_module
from app.workers.playbook_executor import PlaybookExecutor

pe_module = importlib.import_module("app.workers.playbook_executor")


async def _make_db():
    register_models()
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    return engine, async_sessionmaker(engine, expire_on_commit=False)


class _TrackingSessionFactory:
    """统计任意时刻打开中的 DB Session 数量，验证跨 sleep / Telethon I/O 时活跃连接严格为 0。"""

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


def _sample_dungeon_playbook(group_id: int) -> Playbook:
    return Playbook(
        owner_user_id=1,
        code="dungeon_xiaojigong",
        name="北冥小极宫 5人队",
        group_id=group_id,
        bot_identifier="@game_bot",
        trigger_type="manual",
        exclusive_lock=True,
        max_lock_ttl_seconds=300,
        normalize_dot_prefix=True,
        human_verify_keywords_json='["自证","验证码","举报机器人"]',
        roles_json=json.dumps(
            {
                "leader": {
                    "selector": {"mode": "by_tags", "required_tags": ["大号"], "limit": 1, "only_idle": True},
                    "min_count": 1,
                },
                "members": {
                    "selector": {"mode": "by_tags", "required_tags": ["元婴小号"], "limit": 4, "only_idle": True},
                    "min_count": 3,
                },
            }
        ),
        steps_json=json.dumps(
            [
                {
                    "id": "create_room",
                    "type": "send_command",
                    "target_role": "leader",
                    "execution_mode": "single",
                    "command": "。开启小极宫",
                    "wait_reply": {
                        "timeout_seconds": 5,
                        "extract_vars": {"room_id": r"房间号[：:\s]*([A-Za-z0-9_-]+)"},
                        "required_vars": ["room_id"],
                        "failure_keywords": ["冷却"],
                    },
                    "on_error": "abort",
                },
                {
                    "id": "members_join",
                    "type": "send_command",
                    "target_role": "members",
                    "execution_mode": "sequential",
                    "command": ".加入小极宫 {{ctx.room_id}}",
                    "delay_between_members": [0.01, 0.02],
                    "wait_reply": {
                        "timeout_seconds": 5,
                        "success_keywords": ["加入成功"],
                        "failure_keywords": ["已满"],
                    },
                    "min_success": 3,
                    "on_error": "abort",
                },
                {
                    "id": "enter_dungeon",
                    "type": "send_command",
                    "target_role": "leader",
                    "execution_mode": "single",
                    "command": ".进入小极宫",
                    "wait_reply": {"timeout_seconds": 5, "failure_keywords": ["失败"]},
                    "on_error": "abort",
                },
                {
                    "id": "wait_settle",
                    "type": "wait",
                    "mode": "bot_keyword_or_timeout",
                    "observer_role": "leader",
                    "duration_seconds": 30,
                    "poll_interval_seconds": 0.05,
                    "keywords": ["副本通关", "副本结算"],
                },
            ]
        ),
        on_failure_steps_json=json.dumps(
            [
                {
                    "id": "cleanup_disband",
                    "type": "send_command",
                    "target_role": "leader",
                    "execution_mode": "single",
                    "command": ".解散小极宫",
                    "wait_reply": None,
                    "on_error": "continue",
                }
            ]
        ),
    )


async def _seed_five_player_team(session_factory):
    """5 人队：1 主号（同时含大号+元婴小号标签，验去重）+ 4 元婴小号。"""
    async with session_factory() as db:
        db.add(AdminUser(id=1, username="admin", password_hash="x"))
        db.add_all(
            [
                Account(id=1, owner_user_id=1, name="主号", is_active=True, status=AccountStatus.ACTIVE, tags_json='["大号","元婴小号"]'),
                Account(id=2, owner_user_id=1, name="小号1", is_active=True, status=AccountStatus.ACTIVE, tags_json='["元婴小号"]'),
                Account(id=3, owner_user_id=1, name="小号2", is_active=True, status=AccountStatus.ACTIVE, tags_json='["元婴小号"]'),
                Account(id=4, owner_user_id=1, name="小号3", is_active=True, status=AccountStatus.ACTIVE, tags_json='["元婴小号"]'),
                Account(id=5, owner_user_id=1, name="小号4", is_active=True, status=AccountStatus.ACTIVE, tags_json='["元婴小号"]'),
            ]
        )
        db.add(Group(id=1, owner_user_id=1, chat_id=-1001, name="修仙主群"))
        pb = _sample_dungeon_playbook(1)
        db.add(pb)
        await db.commit()
        return pb.id


@pytest.mark.asyncio
async def test_ac09_five_player_success_member_shortage_cleanup_lock_race_and_zero_db_sessions(monkeypatch):
    """AC09 / CR-C09：5 人全成功 + 跨等待活跃 DB Session==0 + 队员不足(<min_success)触发解散清理 + 真实并发锁竞争 + 取消解锁。"""
    engine, raw_factory = await _make_db()
    tracker = _TrackingSessionFactory(raw_factory)
    try:
        pb_id = await _seed_five_player_team(raw_factory)
        executor = PlaybookExecutor()

        monkeypatch.setattr(pe_module.task_executor, "account_send_lock", _ok_send_lock)
        monkeypatch.setattr(pe_module.rate_limiter, "check_all", lambda _a, _g: asyncio.sleep(0, result={"allowed": True, "reason": ""}))

        sent_cmds: list[tuple[int, str]] = []
        observed_sessions_during_io: list[int] = []

        async def fake_send_and_wait(account, group, content, **kwargs):
            observed_sessions_during_io.append(tracker.active_sessions)
            sent_cmds.append((account.id, content))
            if content == ".开启小极宫":
                return InteractiveResult(
                    success=True,
                    status="success",
                    sent_message_id=10,
                    bot_reply_text="开房成功，房间号：XJ-8842",
                    bot_reply_msg_id=11,
                    extracted_vars={"room_id": "XJ-8842"},
                    execution_time_ms=12.0,
                )
            if content == ".加入小极宫 XJ-8842":
                return InteractiveResult(
                    success=True,
                    status="success",
                    sent_message_id=20 + account.id,
                    bot_reply_text="加入成功",
                    bot_reply_msg_id=30 + account.id,
                    execution_time_ms=8.0,
                )
            return InteractiveResult(
                success=True, status="success", sent_message_id=40, bot_reply_text="进入成功", bot_reply_msg_id=41, execution_time_ms=8.0
            )

        async def fake_wait_bot(account, group, **kwargs):
            observed_sessions_during_io.append(tracker.active_sessions)
            await asyncio.sleep(0.02)
            observed_sessions_during_io.append(tracker.active_sessions)
            return InteractiveResult(
                success=True,
                status="success",
                bot_reply_text="恭喜！副本通关，掉落灵石",
                bot_reply_msg_id=99,
                matched_keywords=["副本通关"],
                execution_time_ms=20.0,
            )

        monkeypatch.setattr(pe_module.message_engine, "send_and_wait_reply", fake_send_and_wait)
        monkeypatch.setattr(pe_module.message_engine, "wait_for_bot_message", fake_wait_bot)

        # 1. 真实 5 人队全成功路径 + 断言跨 I/O 与等待期间活跃 DB Session 恒为 0
        run = await executor.trigger_run(pb_id, 1, tracker, wait_completion=True)
        assert run is not None and run.status == PlaybookRunStatus.COMPLETED
        assert json.loads(run.resolved_roles_json) == {"leader": [1], "members": [2, 3, 4, 5]}
        assert json.loads(run.context_vars_json)["room_id"] == "XJ-8842"
        assert sent_cmds == [
            (1, ".开启小极宫"),
            (2, ".加入小极宫 XJ-8842"),
            (3, ".加入小极宫 XJ-8842"),
            (4, ".加入小极宫 XJ-8842"),
            (5, ".加入小极宫 XJ-8842"),
            (1, ".进入小极宫"),
        ]
        assert observed_sessions_during_io and all(cnt == 0 for cnt in observed_sessions_during_io)

        async with raw_factory() as db:
            assert len((await db.execute(select(AccountExclusiveLock))).scalars().all()) == 0
            steps = (await db.execute(select(PlaybookRunStep).where(PlaybookRunStep.run_id == run.id))).scalars().all()
            assert len(steps) == 7  # 1 开房 + 4 加入 + 1 进入 + 1 wait
            logs = (await db.execute(select(MessageLog).where(MessageLog.playbook_run_id == run.id))).scalars().all()
            assert len(logs) == 6

        # 2. 5 人队中仅 2 名队员加入成功（< min_success=3）-> 不进入副本，触发 on_failure_steps 解散清理
        sent_cmds.clear()
        cleanup_sent: list[str] = []

        async def fake_partial_join(account, group, content, **kwargs):
            sent_cmds.append((account.id, content))
            if content == ".开启小极宫":
                return InteractiveResult(
                    success=True,
                    status="success",
                    sent_message_id=10,
                    bot_reply_text="开房成功，房间号：XJ-9901",
                    extracted_vars={"room_id": "XJ-9901"},
                )
            # 仅小号 2、3 成功，小号 4、5 失败
            if account.id in (2, 3):
                return InteractiveResult(success=True, status="success", sent_message_id=20 + account.id, bot_reply_text="加入成功")
            return InteractiveResult(success=False, status="failure", sent_message_id=20 + account.id, bot_reply_text="境界不足", error="失败")

        async def fake_cleanup_send(account, group, content, **kwargs):
            cleanup_sent.append(content)
            return SendResult(success=True, message_id=60, execution_time_ms=5.0)

        monkeypatch.setattr(pe_module.message_engine, "send_and_wait_reply", fake_partial_join)
        monkeypatch.setattr(pe_module.message_engine, "send", fake_cleanup_send)

        run_short = await executor.trigger_run(pb_id, 1, tracker, wait_completion=True)
        assert run_short.status == PlaybookRunStatus.FAILED
        assert not any(cmd == ".进入小极宫" for _, cmd in sent_cmds)
        assert cleanup_sent == [".解散小极宫"]
        async with raw_factory() as db:
            assert len((await db.execute(select(AccountExclusiveLock))).scalars().all()) == 0

        # 3. 同剧本防重入拦截 + 跨剧本共享账号真实锁竞争：仅 1 个加锁执行成功，同剧本重入直接阻断，跨剧本抢锁失败且零发信
        first_in_wait = asyncio.Event()
        release_wait = asyncio.Event()

        async def blocking_wait_bot(account, group, stop_event=None, **kwargs):
            first_in_wait.set()
            await asyncio.wait([asyncio.create_task(release_wait.wait()), asyncio.create_task(stop_event.wait())], return_when=asyncio.FIRST_COMPLETED)
            return InteractiveResult(success=True, status="success", bot_reply_text="副本通关", matched_keywords=["副本通关"])

        monkeypatch.setattr(pe_module.message_engine, "send_and_wait_reply", fake_send_and_wait)
        monkeypatch.setattr(pe_module.message_engine, "wait_for_bot_message", blocking_wait_bot)

        async with raw_factory() as db:
            pb_peer = _sample_dungeon_playbook(1)
            pb_peer.code = "dungeon_xiaojigong_peer"
            pb_peer.name = "北冥小极宫 并发抢锁测试"
            db.add(pb_peer)
            await db.commit()
            pb_peer_id = pb_peer.id

        run_r1 = await executor.trigger_run(pb_id, 1, raw_factory, wait_completion=False)
        await asyncio.wait_for(first_in_wait.wait(), timeout=2.0)

        # 同剧本运行中再次触发 -> 触发 R02 防重入拦截（不创建第二条 Run）
        with pytest.raises(pe_module.PlaybookAlreadyRunningError):
            await executor.trigger_run(pb_id, 1, raw_factory, wait_completion=True)

        # 第 1 个运行持有全员锁期间触发共享同批账号的另一剧本 -> 必因锁竞争或无空闲账号失败
        run_r2 = await executor.trigger_run(pb_peer_id, 1, raw_factory, wait_completion=True)
        assert run_r2.status == PlaybookRunStatus.FAILED

        # 放行第 1 个运行正常完成并解锁
        release_wait.set()
        bg1 = executor._running_tasks.get(run_r1.id)
        if bg1:
            await bg1
        async with raw_factory() as db:
            r1_final = await db.get(PlaybookRun, run_r1.id)
            assert r1_final.status == PlaybookRunStatus.COMPLETED
            assert len((await db.execute(select(AccountExclusiveLock))).scalars().all()) == 0
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr_c01_c02_c03_c04_full_lock_recheck_polling_error_cleanup_and_no_ctx_pollution(monkeypatch):
    """CR-C01/C02/C03/C04：强解 A 后心跳前 B 失锁立即停发且不走清理；失败不污染 ctx；轮询异常收口步骤日志并触发清理；send_command 反挂机跳过清理。"""
    engine, session_factory = await _make_db()
    try:
        pb_id = await _seed_five_player_team(session_factory)
        executor = PlaybookExecutor()

        monkeypatch.setattr(pe_module.task_executor, "account_send_lock", _ok_send_lock)
        monkeypatch.setattr(pe_module.rate_limiter, "check_all", lambda _a, _g: asyncio.sleep(0, result={"allowed": True, "reason": ""}))
        monkeypatch.setattr(scheduler_module, "remove_task_job", lambda _tid: asyncio.sleep(0, result=True))

        # --- 场景 1（CR-C01）：主号开房后强解账号 1 的锁（在心跳前），账号 2 实际发信前复查全员锁发现失锁，0 发送且不执行清理 ---
        sent_after_unlock: list[tuple[int, str]] = []
        cleanup_calls = 0

        async def fake_unlock_midway(account, group, content, **kwargs):
            sent_after_unlock.append((account.id, content))
            if content == ".开启小极宫":
                # 模拟管理员在心跳前强制释放主号 1 的独占锁
                async with session_factory() as db:
                    await AccountLockService.force_release_account_lock(db, 1, 1)
                return InteractiveResult(
                    success=True,
                    status="success",
                    sent_message_id=10,
                    bot_reply_text="房间号：XJ-1",
                    extracted_vars={"room_id": "XJ-1"},
                )
            return InteractiveResult(success=True, status="success", sent_message_id=11)

        async def count_cleanup(*a, **kw):
            nonlocal cleanup_calls
            cleanup_calls += 1
            return SendResult(success=True, message_id=99)

        monkeypatch.setattr(pe_module.message_engine, "send_and_wait_reply", fake_unlock_midway)
        monkeypatch.setattr(pe_module.message_engine, "send", count_cleanup)

        run_lost = await executor.trigger_run(pb_id, 1, session_factory, wait_completion=True)
        assert run_lost.status == PlaybookRunStatus.FAILED
        # 账号 2 绝不能发信，且失锁不得执行清理
        assert sent_after_unlock == [(1, ".开启小极宫")]
        assert cleanup_calls == 0
        async with session_factory() as db:
            assert len((await db.execute(select(AccountExclusiveLock))).scalars().all()) == 0

        # --- 场景 2（CR-C03）：步骤 extract_failed 返回部分提取变量，不得写入共享 context_vars ---
        async def partial_extract_fail(account, group, content, **kwargs):
            return InteractiveResult(
                success=False,
                status="extract_failed",
                sent_message_id=10,
                bot_reply_text="部分信息",
                extracted_vars={"leaked_var": "should_not_publish"},
                error="缺少必填提取变量: room_id",
            )

        monkeypatch.setattr(pe_module.message_engine, "send_and_wait_reply", partial_extract_fail)
        run_ctx = await executor.trigger_run(pb_id, 1, session_factory, wait_completion=True)
        assert run_ctx.status == PlaybookRunStatus.FAILED
        assert "leaked_var" not in json.loads(run_ctx.context_vars_json)

        # --- 场景 3（CR-C04）：主号已开房，队员读回复突然抛出未预期异常 -> 仍正确收口 RUNNING 步骤与 PENDING 日志并触发 on_failure_steps 解散清理 ---
        cleanup_calls = 0

        async def raise_on_member(account, group, content, **kwargs):
            if content == ".开启小极宫":
                return InteractiveResult(
                    success=True,
                    status="success",
                    sent_message_id=10,
                    bot_reply_text="开房成功，房间号：XJ-ERR",
                    extracted_vars={"room_id": "XJ-ERR"},
                )
            raise RuntimeError("Telethon socket broken")

        monkeypatch.setattr(pe_module.message_engine, "send_and_wait_reply", raise_on_member)
        run_err = await executor.trigger_run(pb_id, 1, session_factory, wait_completion=True)
        assert run_err.status == PlaybookRunStatus.FAILED
        assert cleanup_calls == 1  # 已执行解散清理，没有遗留房间！
        async with session_factory() as db:
            steps = (await db.execute(select(PlaybookRunStep).where(PlaybookRunStep.run_id == run_err.id))).scalars().all()
            assert not any(s.status == PlaybookStepStatus.RUNNING for s in steps)
            logs = (await db.execute(select(MessageLog).where(MessageLog.playbook_run_id == run_err.id))).scalars().all()
            assert not any(l.status == LogStatus.PENDING for l in logs)

        # --- 场景 4（AC08 / CR-C09）：send_command 命中反挂机词 -> 停用主号、标 human_paused、跳过清理 ---
        cleanup_calls = 0

        async def hv_in_send(account, group, content, **kwargs):
            return InteractiveResult(
                success=False,
                status="human_verify",
                sent_message_id=70,
                bot_reply_text="请完成 .自证 校验",
                matched_keywords=["自证"],
                error="命中反挂机验证关键词: 自证",
            )

        monkeypatch.setattr(pe_module.message_engine, "send_and_wait_reply", hv_in_send)
        run_hv_send = await executor.trigger_run(pb_id, 1, session_factory, wait_completion=True)
        assert run_hv_send.status == PlaybookRunStatus.HUMAN_PAUSED
        assert cleanup_calls == 0
        async with session_factory() as db:
            leader = await db.get(Account, 1)
            assert leader.is_active is False
            # 恢复账号 1 供下一项验证
            leader.is_active = True
            await db.commit()

        # --- 场景 5（AC08）：wait(bot_keyword_or_timeout) 命中反挂机词 -> 同样停号并跳过清理 ---
        cleanup_calls = 0

        async def ok_cmd(account, group, content, **kwargs):
            return InteractiveResult(
                success=True,
                status="success",
                sent_message_id=10,
                bot_reply_text="ok",
                extracted_vars={"room_id": "R1"} if "开启" in content else {},
            )

        async def hv_wait(account, group, **kwargs):
            return InteractiveResult(
                success=False,
                status="human_verify",
                bot_reply_text="请完成验证码自证",
                bot_reply_msg_id=88,
                matched_keywords=["验证码", "自证"],
                error="等待观察期间命中反挂机验证关键词: 验证码",
            )

        monkeypatch.setattr(pe_module.message_engine, "send_and_wait_reply", ok_cmd)
        monkeypatch.setattr(pe_module.message_engine, "wait_for_bot_message", hv_wait)

        run_hv_wait = await executor.trigger_run(pb_id, 1, session_factory, wait_completion=True)
        assert run_hv_wait.status == PlaybookRunStatus.HUMAN_PAUSED
        assert cleanup_calls == 0
        async with session_factory() as db:
            leader = await db.get(Account, 1)
            assert leader.is_active is False
            assert len((await db.execute(select(AccountExclusiveLock))).scalars().all()) == 0
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_ac10_stale_run_recovery_closes_steps_and_subprocess_regex_timeout():
    """AC10 / CR-C04：僵死运行自愈同步收口在途 RUNNING 步骤与孤儿锁；test-regex 子进程强杀零阻塞。"""
    engine, session_factory = await _make_db()
    try:
        async with session_factory() as db:
            db.add(AdminUser(id=1, username="admin", password_hash="x"))
            db.add_all(
                [
                    Account(id=1, owner_user_id=1, name="A1", is_active=True, status=AccountStatus.ACTIVE),
                    Account(id=2, owner_user_id=1, name="A2", is_active=True, status=AccountStatus.ACTIVE),
                ]
            )
            stale_hb = datetime.now(timezone.utc) - timedelta(seconds=300)
            db.add(
                PlaybookRun(
                    id=77,
                    owner_user_id=1,
                    snapshot_json="{}",
                    status=PlaybookRunStatus.RUNNING,
                    lock_token="stale-tok",
                    heartbeat_at=stale_hb,
                )
            )
            db.add(
                PlaybookRunStep(
                    run_id=77,
                    step_index=0,
                    step_id="create_room",
                    step_type="send_command",
                    phase="main",
                    status=PlaybookStepStatus.RUNNING,
                    started_at=stale_hb,
                )
            )
            db.add_all(
                [
                    AccountExclusiveLock(
                        account_id=1,
                        owner_user_id=1,
                        holder_id=77,
                        lock_token="stale-tok",
                        acquired_at=stale_hb,
                        expires_at=datetime.now(timezone.utc) + timedelta(seconds=300),
                    ),
                    AccountExclusiveLock(
                        account_id=2,
                        owner_user_id=1,
                        holder_id=88,
                        lock_token="expired-orphan-tok",
                        acquired_at=stale_hb,
                        expires_at=datetime.now(timezone.utc) - timedelta(seconds=10),
                    ),
                ]
            )
            await db.commit()

        rec = await PlaybookExecutor.recover_stale_runs_and_locks(session_factory, lease_seconds=60)
        assert rec["recovered_runs"] == 1
        assert rec["released_locks"] == 2

        async with session_factory() as db:
            r77 = await db.get(PlaybookRun, 77)
            assert r77.status == PlaybookRunStatus.FAILED
            steps77 = (await db.execute(select(PlaybookRunStep).where(PlaybookRunStep.run_id == 77))).scalars().all()
            assert len(steps77) == 1 and steps77[0].status == PlaybookStepStatus.FAILED
            assert len((await db.execute(select(AccountExclusiveLock))).scalars().all()) == 0

        res_ok = await regex_matcher.test_regex_in_subprocess(
            "房间号：AB-9021",
            extract_vars={"room_id": r"房间号[：:\s]*([A-Za-z0-9_-]+)"},
            required_vars=["room_id"],
        )
        assert res_ok["matched_status"] == "success"
        assert res_ok["extracted_vars"] == {"room_id": "AB-9021"}

        res_bad = await regex_matcher.test_regex_in_subprocess("aaaa!", extract_vars={"x": r"(a+)+b"})
        assert res_bad["matched_status"] == "error"

        max_tick_gap = 0.0
        stop_ticks = asyncio.Event()

        async def _monitor_loop():
            nonlocal max_tick_gap
            last = time.monotonic()
            while not stop_ticks.is_set():
                await asyncio.sleep(0.02)
                now_t = time.monotonic()
                max_tick_gap = max(max_tick_gap, now_t - last)
                last = now_t

        monitor = asyncio.create_task(_monitor_loop())
        try:
            res_timeout = await regex_matcher.test_regex_in_subprocess(
                "a" * 30 + "!",
                extract_vars={"slow": r"(a+)+b"},
                timeout_seconds=0.35,
                allow_unsafe_nested=True,
            )
        finally:
            stop_ticks.set()
            await monitor

        assert res_timeout["matched_status"] == "timeout"
        assert max_tick_gap < 0.2
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_cr_c02_account_send_lock_renews_and_signals_loss(monkeypatch):
    """CR-C02：验证共享 account_send_lock 持续续租并在续租失败时立即触发 lock_lost_event 且按 token 释放。"""
    te_mod = importlib.import_module("app.workers.task_executor")
    executor = te_mod.TaskExecutor()

    renew_calls = 0
    released: list[tuple[int, str]] = []

    async def fake_acquire(account_id, timeout_seconds=5.0):
        return "send-tok-1"

    async def fake_renew(account_id, token):
        nonlocal renew_calls
        renew_calls += 1
        # 第 1 次续租成功，第 2 次续租模拟失锁返回 False
        return renew_calls < 2

    async def fake_release(account_id, token):
        released.append((account_id, token))

    monkeypatch.setattr(te_mod, "HEARTBEAT_INTERVAL", 0.03)
    monkeypatch.setattr(te_mod, "DISTRIBUTED_LOCK_TTL", 0.09)
    monkeypatch.setattr(executor, "acquire_account_lock_with_wait", fake_acquire)
    monkeypatch.setattr(executor, "renew_account_lock", fake_renew)
    monkeypatch.setattr(executor, "release_account_lock", fake_release)

    async with executor.account_send_lock(42, timeout_seconds=1.0) as (tok, lock_lost):
        assert tok == "send-tok-1"
        assert not lock_lost.is_set()
        await asyncio.wait_for(lock_lost.wait(), timeout=1.0)
        assert lock_lost.is_set()

    assert renew_calls >= 2
    assert released == [(42, "send-tok-1")]


@pytest.mark.asyncio
async def test_cr_c01_presend_guard_blocks_send_on_cancel_or_unlock_during_prefetch_and_wait_cancel(monkeypatch):
    """CR-C01 / CR-C09：
    1) 交互式发送前网络预采阻塞期间收到 cancel_run -> 放行后 0 次 send_message，0 次清理，状态 CANCELLED；
    2) 预采阻塞期间外部强解账号锁 -> 放行后 0 次 send_message，0 次清理，状态 FAILED；
    3) 无 wait_reply 的普通剧本步骤在 get_entity 阻塞期间失锁 -> 放行后 0 次 send_message，0 次清理；
    4) wait 步骤期间调用 cancel_run -> 立即中止等待、释放全员锁、状态 CANCELLED、不执行清理。
    """
    engine, session_factory = await _make_db()
    me_mod = importlib.import_module("app.services.message_engine")
    try:
        pb_id = await _seed_five_player_team(session_factory)
        # 额外创建一个无 wait_reply 的普通剧本用于验证非交互发送前复核
        async with session_factory() as db:
            plain_pb = Playbook(
                owner_user_id=1,
                code="plain_send_pb",
                name="普通发送剧本",
                group_id=1,
                bot_identifier="@game_bot",
                trigger_type="manual",
                exclusive_lock=True,
                max_lock_ttl_seconds=300,
                roles_json=json.dumps(
                    {"leader": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1}}
                ),
                steps_json=json.dumps(
                    [
                        {
                            "id": "plain_s1",
                            "type": "send_command",
                            "target_role": "leader",
                            "execution_mode": "single",
                            "command": ".普通命令",
                            "wait_reply": None,
                            "on_error": "abort",
                        }
                    ]
                ),
                on_failure_steps_json=json.dumps(
                    [
                        {
                            "id": "plain_cleanup",
                            "type": "send_command",
                            "target_role": "leader",
                            "execution_mode": "single",
                            "command": ".不应清理",
                            "wait_reply": None,
                            "on_error": "continue",
                        }
                    ]
                ),
            )
            db.add(plain_pb)
            await db.commit()
            plain_pb_id = plain_pb.id

        executor = PlaybookExecutor()
        monkeypatch.setattr(pe_module.task_executor, "account_send_lock", _ok_send_lock)
        monkeypatch.setattr(
            pe_module.rate_limiter,
            "check_all",
            lambda _a, _g: asyncio.sleep(0, result={"allowed": True, "reason": ""}),
        )

        # --- 子场景 A：预采阻塞期间 cancel_run -> 放行后 0 次实际发信 ---
        prefetch_entered = asyncio.Event()
        prefetch_release = asyncio.Event()
        sent_messages: list[str] = []

        class _BlockingPrefetchClient:
            def is_connected(self):
                return True

            async def disconnect(self):
                return None

            async def get_entity(self, target):
                return f"entity:{target}"

            async def get_messages(self, entity, limit=25, min_id=0):
                prefetch_entered.set()
                await prefetch_release.wait()
                return [type("M", (), {"id": 100})()]

            async def send_message(self, entity, content):
                sent_messages.append(content)
                return type("Sent", (), {"id": 101})()

        async def _get_blocking_client(_session_data):
            return _BlockingPrefetchClient()

        monkeypatch.setattr(me_mod.telethon_manager, "get_client", _get_blocking_client)

        run_a = await executor.trigger_run(pb_id, 1, session_factory, wait_completion=False)
        await asyncio.wait_for(prefetch_entered.wait(), timeout=2.0)

        ok_cancel, _, _ = await executor.cancel_run(run_a.id, 1, session_factory)
        assert ok_cancel is True
        prefetch_release.set()
        bg_a = executor._running_tasks.get(run_a.id)
        if bg_a:
            await bg_a

        assert sent_messages == []
        async with session_factory() as db:
            r_a = await db.get(PlaybookRun, run_a.id)
            assert r_a.status == PlaybookRunStatus.CANCELLED
            assert len((await db.execute(select(AccountExclusiveLock))).scalars().all()) == 0

        # --- 子场景 B：预采阻塞期间强解账号 1 独占锁 -> 放行后 0 次实际发信且 0 次清理 ---
        prefetch_entered.clear()
        prefetch_release.clear()
        sent_messages.clear()

        run_b = await executor.trigger_run(pb_id, 1, session_factory, wait_completion=False)
        await asyncio.wait_for(prefetch_entered.wait(), timeout=2.0)

        async with session_factory() as db:
            ok_ul_b, _ = await AccountLockService.force_release_account_lock(db, 1, 1)
            assert ok_ul_b is True
        prefetch_release.set()
        bg_b = executor._running_tasks.get(run_b.id)
        if bg_b:
            await bg_b

        assert sent_messages == []
        async with session_factory() as db:
            r_b = await db.get(PlaybookRun, run_b.id)
            assert r_b.status == PlaybookRunStatus.FAILED
            assert len((await db.execute(select(AccountExclusiveLock))).scalars().all()) == 0

        # --- 子场景 C：普通 send_command (wait_reply=None) 在 get_entity 准备阶段失锁 -> 0 次发信且 0 次清理 ---
        entity_entered = asyncio.Event()
        entity_release = asyncio.Event()
        sent_messages.clear()

        class _BlockingEntityClient:
            def is_connected(self):
                return True

            async def disconnect(self):
                return None

            async def get_entity(self, target):
                entity_entered.set()
                await entity_release.wait()
                return f"entity:{target}"

            async def send_message(self, entity, content):
                sent_messages.append(content)
                return type("Sent", (), {"id": 201})()

        async def _get_entity_client(_session_data):
            return _BlockingEntityClient()

        monkeypatch.setattr(me_mod.telethon_manager, "get_client", _get_entity_client)

        run_c = await executor.trigger_run(plain_pb_id, 1, session_factory, wait_completion=False)
        await asyncio.wait_for(entity_entered.wait(), timeout=2.0)

        async with session_factory() as db:
            ok_ul_c, _ = await AccountLockService.force_release_account_lock(db, 1, 1)
            assert ok_ul_c is True
        entity_release.set()
        bg_c = executor._running_tasks.get(run_c.id)
        if bg_c:
            await bg_c

        assert sent_messages == []
        async with session_factory() as db:
            r_c = await db.get(PlaybookRun, run_c.id)
            assert r_c.status == PlaybookRunStatus.FAILED
            assert len((await db.execute(select(AccountExclusiveLock))).scalars().all()) == 0

        # --- 子场景 D：wait 步骤期间调用 cancel_run -> 立即中止、解锁、CANCELLED、不执行清理 ---
        wait_entered = asyncio.Event()
        cleanup_in_cancel = 0

        async def _fast_ok_send_and_wait(account, group, content, **kwargs):
            return InteractiveResult(
                success=True,
                status="success",
                sent_message_id=10,
                bot_reply_text="ok",
                extracted_vars={"room_id": "R-CANCEL"} if "开启" in content else {},
            )

        async def _blocking_wait_for_cancel(account, group, stop_event=None, **kwargs):
            wait_entered.set()
            if stop_event is not None:
                await asyncio.wait_for(stop_event.wait(), timeout=2.0)
            return InteractiveResult(success=False, status="timeout", error="cancelled")

        async def _count_cleanup(*a, **kw):
            nonlocal cleanup_in_cancel
            cleanup_in_cancel += 1
            return SendResult(success=True, message_id=99)

        monkeypatch.setattr(pe_module.message_engine, "send_and_wait_reply", _fast_ok_send_and_wait)
        monkeypatch.setattr(pe_module.message_engine, "wait_for_bot_message", _blocking_wait_for_cancel)
        monkeypatch.setattr(pe_module.message_engine, "send", _count_cleanup)

        run_d = await executor.trigger_run(pb_id, 1, session_factory, wait_completion=False)
        await asyncio.wait_for(wait_entered.wait(), timeout=2.0)
        ok_cancel_d, _, _ = await executor.cancel_run(run_d.id, 1, session_factory)
        assert ok_cancel_d is True
        bg_d = executor._running_tasks.get(run_d.id)
        if bg_d:
            await bg_d

        assert cleanup_in_cancel == 0
        async with session_factory() as db:
            r_d = await db.get(PlaybookRun, run_d.id)
            assert r_d.status == PlaybookRunStatus.CANCELLED
            assert len((await db.execute(select(AccountExclusiveLock))).scalars().all()) == 0
    finally:
        await engine.dispose()
