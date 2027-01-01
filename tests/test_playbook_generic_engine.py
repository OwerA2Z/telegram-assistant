import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
import importlib
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.config import get_settings
from app.core.security import get_current_admin_user
from app.db.base import Base, register_models
from app.db.session import get_db
from app.main import app
from app.models.account import Account, AccountStatus, AccountType
from app.models.account_exclusive_lock import AccountExclusiveLock
from app.models.admin_user import AdminUser
from app.models.group import Group
from app.models.playbook import Playbook
from app.models.playbook_run import PlaybookRun, PlaybookRunStatus
from app.models.playbook_run_step import PlaybookRunStep, PlaybookStepStatus
from app.services.account_lock_service import AccountLockService
from app.services.message_engine import InteractiveResult, MessageEngine, SendResult
from app.services.playbook_service import PlaybookService
from app.workers import scheduler as scheduler_module
from app.workers.playbook_executor import (
    PlaybookCapacityBlockedError,
    PlaybookExecutor,
)

rl_module = importlib.import_module("app.workers.rate_limiter")
pe_module = importlib.import_module("app.workers.playbook_executor")
me_module = importlib.import_module("app.services.message_engine")

TEMPLATE_PATH = (
    Path(__file__).resolve().parent.parent
    / "docs"
    / "command-sets"
    / "fanren-xiuxian-template.v1.json"
)


def _load_template_bundle() -> dict[str, Any]:
    return json.loads(TEMPLATE_PATH.read_text(encoding="utf-8"))


def _get_template_playbook(code: str) -> dict[str, Any]:
    bundle = _load_template_bundle()
    for pb in bundle["playbooks"]:
        if pb["code"] == code:
            return json.loads(json.dumps(pb))
    raise KeyError(code)


async def _make_db():
    register_models()
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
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


class _FakeClock:
    """可控虚拟时钟：同步驱动 PlaybookExecutor 与内存滑窗 RateLimiter。"""

    def __init__(self, start_epoch: float = 1_700_000_000.0):
        self.t = float(start_epoch)

    def advance(self, seconds: float) -> None:
        self.t += float(seconds)

    def mono(self) -> float:
        return self.t

    def wall(self) -> datetime:
        return datetime.fromtimestamp(self.t, tz=timezone.utc)


class _SlidingWindowRedisStub:
    """严格对齐 app/workers/rate_limiter.py:39-53 Lua 脚本语义的内存滑窗实现。"""

    def __init__(self, clock: _FakeClock):
        self.clock = clock
        self.zsets: dict[str, list[tuple[float, str]]] = {}

    async def eval(self, script, numkeys, *args):
        keys = list(args[:numkeys])
        argv = list(args[numkeys:])
        now = self.clock.t
        if numkeys == 3:
            limits = [int(argv[0]), int(argv[1]), int(argv[2])]
            window = float(argv[3])
            member = str(argv[5])
            cutoff = now - window
            for idx, key in enumerate(keys):
                entries = [item for item in self.zsets.get(key, []) if item[0] > cutoff]
                self.zsets[key] = entries
                if len(entries) >= limits[idx]:
                    return idx + 1
            for key in keys:
                self.zsets.setdefault(key, []).append((now, member))
            return 0
        # single key
        limit = int(argv[0])
        window = float(argv[1])
        member = str(argv[3])
        cutoff = now - window
        entries = [item for item in self.zsets.get(keys[0], []) if item[0] > cutoff]
        self.zsets[keys[0]] = entries
        if len(entries) >= limit:
            return 0
        entries.append((now, member))
        return 1


async def _assert_all_locks_released(session_factory) -> None:
    async with session_factory() as db:
        locks = list((await db.execute(select(AccountExclusiveLock))).scalars().all())
        assert locks == [], f"预期全员互斥锁全部释放，实际残留: {locks}"


async def _create_pb_from_dict(
    session_factory,
    pb_def: dict[str, Any],
    *,
    group_id: int = 1,
    owner_user_id: int = 1,
    bot_identifier: str | None = None,
) -> int:
    async with session_factory() as db:
        pb = await PlaybookService.create(
            db,
            owner_user_id=owner_user_id,
            sync_scheduler=False,
            code=pb_def["code"],
            name=pb_def["name"],
            description=pb_def.get("description", ""),
            group_id=group_id,
            bot_identifier=bot_identifier or pb_def.get("bot_identifier", "@xiuxian_bot"),
            trigger_type=pb_def.get("trigger_type", "manual"),
            trigger_config=pb_def.get("trigger_config", "{}"),
            is_active=pb_def.get("is_active", True),
            exclusive_lock=pb_def.get("exclusive_lock", True),
            max_lock_ttl_seconds=pb_def.get("max_lock_ttl_seconds", 600),
            normalize_dot_prefix=pb_def.get("normalize_dot_prefix", True),
            human_verify_keywords=pb_def.get(
                "human_verify_keywords", ["自证", "验证码", "举报机器人"]
            ),
            vars=pb_def.get("vars", {}),
            roles=pb_def.get("roles", {}),
            steps=pb_def.get("steps", []),
            on_failure_steps=pb_def.get("on_failure_steps", []),
        )
        await db.commit()
        return pb.id


# =============================================================================
# AC01：古修秘匣（3/4人、默认/改额、动态名单、开匣分支、首发游标续接、45s截止窗）
# =============================================================================
@pytest.mark.asyncio
async def test_ac01_guxiu_mixia_full_matrix(monkeypatch):
    engine, raw_factory = await _make_db()
    try:
        async with raw_factory() as db:
            db.add(AdminUser(id=1, username="admin", password_hash="x"))
            db.add(Group(id=1, owner_user_id=1, chat_id=-1001, name="修仙主群"))
            db.add_all(
                [
                    Account(id=1, owner_user_id=1, name="主号", is_active=True, status=AccountStatus.ACTIVE, tags_json='["大号"]'),
                    Account(id=2, owner_user_id=1, name="秘匣小号1", is_active=True, status=AccountStatus.ACTIVE, tags_json='["秘匣小号"]'),
                    Account(id=3, owner_user_id=1, name="秘匣小号2", is_active=True, status=AccountStatus.ACTIVE, tags_json='["秘匣小号"]'),
                ]
            )
            await db.commit()

        mixia_def = _get_template_playbook("activity_guxiu_mixia")
        # 压缩错峰与前置唤醒间隔以加速单测，不改变任何步骤语义
        for st in mixia_def["steps"]:
            if st.get("delay_between_members"):
                st["delay_between_members"] = [0.0, 0.0]
            if st.get("pre_send_delay_seconds") is not None:
                st["pre_send_delay_seconds"] = 0.0
        pb_id = await _create_pb_from_dict(raw_factory, mixia_def)

        cfg = get_settings()
        monkeypatch.setattr(cfg, "GROUP_RATE_LIMIT", 25)
        monkeypatch.setattr(cfg, "GLOBAL_RATE_LIMIT", 30)
        monkeypatch.setattr(cfg, "ACCOUNT_RATE_LIMIT", 10)
        monkeypatch.setattr(pe_module.task_executor, "account_send_lock", _ok_send_lock)
        monkeypatch.setattr(
            pe_module.rate_limiter,
            "check_all",
            lambda _a, _g: asyncio.sleep(0, result={"allowed": True, "reason": ""}),
        )

        # ---- 1a: 3人局默认 20000 ----
        executor = PlaybookExecutor()
        pre_sent_seq: list[tuple[int, str]] = []
        pre_msg_id_seq = {"n": 90}

        async def mock_pre_send(account, group, content, **kwargs):
            if kwargs.get("before_send_check"):
                ab = await kwargs["before_send_check"]()
                if ab:
                    return me_module.SendResult(success=False, error=ab, aborted=True)
            pre_sent_seq.append((account.id, content))
            pre_msg_id_seq["n"] += 1
            return me_module.SendResult(success=True, message_id=pre_msg_id_seq["n"])

        monkeypatch.setattr(pe_module.message_engine, "send", mock_pre_send)
        sent_1a: list[tuple[int, str]] = []
        wait_after_ids_1a: list[Any] = []

        async def send_1a(account, group, content, **kwargs):
            sent_1a.append((account.id, content))
            if content == ".古修秘匣 20000":
                return InteractiveResult(True, "success", sent_message_id=100, bot_reply_text="古修秘匣发起(1/4)", bot_reply_msg_id=101)
            if content == ".共探秘匣":
                idx = sum(1 for _, c in sent_1a if c == ".共探秘匣")
                return InteractiveResult(True, "success", sent_message_id=101 + idx * 2, bot_reply_text=f"共探入局({idx + 1}/4)", bot_reply_msg_id=102 + idx * 2)
            if content == ".破匣":
                return InteractiveResult(
                    True,
                    "success",
                    sent_message_id=110,
                    bot_reply_text="破匣成功，禁制轰开！",
                    bot_reply_msg_id=111,
                    extracted_vars={"box_opened": "禁制轰开"},
                )
            return InteractiveResult(True, "success", sent_message_id=120 + account.id, bot_reply_text="分宝已响应", bot_reply_msg_id=130 + account.id)

        async def wait_1a(account, group, **kwargs):
            wait_after_ids_1a.append(kwargs.get("after_message_id"))
            return InteractiveResult(True, "success", bot_reply_text="和平分宝结算完成", bot_reply_msg_id=150)

        monkeypatch.setattr(pe_module.message_engine, "send_and_wait_reply", send_1a)
        monkeypatch.setattr(pe_module.message_engine, "wait_for_bot_message", wait_1a)

        run_1a = await executor.trigger_run(pb_id, 1, raw_factory, enforce_rate_limit_check=True, wait_completion=True)
        assert run_1a is not None and run_1a.status == PlaybookRunStatus.COMPLETED
        assert pre_sent_seq == [(1, "1")]  # 前置唤醒仅队长首轮发 1 次，且不抢占 cursor_msg_id=100
        assert sent_1a == [
            (1, ".古修秘匣 20000"),
            (2, ".共探秘匣"),
            (3, ".共探秘匣"),
            (1, ".破匣"),
            (1, ".分宝"),
            (2, ".分宝"),
            (3, ".分宝"),
        ]
        assert sum(1 for _, c in sent_1a if c == ".破匣") == 1
        assert wait_after_ids_1a == [100]  # CR-06：首次 wait(continue) 收到首发 sent_msg_id=100（非前置 1 的 ID）
        await _assert_all_locks_released(raw_factory)

        # 增加第 4 名不同主魂小号
        async with raw_factory() as db:
            db.add(Account(id=4, owner_user_id=1, name="秘匣小号3", is_active=True, status=AccountStatus.ACTIVE, tags_json='["秘匣小号"]'))
            await db.commit()

        # ---- 1b: 4人改额 50000 + 第4人合并禁制轰开 -> .破匣 SKIPPED + wait_box_open SKIPPED + 首次 wait_settle 实传 after_message_id=200 ----
        sent_1b: list[tuple[int, str]] = []
        wait_after_ids_1b: list[Any] = []

        async def send_1b(account, group, content, **kwargs):
            sent_1b.append((account.id, content))
            if content == ".古修秘匣 50000":
                return InteractiveResult(True, "success", sent_message_id=200, bot_reply_text="古修秘匣发起(1/4)", bot_reply_msg_id=201)
            if content == ".共探秘匣":
                cnt = sum(1 for _, c in sent_1b if c == ".共探秘匣")
                if cnt == 3:
                    return InteractiveResult(
                        True,
                        "success",
                        sent_message_id=206,
                        bot_reply_text="入局成功(4/4)，禁制轰开！",
                        bot_reply_msg_id=207,
                        extracted_vars={"join_count": "4", "box_opened": "禁制轰开"},
                    )
                return InteractiveResult(
                    True,
                    "success",
                    sent_message_id=200 + cnt * 2,
                    bot_reply_text=f"入局成功({cnt + 1}/4)",
                    bot_reply_msg_id=201 + cnt * 2,
                    extracted_vars={"join_count": str(cnt + 1)},
                )
            return InteractiveResult(True, "success", sent_message_id=220 + account.id, bot_reply_text="分宝成功", bot_reply_msg_id=230 + account.id)

        async def wait_1b(account, group, **kwargs):
            wait_after_ids_1b.append(kwargs.get("after_message_id"))
            return InteractiveResult(True, "success", bot_reply_text="和平分宝完成", bot_reply_msg_id=250)

        monkeypatch.setattr(pe_module.message_engine, "send_and_wait_reply", send_1b)
        monkeypatch.setattr(pe_module.message_engine, "wait_for_bot_message", wait_1b)

        run_1b = await executor.trigger_run(pb_id, 1, raw_factory, override_vars={"stake": 50000}, enforce_rate_limit_check=True, wait_completion=True)
        assert run_1b is not None and run_1b.status == PlaybookRunStatus.COMPLETED
        assert [c for _, c in sent_1b if c == ".破匣"] == []
        assert [aid for aid, c in sent_1b if c == ".分宝"] == [1, 2, 3, 4]
        assert wait_after_ids_1b == [200]  # CR-06：跳过 wait_box_open 后首次 wait_settle 实传 after_message_id=200
        async with raw_factory() as db:
            steps_1b = list((await db.execute(select(PlaybookRunStep).where(PlaybookRunStep.run_id == run_1b.id))).scalars().all())
            by_id = {s.step_id: s.status for s in steps_1b}
            assert by_id["break_box"] == PlaybookStepStatus.SKIPPED
            assert by_id["wait_box_open"] == PlaybookStepStatus.SKIPPED
        await _assert_all_locks_released(raw_factory)

        # ---- 1c: 4人拆分2条消息（禁制轰开紧邻到达）-> wait_box_open 实传 after_message_id=300 并推进游标至 310 ----
        sent_1c: list[tuple[int, str]] = []
        wait_after_ids_1c: list[Any] = []

        async def send_1c(account, group, content, **kwargs):
            sent_1c.append((account.id, content))
            if content.startswith(".古修秘匣"):
                return InteractiveResult(True, "success", sent_message_id=300, bot_reply_text="发起(1/4)", bot_reply_msg_id=301)
            if content == ".共探秘匣":
                cnt = sum(1 for _, c in sent_1c if c == ".共探秘匣")
                return InteractiveResult(
                    True,
                    "success",
                    sent_message_id=300 + cnt * 2,
                    bot_reply_text=f"入局({cnt + 1}/4)",
                    bot_reply_msg_id=301 + cnt * 2,
                    extracted_vars={"join_count": str(cnt + 1)},
                )
            return InteractiveResult(True, "success", sent_message_id=320 + account.id, bot_reply_text="分宝成功", bot_reply_msg_id=330 + account.id)

        async def wait_1c(account, group, **kwargs):
            wait_after_ids_1c.append(kwargs.get("after_message_id"))
            if len(wait_after_ids_1c) == 1:
                return InteractiveResult(True, "success", bot_reply_text="禁制轰开，请45秒内分宝", bot_reply_msg_id=310, extracted_vars={"box_opened": "禁制轰开"})
            return InteractiveResult(True, "success", bot_reply_text="和平分宝", bot_reply_msg_id=360)

        monkeypatch.setattr(pe_module.message_engine, "send_and_wait_reply", send_1c)
        monkeypatch.setattr(pe_module.message_engine, "wait_for_bot_message", wait_1c)

        run_1c = await executor.trigger_run(pb_id, 1, raw_factory, enforce_rate_limit_check=True, wait_completion=True)
        assert run_1c is not None and run_1c.status == PlaybookRunStatus.COMPLETED
        assert [c for _, c in sent_1c if c == ".破匣"] == []
        assert [aid for aid, c in sent_1c if c == ".分宝"] == [1, 2, 3, 4]
        assert wait_after_ids_1c == [300, 310]  # 首次 wait_box_open 传 300，命中 310 后 wait_settle 传 310
        await _assert_all_locks_released(raw_factory)

        # ---- 1d: 4人编队 m3(id=4) 入局失败降级为 3 人局 -> leader 发1次 .破匣，.分宝严禁发给 m3(id=4) ----
        sent_1d: list[tuple[int, str]] = []

        async def send_1d(account, group, content, **kwargs):
            sent_1d.append((account.id, content))
            if content.startswith(".古修秘匣"):
                return InteractiveResult(True, "success", sent_message_id=400, bot_reply_text="发起(1/4)", bot_reply_msg_id=401)
            if content == ".共探秘匣":
                if account.id == 4:
                    return InteractiveResult(False, "failure", sent_message_id=406, bot_reply_text="正在闭关，入局失败", bot_reply_msg_id=407, error="命中失败关键词: 正在闭关")
                cnt = sum(1 for a, c in sent_1d if c == ".共探秘匣" and a != 4)
                return InteractiveResult(True, "success", sent_message_id=400 + cnt * 2, bot_reply_text=f"入局({cnt + 1}/4)", bot_reply_msg_id=401 + cnt * 2, extracted_vars={"join_count": str(cnt + 1)})
            if content == ".破匣":
                return InteractiveResult(True, "success", sent_message_id=410, bot_reply_text="禁制轰开", bot_reply_msg_id=411, extracted_vars={"box_opened": "禁制轰开"})
            return InteractiveResult(True, "success", sent_message_id=420 + account.id, bot_reply_text="分宝成功", bot_reply_msg_id=430 + account.id)

        monkeypatch.setattr(pe_module.message_engine, "send_and_wait_reply", send_1d)
        monkeypatch.setattr(pe_module.message_engine, "wait_for_bot_message", lambda *a, **kw: asyncio.sleep(0, result=InteractiveResult(True, "success", bot_reply_text="和平分宝", bot_reply_msg_id=450)))

        run_1d = await executor.trigger_run(pb_id, 1, raw_factory, enforce_rate_limit_check=True, wait_completion=True)
        assert run_1d is not None and run_1d.status == PlaybookRunStatus.COMPLETED
        assert [aid for aid, c in sent_1d if c == ".破匣"] == [1]
        assert [aid for aid, c in sent_1d if c == ".分宝"] == [1, 2, 3]
        assert sum(1 for aid, c in sent_1d if aid == 4 and c == ".分宝") == 0
        await _assert_all_locks_released(raw_factory)

        # ---- 1e: 仅 1 名队员入局成功 (< min_success=2) -> FAILED, 0 清理命令, 释放锁 ----
        sent_1e: list[tuple[int, str]] = []

        async def send_1e(account, group, content, **kwargs):
            sent_1e.append((account.id, content))
            if content.startswith(".古修秘匣"):
                return InteractiveResult(True, "success", sent_message_id=500, bot_reply_text="发起", bot_reply_msg_id=501)
            if account.id == 2:
                return InteractiveResult(True, "success", sent_message_id=502, bot_reply_text="入局(2/4)", bot_reply_msg_id=503)
            return InteractiveResult(False, "failure", sent_message_id=504, bot_reply_text="冷却失败", bot_reply_msg_id=505, error="冷却")

        monkeypatch.setattr(pe_module.message_engine, "send_and_wait_reply", send_1e)
        run_1e = await executor.trigger_run(pb_id, 1, raw_factory, enforce_rate_limit_check=True, wait_completion=True)
        assert run_1e is not None and run_1e.status == PlaybookRunStatus.FAILED
        assert all(c in (".古修秘匣 20000", ".共探秘匣") for _, c in sent_1e)
        await _assert_all_locks_released(raw_factory)

        # ---- 1f: 可控时钟 45s 分宝窗：压线 44.5s 成功 vs 迟读+慢发 45.2s 拦截第4人 ----
        for scenario, share_step_cost, read_lag, expect_status, expect_share_ids in [
            ("on_time", 10.0, 4.5, PlaybookRunStatus.COMPLETED, [1, 2, 3, 4]),  # 4.5 + 3*10 = 34.5 <= 45, 末条44.5s
            ("over_deadline", 14.0, 5.0, PlaybookRunStatus.FAILED, [1, 2, 3]),  # 5 + 14*3 = 47 > 45 -> 第4人 47s 被拦截
        ]:
            clock = _FakeClock()
            clk_exec = PlaybookExecutor()
            monkeypatch.setattr(clk_exec, "_now_mono", clock.mono)
            monkeypatch.setattr(clk_exec, "_now_wall", clock.wall)
            sent_1f: list[tuple[int, str]] = []

            async def send_1f(account, group, content, **kwargs):
                if kwargs.get("before_send_check"):
                    ab = await kwargs["before_send_check"]()
                    if ab:
                        return InteractiveResult(False, "aborted", error=ab)
                sent_1f.append((account.id, content))
                if content.startswith(".古修秘匣"):
                    return InteractiveResult(True, "success", sent_message_id=600, bot_reply_text="发起(1/4)", bot_reply_msg_id=601)
                if content == ".共探秘匣":
                    cnt = sum(1 for _, c in sent_1f if c == ".共探秘匣")
                    if cnt == 3:
                        # 模拟合并回复的 msg.date 比当前挂钟早 read_lag 秒（迟读扣减！）
                        reply_dt = clock.wall() - timedelta(seconds=read_lag)
                        return InteractiveResult(
                            True, "success", sent_message_id=606, bot_reply_text="入局(4/4)禁制轰开",
                            bot_reply_msg_id=607, bot_reply_date=reply_dt,
                            extracted_vars={"join_count": "4", "box_opened": "禁制轰开"},
                        )
                    return InteractiveResult(True, "success", sent_message_id=600 + cnt * 2, bot_reply_text=f"入局({cnt+1}/4)", bot_reply_msg_id=601 + cnt * 2, extracted_vars={"join_count": str(cnt+1)})
                # .分宝：每次消耗 share_step_cost 秒
                clock.advance(share_step_cost)
                return InteractiveResult(True, "success", sent_message_id=620 + account.id, bot_reply_text="分宝成功", bot_reply_msg_id=630 + account.id)

            monkeypatch.setattr(pe_module.message_engine, "send_and_wait_reply", send_1f)
            monkeypatch.setattr(pe_module.message_engine, "wait_for_bot_message", lambda *a, **kw: asyncio.sleep(0, result=InteractiveResult(True, "success", bot_reply_text="和平分宝", bot_reply_msg_id=650)))

            run_1f = await clk_exec.trigger_run(pb_id, 1, raw_factory, enforce_rate_limit_check=True, wait_completion=True)
            assert run_1f is not None and run_1f.status == expect_status, scenario
            assert [aid for aid, c in sent_1f if c == ".分宝"] == expect_share_ids, scenario
            await _assert_all_locks_released(raw_factory)
    finally:
        await engine.dispose()


# =============================================================================
# AC02：出海猎妖（2/5人、登船动态名单、3日循环、首发游标续接、30s/45s截止窗、集结散船）
# =============================================================================
@pytest.mark.asyncio
async def test_ac02_chuhai_lieyao_full_matrix(monkeypatch):
    engine, raw_factory = await _make_db()
    try:
        async with raw_factory() as db:
            db.add(AdminUser(id=1, username="admin", password_hash="x"))
            db.add(Group(id=1, owner_user_id=1, chat_id=-1001, name="修仙主群"))
            db.add_all(
                [
                    Account(id=1, owner_user_id=1, name="船长", is_active=True, status=AccountStatus.ACTIVE, tags_json='["大号"]'),
                    Account(id=2, owner_user_id=1, name="船员1", is_active=True, status=AccountStatus.ACTIVE, tags_json='["猎妖小号"]'),
                    Account(id=3, owner_user_id=1, name="船员2", is_active=True, status=AccountStatus.ACTIVE, tags_json='["猎妖小号"]'),
                    Account(id=4, owner_user_id=1, name="船员3", is_active=True, status=AccountStatus.ACTIVE, tags_json='["猎妖小号"]'),
                    Account(id=5, owner_user_id=1, name="船员4", is_active=True, status=AccountStatus.ACTIVE, tags_json='["猎妖小号"]'),
                ]
            )
            await db.commit()

        lieyao_def = _get_template_playbook("activity_chuhai_lieyao")
        def _zero_delays(steps):
            for s in steps:
                if s.get("delay_between_members"):
                    s["delay_between_members"] = [0.0, 0.0]
                if s.get("type") == "loop":
                    _zero_delays(s.get("steps") or [])
        _zero_delays(lieyao_def["steps"])
        pb_id = await _create_pb_from_dict(raw_factory, lieyao_def)

        cfg = get_settings()
        monkeypatch.setattr(cfg, "GROUP_RATE_LIMIT", 40)
        monkeypatch.setattr(cfg, "GLOBAL_RATE_LIMIT", 40)
        monkeypatch.setattr(cfg, "ACCOUNT_RATE_LIMIT", 15)
        monkeypatch.setattr(pe_module.task_executor, "account_send_lock", _ok_send_lock)
        monkeypatch.setattr(
            pe_module.rate_limiter,
            "check_all",
            lambda _a, _g: asyncio.sleep(0, result={"allowed": True, "reason": ""}),
        )

        # ---- 2a: 5人完整 3 日航程（改参 外星海 + 特殊征兆 + 海市蜃楼/妖兽群/墨蛟翻船 + 首次 wait 实传 after_message_id）----
        for scout_day2, expect_day2_cmd, sea_override in [
            ("探路发现海市蜃楼，迷雾重重", ".探路", "外海"),
            ("前方出现雾锁暗礁", ".探路", "外星海"),
            ("遭遇同行劫修拦路", ".出手", "外海"),
            ("发现大批妖兽群出没", ".出手", "外星海"),
        ]:
            executor = PlaybookExecutor()
            sent_2a: list[tuple[int, str]] = []
            wait_calls: list[dict[str, Any]] = []
            msg_seq = {"id": 1000}

            def _next_id() -> int:
                msg_seq["id"] += 1
                return msg_seq["id"]

            async def send_2a(account, group, content, **kwargs):
                sent_2a.append((account.id, content))
                sid = _next_id()
                rid = _next_id()
                if content == ".探路" and account.id == 1:
                    wr_kws = kwargs.get("extract_vars") or {}
                    if "scout_result" in wr_kws:
                        scout_cnt = sum(
                            1
                            for w in wait_calls
                            if "征兆" in (w.get("keywords") or [])
                        )
                        txt = scout_day2 if scout_cnt == 2 else "遭遇墨蛟翻船，巨浪滔天！"
                        return InteractiveResult(True, "success", sent_message_id=sid, bot_reply_text=txt, bot_reply_msg_id=rid, extracted_vars={"scout_result": txt})
                return InteractiveResult(True, "success", sent_message_id=sid, bot_reply_text=f"ok:{content}", bot_reply_msg_id=rid)

            async def wait_2a(account, group, **kwargs):
                wait_calls.append(dict(kwargs))
                mc = kwargs.get("match_contains") or ""
                kws = kwargs.get("keywords") or []
                rid = _next_id()
                # wait_omen 现同样携带 match_contains="第{{ctx.day}}日"，需先按征兆关键词分流
                if "征兆" in kws:
                    omen_idx = sum(1 for w in wait_calls if "征兆" in (w.get("keywords") or []))
                    if omen_idx == 1:
                        t = "第1日海面征兆：罗盘乱转，船底传来闷响！"
                    elif omen_idx == 2:
                        t = "第2日海面征兆：远方海雾弥漫"
                    else:
                        t = "第3日海面征兆：暗流涌动"
                    return InteractiveResult(True, "success", bot_reply_text=t, bot_reply_msg_id=rid, extracted_vars={"omen_text": t})
                if "第1日" in mc:
                    return InteractiveResult(True, "success", bot_reply_text="第1日启航，请选择航向", bot_reply_msg_id=rid)
                if "第2日" in mc:
                    return InteractiveResult(True, "success", bot_reply_text="第2日启航，请选择航向", bot_reply_msg_id=rid)
                if "第3日" in mc:
                    return InteractiveResult(True, "success", bot_reply_text="第3日启航，请选择航向", bot_reply_msg_id=rid)
                return InteractiveResult(True, "success", bot_reply_text="【深海航线·返航】满载而归", bot_reply_msg_id=rid)

            monkeypatch.setattr(pe_module.message_engine, "send_and_wait_reply", send_2a)
            monkeypatch.setattr(pe_module.message_engine, "wait_for_bot_message", wait_2a)

            run_2a = await executor.trigger_run(
                pb_id, 1, raw_factory,
                override_vars={"sea_area": sea_override},
                enforce_rate_limit_check=True,
                wait_completion=True,
            )
            assert run_2a is not None and run_2a.status == PlaybookRunStatus.COMPLETED
            # CR-06：起锚后首次 voyage_days[1]/wait_day_start 实传首个正整数 sent_msg_id=1001
            assert wait_calls[0]["after_message_id"] == 1001
            # 第1日特殊征兆跳过 .探路 -> 全员5人发 .护船
            assert sum(1 for a, c in sent_2a if c == f".航向 {sea_override}") == 15
            assert [a for a, c in sent_2a if c == ".出海猎妖"] == [1]
            assert [a for a, c in sent_2a if c == ".起锚"] == [1]
            # 第2日全员含开船号发 expect_day2_cmd（5人，开船号排第1）；第3日墨蛟翻船全员含开船号发 .护船（5人），不误判终局，共3日完成
            if expect_day2_cmd == ".探路":
                # 第2日船长探路(1) + 第2日全员探路(1,2,3,4,5) + 第3日船长探路(1)
                assert [a for a, c in sent_2a if c == ".探路"] == [1, 1, 2, 3, 4, 5, 1]
            else:
                assert [a for a, c in sent_2a if a == 1 and c == ".探路"] == [1, 1]
                assert [a for a, c in sent_2a if c == ".出手"] == [1, 2, 3, 4, 5]
            # 第1日5人护船 + 第3日5人护船（含开船号）= 10条护船
            assert sum(1 for _, c in sent_2a if c == ".护船") == 10
            async with raw_factory() as db:
                st_ids = [s.step_id for s in (await db.execute(select(PlaybookRunStep).where(PlaybookRunStep.run_id == run_2a.id))).scalars().all()]
                assert any(sid.startswith("voyage_days[1]/") for sid in st_ids)
                assert any(sid.startswith("voyage_days[2]/") for sid in st_ids)
                assert any(sid.startswith("voyage_days[3]/") for sid in st_ids)
            await _assert_all_locks_released(raw_factory)

        # ---- 2b: 5人编队中 m4(id=5) 登船失败 -> 后续全员/队员动作均严禁发给 m4(id=5) ----
        sent_2b: list[tuple[int, str]] = []
        seq_2b = {"id": 2000}

        async def send_2b(account, group, content, **kwargs):
            sent_2b.append((account.id, content))
            seq_2b["id"] += 2
            if content == ".登船" and account.id == 5:
                return InteractiveResult(False, "failure", sent_message_id=seq_2b["id"], bot_reply_text="冷却失败", bot_reply_msg_id=seq_2b["id"] + 1, error="冷却")
            if content == ".探路" and account.id == 1:
                return InteractiveResult(True, "success", sent_message_id=seq_2b["id"], bot_reply_text="妖兽群", bot_reply_msg_id=seq_2b["id"] + 1, extracted_vars={"scout_result": "妖兽群"})
            return InteractiveResult(True, "success", sent_message_id=seq_2b["id"], bot_reply_text="ok", bot_reply_msg_id=seq_2b["id"] + 1)

        async def wait_2b(account, group, **kwargs):
            seq_2b["id"] += 1
            if "征兆" in (kwargs.get("keywords") or []):
                return InteractiveResult(True, "success", bot_reply_text="海面征兆：暗流", bot_reply_msg_id=seq_2b["id"], extracted_vars={"omen_text": "海面征兆：暗流"})
            if "返航" in "".join(kwargs.get("keywords") or []):
                return InteractiveResult(True, "success", bot_reply_text="【深海航线·返航】", bot_reply_msg_id=seq_2b["id"])
            return InteractiveResult(True, "success", bot_reply_text="航向", bot_reply_msg_id=seq_2b["id"])

        monkeypatch.setattr(pe_module.message_engine, "send_and_wait_reply", send_2b)
        monkeypatch.setattr(pe_module.message_engine, "wait_for_bot_message", wait_2b)
        run_2b = await PlaybookExecutor().trigger_run(pb_id, 1, raw_factory, override_vars={"days": 1}, enforce_rate_limit_check=True, wait_completion=True)
        assert run_2b is not None and run_2b.status == PlaybookRunStatus.COMPLETED
        assert [a for a, c in sent_2b if c == ".航向 外海"] == [1, 2, 3, 4]
        assert [a for a, c in sent_2b if c == ".出手"] == [1, 2, 3, 4]
        assert [c for a, c in sent_2b if a == 5] == [".登船"]  # m4 登船失败后零后续发信
        await _assert_all_locks_released(raw_factory)

        # ---- 2c: 全部队员登船失败 -> 未起锚 -> 触发 on_failure_steps 发 1 次 .散船 ----
        sent_2c_cleanup: list[tuple[int, str]] = []

        async def send_2c(account, group, content, **kwargs):
            if content == ".出海猎妖":
                return InteractiveResult(True, "success", sent_message_id=3001, bot_reply_text="发起猎妖船", bot_reply_msg_id=3002)
            return InteractiveResult(False, "failure", sent_message_id=3003, bot_reply_text="登船失败", bot_reply_msg_id=3004, error="失败")

        async def send_raw_2c(account, group, content, **kwargs):
            sent_2c_cleanup.append((account.id, content))
            return SendResult(True, message_id=3099)

        monkeypatch.setattr(pe_module.message_engine, "send_and_wait_reply", send_2c)
        monkeypatch.setattr(pe_module.message_engine, "send", send_raw_2c)
        run_2c = await PlaybookExecutor().trigger_run(pb_id, 1, raw_factory, enforce_rate_limit_check=True, wait_completion=True)
        assert run_2c is not None and run_2c.status == PlaybookRunStatus.FAILED
        assert sent_2c_cleanup == [(1, ".散船")]
        await _assert_all_locks_released(raw_factory)

        # ---- 2d: 可控时钟 30s 选海域窗迟读超窗 + 45s 船长慢回复(42s)导致队员跨窗 -> 已起锚不发 .散船(SKIPPED) ----
        for mode_2d in ("sea_30s_late_read", "omen_45s_slow_scout"):
            clock = _FakeClock()
            clk_exec = PlaybookExecutor()
            monkeypatch.setattr(clk_exec, "_now_mono", clock.mono)
            monkeypatch.setattr(clk_exec, "_now_wall", clock.wall)
            cleanup_cmds: list[str] = []
            member_actions_sent: list[int] = []

            async def send_2d(account, group, content, **kwargs):
                if kwargs.get("before_send_check"):
                    ab = await kwargs["before_send_check"]()
                    if ab:
                        return InteractiveResult(False, "aborted", error=ab)
                if content == ".航向 外海" and mode_2d == "sea_30s_late_read":
                    clock.advance(8.0)  # 迟读10s -> 剩20s, 前2人发完16s, 第3人24s>20s后第4人被拦
                if content == ".探路" and account.id == 1 and mode_2d == "omen_45s_slow_scout":
                    clock.advance(42.0)  # 船长慢回复耗时 42s，剩余仅 3s
                    return InteractiveResult(True, "success", sent_message_id=4050, bot_reply_text="妖兽群", bot_reply_msg_id=4051, extracted_vars={"scout_result": "妖兽群"})
                if content == ".出手":
                    member_actions_sent.append(account.id)
                    clock.advance(2.0)  # 第1名队员后44s，第2名后46s -> 第3/4名被拦
                return InteractiveResult(True, "success", sent_message_id=4000 + account.id, bot_reply_text="ok", bot_reply_msg_id=4100 + account.id)

            async def wait_2d(account, group, **kwargs):
                if "征兆" in (kwargs.get("keywords") or []):
                    return InteractiveResult(True, "success", bot_reply_text="海面征兆：暗流", bot_reply_msg_id=4202, bot_reply_date=clock.wall(), extracted_vars={"omen_text": "海面征兆：暗流"})
                # 选海域公告：若测迟读则 msg.date 比当前挂钟早 10s
                lag = 10.0 if mode_2d == "sea_30s_late_read" else 0.0
                return InteractiveResult(True, "success", bot_reply_text="第1日选择航向", bot_reply_msg_id=4201, bot_reply_date=clock.wall() - timedelta(seconds=lag))

            async def raw_cleanup_2d(account, group, content, **kwargs):
                cleanup_cmds.append(content)
                return SendResult(True, message_id=4999)

            monkeypatch.setattr(pe_module.message_engine, "send_and_wait_reply", send_2d)
            monkeypatch.setattr(pe_module.message_engine, "wait_for_bot_message", wait_2d)
            monkeypatch.setattr(pe_module.message_engine, "send", raw_cleanup_2d)

            run_2d = await clk_exec.trigger_run(pb_id, 1, raw_factory, override_vars={"days": 1}, enforce_rate_limit_check=True, wait_completion=True)
            assert run_2d is not None and run_2d.status == PlaybookRunStatus.FAILED
            assert cleanup_cmds == []  # 已起锚，绝不误发 .散船！
            if mode_2d == "omen_45s_slow_scout":
                assert len(member_actions_sent) < 4  # 后续队员被 45s 窗截断不补发
            async with raw_factory() as db:
                cl_rows = list((await db.execute(select(PlaybookRunStep).where(PlaybookRunStep.run_id == run_2d.id, PlaybookRunStep.phase == "cleanup"))).scalars().all())
                assert len(cl_rows) == 1 and cl_rows[0].status == PlaybookStepStatus.SKIPPED
            await _assert_all_locks_released(raw_factory)
    finally:
        await engine.dispose()


# =============================================================================
# AC03：归属隔离、本方直回自证、高流量>30条升序分页、跨轮清脏值、未知兜底、跨截止重试拦截
# =============================================================================
@pytest.mark.asyncio
async def test_ac03_ownership_pagination_hv_reset_fallback_and_deadline_retry(monkeypatch):
    class _PagedBotClient:
        def __init__(self, msgs):
            self.msgs = list(msgs)
            self.connected = True

        def is_connected(self):
            return self.connected

        async def disconnect(self):
            self.connected = False

        async def get_me(self):
            return SimpleNamespace(id=1001)

        async def get_entity(self, target):
            if str(target) == "@game_bot":
                return SimpleNamespace(id=9999, username="game_bot")
            return SimpleNamespace(id=-1001)

        async def get_messages(self, entity, limit=30, min_id=0, reverse=False):
            matched = [m for m in self.msgs if m.id > (min_id or 0)]
            if reverse:
                matched.sort(key=lambda m: m.id)
                return matched[:limit]
            matched.sort(key=lambda m: m.id, reverse=True)
            return matched[:limit]

    me = MessageEngine()
    acc = Account(id=1, name="船长甲", account_type=AccountType.USER, session_data="enc", is_active=True)
    group = Group(id=1, chat_id=-1001)

    # 1. CR-02：他船沉船(无青舟号) + 回复他人 -> 忽略；本船第1日公告命中；本船无轮次沉船早停；无归属共享沉船在 early_exit_require_ownership=True 下不误停
    msgs_iso = [
        SimpleNamespace(id=101, out=False, sender_id=9999, raw_text="【他船】白莲号遭遇风暴沉船了！", reply_to=None),
        SimpleNamespace(id=102, out=False, sender_id=9999, raw_text="【青舟号】第1日请选择航向（回复他人888）", reply_to=SimpleNamespace(reply_to_msg_id=888)),
        SimpleNamespace(id=103, out=False, sender_id=9999, raw_text="【青舟号】第1日启航，请选择航向", reply_to=None),
        SimpleNamespace(id=104, out=False, sender_id=9999, raw_text="【青舟号】船体受损沉船，航程提前结束！", reply_to=None),
    ]
    client_iso = _PagedBotClient(msgs_iso)
    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=client_iso))

    res_day1 = await me.wait_for_bot_message(
        acc, group,
        bot_identifier="@game_bot",
        after_message_id=100,
        own_sent_msg_ids={100},
        ignore_replies_to_others=True,
        ownership_match="青舟号",
        early_exit_require_ownership=True,
        match_contains="第1日",
        keywords=["航向"],
        early_exit_keywords=["沉船", "航程结束"],
        early_exit_exclude_keywords=["墨蛟翻船"],
        duration_seconds=0.3,
        poll_interval_seconds=0.05,
        on_timeout="fail",
    )
    assert res_day1.status == "success" and res_day1.bot_reply_msg_id == 103

    # 继续从 103 往后等第 2 日（带 match_contains="第2日"），应命中无轮次字样的本船沉船 104 触发 early_exit
    res_early = await me.wait_for_bot_message(
        acc, group,
        bot_identifier="@game_bot",
        after_message_id=103,
        own_sent_msg_ids={100},
        ignore_replies_to_others=True,
        ownership_match="青舟号",
        early_exit_require_ownership=True,
        match_contains="第2日",
        keywords=["航向"],
        early_exit_keywords=["沉船", "航程结束"],
        early_exit_exclude_keywords=["墨蛟翻船"],
        duration_seconds=0.3,
        poll_interval_seconds=0.05,
        on_timeout="fail",
    )
    assert res_early.status == "early_exit" and res_early.bot_reply_msg_id == 104

    # 共享无归属沉船公告在 early_exit_require_ownership=True 且 ownership_match=None 下绝不误停
    shared_sink_client = _PagedBotClient(
        [SimpleNamespace(id=201, out=False, sender_id=9999, raw_text="某艘猎妖船沉船了", reply_to=None)]
    )
    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=shared_sink_client))
    res_shared_safe = await me.wait_for_bot_message(
        acc, group,
        bot_identifier="@game_bot",
        after_message_id=200,
        own_sent_msg_ids={200},
        ignore_replies_to_others=True,
        ownership_match=None,
        early_exit_require_ownership=True,
        keywords=["航向"],
        early_exit_keywords=["沉船"],
        duration_seconds=0.12,
        poll_interval_seconds=0.05,
        on_timeout="fail",
    )
    assert res_shared_safe.status == "timeout" and res_shared_safe.success is False

    # 2. CR-02：本方直接回复含 .自证 绝不被 ignore_replies_to_others 或 match_contains 过滤
    hv_direct_client = _PagedBotClient(
        [SimpleNamespace(id=301, out=False, sender_id=9999, raw_text="检测到异常，请立即 .自证 完成验证", reply_to=SimpleNamespace(reply_to_msg_id=300))]
    )
    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=hv_direct_client))
    res_hv = await me.wait_for_bot_message(
        acc, group,
        bot_identifier="@game_bot",
        after_message_id=300,
        own_sent_msg_ids={300},
        ignore_replies_to_others=True,
        ownership_match="青舟号",
        match_contains="第1日",
        keywords=["航向"],
        human_verify_keywords=["自证", "验证码"],
        duration_seconds=0.3,
        poll_interval_seconds=0.05,
    )
    assert res_hv.status == "human_verify" and res_hv.bot_reply_msg_id == 301

    # 3. R01-B：高流量 >30 条（公告后 45 条刷屏 + 公告在 45 条刷屏之后），升序分页不漏抓
    flood_msgs_early = [
        SimpleNamespace(id=401, out=False, sender_id=9999, raw_text="禁制轰开！", reply_to=None),
        *[SimpleNamespace(id=402 + i, out=False, sender_id=7777, raw_text=f"路人刷屏{i}", reply_to=None) for i in range(45)],
    ]
    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=_PagedBotClient(flood_msgs_early)))
    res_flood1 = await me.wait_for_bot_message(
        acc, group, bot_identifier="@game_bot", after_message_id=400, keywords=["禁制轰开"], duration_seconds=0.3, poll_interval_seconds=0.05
    )
    assert res_flood1.status == "success" and res_flood1.bot_reply_msg_id == 401

    flood_msgs_late = [
        *[SimpleNamespace(id=501 + i, out=False, sender_id=7777, raw_text=f"路人刷屏{i}", reply_to=None) for i in range(45)],
        SimpleNamespace(id=546, out=False, sender_id=9999, raw_text="禁制轰开！", reply_to=None),
    ]
    monkeypatch.setattr(me_module.telethon_manager, "get_client", lambda _s: asyncio.sleep(0, result=_PagedBotClient(flood_msgs_late)))
    res_flood2 = await me.wait_for_bot_message(
        acc, group, bot_identifier="@game_bot", after_message_id=500, keywords=["禁制轰开"], duration_seconds=0.3, poll_interval_seconds=0.05
    )
    assert res_flood2.status == "success" and res_flood2.bot_reply_msg_id == 546

    # 4/5/6. 跨轮清脏值 + 未知征兆/未知探路结果(D1=A) + 跨截止限流重试拦截(CR-05)
    engine, raw_factory = await _make_db()
    try:
        async with raw_factory() as db:
            db.add(AdminUser(id=1, username="admin", password_hash="x"))
            db.add(Group(id=1, owner_user_id=1, chat_id=-1001, name="修仙主群"))
            db.add_all(
                [
                    Account(id=1, owner_user_id=1, name="船长", is_active=True, status=AccountStatus.ACTIVE, tags_json='["大号"]'),
                    Account(id=2, owner_user_id=1, name="船员1", is_active=True, status=AccountStatus.ACTIVE, tags_json='["猎妖小号"]'),
                ]
            )
            await db.commit()

        lieyao_def = _get_template_playbook("activity_chuhai_lieyao")
        for s in lieyao_def["steps"]:
            if s.get("delay_between_members"):
                s["delay_between_members"] = [0.0, 0.0]
            if s.get("type") == "loop":
                for sub in s["steps"]:
                    if sub.get("delay_between_members"):
                        sub["delay_between_members"] = [0.0, 0.0]
        pb_id = await _create_pb_from_dict(raw_factory, lieyao_def)

        monkeypatch.setattr(pe_module.task_executor, "account_send_lock", _ok_send_lock)
        monkeypatch.setattr(pe_module.rate_limiter, "check_all", lambda _a, _g: asyncio.sleep(0, result={"allowed": True, "reason": ""}))

        # 4 & 5: 第1日未知征兆 -> 船长 .探路 -> 未知结果走 {{vars.default_action}}(.护船)；第2日征兆超时(on_timeout=fail)不沿用旧动作
        sent_r06: list[tuple[int, str]] = []
        omen_calls = {"n": 0}

        async def send_r06(account, group, content, **kwargs):
            sent_r06.append((account.id, content))
            if content == ".探路":
                return InteractiveResult(True, "success", sent_message_id=705, bot_reply_text="从未见过的奇异天象", bot_reply_msg_id=706, extracted_vars={"scout_result": "从未见过的奇异天象"})
            return InteractiveResult(True, "success", sent_message_id=701 + len(sent_r06), bot_reply_text="ok", bot_reply_msg_id=750 + len(sent_r06))

        async def wait_r06(account, group, **kwargs):
            if "征兆" in (kwargs.get("keywords") or []):
                omen_calls["n"] += 1
                if omen_calls["n"] == 1:
                    return InteractiveResult(True, "success", bot_reply_text="海面征兆：未知紫霞", bot_reply_msg_id=720, extracted_vars={"omen_text": "海面征兆：未知紫霞"})
                return InteractiveResult(False, "timeout", error="征兆超时")
            return InteractiveResult(True, "success", bot_reply_text="第N日航向", bot_reply_msg_id=710 + omen_calls["n"])

        monkeypatch.setattr(pe_module.message_engine, "send_and_wait_reply", send_r06)
        monkeypatch.setattr(pe_module.message_engine, "wait_for_bot_message", wait_r06)
        run_r06 = await PlaybookExecutor().trigger_run(pb_id, 1, raw_factory, override_vars={"days": 2}, wait_completion=True)
        assert run_r06 is not None and run_r06.status == PlaybookRunStatus.FAILED
        # 第1日：未知征兆走船长 .探路 + 未知结果全员(含开船号)走默认 .护船；第2日：未再次发 .护船 或 .探路
        assert [a for a, c in sent_r06 if c == ".探路"] == [1]
        assert [a for a, c in sent_r06 if c == ".护船"] == [1, 2]
        ctx_after = json.loads(run_r06.context_vars_json)
        assert "member_action" not in ctx_after and "omen_text" not in ctx_after

        # 6. CR-05：距截止剩 1s 时遇限流退避(2s) -> 立即放弃重试不跨截止补发
        clock = _FakeClock()
        clk_exec = PlaybookExecutor()
        monkeypatch.setattr(clk_exec, "_now_mono", clock.mono)
        monkeypatch.setattr(clk_exec, "_now_wall", clock.wall)
        monkeypatch.setattr(clk_exec, "_sample_rate_limit_backoff", lambda: 2.0)

        rl_calls = {"n": 0}
        async def always_group_limited(_a, _g):
            rl_calls["n"] += 1
            return {"allowed": False, "reason": "Group 1 rate limit"}

        monkeypatch.setattr(pe_module.rate_limiter, "check_all", always_group_limited)
        send_called = {"n": 0}
        monkeypatch.setattr(pe_module.message_engine, "send", lambda *a, **kw: asyncio.sleep(0, result=(send_called.__setitem__("n", send_called["n"] + 1) or SendResult(True, 1))))

        short_win_pb = {
            "code": "deadline_retry_guard",
            "name": "跨截止重试拦截",
            "roles": {"leader": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1}},
            "steps": [
                {
                    "id": "s1",
                    "type": "send_command",
                    "target_role": "leader",
                    "execution_mode": "single",
                    "command": ".test",
                    "batch_timeout_seconds": 1.0,
                    "on_deadline_exceeded": "fail",
                }
            ],
        }
        pb_dl_id = await _create_pb_from_dict(raw_factory, short_win_pb)
        run_dl = await clk_exec.trigger_run(pb_dl_id, 1, raw_factory, wait_completion=True)
        assert run_dl is not None and run_dl.status == PlaybookRunStatus.FAILED
        assert rl_calls["n"] == 1  # 未重试
        assert send_called["n"] == 0  # 未补发
        await _assert_all_locks_released(raw_factory)

        # 7. AC03-2 端到端：在循环内 wait 与 send_command 分别命中反挂机词 -> 停号、跳过清理、HUMAN_PAUSED、零验证回复
        for hv_stage in ("in_loop_wait", "in_loop_send"):
            async with raw_factory() as db:
                for aid in (1, 2):
                    a_obj = await db.get(Account, aid)
                    a_obj.is_active = True
                await db.commit()

            cleanup_hv_sent: list[str] = []
            monkeypatch.setattr(pe_module.rate_limiter, "check_all", lambda _a, _g: asyncio.sleep(0, result={"allowed": True, "reason": ""}))
            monkeypatch.setattr(pe_module.message_engine, "send", lambda a, g, c, **kw: asyncio.sleep(0, result=(cleanup_hv_sent.append(c) or SendResult(True, 9999))))

            async def _hv_send_and_wait(account, group, content, **kwargs):
                if hv_stage == "in_loop_send" and content.startswith(".航向"):
                    return InteractiveResult(False, "human_verify", sent_message_id=9101, bot_reply_text="请完成验证码自证", bot_reply_msg_id=9102, matched_keywords=["验证码"], error="命中反挂机验证关键词: 验证码")
                return InteractiveResult(True, "success", sent_message_id=9001 + account.id, bot_reply_text="ok", bot_reply_msg_id=9050 + account.id)

            async def _hv_wait(account, group, **kwargs):
                if hv_stage == "in_loop_wait":
                    return InteractiveResult(False, "human_verify", bot_reply_text="检测到异常请 .自证", bot_reply_msg_id=9201, matched_keywords=["自证"], error="命中反挂机验证关键词: 自证")
                return InteractiveResult(True, "success", bot_reply_text="第1日选择航向", bot_reply_msg_id=9200)

            monkeypatch.setattr(pe_module.message_engine, "send_and_wait_reply", _hv_send_and_wait)
            monkeypatch.setattr(pe_module.message_engine, "wait_for_bot_message", _hv_wait)

            run_hv = await PlaybookExecutor().trigger_run(pb_id, 1, raw_factory, override_vars={"days": 1}, wait_completion=True)
            assert run_hv is not None and run_hv.status == PlaybookRunStatus.HUMAN_PAUSED
            assert cleanup_hv_sent == []  # 严禁执行清理或发任何验证回复
            async with raw_factory() as db:
                acc1 = await db.get(Account, 1)
                assert acc1.is_active is False
            await _assert_all_locks_released(raw_factory)
    finally:
        await engine.dispose()


# =============================================================================
# AC04：旧 all / 旧 wait 兼容、模板无损往返、递归/白名单校验与列宽安全(R10)
# =============================================================================
@pytest.mark.asyncio
async def test_ac04_legacy_compat_validation_template_roundtrip_and_column_widths(monkeypatch):
    engine, raw_factory = await _make_db()
    monkeypatch.setattr("app.services.task_service.add_task_job", lambda t: asyncio.sleep(0, result=True))
    monkeypatch.setattr("app.services.task_service.remove_task_job", lambda tid: asyncio.sleep(0, result=True))
    monkeypatch.setattr("app.services.playbook_service.add_playbook_job", lambda pb: asyncio.sleep(0, result=True))
    monkeypatch.setattr("app.services.playbook_service.remove_playbook_job", lambda pid: asyncio.sleep(0, result=True))
    monkeypatch.setattr(
        scheduler_module,
        "reconcile_task_jobs",
        lambda ids, db_factory=None: asyncio.sleep(
            0, result=SimpleNamespace(ok=True, failed_task_ids=[], errors={})
        ),
    )
    monkeypatch.setattr("app.api.playbooks.async_session_factory", raw_factory)
    monkeypatch.setattr(pe_module.task_executor, "account_send_lock", _ok_send_lock)
    monkeypatch.setattr(pe_module.rate_limiter, "check_all", lambda _a, _g: asyncio.sleep(0, result={"allowed": True, "reason": ""}))

    async with raw_factory() as db:
        db.add(AdminUser(id=1, username="admin1", password_hash="x", is_active=True))
        db.add(Group(id=1, owner_user_id=1, chat_id=-1001, name="修仙主群", is_active=True))
        db.add(Group(id=2, owner_user_id=1, chat_id=-1002, name="修仙", is_active=True))
        db.add_all(
            [
                Account(id=1, owner_user_id=1, name="A1", is_active=True, status=AccountStatus.ACTIVE, tags_json='["大号"]'),
                Account(id=2, owner_user_id=1, name="A2", is_active=True, status=AccountStatus.ACTIVE, tags_json='["小号"]'),
            ]
        )
        await db.commit()

    async def override_get_db():
        async with raw_factory() as db:
            try:
                yield db
                await db.commit()
            except Exception:
                await db.rollback()
                raise

    app.dependency_overrides[get_db] = override_get_db
    app.dependency_overrides[get_current_admin_user] = lambda: AdminUser(id=1, username="admin1", password_hash="x", is_active=True)

    try:
        # 1. CR-01 & CR-06：旧 roles={"all": [1], "leader": [2]} + 旧 wait（默认 latest）
        legacy_pb_id = await _create_pb_from_dict(
            raw_factory,
            {
                "code": "legacy_all_role_pb",
                "name": "旧 all 角色与旧 wait 兼容",
                "roles": {
                    "all": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1},
                    "leader": {"selector": {"mode": "explicit", "account_ids": [2]}, "min_count": 1},
                },
                "steps": [
                    {
                        "id": "send_all_literal",
                        "type": "send_command",
                        "target_role": "all",
                        "execution_mode": "sequential",
                        "command": ".旧指令",
                    },
                    {
                        "id": "legacy_wait",
                        "type": "wait",
                        "mode": "bot_keyword_or_timeout",
                        "observer_role": "leader",
                        "duration_seconds": 10,
                        "poll_interval_seconds": 1,
                        "keywords": ["结算"],
                    },
                ],
            },
        )
        sent_legacy: list[int] = []
        wait_kwargs_legacy: list[dict[str, Any]] = []

        monkeypatch.setattr(pe_module.message_engine, "send", lambda acc, grp, content, **kw: asyncio.sleep(0, result=(sent_legacy.append(acc.id) or SendResult(True, message_id=900))))
        monkeypatch.setattr(pe_module.message_engine, "wait_for_bot_message", lambda acc, grp, **kw: asyncio.sleep(0, result=(wait_kwargs_legacy.append(kw) or InteractiveResult(True, "success", bot_reply_text="结算", bot_reply_msg_id=905))))

        run_leg = await PlaybookExecutor().trigger_run(legacy_pb_id, 1, raw_factory, wait_completion=True)
        assert run_leg is not None and run_leg.status == PlaybookRunStatus.COMPLETED
        assert sent_legacy == [1]  # 严禁发给 acc2！
        assert wait_kwargs_legacy[0]["after_message_id"] is None  # CR-06：旧 wait 固定传 None
        assert wait_kwargs_legacy[0]["ignore_replies_to_others"] is False

        # 2. 真实模板 dry-run -> import -> export 无损往返
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            bundle = _load_template_bundle()
            r_dry = await client.post("/api/command-sets/import?dry_run=true", json=bundle)
            assert r_dry.status_code == 200 and r_dry.json()["success"] is True
            assert r_dry.json()["data"]["playbooks_created"] == len(bundle["playbooks"])

            r_imp = await client.post("/api/command-sets/import?dry_run=false", json=bundle)
            assert r_imp.status_code == 200 and r_imp.json()["success"] is True

            r_exp = await client.get("/api/command-sets/export")
            assert r_exp.status_code == 200 and r_exp.json()["success"] is True
            exp_pbs = {p["code"]: p for p in r_exp.json()["data"]["playbooks"]}
            assert "activity_guxiu_mixia" in exp_pbs and "activity_chuhai_lieyao" in exp_pbs
            assert exp_pbs["activity_chuhai_lieyao"]["steps"][3]["type"] == "loop"
            assert exp_pbs["activity_chuhai_lieyao"]["on_failure_steps"][0]["when"] == {
                "var": "ctx.sailed_leader_count",
                "op": "not_exists",
            }

            # 3. 递归与白名单校验矩阵（精准报步骤路径 ID 且原配置字节级不变）
            async with raw_factory() as db:
                pb_row = (await db.execute(select(Playbook).where(Playbook.code == "legacy_all_role_pb"))).scalar_one()
                orig_steps_raw = pb_row.steps_json
                orig_cleanup_raw = pb_row.on_failure_steps_json

            invalid_cases = [
                # 深度 > 3（4层嵌套 loop）
                (
                    {"steps": [{"id": "l1", "type": "loop", "max_iterations": 1, "steps": [{"id": "l2", "type": "loop", "max_iterations": 1, "steps": [{"id": "l3", "type": "loop", "max_iterations": 1, "steps": [{"id": "l4", "type": "loop", "max_iterations": 1, "steps": [{"id": "s", "type": "send_command", "target_role": "leader", "command": ".a"}]}]}]}]}]},
                    "l1/l2/l3/l4",
                ),
                # 轮数 > 20
                (
                    {"steps": [{"id": "big_loop", "type": "loop", "max_iterations": 21, "steps": [{"id": "s", "type": "send_command", "target_role": "leader", "command": ".a"}]}]},
                    "big_loop",
                ),
                # 步数 > 200（20 * 11 = 220）
                (
                    {"steps": [{"id": "many_steps", "type": "loop", "max_iterations": 20, "steps": [{"id": f"s{i}", "type": "send_command", "target_role": "leader", "command": ".a"} for i in range(11)]}]},
                    "many_steps/",
                ),
                # 清理含 loop
                (
                    {"on_failure_steps": [{"id": "bad_cl_loop", "type": "loop", "max_iterations": 2, "steps": [{"id": "s", "type": "send_command", "target_role": "leader", "command": ".a"}]}]},
                    "cleanup/bad_cl_loop",
                ),
                # ReDoS (a+)+
                (
                    {"steps": [{"id": "outer", "type": "loop", "max_iterations": 2, "steps": [{"id": "w_redos", "type": "wait", "mode": "bot_keyword_or_timeout", "observer_role": "leader", "extract_vars": {"x": "(a+)+$"}}]}]},
                    "outer/w_redos",
                ),
                # map_var 含带空格 {{ ctx.x }}
                (
                    {"steps": [{"id": "outer", "type": "loop", "max_iterations": 2, "steps": [{"id": "bad_map", "type": "map_var", "source_var": "ctx.color", "target_var": "act", "rules": [{"match_type": "contains", "patterns": ["红"], "value": "{{ ctx.x }}"}], "default_value": ".a"}]}]},
                    "outer/bad_map",
                ),
                # 未声明角色
                (
                    {"steps": [{"id": "bad_role_step", "type": "send_command", "target_role": "ghost_role", "command": ".a"}]},
                    "bad_role_step",
                ),
                # 未声明 target_group
                (
                    {"steps": [{"id": "bad_grp_step", "type": "send_command", "target_group": "undeclared_grp", "command": ".a"}]},
                    "bad_grp_step",
                ),
                # require_all_targets 与 min_success 冲突
                (
                    {"steps": [{"id": "conflict_req", "type": "send_command", "target_role": "leader", "command": ".a", "require_all_targets": True, "min_success": 1}]},
                    "conflict_req",
                ),
            ]
            for patch_payload, expected_path in invalid_cases:
                r_bad = await client.put(f"/api/playbooks/{legacy_pb_id}", json=patch_payload)
                assert r_bad.status_code == 200 and r_bad.json()["success"] is False
                assert expected_path in r_bad.json()["message"], f"缺少路径 {expected_path}: {r_bad.json()}"

            async with raw_factory() as db:
                pb_after = await db.get(Playbook, legacy_pb_id)
                assert pb_after.steps_json == orig_steps_raw
                assert pb_after.on_failure_steps_json == orig_cleanup_raw

        # 4. R10 列宽安全：超长嵌套路径(>120)与超长多角色名(>80)写入后 step_id<=100 且 role_name<=60
        long_r1 = "role_alpha_" + "x" * 35
        long_r2 = "role_beta_" + "y" * 35
        long_pb_id = await _create_pb_from_dict(
            raw_factory,
            {
                "code": "col_width_check",
                "name": "列宽安全校验",
                "roles": {
                    long_r1: {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1},
                    long_r2: {"selector": {"mode": "explicit", "account_ids": [2]}, "min_count": 1},
                },
                "steps": [
                    {
                        "id": "outer_loop_" + "a" * 50,
                        "type": "loop",
                        "max_iterations": 1,
                        "steps": [
                            {
                                "id": "inner_step_" + "b" * 70,
                                "type": "send_command",
                                "target_roles": [long_r1, long_r2],
                                "execution_mode": "sequential",
                                "command": ".ping",
                            }
                        ],
                    }
                ],
            },
        )
        run_long = await PlaybookExecutor().trigger_run(long_pb_id, 1, raw_factory, wait_completion=True)
        assert run_long is not None and run_long.status == PlaybookRunStatus.COMPLETED
        async with raw_factory() as db:
            rows = list((await db.execute(select(PlaybookRunStep).where(PlaybookRunStep.run_id == run_long.id))).scalars().all())
            assert len(rows) == 2
            for r in rows:
                assert len(r.step_id) <= 100
                assert len(r.role_name or "") <= 60
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()


# =============================================================================
# AC05：短事务、D6 静态预检精准矩阵、真实滑窗限流（5/60s、25/60s 40s反例、>=60s两正例、40/40直通）
# =============================================================================
@pytest.mark.asyncio
async def test_ac05_short_tx_precheck_matrix_and_real_sliding_window_rate_limits(monkeypatch):
    engine, raw_factory = await _make_db()
    tracker = _TrackingSessionFactory(raw_factory)
    cfg = get_settings()

    monkeypatch.setattr("app.services.playbook_service.add_playbook_job", lambda pb: asyncio.sleep(0, result=True))
    monkeypatch.setattr("app.services.playbook_service.remove_playbook_job", lambda pid: asyncio.sleep(0, result=True))
    monkeypatch.setattr(
        scheduler_module,
        "reconcile_task_jobs",
        lambda ids, db_factory=None: asyncio.sleep(
            0, result=SimpleNamespace(ok=True, failed_task_ids=[], errors={})
        ),
    )
    monkeypatch.setattr("app.api.playbooks.async_session_factory", raw_factory)
    monkeypatch.setattr(scheduler_module, "async_session_factory", raw_factory)
    monkeypatch.setattr(pe_module.task_executor, "account_send_lock", _ok_send_lock)

    async with raw_factory() as db:
        db.add(AdminUser(id=1, username="admin1", password_hash="x", is_active=True))
        db.add(Group(id=1, owner_user_id=1, chat_id=-1001, name="修仙主群", is_active=True))
        db.add_all(
            [
                Account(id=1, owner_user_id=1, name="大号", is_active=True, status=AccountStatus.ACTIVE, tags_json='["大号"]'),
                Account(id=2, owner_user_id=1, name="号2", is_active=True, status=AccountStatus.ACTIVE, tags_json='["秘匣小号","猎妖小号","池"]'),
                Account(id=3, owner_user_id=1, name="号3", is_active=True, status=AccountStatus.ACTIVE, tags_json='["秘匣小号","猎妖小号","池"]'),
                Account(id=4, owner_user_id=1, name="号4", is_active=True, status=AccountStatus.ACTIVE, tags_json='["秘匣小号","猎妖小号","池"]'),
                Account(id=5, owner_user_id=1, name="号5", is_active=True, status=AccountStatus.ACTIVE, tags_json='["猎妖小号","池"]'),
                Account(id=6, owner_user_id=1, name="号6", is_active=True, status=AccountStatus.ACTIVE, tags_json='["池"]'),
            ]
        )
        await db.commit()

    async def override_get_db():
        async with raw_factory() as db:
            try:
                yield db
                await db.commit()
            except Exception:
                await db.rollback()
                raise

    app.dependency_overrides[get_db] = override_get_db
    app.dependency_overrides[get_current_admin_user] = lambda: AdminUser(id=1, username="admin1", password_hash="x", is_active=True)

    try:
        # ---- 3a: 2人×3轮无间隔（6条 > 5）-> 手动 run-now 与 定时 scheduler 均被拦截 ----
        monkeypatch.setattr(cfg, "GROUP_RATE_LIMIT", 5)
        monkeypatch.setattr(cfg, "GLOBAL_RATE_LIMIT", 30)
        monkeypatch.setattr(cfg, "ACCOUNT_RATE_LIMIT", 10)
        monkeypatch.setattr(cfg, "RATE_WINDOW_SECONDS", 60)

        loop3_pb_id = await _create_pb_from_dict(
            raw_factory,
            {
                "code": "two_by_three_loop",
                "name": "2人3轮无间隔",
                "roles": {"team": {"selector": {"mode": "explicit", "account_ids": [1, 2]}, "min_count": 2}},
                "steps": [
                    {
                        "id": "r3",
                        "type": "loop",
                        "max_iterations": 3,
                        "steps": [{"id": "s", "type": "send_command", "target_role": "team", "execution_mode": "sequential", "command": ".ping"}],
                    }
                ],
            },
        )
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            r_blk = await client.post(f"/api/playbooks/{loop3_pb_id}/run-now", json={})
            assert r_blk.json()["success"] is False
            assert r_blk.json()["data"]["rate_limit_blocked"] is True
            assert r_blk.json()["data"]["capacity_check"]["estimated_peak_group_messages"] == 6

        # 定时调度器也拦截（零建 PlaybookRun）
        await scheduler_module._execute_playbook(loop3_pb_id)
        async with raw_factory() as db:
            runs_after_sched = list((await db.execute(select(PlaybookRun).where(PlaybookRun.playbook_id == loop3_pb_id))).scalars().all())
            assert runs_after_sched == []

        # ---- 3b: 无 limit 标签池 -> 静态预览 is_sufficient=False，运行触发按 DB 实查 5 人(5*2=10 > 5)阻断 ----
        unbounded_pb_id = await _create_pb_from_dict(
            raw_factory,
            {
                "code": "unbounded_tag_pool",
                "name": "无上限标签池",
                "roles": {"pool": {"selector": {"mode": "by_tags", "required_tags": ["池"], "limit": None}, "min_count": 1}},
                "steps": [
                    {"id": "s1", "type": "send_command", "target_role": "pool", "execution_mode": "sequential", "command": ".a"},
                    {"id": "s2", "type": "send_command", "target_role": "pool", "execution_mode": "sequential", "command": ".b"},
                ],
            },
        )
        async with raw_factory() as db:
            pb_u = await db.get(Playbook, unbounded_pb_id)
            out_u = PlaybookService.build_playbook_out(pb_u)
            assert out_u.capacity_check is not None
            assert out_u.capacity_check.is_sufficient is False
            assert out_u.capacity_check.count_unknown_roles == ["pool"]

        with pytest.raises(PlaybookCapacityBlockedError) as exc_u:
            await PlaybookExecutor().trigger_run(unbounded_pb_id, 1, raw_factory, enforce_rate_limit_check=True)
        assert exc_u.value.capacity_check.estimated_peak_group_messages == 10  # DB 实查 5 人 × 2 步 = 10 > 5

        # ---- 3c: 5人3日出海猎妖（含开船号同步发处理命令，互斥去重峰值 39、船长单账号峰值 11）在 GROUP=25, GLOBAL=30, ACCOUNT=10 下静态如实阻断 ----
        lieyao_def = _get_template_playbook("activity_chuhai_lieyao")
        for s in lieyao_def["steps"]:
            if s.get("delay_between_members"):
                s["delay_between_members"] = [0.0, 0.0]
            if s.get("type") == "loop":
                for sub in s["steps"]:
                    if sub.get("delay_between_members"):
                        sub["delay_between_members"] = [0.0, 0.0]
        lieyao_pb_id = await _create_pb_from_dict(raw_factory, lieyao_def)
        cap_25 = PlaybookService.estimate_rate_capacity(
            lieyao_def["roles"], lieyao_def["steps"], vars_map=lieyao_def["vars"],
            group_rate_limit=25, global_rate_limit=30, account_rate_limit=10, rate_window_seconds=60,
        )
        assert cap_25.estimated_peak_group_messages == 39
        assert cap_25.estimated_peak_account_messages == 11
        assert cap_25.is_sufficient is False

        # ---- 4a: 真实滑窗 5/60s：4人秘匣先拦截 -> ignore_rate_limit_check=True 放行但不绕真实限流 -> 5/5 撞限 -> require_all_targets 判 FAILED ----
        mixia_def = _get_template_playbook("activity_guxiu_mixia")
        for s in mixia_def["steps"]:
            if s.get("delay_between_members"):
                s["delay_between_members"] = [0.0, 0.0]
            if s.get("pre_send_delay_seconds") is not None:
                s["pre_send_delay_seconds"] = 0.0
        mixia_pb_id = await _create_pb_from_dict(raw_factory, mixia_def)

        clock_4a = _FakeClock()
        redis_4a = _SlidingWindowRedisStub(clock_4a)
        monkeypatch.setattr(rl_module, "redis", redis_4a)
        monkeypatch.setattr(cfg, "GROUP_RATE_LIMIT", 5)
        monkeypatch.setattr(cfg, "GLOBAL_RATE_LIMIT", 30)
        monkeypatch.setattr(cfg, "ACCOUNT_RATE_LIMIT", 10)

        exec_4a = PlaybookExecutor()
        monkeypatch.setattr(exec_4a, "_now_mono", clock_4a.mono)
        monkeypatch.setattr(exec_4a, "_now_wall", clock_4a.wall)
        monkeypatch.setattr(exec_4a, "_sample_rate_limit_backoff", lambda: 0.01)

        with pytest.raises(PlaybookCapacityBlockedError):
            await exec_4a.trigger_run(mixia_pb_id, 1, raw_factory, enforce_rate_limit_check=True)

        sent_4a: list[tuple[int, str]] = []
        pre_sent_4a: list[tuple[int, str]] = []
        observed_sessions_4a: list[int] = []

        async def send_pre_common(account, group, content, **kwargs):
            observed_sessions_4a.append(tracker.active_sessions)
            pre_sent_4a.append((account.id, content))
            return me_module.SendResult(success=True, message_id=5)

        async def send_mixia_common(account, group, content, **kwargs):
            observed_sessions_4a.append(tracker.active_sessions)
            sent_4a.append((account.id, content))
            if content.startswith(".古修秘匣"):
                return InteractiveResult(True, "success", sent_message_id=10, bot_reply_text="发起(1/4)", bot_reply_msg_id=11)
            if content == ".共探秘匣":
                cnt = sum(1 for _, c in sent_4a if c == ".共探秘匣")
                if cnt == 3:
                    return InteractiveResult(True, "success", sent_message_id=16, bot_reply_text="入局(4/4)禁制轰开", bot_reply_msg_id=17, extracted_vars={"join_count": "4", "box_opened": "禁制轰开"})
                return InteractiveResult(True, "success", sent_message_id=10 + cnt * 2, bot_reply_text=f"入局({cnt+1}/4)", bot_reply_msg_id=11 + cnt * 2, extracted_vars={"join_count": str(cnt+1)})
            return InteractiveResult(True, "success", sent_message_id=20 + account.id, bot_reply_text="分宝成功", bot_reply_msg_id=30 + account.id)

        monkeypatch.setattr(pe_module.message_engine, "send", send_pre_common)
        monkeypatch.setattr(pe_module.message_engine, "send_and_wait_reply", send_mixia_common)
        monkeypatch.setattr(pe_module.message_engine, "wait_for_bot_message", lambda *a, **kw: asyncio.sleep(0, result=InteractiveResult(True, "success", bot_reply_text="和平分宝", bot_reply_msg_id=99)))

        run_4a = await exec_4a.trigger_run(
            mixia_pb_id, 1, tracker,
            enforce_rate_limit_check=True,
            ignore_rate_limit_check=True,
            wait_completion=True,
        )
        assert run_4a is not None and run_4a.status == PlaybookRunStatus.FAILED
        assert pre_sent_4a == [(1, "1")]
        assert len(pre_sent_4a) + len(sent_4a) == 5  # 1 前置唤醒 + 1 open + 3 join 用满 5/5，.分宝撞真实限流
        assert [a for a, c in sent_4a if c == ".分宝"] == []
        assert observed_sessions_4a and all(s == 0 for s in observed_sessions_4a)  # 短事务校验
        await _assert_all_locks_released(raw_factory)

        # ---- 4b-①: 4人秘匣在 GROUP=25, GLOBAL=30 下不传强制标记直通 + 真实滑窗跑通 ----
        clock_m25 = _FakeClock()
        monkeypatch.setattr(rl_module, "redis", _SlidingWindowRedisStub(clock_m25))
        monkeypatch.setattr(cfg, "GROUP_RATE_LIMIT", 25)
        monkeypatch.setattr(cfg, "GLOBAL_RATE_LIMIT", 30)
        sent_4a.clear()
        pre_sent_4a.clear()
        exec_m25 = PlaybookExecutor()
        monkeypatch.setattr(exec_m25, "_now_mono", clock_m25.mono)
        monkeypatch.setattr(exec_m25, "_now_wall", clock_m25.wall)
        run_m25 = await exec_m25.trigger_run(mixia_pb_id, 1, tracker, enforce_rate_limit_check=True, wait_completion=True)
        assert run_m25 is not None and run_m25.status == PlaybookRunStatus.COMPLETED
        assert pre_sent_4a == [(1, "1")]
        assert len(sent_4a) == 8  # 加上前置 1 共实发 9 条
        await _assert_all_locks_released(raw_factory)

        # 通用猎妖执行辅助（走真实滑窗 + 可控时钟）
        async def _run_lieyao_with_real_window(
            *,
            grp_lim: int,
            glb_lim: int,
            ignore_check: bool,
            inter_day_gap: float,
            backoff_advance: float,
        ):
            clock = _FakeClock()
            monkeypatch.setattr(rl_module, "redis", _SlidingWindowRedisStub(clock))
            monkeypatch.setattr(cfg, "GROUP_RATE_LIMIT", grp_lim)
            monkeypatch.setattr(cfg, "GLOBAL_RATE_LIMIT", glb_lim)
            monkeypatch.setattr(cfg, "ACCOUNT_RATE_LIMIT", 15)
            ex = PlaybookExecutor()
            monkeypatch.setattr(ex, "_now_mono", clock.mono)
            monkeypatch.setattr(ex, "_now_wall", clock.wall)
            monkeypatch.setattr(ex, "_sample_rate_limit_backoff", lambda: 0.001)

            orig_sleep = ex._interruptible_sleep
            async def fast_advance_sleep(secs, *events):
                # 仅在限流重试（0.001s 标记）时推进虚拟时钟 backoff_advance 秒（如 2.0s），绝不加速心跳协程
                if abs(secs - 0.001) < 1e-6:
                    clock.advance(backoff_advance)
                    return await orig_sleep(0.0, *events)
                return await orig_sleep(secs, *events)
            monkeypatch.setattr(ex, "_interruptible_sleep", fast_advance_sleep)

            sent_log: list[tuple[float, int, str]] = []
            day_wait_count = {"n": 0}
            seq = {"id": 5000}

            async def _send(account, group, content, **kwargs):
                seq["id"] += 2
                clock.advance(0.25)  # 批内每条发信推进 0.25s（16条=4s，10条=2.5s，批内远小于30s/45s）
                sent_log.append((clock.t, account.id, content))
                if content == ".探路" and account.id == 1:
                    return InteractiveResult(True, "success", sent_message_id=seq["id"], bot_reply_text="妖兽群", bot_reply_msg_id=seq["id"] + 1, extracted_vars={"scout_result": "妖兽群"})
                return InteractiveResult(True, "success", sent_message_id=seq["id"], bot_reply_text="ok", bot_reply_msg_id=seq["id"] + 1)

            async def _wait(account, group, **kwargs):
                seq["id"] += 1
                mc = kwargs.get("match_contains") or ""
                kws = kwargs.get("keywords") or []
                # wait_omen 现携带 match_contains="第{{ctx.day}}日"，需先于跨日推进判断返回
                if "征兆" in kws:
                    return InteractiveResult(True, "success", bot_reply_text=f"{mc}海面征兆：暗流", bot_reply_msg_id=seq["id"], bot_reply_date=clock.wall(), extracted_vars={"omen_text": f"{mc}海面征兆：暗流"})
                if "第2日" in mc or "第3日" in mc:
                    day_wait_count["n"] += 1
                    clock.advance(inter_day_gap)
                if "返航" in "".join(kws):
                    return InteractiveResult(True, "success", bot_reply_text="【深海航线·返航】", bot_reply_msg_id=seq["id"], bot_reply_date=clock.wall())
                return InteractiveResult(True, "success", bot_reply_text=f"{mc}航向", bot_reply_msg_id=seq["id"], bot_reply_date=clock.wall())

            monkeypatch.setattr(pe_module.message_engine, "send_and_wait_reply", _send)
            monkeypatch.setattr(pe_module.message_engine, "wait_for_bot_message", _wait)

            run = await ex.trigger_run(
                lieyao_pb_id, 1, raw_factory,
                enforce_rate_limit_check=True,
                ignore_rate_limit_check=ignore_check,
                wait_completion=True,
            )
            await _assert_all_locks_released(raw_factory)
            return run, sent_log

        # ---- 4b-②: 5人3日无间隔猎妖在 GROUP=40, GLOBAL=40, ACCOUNT=15 下不传强制标记直通并跑通（共 39 条）----
        run_40, sent_40 = await _run_lieyao_with_real_window(
            grp_lim=40, glb_lim=40, ignore_check=False, inter_day_gap=0.0, backoff_advance=2.0
        )
        assert run_40 is not None and run_40.status == PlaybookRunStatus.COMPLETED
        assert len(sent_40) == 39

        # ---- 4b-③: 25/60s 40s 反例（CR-03）：先预检阻断 -> 强制放行但不绕真实限流 -> 17+11=28 > 25 第26条撞限 FAILED ----
        monkeypatch.setattr(cfg, "GROUP_RATE_LIMIT", 25)
        monkeypatch.setattr(cfg, "GLOBAL_RATE_LIMIT", 30)
        with pytest.raises(PlaybookCapacityBlockedError):
            await PlaybookExecutor().trigger_run(lieyao_pb_id, 1, raw_factory, enforce_rate_limit_check=True)

        run_40s_counter, sent_40s = await _run_lieyao_with_real_window(
            grp_lim=25, glb_lim=30, ignore_check=True, inter_day_gap=40.0, backoff_advance=2.0
        )
        assert run_40s_counter is not None and run_40s_counter.status == PlaybookRunStatus.FAILED
        assert len(sent_40s) == 25  # 前 17 + 次日前 8 = 25 成功，第 26 条撞限且 2 次 2s 退避后仍在 <60s 内失败收口！

        # ---- 4b-④: 25/60s 模拟 Bot 延迟 >=60s 正例（非配置下界）：先预检阻断 -> 强制放行走真实滑窗 -> 峰值17<=25 COMPLETED ----
        run_60s_sim, sent_60s = await _run_lieyao_with_real_window(
            grp_lim=25, glb_lim=30, ignore_check=True, inter_day_gap=60.5, backoff_advance=2.0
        )
        assert run_60s_sim is not None and run_60s_sim.status == PlaybookRunStatus.COMPLETED
        assert len(sent_60s) == 39

        # ---- 4b-⑤: 25/60s 配置级静态下界正例（独立通用剧本轮尾 wait(fixed, 60)，不传 ignore_rate_limit_check 直通！）----
        spaced_generic_pb = {
            "code": "generic_5p_3r_fixed60",
            "name": "通用5人3轮带60秒轮尾冷却",
            "roles": {
                "leader": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1},
                "members": {"selector": {"mode": "explicit", "account_ids": [2, 3, 4, 5]}, "min_count": 4},
            },
            "steps": [
                {"id": "init1", "type": "send_command", "target_role": "leader", "execution_mode": "single", "command": ".开局"},
                {"id": "init2", "type": "send_command", "target_role": "members", "execution_mode": "sequential", "command": ".入队"},
                {"id": "init3", "type": "send_command", "target_role": "leader", "execution_mode": "single", "command": ".出发"},
                {
                    "id": "rounds",
                    "type": "loop",
                    "max_iterations": 3,
                    "steps": [
                        {"id": "all_act1", "type": "send_command", "target_scope": "all_roles", "execution_mode": "sequential", "command": ".阶段一"},
                        {"id": "all_act2", "type": "send_command", "target_scope": "all_roles", "execution_mode": "sequential", "command": ".阶段二"},
                        {"id": "cooldown", "type": "wait", "mode": "fixed", "duration_seconds": 60},
                    ],
                },
            ],
        }
        spaced_pb_id = await _create_pb_from_dict(raw_factory, spaced_generic_pb)
        cap_spaced = PlaybookService.estimate_rate_capacity(
            spaced_generic_pb["roles"], spaced_generic_pb["steps"],
            group_rate_limit=25, global_rate_limit=30, account_rate_limit=10, rate_window_seconds=60,
        )
        assert cap_spaced.estimated_peak_group_messages == 16
        assert cap_spaced.is_sufficient is True

        clock_sp = _FakeClock()
        monkeypatch.setattr(rl_module, "redis", _SlidingWindowRedisStub(clock_sp))
        monkeypatch.setattr(cfg, "GROUP_RATE_LIMIT", 25)
        monkeypatch.setattr(cfg, "GLOBAL_RATE_LIMIT", 30)
        ex_sp = PlaybookExecutor()
        monkeypatch.setattr(ex_sp, "_now_mono", clock_sp.mono)
        monkeypatch.setattr(ex_sp, "_now_wall", clock_sp.wall)

        orig_sp_sleep = ex_sp._interruptible_sleep
        async def fast_fixed_sleep(secs, *events):
            # 仅加速 60s 固定冷却 wait，不加速心跳协程
            if abs(secs - 60.0) < 1e-6:
                clock_sp.advance(secs)
                return await orig_sp_sleep(0.0, *events)
            return await orig_sp_sleep(secs, *events)

        monkeypatch.setattr(ex_sp, "_interruptible_sleep", fast_fixed_sleep)
        sent_sp: list[int] = []
        monkeypatch.setattr(pe_module.message_engine, "send", lambda acc, grp, content, **kw: asyncio.sleep(0, result=(sent_sp.append(acc.id) or SendResult(True, message_id=7000 + len(sent_sp)))))

        # 不传 ignore_rate_limit_check，静态预检直通 + 真实滑窗跑通！
        run_sp = await ex_sp.trigger_run(spaced_pb_id, 1, raw_factory, enforce_rate_limit_check=True, wait_completion=True)
        assert run_sp is not None and run_sp.status == PlaybookRunStatus.COMPLETED
        assert len(sent_sp) == 36
        await _assert_all_locks_released(raw_factory)
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()


# =============================================================================
# AC06：后台零代码空白新建第三活动「协同签到」（无模板/无改代码/快照与互斥分离/早停/权限与校验隔离）
# =============================================================================
@pytest.mark.asyncio
async def test_ac06_zero_code_third_activity_checkin_snapshot_early_exit_and_isolation(monkeypatch):
    engine, raw_factory = await _make_db()
    cfg = get_settings()
    monkeypatch.setattr(cfg, "GROUP_RATE_LIMIT", 25)
    monkeypatch.setattr(cfg, "GLOBAL_RATE_LIMIT", 30)
    monkeypatch.setattr(cfg, "ACCOUNT_RATE_LIMIT", 10)
    monkeypatch.setattr("app.services.playbook_service.add_playbook_job", lambda pb: asyncio.sleep(0, result=True))
    monkeypatch.setattr("app.services.playbook_service.remove_playbook_job", lambda pid: asyncio.sleep(0, result=True))
    monkeypatch.setattr(
        scheduler_module,
        "reconcile_task_jobs",
        lambda ids, db_factory=None: asyncio.sleep(
            0, result=SimpleNamespace(ok=True, failed_task_ids=[], errors={})
        ),
    )
    monkeypatch.setattr("app.api.playbooks.async_session_factory", raw_factory)
    monkeypatch.setattr(pe_module.task_executor, "account_send_lock", _ok_send_lock)
    monkeypatch.setattr(pe_module.rate_limiter, "check_all", lambda _a, _g: asyncio.sleep(0, result={"allowed": True, "reason": ""}))

    async with raw_factory() as db:
        db.add_all(
            [
                AdminUser(id=1, username="adminA", password_hash="x", is_active=True),
                AdminUser(id=2, username="adminB", password_hash="x", is_active=True),
            ]
        )
        db.add(Group(id=1, owner_user_id=1, chat_id=-1001, name="签到群", is_active=True))
        db.add_all(
            [
                Account(id=1, owner_user_id=1, name="队长", is_active=True, status=AccountStatus.ACTIVE),
                Account(id=2, owner_user_id=1, name="队员1", is_active=True, status=AccountStatus.ACTIVE),
                Account(id=3, owner_user_id=1, name="队员2", is_active=True, status=AccountStatus.ACTIVE),
            ]
        )
        await db.commit()

    user_holder = {"user": AdminUser(id=1, username="adminA", password_hash="x", is_active=True)}

    async def override_get_db():
        async with raw_factory() as db:
            try:
                yield db
                await db.commit()
            except Exception:
                await db.rollback()
                raise

    app.dependency_overrides[get_db] = override_get_db
    app.dependency_overrides[get_current_admin_user] = lambda: user_holder["user"]

    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            # 1. 不导模板、不改代码，空白新建“协同签到”
            checkin_payload = {
                "code": "custom_team_checkin",
                "name": "协同签到",
                "description": "后台空白新建的第三通用活动",
                "group_id": 1,
                "bot_identifier": "@checkin_bot",
                "trigger_type": "manual",
                "exclusive_lock": True,
                "max_lock_ttl_seconds": 300,
                "vars": {"red_cmd": "收到甲", "blue_cmd": "收到乙"},
                "roles": {
                    "leader": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1},
                    "members": {"selector": {"mode": "explicit", "account_ids": [2, 3]}, "min_count": 2},
                },
                "steps": [
                    {
                        "id": "checkin_rounds",
                        "type": "loop",
                        "max_iterations": 2,
                        "index_var": "round",
                        "start_index": 1,
                        "reset_vars": ["color", "reply_cmd"],
                        "break_when": {"var": "ctx.ended_early_reason", "op": "exists"},
                        "steps": [
                            {
                                "id": "wait_color",
                                "type": "wait",
                                "mode": "bot_keyword_or_timeout",
                                "observer_role": "leader",
                                "duration_seconds": 30,
                                "poll_interval_seconds": 0.1,
                                "cursor_mode": "continue",
                                "ignore_replies_to_others": True,
                                "keywords": ["颜色"],
                                "extract_vars": {"color": "颜色[：:]\\s*(红|蓝)"},
                                "required_vars": ["color"],
                                "early_exit_keywords": ["活动结束"],
                                "early_exit_var": "ended_early_reason",
                                "on_timeout": "fail",
                            },
                            {
                                "id": "map_action",
                                "type": "map_var",
                                "when": {"var": "ctx.ended_early_reason", "op": "not_exists"},
                                "source_var": "ctx.color",
                                "target_var": "reply_cmd",
                                "rules": [
                                    {"match_type": "equals", "patterns": ["红"], "value": "{{vars.red_cmd}}"},
                                    {"match_type": "equals", "patterns": ["蓝"], "value": "{{vars.blue_cmd}}"},
                                ],
                                "default_value": "收到默认",
                                "on_unmatched": "use_default",
                            },
                            {
                                "id": "members_reply",
                                "type": "send_command",
                                "when": {"var": "ctx.ended_early_reason", "op": "not_exists"},
                                "target_role": "members",
                                "execution_mode": "sequential",
                                "command": "{{ctx.reply_cmd}}",
                                "require_all_targets": True,
                            },
                        ],
                    }
                ],
                "on_failure_steps": [],
            }
            r_create = await client.post("/api/playbooks", json=checkin_payload)
            assert r_create.status_code == 200 and r_create.json()["success"] is True
            pb_id = r_create.json()["data"]["id"]

            # 刷新重读无损校验
            r_get = await client.get(f"/api/playbooks/{pb_id}")
            got = r_get.json()["data"]
            assert got["steps"][0]["id"] == "checkin_rounds"
            assert got["steps"][0]["steps"][0]["cursor_mode"] == "continue"
            assert got["steps"][0]["steps"][0]["ignore_replies_to_others"] is True
            assert got["steps"][0]["steps"][2]["require_all_targets"] is True

            # 2 & 3. 运行中修改配置与快照隔离（与并发互斥分开测）
            executor = PlaybookExecutor()
            round2_entered = asyncio.Event()
            round2_release = asyncio.Event()
            sent_run1: list[tuple[int, str]] = []
            wait_idx_r1 = {"n": 0}

            async def wait_r1(account, group, **kwargs):
                wait_idx_r1["n"] += 1
                if wait_idx_r1["n"] == 1:
                    return InteractiveResult(True, "success", bot_reply_text="第1轮 颜色：红", bot_reply_msg_id=801, extracted_vars={"color": "红"})
                round2_entered.set()
                await round2_release.wait()
                return InteractiveResult(True, "success", bot_reply_text="第2轮 颜色：蓝", bot_reply_msg_id=802, extracted_vars={"color": "蓝"})

            async def send_r1(account, group, content, **kwargs):
                sent_run1.append((account.id, content))
                return SendResult(True, message_id=810 + len(sent_run1))

            monkeypatch.setattr(pe_module.message_engine, "wait_for_bot_message", wait_r1)
            monkeypatch.setattr(pe_module.message_engine, "send", send_r1)

            run1_start = await executor.trigger_run(pb_id, 1, raw_factory, enforce_rate_limit_check=True, wait_completion=False)
            await asyncio.wait_for(round2_entered.wait(), timeout=3.0)

            # 同剧本运行中再次触发 -> R02 防重入直接拦截
            with pytest.raises(pe_module.PlaybookAlreadyRunningError):
                await executor.trigger_run(pb_id, 1, raw_factory, enforce_rate_limit_check=True, wait_completion=True)

            # 独立验证跨剧本同账号并发互斥：Run #1 持锁运行中，另一共享账号剧本并发启动被互斥锁拒绝
            async with raw_factory() as db:
                pb_orig = await db.get(Playbook, pb_id)
                pb_conflict = Playbook(
                    owner_user_id=pb_orig.owner_user_id,
                    code=f"{pb_orig.code}_peer",
                    name=f"{pb_orig.name}（互斥测试）",
                    group_id=pb_orig.group_id,
                    bot_identifier=pb_orig.bot_identifier,
                    trigger_type="manual",
                    exclusive_lock=True,
                    max_lock_ttl_seconds=pb_orig.max_lock_ttl_seconds,
                    vars_json=pb_orig.vars_json,
                    roles_json=pb_orig.roles_json,
                    steps_json=pb_orig.steps_json,
                    on_failure_steps_json=pb_orig.on_failure_steps_json,
                )
                db.add(pb_conflict)
                await db.commit()
                pb_conflict_id = pb_conflict.id

            run_conflict = await executor.trigger_run(pb_conflict_id, 1, raw_factory, enforce_rate_limit_check=True, wait_completion=True)
            assert run_conflict is not None and run_conflict.status == PlaybookRunStatus.FAILED
            assert "互斥锁" in (run_conflict.error_message or "") or "占用" in (run_conflict.error_message or "") or "锁" in (run_conflict.error_message or "")

            # Run #1 暂停等待第2轮期间，管理员在后台把蓝映射改为 "收到丙"
            r_upd_blue = await client.put(f"/api/playbooks/{pb_id}", json={"vars": {"red_cmd": "收到甲", "blue_cmd": "收到丙"}})
            assert r_upd_blue.status_code == 200 and r_upd_blue.json()["success"] is True

            # 放行 Run #1 第 2 轮 -> 必须仍按旧快照发 "收到乙" 并释放锁
            round2_release.set()
            bg1 = executor._running_tasks.get(run1_start.id)
            if bg1:
                await bg1
            async with raw_factory() as db:
                r1_final = await db.get(PlaybookRun, run1_start.id)
                assert r1_final.status == PlaybookRunStatus.COMPLETED
                r1_steps = list((await db.execute(select(PlaybookRunStep).where(PlaybookRunStep.run_id == run1_start.id))).scalars().all())
                assert any(s.step_id == "checkin_rounds[1]/members_reply" for s in r1_steps)
                assert any(s.step_id == "checkin_rounds[2]/members_reply" for s in r1_steps)
            assert sent_run1 == [(2, "收到甲"), (3, "收到甲"), (2, "收到乙"), (3, "收到乙")]
            await _assert_all_locks_released(raw_factory)

            # Run #2 用同账号启动 -> 必须按新配置发 "收到丙"
            sent_run2: list[tuple[int, str]] = []
            wait_idx_r2 = {"n": 0}
            async def wait_r2(account, group, **kwargs):
                wait_idx_r2["n"] += 1
                if wait_idx_r2["n"] == 1:
                    return InteractiveResult(True, "success", bot_reply_text="颜色：红", bot_reply_msg_id=851, extracted_vars={"color": "红"})
                return InteractiveResult(True, "success", bot_reply_text="颜色：蓝", bot_reply_msg_id=852, extracted_vars={"color": "蓝"})
            monkeypatch.setattr(pe_module.message_engine, "wait_for_bot_message", wait_r2)
            monkeypatch.setattr(pe_module.message_engine, "send", lambda acc, grp, content, **kw: asyncio.sleep(0, result=(sent_run2.append((acc.id, content)) or SendResult(True, message_id=860))))
            run2 = await executor.trigger_run(pb_id, 1, raw_factory, enforce_rate_limit_check=True, wait_completion=True)
            assert run2 is not None and run2.status == PlaybookRunStatus.COMPLETED
            assert sent_run2 == [(2, "收到甲"), (3, "收到甲"), (2, "收到丙"), (3, "收到丙")]
            await _assert_all_locks_released(raw_factory)

            # 4. 第 1 轮注入无轮次字样的 "活动结束" -> early_exit、map/send SKIPPED、__break__ 跳出不跑第2轮、COMPLETED
            sent_early: list[tuple[int, str]] = []
            wait_early_calls = {"n": 0}
            async def wait_early(account, group, **kwargs):
                wait_early_calls["n"] += 1
                return InteractiveResult(True, "early_exit", bot_reply_text="活动结束，感谢参与", bot_reply_msg_id=890, matched_keywords=["活动结束"])
            monkeypatch.setattr(pe_module.message_engine, "wait_for_bot_message", wait_early)
            monkeypatch.setattr(pe_module.message_engine, "send", lambda acc, grp, content, **kw: asyncio.sleep(0, result=(sent_early.append((acc.id, content)) or SendResult(True, 891))))

            run_early = await executor.trigger_run(pb_id, 1, raw_factory, enforce_rate_limit_check=True, wait_completion=True)
            assert run_early is not None and run_early.status == PlaybookRunStatus.COMPLETED
            assert wait_early_calls["n"] == 1
            assert sent_early == []
            async with raw_factory() as db:
                st_early = list((await db.execute(select(PlaybookRunStep).where(PlaybookRunStep.run_id == run_early.id).order_by(PlaybookRunStep.id.asc()))).scalars().all())
                status_by_id = {s.step_id: s.status for s in st_early}
                assert status_by_id["checkin_rounds[1]/wait_color"] == PlaybookStepStatus.SUCCESS
                assert status_by_id["checkin_rounds[1]/map_action"] == PlaybookStepStatus.SKIPPED
                assert status_by_id["checkin_rounds[1]/members_reply"] == PlaybookStepStatus.SKIPPED
                assert status_by_id["checkin_rounds[1]/__break__"] == PlaybookStepStatus.SKIPPED
                assert not any(sid.startswith("checkin_rounds[2]/") for sid in status_by_id)
            await _assert_all_locks_released(raw_factory)

            # 5. 跨管理员隔离与非法配置原库零污染
            async with raw_factory() as db:
                pb_before = await db.get(Playbook, pb_id)
                orig_steps_snapshot = pb_before.steps_json
                orig_vars_snapshot = pb_before.vars_json

            user_holder["user"] = AdminUser(id=2, username="adminB", password_hash="x", is_active=True)
            r_cross = await client.put(f"/api/playbooks/{pb_id}", json={"name": "越权修改"})
            assert r_cross.json()["success"] is False
            assert r_cross.json()["message"] == "Playbook not found"

            user_holder["user"] = AdminUser(id=1, username="adminA", password_hash="x", is_active=True)
            for bad_body, expect_path in [
                (
                    {"steps": [{"id": "checkin_rounds", "type": "loop", "max_iterations": 2, "steps": [{"id": "wait_color", "type": "wait", "mode": "bot_keyword_or_timeout", "observer_role": "leader", "extract_vars": {"color": "(a+)+"}}]}]},
                    "checkin_rounds/wait_color",
                ),
                (
                    {"steps": [{"id": "checkin_rounds", "type": "loop", "max_iterations": 2, "steps": [{"id": "members_reply", "type": "send_command", "target_role": "missing_role", "command": ".hi"}]}]},
                    "checkin_rounds/members_reply",
                ),
                (
                    {"steps": [{"id": "checkin_rounds", "type": "loop", "max_iterations": 2, "steps": [{"id": "map_action", "type": "map_var", "source_var": "ctx.color", "target_var": "reply_cmd", "rules": [{"match_type": "equals", "patterns": ["红"], "value": "{{ ctx.color }}"}], "default_value": "默认"}]}]},
                    "checkin_rounds/map_action",
                ),
            ]:
                r_err = await client.put(f"/api/playbooks/{pb_id}", json=bad_body)
                assert r_err.json()["success"] is False
                assert expect_path in r_err.json()["message"]

            async with raw_factory() as db:
                pb_after = await db.get(Playbook, pb_id)
                assert pb_after.steps_json == orig_steps_snapshot
                assert pb_after.vars_json == orig_vars_snapshot
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()


# =============================================================================
# CR-CODE-01：真实模板 + 真实 MessageEngine（仅模拟 Telegram 客户端，无双桩）
# =============================================================================
class _FakeTelegramGroupBus:
    """仅模拟 Telegram 群消息总线与 Telethon 客户端，直连真实 PlaybookExecutor + MessageEngine。"""

    def __init__(
        self,
        *,
        bot_user_id: int = 99999,
        bot_username: str = "xiuxian_bot",
        clock: _FakeClock | None = None,
    ):
        self.bot_user_id = bot_user_id
        self.bot_username = bot_username
        self.clock = clock
        self.next_id = 100
        self.messages: list[dict[str, Any]] = []
        self.sent_log: list[tuple[int, int, str]] = []  # (account_id, msg_id, text)
        self.on_send = None  # optional callback(bus, account_id, msg_id, text)
        self.on_get_messages = None  # optional callback(bus, viewer_account_id, min_id)
        self.user_profiles: dict[int, tuple[int, str, str]] = {}  # account_id -> (tg_uid, username, first_name)

    def _now_dt(self) -> datetime:
        return self.clock.wall() if self.clock is not None else datetime.now(timezone.utc)

    def register_account(self, account_id: int, tg_uid: int, username: str, first_name: str = "") -> None:
        self.user_profiles[account_id] = (tg_uid, username, first_name)

    def post_bot_message(
        self,
        text: str,
        *,
        reply_to_msg_id: int | None = None,
        entities: list[Any] | None = None,
        msg_date: datetime | None = None,
    ) -> int:
        self.next_id += 1
        mid = self.next_id
        self.messages.append(
            {
                "id": mid,
                "sender_id": self.bot_user_id,
                "sender_username": self.bot_username,
                "text": text,
                "reply_to_msg_id": reply_to_msg_id,
                "entities": list(entities or []),
                "date": msg_date or self._now_dt(),
            }
        )
        return mid

    def post_user_message(self, account_id: int, text: str) -> int:
        self.next_id += 1
        mid = self.next_id
        tg_uid, username, _ = self.user_profiles.get(
            account_id, (10000 + account_id, f"acc{account_id}", f"Acc{account_id}")
        )
        self.messages.append(
            {
                "id": mid,
                "sender_id": tg_uid,
                "sender_username": username,
                "text": text,
                "reply_to_msg_id": None,
                "entities": [],
                "date": self._now_dt(),
            }
        )
        self.sent_log.append((account_id, mid, text))
        if self.on_send is not None:
            self.on_send(self, account_id, mid, text)
        return mid

    def make_client(self, account_id: int):
        bus = self
        tg_uid, username, first_name = bus.user_profiles.get(
            account_id, (10000 + account_id, f"acc{account_id}", f"Acc{account_id}")
        )

        class _Client:
            def __init__(self):
                self.connected = True

            def is_connected(self):
                return self.connected

            async def disconnect(self):
                self.connected = False

            async def get_me(self):
                return SimpleNamespace(id=tg_uid, username=username, first_name=first_name)

            async def get_entity(self, target):
                t = str(target or "").lstrip("@").lower()
                if t == bus.bot_username.lower():
                    return SimpleNamespace(id=bus.bot_user_id, username=bus.bot_username)
                return SimpleNamespace(id=-1001)

            async def send_message(self, entity, content):
                mid = bus.post_user_message(account_id, content)
                return SimpleNamespace(id=mid)

            async def get_messages(self, entity, limit=25, min_id=0, reverse=False):
                if bus.on_get_messages is not None:
                    bus.on_get_messages(bus, account_id, min_id)
                rows = [m for m in bus.messages if m["id"] > (min_id or 0)]
                if reverse:
                    rows = sorted(rows, key=lambda r: r["id"])[:limit]
                else:
                    rows = sorted(rows, key=lambda r: r["id"], reverse=True)[:limit]
                out = []
                for m in rows:
                    reply_to = (
                        SimpleNamespace(reply_to_msg_id=m["reply_to_msg_id"], reply_to_top_id=None)
                        if m["reply_to_msg_id"] is not None
                        else None
                    )
                    out.append(
                        SimpleNamespace(
                            id=m["id"],
                            out=(m["sender_id"] == tg_uid),
                            sender_id=m["sender_id"],
                            sender_username=m["sender_username"],
                            raw_text=m["text"],
                            date=m["date"],
                            reply_to=reply_to,
                            entities=m["entities"],
                        )
                    )
                return out

        return _Client()


@pytest.mark.asyncio
async def test_cr_code_01_real_templates_through_real_message_engine(monkeypatch):
    """CR-CODE-01：真实两模板 + 真实两层消息逻辑（仅模拟 Telegram），验紧邻/合并公告、末次分宝广播、起锚合并首日与船长探路防串船。"""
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

    async with raw_factory() as db:
        db.add(AdminUser(id=1, username="admin1", password_hash="x", is_active=True))
        db.add(Group(id=1, owner_user_id=1, chat_id=-1001, name="修仙主群", is_active=True))
        db.add_all(
            [
                Account(id=1, owner_user_id=1, name="大号", session_data="sess_1", is_active=True, status=AccountStatus.ACTIVE, tags_json='["大号"]'),
                Account(id=2, owner_user_id=1, name="小号1", session_data="sess_2", is_active=True, status=AccountStatus.ACTIVE, tags_json='["秘匣小号","猎妖小号"]'),
                Account(id=3, owner_user_id=1, name="小号2", session_data="sess_3", is_active=True, status=AccountStatus.ACTIVE, tags_json='["秘匣小号","猎妖小号"]'),
                Account(id=4, owner_user_id=1, name="小号3", session_data="sess_4", is_active=True, status=AccountStatus.ACTIVE, tags_json='["猎妖小号"]'),
                Account(id=5, owner_user_id=1, name="小号4", session_data="sess_5", is_active=True, status=AccountStatus.ACTIVE, tags_json='["猎妖小号"]'),
            ]
        )
        await db.commit()

    def _speed_up_template(tpl: dict[str, Any]) -> dict[str, Any]:
        for s in tpl["steps"]:
            if s.get("delay_between_members"):
                s["delay_between_members"] = [0.0, 0.0]
            if s.get("wait_reply"):
                s["wait_reply"]["poll_interval_seconds"] = 0.05
            if s.get("type") == "wait":
                s["poll_interval_seconds"] = 0.05
                s["duration_seconds"] = min(float(s.get("duration_seconds") or 5), 5.0)
            if s.get("type") == "loop":
                for sub in s["steps"]:
                    if sub.get("delay_between_members"):
                        sub["delay_between_members"] = [0.0, 0.0]
                    if sub.get("wait_reply"):
                        sub["wait_reply"]["poll_interval_seconds"] = 0.05
                    if sub.get("type") == "wait":
                        sub["poll_interval_seconds"] = 0.05
                        sub["duration_seconds"] = min(float(sub.get("duration_seconds") or 5), 5.0)
        return tpl

    try:
        # ---- 1A：真实古修秘匣 3 人局：无关噪声广播被过滤 + 末次 .分宝 仅收到「和平分宝」广播公告 -> share_loot 与 wait_settle 均成功消费一次 ----
        mixia_tpl = _speed_up_template(_get_template_playbook("activity_guxiu_mixia"))
        mixia_pb_id = await _create_pb_from_dict(raw_factory, mixia_tpl, bot_identifier="@xiuxian_bot")

        bus_1a = _FakeTelegramGroupBus()
        for i in range(1, 6):
            bus_1a.register_account(i, 10000 + i, f"player{i}", f"Player{i}")

        session_to_acc = {f"sess_{i}": i for i in range(1, 6)}
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda sess: asyncio.sleep(0, result=bus_1a.make_client(session_to_acc[sess])),
        )

        join_cnt_1a = {"n": 0}
        loot_cnt_1a = {"n": 0}
        settle_msg_id_1a = {"id": None}

        def on_send_1a(bus: _FakeTelegramGroupBus, acc_id: int, mid: int, text: str):
            if text.startswith(".古修秘匣"):
                bus.post_bot_message("古修秘匣发起成功(1/4)", reply_to_msg_id=mid)
            elif text == ".共探秘匣":
                join_cnt_1a["n"] += 1
                bus.post_bot_message(f"入局成功({join_cnt_1a['n'] + 1}/4)", reply_to_msg_id=mid)
            elif text == ".破匣":
                # 拆分：先直回确认，再发紧邻禁制轰开广播
                bus.post_bot_message("施法破匣中...", reply_to_msg_id=mid)
                bus.post_bot_message("【古修秘匣】禁制轰开，请45秒内.分宝！")
            elif text == ".分宝":
                loot_cnt_1a["n"] += 1
                if loot_cnt_1a["n"] == 1:
                    # 夹杂一条无关群广播，必须被 direct_or_mention 过滤而非误判成功！
                    bus.post_bot_message("【世界广播】东海妖王刷新")
                    bus.post_bot_message("你已参与分宝", reply_to_msg_id=mid)
                elif loot_cnt_1a["n"] == 2:
                    bus.post_bot_message("@player2 你已参与分宝")
                else:
                    # 末次分宝：Bot 仅发一条和平分宝结算广播，无单独直回！
                    settle_msg_id_1a["id"] = bus.post_bot_message("【古修秘匣】全员完成，和平分宝结算完成！")

        bus_1a.on_send = on_send_1a
        run_1a = await PlaybookExecutor().trigger_run(mixia_pb_id, 1, raw_factory, enforce_rate_limit_check=True, wait_completion=True)
        assert run_1a is not None and run_1a.status == PlaybookRunStatus.COMPLETED
        assert [(a, t) for a, _, t in bus_1a.sent_log] == [
            (1, "1"),
            (1, ".古修秘匣 20000"),
            (2, ".共探秘匣"),
            (3, ".共探秘匣"),
            (1, ".破匣"),
            (1, ".分宝"),
            (2, ".分宝"),
            (3, ".分宝"),
        ]
        async with raw_factory() as db:
            steps_1a = list((await db.execute(select(PlaybookRunStep).where(PlaybookRunStep.run_id == run_1a.id))).scalars().all())
            ws_rows = [s for s in steps_1a if s.step_id == "wait_settle"]
            assert len(ws_rows) == 1 and ws_rows[0].status == PlaybookStepStatus.SUCCESS
            assert ws_rows[0].bot_reply_msg_id == settle_msg_id_1a["id"]
        await _assert_all_locks_released(raw_factory)

        # ---- 1A-2：真实古修秘匣 4 人局改额 50000：第 4 人 .共探秘匣 合并「禁制轰开」+ 末次 .分宝 合并直回「和平分宝」-> 跳过破匣/wait_box_open 且 wait_settle 消费合并直回一次 ----
        async with raw_factory() as db:
            acc4 = await db.get(Account, 4)
            acc4.tags_json = '["秘匣小号","猎妖小号"]'
            await db.commit()

        bus_1a2 = _FakeTelegramGroupBus()
        for i in range(1, 6):
            bus_1a2.register_account(i, 15000 + i, f"p4_{i}", f"P4_{i}")
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda sess: asyncio.sleep(0, result=bus_1a2.make_client(session_to_acc[sess])),
        )
        join_cnt_1a2 = {"n": 0}
        loot_cnt_1a2 = {"n": 0}
        merged_settle_id = {"id": None}

        def on_send_1a2(bus: _FakeTelegramGroupBus, acc_id: int, mid: int, text: str):
            if text.startswith(".古修秘匣"):
                bus.post_bot_message("古修秘匣发起成功(1/4)", reply_to_msg_id=mid)
            elif text == ".共探秘匣":
                join_cnt_1a2["n"] += 1
                if join_cnt_1a2["n"] == 3:
                    bus.post_bot_message("入局成功(4/4)，禁制轰开，请45秒内.分宝！", reply_to_msg_id=mid)
                else:
                    bus.post_bot_message(f"入局成功({join_cnt_1a2['n'] + 1}/4)", reply_to_msg_id=mid)
            elif text == ".分宝":
                loot_cnt_1a2["n"] += 1
                if loot_cnt_1a2["n"] < 4:
                    bus.post_bot_message("你已参与分宝", reply_to_msg_id=mid)
                else:
                    merged_settle_id["id"] = bus.post_bot_message(
                        "你已参与分宝！全员完成，和平分宝结算完成！", reply_to_msg_id=mid
                    )

        bus_1a2.on_send = on_send_1a2
        run_1a2 = await PlaybookExecutor().trigger_run(
            mixia_pb_id, 1, raw_factory, override_vars={"stake": 50000}, enforce_rate_limit_check=True, wait_completion=True
        )
        assert run_1a2 is not None and run_1a2.status == PlaybookRunStatus.COMPLETED
        assert [(a, t) for a, _, t in bus_1a2.sent_log if t == "1"] == [(1, "1")]
        assert not any(t == ".破匣" for _, _, t in bus_1a2.sent_log)
        assert [a for a, _, t in bus_1a2.sent_log if t == ".分宝"] == [1, 2, 3, 4]
        async with raw_factory() as db:
            steps_1a2 = list((await db.execute(select(PlaybookRunStep).where(PlaybookRunStep.run_id == run_1a2.id))).scalars().all())
            by_sid = {s.step_id: s for s in steps_1a2}
            assert by_sid["break_box"].status == PlaybookStepStatus.SKIPPED
            assert by_sid["wait_box_open"].status == PlaybookStepStatus.SKIPPED
            assert by_sid["wait_settle"].status == PlaybookStepStatus.SUCCESS
            assert by_sid["wait_settle"].bot_reply_msg_id == merged_settle_id["id"]
        await _assert_all_locks_released(raw_factory)

        # ---- 1B：真实出海猎妖 5 人 3 日 + vars.boat_marker="玄武号"：起锚与第1日合并同消息 + 他船 @他人 探路先到防误驱动 + 他船沉船防早停 ----
        lieyao_tpl = _speed_up_template(_get_template_playbook("activity_chuhai_lieyao"))
        lieyao_pb_id = await _create_pb_from_dict(raw_factory, lieyao_tpl, bot_identifier="@xiuxian_bot")

        bus_1b = _FakeTelegramGroupBus()
        for i in range(1, 6):
            bus_1b.register_account(i, 20000 + i, f"captain{i}" if i == 1 else f"crew{i}", f"U{i}")
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda sess: asyncio.sleep(0, result=bus_1b.make_client(session_to_acc[sess])),
        )

        day_state = {"day": 1, "sea_cnt": 0, "act_cnt": 0, "merged_sail_day1_id": None}

        def on_send_1b(bus: _FakeTelegramGroupBus, acc_id: int, mid: int, text: str):
            if text == ".出海猎妖":
                bus.post_bot_message("【玄武号】出海猎妖发起，请登船", reply_to_msg_id=mid)
            elif text == ".登船":
                bus.post_bot_message("【玄武号】登船成功", reply_to_msg_id=mid)
            elif text == ".起锚":
                # 合并消息：一条消息同时包含起锚回执与第1日启航公告！
                day_state["merged_sail_day1_id"] = bus.post_bot_message(
                    "【玄武号】起锚启航！第1日选择海域（30秒内发.航向）", reply_to_msg_id=mid
                )
            elif text.startswith(".航向 "):
                bus.post_bot_message(f"【玄武号】已选择航向", reply_to_msg_id=mid)
                day_state["sea_cnt"] += 1
                if day_state["sea_cnt"] == 5:
                    day_state["sea_cnt"] = 0
                    if day_state["day"] == 1:
                        # 夹杂他船沉船终局公告（必须忽略），随后发本船特殊征兆
                        bus.post_bot_message("【白虎号】沉船！航程结束")
                        bus.post_bot_message("【玄武号】第1日海面征兆：罗盘乱转，船底传来闷响！")
                    elif day_state["day"] == 2:
                        bus.post_bot_message("【玄武号】第2日海面征兆：远方海雾弥漫")
                    else:
                        bus.post_bot_message("【玄武号】第3日海面征兆：暗流涌动")
            elif text == ".探路" and acc_id == 1:
                if day_state["day"] == 2:
                    # 关键 CR-CODE-01 反例：他船 @other_captain 的非 Reply 探路结果先到达，必须被忽略！
                    bus.post_bot_message("@other_captain 探路发现：雾锁暗礁")
                    # 随后本船 @captain1 的非 Reply 探路结果到达 -> 必须驱动全员 .出手！
                    bus.post_bot_message("@captain1 探路发现：前方出现妖兽群！")
                else:
                    # 第3日：墨蛟翻船 -> 绝不能误判早停，队员发 .护船
                    bus.post_bot_message("探路发现：遭遇墨蛟翻船！", reply_to_msg_id=mid)
            elif text in (".护船", ".出手", ".探路"):
                # 使用真实游戏 Bot 行动回执格式，匹配模板 success_keywords
                bus.post_bot_message(f"你选择【{text.lstrip('.')}】。", reply_to_msg_id=mid)
                day_state["act_cnt"] += 1
                need = 5
                if day_state["act_cnt"] == need:
                    day_state["act_cnt"] = 0
                    day_state["day"] += 1
                    if day_state["day"] <= 3:
                        bus.post_bot_message(f"【玄武号】第{day_state['day']}日启航，请选择航向")
                    else:
                        bus.post_bot_message("【玄武号】【深海航线·返航】满载而归")

        bus_1b.on_send = on_send_1b
        run_1b = await PlaybookExecutor().trigger_run(
            lieyao_pb_id,
            1,
            raw_factory,
            override_vars={"boat_marker": "玄武号", "sea_area": "深海"},
            enforce_rate_limit_check=True,
            wait_completion=True,
        )
        assert run_1b is not None and run_1b.status == PlaybookRunStatus.COMPLETED
        # 校验第2日全员含开船号发的是 .出手（5人，开船号排第1），绝未被先到的 @other_captain 雾锁暗礁带偏成 .探路！
        assert [a for a, _, t in bus_1b.sent_log if t == ".出手"] == [1, 2, 3, 4, 5]
        assert sum(1 for a, _, t in bus_1b.sent_log if a in (2, 3, 4, 5) and t == ".探路") == 0
        # 第1日5人护船 + 第3日5人护船（含开船号）= 10 条 .护船
        assert sum(1 for _, _, t in bus_1b.sent_log if t == ".护船") == 10
        async with raw_factory() as db:
            steps_1b = list((await db.execute(select(PlaybookRunStep).where(PlaybookRunStep.run_id == run_1b.id))).scalars().all())
            day1_wait = [s for s in steps_1b if s.step_id == "voyage_days[1]/wait_day_start"]
            assert len(day1_wait) == 1 and day1_wait[0].status == PlaybookStepStatus.SUCCESS
            # 确认起锚与第1日合并消息被 voyage_days[1]/wait_day_start 准确消费了一次
            assert day1_wait[0].bot_reply_msg_id == day_state["merged_sail_day1_id"]
        await _assert_all_locks_released(raw_factory)
    finally:
        await engine.dispose()


# =============================================================================
# CR-CODE-02：队员指令迟到直回 .自证 被队长 wait 捕获 -> 停真实队员号（非观察者）且无清理；P2 早停隔离 reply_to_other
# =============================================================================
@pytest.mark.asyncio
async def test_cr_code_02_delayed_member_hv_attribution_and_p2_reply_to_other(monkeypatch):
    from app.models.task import Task, TaskStatus

    engine, raw_factory = await _make_db()
    cfg = get_settings()
    monkeypatch.setattr(cfg, "GROUP_RATE_LIMIT", 60)
    monkeypatch.setattr(cfg, "GLOBAL_RATE_LIMIT", 60)
    monkeypatch.setattr(pe_module.task_executor, "account_send_lock", _ok_send_lock)
    monkeypatch.setattr(
        pe_module.rate_limiter,
        "check_all",
        lambda _a, _g: asyncio.sleep(0, result={"allowed": True, "reason": ""}),
    )
    monkeypatch.setattr(scheduler_module, "reconcile_task_jobs", lambda ids, db_factory=None: asyncio.sleep(0))

    async with raw_factory() as db:
        db.add(AdminUser(id=1, username="admin1", password_hash="x", is_active=True))
        db.add(Group(id=1, owner_user_id=1, chat_id=-1001, name="测试群", is_active=True))
        db.add_all(
            [
                Account(id=1, owner_user_id=1, name="队长A", session_data="s1", is_active=True, status=AccountStatus.ACTIVE),
                Account(id=2, owner_user_id=1, name="队员B", session_data="s2", is_active=True, status=AccountStatus.ACTIVE),
            ]
        )
        db.add(
            Task(
                id=10,
                owner_user_id=1,
                name="队员B日常任务",
                account_id=2,
                group_id=1,
                trigger_type="interval",
                trigger_config='{"minutes": 30}',
                status=TaskStatus.ACTIVE,
                is_active=True,
            )
        )
        await db.commit()

    try:
        # ---- Part A：队员发 .登船 -> 队长进入 wait 时收到直回队员指令的迟到 .自证 ----
        pb_id = await _create_pb_from_dict(
            raw_factory,
            {
                "code": "cr02_delayed_hv",
                "name": "迟到直回自证归属验证",
                "roles": {
                    "leader": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1},
                    "member": {"selector": {"mode": "explicit", "account_ids": [2]}, "min_count": 1},
                },
                "steps": [
                    {
                        "id": "leader_open",
                        "type": "send_command",
                        "target_role": "leader",
                        "execution_mode": "single",
                        "command": ".开局",
                    },
                    {
                        "id": "member_join",
                        "type": "send_command",
                        "target_role": "member",
                        "execution_mode": "single",
                        "command": ".入局",
                    },
                    {
                        "id": "leader_wait",
                        "type": "wait",
                        "mode": "bot_keyword_or_timeout",
                        "observer_role": "leader",
                        "duration_seconds": 3,
                        "poll_interval_seconds": 0.05,
                        "cursor_mode": "continue",
                        "ignore_replies_to_others": True,
                        "keywords": ["开战"],
                        "on_timeout": "fail",
                    },
                ],
                "on_failure_steps": [
                    {
                        "id": "cleanup_cmd",
                        "type": "send_command",
                        "target_role": "leader",
                        "execution_mode": "single",
                        "command": ".散队",
                    }
                ],
            },
            bot_identifier="@xiuxian_bot",
        )

        bus = _FakeTelegramGroupBus()
        bus.register_account(1, 30001, "leader_a", "队长A")
        bus.register_account(2, 30002, "member_b", "队员B")
        member_msg_id = {"id": None}
        hv_posted = {"done": False}

        def on_send(b: _FakeTelegramGroupBus, acc_id: int, mid: int, text: str):
            if acc_id == 2 and text == ".入局":
                member_msg_id["id"] = mid

        def on_get(b: _FakeTelegramGroupBus, viewer_id: int, min_id: int):
            if viewer_id == 1 and member_msg_id["id"] is not None and not hv_posted["done"]:
                hv_posted["done"] = True
                # 迟到直回队员发出的 .入局 消息触发 .自证！
                b.post_bot_message("请完成反挂机验证：.自证 7788", reply_to_msg_id=member_msg_id["id"])

        bus.on_send = on_send
        bus.on_get_messages = on_get
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda sess: asyncio.sleep(0, result=bus.make_client(1 if sess == "s1" else 2)),
        )

        run_hv = await PlaybookExecutor().trigger_run(pb_id, 1, raw_factory, wait_completion=True)
        assert run_hv is not None and run_hv.status == PlaybookRunStatus.HUMAN_PAUSED
        # 绝不执行清理指令 .散队
        assert not any(t == ".散队" for _, _, t in bus.sent_log)

        async with raw_factory() as db:
            acc_leader = await db.get(Account, 1)
            acc_member = await db.get(Account, 2)
            task_member = await db.get(Task, 10)
            # 停用的是实际触发自证的队员B(id=2)，而不是观察者队长A(id=1)！
            assert acc_member.is_active is False
            assert task_member.status == TaskStatus.PAUSED and task_member.is_active is False
            assert acc_leader.is_active is True
            # 队员B此时任何直接发信均被拦截
            res_blocked = await MessageEngine().send(acc_member, Group(id=1, chat_id=-1001), ".试探")
            assert res_blocked.success is False
            assert "inactive" in (res_blocked.error or "").lower()
        await _assert_all_locks_released(raw_factory)

        # ---- Part B：P2 早停权限与普通匹配分离——ignore_replies_to_others=False & early_exit_require_ownership=False 时，reply_to_other 绝不可触发早停 ----
        bus_p2 = _FakeTelegramGroupBus()
        bus_p2.register_account(1, 30001, "leader_a", "队长A")
        bus_p2.post_bot_message("沉船！活动结束", reply_to_msg_id=99999)  # 明确回复他人消息
        win_id = bus_p2.post_bot_message("第1日启航，请选择航向")
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda _s: asyncio.sleep(0, result=bus_p2.make_client(1)),
        )
        res_p2 = await MessageEngine().wait_for_bot_message(
            Account(id=1, owner_user_id=1, name="队长A", session_data="s1", is_active=True, account_type=AccountType.USER),
            Group(id=1, owner_user_id=1, chat_id=-1001, name="测试群"),
            bot_identifier="@xiuxian_bot",
            keywords=["第1日"],
            early_exit_keywords=["沉船", "活动结束"],
            ignore_replies_to_others=False,
            early_exit_require_ownership=False,
            after_message_id=90,
            own_sent_msg_ids={100},
            duration_seconds=2.0,
            poll_interval_seconds=0.05,
        )
        assert res_p2.status == "success"
        assert res_p2.bot_reply_msg_id == win_id
    finally:
        await engine.dispose()


# =============================================================================
# CR-CODE-03：禁止同步自引用、缺窗禁止发、临发异步查库跨窗拦截、最后成员慢回复共享绝对截止窗拒收
# =============================================================================
@pytest.mark.asyncio
async def test_cr_code_03_window_self_ref_unopened_post_db_and_slow_reply(monkeypatch):
    engine, raw_factory = await _make_db()
    cfg = get_settings()
    monkeypatch.setattr(cfg, "GROUP_RATE_LIMIT", 60)
    monkeypatch.setattr(cfg, "GLOBAL_RATE_LIMIT", 60)
    monkeypatch.setattr(pe_module.task_executor, "account_send_lock", _ok_send_lock)
    monkeypatch.setattr(
        pe_module.rate_limiter,
        "check_all",
        lambda _a, _g: asyncio.sleep(0, result={"allowed": True, "reason": ""}),
    )

    async with raw_factory() as db:
        db.add(AdminUser(id=1, username="admin1", password_hash="x", is_active=True))
        db.add(Group(id=1, owner_user_id=1, chat_id=-1001, name="时间窗群", is_active=True))
        db.add_all(
            [
                Account(id=1, owner_user_id=1, name="号1", session_data="w1", is_active=True, status=AccountStatus.ACTIVE),
                Account(id=2, owner_user_id=1, name="号2", session_data="w2", is_active=True, status=AccountStatus.ACTIVE),
            ]
        )
        await db.commit()

    try:
        # ---- 3A：同一步同时 start_window_name 与 deadline_window 自引用 -> 静态校验必须拒绝 ----
        with pytest.raises(ValueError, match="self_win_step"):
            PlaybookService.validate_playbook_config(
                code="self_ref_win",
                trigger_type="manual",
                trigger_config="{}",
                roles={"leader": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1}},
                steps=[
                    {
                        "id": "self_win_step",
                        "type": "send_command",
                        "target_role": "leader",
                        "execution_mode": "single",
                        "command": ".测试",
                        "start_window_name": "w_self",
                        "start_window_seconds": 30,
                        "deadline_window": "w_self",
                    }
                ],
                on_failure_steps=[],
            )

        # ---- 3B：前序 wait 超时 continue 或 when 跳过导致窗口未开启 -> 绑定 deadline_window 严格禁止发信 ----
        for case_code, opener_step in [
            (
                "unopened_by_timeout",
                {
                    "id": "open_win",
                    "type": "wait",
                    "mode": "bot_keyword_or_timeout",
                    "observer_role": "leader",
                    "duration_seconds": 0.1,
                    "poll_interval_seconds": 0.05,
                    "keywords": ["永不出现"],
                    "start_window_name": "w_miss",
                    "start_window_seconds": 30,
                    "on_timeout": "continue",
                },
            ),
            (
                "unopened_by_when_skip",
                {
                    "id": "open_win",
                    "type": "wait",
                    "when": {"var": "ctx.never_set", "op": "exists"},
                    "mode": "bot_keyword_or_timeout",
                    "observer_role": "leader",
                    "duration_seconds": 0.1,
                    "poll_interval_seconds": 0.05,
                    "keywords": ["公告"],
                    "start_window_name": "w_miss",
                    "start_window_seconds": 30,
                    "on_timeout": "fail",
                },
            ),
        ]:
            pb_miss = await _create_pb_from_dict(
                raw_factory,
                {
                    "code": case_code,
                    "name": case_code,
                    "roles": {"leader": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1}},
                    "steps": [
                        opener_step,
                        {
                            "id": "must_block_send",
                            "type": "send_command",
                            "target_role": "leader",
                            "execution_mode": "single",
                            "command": ".不应发出",
                            "deadline_window": "w_miss",
                            "batch_timeout_seconds": 30,
                        },
                    ],
                },
                bot_identifier="@xiuxian_bot",
            )
            bus_miss = _FakeTelegramGroupBus()
            monkeypatch.setattr(
                me_module.telethon_manager,
                "get_client",
                lambda _s, b=bus_miss: asyncio.sleep(0, result=b.make_client(1)),
            )
            run_miss = await PlaybookExecutor().trigger_run(pb_miss, 1, raw_factory, wait_completion=True)
            assert run_miss is not None and run_miss.status == PlaybookRunStatus.FAILED
            assert "未开启" in (run_miss.error_message or "")
            assert bus_miss.sent_log == []  # 零发信！
            await _assert_all_locks_released(raw_factory)

        # ---- 3C：临发最后一次异步 DB preflight 查库耗时跨过截止窗 -> 放弃发送（零发信）----
        pb_post_db = await _create_pb_from_dict(
            raw_factory,
            {
                "code": "post_db_cross_deadline",
                "name": "临发查库跨窗拦截",
                "roles": {"leader": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1}},
                "steps": [
                    {
                        "id": "open_win",
                        "type": "wait",
                        "mode": "bot_keyword_or_timeout",
                        "observer_role": "leader",
                        "duration_seconds": 2,
                        "poll_interval_seconds": 0.05,
                        "cursor_mode": "continue",
                        "keywords": ["开始"],
                        "start_window_name": "w_db",
                        "start_window_seconds": 10,
                        "on_timeout": "fail",
                    },
                    {
                        "id": "send_in_win",
                        "type": "send_command",
                        "target_role": "leader",
                        "execution_mode": "single",
                        "command": ".压哨",
                        "deadline_window": "w_db",
                        "on_deadline_exceeded": "fail",
                    },
                ],
            },
            bot_identifier="@xiuxian_bot",
        )
        clock_db = _FakeClock()
        bus_db = _FakeTelegramGroupBus(clock=clock_db)
        db_start_posted = {"done": False}

        def on_get_db(b: _FakeTelegramGroupBus, viewer_id: int, min_id: int):
            if not db_start_posted["done"] and min_id is not None:
                # 首次 limit=1 探测之后，真实开始轮询时发公告（锚定 t=0）
                if db_start_posted.get("init_seen"):
                    db_start_posted["done"] = True
                    b.post_bot_message("活动开始！", msg_date=clock_db.wall())
                else:
                    db_start_posted["init_seen"] = True

        bus_db.on_get_messages = on_get_db
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda _s: asyncio.sleep(0, result=bus_db.make_client(1)),
        )
        ex_db = PlaybookExecutor()
        monkeypatch.setattr(ex_db, "_now_mono", clock_db.mono)
        monkeypatch.setattr(ex_db, "_now_wall", clock_db.wall)
        orig_preflight = ex_db._preflight_verify_before_send
        preflight_calls = {"n": 0}

        async def slow_preflight(*args, **kwargs):
            preflight_calls["n"] += 1
            res = await orig_preflight(*args, **kwargs)
            # 第 1 次在 wait，第 2 次在 send_command 初次预检，第 3 次在 _before_actual_send -> 模拟该次查库跨过 10s 截止窗！
            if preflight_calls["n"] >= 3:
                clock_db.advance(10.5)
            return res

        monkeypatch.setattr(ex_db, "_preflight_verify_before_send", slow_preflight)
        run_db = await ex_db.trigger_run(pb_post_db, 1, raw_factory, wait_completion=True)
        assert run_db is not None and run_db.status == PlaybookRunStatus.FAILED
        assert preflight_calls["n"] >= 3
        assert bus_db.sent_log == []  # 查库后二次核时立即拦截，零发信！
        async with raw_factory() as db:
            st_db = list((await db.execute(select(PlaybookRunStep).where(PlaybookRunStep.run_id == run_db.id))).scalars().all())
            assert any(s.step_id == "open_win" and s.status == PlaybookStepStatus.SUCCESS for s in st_db)
            assert any(s.step_id == "send_in_win" and s.status == PlaybookStepStatus.TIMEOUT and "截止时间窗" in (s.error_message or "") for s in st_db)
        await _assert_all_locks_released(raw_factory)

        # ---- 3D：最后一名成员窗内发信，但 Bot 慢回复在绝对截止窗之后才到达 -> 真实 send_and_wait_reply 拒收为 timeout 且步骤失败 ----
        pb_slow = await _create_pb_from_dict(
            raw_factory,
            {
                "code": "last_member_slow_reply",
                "name": "最后成员慢回复超窗",
                "roles": {"team": {"selector": {"mode": "explicit", "account_ids": [1, 2]}, "min_count": 2}},
                "steps": [
                    {
                        "id": "open_win",
                        "type": "wait",
                        "mode": "bot_keyword_or_timeout",
                        "observer_role": "team",
                        "duration_seconds": 2,
                        "poll_interval_seconds": 0.05,
                        "cursor_mode": "continue",
                        "keywords": ["开始"],
                        "start_window_name": "w_slow",
                        "start_window_seconds": 10,
                        "on_timeout": "fail",
                    },
                    {
                        "id": "batch_act",
                        "type": "send_command",
                        "target_role": "team",
                        "execution_mode": "sequential",
                        "command": ".动作",
                        "require_all_targets": True,
                        "deadline_window": "w_slow",
                        "on_deadline_exceeded": "fail",
                        "wait_reply": {
                            "timeout_seconds": 15,
                            "poll_interval_seconds": 0.05,
                            "reply_match_mode": "direct_only",
                            "success_keywords": ["成功"],
                        },
                    },
                ],
            },
            bot_identifier="@xiuxian_bot",
        )
        clock_slow = _FakeClock()
        bus_slow = _FakeTelegramGroupBus(clock=clock_slow)
        slow_start_posted = {"init_seen": False, "done": False}

        def on_send_slow(b: _FakeTelegramGroupBus, acc_id: int, mid: int, text: str):
            if acc_id == 1:
                clock_slow.advance(2.0)  # t=2s，窗内快速回复
                b.post_bot_message("操作成功", reply_to_msg_id=mid, msg_date=clock_slow.wall())
            else:
                # 账号 2 在 t=9s 压哨发信，Bot 慢回复在 t=11.5s（超过 deadline=10s）才落入群聊！
                clock_slow.advance(7.0)  # t=9s（发信完成时仍在窗内）
                b.post_bot_message("操作成功", reply_to_msg_id=mid, msg_date=clock_slow.wall() + timedelta(seconds=2.5))

        def on_get_slow(b: _FakeTelegramGroupBus, viewer_id: int, min_id: int):
            if not slow_start_posted["done"]:
                if slow_start_posted["init_seen"]:
                    slow_start_posted["done"] = True
                    b.post_bot_message("活动开始！", msg_date=clock_slow.wall())
                else:
                    slow_start_posted["init_seen"] = True
                return
            # 账号 2 轮询回复时时钟走过 10s 截止窗到达 11.5s
            if viewer_id == 2 and any(a == 2 for a, _, _ in b.sent_log):
                if clock_slow.mono() < 1_700_000_011.0:
                    clock_slow.advance(2.5)

        bus_slow.on_send = on_send_slow
        bus_slow.on_get_messages = on_get_slow
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda sess: asyncio.sleep(0, result=bus_slow.make_client(1 if sess == "w1" else 2)),
        )

        ex_slow = PlaybookExecutor()
        monkeypatch.setattr(ex_slow, "_now_mono", clock_slow.mono)
        monkeypatch.setattr(ex_slow, "_now_wall", clock_slow.wall)
        run_slow = await ex_slow.trigger_run(pb_slow, 1, raw_factory, wait_completion=True)
        assert run_slow is not None and run_slow.status == PlaybookRunStatus.FAILED
        async with raw_factory() as db:
            st_slow = list((await db.execute(select(PlaybookRunStep).where(PlaybookRunStep.run_id == run_slow.id).order_by(PlaybookRunStep.id.asc()))).scalars().all())
            assert any(s.step_id == "open_win" and s.status == PlaybookStepStatus.SUCCESS for s in st_slow)
            acc1_steps = [s for s in st_slow if s.step_id == "batch_act" and s.account_id == 1]
            acc2_steps = [s for s in st_slow if s.step_id == "batch_act" and s.account_id == 2]
            assert len(acc1_steps) == 1 and acc1_steps[0].status == PlaybookStepStatus.SUCCESS
            assert len(acc2_steps) == 1 and acc2_steps[0].status == PlaybookStepStatus.TIMEOUT
            assert "截止时间窗" in (acc2_steps[0].error_message or "")
        await _assert_all_locks_released(raw_factory)
    finally:
        await engine.dispose()


# =============================================================================
# CR-CODE-04：容量预检——可跳过 fixed 不计入、单账号峰值与后缀跨路径覆盖、3 与 "3" 求值对齐、手动/定时双阻断
# =============================================================================
@pytest.mark.asyncio
async def test_cr_code_04_capacity_precheck_soundness_counterexamples_and_positives(monkeypatch):
    engine, raw_factory = await _make_db()
    cfg = get_settings()
    monkeypatch.setattr(cfg, "GROUP_RATE_LIMIT", 5)
    monkeypatch.setattr(cfg, "GLOBAL_RATE_LIMIT", 30)
    monkeypatch.setattr(cfg, "ACCOUNT_RATE_LIMIT", 10)
    monkeypatch.setattr(cfg, "RATE_WINDOW_SECONDS", 60)
    monkeypatch.setattr("app.services.playbook_service.add_playbook_job", lambda pb: asyncio.sleep(0, result=True))
    monkeypatch.setattr("app.services.playbook_service.remove_playbook_job", lambda pid: asyncio.sleep(0, result=True))
    monkeypatch.setattr(
        scheduler_module,
        "reconcile_task_jobs",
        lambda ids, db_factory=None: asyncio.sleep(
            0, result=SimpleNamespace(ok=True, failed_task_ids=[], errors={})
        ),
    )
    monkeypatch.setattr("app.api.playbooks.async_session_factory", raw_factory)
    monkeypatch.setattr(scheduler_module, "async_session_factory", raw_factory)

    async with raw_factory() as db:
        db.add(AdminUser(id=1, username="admin1", password_hash="x", is_active=True))
        db.add(Group(id=1, owner_user_id=1, chat_id=-1001, name="限流群", is_active=True))
        db.add_all(
            [
                Account(id=i, owner_user_id=1, name=f"号{i}", is_active=True, status=AccountStatus.ACTIVE)
                for i in range(1, 5)
            ]
        )
        await db.commit()

    async def override_get_db():
        async with raw_factory() as db:
            try:
                yield db
                await db.commit()
            except Exception:
                await db.rollback()
                raise

    app.dependency_overrides[get_db] = override_get_db
    app.dependency_overrides[get_current_admin_user] = lambda: AdminUser(id=1, username="admin1", password_hash="x", is_active=True)

    try:
        roles_3 = {"team3": {"selector": {"mode": "explicit", "account_ids": [1, 2, 3]}, "min_count": 3}}
        roles_4 = {
            "one": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1},
            "four": {"selector": {"mode": "explicit", "account_ids": [1, 2, 3, 4]}, "min_count": 4},
            "three": {"selector": {"mode": "explicit", "account_ids": [2, 3, 4]}, "min_count": 3},
        }

        # 4A：3条 -> 带 when 的可跳过 fixed 60 -> 3条：预估峰值必须为 6（默认 5 阻断，手动 & 定时双拦截）
        cond_wait_pb = {
            "code": "cr04_cond_fixed_wait",
            "name": "可跳过fixed反例",
            "roles": roles_3,
            "steps": [
                {"id": "s1", "type": "send_command", "target_role": "team3", "execution_mode": "sequential", "command": ".a"},
                {"id": "w_cond", "type": "wait", "when": {"var": "ctx.need_wait", "op": "exists"}, "mode": "fixed", "duration_seconds": 60},
                {"id": "s2", "type": "send_command", "target_role": "team3", "execution_mode": "sequential", "command": ".b"},
            ],
        }
        cap_4a = PlaybookService.estimate_rate_capacity(roles_3, cond_wait_pb["steps"], group_rate_limit=5, global_rate_limit=30, account_rate_limit=10, rate_window_seconds=60)
        assert cap_4a.estimated_peak_group_messages == 6
        assert cap_4a.is_sufficient is False

        pb_4a_id = await _create_pb_from_dict(raw_factory, cond_wait_pb)
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            r_man = await client.post(f"/api/playbooks/{pb_4a_id}/run-now", json={})
            assert r_man.json()["success"] is False
            assert r_man.json()["data"]["rate_limit_blocked"] is True
            assert r_man.json()["data"]["capacity_check"]["estimated_peak_group_messages"] == 6
        await scheduler_module._execute_playbook(pb_4a_id)
        async with raw_factory() as db:
            assert list((await db.execute(select(PlaybookRun).where(PlaybookRun.playbook_id == pb_4a_id))).scalars().all()) == []

        # 4B：分支 1 群峰值大(4)但单号峰值小(1)，分支 2 群峰值小(3)但单号峰值大(3) -> 必须同时覆得 pk_g=4 & pk_a=3
        steps_4b = [
            {"id": "b1", "type": "send_command", "when": {"var": "ctx.m", "op": "eq", "value": "spread"}, "target_role": "four", "execution_mode": "sequential", "command": ".a"},
            {"id": "b2_1", "type": "send_command", "when": {"var": "ctx.m", "op": "eq", "value": "burst"}, "target_role": "one", "execution_mode": "single", "command": ".x"},
            {"id": "b2_2", "type": "send_command", "when": {"var": "ctx.m", "op": "eq", "value": "burst"}, "target_role": "one", "execution_mode": "single", "command": ".y"},
            {"id": "b2_3", "type": "send_command", "when": {"var": "ctx.m", "op": "eq", "value": "burst"}, "target_role": "one", "execution_mode": "single", "command": ".z"},
        ]
        cap_4b = PlaybookService.estimate_rate_capacity(roles_4, steps_4b, group_rate_limit=10, global_rate_limit=10, account_rate_limit=2, rate_window_seconds=60)
        assert cap_4b.estimated_peak_group_messages == 4
        assert cap_4b.estimated_peak_account_messages == 3
        assert cap_4b.is_sufficient is False

        # 4C：分支 1(4条 + fixed 60) vs 分支 2(3条 + 0s) + 后缀(4条) -> 分支 2+后缀 峰值必须为 7（而非贪心选分支 1 算成 4）
        steps_4c = [
            {"id": "br1_s", "type": "send_command", "when": {"var": "ctx.p", "op": "eq", "value": "long"}, "target_role": "four", "execution_mode": "sequential", "command": ".a"},
            {"id": "br1_w", "type": "wait", "when": {"var": "ctx.p", "op": "eq", "value": "long"}, "mode": "fixed", "duration_seconds": 60},
            {"id": "br2_s", "type": "send_command", "when": {"var": "ctx.p", "op": "eq", "value": "short"}, "target_role": "three", "execution_mode": "sequential", "command": ".b"},
            {"id": "suffix", "type": "send_command", "target_role": "four", "execution_mode": "sequential", "command": ".c"},
        ]
        cap_4c = PlaybookService.estimate_rate_capacity(roles_4, steps_4c, group_rate_limit=5, global_rate_limit=30, account_rate_limit=10, rate_window_seconds=60)
        assert cap_4c.estimated_peak_group_messages == 7
        assert cap_4c.is_sufficient is False

        # 4D：eq 3 与 eq "3" 在运行期均可命中（_values_equal(3, "3") == True），严禁误判互斥 -> 峰值必须为 6（手动 & 定时双阻断）
        coercion_pb = {
            "code": "cr04_eq_3_str3",
            "name": "数字与字符串3求值对齐",
            "roles": roles_3,
            "steps": [
                {"id": "eq_int", "type": "send_command", "when": {"var": "ctx.cnt", "op": "eq", "value": 3}, "target_role": "team3", "execution_mode": "sequential", "command": ".a"},
                {"id": "eq_str", "type": "send_command", "when": {"var": "ctx.cnt", "op": "eq", "value": "3"}, "target_role": "team3", "execution_mode": "sequential", "command": ".b"},
            ],
        }
        cap_4d = PlaybookService.estimate_rate_capacity(roles_3, coercion_pb["steps"], group_rate_limit=5, global_rate_limit=30, account_rate_limit=10, rate_window_seconds=60)
        assert cap_4d.estimated_peak_group_messages == 6
        assert cap_4d.is_sufficient is False

        pb_4d_id = await _create_pb_from_dict(raw_factory, coercion_pb)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            r_4d = await client.post(f"/api/playbooks/{pb_4d_id}/run-now", json={})
            assert r_4d.json()["success"] is False and r_4d.json()["data"]["rate_limit_blocked"] is True
        await scheduler_module._execute_playbook(pb_4d_id)
        async with raw_factory() as db:
            assert list((await db.execute(select(PlaybookRun).where(PlaybookRun.playbook_id == pb_4d_id))).scalars().all()) == []

        # 4E：保留 39/11（5人3日猎妖含开船号发处理命令）与 16（轮尾无条件 fixed 60）正例不退化，并验证单账号 10 拦 / 11 与默认 15 放行
        lieyao = _get_template_playbook("activity_chuhai_lieyao")
        cap_39_blocked = PlaybookService.estimate_rate_capacity(
            lieyao["roles"], lieyao["steps"], vars_map=lieyao["vars"],
            group_rate_limit=40, global_rate_limit=40, account_rate_limit=10, rate_window_seconds=60,
        )
        assert cap_39_blocked.estimated_peak_group_messages == 39
        assert cap_39_blocked.estimated_peak_account_messages == 11
        assert cap_39_blocked.is_sufficient is False

        cap_39_11 = PlaybookService.estimate_rate_capacity(
            lieyao["roles"], lieyao["steps"], vars_map=lieyao["vars"],
            group_rate_limit=40, global_rate_limit=40, account_rate_limit=11, rate_window_seconds=60,
        )
        assert cap_39_11.estimated_peak_group_messages == 39
        assert cap_39_11.estimated_peak_account_messages == 11
        assert cap_39_11.is_sufficient is True

        cap_39_15 = PlaybookService.estimate_rate_capacity(
            lieyao["roles"], lieyao["steps"], vars_map=lieyao["vars"],
            group_rate_limit=40, global_rate_limit=40, account_rate_limit=15, rate_window_seconds=60,
        )
        assert cap_39_15.estimated_peak_group_messages == 39
        assert cap_39_15.estimated_peak_account_messages == 11
        assert cap_39_15.is_sufficient is True

        cap_16 = PlaybookService.estimate_rate_capacity(
            {
                "leader": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1},
                "members": {"selector": {"mode": "explicit", "account_ids": [2, 3, 4, 5]}, "min_count": 4},
            },
            [
                {"id": "a1", "type": "send_command", "target_role": "leader", "execution_mode": "single", "command": ".1"},
                {"id": "a2", "type": "send_command", "target_role": "members", "execution_mode": "sequential", "command": ".2"},
                {"id": "a3", "type": "send_command", "target_role": "leader", "execution_mode": "single", "command": ".3"},
                {
                    "id": "lp",
                    "type": "loop",
                    "max_iterations": 3,
                    "steps": [
                        {"id": "r1", "type": "send_command", "target_scope": "all_roles", "execution_mode": "sequential", "command": ".r1"},
                        {"id": "r2", "type": "send_command", "target_scope": "all_roles", "execution_mode": "sequential", "command": ".r2"},
                        {"id": "w60", "type": "wait", "mode": "fixed", "duration_seconds": 60},
                    ],
                },
            ],
            group_rate_limit=25, global_rate_limit=30, account_rate_limit=10, rate_window_seconds=60,
        )
        assert cap_16.estimated_peak_group_messages == 16 and cap_16.is_sufficient is True
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()


# =============================================================================
# CR-CODE-05：先校验原始结构再规范化——创建/更新/导入均拒绝混合 all+any 与空 when={} 且原文不变
# =============================================================================
@pytest.mark.asyncio
async def test_cr_code_05_raw_validation_before_cleaning_create_update_import(monkeypatch):
    engine, raw_factory = await _make_db()
    monkeypatch.setattr("app.services.playbook_service.add_playbook_job", lambda pb: asyncio.sleep(0, result=True))
    monkeypatch.setattr("app.services.playbook_service.remove_playbook_job", lambda pid: asyncio.sleep(0, result=True))

    async with raw_factory() as db:
        db.add(AdminUser(id=1, username="admin1", password_hash="x", is_active=True))
        db.add(Group(id=1, owner_user_id=1, chat_id=-1001, name="主群", is_active=True))
        db.add(Account(id=1, owner_user_id=1, name="大号", is_active=True, status=AccountStatus.ACTIVE))
        await db.commit()

    async def override_get_db():
        async with raw_factory() as db:
            try:
                yield db
                await db.commit()
            except Exception:
                await db.rollback()
                raise

    app.dependency_overrides[get_db] = override_get_db
    app.dependency_overrides[get_current_admin_user] = lambda: AdminUser(id=1, username="admin1", password_hash="x", is_active=True)

    try:
        base_pb_id = await _create_pb_from_dict(
            raw_factory,
            {
                "code": "cr05_origin",
                "name": "原配置",
                "roles": {"leader": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1}},
                "steps": [
                    {
                        "id": "good_step",
                        "type": "send_command",
                        "when": {"var": "ctx.ok", "op": "exists"},
                        "target_role": "leader",
                        "execution_mode": "single",
                        "command": ".ok",
                    }
                ],
            },
        )
        async with raw_factory() as db:
            orig_row = await db.get(Playbook, base_pb_id)
            orig_steps_json = orig_row.steps_json
            orig_cleanup_json = orig_row.on_failure_steps_json

        bad_step_variants = [
            # 1. 混合 all + any
            [
                {
                    "id": "mix_all_any",
                    "type": "send_command",
                    "when": {
                        "all": [{"var": "ctx.a", "op": "exists"}],
                        "any": [{"var": "ctx.b", "op": "exists"}],
                    },
                    "target_role": "leader",
                    "execution_mode": "single",
                    "command": ".x",
                }
            ],
            # 2. 空 when={}（严禁被清洗静默删除变成无条件！）
            [
                {
                    "id": "empty_when_obj",
                    "type": "send_command",
                    "when": {},
                    "target_role": "leader",
                    "execution_mode": "single",
                    "command": ".x",
                }
            ],
            # 3. 混合单条件 var/op 与 all
            [
                {
                    "id": "mix_leaf_all",
                    "type": "send_command",
                    "when": {
                        "var": "ctx.a",
                        "op": "exists",
                        "all": [{"var": "ctx.b", "op": "exists"}],
                    },
                    "target_role": "leader",
                    "execution_mode": "single",
                    "command": ".x",
                }
            ],
            # 4. loop 空 break_when={}
            [
                {
                    "id": "empty_break",
                    "type": "loop",
                    "max_iterations": 2,
                    "break_when": {},
                    "steps": [
                        {"id": "inner", "type": "send_command", "target_role": "leader", "execution_mode": "single", "command": ".x"}
                    ],
                }
            ],
            # 5. 嵌套空子条件 all: [{}]
            [
                {
                    "id": "nested_empty",
                    "type": "send_command",
                    "when": {"all": [{}]},
                    "target_role": "leader",
                    "execution_mode": "single",
                    "command": ".x",
                }
            ],
        ]

        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            for idx, bad_steps in enumerate(bad_step_variants):
                # Create 拒绝
                r_create = await client.post(
                    "/api/playbooks",
                    json={
                        "code": f"cr05_bad_{idx}",
                        "name": f"非法{idx}",
                        "group_id": 1,
                        "roles": {"leader": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1}},
                        "steps": bad_steps,
                    },
                )
                assert r_create.status_code == 200 and r_create.json()["success"] is False

                # Update 拒绝且原配置字节级不变
                r_upd = await client.put(f"/api/playbooks/{base_pb_id}", json={"steps": bad_steps})
                assert r_upd.status_code == 200 and r_upd.json()["success"] is False

                # Import (dry_run & apply) 均拒绝
                bundle = {
                    "schema_version": "1.0",
                    "pack_name": "bad_pack",
                    "defaults": {"group_id": 1},
                    "tasks": [],
                    "playbooks": [
                        {
                            "code": "cr05_origin",
                            "name": "非法导入",
                            "roles": {"leader": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1}},
                            "steps": bad_steps,
                        }
                    ],
                }
                for dry in ("true", "false"):
                    r_imp = await client.post(f"/api/command-sets/import?dry_run={dry}", json=bundle)
                    assert r_imp.status_code == 200 and r_imp.json()["success"] is False

        async with raw_factory() as db:
            after_row = await db.get(Playbook, base_pb_id)
            assert after_row.steps_json == orig_steps_json
            assert after_row.on_failure_steps_json == orig_cleanup_json
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()


# =============================================================================
# CR-CODE-06：真实两模板全字段编辑/保存/重开/导出无损往返 + 带类型变量与部分覆盖运行请求对照
# =============================================================================
@pytest.mark.asyncio
async def test_cr_code_06_real_templates_full_roundtrip_and_typed_run_vars(monkeypatch):
    engine, raw_factory = await _make_db()
    cfg = get_settings()
    monkeypatch.setattr(cfg, "GROUP_RATE_LIMIT", 60)
    monkeypatch.setattr(cfg, "GLOBAL_RATE_LIMIT", 60)
    monkeypatch.setattr("app.services.playbook_service.add_playbook_job", lambda pb: asyncio.sleep(0, result=True))
    monkeypatch.setattr("app.services.playbook_service.remove_playbook_job", lambda pid: asyncio.sleep(0, result=True))
    monkeypatch.setattr(
        scheduler_module,
        "reconcile_task_jobs",
        lambda ids, db_factory=None: asyncio.sleep(
            0, result=SimpleNamespace(ok=True, failed_task_ids=[], errors={})
        ),
    )
    monkeypatch.setattr("app.api.playbooks.async_session_factory", raw_factory)
    monkeypatch.setattr(pe_module.task_executor, "account_send_lock", _ok_send_lock)
    monkeypatch.setattr(
        pe_module.rate_limiter,
        "check_all",
        lambda _a, _g: asyncio.sleep(0, result={"allowed": True, "reason": ""}),
    )

    async with raw_factory() as db:
        db.add(AdminUser(id=1, username="admin1", password_hash="x", is_active=True))
        db.add(Group(id=1, owner_user_id=1, chat_id=-1001, name="修仙主群", is_active=True))
        db.add(Group(id=2, owner_user_id=1, chat_id=-1002, name="修仙", is_active=True))
        db.add_all(
            [
                Account(id=1, owner_user_id=1, name="大号", is_active=True, status=AccountStatus.ACTIVE, tags_json='["大号"]'),
                Account(id=2, owner_user_id=1, name="小号1", is_active=True, status=AccountStatus.ACTIVE, tags_json='["秘匣小号","猎妖小号"]'),
                Account(id=3, owner_user_id=1, name="小号2", is_active=True, status=AccountStatus.ACTIVE, tags_json='["秘匣小号","猎妖小号"]'),
            ]
        )
        await db.commit()

    async def override_get_db():
        async with raw_factory() as db:
            try:
                yield db
                await db.commit()
            except Exception:
                await db.rollback()
                raise

    app.dependency_overrides[get_db] = override_get_db
    app.dependency_overrides[get_current_admin_user] = lambda: AdminUser(id=1, username="admin1", password_hash="x", is_active=True)

    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            bundle = _load_template_bundle()
            r_imp = await client.post("/api/command-sets/import?dry_run=false", json=bundle)
            assert r_imp.status_code == 200 and r_imp.json()["success"] is True

            # 1. 拉取真实两模板详情，模拟前端表单编辑（含保真类型变量 "001"/null/bool/int/嵌套对象）-> PUT 保存 -> GET 重开 -> Export 导出全结构比对
            r_list = await client.get("/api/playbooks")
            pbs_by_code = {p["code"]: p for p in r_list.json()["data"]["items"]}
            typed_vars_mixia = {
                "stake": 20000,
                "room_code": "001",
                "optional_note": None,
                "enabled_flag": True,
                "nested_meta": {"tier": 2, "tags": ["alpha", "001"]},
            }

            for code, extra_vars in [
                ("activity_guxiu_mixia", typed_vars_mixia),
                ("activity_chuhai_lieyao", {**pbs_by_code["activity_chuhai_lieyao"]["vars"], "boat_code": "007", "extra_null": None}),
            ]:
                pb_before = pbs_by_code[code]
                put_payload = {
                    "code": pb_before["code"],
                    "name": pb_before["name"],
                    "description": pb_before["description"],
                    "group_id": pb_before["group_id"],
                    "bot_identifier": pb_before["bot_identifier"],
                    "trigger_type": pb_before["trigger_type"],
                    "trigger_config": pb_before["trigger_config"],
                    "is_active": pb_before["is_active"],
                    "exclusive_lock": pb_before["exclusive_lock"],
                    "max_lock_ttl_seconds": pb_before["max_lock_ttl_seconds"],
                    "normalize_dot_prefix": pb_before["normalize_dot_prefix"],
                    "human_verify_keywords": pb_before["human_verify_keywords"],
                    "vars": extra_vars,
                    "roles": pb_before["roles"],
                    "steps": pb_before["steps"],
                    "on_failure_steps": pb_before["on_failure_steps"],
                }
                r_put = await client.put(f"/api/playbooks/{pb_before['id']}", json=put_payload)
                assert r_put.status_code == 200 and r_put.json()["success"] is True

                # 重开 GET 与原提交逐字段全量一致
                r_reopen = await client.get(f"/api/playbooks/{pb_before['id']}")
                reopened = r_reopen.json()["data"]
                assert reopened["vars"] == extra_vars
                assert reopened["steps"] == pb_before["steps"]
                assert reopened["on_failure_steps"] == pb_before["on_failure_steps"]
                # 严格类型断言
                if code == "activity_guxiu_mixia":
                    assert type(reopened["vars"]["room_code"]) is str and reopened["vars"]["room_code"] == "001"
                    assert reopened["vars"]["optional_note"] is None
                    assert reopened["vars"]["enabled_flag"] is True
                    assert type(reopened["vars"]["stake"]) is int and reopened["vars"]["stake"] == 20000
                    assert reopened["vars"]["nested_meta"] == {"tier": 2, "tags": ["alpha", "001"]}

            # 导出全量比对两模板所有步骤与类型化变量完全无损
            r_exp = await client.get("/api/command-sets/export")
            exp_by_code = {p["code"]: p for p in r_exp.json()["data"]["playbooks"]}
            assert exp_by_code["activity_guxiu_mixia"]["steps"] == pbs_by_code["activity_guxiu_mixia"]["steps"]
            assert exp_by_code["activity_guxiu_mixia"]["vars"] == typed_vars_mixia
            assert exp_by_code["activity_chuhai_lieyao"]["steps"] == pbs_by_code["activity_chuhai_lieyao"]["steps"]
            assert exp_by_code["activity_chuhai_lieyao"]["on_failure_steps"] == pbs_by_code["activity_chuhai_lieyao"]["on_failure_steps"]
            assert exp_by_code["activity_chuhai_lieyao"]["vars"]["boat_code"] == "007"
            assert exp_by_code["activity_chuhai_lieyao"]["vars"]["extra_null"] is None

            # 2. 模拟前端仅提交明确改值 {stake: 50000} -> 运行快照中未改的 "001"/null/nested_meta 原类型完整保留！
            mixia_id = pbs_by_code["activity_guxiu_mixia"]["id"]
            captured_run_vars: dict[str, Any] = {}

            async def fake_execute_run(
                self_exec,
                run_id,
                execution_token,
                db_factory,
                cancel_event,
                *,
                admission_handle=None,
            ):
                try:
                    async with db_factory() as db:
                        r_obj = await db.get(PlaybookRun, run_id)
                        snap = json.loads(r_obj.snapshot_json)
                        captured_run_vars.update(snap["vars"])
                        r_obj.status = PlaybookRunStatus.COMPLETED
                        await db.commit()
                finally:
                    if admission_handle is not None:
                        await admission_handle.release()

            monkeypatch.setattr(PlaybookExecutor, "_execute_run", fake_execute_run)
            r_run = await client.post(
                f"/api/playbooks/{mixia_id}/run-now",
                json={"vars": {"stake": 50000}, "ignore_rate_limit_check": True},
            )
            assert r_run.status_code == 200 and r_run.json()["success"] is True
            # 等待后台协程落盘
            for task in list(pe_module.playbook_executor._running_tasks.values()):
                await task
            assert type(captured_run_vars["stake"]) is int and captured_run_vars["stake"] == 50000
            assert type(captured_run_vars["room_code"]) is str and captured_run_vars["room_code"] == "001"
            assert captured_run_vars["optional_note"] is None
            assert captured_run_vars["enabled_flag"] is True
            assert captured_run_vars["nested_meta"] == {"tier": 2, "tags": ["alpha", "001"]}
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()


# =============================================================================
# CR-CODE-07：严格回执模式下纯文本非 Reply 无 @ 本方/共享反挂机广播必检出，不放宽成功匹配且保留他船隔离
# =============================================================================
@pytest.mark.asyncio
async def test_cr_code_07_plain_text_hv_broadcast_isolation_and_no_success_relaxation(monkeypatch):
    from app.models.task import Task, TaskStatus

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
    monkeypatch.setattr(
        scheduler_module,
        "reconcile_task_jobs",
        lambda ids, db_factory=None: asyncio.sleep(
            0, result=SimpleNamespace(ok=True, failed_task_ids=[], errors={})
        ),
    )

    async with raw_factory() as db:
        db.add(AdminUser(id=1, username="admin1", password_hash="x", is_active=True))
        db.add(Group(id=1, owner_user_id=1, chat_id=-1001, name="修仙主群", is_active=True))
        db.add_all(
            [
                Account(id=1, owner_user_id=1, name="大号", session_data="c7_1", is_active=True, status=AccountStatus.ACTIVE, tags_json='["大号"]'),
                Account(id=2, owner_user_id=1, name="小号1", session_data="c7_2", is_active=True, status=AccountStatus.ACTIVE, tags_json='["猎妖小号"]'),
            ]
        )
        db.add(
            Task(
                id=70,
                owner_user_id=1,
                name="队长日常任务",
                account_id=1,
                group_id=1,
                trigger_type="interval",
                trigger_config='{"minutes": 30}',
                status=TaskStatus.ACTIVE,
                is_active=True,
            )
        )
        await db.commit()

    try:
        # 使用真实 activity_chuhai_lieyao 模板（默认 boat_marker=""，open_boat 为 reply_match_mode="direct_or_mention"）
        lieyao_tpl = _get_template_playbook("activity_chuhai_lieyao")
        for s in lieyao_tpl["steps"]:
            if s.get("delay_between_members"):
                s["delay_between_members"] = [0.0, 0.0]
            if s.get("wait_reply"):
                s["wait_reply"]["poll_interval_seconds"] = 0.05
                s["wait_reply"]["timeout_seconds"] = 1.0
        lieyao_pb_id = await _create_pb_from_dict(raw_factory, lieyao_tpl, bot_identifier="@xiuxian_bot")

        # ---- 7A（CR-CODE-07 原反例）：默认空 boat_marker，队长发 .出海猎妖 后 Bot 发纯文本非 Reply 无 @ 广播「大号 请发送 .自证」----
        bus_7a = _FakeTelegramGroupBus()
        bus_7a.register_account(1, 70001, "cap_user", "大号")
        bus_7a.register_account(2, 70002, "mem_user", "小号1")

        def on_send_7a(bus: _FakeTelegramGroupBus, acc_id: int, mid: int, text: str):
            if acc_id == 1 and text == ".出海猎妖":
                # 纯文本、非 Reply、无 @ 的同 Bot 同主题验证广播，无其他回执！
                bus.post_bot_message("大号 请发送 .自证 6688")

        bus_7a.on_send = on_send_7a
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda sess: asyncio.sleep(0, result=bus_7a.make_client(1 if sess == "c7_1" else 2)),
        )

        run_7a = await PlaybookExecutor().trigger_run(
            lieyao_pb_id, 1, raw_factory, enforce_rate_limit_check=True, wait_completion=True
        )
        assert run_7a is not None and run_7a.status == PlaybookRunStatus.HUMAN_PAUSED
        # 仅发出 .出海猎妖：绝不进入清理发 .散船，也绝不发任何 .自证 回复！
        assert [(a, t) for a, _, t in bus_7a.sent_log] == [(1, ".出海猎妖")]
        async with raw_factory() as db:
            acc1 = await db.get(Account, 1)
            acc2 = await db.get(Account, 2)
            t70 = await db.get(Task, 70)
            assert acc1.is_active is False
            assert t70.status == TaskStatus.PAUSED and t70.is_active is False
            assert acc2.is_active is True
        await _assert_all_locks_released(raw_factory)

        # 恢复队长账号以便继续验证 7B 与 7C
        async with raw_factory() as db:
            acc1 = await db.get(Account, 1)
            acc1.is_active = True
            await db.commit()

        # ---- 7B（绝不放宽普通成功匹配）：空 boat_marker + direct_or_mention 下，纯文本非 Reply 无 @ 普通广播「【路人船】出海猎妖发起成功」不得误判成功 ----
        bus_7b = _FakeTelegramGroupBus()
        bus_7b.register_account(1, 70001, "cap_user", "大号")

        def on_send_7b(bus: _FakeTelegramGroupBus, acc_id: int, mid: int, text: str):
            bus.post_bot_message("【路人船】出海猎妖发起成功，快来登船！")

        bus_7b.on_send = on_send_7b
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda _s: asyncio.sleep(0, result=bus_7b.make_client(1)),
        )
        res_7b = await MessageEngine().send_and_wait_reply(
            Account(id=1, owner_user_id=1, name="大号", session_data="c7_1", is_active=True, account_type=AccountType.USER),
            Group(id=1, owner_user_id=1, chat_id=-1001, name="修仙主群"),
            ".出海猎妖",
            bot_identifier="@xiuxian_bot",
            timeout_seconds=0.2,
            poll_interval_seconds=0.05,
            reply_match_mode="direct_or_mention",
            success_keywords=["出海猎妖", "发起"],
            human_verify_keywords=["自证", "验证码"],
        )
        assert res_7b.status == "timeout" and res_7b.success is False

        # ---- 7C（保留他船与 @他人 隔离）：配置 boat_marker="玄武号" 时，他船纯文本验证广播与 @他人 验证广播均不误停本方，随后本船直回正常成功 ----
        bus_7c = _FakeTelegramGroupBus()
        bus_7c.register_account(1, 70001, "cap_user", "大号")

        def on_send_7c(bus: _FakeTelegramGroupBus, acc_id: int, mid: int, text: str):
            # 先到两条他船/他人验证广播
            bus.post_bot_message("【白虎号】白虎道友 请发送 .自证 9999")
            bus.post_bot_message("@other_player 请发送 .自证 1111")
            # 随后到达本方直回成功
            bus.post_bot_message("【玄武号】出海猎妖发起成功，请登船", reply_to_msg_id=mid)

        bus_7c.on_send = on_send_7c
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda _s: asyncio.sleep(0, result=bus_7c.make_client(1)),
        )
        res_7c = await MessageEngine().send_and_wait_reply(
            Account(id=1, owner_user_id=1, name="大号", session_data="c7_1", is_active=True, account_type=AccountType.USER),
            Group(id=1, owner_user_id=1, chat_id=-1001, name="修仙主群"),
            ".出海猎妖",
            bot_identifier="@xiuxian_bot",
            timeout_seconds=1.0,
            poll_interval_seconds=0.05,
            reply_match_mode="direct_or_mention",
            ownership_match="玄武号",
            success_keywords=["出海猎妖", "发起"],
            human_verify_keywords=["自证", "验证码"],
        )
        assert res_7c.success is True and res_7c.status == "success"
        assert "玄武号" in (res_7c.bot_reply_text or "")
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_guxiu_mixia_real_bot_reply_and_fullwidth_join_count_e2e(monkeypatch):
    """回归：古修秘匣真实 Bot 召集/入局文案（非 Reply TextUrl + UTF-16 emoji 偏移 + 人数不足提示 + 全角括号（4/4））端到端 4 人流转。"""
    from telethon import types as tl_types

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
            db.add(AdminUser(id=1, username="admin_real", password_hash="x", is_active=True))
            db.add(Group(id=1, owner_user_id=1, chat_id=-1001, name="修仙主群", is_active=True))
            db.add_all(
                [
                    Account(
                        id=1,
                        owner_user_id=1,
                        name="秘匣大号",
                        session_data="real_s1",
                        is_active=True,
                        status=AccountStatus.ACTIVE,
                        tags_json='["大号"]',
                    ),
                    Account(
                        id=2,
                        owner_user_id=1,
                        name="秘匣道友2",
                        session_data="real_s2",
                        is_active=True,
                        status=AccountStatus.ACTIVE,
                        tags_json='["秘匣小号"]',
                    ),
                    Account(
                        id=3,
                        owner_user_id=1,
                        name="秘匣道友3",
                        session_data="real_s3",
                        is_active=True,
                        status=AccountStatus.ACTIVE,
                        tags_json='["秘匣小号"]',
                    ),
                    Account(
                        id=4,
                        owner_user_id=1,
                        name="秘匣道友4",
                        session_data="real_s4",
                        is_active=True,
                        status=AccountStatus.ACTIVE,
                        tags_json='["秘匣小号"]',
                    ),
                ]
            )
            await db.commit()

        mixia_tpl = _get_template_playbook("activity_guxiu_mixia")
        for s in mixia_tpl["steps"]:
            if s.get("delay_between_members"):
                s["delay_between_members"] = [0.0, 0.0]
            if s.get("wait_reply"):
                s["wait_reply"]["poll_interval_seconds"] = 0.05
            if s.get("type") == "wait":
                s["poll_interval_seconds"] = 0.05
                s["duration_seconds"] = 2.0
        mixia_pb_id = await _create_pb_from_dict(raw_factory, mixia_tpl, bot_identifier="@xiuxian_bot")

        bus = _FakeTelegramGroupBus()
        # 发起人无 Telegram username，模拟 Bot 通过 TextUrl(tg://user?id=80001) 显示 @hallopey
        bus.register_account(1, 80001, "", "主魂一号")
        bus.register_account(2, 80002, "mate2", "二号")
        bus.register_account(3, 80003, "mate3", "三号")
        bus.register_account(4, 80004, "mate4", "四号")

        session_to_acc = {f"real_s{i}": i for i in range(1, 5)}
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda sess: asyncio.sleep(0, result=bus.make_client(session_to_acc[sess])),
        )

        def _utf16_offset(full_text: str, needle: str) -> tuple[int, int]:
            idx = full_text.index(needle)
            off = len(full_text[:idx].encode("utf-16-le")) // 2
            length = len(needle.encode("utf-16-le")) // 2
            return off, length

        join_seq = {"n": 0}
        loot_seq = {"n": 0}

        def on_send_real(b: _FakeTelegramGroupBus, acc_id: int, mid: int, text: str):
            if text.startswith(".古修秘匣"):
                # 真实现场 Bot 召集回复（非 Reply + TextUrl + emoji + .请离 @道友 + 人数不足自动退还筹码）
                recruit_text = (
                    "🗝️ 【古修秘匣·召集】（灵石豪赌场（每人押 20,000 灵石））\n"
                    "@hallopey（今日 0/6） 在荒冢深处摸出一座流转禁纹的古修秘匣，正寻 3–4 位不同主魂道友 合力破禁！\n"
                    "60 秒内发 .共探秘匣 入局（满 4 人秒开，满 3 人发起人可 .破匣；集结中发起人可 .请离 @道友，人数不足自动退还筹码）。\n"
                    "每主魂每日限 6 局（打满不可再入）。当前入局（1/4）：@hallopey（今日 0/6）"
                )
                off, ln = _utf16_offset(recruit_text, "@hallopey")
                b.post_bot_message(
                    recruit_text,
                    reply_to_msg_id=None,
                    entities=[
                        tl_types.MessageEntityTextUrl(
                            offset=off, length=ln, url="tg://user?id=80001"
                        )
                    ],
                )
            elif text == ".共探秘匣":
                join_seq["n"] += 1
                uname = f"mate{acc_id}"
                cur = join_seq["n"] + 1
                if cur < 4:
                    join_text = (
                        f"🗝️ @{uname}（今日 0/6） 加入古修秘匣，集结中发起人可 .请离 @道友，人数不足自动退还筹码。\n"
                        f"当前入局（{cur}/4）"
                    )
                else:
                    # 4 人满员：全角括号（4/4）且单独拆一条「禁制轰开」验证全角 join_count="4" 能正确跳过 .破匣
                    join_text = f"🗝️ @{uname}（今日 0/6） 加入古修秘匣！当前入局（4/4）"
                off, ln = _utf16_offset(join_text, f"@{uname}")
                b.post_bot_message(
                    join_text,
                    reply_to_msg_id=None,
                    entities=[tl_types.MessageEntityMention(offset=off, length=ln)],
                )
                if cur == 4:
                    b.post_bot_message("🗝️ 【古修秘匣】4 人满员，禁制轰开，请 45 秒内 .分宝！")
            elif text == ".分宝":
                loot_seq["n"] += 1
                if loot_seq["n"] < 4:
                    b.post_bot_message("分宝已登记", reply_to_msg_id=mid)
                else:
                    b.post_bot_message("【古修秘匣】全员完成，和平分宝结算完成！")

        bus.on_send = on_send_real

        run = await PlaybookExecutor().trigger_run(
            mixia_pb_id, 1, raw_factory, enforce_rate_limit_check=True, wait_completion=True
        )
        assert run is not None and run.status == PlaybookRunStatus.COMPLETED
        assert [c for _, _, c in bus.sent_log if c == ".破匣"] == []
        assert [a for a, _, c in bus.sent_log if c == ".分宝"] == [1, 2, 3, 4]
        async with raw_factory() as db:
            steps = list(
                (await db.execute(select(PlaybookRunStep).where(PlaybookRunStep.run_id == run.id)))
                .scalars()
                .all()
            )
            by_id = {s.step_id: s.status for s in steps}
            assert by_id["open_box"] == PlaybookStepStatus.SUCCESS
            assert by_id["break_box"] == PlaybookStepStatus.SKIPPED
            assert by_id["wait_box_open"] == PlaybookStepStatus.SUCCESS
            assert by_id["wait_settle"] == PlaybookStepStatus.SUCCESS
        await _assert_all_locks_released(raw_factory)
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_ac12_real_engine_guxiu_multi_bot_placeholder_p1_pre_resolve_deadline_and_zero_db_session(
    monkeypatch,
):
    """AC12：预解析期取消/失锁/跨窗零发信 + 真实 PlaybookExecutor×MessageEngine 多分身古修秘匣 + 占位编辑同轮 P1 精确停号 + I/O 零 DB Session。"""
    from telethon import types as tl_types

    # ---- 子场景 A：预解析阶段取消 / 失锁 / 仅预解析耗时跨过 absolute_deadline -> 均 0 次发信且返回 aborted ----
    acc_pre = Account(
        id=1,
        owner_user_id=1,
        name="主号",
        session_data="pre_s1",
        is_active=True,
        account_type=AccountType.USER,
    )
    grp_pre = Group(id=1, owner_user_id=1, chat_id=-1001, name="修仙主群", is_active=True)

    # A1: 预解析期间 stop_event 置位 -> 0 发信
    stop_ev = asyncio.Event()
    sent_a1: list[str] = []

    class _PreCancelClient:
        def is_connected(self):
            return True

        async def disconnect(self):
            return None

        async def get_me(self):
            return SimpleNamespace(id=90001, username="u1")

        async def get_entity(self, target):
            if str(target) == "@slow_bot":
                stop_ev.set()
                return tl_types.User(id=9999, bot=True, username="slow_bot")
            return SimpleNamespace(id=-1001)

        async def get_messages(self, entity, limit=25, min_id=0):
            return [SimpleNamespace(id=100)]

        async def send_message(self, entity, content):
            sent_a1.append(content)
            return SimpleNamespace(id=101)

    monkeypatch.setattr(
        me_module.telethon_manager,
        "get_client",
        lambda _s: asyncio.sleep(0, result=_PreCancelClient()),
    )
    res_a1 = await MessageEngine().send_and_wait_reply(
        acc_pre,
        grp_pre,
        ".古修秘匣 20000",
        bot_identifier="@slow_bot",
        stop_event=stop_ev,
    )
    assert res_a1.success is False and res_a1.status == "aborted" and sent_a1 == []

    # A2: 预解析期间失锁（before_send_check 返回错误）-> 0 发信
    lock_lost = {"lost": False}
    sent_a2: list[str] = []

    class _PreLockLostClient(_PreCancelClient):
        async def get_entity(self, target):
            if str(target) == "@slow_bot":
                lock_lost["lost"] = True
                return tl_types.User(id=9999, bot=True, username="slow_bot")
            return SimpleNamespace(id=-1001)

        async def send_message(self, entity, content):
            sent_a2.append(content)
            return SimpleNamespace(id=101)

    async def _check_lock():
        return "独占锁已丢失" if lock_lost["lost"] else None

    monkeypatch.setattr(
        me_module.telethon_manager,
        "get_client",
        lambda _s: asyncio.sleep(0, result=_PreLockLostClient()),
    )
    res_a2 = await MessageEngine().send_and_wait_reply(
        acc_pre,
        grp_pre,
        ".古修秘匣 20000",
        bot_identifier="@slow_bot",
        before_send_check=_check_lock,
    )
    assert res_a2.success is False and res_a2.status == "aborted" and sent_a2 == []

    # A3: 仅预解析耗时跨过 absolute_deadline -> 0 发信
    clock_a3 = {"t": 100.0}
    sent_a3: list[str] = []

    class _PreDeadlineClient(_PreCancelClient):
        async def get_entity(self, target):
            if str(target) == "@slow_bot":
                clock_a3["t"] = 108.0  # 仅预解析就越过 deadline=105.0
                return tl_types.User(id=9999, bot=True, username="slow_bot")
            return SimpleNamespace(id=-1001)

        async def send_message(self, entity, content):
            sent_a3.append(content)
            return SimpleNamespace(id=101)

    monkeypatch.setattr(
        me_module.telethon_manager,
        "get_client",
        lambda _s: asyncio.sleep(0, result=_PreDeadlineClient()),
    )
    res_a3 = await MessageEngine().send_and_wait_reply(
        acc_pre,
        grp_pre,
        ".古修秘匣 20000",
        bot_identifier="@slow_bot",
        absolute_deadline=105.0,
        clock=lambda: clock_a3["t"],
    )
    assert res_a3.success is False and res_a3.status == "aborted" and sent_a3 == []

    # ---- 子场景 B & C：真实 PlaybookExecutor + 真实 MessageEngine + _TrackingSessionFactory ----
    engine, raw_factory = await _make_db()
    tracking_factory = _TrackingSessionFactory(raw_factory)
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
            db.add(AdminUser(id=1, username="admin_ac12", password_hash="x", is_active=True))
            db.add(Group(id=1, owner_user_id=1, chat_id=-1001, name="修仙主群", is_active=True))
            db.add_all(
                [
                    Account(
                        id=1,
                        owner_user_id=1,
                        name="秘匣大号",
                        session_data="ac12_s1",
                        is_active=True,
                        status=AccountStatus.ACTIVE,
                        tags_json='["大号"]',
                    ),
                    Account(
                        id=2,
                        owner_user_id=1,
                        name="秘匣道友2",
                        session_data="ac12_s2",
                        is_active=True,
                        status=AccountStatus.ACTIVE,
                        tags_json='["秘匣小号"]',
                    ),
                    Account(
                        id=3,
                        owner_user_id=1,
                        name="秘匣道友3",
                        session_data="ac12_s3",
                        is_active=True,
                        status=AccountStatus.ACTIVE,
                        tags_json='["秘匣小号"]',
                    ),
                ]
            )
            await db.commit()

        mixia_tpl = _get_template_playbook("activity_guxiu_mixia")
        for s in mixia_tpl["steps"]:
            if s.get("delay_between_members"):
                s["delay_between_members"] = [0.0, 0.0]
            if s.get("wait_reply"):
                s["wait_reply"]["poll_interval_seconds"] = 0.05
                s["wait_reply"]["timeout_seconds"] = 1.0
            if s.get("type") == "wait":
                s["poll_interval_seconds"] = 0.05
                s["duration_seconds"] = 1.0

        pb_id = await _create_pb_from_dict(
            raw_factory, mixia_tpl, bot_identifier="@hantianzun*_bot"
        )

        class _MultiBotBus:
            """支持多编号分身 Bot、占位编辑按 ID 重查并强制断言 I/O 期间零 DB Session 的真实传输总线。"""

            def __init__(self, *, trigger_placeholder_p1: bool = False):
                self.trigger_placeholder_p1 = trigger_placeholder_p1
                self.next_id = 100
                self.messages: list[dict[str, Any]] = []
                self.sent_log: list[tuple[int, int, str]] = []
                self.io_checks = 0
                self.placeholder_mid: int | None = None
                self.placeholder_edited = False
                self.profiles = {
                    1: (81001, "owner1", "大号"),
                    2: (81002, "mate2", "二号"),
                    3: (81003, "mate3", "三号"),
                }
                self.clones = [
                    tl_types.User(id=95014, bot=True, username="hantianzun14_bot"),
                    tl_types.User(id=95016, bot=True, username="hantianzun16_bot"),
                ]
                self.impostor_user = tl_types.User(
                    id=95099, bot=False, username="hantianzun99_bot"
                )
                self.clone_idx = 0
                self.join_n = 0
                self.loot_n = 0

            def _assert_zero_db_session(self):
                self.io_checks += 1
                assert tracking_factory.active_sessions == 0, (
                    f"Telegram I/O 期间不得持有活跃 DB Session，当前={tracking_factory.active_sessions}"
                )

            def post_msg(self, sender_obj, text, *, reply_to_msg_id=None, entities=None):
                self.next_id += 1
                mid = self.next_id
                self.messages.append(
                    {
                        "id": mid,
                        "sender": sender_obj,
                        "sender_id": sender_obj.id,
                        "text": text,
                        "reply_to_msg_id": reply_to_msg_id,
                        "entities": list(entities or []),
                        "date": datetime.now(timezone.utc),
                    }
                )
                return mid

            def _next_clone(self):
                c = self.clones[self.clone_idx % len(self.clones)]
                self.clone_idx += 1
                return c

            def _on_user_send(self, acc_id: int, mid: int, content: str):
                # 先插入一条非 Bot 冒充者的混淆失败消息，确认被强类型门禁拒收
                self.post_msg(
                    self.impostor_user,
                    "失败：冒充者干扰文案",
                    reply_to_msg_id=mid,
                )
                clone = self._next_clone()
                if content.startswith(".古修秘匣"):
                    self.post_msg(
                        clone,
                        "🗝️ 【古修秘匣·召集】@owner1 发起成功，当前入局（1/4）",
                        reply_to_msg_id=mid,
                    )
                elif content == ".共探秘匣":
                    self.join_n += 1
                    if self.trigger_placeholder_p1 and acc_id == 2:
                        # 账号 2 先收到占位消息，下一轮按 ID 刷新时原地编辑为成功并同轮出现 P1 反挂机
                        self.placeholder_mid = self.post_msg(
                            clone,
                            "正在推演禁纹，请稍候...",
                            reply_to_msg_id=mid,
                        )
                    else:
                        self.post_msg(
                            clone,
                            f"🗝️ 加入古修秘匣成功，当前入局（{self.join_n + 1}/4）",
                            reply_to_msg_id=mid,
                        )
                elif content == ".破匣":
                    self.post_msg(
                        clone,
                        "【古修秘匣】破匣成功，禁制轰开！请 .分宝",
                        reply_to_msg_id=mid,
                    )
                elif content == ".分宝":
                    self.loot_n += 1
                    self.post_msg(clone, "分宝已登记", reply_to_msg_id=mid)
                    if self.loot_n >= 3:
                        self.post_msg(clone, "【古修秘匣】和平分宝结算完成！")

            def make_client(self, acc_id: int):
                bus = self
                tg_uid, uname, fname = bus.profiles[acc_id]

                class _Client:
                    def __init__(self):
                        self.connected = True

                    def is_connected(self):
                        return self.connected

                    async def disconnect(self):
                        self.connected = False

                    async def get_me(self):
                        bus._assert_zero_db_session()
                        return SimpleNamespace(id=tg_uid, username=uname, first_name=fname)

                    async def get_entity(self, target):
                        bus._assert_zero_db_session()
                        return SimpleNamespace(id=-1001)

                    async def send_message(self, entity, content):
                        bus._assert_zero_db_session()
                        bus.next_id += 1
                        mid = bus.next_id
                        bus.messages.append(
                            {
                                "id": mid,
                                "sender": tl_types.User(id=tg_uid, bot=False, username=uname),
                                "sender_id": tg_uid,
                                "text": content,
                                "reply_to_msg_id": None,
                                "entities": [],
                                "date": datetime.now(timezone.utc),
                            }
                        )
                        bus.sent_log.append((acc_id, mid, content))
                        bus._on_user_send(acc_id, mid, content)
                        return SimpleNamespace(id=mid)

                    def _to_msg_obj(self, m: dict[str, Any]):
                        reply_to = (
                            SimpleNamespace(reply_to_msg_id=m["reply_to_msg_id"], reply_to_top_id=None)
                            if m["reply_to_msg_id"] is not None
                            else None
                        )
                        return SimpleNamespace(
                            id=m["id"],
                            out=(m["sender_id"] == tg_uid),
                            from_id=tl_types.PeerUser(user_id=m["sender_id"]),
                            sender=m["sender"],
                            sender_id=m["sender_id"],
                            raw_text=m["text"],
                            date=m["date"],
                            reply_to=reply_to,
                            entities=m["entities"],
                        )

                    async def get_messages(self, entity, ids=None, limit=30, min_id=0, reverse=False):
                        bus._assert_zero_db_session()
                        if ids is not None and isinstance(ids, (list, tuple, set)):
                            if (
                                bus.trigger_placeholder_p1
                                and bus.placeholder_mid in ids
                                and not bus.placeholder_edited
                            ):
                                bus.placeholder_edited = True
                                for row in bus.messages:
                                    if row["id"] == bus.placeholder_mid:
                                        row["text"] = "🗝️ 加入古修秘匣成功，当前入局（2/4）"
                                # 同轮注入本方 P1 反挂机广播，验证压倒占位编辑成功并精确停账号 2
                                bus.post_msg(
                                    bus.clones[1],
                                    "秘匣道友2 请发送 .自证 5566",
                                    reply_to_msg_id=None,
                                )
                            id_set = set(ids)
                            return [self._to_msg_obj(m) for m in bus.messages if m["id"] in id_set]
                        rows = [m for m in bus.messages if m["id"] > (min_id or 0)]
                        rows.sort(key=lambda r: r["id"], reverse=not reverse)
                        return [self._to_msg_obj(m) for m in rows[:limit]]

                return _Client()

        # 子场景 B：多分身 @hantianzun*_bot 轮流回复完成 3 人古修秘匣全流程 + 零 DB Session
        bus_ok = _MultiBotBus(trigger_placeholder_p1=False)
        sess_map = {"ac12_s1": 1, "ac12_s2": 2, "ac12_s3": 3}
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda sess: asyncio.sleep(0, result=bus_ok.make_client(sess_map[sess])),
        )
        run_ok = await PlaybookExecutor().trigger_run(
            pb_id, 1, tracking_factory, enforce_rate_limit_check=True, wait_completion=True
        )
        assert run_ok is not None and run_ok.status == PlaybookRunStatus.COMPLETED
        assert bus_ok.io_checks > 0
        await _assert_all_locks_released(raw_factory)

        # 子场景 C：占位编辑为成功与同轮 P1 反挂机并存 -> HUMAN_PAUSED 且精确停账号 2，绝不发 .自证
        bus_hv = _MultiBotBus(trigger_placeholder_p1=True)
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda sess: asyncio.sleep(0, result=bus_hv.make_client(sess_map[sess])),
        )
        run_hv = await PlaybookExecutor().trigger_run(
            pb_id, 1, tracking_factory, enforce_rate_limit_check=True, wait_completion=True
        )
        assert run_hv is not None and run_hv.status == PlaybookRunStatus.HUMAN_PAUSED
        assert bus_hv.io_checks > 0
        assert all(".自证" not in txt for _, _, txt in bus_hv.sent_log)
        async with raw_factory() as db:
            a1 = await db.get(Account, 1)
            a2 = await db.get(Account, 2)
            a3 = await db.get(Account, 3)
            assert a1.is_active is True
            assert a2.is_active is False  # 精确停发信触发账号 2
            assert a3.is_active is True
        await _assert_all_locks_released(raw_factory)
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_lieyao_real_bot_transcript_and_default_early_exit(monkeypatch):
    """回归校验 activity_chuhai_lieyao 模板对接真实游戏 Bot 文案（含打满提示、分离起锚、双返航标题与默认空 marker 早停）。"""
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

    async with raw_factory() as db:
        db.add(AdminUser(id=1, username="admin1", password_hash="x", is_active=True))
        db.add(Group(id=1, owner_user_id=1, chat_id=-1001, name="修仙主群", is_active=True))
        db.add_all(
            [
                Account(id=1, owner_user_id=1, name="船长", session_data="real_s1", is_active=True, status=AccountStatus.ACTIVE, tags_json='["大号"]'),
                Account(id=2, owner_user_id=1, name="船员1", session_data="real_s2", is_active=True, status=AccountStatus.ACTIVE, tags_json='["猎妖小号"]'),
            ]
        )
        await db.commit()

    def _speed_up_template(tpl: dict[str, Any]) -> dict[str, Any]:
        for s in tpl["steps"]:
            if s.get("delay_between_members"):
                s["delay_between_members"] = [0.0, 0.0]
            if s.get("wait_reply"):
                s["wait_reply"]["poll_interval_seconds"] = 0.05
            if s.get("type") == "wait":
                s["poll_interval_seconds"] = 0.05
                s["duration_seconds"] = min(float(s.get("duration_seconds") or 5), 5.0)
            if s.get("type") == "loop":
                for sub in s["steps"]:
                    if sub.get("delay_between_members"):
                        sub["delay_between_members"] = [0.0, 0.0]
                    if sub.get("wait_reply"):
                        sub["wait_reply"]["poll_interval_seconds"] = 0.05
                    if sub.get("type") == "wait":
                        sub["poll_interval_seconds"] = 0.05
                        sub["duration_seconds"] = min(float(sub.get("duration_seconds") or 5), 5.0)
        return tpl

    try:
        lieyao_tpl = _speed_up_template(_get_template_playbook("activity_chuhai_lieyao"))
        pb_id = await _create_pb_from_dict(raw_factory, lieyao_tpl, bot_identifier="@xiuxian_bot")
        sess_map = {"real_s1": 1, "real_s2": 2}

        # 子场景 A：2人完整3日真实 Bot 文案（含开船直回带「打满不可再入」、起锚直回与第1日广播分离、【猎妖船·返航】标题）
        bus_a = _FakeTelegramGroupBus()
        bus_a.register_account(1, 80001, "cap_real", "船长")
        bus_a.register_account(2, 80002, "crew_real", "船员1")
        st_a = {"day": 1, "sea_cnt": 0, "act_cnt": 0, "scouted_days": set()}

        def on_send_a(bus: _FakeTelegramGroupBus, acc_id: int, mid: int, text: str):
            if text == ".出海猎妖":
                # 真实直回附带「打满不可再入」说明，open_boat 绝不能误判为失败
                bus.post_bot_message(
                    "【猎妖船】@cap_real（本周 3/5）发起猎妖船，招募船员！120 秒内发 .登船 加入（2-5 人，同一主魂只能上一人）。"
                    "本船不会自动发车，人齐后须由船长发 .起锚 出海。每主魂每周 5 次有奖（打满不可再入，请合理分配）。",
                    reply_to_msg_id=mid,
                )
            elif text == ".登船":
                bus.post_bot_message(
                    "@crew_real 登船（2/5，本周 3/5）。船长可发 .起锚 出海，或 .请离 @道友。",
                    reply_to_msg_id=mid,
                )
            elif text == ".起锚":
                # 真实流程：先直回「起锚！」，再独立广播第1日选海域
                bus.post_bot_message("起锚！", reply_to_msg_id=mid)
                bus.post_bot_message(
                    "【猎妖船】第1日，选海域：.航向 近海 / 暗礁 / 外海（30 秒，船长定平票）"
                )
            elif text.startswith(".航向 "):
                bus.post_bot_message("你投了【外海】。", reply_to_msg_id=mid)
                st_a["sea_cnt"] += 1
                if st_a["sea_cnt"] == 2:
                    st_a["sea_cnt"] = 0
                    if st_a["day"] == 1:
                        bus.post_bot_message(
                            "【猎妖船】第1日 · 外海 征兆：罗盘乱转，船底传来闷响！45 秒内各自应对：.出手 / .护船 / .探路 / .祭符"
                        )
                    elif st_a["day"] == 2:
                        bus.post_bot_message(
                            "【猎妖船】第2日 · 外海 征兆：雾气渐浓，远方似有暗影。45 秒内各自应对：.出手 / .护船 / .探路 / .祭符"
                        )
                    else:
                        bus.post_bot_message(
                            "【猎妖船】第3日 · 外海 征兆：暗流翻涌。45 秒内各自应对：.出手 / .护船 / .探路 / .祭符"
                        )
            elif text == ".探路" and acc_id == 1 and st_a["day"] not in st_a["scouted_days"]:
                st_a["scouted_days"].add(st_a["day"])
                if st_a["day"] == 2:
                    bus.post_bot_message("你攀上桅杆看清了：是【雾锁暗礁】，宜由同伴继续探路避险。", reply_to_msg_id=mid)
                else:
                    bus.post_bot_message("你攀上桅杆看清了：是【墨蛟翻船】，巨浪扑面而来！", reply_to_msg_id=mid)
            elif text in (".护船", ".出手", ".探路"):
                bus.post_bot_message(f"你选择【{text.lstrip('.')}】。", reply_to_msg_id=mid)
                st_a["act_cnt"] += 1
                need = 2
                if st_a["act_cnt"] == need:
                    st_a["act_cnt"] = 0
                    st_a["day"] += 1
                    if st_a["day"] <= 3:
                        bus.post_bot_message(
                            f"【猎妖船】第{st_a['day']}日，选海域：.航向 近海 / 暗礁 / 外海（30 秒，船长定平票）"
                        )
                    else:
                        bus.post_bot_message("三日已满，扬帆返航。")
                        bus.post_bot_message("【猎妖船·返航】本次航程满载而归，奖励已发放！")

        bus_a.on_send = on_send_a
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda sess: asyncio.sleep(0, result=bus_a.make_client(sess_map[sess])),
        )
        run_a = await PlaybookExecutor().trigger_run(
            pb_id, 1, raw_factory, enforce_rate_limit_check=True, wait_completion=True
        )
        assert run_a is not None and run_a.status == PlaybookRunStatus.COMPLETED
        assert [a for a, _, t in bus_a.sent_log if t == ".航向 外海"] == [1, 2, 1, 2, 1, 2]
        # 第2日：船长先探路(1)，随后全员(1,2)按雾锁暗礁发 .探路；第3日：船长探路(1)
        assert [a for a, _, t in bus_a.sent_log if t == ".探路"] == [1, 1, 2, 1]
        # 第1日：全员(1,2)特殊护船；第3日：全员(1,2)按墨蛟翻船发 .护船
        assert [a for a, _, t in bus_a.sent_log if t == ".护船"] == [1, 2, 1, 2]
        await _assert_all_locks_released(raw_factory)

        # 子场景 B：默认 boat_marker="" 时，第2日等选海域收到【猎妖船·返航】提前沉船广播应触发早停而非死等超时
        bus_b = _FakeTelegramGroupBus()
        bus_b.register_account(1, 80001, "cap_real", "船长")
        bus_b.register_account(2, 80002, "crew_real", "船员1")
        st_b = {"sea_cnt": 0, "act_cnt": 0}

        def on_send_b(bus: _FakeTelegramGroupBus, acc_id: int, mid: int, text: str):
            if text == ".出海猎妖":
                bus.post_bot_message("【猎妖船】@cap_real 发起猎妖船，招募船员！", reply_to_msg_id=mid)
            elif text == ".登船":
                bus.post_bot_message("@crew_real 登船（2/5，本周 4/5）。", reply_to_msg_id=mid)
            elif text == ".起锚":
                bus.post_bot_message("起锚！", reply_to_msg_id=mid)
                bus.post_bot_message("【猎妖船】第1日，选海域：.航向 近海 / 暗礁 / 外海")
            elif text.startswith(".航向 "):
                bus.post_bot_message("你投了【外海】。", reply_to_msg_id=mid)
                st_b["sea_cnt"] += 1
                if st_b["sea_cnt"] == 2:
                    bus.post_bot_message("【猎妖船】第1日 · 外海 征兆：罗盘乱转，船底传来闷响！各自应对")
            elif text == ".护船":
                bus.post_bot_message("你选择【护船】。", reply_to_msg_id=mid)
                st_b["act_cnt"] += 1
                if st_b["act_cnt"] == 2:
                    bus.post_bot_message("【猎妖船·返航】遭遇毁灭风暴，船毁提前返航！")

        bus_b.on_send = on_send_b
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda sess: asyncio.sleep(0, result=bus_b.make_client(sess_map[sess])),
        )
        run_b = await PlaybookExecutor().trigger_run(
            pb_id, 1, raw_factory, enforce_rate_limit_check=True, wait_completion=True
        )
        assert run_b is not None and run_b.status == PlaybookRunStatus.COMPLETED
        ctx_b = json.loads(run_b.context_vars_json)
        assert ctx_b.get("ended_early_reason")
        assert sum(1 for _, _, t in bus_b.sent_log if t == ".航向 外海") == 2
        await _assert_all_locks_released(raw_factory)

        # 子场景 C：队员登船直回命中「打满/不可再入」失败关键词 -> 集结失败并执行 .散船
        bus_c = _FakeTelegramGroupBus()
        bus_c.register_account(1, 80001, "cap_real", "船长")
        bus_c.register_account(2, 80002, "crew_real", "船员1")

        def on_send_c(bus: _FakeTelegramGroupBus, acc_id: int, mid: int, text: str):
            if text == ".出海猎妖":
                bus.post_bot_message("【猎妖船】@cap_real 发起猎妖船，招募船员！", reply_to_msg_id=mid)
            elif text == ".登船":
                bus.post_bot_message("本周猎妖次数已打满，不可再入！", reply_to_msg_id=mid)

        bus_c.on_send = on_send_c
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda sess: asyncio.sleep(0, result=bus_c.make_client(sess_map[sess])),
        )
        run_c = await PlaybookExecutor().trigger_run(
            pb_id, 1, raw_factory, enforce_rate_limit_check=True, wait_completion=True
        )
        assert run_c is not None and run_c.status == PlaybookRunStatus.FAILED
        assert [(a, t) for a, _, t in bus_c.sent_log] == [(1, ".出海猎妖"), (2, ".登船"), (1, ".散船")]
        await _assert_all_locks_released(raw_factory)

        # 子场景 D/E（CR-01）：船长 .出海猎妖 直回打满拒绝（带标题与无标题均须立即按失败词拒绝，且严禁发 .登船 / .起锚）
        for reject_reply in (
            "【猎妖船】本周猎妖次数已打满，不可再入！",
            "本周猎妖次数已打满，不可再入！",
        ):
            bus_reject = _FakeTelegramGroupBus()
            bus_reject.register_account(1, 80001, "cap_real", "船长")
            bus_reject.register_account(2, 80002, "crew_real", "船员1")

            def _make_on_send_reject(msg_text: str):
                def _on_send(bus: _FakeTelegramGroupBus, acc_id: int, mid: int, text: str):
                    if text == ".出海猎妖":
                        bus.post_bot_message(msg_text, reply_to_msg_id=mid)
                return _on_send

            bus_reject.on_send = _make_on_send_reject(reject_reply)
            monkeypatch.setattr(
                me_module.telethon_manager,
                "get_client",
                lambda sess, _b=bus_reject: asyncio.sleep(0, result=_b.make_client(sess_map[sess])),
            )
            run_reject = await PlaybookExecutor().trigger_run(
                pb_id, 1, raw_factory, enforce_rate_limit_check=True, wait_completion=True
            )
            assert run_reject is not None and run_reject.status == PlaybookRunStatus.FAILED
            sent_cmds = [t for _, _, t in bus_reject.sent_log]
            assert ".出海猎妖" in sent_cmds
            assert ".登船" not in sent_cmds and ".起锚" not in sent_cmds
            async with raw_factory() as db:
                st_rows = list(
                    (await db.execute(select(PlaybookRunStep).where(PlaybookRunStep.run_id == run_reject.id)))
                    .scalars()
                    .all()
                )
                open_step = [s for s in st_rows if s.step_id == "open_boat"]
                assert len(open_step) == 1 and open_step[0].status == PlaybookStepStatus.FAILED
                assert "命中失败关键词" in (open_step[0].error_message or "")
            await _assert_all_locks_released(raw_factory)
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_guxiu_mixia_four_players_skip_break_box_and_under_four_executes_e2e(
    monkeypatch,
):
    """端到端回归：古修秘匣实际满 4 人（含参与人数已满/仅秘匣已开/仅开启分宝/括号带空白（ 4 / 4 ））跳过 .破匣；
    实际 3 人局及 4 人编队降级为 3 人局仍正常执行 1 次 .破匣，且宽泛“已满”不误判成功。
    """
    from app.services.regex_matcher import evaluate_reply_text, validate_regex_pattern

    # 1. 静态核对模板配置、正则合法性与边界匹配（空文本/空白括号/外部满桌防误判）
    mixia_raw = _get_template_playbook("activity_guxiu_mixia")
    join_step = next(s for s in mixia_raw["steps"] if s["id"] == "members_join")
    join_wr = join_step["wait_reply"]
    validate_regex_pattern(join_wr["extract_vars"]["join_count"])
    assert "秘匣已开" in join_wr["success_keywords"]
    assert "开启分宝" in join_wr["success_keywords"]
    assert "已满" not in join_wr["success_keywords"]
    assert "已满" not in join_wr["failure_keywords"]
    assert "桌位已满" in join_wr["failure_keywords"]
    assert "无法加入" in join_wr["failure_keywords"]

    empty_eval = evaluate_reply_text(
        "",
        extract_vars=join_wr["extract_vars"],
        success_keywords=join_wr["success_keywords"],
        failure_keywords=join_wr["failure_keywords"],
        quota_exhausted_keywords=join_wr["quota_exhausted_keywords"],
        quota_exhausted_regex=join_wr["quota_exhausted_regex"],
    )
    assert empty_eval["matched_status"] == "no_match"
    assert empty_eval["extracted_vars"] == {}

    spaced_eval = evaluate_reply_text(
        "入局成功（ 4 / 4 ）",
        extract_vars=join_wr["extract_vars"],
        success_keywords=join_wr["success_keywords"],
        failure_keywords=join_wr["failure_keywords"],
        quota_exhausted_keywords=join_wr["quota_exhausted_keywords"],
        quota_exhausted_regex=join_wr["quota_exhausted_regex"],
    )
    assert spaced_eval["matched_status"] == "success"
    assert spaced_eval["extracted_vars"].get("join_count") == "4"

    # R1：含“加入”字样的满桌拒入原样本及无“加入”外部满桌提示均须直接判 failure（防误判入局拉高人数错跳破匣）
    orig_table_full_eval = evaluate_reply_text(
        "当前桌位已满，无法加入本局",
        extract_vars=join_wr["extract_vars"],
        success_keywords=join_wr["success_keywords"],
        failure_keywords=join_wr["failure_keywords"],
        quota_exhausted_keywords=join_wr["quota_exhausted_keywords"],
        quota_exhausted_regex=join_wr["quota_exhausted_regex"],
    )
    assert orig_table_full_eval["matched_status"] == "failure"
    assert orig_table_full_eval["extracted_vars"] == {}

    external_full_eval = evaluate_reply_text(
        "当前桌位已满，无法参与本局",
        extract_vars=join_wr["extract_vars"],
        success_keywords=join_wr["success_keywords"],
        failure_keywords=join_wr["failure_keywords"],
        quota_exhausted_keywords=join_wr["quota_exhausted_keywords"],
        quota_exhausted_regex=join_wr["quota_exhausted_regex"],
    )
    assert external_full_eval["matched_status"] == "failure"
    assert external_full_eval["extracted_vars"] == {}

    # 正常第 4 人“参与人数已满”自动开匣与额度打满带“无法加入”均不受新失败短语误伤
    normal_fourth_full_eval = evaluate_reply_text(
        "你已加入共探秘匣（4/4），参与人数已满，禁制轰开，开启分宝！",
        extract_vars=join_wr["extract_vars"],
        success_keywords=join_wr["success_keywords"],
        failure_keywords=join_wr["failure_keywords"],
        quota_exhausted_keywords=join_wr["quota_exhausted_keywords"],
        quota_exhausted_regex=join_wr["quota_exhausted_regex"],
    )
    assert normal_fourth_full_eval["matched_status"] == "success"
    assert normal_fourth_full_eval["extracted_vars"].get("join_count") == "4"
    assert normal_fourth_full_eval["extracted_vars"].get("box_opened") == "禁制轰开"

    quota_with_cannot_join = evaluate_reply_text(
        "你的主魂今日古修秘匣已打满(10/10 局)，无法加入",
        extract_vars=join_wr["extract_vars"],
        success_keywords=join_wr["success_keywords"],
        failure_keywords=join_wr["failure_keywords"],
        quota_exhausted_keywords=join_wr["quota_exhausted_keywords"],
        quota_exhausted_regex=join_wr["quota_exhausted_regex"],
    )
    assert quota_with_cannot_join["matched_status"] == "quota_exhausted"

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
            db.add(AdminUser(id=1, username="admin_mixia_4p", password_hash="x"))
            db.add(Group(id=1, owner_user_id=1, chat_id=-10099, name="古修4人测试群", is_active=True))
            db.add_all(
                [
                    Account(
                        id=1,
                        owner_user_id=1,
                        name="秘匣大号",
                        session_data="m4p_s1",
                        is_active=True,
                        status=AccountStatus.ACTIVE,
                        tags_json='["大号"]',
                    ),
                    Account(
                        id=2,
                        owner_user_id=1,
                        name="秘匣小号1",
                        session_data="m4p_s2",
                        is_active=True,
                        status=AccountStatus.ACTIVE,
                        tags_json='["秘匣小号"]',
                    ),
                    Account(
                        id=3,
                        owner_user_id=1,
                        name="秘匣小号2",
                        session_data="m4p_s3",
                        is_active=True,
                        status=AccountStatus.ACTIVE,
                        tags_json='["秘匣小号"]',
                    ),
                    Account(
                        id=4,
                        owner_user_id=1,
                        name="秘匣小号3",
                        session_data="m4p_s4",
                        is_active=True,
                        status=AccountStatus.ACTIVE,
                        tags_json='["秘匣小号"]',
                    ),
                ]
            )
            await db.commit()

        mixia_tpl = _get_template_playbook("activity_guxiu_mixia")
        for s in mixia_tpl["steps"]:
            if s.get("delay_between_members"):
                s["delay_between_members"] = [0.0, 0.0]
            if s.get("pre_send_delay_seconds") is not None:
                s["pre_send_delay_seconds"] = 0.0
            if s.get("wait_reply"):
                s["wait_reply"]["poll_interval_seconds"] = 0.05
                s["wait_reply"]["timeout_seconds"] = 2.0
            if s.get("type") == "wait":
                s["poll_interval_seconds"] = 0.05
                s["duration_seconds"] = 2.0
        mixia_pb_id = await _create_pb_from_dict(
            raw_factory, mixia_tpl, bot_identifier="@xiuxian_bot"
        )

        sess_map = {f"m4p_s{i}": i for i in range(1, 5)}

        async def _run_scenario(mode: str, *, active_account_ids: list[int]):
            # 切换第 4 号可用状态以覆盖纯 3 人配置 vs 4 人编队
            async with raw_factory() as db:
                for aid in range(1, 5):
                    acc = await db.get(Account, aid)
                    acc.is_active = aid in active_account_ids
                await db.commit()

            bus = _FakeTelegramGroupBus()
            bus.register_account(1, 90001, "lead1", "秘匣大号")
            bus.register_account(2, 90002, "mem2", "秘匣小号1")
            bus.register_account(3, 90003, "mem3", "秘匣小号2")
            bus.register_account(4, 90004, "mem4", "秘匣小号3")

            monkeypatch.setattr(
                me_module.telethon_manager,
                "get_client",
                lambda sess, _b=bus: asyncio.sleep(0, result=_b.make_client(sess_map[sess])),
            )

            join_ok_cnt = {"n": 0}
            loot_cnt = {"n": 0}
            expected_loot_total = len(active_account_ids) - (
                1
                if mode in ("four_degraded_to_three", "four_rejected_table_full_to_three")
                else 0
            )

            def _on_send(b: _FakeTelegramGroupBus, acc_id: int, mid: int, text: str):
                if text.startswith(".古修秘匣"):
                    b.post_bot_message("古修秘匣已发起押注 20000（1/4）", reply_to_msg_id=mid)
                elif text == ".共探秘匣":
                    if mode == "four_degraded_to_three" and acc_id == 4:
                        b.post_bot_message("正在冷却中，暂时无法入局", reply_to_msg_id=mid)
                        return
                    if mode == "four_rejected_table_full_to_three" and acc_id == 4:
                        # R1：第 4 人收到“当前桌位已满，无法加入本局”拒入（无开匣或 4/4 信号），不得被误判入局
                        b.post_bot_message("当前桌位已满，无法加入本局", reply_to_msg_id=mid)
                        return
                    join_ok_cnt["n"] += 1
                    cur = join_ok_cnt["n"] + 1
                    if cur < 4:
                        b.post_bot_message(f"你已加入共探秘匣（{cur}/4）", reply_to_msg_id=mid)
                        return
                    # 第 4 人成功入局的不同真实 Bot 文案分支
                    if mode == "four_full_auto_open":
                        b.post_bot_message(
                            "你已加入共探秘匣（4/4），参与人数已满，禁制轰开，开启分宝！",
                            reply_to_msg_id=mid,
                        )
                    elif mode == "four_only_mixia_yikai_broadcast":
                        # 仅广播“秘匣已开”（不含入局/共探/加入//4/禁制轰开），验证补齐后的 success_keywords 与广播放行
                        b.post_bot_message("【古修秘匣】秘匣已开，速来领赏！", reply_to_msg_id=None)
                    elif mode == "four_only_kaiqi_fenbao":
                        # 仅直回“开启分宝”，不含其它成功词
                        b.post_bot_message("【古修秘匣】全员到齐，开启分宝！", reply_to_msg_id=mid)
                    elif mode == "four_spaced_join_count_split_open":
                        # 仅回带空白的（ 4 / 4 ），随后拆分一条广播开匣，验证 join_count="4" 与 wait_box_open 续接
                        b.post_bot_message("入局成功（ 4 / 4 ）", reply_to_msg_id=mid)
                        b.post_bot_message("【古修秘匣】秘匣已开，请 45 秒内 .分宝！", reply_to_msg_id=None)
                elif text == ".破匣":
                    b.post_bot_message("破匣成功，秘匣已开，请速分宝！", reply_to_msg_id=mid)
                elif text == ".分宝":
                    loot_cnt["n"] += 1
                    if loot_cnt["n"] < expected_loot_total:
                        b.post_bot_message("分宝已登记", reply_to_msg_id=mid)
                    else:
                        b.post_bot_message("【古修秘匣】和平分宝结算完成！")

            bus.on_send = _on_send
            run = await PlaybookExecutor().trigger_run(
                mixia_pb_id,
                1,
                raw_factory,
                enforce_rate_limit_check=True,
                wait_completion=True,
            )
            async with raw_factory() as db:
                steps = list(
                    (await db.execute(select(PlaybookRunStep).where(PlaybookRunStep.run_id == run.id)))
                    .scalars()
                    .all()
                )
            await _assert_all_locks_released(raw_factory)
            return run, bus.sent_log, {s.step_id: s.status for s in steps}

        # 场景 1~3：4 人满员且入局即带开匣词 -> 跳过 break_box 与 wait_box_open，0 次 .破匣，4 人 .分宝
        for mode in (
            "four_full_auto_open",
            "four_only_mixia_yikai_broadcast",
            "four_only_kaiqi_fenbao",
        ):
            run, sent_log, step_status = await _run_scenario(mode, active_account_ids=[1, 2, 3, 4])
            assert run is not None and run.status == PlaybookRunStatus.COMPLETED, mode
            assert [c for _, _, c in sent_log if c == ".破匣"] == [], mode
            assert [a for a, _, c in sent_log if c == ".分宝"] == [1, 2, 3, 4], mode
            assert step_status["break_box"] == PlaybookStepStatus.SKIPPED, mode
            assert step_status["wait_box_open"] == PlaybookStepStatus.SKIPPED, mode

        # 场景 4：4 人满员且返回带空白（ 4 / 4 ）+ 拆分广播 -> 跳过 break_box，wait_box_open 接管开匣，4 人 .分宝
        run4, sent4, st4 = await _run_scenario(
            "four_spaced_join_count_split_open", active_account_ids=[1, 2, 3, 4]
        )
        assert run4 is not None and run4.status == PlaybookRunStatus.COMPLETED
        assert [c for _, _, c in sent4 if c == ".破匣"] == []
        assert [a for a, _, c in sent4 if c == ".分宝"] == [1, 2, 3, 4]
        assert st4["break_box"] == PlaybookStepStatus.SKIPPED
        assert st4["wait_box_open"] == PlaybookStepStatus.SUCCESS

        # 场景 5：仅 3 人配置 -> 必须执行 1 次 .破匣，3 人 .分宝
        run5, sent5, st5 = await _run_scenario("three_players", active_account_ids=[1, 2, 3])
        assert run5 is not None and run5.status == PlaybookRunStatus.COMPLETED
        assert [(a, c) for a, _, c in sent5 if c == ".破匣"] == [(1, ".破匣")]
        assert [a for a, _, c in sent5 if c == ".分宝"] == [1, 2, 3]
        assert st5["break_box"] == PlaybookStepStatus.SUCCESS

        # 场景 6：4 人编队第 4 人冷却失败降级为实际 3 人局 -> 必须执行 1 次 .破匣，仅实际入局 3 人 .分宝
        run6, sent6, st6 = await _run_scenario(
            "four_degraded_to_three", active_account_ids=[1, 2, 3, 4]
        )
        assert run6 is not None and run6.status == PlaybookRunStatus.COMPLETED
        assert [(a, c) for a, _, c in sent6 if c == ".破匣"] == [(1, ".破匣")]
        assert [a for a, _, c in sent6 if c == ".分宝"] == [1, 2, 3]
        assert st6["break_box"] == PlaybookStepStatus.SUCCESS

        # 场景 7（R1 回归）：4 人编队第 4 人收到“当前桌位已满，无法加入本局”拒入且无开匣/4/4信号 -> 实际仅 3 人入局，必须由队长发 1 次 .破匣且仅 3 人 .分宝
        run7, sent7, st7 = await _run_scenario(
            "four_rejected_table_full_to_three", active_account_ids=[1, 2, 3, 4]
        )
        assert run7 is not None and run7.status == PlaybookRunStatus.COMPLETED
        assert [(a, c) for a, _, c in sent7 if c == ".破匣"] == [(1, ".破匣")]
        assert [a for a, _, c in sent7 if c == ".分宝"] == [1, 2, 3]
        assert st7["break_box"] == PlaybookStepStatus.SUCCESS
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_guxiu_mixia_real_online_fourth_join_auto_open_and_two_stage_e2e(
    monkeypatch,
):
    """端到端回归：基于真实线上 Bot 两段截图文案验证古修秘匣第 4 人齐聚自动开匣。

    覆盖点：
    1. 真实第 4 人直回 `@lostme02（今日 0/6）入局，4人齐聚！秘匣禁制轰然开启！` 及 `4 人齐聚`/`禁制轰然开启` 变体准确提取 `join_count="4"` 与 `box_opened`，且 `（今日 0/6）`/`（今日 4/6）`/`（今日 0/4）`/`（4/6）` 不误伤人数或额度；
    2. 4 自有号两段回复即时到达与消息 2（回复开桌消息且 @ 全桌 4 人）延迟到 `.分宝` 期间到达，均跳过 `.破匣` 且不误满足 `.分宝`；
    3. 3 自有号 + 1 路人满员（`active_players_count == 3`）时，凭 `join_count`/`box_opened` 准确跳过 `.破匣`；
    4. 仅 `4 人齐聚` + 拆分消息 2（回复开桌消息的 `禁制轰开` 公告）时，跳过 `.破匣` 并由 `wait_box_open` 顺利衔接 `.分宝`；
    5. 纯 3 人局与 4 人编队第 4 人冷却失败（含 `（今日 4/6）` 防误伤）仍正常由队长发 1 次 `.破匣` 并仅成功入局者 `.分宝`。
    """
    from app.services.regex_matcher import evaluate_reply_text, validate_regex_pattern

    real_msg_1 = "@lostme02（今日 0/6）入局，4人齐聚！秘匣禁制轰然开启！"
    real_msg_2 = (
        "@wendao01 @kedone01 @shellsa01 @lostme02\n"
        "💥【古修秘匣·禁制轰开！45 秒分赃修罗场】\n"
        "同桌修士：@wendao_01、@kedone01、@shellsa01、@lostme02\n"
        "匣中真宝：灵石 83,000 + 三级妖丹×48、四级妖丹×16\n"
        "🔥🔥【红光冲天·极品头奖现世！】匣心赫然躺着一件【银月狼首如意】！！\n\n"
        "⏳ 接下来 45 秒——全桌直接在群里敲指令飙戏（零私聊、零按钮）：\n"
        "• .分宝 ..."
    )

    # 1. 静态核对模板配置、正则合法性与真实文案/变体/防误伤边界
    mixia_raw = _get_template_playbook("activity_guxiu_mixia")
    join_step = next(s for s in mixia_raw["steps"] if s["id"] == "members_join")
    break_step = next(s for s in mixia_raw["steps"] if s["id"] == "break_box")
    wait_open_step = next(s for s in mixia_raw["steps"] if s["id"] == "wait_box_open")

    join_wr = join_step["wait_reply"]
    break_wr = break_step["wait_reply"]

    for pat in (
        join_wr["extract_vars"]["join_count"],
        join_wr["extract_vars"]["box_opened"],
        break_wr["extract_vars"]["box_opened"],
        wait_open_step["extract_vars"]["box_opened"],
    ):
        validate_regex_pattern(pat)

    assert "人齐聚" in join_wr["success_keywords"]
    assert "禁制轰然开启" in join_wr["success_keywords"]
    assert "禁制轰然开启" in join_wr["allow_broadcast_keywords"]
    assert "禁制轰然开启" in break_wr["allow_broadcast_keywords"]
    assert "禁制轰然开启" in wait_open_step["keywords"]

    def _eval_join(text: str):
        return evaluate_reply_text(
            text,
            extract_vars=join_wr["extract_vars"],
            success_keywords=join_wr["success_keywords"],
            failure_keywords=join_wr["failure_keywords"],
            quota_exhausted_keywords=join_wr["quota_exhausted_keywords"],
            quota_exhausted_regex=join_wr["quota_exhausted_regex"],
        )

    # 真实线上第 4 人直回
    ev_real = _eval_join(real_msg_1)
    assert ev_real["matched_status"] == "success"
    assert ev_real["extracted_vars"].get("join_count") == "4"
    assert ev_real["extracted_vars"].get("box_opened") == "秘匣禁制轰然开启"

    # 空格变体 `4 人齐聚` + 短词 `禁制轰然开启`
    ev_spaced_variant = _eval_join("@lostme02（今日 0/6）入局，4 人齐聚！禁制轰然开启！")
    assert ev_spaced_variant["matched_status"] == "success"
    assert ev_spaced_variant["extracted_vars"].get("join_count") == "4"
    assert ev_spaced_variant["extracted_vars"].get("box_opened") == "禁制轰然开启"

    # 仅含 `4人齐聚`（不含 `入局` 或开匣词）仍能判成功并提取 `join_count="4"`
    ev_only_renqiju = _eval_join("4人齐聚！")
    assert ev_only_renqiju["matched_status"] == "success"
    assert ev_only_renqiju["extracted_vars"].get("join_count") == "4"
    assert "box_opened" not in ev_only_renqiju["extracted_vars"]

    # 仅含 `秘匣禁制轰然开启`（不含 `入局`）仍能判成功并提取 `box_opened`
    ev_only_opened = _eval_join("秘匣禁制轰然开启！")
    assert ev_only_opened["matched_status"] == "success"
    assert ev_only_opened["extracted_vars"].get("box_opened") == "秘匣禁制轰然开启"

    # 兼容既有 `(4/4)` / `(3/4)` 与全角空白格式
    assert _eval_join("入局成功(4/4)")["extracted_vars"].get("join_count") == "4"
    assert _eval_join("入局成功（3/4）")["extracted_vars"].get("join_count") == "3"

    # 防误伤：`（今日 0/6）`、`（今日 4/6）`、`（今日 0/4）`、`（4/6）` 绝不误提取同桌人数或误判次数打满
    for safe_text in (
        "@kedone01（今日 0/6）入局，等待其他道友",
        "@shellsa01（今日 4/6）入局，等待其他道友",
        "@shellsa01（今日 0/4）入局，等待其他道友",
        "@shellsa01（4/6）入局，等待其他道友",
    ):
        ev_safe = _eval_join(safe_text)
        assert ev_safe["matched_status"] == "success", safe_text
        assert "join_count" not in ev_safe["extracted_vars"], safe_text
        assert "box_opened" not in ev_safe["extracted_vars"], safe_text

    # 核对 break_box 与 wait_box_open 对真实消息 2 与 `秘匣禁制轰然开启` 的提取
    ev_break = evaluate_reply_text(
        "破匣成功！秘匣禁制轰然开启！",
        extract_vars=break_wr["extract_vars"],
        failure_keywords=break_wr["failure_keywords"],
    )
    assert ev_break["matched_status"] == "success"
    assert ev_break["extracted_vars"].get("box_opened") == "秘匣禁制轰然开启"

    ev_wait_msg2 = evaluate_reply_text(
        real_msg_2,
        extract_vars=wait_open_step["extract_vars"],
        success_keywords=wait_open_step["keywords"],
    )
    assert ev_wait_msg2["matched_status"] == "success"
    assert ev_wait_msg2["extracted_vars"].get("box_opened") == "禁制轰开"

    # 2. 端到端全链路测试（真实 PlaybookExecutor + 真实 MessageEngine + _FakeTelegramGroupBus）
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
            db.add(AdminUser(id=1, username="admin_mixia_real", password_hash="x"))
            db.add(Group(id=1, owner_user_id=1, chat_id=-10088, name="古修真实文案测试群", is_active=True))
            db.add_all(
                [
                    Account(
                        id=1,
                        owner_user_id=1,
                        name="问道大号",
                        session_data="mreal_s1",
                        is_active=True,
                        status=AccountStatus.ACTIVE,
                        tags_json='["大号"]',
                    ),
                    Account(
                        id=2,
                        owner_user_id=1,
                        name="小号一",
                        session_data="mreal_s2",
                        is_active=True,
                        status=AccountStatus.ACTIVE,
                        tags_json='["秘匣小号"]',
                    ),
                    Account(
                        id=3,
                        owner_user_id=1,
                        name="小号二",
                        session_data="mreal_s3",
                        is_active=True,
                        status=AccountStatus.ACTIVE,
                        tags_json='["秘匣小号"]',
                    ),
                    Account(
                        id=4,
                        owner_user_id=1,
                        name="小号三",
                        session_data="mreal_s4",
                        is_active=True,
                        status=AccountStatus.ACTIVE,
                        tags_json='["秘匣小号"]',
                    ),
                ]
            )
            await db.commit()

        mixia_tpl = _get_template_playbook("activity_guxiu_mixia")
        for s in mixia_tpl["steps"]:
            if s.get("delay_between_members"):
                s["delay_between_members"] = [0.0, 0.0]
            if s.get("pre_send_delay_seconds") is not None:
                s["pre_send_delay_seconds"] = 0.0
            if s.get("wait_reply"):
                s["wait_reply"]["poll_interval_seconds"] = 0.05
                s["wait_reply"]["timeout_seconds"] = 2.0
            if s.get("type") == "wait":
                s["poll_interval_seconds"] = 0.05
                s["duration_seconds"] = 2.0
        mixia_pb_id = await _create_pb_from_dict(
            raw_factory, mixia_tpl, bot_identifier="@xiuxian_bot"
        )

        sess_map = {f"mreal_s{i}": i for i in range(1, 5)}

        async def _run_real_scenario(mode: str, *, active_account_ids: list[int]):
            async with raw_factory() as db:
                for aid in range(1, 5):
                    acc = await db.get(Account, aid)
                    acc.is_active = aid in active_account_ids
                await db.commit()

            bus = _FakeTelegramGroupBus()
            bus.register_account(1, 91001, "wendao01", "问道大号")
            bus.register_account(2, 91002, "kedone01", "小号一")
            bus.register_account(3, 91003, "shellsa01", "小号二")
            bus.register_account(4, 91004, "lostme02", "小号三")

            monkeypatch.setattr(
                me_module.telethon_manager,
                "get_client",
                lambda sess, _b=bus: asyncio.sleep(0, result=_b.make_client(sess_map[sess])),
            )

            state = {
                "open_msg_id": None,
                "join_ok_cnt": 0,
                "loot_cnt": 0,
                "delayed_leader_loot_mid": None,
                "delayed_leader_polls": 0,
            }
            expected_loot_total = len(active_account_ids) - (
                1 if mode == "four_team_fourth_cooldown_with_today_4_6" else 0
            )

            def _on_send(b: _FakeTelegramGroupBus, acc_id: int, mid: int, text: str):
                if text.startswith(".古修秘匣"):
                    state["open_msg_id"] = mid
                    b.post_bot_message(
                        "@wendao01（今日 0/6）发起古修秘匣，押注 20000，等待道友 .共探秘匣！",
                        reply_to_msg_id=mid,
                    )
                elif text == ".共探秘匣":
                    if mode == "four_team_fourth_cooldown_with_today_4_6" and acc_id == 4:
                        b.post_bot_message("正在冷却中，暂时无法入局", reply_to_msg_id=mid)
                        return
                    state["join_ok_cnt"] += 1
                    uname = bus.user_profiles[acc_id][1]
                    if mode == "three_own_plus_passerby_real_fourth":
                        # 3 自有号 + 1 路人：第 2 名自有成员即凑满 4 人触发自动开匣
                        if state["join_ok_cnt"] == 1:
                            b.post_bot_message(
                                f"@{uname}（今日 0/6）入局，当前已凑 3 人！",
                                reply_to_msg_id=mid,
                            )
                        else:
                            b.post_bot_message(
                                f"@{uname}（今日 0/6）入局，4人齐聚！秘匣禁制轰然开启！",
                                reply_to_msg_id=mid,
                            )
                            b.post_bot_message(real_msg_2, reply_to_msg_id=state["open_msg_id"])
                        return

                    if mode == "three_players_real_quota":
                        b.post_bot_message(
                            f"@{uname}（今日 0/6）入局，等待道友共探秘匣！",
                            reply_to_msg_id=mid,
                        )
                        return

                    if mode == "four_team_fourth_cooldown_with_today_4_6":
                        # 刻意使用（今日 4/6），验证不会被误提取为 join_count="4"
                        b.post_bot_message(
                            f"@{uname}（今日 4/6）入局，等待更多道友！",
                            reply_to_msg_id=mid,
                        )
                        return

                    # 4 自有号场景
                    if state["join_ok_cnt"] < 3:
                        b.post_bot_message(
                            f"@{uname}（今日 0/6）入局，当前 {state['join_ok_cnt'] + 1}/4 人！",
                            reply_to_msg_id=mid,
                        )
                        return

                    if mode == "four_real_two_msgs_immediate":
                        b.post_bot_message(real_msg_1, reply_to_msg_id=mid)
                        b.post_bot_message(real_msg_2, reply_to_msg_id=state["open_msg_id"])
                    elif mode == "four_real_msg2_delayed_during_share_loot":
                        # 仅发消息 1，消息 2 延迟到队长发 .分宝 之后再到达
                        b.post_bot_message(real_msg_1, reply_to_msg_id=mid)
                    elif mode == "four_real_only_renqiju_then_split_msg2":
                        # 第 4 人直回仅含 `4 人齐聚`（不含开匣词），开匣公告通过回复开桌消息的消息 2 拆分下发
                        b.post_bot_message(
                            "@lostme02（今日 0/6）入局，4 人齐聚！",
                            reply_to_msg_id=mid,
                        )
                        b.post_bot_message(real_msg_2, reply_to_msg_id=state["open_msg_id"])
                elif text == ".破匣":
                    b.post_bot_message("破匣成功！秘匣禁制轰然开启！", reply_to_msg_id=mid)
                elif text == ".分宝":
                    state["loot_cnt"] += 1
                    if mode == "four_real_msg2_delayed_during_share_loot" and acc_id == 1:
                        # 队长发出 .分宝 后，迟到的消息 2（回复开桌消息且 @ 全桌 4 人）先到达，真实分宝回复下一轮询才到达
                        state["delayed_leader_loot_mid"] = mid
                        b.post_bot_message(real_msg_2, reply_to_msg_id=state["open_msg_id"])
                        return
                    if state["loot_cnt"] < expected_loot_total:
                        b.post_bot_message("分宝已登记", reply_to_msg_id=mid)
                    else:
                        b.post_bot_message("【古修秘匣】和平分宝结算完成！")

            def _on_get_messages(b: _FakeTelegramGroupBus, viewer_acc_id: int, _min_id: int):
                if (
                    mode == "four_real_msg2_delayed_during_share_loot"
                    and viewer_acc_id == 1
                    and state["delayed_leader_loot_mid"] is not None
                ):
                    state["delayed_leader_polls"] += 1
                    # 首轮轮询仅可见迟到的消息 2；第 2 轮轮询补发真实 `.分宝` 直回，证明消息 2 未误消费 `.分宝`
                    if state["delayed_leader_polls"] == 2:
                        b.post_bot_message(
                            "分宝已登记",
                            reply_to_msg_id=state["delayed_leader_loot_mid"],
                        )

            bus.on_send = _on_send
            bus.on_get_messages = _on_get_messages
            run = await PlaybookExecutor().trigger_run(
                mixia_pb_id,
                1,
                raw_factory,
                enforce_rate_limit_check=True,
                wait_completion=True,
            )
            async with raw_factory() as db:
                steps = list(
                    (await db.execute(select(PlaybookRunStep).where(PlaybookRunStep.run_id == run.id)))
                    .scalars()
                    .all()
                )
            await _assert_all_locks_released(raw_factory)
            return run, bus.sent_log, steps, state

        # 场景 A：4 自有号 + 真实两段回复即时到达 -> 0 次 .破匣，跳过 break_box & wait_box_open，全员 4 人 .分宝
        run_a, sent_a, steps_a, _ = await _run_real_scenario(
            "four_real_two_msgs_immediate", active_account_ids=[1, 2, 3, 4]
        )
        st_a = {s.step_id: s.status for s in steps_a}
        assert run_a is not None and run_a.status == PlaybookRunStatus.COMPLETED
        assert [c for _, _, c in sent_a if c == ".破匣"] == []
        assert [a for a, _, c in sent_a if c == ".分宝"] == [1, 2, 3, 4]
        assert st_a["break_box"] == PlaybookStepStatus.SKIPPED
        assert st_a["wait_box_open"] == PlaybookStepStatus.SKIPPED

        # 场景 B：4 自有号 + 真实消息 2 延迟到队长发 .分宝 后才到达 -> 消息 2 不误满足 .分宝，等待真实回复后 4 人完成
        run_b, sent_b, steps_b, state_b = await _run_real_scenario(
            "four_real_msg2_delayed_during_share_loot", active_account_ids=[1, 2, 3, 4]
        )
        st_b = {s.step_id: s.status for s in steps_b}
        assert run_b is not None and run_b.status == PlaybookRunStatus.COMPLETED
        assert [c for _, _, c in sent_b if c == ".破匣"] == []
        assert [a for a, _, c in sent_b if c == ".分宝"] == [1, 2, 3, 4]
        assert st_b["break_box"] == PlaybookStepStatus.SKIPPED
        assert st_b["wait_box_open"] == PlaybookStepStatus.SKIPPED
        assert state_b["delayed_leader_polls"] >= 2
        leader_share_steps = [
            s for s in steps_b if s.step_id == "share_loot" and s.account_id == 1
        ]
        assert len(leader_share_steps) == 1
        assert leader_share_steps[0].bot_reply_text == "分宝已登记"

        # 场景 C：3 自有号 + 1 路人凑满 4 人（active_players_count == 3）-> 绝不误发 .破匣，3 自有号正常 .分宝
        run_c, sent_c, steps_c, _ = await _run_real_scenario(
            "three_own_plus_passerby_real_fourth", active_account_ids=[1, 2, 3]
        )
        st_c = {s.step_id: s.status for s in steps_c}
        assert run_c is not None and run_c.status == PlaybookRunStatus.COMPLETED
        assert [c for _, _, c in sent_c if c == ".破匣"] == []
        assert [a for a, _, c in sent_c if c == ".分宝"] == [1, 2, 3]
        assert st_c["break_box"] == PlaybookStepStatus.SKIPPED
        assert st_c["wait_box_open"] == PlaybookStepStatus.SKIPPED

        # 场景 D：仅 `4 人齐聚` + 拆分消息 2（回复开桌消息的 `禁制轰开` 公告）-> 跳过 .破匣，wait_box_open 顺利衔接 4 人 .分宝
        run_d, sent_d, steps_d, _ = await _run_real_scenario(
            "four_real_only_renqiju_then_split_msg2", active_account_ids=[1, 2, 3, 4]
        )
        st_d = {s.step_id: s.status for s in steps_d}
        assert run_d is not None and run_d.status == PlaybookRunStatus.COMPLETED
        assert [c for _, _, c in sent_d if c == ".破匣"] == []
        assert [a for a, _, c in sent_d if c == ".分宝"] == [1, 2, 3, 4]
        assert st_d["break_box"] == PlaybookStepStatus.SKIPPED
        assert st_d["wait_box_open"] == PlaybookStepStatus.SUCCESS

        # 场景 E：纯 3 人局（带 `（今日 0/6）`）-> 队长发 1 次 .破匣，3 人 .分宝
        run_e, sent_e, steps_e, _ = await _run_real_scenario(
            "three_players_real_quota", active_account_ids=[1, 2, 3]
        )
        st_e = {s.step_id: s.status for s in steps_e}
        assert run_e is not None and run_e.status == PlaybookRunStatus.COMPLETED
        assert [(a, c) for a, _, c in sent_e if c == ".破匣"] == [(1, ".破匣")]
        assert [a for a, _, c in sent_e if c == ".分宝"] == [1, 2, 3]
        assert st_e["break_box"] == PlaybookStepStatus.SUCCESS
        assert st_e["wait_box_open"] == PlaybookStepStatus.SKIPPED

        # 场景 F：4 人编队带 `（今日 4/6）` 且第 4 人冷却失败 -> `4/6` 不误触发跳过，队长发 1 次 .破匣，仅前 3 人 .分宝
        run_f, sent_f, steps_f, _ = await _run_real_scenario(
            "four_team_fourth_cooldown_with_today_4_6", active_account_ids=[1, 2, 3, 4]
        )
        st_f = {s.step_id: s.status for s in steps_f}
        assert run_f is not None and run_f.status == PlaybookRunStatus.COMPLETED
        assert [(a, c) for a, _, c in sent_f if c == ".破匣"] == [(1, ".破匣")]
        assert [a for a, _, c in sent_f if c == ".分宝"] == [1, 2, 3]
        assert st_f["break_box"] == PlaybookStepStatus.SUCCESS
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_lieyao_ship_only_pack_consistency_delays_and_import_roundtrip(monkeypatch):
    """校验出海猎妖优化延迟、5人满编截止窗预算，以及独立命令集 JSON 与主模板一致性和导入导出往返。"""
    from app.schemas.command_set import CommandSetBundleV1

    only_pack_path = (
        Path(__file__).resolve().parent.parent
        / "docs"
        / "command-sets"
        / "lieyao-ship-only.v1.json"
    )
    assert only_pack_path.is_file(), f"缺少独立命令集文件: {only_pack_path}"

    full_raw = _load_template_bundle()
    only_raw = json.loads(only_pack_path.read_text(encoding="utf-8"))

    # 1) 独立包顶层规范与默认群名/Bot 约定校验
    assert only_raw["schema_version"] == "1.0"
    assert only_raw["defaults"]["group_name"] == "修仙"
    assert only_raw["defaults"]["bot_identifier"] == "hantianzun*_bot"
    assert only_raw["defaults"]["normalize_dot_prefix"] is True
    assert only_raw["defaults"]["human_verify_keywords"] == ["自证", "验证码", "举报机器人"]
    assert only_raw["tasks"] == []
    assert len(only_raw["playbooks"]) == 1

    # 2) 与主模板 activity_chuhai_lieyao 全字段严格一致，且双文件均通过严格 Schema 校验
    pb_only = only_raw["playbooks"][0]
    pb_full = _get_template_playbook("activity_chuhai_lieyao")
    assert pb_only["code"] == "activity_chuhai_lieyao"
    assert pb_only == pb_full

    only_bundle = CommandSetBundleV1.model_validate(only_raw)
    full_bundle = CommandSetBundleV1.model_validate(full_raw)
    assert len(only_bundle.playbooks) == 1
    assert any(pb.code == "activity_chuhai_lieyao" for pb in full_bundle.playbooks)

    # 3) 校验 4 处成员间随机延迟值、2 处公告轮询、开船号目标组 crew_all 及 5 人满编截止窗最大延迟预算
    top_steps = {s["id"]: s for s in pb_only["steps"]}
    loop_steps = {s["id"]: s for s in top_steps["voyage_days"]["steps"]}

    assert top_steps["members_board"]["delay_between_members"] == [0.8, 1.5]
    assert loop_steps["wait_day_start"]["poll_interval_seconds"] == 0.5
    assert loop_steps["choose_sea"]["delay_between_members"] == [0.3, 0.8]
    assert loop_steps["wait_omen"]["poll_interval_seconds"] == 0.5
    assert loop_steps["special_guard"]["delay_between_members"] == [0.4, 1.0]
    assert loop_steps["members_action"]["target_group"] == "crew_all"
    assert loop_steps["members_action"]["delay_between_members"] == [0.4, 1.0]

    # 5人满编（1队长+4小号）最大成员间隔总耗时须严格留足截止窗余量
    max_members = int(pb_only["roles"]["members"]["selector"]["limit"])
    max_crew = int(pb_only["roles"]["leader"]["selector"]["limit"]) + max_members
    assert max_members == 4 and max_crew == 5
    # members_board: 4名小号（3段间隔，最大 4.5s）<< 120s 集结窗
    assert (max_members - 1) * top_steps["members_board"]["delay_between_members"][1] <= 5.0
    # choose_sea: 5人全员（4段间隔，最大 3.2s）< 30s 选海域窗，至少保留 26s 供 5 次发信回执与公告迟读
    sea_window = loop_steps["choose_sea"]["batch_timeout_seconds"]
    assert sea_window == 30
    assert (max_crew - 1) * loop_steps["choose_sea"]["delay_between_members"][1] <= sea_window - 26.0
    # special_guard: 5人全员（4段间隔，最大 4.0s）< 45s 征兆窗，至少保留 41s
    guard_window = loop_steps["special_guard"]["batch_timeout_seconds"]
    assert guard_window == 45
    assert (max_crew - 1) * loop_steps["special_guard"]["delay_between_members"][1] <= guard_window - 41.0
    # members_action: 5人全员含开船号（4段间隔，最大 4.0s）< 45s 征兆窗（同窗含船长 .探路），至少保留 41s
    action_window = loop_steps["members_action"]["batch_timeout_seconds"]
    assert action_window == 45
    assert (max_crew - 1) * loop_steps["members_action"]["delay_between_members"][1] <= action_window - 41.0

    # 4) 静态限流容量核算为总峰值 39 / 船长单账号峰值 11（默认 account=15 与 11 放行，10 阻断）
    cap_default = PlaybookService.estimate_rate_capacity(
        pb_only["roles"],
        pb_only["steps"],
        vars_map=pb_only["vars"],
        group_rate_limit=40,
        global_rate_limit=40,
        account_rate_limit=15,
        rate_window_seconds=60,
    )
    assert cap_default.estimated_peak_group_messages == 39
    assert cap_default.estimated_peak_account_messages == 11
    assert cap_default.is_sufficient is True

    cap_acc_10 = PlaybookService.estimate_rate_capacity(
        pb_only["roles"],
        pb_only["steps"],
        vars_map=pb_only["vars"],
        group_rate_limit=40,
        global_rate_limit=40,
        account_rate_limit=10,
        rate_window_seconds=60,
    )
    assert cap_acc_10.estimated_peak_group_messages == 39
    assert cap_acc_10.estimated_peak_account_messages == 11
    assert cap_acc_10.is_sufficient is False

    # 5) 通过 FastAPI /api/command-sets/import (dry_run + apply + 幂等更新) 与 /export 实测解析导入
    engine, raw_factory = await _make_db()
    monkeypatch.setattr(
        "app.services.playbook_service.add_playbook_job",
        lambda pb: asyncio.sleep(0, result=True),
    )
    monkeypatch.setattr(
        "app.services.playbook_service.remove_playbook_job",
        lambda pid: asyncio.sleep(0, result=True),
    )
    async with raw_factory() as db:
        db.add(AdminUser(id=1, username="admin1", password_hash="x", is_active=True))
        db.add(Group(id=1, owner_user_id=1, chat_id=-1001, name="修仙", is_active=True))
        await db.commit()

    admin_user = AdminUser(id=1, username="admin1", password_hash="x", is_active=True)

    async def _override_get_db():
        async with raw_factory() as session:
            yield session

    app.dependency_overrides[get_db] = _override_get_db
    app.dependency_overrides[get_current_admin_user] = lambda: admin_user
    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://testserver"
        ) as client:
            # dry_run 预览：返回新增 1 个剧本且数据库零写入
            resp_dry = await client.post(
                "/api/command-sets/import",
                params={"dry_run": "true"},
                json=only_raw,
            )
            assert resp_dry.status_code == 200
            dry_body = resp_dry.json()
            assert dry_body["success"] is True
            assert dry_body["data"]["playbooks_created"] == 1
            assert dry_body["data"]["tasks_created"] == 0
            async with raw_factory() as db:
                assert list((await db.execute(select(Playbook))).scalars().all()) == []

            # 正式导入 apply：继承 defaults.group_name="修仙" 与 bot_identifier="hantianzun*_bot"
            resp_apply = await client.post(
                "/api/command-sets/import",
                params={"dry_run": "false"},
                json=only_raw,
            )
            assert resp_apply.status_code == 200
            apply_body = resp_apply.json()
            assert apply_body["success"] is True
            assert apply_body["data"]["playbooks_created"] == 1
            assert apply_body["data"]["playbooks_updated"] == 0

            # 再次导入应识别为 update（幂等覆盖更新，不重复新建）
            resp_reapply = await client.post(
                "/api/command-sets/import",
                params={"dry_run": "false"},
                json=only_raw,
            )
            assert resp_reapply.status_code == 200
            reapply_body = resp_reapply.json()
            assert reapply_body["success"] is True
            assert reapply_body["data"]["playbooks_created"] == 0
            assert reapply_body["data"]["playbooks_updated"] == 1

            # 导出回读校验群组、Bot 与 4 处延迟保真
            resp_exp = await client.get("/api/command-sets/export")
            assert resp_exp.status_code == 200
            exp_pbs = resp_exp.json()["data"]["playbooks"]
            assert len(exp_pbs) == 1
            exp_lieyao = exp_pbs[0]
            assert exp_lieyao["code"] == "activity_chuhai_lieyao"
            assert exp_lieyao["group_id"] == 1
            assert exp_lieyao["group_name"] == "修仙"
            assert exp_lieyao["bot_identifier"] == "hantianzun*_bot"
            exp_top = {s["id"]: s for s in exp_lieyao["steps"]}
            exp_loop = {s["id"]: s for s in exp_top["voyage_days"]["steps"]}
            assert exp_top["members_board"]["delay_between_members"] == [0.8, 1.5]
            assert exp_loop["wait_day_start"]["poll_interval_seconds"] == 0.5
            assert exp_loop["choose_sea"]["delay_between_members"] == [0.3, 0.8]
            assert exp_loop["wait_omen"]["poll_interval_seconds"] == 0.5
            assert exp_loop["special_guard"]["delay_between_members"] == [0.4, 1.0]
            assert exp_loop["members_action"]["target_group"] == "crew_all"
            assert exp_loop["members_action"]["delay_between_members"] == [0.4, 1.0]

            # 6) AC07 / CR-02：preserve 模式重导新版猎妖船独立包：
            # 预置全部不同于模板的本地名称、群、Bot、定时、leader/members 账号选择及旧说明/旧步骤，
            # 重导后逐项断言本地配置完整保留且步骤与说明确实升级。
            async with raw_factory() as db:
                db.add(Group(id=2, owner_user_id=1, chat_id=-1002, name="本地猎妖私群", is_active=True))
                await db.flush()
                pb_row = (
                    await db.execute(
                        select(Playbook).where(Playbook.code == "activity_chuhai_lieyao")
                    )
                ).scalar_one()
                pb_row.name = "自定义猎妖定时船"
                pb_row.group_id = 2
                pb_row.bot_identifier = "@my_custom_lieyao_bot"
                pb_row.trigger_type = "cron"
                pb_row.trigger_config = json.dumps({"hour": 20, "minute": 30})
                pb_row.description = "旧版猎妖说明：队员发处理命令，峰值36条"
                custom_roles = json.loads(pb_row.roles_json)
                custom_roles["leader"]["selector"] = {"mode": "explicit", "account_ids": [101]}
                custom_roles["members"]["selector"] = {
                    "mode": "explicit",
                    "account_ids": [102, 103, 104, 105],
                }
                pb_row.roles_json = json.dumps(custom_roles, ensure_ascii=False)
                old_steps = json.loads(pb_row.steps_json)
                next(s for s in old_steps if s["id"] == "members_board")["delay_between_members"] = [2.0, 4.5]
                old_loop = next(s for s in old_steps if s["id"] == "voyage_days")["steps"]
                next(s for s in old_loop if s["id"] == "wait_day_start")["poll_interval_seconds"] = 1.0
                next(s for s in old_loop if s["id"] == "choose_sea")["delay_between_members"] = [1.2, 2.5]
                next(s for s in old_loop if s["id"] == "wait_omen")["poll_interval_seconds"] = 1.0
                next(s for s in old_loop if s["id"] == "special_guard")["delay_between_members"] = [1.5, 3.0]
                next(s for s in old_loop if s["id"] == "members_action")["target_group"] = "crew_members"
                next(s for s in old_loop if s["id"] == "members_action")["delay_between_members"] = [1.5, 3.0]
                pb_row.steps_json = json.dumps(old_steps, ensure_ascii=False)
                await db.commit()

            resp_preserve = await client.post(
                "/api/command-sets/import",
                params={"dry_run": "false", "conflict_mode": "preserve"},
                json=only_raw,
            )
            assert resp_preserve.status_code == 200
            assert resp_preserve.json()["success"] is True
            async with raw_factory() as db:
                pb_after = (
                    await db.execute(
                        select(Playbook).where(Playbook.code == "activity_chuhai_lieyao")
                    )
                ).scalar_one()
                # 本地自定义全部保留
                assert pb_after.name == "自定义猎妖定时船"
                assert pb_after.group_id == 2
                assert pb_after.bot_identifier == "@my_custom_lieyao_bot"
                assert pb_after.trigger_type == "cron"
                assert json.loads(pb_after.trigger_config) == {"hour": 20, "minute": 30}
                roles_after = json.loads(pb_after.roles_json)
                assert roles_after["leader"]["selector"] == {"mode": "explicit", "account_ids": [101]}
                assert roles_after["members"]["selector"] == {
                    "mode": "explicit",
                    "account_ids": [102, 103, 104, 105],
                }
                # 模板步骤与说明均已确实升级
                upgraded_steps = json.loads(pb_after.steps_json)
                upgraded_top = {s["id"]: s for s in upgraded_steps}
                upgraded_loop = {s["id"]: s for s in upgraded_top["voyage_days"]["steps"]}
                assert upgraded_top["members_board"]["delay_between_members"] == [0.8, 1.5]
                assert upgraded_loop["wait_day_start"]["poll_interval_seconds"] == 0.5
                assert upgraded_loop["choose_sea"]["delay_between_members"] == [0.3, 0.8]
                assert upgraded_loop["wait_omen"]["poll_interval_seconds"] == 0.5
                assert upgraded_loop["special_guard"]["delay_between_members"] == [0.4, 1.0]
                assert upgraded_loop["members_action"]["target_group"] == "crew_all"
                assert upgraded_loop["members_action"]["delay_between_members"] == [0.4, 1.0]
                assert pb_after.description == pb_only["description"]
                assert "峰值39条" in pb_after.description and "全员含开船号" in pb_after.description
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()


def test_all_command_set_packs_parity_json_bot_and_tightened_delays():
    """AC06：核验全仓 8 份命令集 JSON 与主模板逐字段一致、符合 [json-bot] 约定，并校验 R05 收紧后的多账号延迟。"""
    from app.schemas.command_set import CommandSetBundleV1

    cmd_dir = Path(__file__).resolve().parent.parent / "docs" / "command-sets"
    main_path = cmd_dir / "fanren-xiuxian-template.v1.json"
    main_raw = json.loads(main_path.read_text(encoding="utf-8"))
    CommandSetBundleV1.model_validate(main_raw)
    main_by_code = {pb["code"]: pb for pb in main_raw["playbooks"]}

    json_files = sorted(cmd_dir.glob("*.json"))
    assert len(json_files) == 8
    for jf in json_files:
        raw = json.loads(jf.read_text(encoding="utf-8"))
        CommandSetBundleV1.model_validate(raw)
        assert raw["defaults"]["group_name"] == "修仙", f"{jf.name} group_name mismatch"
        assert raw["defaults"]["bot_identifier"] == "hantianzun*_bot", f"{jf.name} bot_identifier mismatch"
        if jf.name != main_path.name:
            for pb in raw["playbooks"]:
                assert pb == main_by_code[pb["code"]], f"{jf.name} diverged from main template on {pb['code']}"

    def _step(code: str, dotted: str) -> dict[str, Any]:
        cur = main_by_code[code]["steps"]
        for idx, part in enumerate(dotted.split(".")):
            found = next(s for s in cur if s["id"] == part)
            if idx == len(dotted.split(".")) - 1:
                return found
            cur = found["steps"]
        raise AssertionError(dotted)

    assert _step("activity_guxiu_mixia", "members_join")["delay_between_members"] == [0.8, 1.5]
    assert _step("activity_guxiu_mixia", "wait_box_open")["poll_interval_seconds"] == 0.5
    assert _step("activity_guxiu_mixia", "share_loot")["delay_between_members"] == [0.5, 1.2]

    assert _step("dungeon_yuejing_night", "members_join")["delay_between_members"] == [0.8, 1.5]
    assert _step("dungeon_yuejing_night", "visit_loop.send_visit")["delay_between_members"] == [0.6, 1.2]
    assert _step("dungeon_yuejing_night", "send_palace_challenge")["delay_between_members"] == [0.6, 1.2]
    assert _step("dungeon_yuejing_night", "boss_loop.send_boss_action")["delay_between_members"] == [0.6, 1.2]

    assert _step("dungeon_cangkun_dongfu", "members_join")["delay_between_members"] == [0.8, 1.5]
    assert _step("dungeon_cangkun_dongfu", "act4_core_vote")["delay_between_members"] == [0.6, 1.2]
    assert _step("dungeon_cangkun_dongfu", "act4_rest_vote")["delay_between_members"] == [0.6, 1.2]

    assert _step("dungeon_tianlan_caoyuan", "members_join")["delay_between_members"] == [0.8, 1.5]
    assert _step("dungeon_tianlan_caoyuan", "shrine_loop.vote_shrine")["delay_between_members"] == [0.6, 1.2]
    assert _step("dungeon_tianlan_caoyuan", "beast_loop.members_beast_action")["delay_between_members"] == [0.6, 1.2]
    assert _step("dungeon_tianlan_caoyuan", "beast_loop.party_beast_action")["delay_between_members"] == [0.6, 1.2]

    assert _step("dungeon_luoyun_mipu", "members_join")["delay_between_members"] == [0.8, 1.5]
    for code in (
        "dungeon_xutiandian",
        "dungeon_xiaojigong",
        "dungeon_kunwushan",
        "dungeon_zhuimogu",
        "dungeon_xueseshilian",
    ):
        assert _step(code, "members_join")["delay_between_members"] == [0.8, 1.5]

