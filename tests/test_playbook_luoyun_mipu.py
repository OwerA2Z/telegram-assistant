import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timezone
import importlib
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Optional

import httpx
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from telethon.tl.types import PeerUser

from app.core.config import get_settings
from app.core.security import get_current_admin_user
from app.db.base import Base, register_models
from app.db.session import get_db
from app.main import app
from app.models.account import Account, AccountStatus, AccountType
from app.models.admin_user import AdminUser
from app.models.group import Group
from app.models.playbook import Playbook
from app.models.playbook_quota_cooldown import PlaybookQuotaCooldown
from app.models.playbook_run import PlaybookRunStatus
from app.models.playbook_run_step import PlaybookRunStep
from app.schemas.command_set import CommandSetBundleV1
from app.services.playbook_service import PlaybookService
from app.services.regex_matcher import evaluate_reply_text
from app.workers.playbook_executor import PlaybookExecutor

me_module = importlib.import_module("app.services.message_engine")
pe_module = importlib.import_module("app.workers.playbook_executor")

REPO_ROOT = Path(__file__).resolve().parents[1]
FULL_TEMPLATE_PATH = (
    REPO_ROOT / "docs" / "command-sets" / "fanren-xiuxian-template.v1.json"
)
ONLY_PACK_PATH = (
    REPO_ROOT / "docs" / "command-sets" / "luoyun-mipu-only.v1.json"
)
ANALYSIS_DOC_PATH = (
    REPO_ROOT / "docs" / "analysis" / "luoyun-mipu-dungeon-analysis.md"
)

# ==============================================================================
# 真实群聊双实录原文常量（实录一：5/5人 1-1-1；实录二：3/5人 掌天瓶 3-3-3）
# ==============================================================================

REAL_OPEN_REPLY_5P = (
    "【落云秘圃·集结】\n"
    "@T_bag5511 预缴 420贡献，开启了落云宗后山秘圃的临时禁门。\n"
    "副本ID: 681\n"
    "其他道友可使用 .加入落云秘圃 681 加入队伍！(5人满)\n"
    "队长可在满员或达到最低人数后使用 .进入落云秘圃。"
)

REAL_OPEN_REPLY_3P = (
    "【落云秘圃·集结】\n"
    "@T_bag5511 预缴 420贡献，开启了落云宗后山秘圃的临时禁门。\n"
    "副本ID: 680\n"
    "其他道友可使用 .加入落云秘圃 680 加入队伍！(5人满)\n"
    "队长可在满员或达到最低人数后使用 .进入落云秘圃。"
)

REAL_ENTER_REPLY = (
    "【落云秘圃·第一幕·破禁入圃】\n"
    "禁门轰然开启，秘圃内灵压翻涌，请选择入圃方式（.落云抉择 1 / 2 / 3）。"
)

REAL_ACT1_REPLY_3 = (
    "【第一幕·破禁入圃·结果】\n"
    "你们分作数路探明禁制薄弱处，虽耗了些神识，仍找到一条较稳的入圃路径。\n"
    "当前状态：伤根值 10 | 灵压稳定 66 | 累计判定分 32\n"
    "【落云秘圃·第二幕·护根稳压】"
)

REAL_ACT2_REPLY_3 = (
    "【第二幕·护根稳压·结果】\n"
    "瓶中月华一闪，侧根深处最微弱的一缕活脉被照出，众人避开了母树主根。\n"
    "当前状态：伤根值 4 | 灵压稳定 96 | 累计判定分 100\n"
    "【落云秘圃·第三幕·截枝封灵】"
)

REAL_ACT1_REPLY_1 = (
    "【第一幕·破禁入圃·结果】\n"
    "你们按木、水、土三处阵眼依次补灵，秘圃外层灵压逐渐回到可控区间。\n"
    "当前状态：伤根值 5 | 灵压稳定 73 | 累计判定分 45\n"
    "【落云秘圃·第二幕·护根稳压】"
)

REAL_ACT2_REPLY_1 = (
    "【第二幕·护根稳压·结果】\n"
    "你们分镇三才位，将回潮灵压引回阵基，侧根几处裂痕被暂时压住。\n"
    "当前状态：伤根值 1 | 灵压稳定 99 | 累计判定分 97\n"
    "【落云秘圃·第三幕·截枝封灵】"
)

# 实录二终局广播：无 Reply 头，仅 @ 两名队员（@axial5511 / @axial0605），完全未 @ 队长 @T_bag5511（RISK-01 核心证物）
REAL_FINAL_BROADCAST_MEMBERS_ONLY = (
    "【落云秘圃·无损截枝】\n"
    "掌天瓶气机压住岁月流转，树胚生机被稳稳封入玉盒。\n"
    "通关保底：每位队员获得 6100修为、440贡献。\n"
    "树胚机缘：@axial5511 获得 【灵眼树胚】x1。\n"
    "幸运掉落：@axial0605 额外获得 【养魂木】x3。\n"
    "最终伤根值：7 | 灵压稳定：100 | 判定分：470603\n"
    "树胚可用 .掌天瓶 养树 培养成 【一截灵眼之树】。"
)

REAL_FINAL_BROADCAST_LEADER_MENTIONED = (
    "【落云秘圃·无损截枝】\n"
    "你们稳妥截下灵眼树胚，秘圃灵压平稳回落。\n"
    "通关保底：每位队员获得 6100修为、440贡献。\n"
    "树胚机缘：@T_bag5511 获得 【灵眼树胚】x1。\n"
    "幸运掉落：@T_bag5511 额外获得 【二级妖丹】x4。\n"
    "最终伤根值：8 | 灵压稳定：100 | 判定分：32357\n"
    "树胚可用 .掌天瓶 养树 培养成 【一截灵眼之树】。"
)

ALT_ENDING_BROADCAST = (
    "【落云秘圃·勉强封灵】\n"
    "灵压险些失控，众人合力勉强封住一缕树胚灵韵。\n"
    "通关保底：每位队员获得 3200修为、220贡献。\n"
    "树胚机缘：@axial5511 获得 【残缺灵眼树胚】x1。\n"
    "最终伤根值：26 | 灵压稳定：58 | 判定分：11800"
)

FAILURE_ENDING_BROADCAST = (
    "【落云秘圃·护根失败】\n"
    "灵压失控反噬，秘圃崩塌，队伍全军覆没！\n"
    "最终伤根值：99 | 灵压稳定：0 | 判定分：0"
)

# 同群其他副本无 Reply 广播样本（CR-01：严禁串台命中或误杀落云秘圃终局）
OTHER_DUNGEON_CANGKUN_SUCCESS_BROADCAST = (
    "【苍坤上人洞府·脱身成功】\n"
    "众人带着太妙宝物脱身而出。\n"
    "通关保底：每位队员获得 5800修为、400贡献。\n"
    "最终禁制裂隙：2 | 判定分：28800"
)

OTHER_DUNGEON_TIANLAN_FAILURE_BROADCAST = (
    "【天澜草原】败退而归，队伍全军覆没，挑战失败！\n"
    "本次副本探索失败，请整顿后再试。"
)


class _TrackingSessionFactory:
    """追踪活跃 DB Session 数，断言 Telethon I/O 期间不持有连接。"""

    def __init__(self, inner):
        self._inner = inner
        self.active_sessions = 0
        self.max_active_sessions = 0

    def __call__(self):
        factory = self

        class _Ctx:
            async def __aenter__(self):
                factory.active_sessions += 1
                factory.max_active_sessions = max(
                    factory.max_active_sessions, factory.active_sessions
                )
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
    yield "luoyun-rlock-tok", asyncio.Event()


async def _make_db():
    register_models()
    engine = create_async_engine("sqlite+aiosqlite:///:memory:", echo=False)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    session_factory = async_sessionmaker(
        engine, class_=AsyncSession, expire_on_commit=False
    )
    async with session_factory() as db:
        db.add(AdminUser(id=1, username="admin", password_hash="x", is_active=True))
        db.add(
            Group(
                id=1,
                owner_user_id=1,
                name="修仙",
                chat_id="-100999301",
                is_active=True,
            )
        )
        await db.commit()
    return engine, session_factory


def _load_full_template_dict() -> dict[str, Any]:
    return json.loads(FULL_TEMPLATE_PATH.read_text(encoding="utf-8"))


def _load_only_pack_dict() -> dict[str, Any]:
    return json.loads(ONLY_PACK_PATH.read_text(encoding="utf-8"))


def _load_luoyun_playbook_dict() -> dict[str, Any]:
    raw = _load_only_pack_dict()
    assert len(raw["playbooks"]) == 1
    return raw["playbooks"][0]


def _shorten_step_delays(steps: list[dict[str, Any]]) -> list[dict[str, Any]]:
    out = []
    for st in steps:
        copy = dict(st)
        if copy.get("delay_between_members"):
            copy["delay_between_members"] = [0.0, 0.0]
        if isinstance(copy.get("wait_reply"), dict):
            wr = dict(copy["wait_reply"])
            wr["poll_interval_seconds"] = 0.02
            wr["timeout_seconds"] = min(float(wr.get("timeout_seconds", 20)), 0.8)
            copy["wait_reply"] = wr
        if copy.get("type") == "wait":
            copy["poll_interval_seconds"] = 0.02
            if copy.get("mode") == "fixed":
                copy["duration_seconds"] = 0.01
            else:
                copy["duration_seconds"] = min(float(copy.get("duration_seconds", 60)), 0.8)
        out.append(copy)
    return out


@pytest.fixture(autouse=True)
def _isolate_bot_peer_cache():
    if hasattr(me_module.message_engine, "_bot_peer_cache"):
        me_module.message_engine._bot_peer_cache.clear()
    yield
    if hasattr(me_module.message_engine, "_bot_peer_cache"):
        me_module.message_engine._bot_peer_cache.clear()


def _patch_fast_runtime(monkeypatch):
    cfg = get_settings()
    monkeypatch.setattr(cfg, "GROUP_RATE_LIMIT", 60)
    monkeypatch.setattr(cfg, "GLOBAL_RATE_LIMIT", 60)
    monkeypatch.setattr(cfg, "ACCOUNT_RATE_LIMIT", 30)
    monkeypatch.setattr(cfg, "RATE_WINDOW_SECONDS", 60)
    monkeypatch.setattr(pe_module.task_executor, "account_send_lock", _ok_send_lock)

    async def _allow_all(_aid, _gid):
        return {"allowed": True, "reason": ""}

    monkeypatch.setattr(pe_module.rate_limiter, "check_all", _allow_all)


class _LuoyunFakeBus:
    """高保真 3~5 人群聊总线模拟器：完整驱动真实 message_engine 与归属过滤逻辑。"""

    def __init__(
        self,
        *,
        bot_user_id: int = 99008,
        bot_username: str = "hantianzun_bot",
        tracker: Optional[_TrackingSessionFactory] = None,
    ):
        self.bot_user_id = bot_user_id
        self.bot_username = bot_username
        self.tracker = tracker
        self.next_id = 800
        self.messages: list[dict[str, Any]] = []
        self.sent_log: list[tuple[int, int, str]] = []
        self.user_profiles: dict[int, tuple[int, Optional[str], str]] = {}
        self.on_send = None
        self.on_get_messages = None
        self.get_messages_calls: int = 0

    def register_account(
        self,
        account_id: int,
        tg_uid: int,
        username: Optional[str],
        first_name: str = "",
    ) -> None:
        self.user_profiles[account_id] = (tg_uid, username, first_name)

    def _assert_no_db_session(self) -> None:
        if self.tracker is not None:
            assert (
                self.tracker.active_sessions == 0
            ), f"检测到跨 Telethon I/O 持有活跃 DB Session: {self.tracker.active_sessions}"

    def post_bot_message(
        self,
        text: str,
        *,
        reply_to_msg_id: Optional[int] = None,
    ) -> int:
        self.next_id += 1
        mid = self.next_id
        self.messages.append(
            {
                "id": mid,
                "sender_id": self.bot_user_id,
                "sender_username": self.bot_username,
                "sender_is_bot": True,
                "text": text,
                "reply_to_msg_id": reply_to_msg_id,
                "date": datetime.now(timezone.utc),
            }
        )
        return mid

    def post_user_message(self, account_id: int, text: str) -> int:
        self.next_id += 1
        mid = self.next_id
        tg_uid, username, _ = self.user_profiles.get(
            account_id, (3000 + account_id, f"acc{account_id}", f"Acc{account_id}")
        )
        self.messages.append(
            {
                "id": mid,
                "sender_id": tg_uid,
                "sender_username": username,
                "sender_is_bot": False,
                "text": text,
                "reply_to_msg_id": None,
                "date": datetime.now(timezone.utc),
            }
        )
        self.sent_log.append((account_id, mid, text))
        if self.on_send is not None:
            self.on_send(self, account_id, mid, text)
        return mid

    def make_client(self, account_id: int):
        bus = self
        tg_uid, username, first_name = bus.user_profiles.get(
            account_id, (3000 + account_id, f"acc{account_id}", f"Acc{account_id}")
        )

        class _FakeClient:
            def __init__(self):
                self.connected = True

            def is_connected(self):
                return self.connected

            async def disconnect(self):
                self.connected = False

            async def get_me(self):
                bus._assert_no_db_session()
                return SimpleNamespace(
                    id=tg_uid,
                    username=username,
                    first_name=first_name,
                    last_name=None,
                    usernames=[],
                )

            async def get_entity(self, target):
                bus._assert_no_db_session()
                if isinstance(target, str) and "bot" in target.lower():
                    return SimpleNamespace(
                        id=bus.bot_user_id,
                        username=bus.bot_username,
                        bot=True,
                    )
                return SimpleNamespace(id=-100999301, title="修仙")

            async def send_message(self, _entity, message: str, **_kwargs):
                bus._assert_no_db_session()
                mid = bus.post_user_message(account_id, message)
                return SimpleNamespace(id=mid, text=message)

            async def get_messages(
                self,
                _entity,
                limit: int = 20,
                min_id: int = 0,
                **_kwargs,
            ):
                bus._assert_no_db_session()
                bus.get_messages_calls += 1
                if bus.on_get_messages is not None:
                    bus.on_get_messages(bus, account_id, min_id, bus.get_messages_calls)
                matched = [m for m in bus.messages if m["id"] > min_id]
                matched = list(reversed(matched))[:limit]
                out = []
                for m in matched:
                    reply_to = (
                        SimpleNamespace(
                            reply_to_msg_id=m["reply_to_msg_id"],
                            reply_to_top_id=None,
                        )
                        if m["reply_to_msg_id"] is not None
                        else None
                    )
                    sender_obj = SimpleNamespace(
                        id=m["sender_id"],
                        username=m["sender_username"],
                        bot=m["sender_is_bot"],
                    )
                    out.append(
                        SimpleNamespace(
                            id=m["id"],
                            raw_text=m["text"],
                            text=m["text"],
                            message=m["text"],
                            sender_id=m["sender_id"],
                            from_id=PeerUser(user_id=m["sender_id"]),
                            sender=sender_obj,
                            sender_username=m["sender_username"],
                            reply_to=reply_to,
                            entities=[],
                            date=m["date"],
                        )
                    )
                return out

        return _FakeClient()


def _build_accounts(count: int = 5) -> list[Account]:
    profiles = [
        (1, "萨瓦迪卡", "+8613800002001", "T_bag5511"),
        (2, "小号甲", "+8613800002002", "axial5511"),
        (3, "小号乙", "+8613800002003", "axial0605"),
        (4, "小号丙", "+8613800002004", "luoyun_m3"),
        (5, "小号丁", "+8613800002005", "luoyun_m4"),
    ][:count]
    return [
        Account(
            id=aid,
            owner_user_id=1,
            name=name,
            phone=phone,
            session_data=f"sess{aid}",
            status=AccountStatus.ACTIVE,
            account_type=AccountType.USER,
            custom_vars_json=json.dumps({"username": uname}),
        )
        for aid, name, phone, uname in profiles
    ]


def _register_accounts_on_bus(bus: _LuoyunFakeBus, count: int = 5) -> None:
    profiles = [
        (1, 3001, "T_bag5511", "萨瓦迪卡"),
        (2, 3002, "axial5511", "小号甲"),
        (3, 3003, "axial0605", "小号乙"),
        (4, 3004, "luoyun_m3", "小号丙"),
        (5, 3005, "luoyun_m4", "小号丁"),
    ][:count]
    for aid, uid, uname, fname in profiles:
        bus.register_account(aid, uid, uname, fname)


async def _run_luoyun_e2e(
    monkeypatch,
    *,
    member_ids: list[int],
    on_send_handler,
    on_get_messages_handler=None,
    override_vars: Optional[dict[str, Any]] = None,
    playbook_mutator=None,
) -> dict[str, Any]:
    _patch_fast_runtime(monkeypatch)
    engine, raw_factory = await _make_db()
    pb_def = _load_luoyun_playbook_dict()
    assert pb_def.pop("group_name") == "修仙"
    assert pb_def.get("bot_identifier") == "hantianzun*_bot"
    pb_def["steps"] = _shorten_step_delays(pb_def["steps"])
    pb_def["roles"]["leader"]["selector"] = {"mode": "explicit", "account_ids": [1]}
    pb_def["roles"]["members"]["selector"] = {
        "mode": "explicit",
        "account_ids": list(member_ids),
    }
    if playbook_mutator is not None:
        playbook_mutator(pb_def)

    total_accounts = max([1, *member_ids])
    async with raw_factory() as db:
        db.add_all(_build_accounts(total_accounts))
        await db.commit()
        pb = await PlaybookService.create(
            db,
            owner_user_id=1,
            group_id=1,
            sync_scheduler=False,
            **pb_def,
        )
        await db.commit()
        pb_id = pb.id

    tracker = _TrackingSessionFactory(raw_factory)
    bus = _LuoyunFakeBus(tracker=tracker)
    _register_accounts_on_bus(bus, total_accounts)
    bus.on_send = on_send_handler
    bus.on_get_messages = on_get_messages_handler

    monkeypatch.setattr(
        me_module.telethon_manager,
        "get_client",
        lambda s, b=bus: asyncio.sleep(0, result=b.make_client(int(s[-1]))),
    )

    executor = PlaybookExecutor()
    run_row = await executor.trigger_run(
        pb_id, 1, tracker, override_vars=override_vars, wait_completion=True
    )
    assert run_row is not None

    async with raw_factory() as db:
        step_rows = (
            await db.execute(
                select(PlaybookRunStep)
                .where(PlaybookRunStep.run_id == run_row.id)
                .order_by(PlaybookRunStep.id.asc())
            )
        ).scalars().all()
        cooldowns = (
            await db.execute(
                select(PlaybookQuotaCooldown).order_by(PlaybookQuotaCooldown.account_id.asc())
            )
        ).scalars().all()

    return {
        "engine": engine,
        "raw_factory": raw_factory,
        "pb_id": pb_id,
        "run": run_row,
        "steps": step_rows,
        "cooldowns": cooldowns,
        "sent_log": bus.sent_log,
        "tracker": tracker,
    }


# ==============================================================================
# AC01: 独立包与主模板 Schema 校验、默认约定及全字段一致性
# ==============================================================================


def test_ac01_luoyun_mipu_schema_and_template_sync():
    """校验独立包与主模板合法、defaults 合规、同 code 全字段一致，且原有 5 任务 + 12 剧本完整保留。"""
    assert ONLY_PACK_PATH.exists(), "缺少落云秘圃独立更新包"
    assert FULL_TEMPLATE_PATH.exists(), "缺少主模板 fanren-xiuxian-template.v1.json"
    assert ANALYSIS_DOC_PATH.exists(), "缺少分析文档 docs/analysis/luoyun-mipu-dungeon-analysis.md"

    only_raw = _load_only_pack_dict()
    full_raw = _load_full_template_dict()

    assert only_raw["schema_version"] == "1.0"
    assert only_raw["pack_name"] == "凡人修仙助手·仅落云秘圃更新包"
    assert only_raw["defaults"]["group_name"] == "修仙"
    assert only_raw["defaults"]["bot_identifier"] == "hantianzun*_bot"
    assert only_raw["defaults"]["normalize_dot_prefix"] is True
    assert only_raw["defaults"]["human_verify_keywords"] == ["自证", "验证码", "举报机器人"]
    assert only_raw["tasks"] == []
    assert len(only_raw["playbooks"]) == 1

    assert full_raw["defaults"]["group_name"] == "修仙"
    assert full_raw["defaults"]["bot_identifier"] == "hantianzun*_bot"

    only_bundle = CommandSetBundleV1.model_validate(only_raw)
    full_bundle = CommandSetBundleV1.model_validate(full_raw)
    assert len(only_bundle.playbooks) == 1
    assert only_bundle.playbooks[0].code == "dungeon_luoyun_mipu"
    assert len(full_bundle.tasks) == 5
    assert len(full_bundle.playbooks) >= 13

    matches = [p for p in full_raw["playbooks"] if p["code"] == "dungeon_luoyun_mipu"]
    assert len(matches) == 1
    pb_only = only_raw["playbooks"][0]
    assert pb_only == matches[0]

    # 核对核心产品决策 D1~D5 落地字段
    assert pb_only["group_name"] == "修仙"
    assert pb_only["bot_identifier"] == "hantianzun*_bot"
    assert pb_only["trigger_type"] == "manual"
    assert pb_only["quota_period"] == "none"
    assert pb_only["is_active"] is True
    assert pb_only["exclusive_lock"] is True
    assert pb_only["max_lock_ttl_seconds"] == 900
    assert pb_only["cancel_queued_conflict_tasks"] is False
    assert pb_only["vars"] == {
        "act1_choice": "3",
        "act2_choice": "3",
        "act3_choice": "3",
    }
    assert pb_only["roles"]["leader"]["selector"]["limit"] == 1
    assert pb_only["roles"]["leader"]["min_count"] == 1
    assert pb_only["roles"]["members"]["selector"]["limit"] == 4
    assert pb_only["roles"]["members"]["min_count"] == 2

    steps_by_id = {s["id"]: s for s in pb_only["steps"]}
    assert steps_by_id["members_join"]["min_success"] == 2
    assert steps_by_id["members_join"]["require_all_targets"] is False
    assert steps_by_id["act3_decision"]["wait_reply"]["reply_match_mode"] == "any"
    assert steps_by_id["act3_decision"]["wait_reply"]["match_contains"] == "落云秘圃"
    assert steps_by_id["act3_decision"]["wait_reply"]["keep_reply_for_wait"] is True
    assert "通关保底" not in steps_by_id["act3_decision"]["wait_reply"]["success_keywords"]
    assert "失败" not in steps_by_id["act3_decision"]["wait_reply"]["failure_keywords"]
    assert steps_by_id["wait_final_settle"]["cursor_mode"] == "continue"
    assert steps_by_id["wait_final_settle"]["ignore_replies_to_others"] is True
    assert steps_by_id["wait_final_settle"]["match_contains"] == "落云秘圃"
    assert "通关保底" not in steps_by_id["wait_final_settle"]["keywords"]
    assert "失败" not in steps_by_id["wait_final_settle"]["failure_keywords"]
    assert len(pb_only["on_failure_steps"]) == 1
    disband = pb_only["on_failure_steps"][0]
    assert disband["id"] == "disband_on_fail"
    assert disband["command"] == ".解散落云秘圃"
    assert disband["wait_reply"] is None
    assert disband["on_error"] == "continue"
    assert disband["when"] == {
        "all": [
            {"var": "ctx.room_id", "op": "exists"},
            {"var": "ctx.entered_dungeon", "op": "not_exists"},
        ]
    }


# ==============================================================================
# AC02: 副本 ID 正则提取、入本标记提取与回复判定优先级测试
# ==============================================================================


def test_ac02_regex_extraction_and_reply_evaluation():
    """验证 open_room / enter_dungeon / act3_decision 正则提取与失败/冷却优先级。"""
    pb = _load_luoyun_playbook_dict()
    steps_by_id = {s["id"]: s for s in pb["steps"]}

    open_wr = steps_by_id["open_room"]["wait_reply"]
    # 实录一(681)、实录二(680)、全角冒号、反引号及仅含 .加入落云秘圃 变体
    for sample, expected_id in [
        (REAL_OPEN_REPLY_5P, "681"),
        (REAL_OPEN_REPLY_3P, "680"),
        ("【落云秘圃·集结】\n副本ID：702\n请队员速来！", "702"),
        ("【落云秘圃·集结】\n副本ID: `LY-888`\n请队员速来！", "LY-888"),
        ("【落云秘圃·集结】\n其他道友请发 .加入落云秘圃 999 入队！", "999"),
    ]:
        res = evaluate_reply_text(
            sample,
            extract_vars=open_wr["extract_vars"],
            required_vars=open_wr["required_vars"],
            success_keywords=open_wr["success_keywords"],
            failure_keywords=open_wr["failure_keywords"],
            quota_exhausted_keywords=open_wr["quota_exhausted_keywords"],
        )
        assert res["matched_status"] == "success", f"开团原文误判: {sample}"
        assert res["extracted_vars"]["room_id"] == expected_id

    # enter_dungeon 提取 entered_dungeon
    enter_wr = steps_by_id["enter_dungeon"]["wait_reply"]
    enter_res = evaluate_reply_text(
        REAL_ENTER_REPLY,
        extract_vars=enter_wr["extract_vars"],
        success_keywords=enter_wr["success_keywords"],
        failure_keywords=enter_wr["failure_keywords"],
    )
    assert enter_res["matched_status"] == "success"
    assert enter_res["extracted_vars"]["entered_dungeon"]

    # act3_decision 命中完美结局、非完美结局，以及失败终局（失败关键词优先于最终伤根值）
    act3_wr = steps_by_id["act3_decision"]["wait_reply"]
    for ok_text in (
        REAL_FINAL_BROADCAST_MEMBERS_ONLY,
        REAL_FINAL_BROADCAST_LEADER_MENTIONED,
        ALT_ENDING_BROADCAST,
    ):
        res = evaluate_reply_text(
            ok_text,
            extract_vars=act3_wr["extract_vars"],
            success_keywords=act3_wr["success_keywords"],
            failure_keywords=act3_wr["failure_keywords"],
        )
        assert res["matched_status"] == "success"
        assert res["extracted_vars"]["dungeon_settled"]

    fail_res = evaluate_reply_text(
        FAILURE_ENDING_BROADCAST,
        extract_vars=act3_wr["extract_vars"],
        success_keywords=act3_wr["success_keywords"],
        failure_keywords=act3_wr["failure_keywords"],
    )
    assert fail_res["matched_status"] == "failure"

    # CR-01 单测防串台：同群苍坤上人洞府「通关保底」在 act3_decision 与 wait_final_settle 均不命中且不提取 dungeon_settled
    cangkun_on_act3 = evaluate_reply_text(
        OTHER_DUNGEON_CANGKUN_SUCCESS_BROADCAST,
        extract_vars=act3_wr["extract_vars"],
        success_keywords=act3_wr["success_keywords"],
        failure_keywords=act3_wr["failure_keywords"],
    )
    assert cangkun_on_act3["matched_status"] == "no_match"
    assert cangkun_on_act3["extracted_vars"] == {}

    wait_settle_st = steps_by_id["wait_final_settle"]
    cangkun_on_wait = evaluate_reply_text(
        OTHER_DUNGEON_CANGKUN_SUCCESS_BROADCAST,
        success_keywords=wait_settle_st["keywords"],
        failure_keywords=wait_settle_st["failure_keywords"],
    )
    assert cangkun_on_wait["matched_status"] == "no_match"

    # CR-01 泛词防误杀：剧情含「险些失败」但为正常落云秘圃终局结算时不得被裸「失败」误杀
    flavor_ok = evaluate_reply_text(
        "【落云秘圃·无损截枝】\n虽险些失败，众人仍稳住灵压封入玉盒。\n最终伤根值：8 | 灵压稳定：100",
        extract_vars=act3_wr["extract_vars"],
        success_keywords=act3_wr["success_keywords"],
        failure_keywords=act3_wr["failure_keywords"],
    )
    assert flavor_ok["matched_status"] == "success"
    assert flavor_ok["extracted_vars"]["dungeon_settled"]

    # 账号次数耗尽优先于 failure/success
    q_res = evaluate_reply_text(
        "今日次数已用完，无法开启落云秘圃（失败）",
        extract_vars=open_wr["extract_vars"],
        required_vars=open_wr["required_vars"],
        success_keywords=open_wr["success_keywords"],
        failure_keywords=open_wr["failure_keywords"],
        quota_exhausted_keywords=open_wr["quota_exhausted_keywords"],
    )
    assert q_res["matched_status"] == "quota_exhausted"
    assert q_res["extracted_vars"] == {}


# ==============================================================================
# AC03 & AC04: 3人/5人/冷却降级/1-1-1路线/RISK-01仅@队员/双消息兜底/多结局 E2E
# ==============================================================================


@pytest.mark.asyncio
async def test_ac03_ac04_e2e_3player_palm_bottle_and_risk01_members_only_broadcast(
    monkeypatch,
):
    """
    核心实录二回放：3 人编组（1 队长 + 2 队员）+ 默认掌天瓶路线 3-3-3 +
    终局广播无 Reply 且仅 @axial5511/@axial0605、完全未 @ 队长 @T_bag5511（RISK-01）。
    同时反证若改为 direct_or_mention 会因 mentions_other_only 过滤超时。
    """
    act_stage = {"idx": 0, "joined": 1}

    def _on_send(b: _LuoyunFakeBus, aid: int, mid: int, txt: str):
        if txt == ".开启落云秘圃":
            b.post_bot_message(REAL_OPEN_REPLY_3P, reply_to_msg_id=mid)
        elif txt == ".加入落云秘圃 680":
            act_stage["joined"] += 1
            uname = b.user_profiles[aid][1]
            b.post_bot_message(
                f"@{uname} 已加入落云秘圃队伍！\n当前队伍 ({act_stage['joined']}/5)",
                reply_to_msg_id=mid,
            )
        elif txt == ".进入落云秘圃":
            b.post_bot_message(REAL_ENTER_REPLY, reply_to_msg_id=mid)
        elif txt == ".落云抉择 3":
            act_stage["idx"] += 1
            if act_stage["idx"] == 1:
                b.post_bot_message(REAL_ACT1_REPLY_3, reply_to_msg_id=mid)
            elif act_stage["idx"] == 2:
                b.post_bot_message(REAL_ACT2_REPLY_3, reply_to_msg_id=mid)
            else:
                # 无 Reply 头且仅 @ 两名队员，严测 RISK-01
                b.post_bot_message(REAL_FINAL_BROADCAST_MEMBERS_ONLY, reply_to_msg_id=None)

    res = await _run_luoyun_e2e(
        monkeypatch, member_ids=[2, 3], on_send_handler=_on_send
    )
    try:
        assert res["run"].status == PlaybookRunStatus.COMPLETED
        cmds = [txt for _aid, _mid, txt in res["sent_log"]]
        assert cmds == [
            ".开启落云秘圃",
            ".加入落云秘圃 680",
            ".加入落云秘圃 680",
            ".进入落云秘圃",
            ".落云抉择 3",
            ".落云抉择 3",
            ".落云抉择 3",
        ]
        assert ".解散落云秘圃" not in cmds
        steps_by_id = {s.step_id: s.status for s in res["steps"]}
        assert steps_by_id["act3_decision"] == "success"
        assert steps_by_id["wait_final_settle"] == "skipped"
    finally:
        await res["engine"].dispose()

    # 反证回归守卫：若将 act3_decision 退化为 direct_or_mention，实录二仅 @队员 广播会被过滤导致超时失败
    act_stage_bad = {"idx": 0, "joined": 1}

    def _on_send_bad(b: _LuoyunFakeBus, aid: int, mid: int, txt: str):
        if txt == ".开启落云秘圃":
            b.post_bot_message(REAL_OPEN_REPLY_3P, reply_to_msg_id=mid)
        elif txt == ".加入落云秘圃 680":
            act_stage_bad["joined"] += 1
            b.post_bot_message(
                f"已加入落云秘圃队伍！({act_stage_bad['joined']}/5)",
                reply_to_msg_id=mid,
            )
        elif txt == ".进入落云秘圃":
            b.post_bot_message(REAL_ENTER_REPLY, reply_to_msg_id=mid)
        elif txt == ".落云抉择 3":
            act_stage_bad["idx"] += 1
            if act_stage_bad["idx"] == 1:
                b.post_bot_message(REAL_ACT1_REPLY_3, reply_to_msg_id=mid)
            elif act_stage_bad["idx"] == 2:
                b.post_bot_message(REAL_ACT2_REPLY_3, reply_to_msg_id=mid)
            else:
                b.post_bot_message(REAL_FINAL_BROADCAST_MEMBERS_ONLY, reply_to_msg_id=None)

    def _downgrade_to_direct_or_mention(pb_def):
        act3 = next(s for s in pb_def["steps"] if s["id"] == "act3_decision")
        act3["wait_reply"]["reply_match_mode"] = "direct_or_mention"

    res_bad = await _run_luoyun_e2e(
        monkeypatch,
        member_ids=[2, 3],
        on_send_handler=_on_send_bad,
        playbook_mutator=_downgrade_to_direct_or_mention,
    )
    try:
        assert res_bad["run"].status == PlaybookRunStatus.FAILED
        act3_row = next(s for s in res_bad["steps"] if s.step_id == "act3_decision")
        assert act3_row.status == "timeout"
    finally:
        await res_bad["engine"].dispose()


@pytest.mark.asyncio
async def test_ac03_e2e_5player_default_333_and_override_111(monkeypatch):
    """验证 5 人满编默认 3-3-3 路线与覆写 vars 为 1-1-1 通用路线均顺利通关。"""
    for override_vars, expected_choice, act1_rep, act2_rep, final_rep in [
        (
            None,
            "3",
            REAL_ACT1_REPLY_3,
            REAL_ACT2_REPLY_3,
            REAL_FINAL_BROADCAST_MEMBERS_ONLY,
        ),
        (
            {"act1_choice": "1", "act2_choice": "1", "act3_choice": "1"},
            "1",
            REAL_ACT1_REPLY_1,
            REAL_ACT2_REPLY_1,
            REAL_FINAL_BROADCAST_LEADER_MENTIONED,
        ),
    ]:
        state = {"joined": 1, "act": 0}

        def _on_send(
            b: _LuoyunFakeBus,
            aid: int,
            mid: int,
            txt: str,
            *,
            st=state,
            ch=expected_choice,
            r1=act1_rep,
            r2=act2_rep,
            rf=final_rep,
        ):
            if txt == ".开启落云秘圃":
                b.post_bot_message(REAL_OPEN_REPLY_5P, reply_to_msg_id=mid)
            elif txt == ".加入落云秘圃 681":
                st["joined"] += 1
                uname = b.user_profiles[aid][1]
                b.post_bot_message(
                    f"@{uname} 已加入落云秘圃队伍！\n当前队伍 ({st['joined']}/5)",
                    reply_to_msg_id=mid,
                )
            elif txt == ".进入落云秘圃":
                b.post_bot_message(REAL_ENTER_REPLY, reply_to_msg_id=mid)
            elif txt == f".落云抉择 {ch}":
                st["act"] += 1
                if st["act"] == 1:
                    b.post_bot_message(r1, reply_to_msg_id=mid)
                elif st["act"] == 2:
                    b.post_bot_message(r2, reply_to_msg_id=mid)
                else:
                    b.post_bot_message(rf, reply_to_msg_id=None)

        res = await _run_luoyun_e2e(
            monkeypatch,
            member_ids=[2, 3, 4, 5],
            on_send_handler=_on_send,
            override_vars=override_vars,
        )
        try:
            assert res["run"].status == PlaybookRunStatus.COMPLETED
            cmds = [txt for _aid, _mid, txt in res["sent_log"]]
            assert len(cmds) == 9
            assert cmds.count(".加入落云秘圃 681") == 4
            assert cmds.count(f".落云抉择 {expected_choice}") == 3
        finally:
            await res["engine"].dispose()


@pytest.mark.asyncio
async def test_ac03_e2e_partial_join_with_one_member_quota_cooldown_still_completes(
    monkeypatch,
):
    """验证 4 名小号中 1 名命中账号级次数耗尽冷却，余 3 名入队（4/5 人 >= min_success=2）照常通关。"""
    state = {"joined": 1, "act": 0}

    def _on_send(b: _LuoyunFakeBus, aid: int, mid: int, txt: str):
        if txt == ".开启落云秘圃":
            b.post_bot_message(REAL_OPEN_REPLY_5P, reply_to_msg_id=mid)
        elif txt == ".加入落云秘圃 681":
            if aid == 2:
                b.post_bot_message("你的落云秘圃今日次数已用完，请明日再来。", reply_to_msg_id=mid)
                return
            state["joined"] += 1
            uname = b.user_profiles[aid][1]
            b.post_bot_message(
                f"@{uname} 已加入落云秘圃队伍！\n当前队伍 ({state['joined']}/5)",
                reply_to_msg_id=mid,
            )
        elif txt == ".进入落云秘圃":
            b.post_bot_message(REAL_ENTER_REPLY, reply_to_msg_id=mid)
        elif txt == ".落云抉择 3":
            state["act"] += 1
            if state["act"] == 1:
                b.post_bot_message(REAL_ACT1_REPLY_3, reply_to_msg_id=mid)
            elif state["act"] == 2:
                b.post_bot_message(REAL_ACT2_REPLY_3, reply_to_msg_id=mid)
            else:
                b.post_bot_message(REAL_FINAL_BROADCAST_MEMBERS_ONLY, reply_to_msg_id=None)

    res = await _run_luoyun_e2e(
        monkeypatch, member_ids=[2, 3, 4, 5], on_send_handler=_on_send
    )
    try:
        assert res["run"].status == PlaybookRunStatus.COMPLETED
        assert [c.account_id for c in res["cooldowns"]] == [2]
        join_rows = [s for s in res["steps"] if s.step_id == "members_join"]
        assert len(join_rows) == 4
        assert sum(1 for r in join_rows if r.status == "success") == 3
        assert any(r.account_id == 2 and r.status == "quota_exhausted" for r in join_rows)
    finally:
        await res["engine"].dispose()


@pytest.mark.asyncio
async def test_ac04_e2e_two_message_settle_fallback_and_alt_ending(monkeypatch):
    """验证：① 第三幕先回中间确认再发独立终局广播时 wait_final_settle 兜底成功；② 非完美结局标题一步命中。"""
    # 场景 1：双消息兜底（中间确认 + 异步非完美结局广播，且仅 @队员）
    state_two = {"joined": 1, "act": 0}

    def _on_send_two(b: _LuoyunFakeBus, aid: int, mid: int, txt: str):
        if txt == ".开启落云秘圃":
            b.post_bot_message(REAL_OPEN_REPLY_3P, reply_to_msg_id=mid)
        elif txt == ".加入落云秘圃 680":
            state_two["joined"] += 1
            b.post_bot_message(f"已加入落云秘圃队伍！({state_two['joined']}/5)", reply_to_msg_id=mid)
        elif txt == ".进入落云秘圃":
            b.post_bot_message(REAL_ENTER_REPLY, reply_to_msg_id=mid)
        elif txt == ".落云抉择 3":
            state_two["act"] += 1
            if state_two["act"] == 1:
                b.post_bot_message(REAL_ACT1_REPLY_3, reply_to_msg_id=mid)
            elif state_two["act"] == 2:
                b.post_bot_message(REAL_ACT2_REPLY_3, reply_to_msg_id=mid)
            else:
                b.post_bot_message("已选择 3，正在进行第三幕结算...", reply_to_msg_id=mid)
                b.post_bot_message(ALT_ENDING_BROADCAST, reply_to_msg_id=None)

    res_two = await _run_luoyun_e2e(
        monkeypatch, member_ids=[2, 3], on_send_handler=_on_send_two
    )
    try:
        assert res_two["run"].status == PlaybookRunStatus.COMPLETED
        steps_by_id = {s.step_id: s.status for s in res_two["steps"]}
        assert steps_by_id["act3_decision"] == "success"
        assert steps_by_id["wait_final_settle"] == "success"
    finally:
        await res_two["engine"].dispose()

    # 场景 2：单消息直接返回非完美结局（【落云秘圃·勉强封灵】）一步命中并跳过 wait_final_settle
    state_alt = {"joined": 1, "act": 0}

    def _on_send_alt(b: _LuoyunFakeBus, aid: int, mid: int, txt: str):
        if txt == ".开启落云秘圃":
            b.post_bot_message(REAL_OPEN_REPLY_3P, reply_to_msg_id=mid)
        elif txt == ".加入落云秘圃 680":
            state_alt["joined"] += 1
            b.post_bot_message(f"已加入落云秘圃队伍！({state_alt['joined']}/5)", reply_to_msg_id=mid)
        elif txt == ".进入落云秘圃":
            b.post_bot_message(REAL_ENTER_REPLY, reply_to_msg_id=mid)
        elif txt == ".落云抉择 3":
            state_alt["act"] += 1
            if state_alt["act"] == 1:
                b.post_bot_message(REAL_ACT1_REPLY_3, reply_to_msg_id=mid)
            elif state_alt["act"] == 2:
                b.post_bot_message(REAL_ACT2_REPLY_3, reply_to_msg_id=mid)
            else:
                b.post_bot_message(ALT_ENDING_BROADCAST, reply_to_msg_id=None)

    res_alt = await _run_luoyun_e2e(
        monkeypatch, member_ids=[2, 3], on_send_handler=_on_send_alt
    )
    try:
        assert res_alt["run"].status == PlaybookRunStatus.COMPLETED
        steps_by_id = {s.step_id: s.status for s in res_alt["steps"]}
        assert steps_by_id["act3_decision"] == "success"
        assert steps_by_id["wait_final_settle"] == "skipped"
    finally:
        await res_alt["engine"].dispose()


@pytest.mark.asyncio
async def test_ac04_cr01_cross_dungeon_broadcast_isolation_direct_and_wait(monkeypatch):
    """
    CR-01 交错回归：同群无昵称碰撞时，其他副本的无 Reply 广播（苍坤洞府「通关保底」与天澜草原「失败」）
    先于本局落云秘圃终局到达：
    1) 直收路径（act3_decision）：苍坤成功广播先到、本局落云失败随后到达 -> 必须忽略苍坤并准确判 FAILED（不得吞掉失败）；
    2) 直收路径（act3_decision）：苍坤成功 + 天澜失败广播先到、本局落云无 Reply 仅 @队员 成功随后到达 -> 必须忽略他副本并判 COMPLETED；
    3) 等待路径（wait_final_settle）：act3_decision 先收直回中间确认，等待启动后首轮先到苍坤成功广播、次轮再投递落云失败 -> 忽略苍坤并判 FAILED。
    """
    # 1) 直收路径：苍坤「通关保底」先到 -> 本局落云失败随后到达，必须判 FAILED 且已入本不发解散
    st1 = {"joined": 1, "act": 0}

    def _on_send_cangkun_then_luoyun_fail(b: _LuoyunFakeBus, aid: int, mid: int, txt: str):
        if txt == ".开启落云秘圃":
            b.post_bot_message(REAL_OPEN_REPLY_3P, reply_to_msg_id=mid)
        elif txt == ".加入落云秘圃 680":
            st1["joined"] += 1
            b.post_bot_message(f"已加入落云秘圃队伍！({st1['joined']}/5)", reply_to_msg_id=mid)
        elif txt == ".进入落云秘圃":
            b.post_bot_message(REAL_ENTER_REPLY, reply_to_msg_id=mid)
        elif txt == ".落云抉择 3":
            st1["act"] += 1
            if st1["act"] == 1:
                b.post_bot_message(REAL_ACT1_REPLY_3, reply_to_msg_id=mid)
            elif st1["act"] == 2:
                b.post_bot_message(REAL_ACT2_REPLY_3, reply_to_msg_id=mid)
            else:
                # 其他玩家的苍坤洞府成功广播先到，随后才是本局落云失败广播
                b.post_bot_message(OTHER_DUNGEON_CANGKUN_SUCCESS_BROADCAST, reply_to_msg_id=None)
                b.post_bot_message(FAILURE_ENDING_BROADCAST, reply_to_msg_id=None)

    r1 = await _run_luoyun_e2e(
        monkeypatch, member_ids=[2, 3], on_send_handler=_on_send_cangkun_then_luoyun_fail
    )
    try:
        assert r1["run"].status == PlaybookRunStatus.FAILED
        act3_row = next(s for s in r1["steps"] if s.step_id == "act3_decision")
        assert act3_row.status == "failed"
        assert ".解散落云秘圃" not in [txt for _a, _m, txt in r1["sent_log"]]
    finally:
        await r1["engine"].dispose()

    # 2) 直收路径：苍坤成功 + 天澜失败均先到 -> 本局落云仅 @队员 无 Reply 成功随后到达，必须判 COMPLETED
    st2 = {"joined": 1, "act": 0}

    def _on_send_other_dungeons_then_luoyun_ok(b: _LuoyunFakeBus, aid: int, mid: int, txt: str):
        if txt == ".开启落云秘圃":
            b.post_bot_message(REAL_OPEN_REPLY_3P, reply_to_msg_id=mid)
        elif txt == ".加入落云秘圃 680":
            st2["joined"] += 1
            b.post_bot_message(f"已加入落云秘圃队伍！({st2['joined']}/5)", reply_to_msg_id=mid)
        elif txt == ".进入落云秘圃":
            b.post_bot_message(REAL_ENTER_REPLY, reply_to_msg_id=mid)
        elif txt == ".落云抉择 3":
            st2["act"] += 1
            if st2["act"] == 1:
                b.post_bot_message(REAL_ACT1_REPLY_3, reply_to_msg_id=mid)
            elif st2["act"] == 2:
                b.post_bot_message(REAL_ACT2_REPLY_3, reply_to_msg_id=mid)
            else:
                b.post_bot_message(OTHER_DUNGEON_CANGKUN_SUCCESS_BROADCAST, reply_to_msg_id=None)
                b.post_bot_message(OTHER_DUNGEON_TIANLAN_FAILURE_BROADCAST, reply_to_msg_id=None)
                b.post_bot_message(REAL_FINAL_BROADCAST_MEMBERS_ONLY, reply_to_msg_id=None)

    r2 = await _run_luoyun_e2e(
        monkeypatch, member_ids=[2, 3], on_send_handler=_on_send_other_dungeons_then_luoyun_ok
    )
    try:
        assert r2["run"].status == PlaybookRunStatus.COMPLETED
        steps_by_id = {s.step_id: s.status for s in r2["steps"]}
        assert steps_by_id["act3_decision"] == "success"
        assert steps_by_id["wait_final_settle"] == "skipped"
    finally:
        await r2["engine"].dispose()

    # 3) 等待路径：act3_decision 仅收直回中间确认，wait_final_settle 跨轮先见苍坤成功，再见落云失败 -> 准确判 FAILED
    st3 = {"joined": 1, "act": 0, "act3_ack_msg_id": None, "wait_polls": 0}

    def _on_send_wait_fail(b: _LuoyunFakeBus, aid: int, mid: int, txt: str):
        if txt == ".开启落云秘圃":
            b.post_bot_message(REAL_OPEN_REPLY_3P, reply_to_msg_id=mid)
        elif txt == ".加入落云秘圃 680":
            st3["joined"] += 1
            b.post_bot_message(f"已加入落云秘圃队伍！({st3['joined']}/5)", reply_to_msg_id=mid)
        elif txt == ".进入落云秘圃":
            b.post_bot_message(REAL_ENTER_REPLY, reply_to_msg_id=mid)
        elif txt == ".落云抉择 3":
            st3["act"] += 1
            if st3["act"] == 1:
                b.post_bot_message(REAL_ACT1_REPLY_3, reply_to_msg_id=mid)
            elif st3["act"] == 2:
                b.post_bot_message(REAL_ACT2_REPLY_3, reply_to_msg_id=mid)
            else:
                st3["act3_ack_msg_id"] = b.post_bot_message(
                    "已选择 3，正在进行第三幕结算...", reply_to_msg_id=mid
                )

    def _on_poll_wait_fail(b: _LuoyunFakeBus, aid: int, min_id: int, _call_no: int):
        # act3_decision 首轮查到直回中间确认后结束；随后 wait_final_settle 启动（其 min_id 位于 act3_ack 附近）
        if st3["act3_ack_msg_id"] is None or aid != 1:
            return
        # 仅在 act3_decision 完成第一轮读取后才逐步注入后续消息
        if st3["wait_polls"] == 0:
            st3["wait_polls"] = 1
            return
        st3["wait_polls"] += 1
        if st3["wait_polls"] == 2:
            b.post_bot_message(OTHER_DUNGEON_CANGKUN_SUCCESS_BROADCAST, reply_to_msg_id=None)
        elif st3["wait_polls"] == 3:
            b.post_bot_message(FAILURE_ENDING_BROADCAST, reply_to_msg_id=None)

    r3 = await _run_luoyun_e2e(
        monkeypatch,
        member_ids=[2, 3],
        on_send_handler=_on_send_wait_fail,
        on_get_messages_handler=_on_poll_wait_fail,
    )
    try:
        assert st3["wait_polls"] >= 3
        assert r3["run"].status == PlaybookRunStatus.FAILED
        steps_by_id = {s.step_id: s.status for s in r3["steps"]}
        assert steps_by_id["act3_decision"] == "success"
        assert steps_by_id["wait_final_settle"] == "failed"
        assert ".解散落云秘圃" not in [txt for _a, _m, txt in r3["sent_log"]]
    finally:
        await r3["engine"].dispose()


@pytest.mark.asyncio
async def test_ac04_cr02_true_async_wait_final_settle_across_poll_rounds(monkeypatch):
    """
    CR-02 真异步跨轮兜底回归：
    - act3_decision 期间仅有 Bot 直回中间确认（无任何终局广播存在）；
    - wait_final_settle 启动后：
      * 第 1 轮拉取先到其他副本无 Reply 广播（苍坤成功 + 天澜失败），均须忽略；
      * 第 2 轮拉取仍无落云终局，继续等待；
      * 第 3 轮拉取才动态投递无 Reply 且仅 @队员（@axial5511/@axial0605、无 @队长）的落云秘圃终局广播；
    - 断言 wait_final_settle 在跨轮次后成功命中并 COMPLETED，且未误发解散。
    """
    st = {
        "joined": 1,
        "act": 0,
        "act3_ack_msg_id": None,
        "post_act3_polls": 0,
        "final_posted_on_poll": None,
    }

    def _on_send(b: _LuoyunFakeBus, aid: int, mid: int, txt: str):
        if txt == ".开启落云秘圃":
            b.post_bot_message(REAL_OPEN_REPLY_3P, reply_to_msg_id=mid)
        elif txt == ".加入落云秘圃 680":
            st["joined"] += 1
            b.post_bot_message(f"已加入落云秘圃队伍！({st['joined']}/5)", reply_to_msg_id=mid)
        elif txt == ".进入落云秘圃":
            b.post_bot_message(REAL_ENTER_REPLY, reply_to_msg_id=mid)
        elif txt == ".落云抉择 3":
            st["act"] += 1
            if st["act"] == 1:
                b.post_bot_message(REAL_ACT1_REPLY_3, reply_to_msg_id=mid)
            elif st["act"] == 2:
                b.post_bot_message(REAL_ACT2_REPLY_3, reply_to_msg_id=mid)
            else:
                # 严测 CR-02：同步回调内绝不投递终局广播，仅投递直回中间确认
                st["act3_ack_msg_id"] = b.post_bot_message(
                    "已选择 3，正在进行第三幕结算...", reply_to_msg_id=mid
                )

    def _on_get_messages(b: _LuoyunFakeBus, aid: int, min_id: int, _call_no: int):
        if st["act3_ack_msg_id"] is None or aid != 1:
            return
        st["post_act3_polls"] += 1
        # 第 1 次拉取属于 act3_decision 读取直回中间确认；从第 2 次起属于 wait_final_settle 跨轮轮询
        if st["post_act3_polls"] == 2:
            b.post_bot_message(OTHER_DUNGEON_CANGKUN_SUCCESS_BROADCAST, reply_to_msg_id=None)
            b.post_bot_message(OTHER_DUNGEON_TIANLAN_FAILURE_BROADCAST, reply_to_msg_id=None)
        elif st["post_act3_polls"] == 4 and st["final_posted_on_poll"] is None:
            st["final_posted_on_poll"] = st["post_act3_polls"]
            b.post_bot_message(REAL_FINAL_BROADCAST_MEMBERS_ONLY, reply_to_msg_id=None)

    res = await _run_luoyun_e2e(
        monkeypatch,
        member_ids=[2, 3],
        on_send_handler=_on_send,
        on_get_messages_handler=_on_get_messages,
    )
    try:
        assert st["final_posted_on_poll"] == 4
        assert st["post_act3_polls"] >= 4
        assert res["run"].status == PlaybookRunStatus.COMPLETED
        steps_by_id = {s.step_id: s.status for s in res["steps"]}
        assert steps_by_id["act3_decision"] == "success"
        assert steps_by_id["wait_final_settle"] == "success"
        assert ".解散落云秘圃" not in [txt for _a, _m, txt in res["sent_log"]]
    finally:
        await res["engine"].dispose()


# ==============================================================================
# AC05: 异常回执、条件解散隔离与账号级冷却边界测试
# ==============================================================================


@pytest.mark.asyncio
async def test_ac05_e2e_failure_disband_boundaries_and_quota_exhausted(monkeypatch):
    """
    验证 5 类失败/冷却边界：
    1) 开团贡献不足 -> FAILED，未建房不发 .解散落云秘圃；
    2) 建房后仅 1 名小号入队（< min_success=2）-> FAILED，自动发 1 次 .解散落云秘圃；
    3) 进本返回「人数不足」-> FAILED，自动发 1 次 .解散落云秘圃；
    4) 已入本后第三幕返回失败终局（护根失败/全军覆没）-> FAILED，已入本不发 .解散落云秘圃；
    5) 入队阶段小号均命中次数耗尽（可用不足 2 人）-> 记录账号级冷却且不强行进本。
    """
    # 1) 开团贡献不足：不发解散
    def _on_open_fail(b: _LuoyunFakeBus, aid: int, mid: int, txt: str):
        if txt == ".开启落云秘圃":
            b.post_bot_message("你的宗门贡献不足 420，无法开启落云秘圃。", reply_to_msg_id=mid)

    r1 = await _run_luoyun_e2e(monkeypatch, member_ids=[2, 3], on_send_handler=_on_open_fail)
    try:
        assert r1["run"].status == PlaybookRunStatus.FAILED
        cmds1 = [txt for _aid, _mid, txt in r1["sent_log"]]
        assert cmds1 == [".开启落云秘圃"]
        assert ".解散落云秘圃" not in cmds1
    finally:
        await r1["engine"].dispose()

    # 2) 建房后 4 名小号中 3 名失败，仅 1 名成功（< 2）：触发 1 次解散
    def _on_join_insufficient(b: _LuoyunFakeBus, aid: int, mid: int, txt: str):
        if txt == ".开启落云秘圃":
            b.post_bot_message(REAL_OPEN_REPLY_5P, reply_to_msg_id=mid)
        elif txt == ".加入落云秘圃 681":
            if aid == 2:
                b.post_bot_message("已加入落云秘圃队伍！(2/5)", reply_to_msg_id=mid)
            else:
                b.post_bot_message("你正在闭关中，无法加入队伍。", reply_to_msg_id=mid)

    r2 = await _run_luoyun_e2e(
        monkeypatch, member_ids=[2, 3, 4, 5], on_send_handler=_on_join_insufficient
    )
    try:
        assert r2["run"].status == PlaybookRunStatus.FAILED
        cmds2 = [txt for _aid, _mid, txt in r2["sent_log"]]
        assert ".进入落云秘圃" not in cmds2
        assert cmds2.count(".解散落云秘圃") == 1
        assert r2["sent_log"][-1][0] == 1 and r2["sent_log"][-1][2] == ".解散落云秘圃"
    finally:
        await r2["engine"].dispose()

    # 3) 入队成功但 .进入落云秘圃 返回「人数不足」：触发 1 次解散
    def _on_enter_fail(b: _LuoyunFakeBus, aid: int, mid: int, txt: str):
        if txt == ".开启落云秘圃":
            b.post_bot_message(REAL_OPEN_REPLY_3P, reply_to_msg_id=mid)
        elif txt == ".加入落云秘圃 680":
            b.post_bot_message("已加入落云秘圃队伍！", reply_to_msg_id=mid)
        elif txt == ".进入落云秘圃":
            b.post_bot_message("队伍人数不足，无法进入落云秘圃。", reply_to_msg_id=mid)

    r3 = await _run_luoyun_e2e(
        monkeypatch, member_ids=[2, 3], on_send_handler=_on_enter_fail
    )
    try:
        assert r3["run"].status == PlaybookRunStatus.FAILED
        cmds3 = [txt for _aid, _mid, txt in r3["sent_log"]]
        assert cmds3.count(".解散落云秘圃") == 1
    finally:
        await r3["engine"].dispose()

    # 4) 已入本后第三幕失败终局（护根失败/全军覆没）：不发解散
    state4 = {"act": 0}

    def _on_act3_fail(b: _LuoyunFakeBus, aid: int, mid: int, txt: str):
        if txt == ".开启落云秘圃":
            b.post_bot_message(REAL_OPEN_REPLY_3P, reply_to_msg_id=mid)
        elif txt == ".加入落云秘圃 680":
            b.post_bot_message("已加入落云秘圃队伍！", reply_to_msg_id=mid)
        elif txt == ".进入落云秘圃":
            b.post_bot_message(REAL_ENTER_REPLY, reply_to_msg_id=mid)
        elif txt == ".落云抉择 3":
            state4["act"] += 1
            if state4["act"] == 1:
                b.post_bot_message(REAL_ACT1_REPLY_3, reply_to_msg_id=mid)
            elif state4["act"] == 2:
                b.post_bot_message(REAL_ACT2_REPLY_3, reply_to_msg_id=mid)
            else:
                b.post_bot_message(FAILURE_ENDING_BROADCAST, reply_to_msg_id=None)

    r4 = await _run_luoyun_e2e(
        monkeypatch, member_ids=[2, 3], on_send_handler=_on_act3_fail
    )
    try:
        assert r4["run"].status == PlaybookRunStatus.FAILED
        cmds4 = [txt for _aid, _mid, txt in r4["sent_log"]]
        assert ".解散落云秘圃" not in cmds4
    finally:
        await r4["engine"].dispose()

    # 5) 3 名候选小号中前 2 名命中次数已用完（剩余仅 1 人 < min_success=2）：记录账号级冷却并短路中止，不强行进本
    def _on_all_members_quota_exhausted(b: _LuoyunFakeBus, aid: int, mid: int, txt: str):
        if txt == ".开启落云秘圃":
            b.post_bot_message(REAL_OPEN_REPLY_3P, reply_to_msg_id=mid)
        elif txt == ".加入落云秘圃 680":
            b.post_bot_message("你的今日次数已用完，无法加入落云秘圃。", reply_to_msg_id=mid)

    r5 = await _run_luoyun_e2e(
        monkeypatch, member_ids=[2, 3, 4], on_send_handler=_on_all_members_quota_exhausted
    )
    try:
        assert r5["run"].status == PlaybookRunStatus.QUOTA_EXHAUSTED
        cmds5 = [txt for _aid, _mid, txt in r5["sent_log"]]
        assert ".进入落云秘圃" not in cmds5
        assert [c.account_id for c in r5["cooldowns"]] == [2, 3]
        assert len([c for c in cmds5 if c == ".加入落云秘圃 680"]) == 2
    finally:
        await r5["engine"].dispose()


# ==============================================================================
# AC06: 命令集 API 导入/preserve 重导/导出往返 与 三层限流容量核算
# ==============================================================================


@pytest.mark.asyncio
async def test_ac06_api_import_preserve_export_and_rate_capacity(monkeypatch):
    """验证 /api/command-sets/import dry_run、首次导入、preserve 保留自定义 vars/trigger、导出往返与限流容量。"""
    only_raw = _load_only_pack_dict()
    full_raw = _load_full_template_dict()
    pb_def = only_raw["playbooks"][0]

    # 1) 静态三层限流容量核算：5 人最坏 9 条群消息 / 单号最多 5 条
    cap = PlaybookService.estimate_rate_capacity(
        roles=pb_def["roles"],
        steps=pb_def["steps"],
        vars_map=pb_def["vars"],
        rate_limit_enabled=True,
        group_rate_limit=25,
        global_rate_limit=30,
        account_rate_limit=10,
        rate_window_seconds=60,
    )
    assert cap.count_unknown_roles == []
    assert cap.estimated_peak_group_messages <= 9
    assert cap.estimated_peak_group_messages == 9
    assert cap.estimated_peak_account_messages <= 5
    assert cap.estimated_peak_account_messages == 5
    assert cap.is_sufficient is True

    # 2) HTTP API 导入预览 / 首次导入 / 修改用户配置 / preserve 重导 / 导出往返
    async def _noop_sync(_pb):
        return None

    monkeypatch.setattr(PlaybookService, "sync_scheduler_job", staticmethod(_noop_sync))

    engine, factory = await _make_db()
    admin_user = AdminUser(id=1, username="admin", password_hash="x", is_active=True)

    async def _override_get_db():
        async with factory() as session:
            yield session

    app.dependency_overrides[get_db] = _override_get_db
    app.dependency_overrides[get_current_admin_user] = lambda: admin_user
    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://testserver"
        ) as client:
            # dry_run 预览：不落库
            r_dry = await client.post(
                "/api/command-sets/import",
                params={"dry_run": "true"},
                json=only_raw,
            )
            assert r_dry.status_code == 200
            assert r_dry.json()["success"] is True
            assert r_dry.json()["data"]["playbooks_created"] == 1
            assert r_dry.json()["data"]["tasks_created"] == 0

            async with factory() as db:
                assert len((await db.execute(select(Playbook))).scalars().all()) == 0

            # 首次正式导入
            r_apply = await client.post(
                "/api/command-sets/import",
                params={"dry_run": "false"},
                json=only_raw,
            )
            assert r_apply.status_code == 200
            assert r_apply.json()["success"] is True
            assert r_apply.json()["data"]["playbooks_created"] == 1

            # 模拟管理员将 vars 切换为通用路线 1-1-1 并配置 cron 定时触发
            async with factory() as db:
                pb_row = (
                    await db.execute(
                        select(Playbook).where(Playbook.code == "dungeon_luoyun_mipu")
                    )
                ).scalar_one()
                assert pb_row.group_id == 1
                assert pb_row.bot_identifier == "hantianzun*_bot"
                assert json.loads(pb_row.vars_json) == {
                    "act1_choice": "3",
                    "act2_choice": "3",
                    "act3_choice": "3",
                }
                pb_row.vars_json = json.dumps(
                    {"act1_choice": "1", "act2_choice": "1", "act3_choice": "1"},
                    ensure_ascii=False,
                )
                pb_row.trigger_type = "cron"
                pb_row.trigger_config = json.dumps({"hour": 20, "minute": 30})
                await db.commit()

            # 使用 conflict_mode=preserve 重新导入主模板：必须保留用户 vars 与 cron 触发器
            r_preserve = await client.post(
                "/api/command-sets/import",
                params={"dry_run": "false", "conflict_mode": "preserve"},
                json=full_raw,
            )
            assert r_preserve.status_code == 200
            preserve_body = r_preserve.json()
            assert preserve_body["success"] is True
            assert preserve_body["data"]["conflict_mode"] == "preserve"
            assert preserve_body["data"]["playbooks_updated"] == 1

            async with factory() as db:
                pb_after = (
                    await db.execute(
                        select(Playbook).where(Playbook.code == "dungeon_luoyun_mipu")
                    )
                ).scalar_one()
                assert json.loads(pb_after.vars_json) == {
                    "act1_choice": "1",
                    "act2_choice": "1",
                    "act3_choice": "1",
                }
                assert pb_after.trigger_type == "cron"
                assert json.loads(pb_after.trigger_config) == {"hour": 20, "minute": 30}

            # /api/command-sets/export 导出往返核验
            r_exp = await client.get("/api/command-sets/export")
            assert r_exp.status_code == 200
            exp_data = r_exp.json()["data"]
            assert len(exp_data["tasks"]) == 5
            assert len(exp_data["playbooks"]) == len(full_raw["playbooks"])
            exp_ly = next(
                p for p in exp_data["playbooks"] if p["code"] == "dungeon_luoyun_mipu"
            )
            assert exp_ly["group_name"] == "修仙"
            assert exp_ly["bot_identifier"] == "hantianzun*_bot"
            assert exp_ly["vars"] == {
                "act1_choice": "1",
                "act2_choice": "1",
                "act3_choice": "1",
            }
            assert exp_ly["trigger_type"] == "cron"
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()
