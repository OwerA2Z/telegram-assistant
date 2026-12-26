import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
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
from app.models.playbook_run import PlaybookRun, PlaybookRunStatus
from app.models.playbook_run_step import PlaybookRunStep
from app.schemas.command_set import CommandSetBundleV1 as CommandSetBundle
from app.services.command_set_service import CommandSetService
from app.services.playbook_quota import (
    compute_cooldown_until,
    get_playbook_quota_status,
)
from app.services.playbook_service import PlaybookService
from app.services.regex_matcher import evaluate_reply_text
from app.services.template_renderer import get_app_timezone
from app.workers.playbook_executor import PlaybookExecutor, PlaybookQuotaExceededError

me_module = importlib.import_module("app.services.message_engine")
pe_module = importlib.import_module("app.workers.playbook_executor")

REPO_ROOT = Path(__file__).resolve().parents[1]
FULL_TEMPLATE_PATH = (
    REPO_ROOT / "docs" / "command-sets" / "fanren-xiuxian-template.v1.json"
)
ONLY_PACK_PATH = (
    REPO_ROOT / "docs" / "command-sets" / "tianlan-caoyuan-only.v1.json"
)

# 实录截图原文（源自 docs/analysis/tianlan-caoyuan-dungeon-analysis.md）
REAL_OPEN_REPLY = (
    "【天澜草原】@SongYum（本周 0/2）要横穿天澜草原，2 分钟内发 .同行 加入"
    "（元婴以上，不同主魂，3–5 人）。\n"
    "每主魂每周 2 次有奖（打满不可再入）；集结中队长可 .请离 @道友。"
)
REAL_JOIN_MID_REPLIES = [
    "你加入了队伍（2/5，本周 1/2）。",
    "你加入了队伍（3/5，本周 0/2）。",
    "你加入了队伍（4/5，本周 1/2）。",
]
REAL_JOIN_FULL_REPLY = (
    "你加入了队伍（5/5，本周 0/2）。人已满，25 秒后启程，期间队长仍可 .请离 @道友 换人。"
)
REAL_DEPARTURE_BROADCAST = (
    "【天澜草原】@SongYum、@CqdOps、@MemberTwo、@MemberThree、@MemberFour 一行进了草原。"
    "天地一色，风吹草低，远处圣殿的白塔隐约可见。"
)
REAL_SHRINE_PROMPTS = [
    (
        "【天澜草原·第1站】前方是白狼圣殿。殿后的马蹄印又深又乱，少说十几骑。"
        "90 秒内投票：.潜行 或 .斩哨（踪迹 0）"
    ),
    (
        "【天澜草原·第2站】前方是青羊圣殿。殿后的马蹄印又深又乱，少说十几骑。"
        "90 秒内投票：.潜行 或 .斩哨（踪迹 1）"
    ),
    (
        "【天澜草原·第3站】前方是金鹰圣殿。圣殿的钟声一阵紧过一阵，像是在召人。"
        "90 秒内投票：.潜行 或 .斩哨（踪迹 2）"
    ),
]
REAL_SHRINE_SETTLES = [
    "【白狼圣殿·强哨】众人绕开白狼圣殿，伏在草里等巡哨过去，还是在泥地里留下了脚印。（踪迹 +1）",
    "【青羊圣殿·强哨】众人伏在草丛里避过青羊圣殿巡骑，马蹄声擦着土坡远去。（踪迹 +1）",
    "【金鹰圣殿·强哨】钟声渐渐停歇，众人趁夜色溜过金鹰圣殿外围。（踪迹 +1）",
]
REAL_PURSUIT_BROADCAST = (
    "【天澜草原·圣女追杀】天边亮起一道白光——天澜圣女林银屏到了。"
    "她身后跟着两位大仙师，手中一捏法诀，天上降下一头庞然圣兽的虚影：天澜圣兽的分身！\n"
    "60 秒内，可以有一人 .诱敌 把两位仙师引开（像韩立放出第二元婴那样）。圣兽要斗 4 回合。"
)
REAL_LURE_REPLY = "你引开了两位仙师。"
REAL_LURE_BROADCAST = (
    "【诱敌】@SongYum 化作一道遁光往东北去了，两位大仙师果然追了上去。"
)

# 三种实录圣兽动作描述与对应正确应对指令
BEAST_ACTION_BURROW = "圣兽前爪刨土，身子一缩，竟像要往地底钻去。"
BEAST_ACTION_POUNCE = "圣兽伏低前身，四爪扣进草皮，后腿绷得像拉满的弓。"
BEAST_ACTION_HOWL = "圣兽仰起头，喉间滚出一阵闷雷似的低鸣，众人耳中嗡嗡作响。"

REAL_EPILOGUE_BROADCAST = (
    "圣兽的虚影摇摇欲坠。众人合力祭起法器，一口古鼎当头罩下，"
    "把圣兽分身连同圣女的天澜圣鼎一并收了进去！林银屏脸色煞白，带着残余仙师退走了。"
)
REAL_SETTLE_BROADCAST = (
    "【天澜草原】收兽而归！\n"
    "@SongYum 修为+42000 灵石+2100（本周 1/2）\n"
    "@CqdOps 修为+42000 灵石+2100（本周 2/2）\n"
    "@MemberTwo 修为+42000 灵石+2100（本周 1/2）\n"
    "@MemberThree 修为+42000 灵石+2100（本周 2/2）\n"
    "@MemberFour 修为+42000 灵石+2100（本周 1/2）"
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
    yield "rlock-tok", asyncio.Event()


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
        db.add_all(
            [
                Group(
                    id=1,
                    owner_user_id=1,
                    name="修仙",
                    chat_id="-100999101",
                    is_active=True,
                ),
                Group(
                    id=2,
                    owner_user_id=1,
                    name="修仙主群",
                    chat_id="-100999102",
                    is_active=True,
                ),
            ]
        )
        await db.commit()
    return engine, session_factory


def _load_full_template_dict() -> dict[str, Any]:
    return json.loads(FULL_TEMPLATE_PATH.read_text(encoding="utf-8"))


def _load_only_pack_dict() -> dict[str, Any]:
    return json.loads(ONLY_PACK_PATH.read_text(encoding="utf-8"))


def _load_tianlan_playbook_dict() -> dict[str, Any]:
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
            wr["timeout_seconds"] = min(float(wr.get("timeout_seconds", 20)), 2.0)
            copy["wait_reply"] = wr
        if copy.get("type") == "wait":
            copy["poll_interval_seconds"] = 0.02
            copy["duration_seconds"] = min(float(copy.get("duration_seconds", 60)), 2.0)
        if copy.get("type") == "loop" and isinstance(copy.get("steps"), list):
            copy["steps"] = _shorten_step_delays(copy["steps"])
        out.append(copy)
    return out


@pytest.fixture(autouse=True)
def _isolate_bot_peer_cache():
    if hasattr(me_module.message_engine, "_bot_peer_cache"):
        me_module.message_engine._bot_peer_cache.clear()
    yield
    if hasattr(me_module.message_engine, "_bot_peer_cache"):
        me_module.message_engine._bot_peer_cache.clear()


def _patch_fast_runtime(
    monkeypatch,
    *,
    group_limit: int = 80,
    global_limit: int = 80,
    account_limit: int = 40,
):
    cfg = get_settings()
    monkeypatch.setattr(cfg, "GROUP_RATE_LIMIT", group_limit)
    monkeypatch.setattr(cfg, "GLOBAL_RATE_LIMIT", global_limit)
    monkeypatch.setattr(cfg, "ACCOUNT_RATE_LIMIT", account_limit)
    monkeypatch.setattr(cfg, "RATE_WINDOW_SECONDS", 60)
    monkeypatch.setattr(pe_module.task_executor, "account_send_lock", _ok_send_lock)
    if hasattr(me_module.message_engine, "_bot_peer_cache"):
        me_module.message_engine._bot_peer_cache.clear()

    async def _allow_all(_aid, _gid):
        return {"allowed": True, "reason": ""}

    monkeypatch.setattr(pe_module.rate_limiter, "check_all", _allow_all)


class _TianlanFakeBus:
    """高保真 5 人群聊总线模拟器，支持自定义每阶段 Bot 响应并校验零跨 I/O DB Session。"""

    def __init__(
        self,
        *,
        bot_user_id: int = 99002,
        bot_username: str = "hantianzun_bot",
        tracker: Optional[_TrackingSessionFactory] = None,
    ):
        self.bot_user_id = bot_user_id
        self.bot_username = bot_username
        self.tracker = tracker
        self.next_id = 500
        self.messages: list[dict[str, Any]] = []
        self.sent_log: list[tuple[int, int, str]] = []
        self.user_profiles: dict[int, tuple[int, Optional[str], str]] = {}
        self.on_send = None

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
            account_id, (2000 + account_id, f"acc{account_id}", f"Acc{account_id}")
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
            account_id, (2000 + account_id, f"acc{account_id}", f"Acc{account_id}")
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
                return SimpleNamespace(id=-100999101, title="修仙")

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


def _build_5_accounts() -> list[Account]:
    profiles = [
        (1, "韩立", "+8613800001001", "SongYum"),
        (2, "小号甲", "+8613800001002", "CqdOps"),
        (3, "小号乙", "+8613800001003", "MemberTwo"),
        (4, "小号丙", "+8613800001004", "MemberThree"),
        (5, "小号丁", "+8613800001005", "MemberFour"),
    ]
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


def _register_5_accounts_on_bus(bus: _TianlanFakeBus) -> None:
    bus.register_account(1, 2001, "SongYum", "韩立")
    bus.register_account(2, 2002, "CqdOps", "小号甲")
    bus.register_account(3, 2003, "MemberTwo", "小号乙")
    bus.register_account(4, 2004, "MemberThree", "小号丙")
    bus.register_account(5, 2005, "MemberFour", "小号丁")


# ==============================================================================
# 1. 独立包与总模板一致性、Schema 校验与 /api/command-sets 导入导出往返测试
# ==============================================================================


@pytest.mark.asyncio
async def test_tianlan_pack_consistency_and_api_import_export_roundtrip():
    only_raw = _load_only_pack_dict()
    full_raw = _load_full_template_dict()

    # 独立包默认群名与 Bot 标识约定核查
    assert only_raw["defaults"]["group_name"] == "修仙"
    assert only_raw["defaults"]["bot_identifier"] == "hantianzun*_bot"
    assert only_raw["tasks"] == []
    assert len(only_raw["playbooks"]) == 1

    # 独立包与总模板中的 dungeon_tianlan_caoyuan 必须完全一致，且均显式绑定目标群与 Bot
    pb_only = only_raw["playbooks"][0]
    assert pb_only["group_name"] == "修仙"
    assert pb_only["bot_identifier"] == "hantianzun*_bot"
    pb_in_full = [
        p for p in full_raw["playbooks"] if p["code"] == "dungeon_tianlan_caoyuan"
    ]
    assert len(pb_in_full) == 1
    assert pb_only == pb_in_full[0]

    # 均通过 CommandSetBundle Schema 严格校验
    only_bundle = CommandSetBundle.model_validate(only_raw)
    full_bundle = CommandSetBundle.model_validate(full_raw)
    assert len(only_bundle.playbooks) == 1
    assert len(full_bundle.tasks) == 5
    assert len(full_bundle.playbooks) >= 12

    # 通过 FastAPI 路由 /api/command-sets/import (dry_run & apply) 与 /export 实测往返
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
            # 1) 独立包 dry_run 预览
            resp_dry = await client.post(
                "/api/command-sets/import",
                params={"dry_run": "true"},
                json=only_raw,
            )
            assert resp_dry.status_code == 200
            body_dry = resp_dry.json()
            assert body_dry["success"] is True
            assert body_dry["data"]["playbooks_created"] == 1
            assert body_dry["data"]["tasks_created"] == 0

            # 2) 独立包正式导入 apply
            resp_apply = await client.post(
                "/api/command-sets/import",
                params={"dry_run": "false"},
                json=only_raw,
            )
            assert resp_apply.status_code == 200
            body_apply = resp_apply.json()
            assert body_apply["success"] is True
            assert body_apply["data"]["playbooks_created"] == 1

            # 3) 导出回读核对目标群、Bot、配额与关键步骤
            resp_exp = await client.get("/api/command-sets/export")
            assert resp_exp.status_code == 200
            exp_data = resp_exp.json()["data"]
            assert len(exp_data["playbooks"]) == 1
            tl_exp = exp_data["playbooks"][0]
            assert tl_exp["code"] == "dungeon_tianlan_caoyuan"
            assert tl_exp["group_id"] == 1
            assert tl_exp["group_name"] == "修仙"
            assert tl_exp["bot_identifier"] == "hantianzun*_bot"
            assert tl_exp["quota_period"] == "weekly"
            assert tl_exp["quota_max_runs"] == 2
            assert tl_exp["quota_reset_time"] == "00:00"
            assert tl_exp["quota_week_start_day"] == 1
            open_st = next(s for s in tl_exp["steps"] if s["id"] == "open_tianlan")
            join_st = next(s for s in tl_exp["steps"] if s["id"] == "members_join")
            assert open_st["wait_reply"]["quota_exhausted_scope"] == "account"
            assert join_st["wait_reply"]["quota_exhausted_scope"] == "account"

            # 4) 合并总模板 dry_run & apply（已导入的 dungeon_tianlan_caoyuan 应幂等更新且不被全局默认值覆盖）
            resp_full_dry = await client.post(
                "/api/command-sets/import",
                params={"dry_run": "true"},
                json=full_raw,
            )
            assert resp_full_dry.status_code == 200
            assert resp_full_dry.json()["success"] is True
            assert resp_full_dry.json()["data"]["playbooks_updated"] == 1

            resp_full_apply = await client.post(
                "/api/command-sets/import",
                params={"dry_run": "false"},
                json=full_raw,
            )
            assert resp_full_apply.status_code == 200
            assert resp_full_apply.json()["success"] is True
            assert (
                resp_full_apply.json()["data"]["playbooks_created"]
                + resp_full_apply.json()["data"]["playbooks_updated"]
                == len(full_raw["playbooks"])
            )

            # 5) 总模板导出验证全量往返无损：天澜草原仍保持「修仙」/hantianzun*_bot，旧剧本仍继承全局默认
            resp_full_exp = await client.get("/api/command-sets/export")
            assert resp_full_exp.status_code == 200
            full_exp = resp_full_exp.json()["data"]
            assert len(full_exp["tasks"]) == 5
            assert len(full_exp["playbooks"]) == len(full_raw["playbooks"])
            exp_by_code = {p["code"]: p for p in full_exp["playbooks"]}
            assert "dungeon_tianlan_caoyuan" in exp_by_code
            tl_after_full = exp_by_code["dungeon_tianlan_caoyuan"]
            assert tl_after_full["group_id"] == 1
            assert tl_after_full["group_name"] == "修仙"
            assert tl_after_full["bot_identifier"] == "hantianzun*_bot"
            # 历史剧本保留总模板全局默认语义
            ym_after_full = exp_by_code["dungeon_yinming_zhidi"]
            assert ym_after_full["group_id"] == 2
            assert ym_after_full["group_name"] == "修仙主群"
            assert ym_after_full["bot_identifier"] == "@your_xiuxian_bot"
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()


# ==============================================================================
# 2. 限流容量核算、实录防坑关键词与变量净化测试
# ==============================================================================


def test_tianlan_capacity_estimation():
    """验证 5 人团满 5 回合最坏峰值（群 41 条 / 队长 5 条 / 队员 9 条）与限流阈值行为。"""
    pb = _load_tianlan_playbook_dict()

    # 单群限流 25 时明确提示容量不足
    cap_low = PlaybookService.estimate_rate_capacity(
        roles=pb["roles"],
        steps=pb["steps"],
        vars_map=pb["vars"],
        rate_limit_enabled=True,
        group_rate_limit=25,
        global_rate_limit=50,
        account_rate_limit=15,
        rate_window_seconds=60,
    )
    assert cap_low.estimated_peak_group_messages is not None
    assert cap_low.estimated_peak_group_messages <= 41
    assert cap_low.estimated_peak_account_messages is not None
    assert cap_low.estimated_peak_account_messages <= 9
    assert cap_low.is_sufficient is False
    assert cap_low.warning is not None

    # 调高单群与全局限流 >= 45 时放行
    cap_ok = PlaybookService.estimate_rate_capacity(
        roles=pb["roles"],
        steps=pb["steps"],
        vars_map=pb["vars"],
        rate_limit_enabled=True,
        group_rate_limit=45,
        global_rate_limit=45,
        account_rate_limit=15,
        rate_window_seconds=60,
    )
    assert cap_ok.is_sufficient is True

    # 关闭限流时直接放行
    cap_off = PlaybookService.estimate_rate_capacity(
        roles=pb["roles"],
        steps=pb["steps"],
        vars_map=pb["vars"],
        rate_limit_enabled=False,
    )
    assert cap_off.is_sufficient is True


@pytest.mark.asyncio
async def test_tianlan_real_transcript_guards_and_var_sanitization():
    pb = _load_tianlan_playbook_dict()
    open_st = next(s for s in pb["steps"] if s["id"] == "open_tianlan")
    join_st = next(s for s in pb["steps"] if s["id"] == "members_join")
    san_shrine = next(s for s in pb["steps"] if s["id"] == "sanitize_shrine_action")
    san_beast = next(
        s for s in pb["steps"] if s["id"] == "sanitize_default_beast_action"
    )
    shrine_loop = next(s for s in pb["steps"] if s["id"] == "shrine_loop")
    wait_shrine = next(
        s for s in shrine_loop["steps"] if s["id"] == "wait_shrine_prompt"
    )
    beast_loop = next(s for s in pb["steps"] if s["id"] == "beast_loop")
    wait_beast = next(s for s in beast_loop["steps"] if s["id"] == "wait_beast_prompt")
    map_beast = next(s for s in beast_loop["steps"] if s["id"] == "map_beast_action")
    fallback_beast = next(
        s for s in beast_loop["steps"] if s["id"] == "fallback_beast_action"
    )

    # 防坑 1：开团实录文案含「打满不可再入」，必须命中 success，绝不误判 quota_exhausted / failure
    res_open = evaluate_reply_text(
        REAL_OPEN_REPLY,
        success_keywords=open_st["wait_reply"]["success_keywords"],
        failure_keywords=open_st["wait_reply"]["failure_keywords"],
        quota_exhausted_keywords=open_st["wait_reply"]["quota_exhausted_keywords"],
    )
    assert res_open["matched_status"] == "success"

    # 防坑 2：第 2~4 人及第 5 人实录加入文案含「人已满，25 秒后启程」，必须全部命中 success
    for txt in [*REAL_JOIN_MID_REPLIES, REAL_JOIN_FULL_REPLY]:
        res_join = evaluate_reply_text(
            txt,
            success_keywords=join_st["wait_reply"]["success_keywords"],
            failure_keywords=join_st["wait_reply"]["failure_keywords"],
            quota_exhausted_keywords=join_st["wait_reply"]["quota_exhausted_keywords"],
        )
        assert res_join["matched_status"] == "success", f"入队文案误判: {txt}"

    # 防坑 3：正常三座圣殿、圣女追杀与以鼎收兽题面（含「阵脚 3」）绝不命中 early_exit_keywords
    for p in REAL_SHRINE_PROMPTS:
        assert not any(kw in p for kw in wait_shrine["early_exit_keywords"])
    for action_desc in (BEAST_ACTION_BURROW, BEAST_ACTION_POUNCE, BEAST_ACTION_HOWL):
        prompt = (
            f"【以鼎收兽·第2/4回合】{action_desc}\n"
            "60 秒内：.闪避 / .稳心 / .封地 （圣兽气势 2，阵脚 3）"
        )
        assert not any(kw in prompt for kw in wait_beast["early_exit_keywords"])

    # 防坑 4：变量白名单净化 + 三种圣兽动作映射 + reset_vars 未知回退
    engine, factory = await _make_db()
    try:
        async with factory() as db:
            pb_row = Playbook(
                owner_user_id=1,
                code="tl_check",
                name="tl",
                group_id=1,
                roles_json="{}",
                steps_json="[]",
                on_failure_steps_json="[]",
            )
            db.add(pb_row)
            await db.flush()
            run_row = PlaybookRun(
                playbook_id=pb_row.id,
                owner_user_id=1,
                status=PlaybookRunStatus.RUNNING,
                execution_token="tok-tl",
                snapshot_json="{}",
            )
            db.add(run_row)
            await db.commit()
            run_id = run_row.id

        executor = PlaybookExecutor()
        malicious_vars = {
            "shrine_action": ".转账 @hacker 99999",
            "default_beast_action": ".丢弃 灵石",
        }
        ctx: dict[str, Any] = {}
        await executor._execute_map_var_step(
            step=san_shrine,
            step_index=0,
            step_path="sanitize_shrine_action",
            phase="main",
            run_id=run_id,
            execution_token="tok-tl",
            context_vars=ctx,
            playbook_vars=malicious_vars,
            db_factory=factory,
        )
        await executor._execute_map_var_step(
            step=san_beast,
            step_index=1,
            step_path="sanitize_default_beast_action",
            phase="main",
            run_id=run_id,
            execution_token="tok-tl",
            context_vars=ctx,
            playbook_vars=malicious_vars,
            db_factory=factory,
        )
        assert ctx["safe_shrine_action"] == ".潜行"
        assert ctx["safe_default_beast_action"] == ".闪避"

        # 合法自定义值（含不带点的裸词）正常放行
        valid_vars = {"shrine_action": "斩哨", "default_beast_action": ".稳心"}
        await executor._execute_map_var_step(
            step=san_shrine,
            step_index=2,
            step_path="sanitize_shrine_valid",
            phase="main",
            run_id=run_id,
            execution_token="tok-tl",
            context_vars=ctx,
            playbook_vars=valid_vars,
            db_factory=factory,
        )
        await executor._execute_map_var_step(
            step=san_beast,
            step_index=3,
            step_path="sanitize_beast_valid",
            phase="main",
            run_id=run_id,
            execution_token="tok-tl",
            context_vars=ctx,
            playbook_vars=valid_vars,
            db_factory=factory,
        )
        assert ctx["safe_shrine_action"] == ".斩哨"
        assert ctx["safe_default_beast_action"] == ".稳心"

        # 验证三种实录圣兽动作精确映射
        for idx, (desc, expected_cmd) in enumerate(
            [
                (BEAST_ACTION_BURROW, ".封地"),
                (BEAST_ACTION_POUNCE, ".闪避"),
                (BEAST_ACTION_HOWL, ".稳心"),
            ]
        ):
            for rv in beast_loop["reset_vars"]:
                ctx.pop(rv, None)
            ctx["beast_prompt"] = (
                f"【以鼎收兽·第{idx + 1}/4回合】{desc}\n"
                "60 秒内：.闪避 / .稳心 / .封地 （圣兽气势 3，阵脚 3）"
            )
            await executor._execute_map_var_step(
                step=map_beast,
                step_index=10 + idx,
                step_path=f"map_beast_{idx}",
                phase="main",
                run_id=run_id,
                execution_token="tok-tl",
                context_vars=ctx,
                playbook_vars=valid_vars,
                db_factory=factory,
            )
            assert ctx.get("beast_action") == expected_cmd

        # 未知动作经 reset_vars 后不残留上一轮，正确回退净化默认值 .稳心
        for rv in beast_loop["reset_vars"]:
            ctx.pop(rv, None)
        ctx["beast_prompt"] = (
            "【以鼎收兽·第4/4回合】圣兽双目赤红，周身灵雾翻涌。\n"
            "60 秒内：.闪避 / .稳心 / .封地 （圣兽气势 1，阵脚 3）"
        )
        await executor._execute_map_var_step(
            step=map_beast,
            step_index=20,
            step_path="map_beast_unknown",
            phase="main",
            run_id=run_id,
            execution_token="tok-tl",
            context_vars=ctx,
            playbook_vars=valid_vars,
            db_factory=factory,
        )
        assert "beast_action" not in ctx
        await executor._execute_map_var_step(
            step=fallback_beast,
            step_index=21,
            step_path="fallback_beast_unknown",
            phase="main",
            run_id=run_id,
            execution_token="tok-tl",
            context_vars=ctx,
            playbook_vars=valid_vars,
            db_factory=factory,
        )
        assert ctx["beast_action"] == ".稳心"
    finally:
        await engine.dispose()


# ==============================================================================
# 3. 5 人全流程仿真 E2E 回归（3/4/5 动态回合、气势归 0 提前收兽、队长诱敌隔离、失败中止、周常冷却）
# ==============================================================================


async def _run_tianlan_e2e_scenario(
    monkeypatch,
    *,
    declared_total_rounds: int = 4,
    beast_rounds: Optional[list[tuple[str, str, str]]] = None,
    combine_departure_with_shrine1: bool = False,
    wipeout_at_shrine: Optional[int] = None,
    wipeout_at_beast_round: Optional[int] = None,
    wipeout_after_final_beast_round: bool = False,
    override_vars: Optional[dict[str, Any]] = None,
    fixed_now: Optional[datetime] = None,
    reuse_db: Optional[tuple[Any, Any, int]] = None,
) -> dict[str, Any]:
    """
    运行一局完整的 5 人「天澜草原」仿真 E2E。
    beast_rounds: 列表元素为 (圣兽动作描述, 招式名, 期望指令)，长度可小于 declared_total_rounds 以模拟气势提前归 0 收兽。
    """
    _patch_fast_runtime(monkeypatch)
    if reuse_db is None:
        engine, raw_factory = await _make_db()
        tl_pb = _load_tianlan_playbook_dict()
        # 剥离导入包级 group_name（由 CommandSetService 映射到 group_id），保留剧本自身 bot_identifier
        assert tl_pb.pop("group_name") == "修仙"
        assert tl_pb.get("bot_identifier") == "hantianzun*_bot"
        tl_pb["steps"] = _shorten_step_delays(tl_pb["steps"])
        tl_pb["roles"]["leader"]["selector"] = {
            "mode": "explicit",
            "account_ids": [1],
        }
        tl_pb["roles"]["members"]["selector"] = {
            "mode": "explicit",
            "account_ids": [2, 3, 4, 5],
        }
        async with raw_factory() as db:
            db.add_all(_build_5_accounts())
            await db.commit()
            pb = await PlaybookService.create(
                db,
                owner_user_id=1,
                group_id=1,
                sync_scheduler=False,
                **tl_pb,
            )
            await db.commit()
            pb_id = pb.id
    else:
        engine, raw_factory, pb_id = reuse_db

    tracker = _TrackingSessionFactory(raw_factory)
    bus = _TianlanFakeBus(tracker=tracker)
    _register_5_accounts_on_bus(bus)

    # 默认 4 回合局在第 3 回合气势归 0 提前收兽（完整覆盖 3 种动作映射）
    rounds_plan = list(
        beast_rounds
        if beast_rounds is not None
        else [
            (BEAST_ACTION_BURROW, "遁地", ".封地"),
            (BEAST_ACTION_POUNCE, "扑击", ".闪避"),
            (BEAST_ACTION_HOWL, "音波低鸣", ".稳心"),
        ]
    )

    state: dict[str, Any] = {
        "join_count": 0,
        "shrine_idx": 0,
        "shrine_votes": 0,
        "lured": False,
        "beast_idx": 0,
        "beast_votes": 0,
        "beast_voters": [],
    }

    def _post_beast_prompt(b: _TianlanFakeBus, idx: int) -> None:
        desc, _move_name, _expected = rounds_plan[idx]
        momentum = max(1, len(rounds_plan) - idx)
        b.post_bot_message(
            f"【以鼎收兽·第{idx + 1}/{declared_total_rounds}回合】{desc}\n"
            f"60 秒内：.闪避 / .稳心 / .封地 （圣兽气势 {momentum}，阵脚 3）"
        )

    def _on_send(b: _TianlanFakeBus, aid: int, mid: int, txt: str):
        if txt == ".天澜草原":
            b.post_bot_message(REAL_OPEN_REPLY, reply_to_msg_id=mid)
        elif txt == ".同行":
            state["join_count"] += 1
            jc = state["join_count"]
            if jc < 4:
                b.post_bot_message(REAL_JOIN_MID_REPLIES[jc - 1], reply_to_msg_id=mid)
            else:
                b.post_bot_message(REAL_JOIN_FULL_REPLY, reply_to_msg_id=mid)
                if combine_departure_with_shrine1:
                    b.post_bot_message(
                        f"{REAL_DEPARTURE_BROADCAST}\n{REAL_SHRINE_PROMPTS[0]}"
                    )
                else:
                    b.post_bot_message(REAL_DEPARTURE_BROADCAST)
                    b.post_bot_message(REAL_SHRINE_PROMPTS[0])
        elif txt in (".潜行", ".斩哨"):
            verb = "潜行" if txt == ".潜行" else "斩哨"
            b.post_bot_message(f"你主张{verb}。", reply_to_msg_id=mid)
            state["shrine_votes"] += 1
            if state["shrine_votes"] == 5:
                cur_s = state["shrine_idx"]
                state["shrine_votes"] = 0
                state["shrine_idx"] += 1
                b.post_bot_message(REAL_SHRINE_SETTLES[cur_s])
                if wipeout_at_shrine == cur_s + 1:
                    b.post_bot_message("【天澜草原】巡骑合围，队伍全军覆没，挑战失败！")
                elif state["shrine_idx"] < 3:
                    b.post_bot_message(REAL_SHRINE_PROMPTS[state["shrine_idx"]])
                else:
                    b.post_bot_message(
                        REAL_PURSUIT_BROADCAST.replace(
                            "圣兽要斗 4 回合。",
                            f"圣兽要斗 {declared_total_rounds} 回合。",
                        )
                    )
        elif txt == ".诱敌":
            assert aid == 1, "仅队长允许执行 .诱敌"
            state["lured"] = True
            b.post_bot_message(REAL_LURE_REPLY, reply_to_msg_id=mid)
            b.post_bot_message(REAL_LURE_BROADCAST)
            _post_beast_prompt(b, 0)
        elif txt in (".封地", ".闪避", ".稳心"):
            # 严格断言：已诱敌的队长（aid=1）绝不可在以鼎收兽阶段发招
            assert aid != 1, "队长已执行 .诱敌，严禁参与【以鼎收兽】阶段"
            reply_map = {
                ".封地": "你准备封地。",
                ".闪避": "你准备闪避。",
                ".稳心": "你准备稳心。",
            }
            b.post_bot_message(reply_map[txt], reply_to_msg_id=mid)
            state["beast_votes"] += 1
            state["beast_voters"].append((state["beast_idx"] + 1, aid, txt))
            if state["beast_votes"] == 4:
                cur_b = state["beast_idx"]
                _desc, move_name, _expected = rounds_plan[cur_b]
                state["beast_votes"] = 0
                state["beast_idx"] += 1
                rem_momentum = max(0, len(rounds_plan) - state["beast_idx"])
                b.post_bot_message(
                    f"【第{cur_b + 1}回合】圣兽这一下是{move_name}，"
                    f"4/4 人应对得当，它的气势弱了一截（气势 {rem_momentum}）。"
                )
                if wipeout_at_beast_round == cur_b + 1:
                    b.post_bot_message(
                        "【天澜草原】众人阵脚溃散，圣兽破阵而出，全军覆没！"
                    )
                elif state["beast_idx"] < len(rounds_plan):
                    _post_beast_prompt(b, state["beast_idx"])
                elif wipeout_after_final_beast_round:
                    b.post_bot_message("【天澜草原】力竭不支，全军覆没，挑战失败！")
                else:
                    # 剧情收尾 + 终局奖励播报
                    b.post_bot_message(REAL_EPILOGUE_BROADCAST)
                    b.post_bot_message(REAL_SETTLE_BROADCAST)

    bus.on_send = _on_send

    monkeypatch.setattr(
        me_module.telethon_manager,
        "get_client",
        lambda s, b=bus: asyncio.sleep(0, result=b.make_client(int(s[-1]))),
    )

    executor = PlaybookExecutor()
    if fixed_now is not None:
        monkeypatch.setattr(executor, "_now_wall", lambda: fixed_now)

    run_row = await executor.trigger_run(
        pb_id, 1, tracker, override_vars=override_vars, wait_completion=True
    )
    assert run_row is not None
    if fixed_now is not None:
        async with raw_factory() as db:
            db_run = (
                await db.execute(select(PlaybookRun).where(PlaybookRun.id == run_row.id))
            ).scalar_one()
            db_run.created_at = fixed_now
            db_run.started_at = fixed_now
            db_run.completed_at = fixed_now
            await db.commit()
            run_row = db_run

    async with raw_factory() as db:
        step_rows = (
            await db.execute(
                select(PlaybookRunStep)
                .where(PlaybookRunStep.run_id == run_row.id)
                .order_by(PlaybookRunStep.id.asc())
            )
        ).scalars().all()

    return {
        "engine": engine,
        "raw_factory": raw_factory,
        "pb_id": pb_id,
        "run": run_row,
        "steps": step_rows,
        "sent_log": bus.sent_log,
        "beast_voters": state["beast_voters"],
        "tracker": tracker,
    }


@pytest.mark.asyncio
async def test_e2e_4round_early_capture_at_round3_and_leader_lure_isolation(
    monkeypatch,
):
    """
    核心实录回放：4 回合局在第 3 回合气势归 0 提前收兽。
    验证：3 站全员 5 人 .潜行、队长独占 .诱敌、3 种圣兽动作映射（遁地->.封地 / 扑击->.闪避 / 低鸣->.稳心）、
    队长彻底不参与收兽、early_exit_keywords 捕获收兽而归不死等第 4 回合。
    """
    res = await _run_tianlan_e2e_scenario(
        monkeypatch,
        declared_total_rounds=4,
        beast_rounds=[
            (BEAST_ACTION_BURROW, "遁地", ".封地"),
            (BEAST_ACTION_POUNCE, "扑击", ".闪避"),
            (BEAST_ACTION_HOWL, "音波低鸣", ".稳心"),
        ],
    )
    try:
        assert res["run"].status == PlaybookRunStatus.COMPLETED
        assert res["tracker"].active_sessions == 0

        # 总消息数：1(.天澜草原) + 4(.同行) + 3*5(.潜行) + 1(.诱敌) + 3*4(收兽) = 33
        sent = [(aid, txt) for aid, _mid, txt in res["sent_log"]]
        assert len(sent) == 33
        assert sent[0] == (1, ".天澜草原")
        assert sent[1:5] == [(2, ".同行"), (3, ".同行"), (4, ".同行"), (5, ".同行")]
        # 3 站圣殿全员 5 人发送 .潜行
        expected_shrine = [(aid, ".潜行") for aid in (1, 2, 3, 4, 5)] * 3
        assert sent[5:20] == expected_shrine
        # 圣女追杀由队长独占 .诱敌
        assert sent[20] == (1, ".诱敌")
        # 以鼎收兽 3 回合仅由 4 名队员发送对应三选一指令，队长 (aid=1) 绝不出现
        expected_beast = (
            [(aid, ".封地") for aid in (2, 3, 4, 5)]
            + [(aid, ".闪避") for aid in (2, 3, 4, 5)]
            + [(aid, ".稳心") for aid in (2, 3, 4, 5)]
        )
        assert sent[21:] == expected_beast
        assert all(aid != 1 for _r, aid, _cmd in res["beast_voters"])
    finally:
        await res["engine"].dispose()


@pytest.mark.asyncio
async def test_e2e_dynamic_3_and_5_rounds_plus_combined_departure_and_zhanshao(
    monkeypatch,
):
    """覆盖动态 3 回合、满打 5 回合（走 wait_final_settle）、启程与第 1 站合并播报及 .斩哨 自定义变量。"""
    # 场景 A：3 回合局（第 X/3 回合）+ 启程与第 1 站合条播报 + 自定义 vars.shrine_action=".斩哨"
    res3 = await _run_tianlan_e2e_scenario(
        monkeypatch,
        declared_total_rounds=3,
        beast_rounds=[
            (BEAST_ACTION_HOWL, "音波低鸣", ".稳心"),
            (BEAST_ACTION_BURROW, "遁地", ".封地"),
            (BEAST_ACTION_POUNCE, "扑击", ".闪避"),
        ],
        combine_departure_with_shrine1=True,
        override_vars={"shrine_action": ".斩哨"},
    )
    try:
        assert res3["run"].status == PlaybookRunStatus.COMPLETED
        sent3 = [(aid, txt) for aid, _mid, txt in res3["sent_log"]]
        assert len(sent3) == 33
        assert sent3[5:20] == [(aid, ".斩哨") for aid in (1, 2, 3, 4, 5)] * 3
        assert sent3[21:] == (
            [(aid, ".稳心") for aid in (2, 3, 4, 5)]
            + [(aid, ".封地") for aid in (2, 3, 4, 5)]
            + [(aid, ".闪避") for aid in (2, 3, 4, 5)]
        )
    finally:
        await res3["engine"].dispose()

    # 场景 B：5 回合满打局（第 X/5 回合，不触发 loop early_exit，由 wait_final_settle 正常结算）
    res5 = await _run_tianlan_e2e_scenario(
        monkeypatch,
        declared_total_rounds=5,
        beast_rounds=[
            (BEAST_ACTION_BURROW, "遁地", ".封地"),
            (BEAST_ACTION_POUNCE, "扑击", ".闪避"),
            (BEAST_ACTION_HOWL, "音波低鸣", ".稳心"),
            (BEAST_ACTION_POUNCE, "扑击", ".闪避"),
            (BEAST_ACTION_BURROW, "遁地", ".封地"),
        ],
    )
    try:
        assert res5["run"].status == PlaybookRunStatus.COMPLETED
        sent5 = [(aid, txt) for aid, _mid, txt in res5["sent_log"]]
        # 满 5 回合共 1 + 4 + 15 + 1 + 20 = 41 条消息（队长 5 条，每名队员 9 条）
        assert len(sent5) == 41
        assert sum(1 for aid, _ in sent5 if aid == 1) == 5
        for member_id in (2, 3, 4, 5):
            assert sum(1 for aid, _ in sent5 if aid == member_id) == 9
    finally:
        await res5["engine"].dispose()


@pytest.mark.asyncio
async def test_e2e_early_failure_wipeout_and_weekly_quota_reset(monkeypatch):
    """覆盖圣殿团灭、收兽中途阵脚溃散、第 5 回合末局失败（均判 FAILED 且不扣周配额）及周配额 2/2 拦截与跨周重置。"""
    tz = get_app_timezone()
    now_local = datetime.now(tz)
    this_monday_local = (now_local - timedelta(days=now_local.weekday())).replace(
        hour=0, minute=5, second=0, microsecond=0
    )
    wed_utc = (this_monday_local - timedelta(days=5)).astimezone(timezone.utc)
    next_mon_utc = now_local.astimezone(timezone.utc)

    # 1. 第 1 站圣殿团灭 -> FAILED，不扣本地周配额
    res_fail_shrine = await _run_tianlan_e2e_scenario(
        monkeypatch, wipeout_at_shrine=1, fixed_now=wed_utc
    )
    engine, raw_factory, pb_id = (
        res_fail_shrine["engine"],
        res_fail_shrine["raw_factory"],
        res_fail_shrine["pb_id"],
    )
    try:
        assert res_fail_shrine["run"].status == PlaybookRunStatus.FAILED

        # 2. 以鼎收兽第 2 回合阵脚溃散 -> verify_early_exit 拒绝并判 FAILED
        res_fail_beast = await _run_tianlan_e2e_scenario(
            monkeypatch,
            wipeout_at_beast_round=2,
            fixed_now=wed_utc + timedelta(minutes=1),
            reuse_db=(engine, raw_factory, pb_id),
        )
        assert res_fail_beast["run"].status == PlaybookRunStatus.FAILED

        # 3. 满 5 回合后末局失败 -> wait_final_settle 命中 failure_keywords 判 FAILED
        res_fail_final = await _run_tianlan_e2e_scenario(
            monkeypatch,
            declared_total_rounds=5,
            beast_rounds=[
                (BEAST_ACTION_BURROW, "遁地", ".封地"),
                (BEAST_ACTION_POUNCE, "扑击", ".闪避"),
                (BEAST_ACTION_HOWL, "音波低鸣", ".稳心"),
                (BEAST_ACTION_POUNCE, "扑击", ".闪避"),
                (BEAST_ACTION_HOWL, "音波低鸣", ".稳心"),
            ],
            wipeout_after_final_beast_round=True,
            fixed_now=wed_utc + timedelta(minutes=2),
            reuse_db=(engine, raw_factory, pb_id),
        )
        assert res_fail_final["run"].status == PlaybookRunStatus.FAILED

        # 3 次失败后本地周配额仍为 0/2
        async with raw_factory() as db:
            pb = (
                await db.execute(select(Playbook).where(Playbook.id == pb_id))
            ).scalar_one()
            q0 = await get_playbook_quota_status(db, pb, now=wed_utc + timedelta(minutes=3))
            assert q0.used_count == 0
            assert q0.is_exhausted is False

        # 4. 本周成功通关 2 次 -> 第 3 次被 PlaybookQuotaExceededError 拦截
        for i in range(2):
            res_ok = await _run_tianlan_e2e_scenario(
                monkeypatch,
                fixed_now=wed_utc + timedelta(minutes=10 + i * 5),
                reuse_db=(engine, raw_factory, pb_id),
            )
            assert res_ok["run"].status == PlaybookRunStatus.COMPLETED

        async with raw_factory() as db:
            pb = (
                await db.execute(select(Playbook).where(Playbook.id == pb_id))
            ).scalar_one()
            q2 = await get_playbook_quota_status(
                db, pb, now=wed_utc + timedelta(minutes=20)
            )
            assert q2.used_count == 2
            assert q2.is_exhausted is True

        ex_block = PlaybookExecutor()
        monkeypatch.setattr(
            ex_block, "_now_wall", lambda: wed_utc + timedelta(minutes=20)
        )
        with pytest.raises(PlaybookQuotaExceededError):
            await ex_block.trigger_run(pb_id, 1, raw_factory, wait_completion=True)

        # 5. 跨下周一 00:00 后配额自动重置并成功跑通
        res_next_week = await _run_tianlan_e2e_scenario(
            monkeypatch,
            fixed_now=next_mon_utc,
            reuse_db=(engine, raw_factory, pb_id),
        )
        assert res_next_week["run"].status == PlaybookRunStatus.COMPLETED
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_e2e_quota_exhausted_account_cooldown_isolation(monkeypatch):
    """验证 open_tianlan 与 members_join 命中周常次数已满时仅精准冷却对应账号至次日 00:00。"""
    _patch_fast_runtime(monkeypatch)
    engine, raw_factory = await _make_db()
    tracker = _TrackingSessionFactory(raw_factory)
    try:
        tl_pb = _load_tianlan_playbook_dict()
        assert tl_pb.pop("group_name") == "修仙"
        assert tl_pb.get("bot_identifier") == "hantianzun*_bot"
        tl_pb["steps"] = _shorten_step_delays(tl_pb["steps"])
        tl_pb["roles"]["leader"]["selector"] = {
            "mode": "explicit",
            "account_ids": [1],
        }
        tl_pb["roles"]["members"]["selector"] = {
            "mode": "explicit",
            "account_ids": [2, 3, 4, 5],
        }

        async with raw_factory() as db:
            db.add_all(_build_5_accounts())
            await db.commit()
            pb = await PlaybookService.create(
                db,
                owner_user_id=1,
                group_id=1,
                sync_scheduler=False,
                **tl_pb,
            )
            await db.commit()
            pb_id = pb.id

        async def _run_exhaust(exhaust_account_id: int) -> PlaybookRun:
            bus = _TianlanFakeBus(tracker=tracker)
            _register_5_accounts_on_bus(bus)
            join_seen = {"n": 0}

            def _on_send(b: _TianlanFakeBus, aid: int, mid: int, txt: str):
                if txt == ".天澜草原":
                    if exhaust_account_id == 1:
                        b.post_bot_message(
                            "【天澜草原】@SongYum 本周天澜草原次数已满（本周 2/2）。",
                            reply_to_msg_id=mid,
                        )
                    else:
                        b.post_bot_message(REAL_OPEN_REPLY, reply_to_msg_id=mid)
                elif txt == ".同行":
                    if aid == exhaust_account_id:
                        b.post_bot_message(
                            f"【天澜草原】你本周有奖次数已用完（本周 2/2）。",
                            reply_to_msg_id=mid,
                        )
                    else:
                        join_seen["n"] += 1
                        b.post_bot_message(
                            REAL_JOIN_MID_REPLIES[min(join_seen["n"] - 1, 2)],
                            reply_to_msg_id=mid,
                        )

            bus.on_send = _on_send
            monkeypatch.setattr(
                me_module.telethon_manager,
                "get_client",
                lambda s, b=bus: asyncio.sleep(0, result=b.make_client(int(s[-1]))),
            )
            run = await PlaybookExecutor().trigger_run(
                pb_id, 1, tracker, wait_completion=True
            )
            assert run is not None
            return run

        # 场景 A：队长发起 .天澜草原 命中次数已满 -> 仅冷却 account_id=1
        run_a = await _run_exhaust(1)
        assert run_a.status == PlaybookRunStatus.QUOTA_EXHAUSTED
        expected_until = compute_cooldown_until(now=datetime.now(timezone.utc))
        async with raw_factory() as db:
            rows_a = (
                await db.execute(
                    select(PlaybookQuotaCooldown).where(
                        PlaybookQuotaCooldown.playbook_id == pb_id
                    )
                )
            ).scalars().all()
            assert [(r.scope_type, r.account_id) for r in rows_a] == [("account", 1)]
            cd_dt = rows_a[0].cooldown_until
            if cd_dt.tzinfo is None:
                cd_dt = cd_dt.replace(tzinfo=timezone.utc)
            assert abs((cd_dt - expected_until).total_seconds()) < 5
            for r in rows_a:
                await db.delete(r)
            await db.commit()

        # 场景 B：第 2 名队员（account_id=3）发 .同行 命中次数已满 -> 仅冷却 account_id=3，不误冷队长与已加入队员
        run_b = await _run_exhaust(3)
        assert run_b.status == PlaybookRunStatus.QUOTA_EXHAUSTED
        async with raw_factory() as db:
            rows_b = (
                await db.execute(
                    select(PlaybookQuotaCooldown).where(
                        PlaybookQuotaCooldown.playbook_id == pb_id
                    )
                )
            ).scalars().all()
            assert [(r.scope_type, r.account_id) for r in rows_b] == [("account", 3)]
    finally:
        await engine.dispose()
