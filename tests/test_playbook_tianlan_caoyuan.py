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

# 实录截图与 2026-12-26 采集群聊实录原文（源自 docs/analysis/tianlan-caoyuan-dungeon-analysis.md）
REAL_OPEN_WAITING_REPLY = "你在草原边上等同行的人（本周 0/2）。"
REAL_OPEN_REPLY = (
    "【天澜草原】@SongYum（本周 0/2）要横穿天澜草原，2 分钟内发 .同行 加入"
    "（元婴以上，不同主魂，3–5 人）。\n"
    "每主魂每周 2 次有奖（打满不可再入）；集结中队长可 .请离 @道友。"
)
REAL_QUOTA_EXHAUSTED_REPLY = (
    "你的主魂本周天澜草原有奖次数已用完（2/2，共 2 次），"
    "无法再开局或加入，北京时间下周一零点后再来。"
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
# 2026-12-26 实录核实：真弱哨（3/3 弱哨，.斩哨踪迹+0且搜刮灵石）与伪弱强哨陷阱（2/2 强哨，.斩哨踪迹+3）
REAL_SHRINE_WEAK_PROMPT_TEMPLATE = (
    "【天澜草原·第{idx}站】前方是{name}。殿前只拴着两匹马，炊烟也淡。\n"
    "90 秒内投票：.潜行 或 .斩哨（踪迹 {trace}）"
)
REAL_SHRINE_TRAP_PROMPT_TEMPLATE = (
    "【天澜草原·第{idx}站】前方是{name}。远处只有一个仙师在念经，声音有气无力。\n"
    "90 秒内投票：.潜行 或 .斩哨（踪迹 {trace}）"
)
REAL_SHRINE_WEAK_SETTLE_TEMPLATE = (
    "【{name}·弱哨】众人突入{name}，三两下解决了守殿仙师，顺手搜了些灵石。没留下痕迹。"
)
REAL_SHRINE_TRAP_SETTLE_TEMPLATE = (
    "【{name}·强哨】{name}里的仙师远比想的多。一番恶战，有个仙师的元婴化作流光逃了——消息很快会传开。（踪迹 +3）"
)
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

# 三种实录圣兽动作描述与对应正确应对指令（第三招官方正式名：长啸）
BEAST_ACTION_BURROW = "圣兽前爪刨土，身子一缩，竟像要往地底钻去。"
BEAST_ACTION_POUNCE = "圣兽伏低前身，四爪扣进草皮，后腿绷得像拉满的弓。"
BEAST_ACTION_HOWL = "圣兽仰起头，喉间滚出一阵闷雷似的低鸣，众人耳中嗡嗡作响。"

REAL_BEAST_MISS_ROUND3 = (
    "【第3回合】圣兽这一下是扑击，只有 0/4 人应对得当，阵脚被冲乱（阵脚 -1，剩 2）。"
)
REAL_BEAST_MISS_ROUND4 = (
    "【第4回合】圣兽这一下是扑击，只有 0/4 人应对得当，阵脚被冲乱（阵脚 -1，剩 1）。"
)
REAL_DEFEAT_EPILOGUE = (
    "阵脚散了。众人各施遁术冲出重围，在草原边上会合，个个灰头土脸。圣兽的虚影还在天边盘旋。"
)
REAL_DEFEAT_SETTLE = (
    "【天澜草原】败退而归。\n"
    "@SongYum 修为+5714 灵石+1434（本周 2/2）\n"
    "@CqdOps 修为+5714 灵石+1134（本周 2/2）\n"
    "@MemberTwo 修为+3428 灵石+878（本周 2/2）\n"
    "@MemberThree 修为+3428 灵石+878（本周 2/2）\n"
    "@MemberFour 修为+3428 灵石+878（本周 2/2）"
)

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
        bot_username: str = "your_xiuxian_bot",
        tracker: Optional[_TrackingSessionFactory] = None,
        wall_clock=None,
    ):
        self.bot_user_id = bot_user_id
        self.bot_username = bot_username
        self.tracker = tracker
        self.wall_clock = wall_clock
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

    def _current_wall(self) -> datetime:
        if self.wall_clock is not None:
            return self.wall_clock()
        return datetime.now(timezone.utc)

    def post_bot_message(
        self,
        text: str,
        *,
        reply_to_msg_id: Optional[int] = None,
        date: Optional[datetime] = None,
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
                "date": date if date is not None else self._current_wall(),
            }
        )
        return mid

    def post_user_message(
        self,
        account_id: int,
        text: str,
        *,
        date: Optional[datetime] = None,
    ) -> int:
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
                "date": date if date is not None else self._current_wall(),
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

    # 独立包通用默认群名与 Bot 占位符核查
    assert only_raw["defaults"]["group_name"] == "修仙主群"
    assert only_raw["defaults"]["bot_identifier"] == "@your_xiuxian_bot"
    assert only_raw["tasks"] == []
    assert len(only_raw["playbooks"]) == 1

    # 独立包与总模板中的 dungeon_tianlan_caoyuan 必须完全一致，且均使用通用目标群与 Bot 占位符
    pb_only = only_raw["playbooks"][0]
    assert pb_only["group_name"] == "修仙主群"
    assert pb_only["bot_identifier"] == "@your_xiuxian_bot"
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
            assert tl_exp["group_id"] == 2
            assert tl_exp["group_name"] == "修仙主群"
            assert tl_exp["bot_identifier"] == "@your_xiuxian_bot"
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

            # 5) 总模板导出验证全量往返无损：天澜草原与历史剧本均保持通用占位符「修仙主群」/@your_xiuxian_bot
            resp_full_exp = await client.get("/api/command-sets/export")
            assert resp_full_exp.status_code == 200
            full_exp = resp_full_exp.json()["data"]
            assert len(full_exp["tasks"]) == 5
            assert len(full_exp["playbooks"]) == len(full_raw["playbooks"])
            exp_by_code = {p["code"]: p for p in full_exp["playbooks"]}
            assert "dungeon_tianlan_caoyuan" in exp_by_code
            tl_after_full = exp_by_code["dungeon_tianlan_caoyuan"]
            assert tl_after_full["group_id"] == 2
            assert tl_after_full["group_name"] == "修仙主群"
            assert tl_after_full["bot_identifier"] == "@your_xiuxian_bot"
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
    """验证 3-5 人动态+蹭车改造后的互斥分支最坏容量峰值（群 46 条 / 单号 10 条）与限流阈值行为。"""
    pb = _load_tianlan_playbook_dict()

    # 关键配置核验：支持 3-5 人动态组队、自动弱哨斩哨默认值、满倒计时超时与窗口冗余、锁 TTL
    assert pb["max_lock_ttl_seconds"] == 1500
    assert pb["vars"]["shrine_action"] == "auto"
    assert pb["roles"]["leader"]["min_count"] == 1
    assert pb["roles"]["leader"]["selector"]["limit"] == 1
    assert pb["roles"]["members"]["min_count"] == 2
    assert pb["roles"]["members"]["selector"]["limit"] == 4
    steps_by_id = {s["id"]: s for s in pb["steps"]}
    assert steps_by_id["open_tianlan"]["wait_reply"]["timeout_seconds"] == 45
    assert steps_by_id["members_join"]["wait_reply"]["timeout_seconds"] == 40
    for st_id in ("open_tianlan", "members_join"):
        q_kws = steps_by_id[st_id]["wait_reply"]["quota_exhausted_keywords"]
        assert "天澜草原有奖次数已用完" in q_kws
        assert "有奖次数已用完" in q_kws
        assert "打满" not in q_kws
        assert "不可再入" not in q_kws
        assert "已满" not in q_kws
    assert steps_by_id["members_join"]["min_success"] == 1
    assert steps_by_id["members_join"].get("require_all_targets") in (None, False)
    assert steps_by_id["members_join"]["on_error"] == "continue"
    assert steps_by_id["members_join"]["save_success_accounts_to"] == "joined_members"
    assert steps_by_id["members_join"]["append_success_accounts_to"] == "party_all"
    assert not steps_by_id["members_join"]["wait_reply"].get("allow_broadcast_keywords")
    assert steps_by_id["wait_saintess_pursuit"]["duration_seconds"] == 180
    assert steps_by_id["wait_saintess_pursuit"]["start_window_seconds"] == 90
    assert "败退而归" in steps_by_id["wait_saintess_pursuit"]["early_exit_keywords"]
    assert steps_by_id["leader_lure"]["save_success_accounts_to"] == "lure_actor"
    assert steps_by_id["leader_lure"]["on_error"] == "continue"
    assert steps_by_id["leader_lure"]["batch_timeout_seconds"] == 90
    assert steps_by_id["leader_lure"]["wait_reply"]["timeout_seconds"] == 80
    assert steps_by_id["leader_lure"]["wait_reply"]["timeout_seconds"] <= 85
    assert steps_by_id["leader_lure"]["wait_reply"]["reply_match_mode"] == "direct_or_mention"
    assert steps_by_id["leader_lure"]["wait_reply"]["keep_reply_for_wait"] is True
    assert not steps_by_id["leader_lure"]["wait_reply"].get("allow_broadcast_keywords")
    assert steps_by_id["wait_final_settle"]["duration_seconds"] == 150
    assert "败退而归" in steps_by_id["wait_final_settle"]["failure_keywords"]
    assert "阵脚散了" in steps_by_id["wait_final_settle"]["failure_keywords"]
    assert "阵脚被冲乱" not in steps_by_id["wait_final_settle"]["failure_keywords"]
    assert "shrine_vote_cmd" in steps_by_id["shrine_loop"]["reset_vars"]
    shrine_sub = {s["id"]: s for s in steps_by_id["shrine_loop"]["steps"]}
    assert shrine_sub["wait_shrine_prompt"]["duration_seconds"] == 210
    assert shrine_sub["wait_shrine_prompt"]["start_window_seconds"] == 120
    assert "人数不足" in shrine_sub["wait_shrine_prompt"]["early_exit_keywords"]
    assert "败退而归" in shrine_sub["wait_shrine_prompt"]["early_exit_keywords"]
    assert "resolve_shrine_action_auto" in shrine_sub
    assert "resolve_shrine_action_fixed" in shrine_sub
    auto_rules = shrine_sub["resolve_shrine_action_auto"]["rules"]
    assert len(auto_rules) == 1
    assert auto_rules[0]["match_type"] == "regex"
    assert auto_rules[0]["patterns"] == [
        r"前方是(?:白狼|青羊|金鹰)圣殿。殿前只拴着两匹马，炊烟也淡。\s*90\s*秒内投票"
    ]
    assert shrine_sub["vote_shrine"]["target_group"] == "party_all"
    assert shrine_sub["vote_shrine"]["command"] == "{{ctx.shrine_vote_cmd}}"
    assert shrine_sub["vote_shrine"]["batch_timeout_seconds"] == 120
    assert shrine_sub["vote_shrine"]["wait_reply"]["timeout_seconds"] == 40
    beast_sub = {s["id"]: s for s in steps_by_id["beast_loop"]["steps"]}
    assert beast_sub["wait_beast_prompt"]["duration_seconds"] == 150
    assert beast_sub["wait_beast_prompt"]["start_window_seconds"] == 90
    assert "败退而归" in beast_sub["wait_beast_prompt"]["early_exit_keywords"]
    assert "阵脚散了" in beast_sub["wait_beast_prompt"]["early_exit_keywords"]
    assert "阵脚被冲乱" not in beast_sub["wait_beast_prompt"]["early_exit_keywords"]
    assert beast_sub["members_beast_action"]["target_group"] == "joined_members"
    assert beast_sub["party_beast_action"]["target_group"] == "party_all"
    for b_st_id in ("members_beast_action", "party_beast_action"):
        assert beast_sub[b_st_id]["batch_timeout_seconds"] == 90
        assert beast_sub[b_st_id]["wait_reply"]["timeout_seconds"] == 40
        f_kws = beast_sub[b_st_id]["wait_reply"]["failure_keywords"]
        assert "败退而归" in f_kws
        assert "阵脚散了" in f_kws
        assert "阵脚被冲乱" not in f_kws

    # 单群限流 25 与 45 时明确提示容量不足（静态最坏分支：party_beast_action 群 46 条、单号 10 条）
    for low_limit in (25, 45):
        cap_low = PlaybookService.estimate_rate_capacity(
            roles=pb["roles"],
            steps=pb["steps"],
            vars_map=pb["vars"],
            rate_limit_enabled=True,
            group_rate_limit=low_limit,
            global_rate_limit=50,
            account_rate_limit=15,
            rate_window_seconds=60,
        )
        assert cap_low.estimated_peak_group_messages == 46
        assert cap_low.estimated_peak_account_messages == 10
        assert cap_low.is_sufficient is False
        assert cap_low.warning is not None

    # 调高单群与全局限流 >= 46（推荐 >= 50）时放行
    for ok_limit in (46, 50):
        cap_ok = PlaybookService.estimate_rate_capacity(
            roles=pb["roles"],
            steps=pb["steps"],
            vars_map=pb["vars"],
            rate_limit_enabled=True,
            group_rate_limit=ok_limit,
            global_rate_limit=ok_limit,
            account_rate_limit=15,
            rate_window_seconds=60,
        )
        assert cap_ok.estimated_peak_group_messages == 46
        assert cap_ok.estimated_peak_account_messages == 10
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
    resolve_shrine_auto = next(
        s for s in shrine_loop["steps"] if s["id"] == "resolve_shrine_action_auto"
    )
    resolve_shrine_fixed = next(
        s for s in shrine_loop["steps"] if s["id"] == "resolve_shrine_action_fixed"
    )
    beast_loop = next(s for s in pb["steps"] if s["id"] == "beast_loop")
    wait_beast = next(s for s in beast_loop["steps"] if s["id"] == "wait_beast_prompt")
    map_beast = next(s for s in beast_loop["steps"] if s["id"] == "map_beast_action")
    fallback_beast = next(
        s for s in beast_loop["steps"] if s["id"] == "fallback_beast_action"
    )
    wait_final = next(s for s in pb["steps"] if s["id"] == "wait_final_settle")

    # 防坑 1：开团双回复第 1 条直回「你在草原边上等同行的人」按 no_match 忽略，第 2 条含「打满不可再入」命中 success；
    # 实录周常耗尽拒入原文在开团与入队均精准命中 quota_exhausted
    res_open_wait = evaluate_reply_text(
        REAL_OPEN_WAITING_REPLY,
        success_keywords=open_st["wait_reply"]["success_keywords"],
        failure_keywords=open_st["wait_reply"]["failure_keywords"],
        quota_exhausted_keywords=open_st["wait_reply"]["quota_exhausted_keywords"],
    )
    assert res_open_wait["matched_status"] == "no_match"
    res_open = evaluate_reply_text(
        REAL_OPEN_REPLY,
        success_keywords=open_st["wait_reply"]["success_keywords"],
        failure_keywords=open_st["wait_reply"]["failure_keywords"],
        quota_exhausted_keywords=open_st["wait_reply"]["quota_exhausted_keywords"],
    )
    assert res_open["matched_status"] == "success"
    for st_obj in (open_st, join_st):
        res_q = evaluate_reply_text(
            REAL_QUOTA_EXHAUSTED_REPLY,
            success_keywords=st_obj["wait_reply"]["success_keywords"],
            failure_keywords=st_obj["wait_reply"]["failure_keywords"],
            quota_exhausted_keywords=st_obj["wait_reply"]["quota_exhausted_keywords"],
        )
        assert res_q["matched_status"] == "quota_exhausted"

    # 防坑 2：第 2~4 人及第 5 人实录加入文案含「人已满，25 秒后启程」，必须全部命中 success；
    # 路人抢满/已启程拒绝文案必须命中 failure；严禁宽泛「已满」词和启程广播误判词
    assert "已满" not in join_st["wait_reply"]["failure_keywords"]
    assert "一行进了草原" not in join_st["wait_reply"]["success_keywords"]
    assert "【天澜草原·第1站】" not in join_st["wait_reply"]["success_keywords"]
    for txt in [*REAL_JOIN_MID_REPLIES, REAL_JOIN_FULL_REPLY]:
        res_join = evaluate_reply_text(
            txt,
            success_keywords=join_st["wait_reply"]["success_keywords"],
            failure_keywords=join_st["wait_reply"]["failure_keywords"],
            quota_exhausted_keywords=join_st["wait_reply"]["quota_exhausted_keywords"],
        )
        assert res_join["matched_status"] == "success", f"入队文案误判: {txt}"
    for reject_txt in (
        "队伍已满，无法加入。",
        "人数已满，无法同行。",
        "该队伍已满员。",
        "队伍已启程，无法加入。",
        "队伍已经启程。",
        "队伍已出发。",
    ):
        res_rej = evaluate_reply_text(
            reject_txt,
            success_keywords=join_st["wait_reply"]["success_keywords"],
            failure_keywords=join_st["wait_reply"]["failure_keywords"],
            quota_exhausted_keywords=join_st["wait_reply"]["quota_exhausted_keywords"],
        )
        assert res_rej["matched_status"] == "failure", f"入队拒绝文案未命中 failure: {reject_txt}"

    # 防坑 2.5：leader_lure 移除第1回合广播误判词，正常诱敌直回/播报命中 success，路人抢诱敌拒绝文案命中 failure
    lure_st = next(s for s in pb["steps"] if s["id"] == "leader_lure")
    assert "以鼎收兽·第1/" not in lure_st["wait_reply"]["success_keywords"]
    for ok_lure in (REAL_LURE_REPLY, REAL_LURE_BROADCAST):
        res_lure_ok = evaluate_reply_text(
            ok_lure,
            success_keywords=lure_st["wait_reply"]["success_keywords"],
            failure_keywords=lure_st["wait_reply"]["failure_keywords"],
        )
        assert res_lure_ok["matched_status"] == "success"
    for rej_lure in (
        "已有人诱敌，无法重复诱敌。",
        "已有道友诱敌。",
        "当前不在诱敌阶段。",
        "已进入收兽阶段，无法诱敌。",
    ):
        res_lure_rej = evaluate_reply_text(
            rej_lure,
            success_keywords=lure_st["wait_reply"]["success_keywords"],
            failure_keywords=lure_st["wait_reply"]["failure_keywords"],
        )
        assert res_lure_rej["matched_status"] == "failure"

    # 防坑 3：正常三座圣殿、圣女追杀、以鼎收兽题面（含「阵脚 3」）以及回合失误（「阵脚被冲乱」）绝不误命中早退/失败词；
    # 实录败退原文（「阵脚散了」/「败退而归」）必命中早退与终局失败词
    for p in REAL_SHRINE_PROMPTS:
        assert not any(kw in p for kw in wait_shrine["early_exit_keywords"])
    for action_desc in (BEAST_ACTION_BURROW, BEAST_ACTION_POUNCE, BEAST_ACTION_HOWL):
        prompt = (
            f"【以鼎收兽·第2/4回合】{action_desc}\n"
            "60 秒内：.闪避 / .稳心 / .封地 （圣兽气势 2，阵脚 3）"
        )
        assert not any(kw in prompt for kw in wait_beast["early_exit_keywords"])
    for miss_txt in (REAL_BEAST_MISS_ROUND3, REAL_BEAST_MISS_ROUND4):
        assert not any(kw in miss_txt for kw in wait_beast["early_exit_keywords"])
        assert not any(kw in miss_txt for kw in wait_final["failure_keywords"])
    for defeat_txt in (REAL_DEFEAT_EPILOGUE, REAL_DEFEAT_SETTLE):
        assert any(kw in defeat_txt for kw in wait_beast["early_exit_keywords"])
        assert any(kw in defeat_txt for kw in wait_final["failure_keywords"])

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

        # 验证 auto / 自动 白名单净化与圣殿真弱哨/念经陷阱/马蹄印/钟声/未知自动判别
        for raw_auto in ("auto", "自动"):
            await executor._execute_map_var_step(
                step=san_shrine,
                step_index=4,
                step_path=f"sanitize_shrine_{raw_auto}",
                phase="main",
                run_id=run_id,
                execution_token="tok-tl",
                context_vars=ctx,
                playbook_vars={"shrine_action": raw_auto},
                db_factory=factory,
            )
            assert ctx["safe_shrine_action"] == "auto"

        shrine_cases = [
            # 三座圣殿完整真弱哨正例（含多行与无换行紧凑格式，以及启程+第1站合并播报）
            (
                REAL_SHRINE_WEAK_PROMPT_TEMPLATE.format(idx=1, name="白狼圣殿", trace=0),
                ".斩哨",
            ),
            (
                REAL_SHRINE_WEAK_PROMPT_TEMPLATE.format(idx=2, name="青羊圣殿", trace=0),
                ".斩哨",
            ),
            (
                REAL_SHRINE_WEAK_PROMPT_TEMPLATE.format(idx=3, name="金鹰圣殿", trace=4),
                ".斩哨",
            ),
            (
                "【天澜草原·第1站】前方是白狼圣殿。殿前只拴着两匹马，炊烟也淡。90 秒内投票：.潜行 或 .斩哨（踪迹 0）",
                ".斩哨",
            ),
            (
                f"{REAL_DEPARTURE_BROADCAST}\n"
                + REAL_SHRINE_WEAK_PROMPT_TEMPLATE.format(idx=1, name="白狼圣殿", trace=0),
                ".斩哨",
            ),
            # 共享前缀未知线索负例（必须收紧边界，绝不可误判 .斩哨）
            (
                "【天澜草原·第1站】前方是白狼圣殿。殿前只拴着两匹马，殿内却人声鼎沸。\n"
                "90 秒内投票：.潜行 或 .斩哨（踪迹 0）",
                ".潜行",
            ),
            (
                "【天澜草原·第2站】前方是青羊圣殿。殿前只拴着两匹马，炊烟也淡得反常。\n"
                "90 秒内投票：.潜行 或 .斩哨（踪迹 0）",
                ".潜行",
            ),
            (
                "【天澜草原·第3站】前方是金鹰圣殿。殿前只拴着两匹马，炊烟也淡。但殿内隐约传出脚步声。\n"
                "90 秒内投票：.潜行 或 .斩哨（踪迹 0）",
                ".潜行",
            ),
            (
                "【天澜草原·第1站】前方是白狼圣殿。看似殿前只拴着两匹马，炊烟也淡。\n"
                "90 秒内投票：.潜行 或 .斩哨（踪迹 0）",
                ".潜行",
            ),
            # 已核实强哨陷阱/强哨与普通未知线索负例
            (
                REAL_SHRINE_TRAP_PROMPT_TEMPLATE.format(idx=1, name="白狼圣殿", trace=0),
                ".潜行",
            ),
            (REAL_SHRINE_PROMPTS[0], ".潜行"),
            (REAL_SHRINE_PROMPTS[2], ".潜行"),
            (
                "【天澜草原·第2站】前方是青羊圣殿。殿内灯火通明，似有异动。90 秒内投票：.潜行 或 .斩哨（踪迹 1）",
                ".潜行",
            ),
        ]
        for s_idx, (s_prompt, expected_vote) in enumerate(shrine_cases):
            ctx.pop("shrine_vote_cmd", None)
            ctx["shrine_prompt"] = s_prompt
            await executor._execute_map_var_step(
                step=resolve_shrine_auto,
                step_index=30 + s_idx,
                step_path=f"resolve_shrine_auto_{s_idx}",
                phase="main",
                run_id=run_id,
                execution_token="tok-tl",
                context_vars=ctx,
                playbook_vars={"shrine_action": "auto"},
                db_factory=factory,
            )
            assert ctx["shrine_vote_cmd"] == expected_vote

        # 显式覆写（resolve_shrine_action_fixed）直接按净化后的指令输出
        for fixed_val in (".潜行", ".斩哨"):
            ctx["safe_shrine_action"] = fixed_val
            ctx.pop("shrine_vote_cmd", None)
            await executor._execute_map_var_step(
                step=resolve_shrine_fixed,
                step_index=40,
                step_path=f"resolve_shrine_fixed_{fixed_val}",
                phase="main",
                run_id=run_id,
                execution_token="tok-tl",
                context_vars=ctx,
                playbook_vars={"shrine_action": fixed_val},
                db_factory=factory,
            )
            assert ctx["shrine_vote_cmd"] == fixed_val

        # 验证三种实录圣兽动作及正式招式名「长啸」精确映射
        for idx, (desc, expected_cmd) in enumerate(
            [
                (BEAST_ACTION_BURROW, ".封地"),
                (BEAST_ACTION_POUNCE, ".闪避"),
                (BEAST_ACTION_HOWL, ".稳心"),
                ("圣兽仰天长啸，声浪震得草木俯伏。", ".稳心"),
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
        assert tl_pb.pop("group_name") == "修仙主群"
        assert tl_pb.get("bot_identifier") == "@your_xiuxian_bot"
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
    """
    验证 open_tianlan 与 members_join 命中周常次数已满时的精准账号冷却隔离：
    - 场景 A：队长满次 -> QUOTA_EXHAUSTED，仅冷却队长(1)。
    - 场景 B1：单名队员(3)满次 -> 因 members_join 启用 min_success=1，精准冷却(3)，其余 3 名队员正常入队并以 4 人团通关（3 全程不参与）。
    - 场景 B2：全部 4 名队员满次 -> 触达 min_success 下限且不被 on_error="continue" 跳过，判 QUOTA_EXHAUSTED 并冷却全部 4 名队员（不误冷队长）。
    """
    _patch_fast_runtime(monkeypatch)
    engine, raw_factory = await _make_db()
    tracker = _TrackingSessionFactory(raw_factory)
    try:
        tl_pb = _load_tianlan_playbook_dict()
        assert tl_pb.pop("group_name") == "修仙主群"
        assert tl_pb.get("bot_identifier") == "@your_xiuxian_bot"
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

        async def _run_exhaust(
            exhaust_account_ids: set[int],
            *,
            expected_party_size: int = 4,
        ) -> tuple[PlaybookRun, list[tuple[int, int, str]]]:
            bus = _TianlanFakeBus(tracker=tracker)
            _register_5_accounts_on_bus(bus)
            st = {
                "join_attempts": 0,
                "joined_ok": 0,
                "shrine_idx": 0,
                "shrine_votes": 0,
                "beast_idx": 0,
                "beast_votes": 0,
            }
            rounds_plan = [
                (BEAST_ACTION_BURROW, "遁地"),
                (BEAST_ACTION_POUNCE, "扑击"),
                (BEAST_ACTION_HOWL, "音波低鸣"),
            ]

            def _on_send(b: _TianlanFakeBus, aid: int, mid: int, txt: str):
                if txt == ".天澜草原":
                    if 1 in exhaust_account_ids:
                        b.post_bot_message(
                            "【天澜草原】@SongYum 本周天澜草原次数已满（本周 2/2）。",
                            reply_to_msg_id=mid,
                        )
                    else:
                        b.post_bot_message(REAL_OPEN_REPLY, reply_to_msg_id=mid)
                elif txt == ".同行":
                    st["join_attempts"] += 1
                    if aid in exhaust_account_ids:
                        b.post_bot_message(
                            "【天澜草原】你本周有奖次数已用完（本周 2/2）。",
                            reply_to_msg_id=mid,
                        )
                    else:
                        st["joined_ok"] += 1
                        b.post_bot_message(
                            f"你加入了队伍（{st['joined_ok'] + 1}/5，本周 0/2）。",
                            reply_to_msg_id=mid,
                        )
                    if st["join_attempts"] == 4 and st["joined_ok"] >= 2:
                        # 未满 5 人，2 分钟后自动启程并推送第 1 站
                        b.post_bot_message(REAL_DEPARTURE_BROADCAST)
                        b.post_bot_message(REAL_SHRINE_PROMPTS[0])
                elif txt == ".潜行":
                    assert aid not in exhaust_account_ids, f"满次未入队账号 {aid} 不得参与圣殿投票"
                    b.post_bot_message("你主张潜行。", reply_to_msg_id=mid)
                    st["shrine_votes"] += 1
                    if st["shrine_votes"] == expected_party_size:
                        cur_s = st["shrine_idx"]
                        st["shrine_votes"] = 0
                        st["shrine_idx"] += 1
                        b.post_bot_message(REAL_SHRINE_SETTLES[cur_s])
                        if st["shrine_idx"] < 3:
                            b.post_bot_message(REAL_SHRINE_PROMPTS[st["shrine_idx"]])
                        else:
                            b.post_bot_message(REAL_PURSUIT_BROADCAST)
                elif txt == ".诱敌":
                    b.post_bot_message(REAL_LURE_REPLY, reply_to_msg_id=mid)
                    b.post_bot_message(REAL_LURE_BROADCAST)
                    desc, _ = rounds_plan[0]
                    b.post_bot_message(
                        f"【以鼎收兽·第1/4回合】{desc}\n60 秒内：.闪避 / .稳心 / .封地 （圣兽气势 3，阵脚 3）"
                    )
                elif txt in (".封地", ".闪避", ".稳心"):
                    assert aid not in exhaust_account_ids, f"满次未入队账号 {aid} 不得参与收兽"
                    assert aid != 1, "队长已诱敌不得参与收兽"
                    reply_map = {
                        ".封地": "你准备封地。",
                        ".闪避": "你准备闪避。",
                        ".稳心": "你准备稳心。",
                    }
                    b.post_bot_message(reply_map[txt], reply_to_msg_id=mid)
                    st["beast_votes"] += 1
                    if st["beast_votes"] == expected_party_size - 1:
                        cur_b = st["beast_idx"]
                        _, move_name = rounds_plan[cur_b]
                        st["beast_votes"] = 0
                        st["beast_idx"] += 1
                        b.post_bot_message(
                            f"【第{cur_b + 1}回合】圣兽这一下是{move_name}，应对得当。"
                        )
                        if st["beast_idx"] < len(rounds_plan):
                            desc, _ = rounds_plan[st["beast_idx"]]
                            b.post_bot_message(
                                f"【以鼎收兽·第{st['beast_idx'] + 1}/4回合】{desc}\n60 秒内：.闪避 / .稳心 / .封地"
                            )
                        else:
                            b.post_bot_message(REAL_EPILOGUE_BROADCAST)
                            b.post_bot_message(REAL_SETTLE_BROADCAST)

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
            return run, bus.sent_log

        # 场景 A：队长发起 .天澜草原 命中次数已满 -> 仅冷却 account_id=1
        run_a, _ = await _run_exhaust({1})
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

        # 场景 B1：仅第 2 名队员（account_id=3）命中次数已满 -> 精准冷却 account_id=3，其余 3 队员+队长 4 人正常通关
        run_b1, sent_b1 = await _run_exhaust({3}, expected_party_size=4)
        assert run_b1.status == PlaybookRunStatus.COMPLETED
        # account_id=3 仅发过 1 次 .同行，后续零发信
        assert [txt for aid, _mid, txt in sent_b1 if aid == 3] == [".同行"]
        async with raw_factory() as db:
            rows_b1 = (
                await db.execute(
                    select(PlaybookQuotaCooldown).where(
                        PlaybookQuotaCooldown.playbook_id == pb_id
                    )
                )
            ).scalars().all()
            assert [(r.scope_type, r.account_id) for r in rows_b1] == [("account", 3)]
            for r in rows_b1:
                await db.delete(r)
            await db.commit()

        # 场景 B2：全部 4 名队员（2,3,4,5）均命中次数已满 -> 不被 on_error="continue" 跳过，判 QUOTA_EXHAUSTED 且冷却全部 4 名队员
        run_b2, _ = await _run_exhaust({2, 3, 4, 5})
        assert run_b2.status == PlaybookRunStatus.QUOTA_EXHAUSTED
        async with raw_factory() as db:
            rows_b2 = (
                await db.execute(
                    select(PlaybookQuotaCooldown)
                    .where(PlaybookQuotaCooldown.playbook_id == pb_id)
                    .order_by(PlaybookQuotaCooldown.account_id.asc())
                )
            ).scalars().all()
            assert [(r.scope_type, r.account_id) for r in rows_b2] == [
                ("account", 2),
                ("account", 3),
                ("account", 4),
                ("account", 5),
            ]
    finally:
        await engine.dispose()


# ==============================================================================
# 4. 3-5 人动态组队与路人蹭车全场景仿真 E2E 回归
# ==============================================================================


async def _create_custom_tianlan_playbook(
    raw_factory,
    *,
    member_ids: list[int],
    members_min_count: Optional[int] = None,
    override_wait_timeout: Optional[float] = None,
    override_join_reply_timeout: Optional[float] = None,
    override_lure_reply_timeout: Optional[float] = None,
) -> int:
    tl_pb = _load_tianlan_playbook_dict()
    assert tl_pb.pop("group_name") == "修仙主群"
    assert tl_pb.get("bot_identifier") == "@your_xiuxian_bot"
    tl_pb["steps"] = _shorten_step_delays(tl_pb["steps"])
    if override_wait_timeout is not None:
        for st in tl_pb["steps"]:
            if st.get("type") == "wait":
                st["duration_seconds"] = override_wait_timeout
            elif st.get("type") == "loop":
                for sub in st.get("steps") or []:
                    if sub.get("type") == "wait":
                        sub["duration_seconds"] = override_wait_timeout
    if override_join_reply_timeout is not None:
        for st in tl_pb["steps"]:
            if st.get("id") == "members_join":
                st["wait_reply"]["timeout_seconds"] = override_join_reply_timeout
    if override_lure_reply_timeout is not None:
        for st in tl_pb["steps"]:
            if st.get("id") == "leader_lure":
                st["wait_reply"]["timeout_seconds"] = override_lure_reply_timeout
    tl_pb["roles"]["leader"]["selector"] = {"mode": "explicit", "account_ids": [1]}
    tl_pb["roles"]["members"]["selector"] = {
        "mode": "explicit",
        "account_ids": member_ids,
    }
    if members_min_count is not None:
        tl_pb["roles"]["members"]["min_count"] = members_min_count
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
        return pb.id


@pytest.mark.asyncio
async def test_e2e_dynamic_3_and_4_player_party_120s_departure(monkeypatch):
    """验证 3 人与 4 人动态组队（无需满 5 人，未满 5 人等待 120s 自动启程不超时）均稳定通关。"""
    for member_ids in ([2, 3], [2, 3, 4]):
        _patch_fast_runtime(monkeypatch)
        engine, raw_factory = await _make_db()
        tracker = _TrackingSessionFactory(raw_factory)
        try:
            pb_id = await _create_custom_tianlan_playbook(
                raw_factory, member_ids=member_ids
            )
            bus = _TianlanFakeBus(tracker=tracker)
            _register_5_accounts_on_bus(bus)
            party_size = 1 + len(member_ids)
            st = {
                "joined": 0,
                "shrine_idx": 0,
                "shrine_votes": 0,
                "beast_idx": 0,
                "beast_votes": 0,
            }
            rounds_plan = [
                (BEAST_ACTION_BURROW, "遁地", ".封地"),
                (BEAST_ACTION_POUNCE, "扑击", ".闪避"),
                (BEAST_ACTION_HOWL, "音波低鸣", ".稳心"),
            ]

            def _on_send(b: _TianlanFakeBus, aid: int, mid: int, txt: str):
                if txt == ".天澜草原":
                    b.post_bot_message(REAL_OPEN_REPLY, reply_to_msg_id=mid)
                elif txt == ".同行":
                    st["joined"] += 1
                    b.post_bot_message(
                        f"你加入了队伍（{st['joined'] + 1}/5，本周 0/2）。",
                        reply_to_msg_id=mid,
                    )
                    if st["joined"] == len(member_ids):
                        # 模拟 3-4 人满 120s 自动启程（异步延迟推送，验证 wait_shrine_prompt 稳定等待）
                        async def _delayed_depart():
                            await asyncio.sleep(0.08)
                            b.post_bot_message(REAL_DEPARTURE_BROADCAST)
                            b.post_bot_message(REAL_SHRINE_PROMPTS[0])

                        asyncio.get_running_loop().create_task(_delayed_depart())
                elif txt == ".潜行":
                    b.post_bot_message("你主张潜行。", reply_to_msg_id=mid)
                    st["shrine_votes"] += 1
                    if st["shrine_votes"] == party_size:
                        cur_s = st["shrine_idx"]
                        st["shrine_votes"] = 0
                        st["shrine_idx"] += 1
                        b.post_bot_message(REAL_SHRINE_SETTLES[cur_s])
                        if st["shrine_idx"] < 3:
                            b.post_bot_message(REAL_SHRINE_PROMPTS[st["shrine_idx"]])
                        else:
                            b.post_bot_message(REAL_PURSUIT_BROADCAST)
                elif txt == ".诱敌":
                    assert aid == 1
                    b.post_bot_message(REAL_LURE_REPLY, reply_to_msg_id=mid)
                    b.post_bot_message(REAL_LURE_BROADCAST)
                    desc, _, _ = rounds_plan[0]
                    b.post_bot_message(
                        f"【以鼎收兽·第1/4回合】{desc}\n60 秒内：.闪避 / .稳心 / .封地 （圣兽气势 3，阵脚 3）"
                    )
                elif txt in (".封地", ".闪避", ".稳心"):
                    assert aid in member_ids
                    reply_map = {
                        ".封地": "你准备封地。",
                        ".闪避": "你准备闪避。",
                        ".稳心": "你准备稳心。",
                    }
                    b.post_bot_message(reply_map[txt], reply_to_msg_id=mid)
                    st["beast_votes"] += 1
                    if st["beast_votes"] == len(member_ids):
                        cur_b = st["beast_idx"]
                        _, move_name, _ = rounds_plan[cur_b]
                        st["beast_votes"] = 0
                        st["beast_idx"] += 1
                        b.post_bot_message(
                            f"【第{cur_b + 1}回合】圣兽这一下是{move_name}，应对得当。"
                        )
                        if st["beast_idx"] < len(rounds_plan):
                            desc, _, _ = rounds_plan[st["beast_idx"]]
                            b.post_bot_message(
                                f"【以鼎收兽·第{st['beast_idx'] + 1}/4回合】{desc}\n60 秒内：.闪避 / .稳心 / .封地"
                            )
                        else:
                            b.post_bot_message(REAL_EPILOGUE_BROADCAST)
                            b.post_bot_message(REAL_SETTLE_BROADCAST)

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
            assert run.status == PlaybookRunStatus.COMPLETED
            assert tracker.active_sessions == 0

            sent = [(aid, txt) for aid, _mid, txt in bus.sent_log]
            # 1(.天澜草原) + len(members)(.同行) + 3*party_size(.潜行) + 1(.诱敌) + 3*len(members)(收兽)
            expected_total = 1 + len(member_ids) + 3 * party_size + 1 + 3 * len(member_ids)
            assert len(sent) == expected_total
            assert all(aid in ([1] + member_ids) for aid, _ in sent)
        finally:
            await engine.dispose()


@pytest.mark.asyncio
async def test_e2e_hitchhike_normal_and_slow_passerby_voting(monkeypatch):
    """验证我方 3 人开团 + 2 名群内路人正常发 .同行 蹭车凑满 5 人，且路人在圣殿与收兽阶段慢投票拖延迟结算仍稳定通关。"""
    _patch_fast_runtime(monkeypatch)
    engine, raw_factory = await _make_db()
    tracker = _TrackingSessionFactory(raw_factory)
    try:
        pb_id = await _create_custom_tianlan_playbook(raw_factory, member_ids=[2, 3])
        bus = _TianlanFakeBus(tracker=tracker)
        _register_5_accounts_on_bus(bus)
        # 模拟两名群内外部路人（非我方账号，仅通过 bus 发消息干扰）
        bus.register_account(91, 9001, "PasserbyA", "路人甲")
        bus.register_account(92, 9002, "PasserbyB", "路人乙")

        st = {
            "our_joined": 0,
            "shrine_idx": 0,
            "our_shrine_votes": 0,
            "beast_idx": 0,
            "our_beast_votes": 0,
        }
        rounds_plan = [
            (BEAST_ACTION_BURROW, "遁地"),
            (BEAST_ACTION_POUNCE, "扑击"),
            (BEAST_ACTION_HOWL, "音波低鸣"),
        ]

        def _on_send(b: _TianlanFakeBus, aid: int, mid: int, txt: str):
            if aid in (91, 92):
                return
            if txt == ".天澜草原":
                b.post_bot_message(REAL_OPEN_REPLY, reply_to_msg_id=mid)
            elif txt == ".同行":
                st["our_joined"] += 1
                if st["our_joined"] == 1:
                    b.post_bot_message("你加入了队伍（2/5，本周 0/2）。", reply_to_msg_id=mid)
                    # 路人甲在中途抢先 .同行 蹭车
                    p1_mid = b.post_user_message(91, ".同行")
                    b.post_bot_message("你加入了队伍（3/5，本周 0/2）。", reply_to_msg_id=p1_mid)
                elif st["our_joined"] == 2:
                    b.post_bot_message("你加入了队伍（4/5，本周 0/2）。", reply_to_msg_id=mid)
                    # 路人乙补齐第 5 人，触发 25 秒启程
                    async def _passerby_fill_and_depart():
                        await asyncio.sleep(0.05)
                        p2_mid = b.post_user_message(92, ".同行")
                        b.post_bot_message(REAL_JOIN_FULL_REPLY, reply_to_msg_id=p2_mid)
                        await asyncio.sleep(0.05)
                        b.post_bot_message(
                            "【天澜草原】@SongYum、@CqdOps、@PasserbyA、@MemberTwo、@PasserbyB 一行进了草原。"
                        )
                        b.post_bot_message(REAL_SHRINE_PROMPTS[0])

                    asyncio.get_running_loop().create_task(_passerby_fill_and_depart())
            elif txt == ".潜行":
                b.post_bot_message("你主张潜行。", reply_to_msg_id=mid)
                st["our_shrine_votes"] += 1
                if st["our_shrine_votes"] == 3:
                    cur_s = st["shrine_idx"]
                    st["our_shrine_votes"] = 0
                    st["shrine_idx"] += 1

                    # 模拟路人慢投票（拖延后再出结算与下一站/圣女追杀）
                    async def _slow_passerby_shrine(s_idx: int, next_idx: int):
                        await asyncio.sleep(0.08)
                        p1m = b.post_user_message(91, ".潜行")
                        b.post_bot_message("你主张潜行。", reply_to_msg_id=p1m)
                        p2m = b.post_user_message(92, ".潜行")
                        b.post_bot_message("你主张潜行。", reply_to_msg_id=p2m)
                        b.post_bot_message(REAL_SHRINE_SETTLES[s_idx])
                        if next_idx < 3:
                            b.post_bot_message(REAL_SHRINE_PROMPTS[next_idx])
                        else:
                            b.post_bot_message(REAL_PURSUIT_BROADCAST)

                    asyncio.get_running_loop().create_task(
                        _slow_passerby_shrine(cur_s, st["shrine_idx"])
                    )
            elif txt == ".诱敌":
                b.post_bot_message(REAL_LURE_REPLY, reply_to_msg_id=mid)
                b.post_bot_message(REAL_LURE_BROADCAST)
                desc, _ = rounds_plan[0]
                b.post_bot_message(
                    f"【以鼎收兽·第1/4回合】{desc}\n60 秒内：.闪避 / .稳心 / .封地 （圣兽气势 3，阵脚 3）"
                )
            elif txt in (".封地", ".闪避", ".稳心"):
                assert aid in (2, 3)
                reply_map = {
                    ".封地": "你准备封地。",
                    ".闪避": "你准备闪避。",
                    ".稳心": "你准备稳心。",
                }
                b.post_bot_message(reply_map[txt], reply_to_msg_id=mid)
                st["our_beast_votes"] += 1
                if st["our_beast_votes"] == 2:
                    cur_b = st["beast_idx"]
                    st["our_beast_votes"] = 0
                    st["beast_idx"] += 1

                    async def _slow_passerby_beast(b_idx: int, next_b: int, cmd: str):
                        await asyncio.sleep(0.08)
                        p1m = b.post_user_message(91, cmd)
                        b.post_bot_message(reply_map[cmd], reply_to_msg_id=p1m)
                        p2m = b.post_user_message(92, cmd)
                        b.post_bot_message(reply_map[cmd], reply_to_msg_id=p2m)
                        _, move_name = rounds_plan[b_idx]
                        b.post_bot_message(
                            f"【第{b_idx + 1}回合】圣兽这一下是{move_name}，4/4 人应对得当。"
                        )
                        if next_b < len(rounds_plan):
                            desc, _ = rounds_plan[next_b]
                            b.post_bot_message(
                                f"【以鼎收兽·第{next_b + 1}/4回合】{desc}\n60 秒内：.闪避 / .稳心 / .封地"
                            )
                        else:
                            b.post_bot_message(REAL_EPILOGUE_BROADCAST)
                            b.post_bot_message(REAL_SETTLE_BROADCAST)

                    asyncio.get_running_loop().create_task(
                        _slow_passerby_beast(cur_b, st["beast_idx"], txt)
                    )

        bus.on_send = _on_send
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s, b=bus: asyncio.sleep(0, result=b.make_client(int(s[-1]))),
        )
        run = await PlaybookExecutor().trigger_run(pb_id, 1, tracker, wait_completion=True)
        assert run is not None
        assert run.status == PlaybookRunStatus.COMPLETED
        our_sent = [(aid, txt) for aid, _mid, txt in bus.sent_log if aid in (1, 2, 3)]
        # 我方 3 人：1(.天澜草原) + 2(.同行) + 9(.潜行) + 1(.诱敌) + 6(收兽) = 19 条
        assert len(our_sent) == 19
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_e2e_hitchhike_passerby_snatches_slots_no_false_join_on_departure_broadcast(
    monkeypatch,
):
    """
    验证路人抢坑导致我方末尾小号入队失败（含提前启程广播防误判）：
    我方 1 + [2,3,4,5]，在 2,3 入队后 2 名路人抢满 4/5 与 5/5 坑并立即广播启程与第 1 站；
    4 收到「队伍已满」、5 收到「已启程，无法加入」，绝不因启程广播误判 4/5 入队成功；
    后续仅 [1,2,3] 参与圣殿投票、[2,3] 参与收兽，4/5 零后续发信并稳定通关。
    """
    _patch_fast_runtime(monkeypatch)
    engine, raw_factory = await _make_db()
    tracker = _TrackingSessionFactory(raw_factory)
    try:
        pb_id = await _create_custom_tianlan_playbook(
            raw_factory,
            member_ids=[2, 3, 4, 5],
            override_join_reply_timeout=0.15,
        )
        bus = _TianlanFakeBus(tracker=tracker)
        _register_5_accounts_on_bus(bus)
        bus.register_account(91, 9001, "PasserbyA", "路人甲")
        bus.register_account(92, 9002, "PasserbyB", "路人乙")

        st = {
            "our_join_ok": 0,
            "shrine_idx": 0,
            "shrine_votes": 0,
            "beast_idx": 0,
            "beast_votes": 0,
        }
        rounds_plan = [
            (BEAST_ACTION_BURROW, "遁地"),
            (BEAST_ACTION_POUNCE, "扑击"),
            (BEAST_ACTION_HOWL, "音波低鸣"),
        ]

        def _on_send(b: _TianlanFakeBus, aid: int, mid: int, txt: str):
            if aid in (91, 92):
                return
            if txt == ".天澜草原":
                b.post_bot_message(REAL_OPEN_REPLY, reply_to_msg_id=mid)
            elif txt == ".同行":
                if aid in (2, 3):
                    st["our_join_ok"] += 1
                    b.post_bot_message(
                        f"你加入了队伍（{st['our_join_ok'] + 1}/5，本周 0/2）。",
                        reply_to_msg_id=mid,
                    )
                    if aid == 3:
                        # 2 名路人立刻抢满最后 2 个坑，并在我方 4/5 发 .同行前/期间直接触发启程广播与第 1 站！
                        p1 = b.post_user_message(91, ".同行")
                        b.post_bot_message("你加入了队伍（4/5，本周 0/2）。", reply_to_msg_id=p1)
                        p2 = b.post_user_message(92, ".同行")
                        b.post_bot_message(REAL_JOIN_FULL_REPLY, reply_to_msg_id=p2)
                        b.post_bot_message(
                            "【天澜草原】@SongYum、@CqdOps、@MemberTwo、@PasserbyA、@PasserbyB 一行进了草原。"
                        )
                        b.post_bot_message(REAL_SHRINE_PROMPTS[0])
                elif aid == 4:
                    # 即便前面刚发出启程广播与第 1 站，4 收到「队伍已满」直回，绝不可误判入队成功
                    b.post_bot_message("【天澜草原】队伍已满，无法加入。", reply_to_msg_id=mid)
                elif aid == 5:
                    # 5 发 .同行 后群内已存在启程广播与第 1 站且 Bot 静默不直回：验证绝不误匹配群广播判入队成功
                    b.post_bot_message(
                        "【天澜草原】@SongYum、@CqdOps、@MemberTwo、@PasserbyA、@PasserbyB 一行进了草原。"
                    )
            elif txt == ".潜行":
                assert aid in (1, 2, 3), f"未入队小号 {aid} 误参与圣殿投票！"
                b.post_bot_message("你主张潜行。", reply_to_msg_id=mid)
                st["shrine_votes"] += 1
                if st["shrine_votes"] == 3:
                    cur_s = st["shrine_idx"]
                    st["shrine_votes"] = 0
                    st["shrine_idx"] += 1
                    b.post_bot_message(REAL_SHRINE_SETTLES[cur_s])
                    if st["shrine_idx"] < 3:
                        b.post_bot_message(REAL_SHRINE_PROMPTS[st["shrine_idx"]])
                    else:
                        b.post_bot_message(REAL_PURSUIT_BROADCAST)
            elif txt == ".诱敌":
                assert aid == 1
                b.post_bot_message(REAL_LURE_REPLY, reply_to_msg_id=mid)
                b.post_bot_message(REAL_LURE_BROADCAST)
                desc, _ = rounds_plan[0]
                b.post_bot_message(
                    f"【以鼎收兽·第1/4回合】{desc}\n60 秒内：.闪避 / .稳心 / .封地 （圣兽气势 3，阵脚 3）"
                )
            elif txt in (".封地", ".闪避", ".稳心"):
                assert aid in (2, 3), f"仅已入队小号 (2,3) 可参与收兽，收到 aid={aid}"
                reply_map = {
                    ".封地": "你准备封地。",
                    ".闪避": "你准备闪避。",
                    ".稳心": "你准备稳心。",
                }
                b.post_bot_message(reply_map[txt], reply_to_msg_id=mid)
                st["beast_votes"] += 1
                if st["beast_votes"] == 2:
                    cur_b = st["beast_idx"]
                    _, move_name = rounds_plan[cur_b]
                    st["beast_votes"] = 0
                    st["beast_idx"] += 1
                    b.post_bot_message(
                        f"【第{cur_b + 1}回合】圣兽这一下是{move_name}，4/4 人应对得当。"
                    )
                    if st["beast_idx"] < len(rounds_plan):
                        desc, _ = rounds_plan[st["beast_idx"]]
                        b.post_bot_message(
                            f"【以鼎收兽·第{st['beast_idx'] + 1}/4回合】{desc}\n60 秒内：.闪避 / .稳心 / .封地"
                        )
                    else:
                        b.post_bot_message(REAL_EPILOGUE_BROADCAST)
                        b.post_bot_message(REAL_SETTLE_BROADCAST)

        bus.on_send = _on_send
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s, b=bus: asyncio.sleep(0, result=b.make_client(int(s[-1]))),
        )
        run = await PlaybookExecutor().trigger_run(pb_id, 1, tracker, wait_completion=True)
        assert run is not None
        assert run.status == PlaybookRunStatus.COMPLETED
        # 4 和 5 仅发过 1 次 .同行，绝无后续圣殿/收兽发信
        assert [txt for aid, _mid, txt in bus.sent_log if aid == 4] == [".同行"]
        assert [txt for aid, _mid, txt in bus.sent_log if aid == 5] == [".同行"]
        # 实际入队我方成员：1(1+3+1=5), 2(1+3+3=7), 3(1+3+3=7)
        assert len([1 for aid, _mid, _txt in bus.sent_log if aid == 1]) == 5
        assert len([1 for aid, _mid, _txt in bus.sent_log if aid == 2]) == 7
        assert len([1 for aid, _mid, _txt in bus.sent_log if aid == 3]) == 7
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_e2e_hitchhike_extreme_4_passersby_fill_all_slots_leader_only_in_party(
    monkeypatch,
):
    """
    极端场景：4 名路人瞬间抢满全部 4 个坑，我方小号全部入队失败（0 小号入队，仅队长进本）：
    - 子场景 A：队长抢到 .诱敌 -> members_beast_action 与 party_beast_action 均跳过，队长静候路人收兽通关。
    - 子场景 B：路人抢发 .诱敌 -> party_beast_action 激活，仅队长（party_all=[1]）参与收兽并通关。
    """
    for passerby_snatches_lure in (False, True):
        _patch_fast_runtime(monkeypatch)
        engine, raw_factory = await _make_db()
        tracker = _TrackingSessionFactory(raw_factory)
        try:
            pb_id = await _create_custom_tianlan_playbook(
                raw_factory, member_ids=[2, 3]
            )
            bus = _TianlanFakeBus(tracker=tracker)
            _register_5_accounts_on_bus(bus)
            bus.register_account(91, 9001, "PasserbyA", "路人甲")

            st = {"shrine_idx": 0, "beast_idx": 0}
            rounds_plan = [
                (BEAST_ACTION_BURROW, "遁地"),
                (BEAST_ACTION_POUNCE, "扑击"),
                (BEAST_ACTION_HOWL, "音波低鸣"),
            ]

            def _on_send(b: _TianlanFakeBus, aid: int, mid: int, txt: str):
                if aid == 91:
                    return
                if txt == ".天澜草原":
                    b.post_bot_message(REAL_OPEN_REPLY, reply_to_msg_id=mid)
                    # 4 名路人立刻占满所有坑并启程
                    b.post_bot_message(
                        "【天澜草原】@SongYum、@PasserbyA、@P2、@P3、@P4 一行进了草原。"
                    )
                    b.post_bot_message(REAL_SHRINE_PROMPTS[0])
                elif txt == ".同行":
                    b.post_bot_message("【天澜草原】人数已满，无法加入。", reply_to_msg_id=mid)
                elif txt == ".潜行":
                    assert aid == 1, "仅队长入本，小号绝不可投票"
                    b.post_bot_message("你主张潜行。", reply_to_msg_id=mid)
                    cur_s = st["shrine_idx"]
                    st["shrine_idx"] += 1
                    b.post_bot_message(REAL_SHRINE_SETTLES[cur_s])
                    if st["shrine_idx"] < 3:
                        b.post_bot_message(REAL_SHRINE_PROMPTS[st["shrine_idx"]])
                    else:
                        b.post_bot_message(REAL_PURSUIT_BROADCAST)
                        if passerby_snatches_lure:
                            p_mid = b.post_user_message(91, ".诱敌")
                            b.post_bot_message("你引开了两位仙师。", reply_to_msg_id=p_mid)
                            b.post_bot_message(
                                "【诱敌】@PasserbyA 化作一道遁光往东北去了，两位大仙师果然追了上去。"
                            )
                            desc, _ = rounds_plan[0]
                            b.post_bot_message(
                                f"【以鼎收兽·第1/4回合】{desc}\n60 秒内：.闪避 / .稳心 / .封地"
                            )
                elif txt == ".诱敌":
                    assert aid == 1
                    if passerby_snatches_lure:
                        b.post_bot_message("【天澜草原】已有人诱敌，无法重复诱敌。", reply_to_msg_id=mid)
                    else:
                        b.post_bot_message(REAL_LURE_REPLY, reply_to_msg_id=mid)
                        b.post_bot_message(REAL_LURE_BROADCAST)

                        # 4 名路人自行完成 3 回合收兽并触发最终结算
                        async def _passersby_finish_beast():
                            for idx, (desc, move_name) in enumerate(rounds_plan):
                                await asyncio.sleep(0.04)
                                b.post_bot_message(
                                    f"【以鼎收兽·第{idx + 1}/4回合】{desc}\n60 秒内：.闪避 / .稳心 / .封地"
                                )
                                await asyncio.sleep(0.04)
                                b.post_bot_message(
                                    f"【第{idx + 1}回合】圣兽这一下是{move_name}，4/4 人应对得当。"
                                )
                            b.post_bot_message(REAL_EPILOGUE_BROADCAST)
                            b.post_bot_message(REAL_SETTLE_BROADCAST)

                        asyncio.get_running_loop().create_task(_passersby_finish_beast())
                elif txt in (".封地", ".闪避", ".稳心"):
                    assert passerby_snatches_lure is True, "队长已诱敌且0小号入队时我方不得发收兽招式"
                    assert aid == 1, "仅队长在 party_all 中参与收兽"
                    reply_map = {
                        ".封地": "你准备封地。",
                        ".闪避": "你准备闪避。",
                        ".稳心": "你准备稳心。",
                    }
                    b.post_bot_message(reply_map[txt], reply_to_msg_id=mid)
                    cur_b = st["beast_idx"]
                    _, move_name = rounds_plan[cur_b]
                    st["beast_idx"] += 1
                    b.post_bot_message(
                        f"【第{cur_b + 1}回合】圣兽这一下是{move_name}，4/4 人应对得当。"
                    )
                    if st["beast_idx"] < len(rounds_plan):
                        desc, _ = rounds_plan[st["beast_idx"]]
                        b.post_bot_message(
                            f"【以鼎收兽·第{st['beast_idx'] + 1}/4回合】{desc}\n60 秒内：.闪避 / .稳心 / .封地"
                        )
                    else:
                        b.post_bot_message(REAL_EPILOGUE_BROADCAST)
                        b.post_bot_message(REAL_SETTLE_BROADCAST)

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
            assert run.status == PlaybookRunStatus.COMPLETED
            leader_cmds = [txt for aid, _mid, txt in bus.sent_log if aid == 1]
            if passerby_snatches_lure:
                assert leader_cmds == [
                    ".天澜草原",
                    ".潜行",
                    ".潜行",
                    ".潜行",
                    ".诱敌",
                    ".封地",
                    ".闪避",
                    ".稳心",
                ]
            else:
                assert leader_cmds == [".天澜草原", ".潜行", ".潜行", ".潜行", ".诱敌"]
        finally:
            await engine.dispose()


@pytest.mark.asyncio
async def test_e2e_hitchhike_passerby_snatches_lure_direct_reject_and_silent_timeout(
    monkeypatch,
):
    """
    验证圣女追杀阶段路人抢发 .诱敌的两种边界情形：
    - 情形 A（直回拒绝）：路人先发 .诱敌 并播报第 1 回合，队长发 .诱敌 收到「已有人诱敌」直回拒绝。
    - 情形 B（静默超时）：路人先发 .诱敌 并播报第 1 回合，队长发 .诱敌 后 Bot 静默无回复直至超时。
    两种情形均绝不可把路人诱敌播报或第 1 回合广播误判为队长诱敌成功，且包含队长在内的 party_all 正常参与全部收兽回合。
    """
    for silent_timeout in (False, True):
        _patch_fast_runtime(monkeypatch)
        engine, raw_factory = await _make_db()
        tracker = _TrackingSessionFactory(raw_factory)
        try:
            pb_id = await _create_custom_tianlan_playbook(
                raw_factory,
                member_ids=[2, 3],
                override_lure_reply_timeout=0.15 if silent_timeout else None,
            )
            bus = _TianlanFakeBus(tracker=tracker)
            _register_5_accounts_on_bus(bus)
            bus.register_account(91, 9001, "PasserbyA", "路人甲")

            st = {
                "joined": 0,
                "shrine_idx": 0,
                "shrine_votes": 0,
                "beast_idx": 0,
                "beast_votes": 0,
                "beast_voters": [],
            }
            rounds_plan = [
                (BEAST_ACTION_BURROW, "遁地"),
                (BEAST_ACTION_POUNCE, "扑击"),
                (BEAST_ACTION_HOWL, "音波低鸣"),
            ]

            def _on_send(b: _TianlanFakeBus, aid: int, mid: int, txt: str):
                if aid == 91:
                    return
                if txt == ".天澜草原":
                    b.post_bot_message(REAL_OPEN_REPLY, reply_to_msg_id=mid)
                elif txt == ".同行":
                    st["joined"] += 1
                    b.post_bot_message(
                        f"你加入了队伍（{st['joined'] + 1}/5，本周 0/2）。",
                        reply_to_msg_id=mid,
                    )
                    if st["joined"] == 2:
                        p_mid = b.post_user_message(91, ".同行")
                        b.post_bot_message("你加入了队伍（4/5，本周 0/2）。", reply_to_msg_id=p_mid)
                        b.post_bot_message(
                            "【天澜草原】@SongYum、@CqdOps、@MemberTwo、@PasserbyA 一行进了草原。"
                        )
                        b.post_bot_message(REAL_SHRINE_PROMPTS[0])
                elif txt == ".潜行":
                    b.post_bot_message("你主张潜行。", reply_to_msg_id=mid)
                    st["shrine_votes"] += 1
                    if st["shrine_votes"] == 3:
                        cur_s = st["shrine_idx"]
                        st["shrine_votes"] = 0
                        st["shrine_idx"] += 1
                        b.post_bot_message(REAL_SHRINE_SETTLES[cur_s])
                        if st["shrine_idx"] < 3:
                            b.post_bot_message(REAL_SHRINE_PROMPTS[st["shrine_idx"]])
                        else:
                            b.post_bot_message(REAL_PURSUIT_BROADCAST)
                            # 路人抢先发出 .诱敌，Bot 广播路人诱敌 + 立即出第 1 回合题面
                            p_lure = b.post_user_message(91, ".诱敌")
                            b.post_bot_message("你引开了两位仙师。", reply_to_msg_id=p_lure)
                            b.post_bot_message(
                                "【诱敌】@PasserbyA 化作一道遁光往东北去了，两位大仙师果然追了上去。"
                            )
                            desc, _ = rounds_plan[0]
                            b.post_bot_message(
                                f"【以鼎收兽·第1/4回合】{desc}\n60 秒内：.闪避 / .稳心 / .封地 （圣兽气势 3，阵脚 3）"
                            )
                elif txt == ".诱敌":
                    assert aid == 1
                    if not silent_timeout:
                        b.post_bot_message(
                            "【天澜草原】已有道友诱敌，无法重复诱敌。",
                            reply_to_msg_id=mid,
                        )
                    # silent_timeout=True 时 Bot 不直回任何消息，验证仅等待超时且绝不误匹配路人播报或第 1 回合广播
                elif txt in (".封地", ".闪避", ".稳心"):
                    reply_map = {
                        ".封地": "你准备封地。",
                        ".闪避": "你准备闪避。",
                        ".稳心": "你准备稳心。",
                    }
                    b.post_bot_message(reply_map[txt], reply_to_msg_id=mid)
                    st["beast_votes"] += 1
                    st["beast_voters"].append((st["beast_idx"] + 1, aid, txt))
                    if st["beast_votes"] == 3:
                        cur_b = st["beast_idx"]
                        _, move_name = rounds_plan[cur_b]
                        st["beast_votes"] = 0
                        st["beast_idx"] += 1
                        b.post_bot_message(
                            f"【第{cur_b + 1}回合】圣兽这一下是{move_name}，3/3 人应对得当。"
                        )
                        if st["beast_idx"] < len(rounds_plan):
                            desc, _ = rounds_plan[st["beast_idx"]]
                            b.post_bot_message(
                                f"【以鼎收兽·第{st['beast_idx'] + 1}/4回合】{desc}\n60 秒内：.闪避 / .稳心 / .封地"
                            )
                        else:
                            b.post_bot_message(REAL_EPILOGUE_BROADCAST)
                            b.post_bot_message(REAL_SETTLE_BROADCAST)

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
            assert run.status == PlaybookRunStatus.COMPLETED
            # 确认包含队长(1)在内的我方全员 [1, 2, 3] 完整参与了全部 3 回合收兽
            assert st["beast_voters"] == [
                (1, 1, ".封地"),
                (1, 2, ".封地"),
                (1, 3, ".封地"),
                (2, 1, ".闪避"),
                (2, 2, ".闪避"),
                (2, 3, ".闪避"),
                (3, 1, ".稳心"),
                (3, 2, ".稳心"),
                (3, 3, ".稳心"),
            ]
        finally:
            await engine.dispose()


@pytest.mark.asyncio
async def test_e2e_insufficient_players_disband_early_exit(monkeypatch):
    """验证 2 人开团带路人（members.min_count=1）若无路人蹭车、2 分钟后 Bot 播报人数不足解散时精准早退判 FAILED 且不扣周配额。"""
    _patch_fast_runtime(monkeypatch)
    engine, raw_factory = await _make_db()
    tracker = _TrackingSessionFactory(raw_factory)
    try:
        pb_id = await _create_custom_tianlan_playbook(
            raw_factory,
            member_ids=[2],
            members_min_count=1,
        )
        bus = _TianlanFakeBus(tracker=tracker)
        _register_5_accounts_on_bus(bus)

        def _on_send(b: _TianlanFakeBus, aid: int, mid: int, txt: str):
            if txt == ".天澜草原":
                b.post_bot_message(REAL_OPEN_REPLY, reply_to_msg_id=mid)
            elif txt == ".同行":
                b.post_bot_message("你加入了队伍（2/5，本周 0/2）。", reply_to_msg_id=mid)
                # 无人继续蹭车，2 分钟后 Bot 广播人数不足解散
                b.post_bot_message("【天澜草原】集结时间已到，人数不足，本次队伍已解散。")

        bus.on_send = _on_send
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s, b=bus: asyncio.sleep(0, result=b.make_client(int(s[-1]))),
        )
        run = await PlaybookExecutor().trigger_run(pb_id, 1, tracker, wait_completion=True)
        assert run is not None
        assert run.status == PlaybookRunStatus.FAILED
        # 确认不消耗本地周配额
        async with raw_factory() as db:
            pb = (
                await db.execute(select(Playbook).where(Playbook.id == pb_id))
            ).scalar_one()
            q = await get_playbook_quota_status(db, pb)
            assert q.used_count == 0
            assert q.is_exhausted is False
    finally:
        await engine.dispose()


# ==============================================================================
# 5. 2026-12-26 实录同步回归（弱哨自动斩哨、念经陷阱潜行、开团双回复、败退早退、真实周常耗尽）
# ==============================================================================


@pytest.mark.asyncio
async def test_e2e_auto_shrine_weak_zhanshao_trap_stealth_explicit_override_and_double_open_reply(
    monkeypatch,
):
    """
    验证 2026-12-26 实录驱动升级：
    1. 开团 .天澜草原 先收第 1 条直回「你在草原边上等同行的人（本周 0/2）。」，延迟后再收正式招募公告，准确等待第 2 条不误判。
    2. vars.shrine_action 默认 auto：念经强哨陷阱 -> .潜行，真弱哨（殿前只拴着两匹马，炊烟也淡。）-> .斩哨，共享前缀未知变体（殿前只拴着两匹马，炊烟也淡得反常。）-> .潜行。
    3. 显式覆写 vars.shrine_action=".潜行" 或 ".斩哨" 时，三站严格按显式动作执行。
    4. 以鼎收兽使用官方正式招式名「长啸」结算稳定通关。
    """
    shrine_prompts = [
        REAL_SHRINE_TRAP_PROMPT_TEMPLATE.format(idx=1, name="白狼圣殿", trace=0),
        REAL_SHRINE_WEAK_PROMPT_TEMPLATE.format(idx=2, name="青羊圣殿", trace=1),
        (
            "【天澜草原·第3站】前方是金鹰圣殿。殿前只拴着两匹马，炊烟也淡得反常。\n"
            "90 秒内投票：.潜行 或 .斩哨（踪迹 1）"
        ),
    ]
    shrine_names = ["白狼圣殿", "青羊圣殿", "金鹰圣殿"]
    cases = [
        (None, [".潜行", ".斩哨", ".潜行"]),
        ({"shrine_action": ".潜行"}, [".潜行", ".潜行", ".潜行"]),
        ({"shrine_action": ".斩哨"}, [".斩哨", ".斩哨", ".斩哨"]),
    ]

    for override_vars, expected_station_cmds in cases:
        _patch_fast_runtime(monkeypatch)
        engine, raw_factory = await _make_db()
        tracker = _TrackingSessionFactory(raw_factory)
        try:
            pb_id = await _create_custom_tianlan_playbook(
                raw_factory, member_ids=[2, 3, 4, 5]
            )
            bus = _TianlanFakeBus(tracker=tracker)
            _register_5_accounts_on_bus(bus)

            st = {
                "join_count": 0,
                "shrine_idx": 0,
                "shrine_votes": 0,
                "shrine_cmds_by_station": [[], [], []],
                "beast_idx": 0,
                "beast_votes": 0,
            }
            rounds_plan = [
                (BEAST_ACTION_HOWL, "长啸"),
                (BEAST_ACTION_HOWL, "长啸"),
                (BEAST_ACTION_POUNCE, "扑击"),
            ]

            def _on_send(b: _TianlanFakeBus, aid: int, mid: int, txt: str):
                if txt == ".天澜草原":
                    # 模拟 2026-12-26 实录开团双回复：先直回等待中，再延迟发正式招募公告
                    b.post_bot_message(REAL_OPEN_WAITING_REPLY, reply_to_msg_id=mid)

                    async def _delayed_recruit():
                        await asyncio.sleep(0.04)
                        b.post_bot_message(REAL_OPEN_REPLY, reply_to_msg_id=mid)

                    asyncio.get_running_loop().create_task(_delayed_recruit())
                elif txt == ".同行":
                    st["join_count"] += 1
                    jc = st["join_count"]
                    if jc < 4:
                        b.post_bot_message(REAL_JOIN_MID_REPLIES[jc - 1], reply_to_msg_id=mid)
                    else:
                        b.post_bot_message(REAL_JOIN_FULL_REPLY, reply_to_msg_id=mid)
                        b.post_bot_message(REAL_DEPARTURE_BROADCAST)
                        b.post_bot_message(shrine_prompts[0])
                elif txt in (".潜行", ".斩哨"):
                    verb = "潜行" if txt == ".潜行" else "斩哨"
                    b.post_bot_message(f"你主张{verb}。", reply_to_msg_id=mid)
                    cur_s = st["shrine_idx"]
                    st["shrine_cmds_by_station"][cur_s].append(txt)
                    st["shrine_votes"] += 1
                    if st["shrine_votes"] == 5:
                        st["shrine_votes"] = 0
                        st["shrine_idx"] += 1
                        if cur_s == 1 and txt == ".斩哨":
                            b.post_bot_message(
                                REAL_SHRINE_WEAK_SETTLE_TEMPLATE.format(name=shrine_names[cur_s])
                            )
                        elif cur_s == 0 and txt == ".斩哨":
                            b.post_bot_message(
                                REAL_SHRINE_TRAP_SETTLE_TEMPLATE.format(name=shrine_names[cur_s])
                            )
                        else:
                            b.post_bot_message(REAL_SHRINE_SETTLES[cur_s])
                        if st["shrine_idx"] < 3:
                            b.post_bot_message(shrine_prompts[st["shrine_idx"]])
                        else:
                            b.post_bot_message(
                                REAL_PURSUIT_BROADCAST.replace("圣兽要斗 4 回合。", "圣兽要斗 5 回合。")
                            )
                elif txt == ".诱敌":
                    b.post_bot_message(REAL_LURE_REPLY, reply_to_msg_id=mid)
                    b.post_bot_message(REAL_LURE_BROADCAST)
                    desc, _ = rounds_plan[0]
                    b.post_bot_message(
                        f"【以鼎收兽·第1/5回合】{desc}\n60 秒内：.闪避 / .稳心 / .封地　（圣兽气势 3，阵脚 3）"
                    )
                elif txt in (".封地", ".闪避", ".稳心"):
                    assert aid != 1
                    reply_map = {
                        ".封地": "你准备封地。",
                        ".闪避": "你准备闪避。",
                        ".稳心": "你准备稳心。",
                    }
                    b.post_bot_message(reply_map[txt], reply_to_msg_id=mid)
                    st["beast_votes"] += 1
                    if st["beast_votes"] == 4:
                        cur_b = st["beast_idx"]
                        _, move_name = rounds_plan[cur_b]
                        st["beast_votes"] = 0
                        st["beast_idx"] += 1
                        rem = max(0, len(rounds_plan) - st["beast_idx"])
                        b.post_bot_message(
                            f"【第{cur_b + 1}回合】圣兽这一下是{move_name}，"
                            f"4/4 人应对得当，它的气势弱了一截（气势 {rem}）。"
                        )
                        if st["beast_idx"] < len(rounds_plan):
                            desc, _ = rounds_plan[st["beast_idx"]]
                            b.post_bot_message(
                                f"【以鼎收兽·第{st['beast_idx'] + 1}/5回合】{desc}\n"
                                f"60 秒内：.闪避 / .稳心 / .封地　（圣兽气势 {rem}，阵脚 3）"
                            )
                        else:
                            b.post_bot_message(REAL_EPILOGUE_BROADCAST)
                            b.post_bot_message(REAL_SETTLE_BROADCAST)

            bus.on_send = _on_send
            monkeypatch.setattr(
                me_module.telethon_manager,
                "get_client",
                lambda s, b=bus: asyncio.sleep(0, result=b.make_client(int(s[-1]))),
            )
            run = await PlaybookExecutor().trigger_run(
                pb_id, 1, tracker, override_vars=override_vars, wait_completion=True
            )
            assert run is not None
            assert run.status == PlaybookRunStatus.COMPLETED
            assert tracker.active_sessions == 0
            for idx, exp_cmd in enumerate(expected_station_cmds):
                assert st["shrine_cmds_by_station"][idx] == [exp_cmd] * 5
        finally:
            await engine.dispose()


@pytest.mark.asyncio
async def test_e2e_defeat_early_exit_at_round4_and_final_round5_with_miss_round_guard(
    monkeypatch,
):
    """
    回放 2026-12-26 场次 2 实录败退流程并覆盖满 5 回合败退：
    - 场景 A（4 回合局）：第 3 回合播报「阵脚被冲乱（阵脚 -1，剩 2）」绝不误早退，继续完成第 4 回合；
      第 4 回合结束后播报「阵脚散了...」+「【天澜草原】败退而归。」，第 5 次循环 wait_beast_prompt 立即早退并经 verify_early_exit 判 FAILED（不傻等超时）。
    - 场景 B（5 回合满打局）：第 5 回合结束后播报「阵脚散了...」+「【天澜草原】败退而归。」，wait_final_settle 立即命中 failure_keywords 判 FAILED。
    """
    for total_rounds in (4, 5):
        _patch_fast_runtime(monkeypatch)
        engine, raw_factory = await _make_db()
        tracker = _TrackingSessionFactory(raw_factory)
        try:
            pb_id = await _create_custom_tianlan_playbook(
                raw_factory, member_ids=[2, 3, 4, 5]
            )
            bus = _TianlanFakeBus(tracker=tracker)
            _register_5_accounts_on_bus(bus)

            st = {
                "join_count": 0,
                "shrine_idx": 0,
                "shrine_votes": 0,
                "beast_idx": 0,
                "beast_votes": 0,
                "rounds_acted": [],
            }

            def _on_send(b: _TianlanFakeBus, aid: int, mid: int, txt: str):
                if txt == ".天澜草原":
                    b.post_bot_message(REAL_OPEN_REPLY, reply_to_msg_id=mid)
                elif txt == ".同行":
                    st["join_count"] += 1
                    if st["join_count"] < 4:
                        b.post_bot_message(
                            REAL_JOIN_MID_REPLIES[st["join_count"] - 1],
                            reply_to_msg_id=mid,
                        )
                    else:
                        b.post_bot_message(REAL_JOIN_FULL_REPLY, reply_to_msg_id=mid)
                        b.post_bot_message(REAL_DEPARTURE_BROADCAST)
                        b.post_bot_message(REAL_SHRINE_PROMPTS[0])
                elif txt == ".潜行":
                    b.post_bot_message("你主张潜行。", reply_to_msg_id=mid)
                    st["shrine_votes"] += 1
                    if st["shrine_votes"] == 5:
                        cur_s = st["shrine_idx"]
                        st["shrine_votes"] = 0
                        st["shrine_idx"] += 1
                        b.post_bot_message(REAL_SHRINE_SETTLES[cur_s])
                        if st["shrine_idx"] < 3:
                            b.post_bot_message(REAL_SHRINE_PROMPTS[st["shrine_idx"]])
                        else:
                            b.post_bot_message(
                                REAL_PURSUIT_BROADCAST.replace(
                                    "圣兽要斗 4 回合。",
                                    f"圣兽要斗 {total_rounds} 回合。",
                                )
                            )
                elif txt == ".诱敌":
                    b.post_bot_message(REAL_LURE_REPLY, reply_to_msg_id=mid)
                    b.post_bot_message(REAL_LURE_BROADCAST)
                    b.post_bot_message(
                        f"【以鼎收兽·第1/{total_rounds}回合】{BEAST_ACTION_POUNCE}\n"
                        "60 秒内：.闪避 / .稳心 / .封地　（圣兽气势 3，阵脚 3）"
                    )
                elif txt == ".闪避":
                    b.post_bot_message("你准备闪避。", reply_to_msg_id=mid)
                    st["beast_votes"] += 1
                    if st["beast_votes"] == 4:
                        cur_r = st["beast_idx"] + 1
                        st["rounds_acted"].append(cur_r)
                        st["beast_votes"] = 0
                        st["beast_idx"] += 1
                        if cur_r == 1:
                            b.post_bot_message(
                                "【第1回合】圣兽这一下是扑击，4/4 人应对得当，它的气势弱了一截（气势 2）。"
                            )
                        elif cur_r == 2:
                            b.post_bot_message(
                                "【第2回合】圣兽这一下是扑击，4/4 人应对得当，它的气势弱了一截（气势 1）。"
                            )
                        elif cur_r == 3:
                            # 实录回合失误文案「阵脚被冲乱」：必须继续执行后续回合，不误判早退
                            b.post_bot_message(REAL_BEAST_MISS_ROUND3)
                        else:
                            b.post_bot_message(
                                f"【第{cur_r}回合】圣兽这一下是扑击，只有 0/4 人应对得当，阵脚被冲乱（阵脚 -1，剩 1）。"
                            )
                        if cur_r < total_rounds:
                            b.post_bot_message(
                                f"【以鼎收兽·第{cur_r + 1}/{total_rounds}回合】{BEAST_ACTION_POUNCE}\n"
                                "60 秒内：.闪避 / .稳心 / .封地　（圣兽气势 1，阵脚 2）"
                            )
                        else:
                            # 回合用尽气势仍剩 1、阵脚剩 1 -> 实录败退剧情与败退结算
                            b.post_bot_message(REAL_DEFEAT_EPILOGUE)
                            b.post_bot_message(REAL_DEFEAT_SETTLE)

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
            assert run.status == PlaybookRunStatus.FAILED
            assert st["rounds_acted"] == list(range(1, total_rounds + 1))

            # 确认未因超时失败：4 回合局由 verify_early_exit 拒绝，5 回合局由 wait_final_settle 命中失败词
            async with raw_factory() as db:
                step_rows = (
                    await db.execute(
                        select(PlaybookRunStep)
                        .where(PlaybookRunStep.run_id == run.id)
                        .order_by(PlaybookRunStep.id.asc())
                    )
                ).scalars().all()
            failed_steps = [s for s in step_rows if s.status == "failed"]
            assert len(failed_steps) >= 1
            if total_rounds == 4:
                assert any(s.step_id == "verify_early_exit" for s in failed_steps)
            else:
                assert any(s.step_id == "wait_final_settle" for s in failed_steps)
                assert all("超时" not in (s.error_message or "") for s in failed_steps)
        finally:
            await engine.dispose()


@pytest.mark.asyncio
async def test_e2e_real_weekly_quota_exhausted_transcript_reply_cooldown(monkeypatch):
    """使用 2026-12-26 19:08 采集的真实周常耗尽拒入原文验证开团拦截与单队员精准冷却隔离。"""
    _patch_fast_runtime(monkeypatch)
    engine, raw_factory = await _make_db()
    tracker = _TrackingSessionFactory(raw_factory)
    try:
        pb_id = await _create_custom_tianlan_playbook(
            raw_factory, member_ids=[2, 3, 4, 5]
        )

        # 场景 1：队长发 .天澜草原 收到真实拒入原文 -> QUOTA_EXHAUSTED 且仅冷却队长(1)
        bus1 = _TianlanFakeBus(tracker=tracker)
        _register_5_accounts_on_bus(bus1)
        bus1.on_send = lambda b, aid, mid, txt: (
            b.post_bot_message(REAL_QUOTA_EXHAUSTED_REPLY, reply_to_msg_id=mid)
            if txt == ".天澜草原"
            else None
        )
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s, b=bus1: asyncio.sleep(0, result=b.make_client(int(s[-1]))),
        )
        run1 = await PlaybookExecutor().trigger_run(pb_id, 1, tracker, wait_completion=True)
        assert run1 is not None
        assert run1.status == PlaybookRunStatus.QUOTA_EXHAUSTED
        async with raw_factory() as db:
            cds1 = (
                await db.execute(
                    select(PlaybookQuotaCooldown).where(
                        PlaybookQuotaCooldown.playbook_id == pb_id
                    )
                )
            ).scalars().all()
            assert [(r.scope_type, r.account_id) for r in cds1] == [("account", 1)]
            for r in cds1:
                await db.delete(r)
            await db.commit()

        # 场景 2：仅小号 4 收到真实周常耗尽原文 -> 精准冷却小号 4，其余 4 人仍顺利通关
        bus2 = _TianlanFakeBus(tracker=tracker)
        _register_5_accounts_on_bus(bus2)
        st = {
            "attempts": 0,
            "joined": 0,
            "shrine_idx": 0,
            "shrine_votes": 0,
            "beast_idx": 0,
            "beast_votes": 0,
        }
        rounds_plan = [
            (BEAST_ACTION_BURROW, "遁地"),
            (BEAST_ACTION_POUNCE, "扑击"),
            (BEAST_ACTION_HOWL, "长啸"),
        ]

        def _on_send2(b: _TianlanFakeBus, aid: int, mid: int, txt: str):
            if txt == ".天澜草原":
                b.post_bot_message(REAL_OPEN_REPLY, reply_to_msg_id=mid)
            elif txt == ".同行":
                st["attempts"] += 1
                if aid == 4:
                    b.post_bot_message(REAL_QUOTA_EXHAUSTED_REPLY, reply_to_msg_id=mid)
                else:
                    st["joined"] += 1
                    b.post_bot_message(
                        f"你加入了队伍（{st['joined'] + 1}/5，本周 0/2）。",
                        reply_to_msg_id=mid,
                    )
                if st["attempts"] == 4:
                    b.post_bot_message(REAL_DEPARTURE_BROADCAST)
                    b.post_bot_message(REAL_SHRINE_PROMPTS[0])
            elif txt == ".潜行":
                assert aid != 4
                b.post_bot_message("你主张潜行。", reply_to_msg_id=mid)
                st["shrine_votes"] += 1
                if st["shrine_votes"] == 4:
                    cur_s = st["shrine_idx"]
                    st["shrine_votes"] = 0
                    st["shrine_idx"] += 1
                    b.post_bot_message(REAL_SHRINE_SETTLES[cur_s])
                    if st["shrine_idx"] < 3:
                        b.post_bot_message(REAL_SHRINE_PROMPTS[st["shrine_idx"]])
                    else:
                        b.post_bot_message(REAL_PURSUIT_BROADCAST)
            elif txt == ".诱敌":
                b.post_bot_message(REAL_LURE_REPLY, reply_to_msg_id=mid)
                b.post_bot_message(REAL_LURE_BROADCAST)
                desc, _ = rounds_plan[0]
                b.post_bot_message(
                    f"【以鼎收兽·第1/4回合】{desc}\n60 秒内：.闪避 / .稳心 / .封地 （圣兽气势 3，阵脚 3）"
                )
            elif txt in (".封地", ".闪避", ".稳心"):
                assert aid in (2, 3, 5)
                reply_map = {
                    ".封地": "你准备封地。",
                    ".闪避": "你准备闪避。",
                    ".稳心": "你准备稳心。",
                }
                b.post_bot_message(reply_map[txt], reply_to_msg_id=mid)
                st["beast_votes"] += 1
                if st["beast_votes"] == 3:
                    cur_b = st["beast_idx"]
                    _, move_name = rounds_plan[cur_b]
                    st["beast_votes"] = 0
                    st["beast_idx"] += 1
                    b.post_bot_message(
                        f"【第{cur_b + 1}回合】圣兽这一下是{move_name}，3/3 人应对得当。"
                    )
                    if st["beast_idx"] < len(rounds_plan):
                        desc, _ = rounds_plan[st["beast_idx"]]
                        b.post_bot_message(
                            f"【以鼎收兽·第{st['beast_idx'] + 1}/4回合】{desc}\n60 秒内：.闪避 / .稳心 / .封地"
                        )
                    else:
                        b.post_bot_message(REAL_EPILOGUE_BROADCAST)
                        b.post_bot_message(REAL_SETTLE_BROADCAST)

        bus2.on_send = _on_send2
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s, b=bus2: asyncio.sleep(0, result=b.make_client(int(s[-1]))),
        )
        run2 = await PlaybookExecutor().trigger_run(pb_id, 1, tracker, wait_completion=True)
        assert run2 is not None
        assert run2.status == PlaybookRunStatus.COMPLETED
        assert [txt for aid, _mid, txt in bus2.sent_log if aid == 4] == [".同行"]
        async with raw_factory() as db:
            cds2 = (
                await db.execute(
                    select(PlaybookQuotaCooldown).where(
                        PlaybookQuotaCooldown.playbook_id == pb_id
                    )
                )
            ).scalars().all()
            assert [(r.scope_type, r.account_id) for r in cds2] == [("account", 4)]
    finally:
        await engine.dispose()


# ==============================================================================
# 6. 2026-12-27 满倒计时播报超时与时间窗冗余可控时钟仿真 E2E 回归
# ==============================================================================


class _VirtualClock:
    """可控虚拟时钟：驱动 PlaybookExecutor 与 MessageEngine 的真实超时、时间窗与 msg.date 迟读扣减。"""

    def __init__(self, start_wall: Optional[datetime] = None):
        self._mono = 1000.0
        self._start_mono = self._mono
        self._base_wall = start_wall or datetime(2026, 12, 27, 12, 0, 0, tzinfo=timezone.utc)
        self._scheduled: list[tuple[float, int, Any]] = []
        self._seq = 0

    def mono(self) -> float:
        return self._mono

    def wall(self) -> datetime:
        return self._base_wall + timedelta(seconds=self._mono - self._start_mono)

    def schedule_in(self, delay_seconds: float, fn) -> float:
        due = self._mono + float(delay_seconds)
        self._seq += 1
        self._scheduled.append((due, self._seq, fn))
        self._scheduled.sort(key=lambda item: (item[0], item[1]))
        return due

    def advance(self, seconds: float) -> None:
        target = self._mono + max(0.0, float(seconds))
        while self._scheduled and self._scheduled[0][0] <= target + 1e-9:
            due, _seq, fn = self._scheduled.pop(0)
            self._mono = due
            fn()
        self._mono = target


def _strip_member_delays_preserve_timeouts(steps: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """仅去除成员间随机发信延迟，100% 保留模板原始超时、时间窗与批处理时限。"""
    out = []
    for st in steps:
        copy = dict(st)
        if copy.get("delay_between_members"):
            copy["delay_between_members"] = [0.0, 0.0]
        if copy.get("type") == "loop" and isinstance(copy.get("steps"), list):
            copy["steps"] = _strip_member_delays_preserve_timeouts(copy["steps"])
        out.append(copy)
    return out


def _patch_virtual_clock_runtime(monkeypatch, clock: _VirtualClock, executor: PlaybookExecutor) -> None:
    """将执行器时钟与消息引擎轮询休眠接入虚拟时钟（保留执行器后台心跳真实休眠，避免 SQLite 并发冲突）。"""
    monkeypatch.setattr(executor, "_now_mono", clock.mono)
    monkeypatch.setattr(executor, "_now_wall", clock.wall)

    async def _fake_me_sleep(seconds: float, stop_event: Optional[asyncio.Event]) -> bool:
        if stop_event is not None and stop_event.is_set():
            return False
        clock.advance(seconds)
        await asyncio.sleep(0)
        return not (stop_event is not None and stop_event.is_set())

    monkeypatch.setattr(me_module.MessageEngine, "_interruptible_sleep", staticmethod(_fake_me_sleep))


@pytest.mark.asyncio
async def test_e2e_full_countdown_lure_broadcast_with_announcement_lag_and_window_redundancy(
    monkeypatch,
):
    """
    使用模板未经裁剪的真实超时/窗口配置（open=45s, join=40s, shrine_window/batch=120s,
    lure_window/batch=90s, leader_lure.wait_reply=80s, beast_window/batch=90s, action.wait_reply=40s），
    在可控虚拟时钟下验证 2026-12-27 满倒计时播报机制：
    1. 开团双回复第 2 条正式公告延迟 +38s（突破旧 35s）、末位小号入队确认延迟 +28s（突破旧 25s）均顺利通过；
    2. 三座圣殿存在 6s 公告 msg.date 迟读，个人确认秒回，跑满 91s 才播报结算与下一站；
    3. 圣女追杀公告存在 5s msg.date 迟读（lure_window=90s 扣减后余 85s），队长发 .诱敌 后无秒回直回，
       Bot 跑满 63s（公告发出后 68s）才群播「【诱敌】@SongYum ...」（direct_or_mention 精准命中），
       不触发 20s/60s 双重截断，成功写入 lure_actor 且队长绝不参与后续收兽，全流程 COMPLETED。
    """
    _patch_fast_runtime(monkeypatch)
    clock = _VirtualClock()
    executor = PlaybookExecutor()
    _patch_virtual_clock_runtime(monkeypatch, clock, executor)

    engine, raw_factory = await _make_db()
    tracker = _TrackingSessionFactory(raw_factory)
    try:
        tl_pb = _load_tianlan_playbook_dict()
        assert tl_pb.pop("group_name") == "修仙主群"
        tl_pb["steps"] = _strip_member_delays_preserve_timeouts(tl_pb["steps"])
        tl_pb["roles"]["leader"]["selector"] = {"mode": "explicit", "account_ids": [1]}
        tl_pb["roles"]["members"]["selector"] = {"mode": "explicit", "account_ids": [2, 3, 4, 5]}
        async with raw_factory() as db:
            db.add_all(_build_5_accounts())
            await db.commit()
            pb = await PlaybookService.create(
                db, owner_user_id=1, group_id=1, sync_scheduler=False, **tl_pb
            )
            await db.commit()
            pb_id = pb.id

        bus = _TianlanFakeBus(tracker=tracker, wall_clock=clock.wall)
        _register_5_accounts_on_bus(bus)

        st: dict[str, Any] = {
            "join_count": 0,
            "shrine_idx": 0,
            "shrine_votes": 0,
            "beast_idx": 0,
            "beast_votes": 0,
            "lure_sent_at": None,
            "lure_matched_at": None,
            "beast_voters": [],
        }
        rounds_plan = [
            (BEAST_ACTION_BURROW, "遁地"),
            (BEAST_ACTION_POUNCE, "扑击"),
            (BEAST_ACTION_HOWL, "长啸"),
        ]

        def _on_send(b: _TianlanFakeBus, aid: int, mid: int, txt: str):
            if txt == ".天澜草原":
                # +2s 直回等待中，+38s 才发正式招募公告（验证 45s 冗余覆盖旧 35s）
                clock.schedule_in(2.0, lambda m=mid: b.post_bot_message(REAL_OPEN_WAITING_REPLY, reply_to_msg_id=m))
                clock.schedule_in(38.0, lambda m=mid: b.post_bot_message(REAL_OPEN_REPLY, reply_to_msg_id=m))
            elif txt == ".同行":
                st["join_count"] += 1
                jc = st["join_count"]
                if jc < 4:
                    clock.schedule_in(
                        2.0,
                        lambda m=mid, idx=jc - 1: b.post_bot_message(
                            REAL_JOIN_MID_REPLIES[idx], reply_to_msg_id=m
                        ),
                    )
                else:
                    # 末位小号入队延迟 +28s（验证 40s 冗余覆盖旧 25s），满 5 人 30s 启程
                    def _finish_join(m=mid):
                        b.post_bot_message(REAL_JOIN_FULL_REPLY, reply_to_msg_id=m)
                        clock.schedule_in(
                            30.0,
                            lambda: (
                                b.post_bot_message(REAL_DEPARTURE_BROADCAST),
                                # 模拟第 1 站公告 msg.date 迟读 6s
                                b.post_bot_message(
                                    REAL_SHRINE_PROMPTS[0],
                                    date=clock.wall() - timedelta(seconds=6),
                                ),
                            ),
                        )

                    clock.schedule_in(28.0, _finish_join)
            elif txt in (".潜行", ".斩哨"):
                # 圣殿投票个人确认秒回，随后跑满 91s 才播报结算与下一站/圣女追杀
                verb = "潜行" if txt == ".潜行" else "斩哨"
                b.post_bot_message(f"你主张{verb}。", reply_to_msg_id=mid)
                st["shrine_votes"] += 1
                if st["shrine_votes"] == 5:
                    cur_s = st["shrine_idx"]
                    st["shrine_votes"] = 0
                    st["shrine_idx"] += 1

                    def _settle_shrine(s_idx=cur_s, nxt=st["shrine_idx"]):
                        b.post_bot_message(REAL_SHRINE_SETTLES[s_idx])
                        if nxt < 3:
                            b.post_bot_message(
                                REAL_SHRINE_PROMPTS[nxt],
                                date=clock.wall() - timedelta(seconds=6),
                            )
                        else:
                            # 圣女追杀公告 msg.date 迟读 5s（lure_window=90s 扣减后余 85s）
                            b.post_bot_message(
                                REAL_PURSUIT_BROADCAST,
                                date=clock.wall() - timedelta(seconds=5),
                            )

                    clock.schedule_in(91.0, _settle_shrine)
            elif txt == ".诱敌":
                assert aid == 1
                st["lure_sent_at"] = clock.mono()

                # 不发秒回直回！严格模拟 Bot 跑满 60s（发信后 +63s，距公告 msg.date 已 68s）才群播【诱敌】@队长
                def _broadcast_lure_after_full_countdown():
                    st["lure_matched_at"] = clock.mono()
                    b.post_bot_message(REAL_LURE_BROADCAST)
                    desc, _ = rounds_plan[0]
                    b.post_bot_message(
                        f"【以鼎收兽·第1/4回合】{desc}\n60 秒内：.闪避 / .稳心 / .封地 （圣兽气势 3，阵脚 3）"
                    )

                clock.schedule_in(63.0, _broadcast_lure_after_full_countdown)
            elif txt in (".封地", ".闪避", ".稳心"):
                assert aid != 1, "队长已诱敌成功，不得参与收兽"
                reply_map = {".封地": "你准备封地。", ".闪避": "你准备闪避。", ".稳心": "你准备稳心。"}
                b.post_bot_message(reply_map[txt], reply_to_msg_id=mid)
                st["beast_votes"] += 1
                st["beast_voters"].append((st["beast_idx"] + 1, aid, txt))
                if st["beast_votes"] == 4:
                    cur_b = st["beast_idx"]
                    _, move_name = rounds_plan[cur_b]
                    st["beast_votes"] = 0
                    st["beast_idx"] += 1

                    def _settle_beast(b_idx=cur_b, m_name=move_name, nxt=st["beast_idx"]):
                        rem = max(0, len(rounds_plan) - nxt)
                        b.post_bot_message(
                            f"【第{b_idx + 1}回合】圣兽这一下是{m_name}，4/4 人应对得当，它的气势弱了一截（气势 {rem}）。"
                        )
                        if nxt < len(rounds_plan):
                            desc, _ = rounds_plan[nxt]
                            b.post_bot_message(
                                f"【以鼎收兽·第{nxt + 1}/4回合】{desc}\n60 秒内：.闪避 / .稳心 / .封地 （圣兽气势 {rem}，阵脚 3）",
                                date=clock.wall() - timedelta(seconds=4),
                            )
                        else:
                            b.post_bot_message(REAL_EPILOGUE_BROADCAST)
                            b.post_bot_message(REAL_SETTLE_BROADCAST)

                    clock.schedule_in(62.0, _settle_beast)

        bus.on_send = _on_send
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s, b=bus: asyncio.sleep(0, result=b.make_client(int(s[-1]))),
        )

        run = await executor.trigger_run(pb_id, 1, tracker, wait_completion=True)
        assert run is not None
        assert run.status == PlaybookRunStatus.COMPLETED
        assert tracker.active_sessions == 0
        # 确认诱敌确实跨越了 63s 满倒计时（远超旧 20s wait_reply 与旧 60s 窗口）
        assert st["lure_sent_at"] is not None and st["lure_matched_at"] is not None
        lure_wait = st["lure_matched_at"] - st["lure_sent_at"]
        assert 62.5 <= lure_wait <= 64.0
        # 确认 leader_lure 步骤记录成功且未触发超时，队长未参与任何收兽回合
        assert all(aid != 1 for _r, aid, _c in st["beast_voters"])
        assert len(st["beast_voters"]) == 12
        async with raw_factory() as db:
            lure_steps = (
                await db.execute(
                    select(PlaybookRunStep).where(
                        PlaybookRunStep.run_id == run.id,
                        PlaybookRunStep.step_id == "leader_lure",
                    )
                )
            ).scalars().all()
            assert len(lure_steps) == 1
            assert lure_steps[0].status == "success"
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_e2e_full_countdown_passerby_steals_lure_silent_timeout_80s_and_beast_round1_takeover(
    monkeypatch,
):
    """
    验证满倒计时机制下「路人抢诱敌 + Bot 无直回拒绝」的极端时序兼容性（保留模板原始超时/窗口）：
    1. 圣女追杀公告 msg.date 迟读 3s，路人抢先发 .诱敌，队长随后发 .诱敌 且 Bot 不给任何直回拒绝；
    2. 公告后 63s Bot 群播「【诱敌】@PasserbyA ...」，63.5s 推送第 1 回合题面（msg.date = t_pursuit + 63.5s）；
    3. leader_lure 在 direct_or_mention 下绝不误判路人播报，按 wait_reply=80s 静默超时且不推进 cursor_msg_id；
    4. wait_beast_prompt（cursor_mode=continue）在 ~83.5s 无损接住 63.5s 到达的第 1 回合（此时 msg.date 迟读 ~20s），
       beast_window=90s 扣减 ~20s 迟读后仍余 ~70s，party_beast_action（含队长 [1,2,3] 全员补位，每次出招耗 4s）
       稳妥完成第 1 回合及后续回合通关。
    """
    _patch_fast_runtime(monkeypatch)
    clock = _VirtualClock()
    executor = PlaybookExecutor()
    _patch_virtual_clock_runtime(monkeypatch, clock, executor)

    engine, raw_factory = await _make_db()
    tracker = _TrackingSessionFactory(raw_factory)
    try:
        tl_pb = _load_tianlan_playbook_dict()
        assert tl_pb.pop("group_name") == "修仙主群"
        tl_pb["steps"] = _strip_member_delays_preserve_timeouts(tl_pb["steps"])
        tl_pb["roles"]["leader"]["selector"] = {"mode": "explicit", "account_ids": [1]}
        tl_pb["roles"]["members"]["selector"] = {"mode": "explicit", "account_ids": [2, 3]}
        tl_pb["roles"]["members"]["min_count"] = 2
        async with raw_factory() as db:
            db.add_all(_build_5_accounts())
            await db.commit()
            pb = await PlaybookService.create(
                db, owner_user_id=1, group_id=1, sync_scheduler=False, **tl_pb
            )
            await db.commit()
            pb_id = pb.id

        bus = _TianlanFakeBus(tracker=tracker, wall_clock=clock.wall)
        _register_5_accounts_on_bus(bus)
        bus.register_account(91, 9001, "PasserbyA", "路人甲")

        st: dict[str, Any] = {
            "joined": 0,
            "shrine_idx": 0,
            "shrine_votes": 0,
            "beast_idx": 0,
            "beast_votes": 0,
            "beast_voters": [],
            "lure_sent_at": None,
            "round1_posted_wall": None,
            "round1_first_action_at": None,
        }
        rounds_plan = [
            (BEAST_ACTION_BURROW, "遁地"),
            (BEAST_ACTION_POUNCE, "扑击"),
            (BEAST_ACTION_HOWL, "长啸"),
        ]

        def _on_send(b: _TianlanFakeBus, aid: int, mid: int, txt: str):
            if aid == 91:
                return
            if txt == ".天澜草原":
                b.post_bot_message(REAL_OPEN_REPLY, reply_to_msg_id=mid)
            elif txt == ".同行":
                st["joined"] += 1
                b.post_bot_message(
                    f"你加入了队伍（{st['joined'] + 1}/5，本周 0/2）。",
                    reply_to_msg_id=mid,
                )
                if st["joined"] == 2:
                    p_mid = b.post_user_message(91, ".同行")
                    b.post_bot_message("你加入了队伍（4/5，本周 0/2）。", reply_to_msg_id=p_mid)
                    b.post_bot_message(
                        "【天澜草原】@SongYum、@CqdOps、@MemberTwo、@PasserbyA 一行进了草原。"
                    )
                    b.post_bot_message(REAL_SHRINE_PROMPTS[0])
            elif txt == ".潜行":
                b.post_bot_message("你主张潜行。", reply_to_msg_id=mid)
                st["shrine_votes"] += 1
                if st["shrine_votes"] == 3:
                    cur_s = st["shrine_idx"]
                    st["shrine_votes"] = 0
                    st["shrine_idx"] += 1
                    b.post_bot_message(REAL_SHRINE_SETTLES[cur_s])
                    if st["shrine_idx"] < 3:
                        b.post_bot_message(REAL_SHRINE_PROMPTS[st["shrine_idx"]])
                    else:
                        # 圣女追杀公告 msg.date 迟读 3s，路人提前发 .诱敌
                        b.post_bot_message(
                            REAL_PURSUIT_BROADCAST,
                            date=clock.wall() - timedelta(seconds=3),
                        )
                        b.post_user_message(91, ".诱敌")
            elif txt == ".诱敌":
                assert aid == 1
                st["lure_sent_at"] = clock.mono()
                # Bot 无任何直回拒绝；在队长发信后 +60s（公告后 63s）播报路人诱敌，+60.5s 推送第 1 回合题面
                clock.schedule_in(
                    60.0,
                    lambda: b.post_bot_message(
                        "【诱敌】@PasserbyA 化作一道遁光往东北去了，两位大仙师果然追了上去。"
                    ),
                )

                def _post_round1():
                    st["round1_posted_wall"] = clock.wall()
                    desc, _ = rounds_plan[0]
                    b.post_bot_message(
                        f"【以鼎收兽·第1/4回合】{desc}\n60 秒内：.闪避 / .稳心 / .封地 （圣兽气势 3，阵脚 3）",
                        date=clock.wall(),
                    )

                clock.schedule_in(60.5, _post_round1)
            elif txt in (".封地", ".闪避", ".稳心"):
                if st["beast_idx"] == 0 and st["round1_first_action_at"] is None:
                    st["round1_first_action_at"] = clock.mono()
                # 模拟每名成员发招与确认耗 4s，验证第 1 回合迟读 ~20s 后 beast_window=90s 仍有充足余量
                clock.schedule_in(
                    4.0,
                    lambda m=mid, c=txt, a=aid: _finish_beast_reply(b, a, m, c),
                )

        def _finish_beast_reply(b: _TianlanFakeBus, aid: int, mid: int, txt: str):
            reply_map = {".封地": "你准备封地。", ".闪避": "你准备闪避。", ".稳心": "你准备稳心。"}
            b.post_bot_message(reply_map[txt], reply_to_msg_id=mid)
            st["beast_votes"] += 1
            st["beast_voters"].append((st["beast_idx"] + 1, aid, txt))
            if st["beast_votes"] == 3:
                cur_b = st["beast_idx"]
                _, move_name = rounds_plan[cur_b]
                st["beast_votes"] = 0
                st["beast_idx"] += 1
                b.post_bot_message(
                    f"【第{cur_b + 1}回合】圣兽这一下是{move_name}，3/3 人应对得当。"
                )
                if st["beast_idx"] < len(rounds_plan):
                    desc, _ = rounds_plan[st["beast_idx"]]
                    b.post_bot_message(
                        f"【以鼎收兽·第{st['beast_idx'] + 1}/4回合】{desc}\n60 秒内：.闪避 / .稳心 / .封地"
                    )
                else:
                    b.post_bot_message(REAL_EPILOGUE_BROADCAST)
                    b.post_bot_message(REAL_SETTLE_BROADCAST)

        bus.on_send = _on_send
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s, b=bus: asyncio.sleep(0, result=b.make_client(int(s[-1]))),
        )

        run = await executor.trigger_run(pb_id, 1, tracker, wait_completion=True)
        assert run is not None
        assert run.status == PlaybookRunStatus.COMPLETED
        assert tracker.active_sessions == 0
        # 确认 leader_lure 确实静默等满 80s 才超时退出（未误匹配 60s 路人播报，也未超 85s）
        assert st["lure_sent_at"] is not None and st["round1_first_action_at"] is not None
        silent_wait = st["round1_first_action_at"] - st["lure_sent_at"]
        assert 79.5 <= silent_wait <= 82.0
        # 确认含队长(1)在内的全员 [1, 2, 3] 无损完成第 1~3 回合补位收兽
        assert st["beast_voters"] == [
            (1, 1, ".封地"),
            (1, 2, ".封地"),
            (1, 3, ".封地"),
            (2, 1, ".闪避"),
            (2, 2, ".闪避"),
            (2, 3, ".闪避"),
            (3, 1, ".稳心"),
            (3, 2, ".稳心"),
            (3, 3, ".稳心"),
        ]
    finally:
        await engine.dispose()
