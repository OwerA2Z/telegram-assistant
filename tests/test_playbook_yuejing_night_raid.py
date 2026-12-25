import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
import importlib
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Optional

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from telethon.tl.types import MessageEntityMentionName, PeerUser

from app.core.config import get_settings
from app.db.base import Base, register_models
from app.models.account import Account, AccountStatus, AccountType
from app.models.admin_user import AdminUser
from app.models.group import Group
from app.models.playbook import Playbook
from app.models.playbook_quota_cooldown import PlaybookQuotaCooldown
from app.models.playbook_run import PlaybookRun, PlaybookRunStatus
from app.models.playbook_run_step import PlaybookRunStep, PlaybookStepStatus
from app.schemas.command_set import CommandSetBundleV1 as CommandSetBundle
from app.schemas.playbook import PlaybookCreate, PlaybookStepSchema
from app.services.command_set_service import CommandSetService
from app.services.message_engine import InteractiveResult, MessageEngine
from app.services.playbook_quota import compute_cooldown_until
from app.services.playbook_service import PlaybookService
from app.services.target_assigner import assign_targets_optimal, parse_account_attrs
from app.services.template_renderer import TemplateRenderError, render_template
from app.workers.playbook_executor import PlaybookExecutor
from app.workers.rate_limiter import RateLimiter

me_module = importlib.import_module("app.services.message_engine")
pe_module = importlib.import_module("app.workers.playbook_executor")
rl_module = importlib.import_module("app.workers.rate_limiter")

TEMPLATE_PATH = (
    Path(__file__).resolve().parents[1]
    / "docs"
    / "command-sets"
    / "fanren-xiuxian-template.v1.json"
)

OMEN_1_BLOOD_WALL = "大殿里的血雾向教主身前聚拢，结成一面墙。"
OMEN_2_BLOOD_COCOON = "教主周身血光凝成一层厚茧，脚下纹丝不动。"
OMEN_3_CLAW_CROUCH = "教主十指暴长，身形一矮，目光锁住了你们。"
OMEN_4_CLAW_SHADOW = "一阵腥风贴地卷来，教主的影子忽然拉长。"
OMEN_5_DRAIN_POOL = "教主仰头张口，殿角的血池咕嘟作响，血线倒流而上。"
OMEN_6_DRAIN_SILK = "教主双手结印，被掳的散修身上飘起缕缕血丝。"

OPEN_GATHER_RULE_REPLY = (
    "【越京夜行】@leader01（本周 0/2）要夜探越国京城，追查散修失踪一案。"
    ".同往 加入（3–5 人，筑基以上），人齐后发起人 .入城；满 5 人将进入 25 秒确认倒计时，"
    "5 分钟后满 3 人自动入城。每主魂每周 2 次有奖（打满不可再入）；"
    "发起人可 .散越京 或 .请离 @道友，入城前可 .退出越京。"
)

FIVE_ELEMENT_COUNTER_MAP = {
    "金": ["木"],
    "木": ["土"],
    "土": ["水"],
    "水": ["火"],
    "火": ["金"],
}


class _TrackingSessionFactory:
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
        db.add(
            Group(
                id=1,
                owner_user_id=1,
                name="越京测试群",
                chat_id="-100888001",
                is_active=True,
            )
        )
        await db.commit()
    return engine, session_factory


def _load_yuejing_bundle_dict() -> dict[str, Any]:
    raw = json.loads(TEMPLATE_PATH.read_text(encoding="utf-8"))
    yj = [pb for pb in raw["playbooks"] if pb["code"] == "dungeon_yuejing_night"]
    assert len(yj) == 1
    return {
        "schema_version": raw["schema_version"],
        "pack_name": "越京夜行测试包",
        "defaults": {
            "group_name": "越京测试群",
            "bot_identifier": "@xiuxian_bot",
            "normalize_dot_prefix": True,
            "human_verify_keywords": ["自证", "验证码", "举报机器人"],
        },
        "tasks": [],
        "playbooks": yj,
    }


@pytest.fixture(autouse=True)
def _isolate_message_engine_bot_peer_cache():
    if hasattr(me_module.message_engine, "_bot_peer_cache"):
        me_module.message_engine._bot_peer_cache.clear()
    yield
    if hasattr(me_module.message_engine, "_bot_peer_cache"):
        me_module.message_engine._bot_peer_cache.clear()


def _patch_fast_runtime(monkeypatch, *, group_limit: int = 80, global_limit: int = 80, account_limit: int = 40):
    cfg = get_settings()
    monkeypatch.setattr(cfg, "GROUP_RATE_LIMIT", group_limit)
    monkeypatch.setattr(cfg, "GLOBAL_RATE_LIMIT", global_limit)
    monkeypatch.setattr(cfg, "ACCOUNT_RATE_LIMIT", account_limit)
    monkeypatch.setattr(cfg, "RATE_WINDOW_SECONDS", 60)
    monkeypatch.setattr(pe_module.task_executor, "account_send_lock", _ok_send_lock)
    # 隔离单例 MessageEngine 的 Bot 实体缓存，避免跨测试同 @username 不同假 UID 冲突
    if hasattr(me_module.message_engine, "_bot_peer_cache"):
        me_module.message_engine._bot_peer_cache.clear()

    async def _allow_all(_aid, _gid):
        return {"allowed": True, "reason": ""}

    monkeypatch.setattr(pe_module.rate_limiter, "check_all", _allow_all)


class _YuejingFakeBus:
    """高保真 Telegram 群总线模拟器：使用真实 PeerUser 与 MessageEntityMentionName，并可断言零 DB Session 泄漏。"""

    def __init__(
        self,
        *,
        bot_user_id: int = 99001,
        bot_username: str = "xiuxian_bot",
        tracker: Optional[_TrackingSessionFactory] = None,
    ):
        self.bot_user_id = bot_user_id
        self.bot_username = bot_username
        self.tracker = tracker
        self.next_id = 100
        self.messages: list[dict[str, Any]] = []
        self.sent_log: list[tuple[int, int, str]] = []
        self.user_profiles: dict[int, tuple[int, Optional[str], str]] = {}
        self.on_send = None
        self.on_get_messages = None
        self.get_me_hook = None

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
        entities: Optional[list[Any]] = None,
        msg_date: Optional[datetime] = None,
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
                "entities": list(entities or []),
                "date": msg_date or datetime.now(timezone.utc),
            }
        )
        return mid

    def post_outsider_message(
        self,
        text: str,
        *,
        sender_uid: int = 77777,
        sender_username: str = "passerby_dao",
        reply_to_msg_id: Optional[int] = None,
    ) -> int:
        self.next_id += 1
        mid = self.next_id
        self.messages.append(
            {
                "id": mid,
                "sender_id": sender_uid,
                "sender_username": sender_username,
                "sender_is_bot": False,
                "text": text,
                "reply_to_msg_id": reply_to_msg_id,
                "entities": [],
                "date": datetime.now(timezone.utc),
            }
        )
        return mid

    def post_user_message(self, account_id: int, text: str) -> int:
        self.next_id += 1
        mid = self.next_id
        tg_uid, username, _ = self.user_profiles.get(
            account_id, (1000 + account_id, f"acc{account_id}", f"Acc{account_id}")
        )
        self.messages.append(
            {
                "id": mid,
                "sender_id": tg_uid,
                "sender_username": username,
                "sender_is_bot": False,
                "text": text,
                "reply_to_msg_id": None,
                "entities": [],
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
            account_id, (1000 + account_id, f"acc{account_id}", f"Acc{account_id}")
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
                if bus.get_me_hook is not None:
                    return bus.get_me_hook(account_id, tg_uid, username, first_name)
                return SimpleNamespace(
                    id=tg_uid,
                    username=username,
                    first_name=first_name,
                    last_name=None,
                    usernames=[],
                )

            async def get_entity(self, target):
                bus._assert_no_db_session()
                t = str(target or "").lstrip("@").lower()
                if t == bus.bot_username.lower():
                    return SimpleNamespace(
                        id=bus.bot_user_id,
                        username=bus.bot_username,
                        bot=True,
                        usernames=[],
                    )
                return SimpleNamespace(id=-100888001, title="越京测试群")

            async def send_message(self, entity, content):
                bus._assert_no_db_session()
                mid = bus.post_user_message(account_id, content)
                return SimpleNamespace(id=mid)

            def _to_msg_obj(self, m: dict[str, Any]):
                reply_to = (
                    SimpleNamespace(
                        reply_to_msg_id=m["reply_to_msg_id"], reply_to_top_id=None
                    )
                    if m["reply_to_msg_id"] is not None
                    else None
                )
                sender = SimpleNamespace(
                    id=m["sender_id"],
                    username=m["sender_username"],
                    bot=bool(m.get("sender_is_bot", False)),
                    usernames=[],
                )
                return SimpleNamespace(
                    id=m["id"],
                    out=(m["sender_id"] == tg_uid),
                    sender_id=m["sender_id"],
                    from_id=PeerUser(user_id=m["sender_id"]),
                    sender=sender,
                    sender_username=m["sender_username"],
                    raw_text=m["text"],
                    date=m["date"],
                    reply_to=reply_to,
                    entities=m["entities"],
                )

            async def get_messages(
                self,
                entity,
                limit: int = 25,
                min_id: int = 0,
                reverse: bool = False,
                ids: Any = None,
                reply_to: Any = None,
            ):
                bus._assert_no_db_session()
                if ids is not None:
                    id_set = {int(x) for x in ids} if isinstance(ids, (list, tuple, set)) else {int(ids)}
                    return [self._to_msg_obj(m) for m in bus.messages if m["id"] in id_set]
                if bus.on_get_messages is not None:
                    bus.on_get_messages(bus, account_id, min_id)
                rows = [m for m in bus.messages if m["id"] > (min_id or 0)]
                if reverse:
                    rows = sorted(rows, key=lambda r: r["id"])[:limit]
                else:
                    rows = sorted(rows, key=lambda r: r["id"], reverse=True)[:limit]
                return [self._to_msg_obj(m) for m in rows]

        return _FakeClient()


def _shorten_step_delays(steps: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """仅缩短测试轮询与错峰秒数（保持语义与字段结构完全不变）。"""
    out = []
    for st in steps:
        copy = dict(st)
        if copy.get("delay_between_members"):
            copy["delay_between_members"] = [0.0, 0.0]
        if isinstance(copy.get("wait_reply"), dict):
            wr = dict(copy["wait_reply"])
            wr["timeout_seconds"] = min(float(wr.get("timeout_seconds", 15)), 2.0)
            wr["poll_interval_seconds"] = 0.1
            copy["wait_reply"] = wr
        if copy.get("type") == "wait":
            copy["duration_seconds"] = min(float(copy.get("duration_seconds", 60)), 2.0)
            copy["poll_interval_seconds"] = 0.1
        if copy.get("type") == "loop" and isinstance(copy.get("steps"), list):
            copy["steps"] = _shorten_step_delays(copy["steps"])
        out.append(copy)
    return out


# ============================================================================
# AC01: Schema、原始前置校验、跨原语 source_var 兼容与 8 新增专用键互斥
# ============================================================================


@pytest.mark.asyncio
async def test_ac01_schema_and_validation_assign_targets_and_map_var_compat():
    engine, factory = await _make_db()
    try:
        base_roles = {
            "leader": {
                "selector": {"mode": "by_tags", "required_tags": ["大号"], "limit": 1},
                "min_count": 1,
            },
            "members": {
                "selector": {"mode": "by_tags", "required_tags": ["小号"], "limit": 4},
                "min_count": 2,
            },
        }

        # 1. 纯 map_var 旧剧本（source_var 100% 兼容，model_dump 不注入 8 专用键）
        pure_map_payload = PlaybookCreate(
            code="pure_map_legacy",
            name="纯映射旧剧本",
            group_id=1,
            roles=base_roles,
            vars={"def_act": ".破幕"},
            steps=[
                {
                    "id": "s_wait",
                    "type": "wait",
                    "mode": "bot_keyword_or_timeout",
                    "observer_role": "leader",
                    "keywords": ["征兆"],
                    "extract_vars": {"omen": "([\\s\\S]+)"},
                },
                {
                    "id": "s_map",
                    "type": "map_var",
                    "source_var": "ctx.omen",
                    "target_var": "act",
                    "rules": [{"match_type": "contains", "patterns": ["血雾"], "value": ".破幕"}],
                    "default_value": "{{vars.def_act}}",
                    "on_unmatched": "use_default",
                },
                {
                    "id": "s_send",
                    "type": "send_command",
                    "target_role": "leader",
                    "execution_mode": "single",
                    "command": "{{ctx.act}}",
                },
            ],
        )
        dumped_map = pure_map_payload.model_dump()
        for step_d in dumped_map["steps"]:
            assert "output_var" not in step_d
            assert "counter_map" not in step_d

        async with factory() as db:
            pb_map = await PlaybookService.create(
                db, owner_user_id=1, sync_scheduler=False, **dumped_map
            )
            await db.commit()
            saved_map_steps = json.loads(pb_map.steps_json)
            assert saved_map_steps[1]["source_var"] == "ctx.omen"
            assert "output_var" not in saved_map_steps[1]

        # 2. 混合 map_var + assign_targets 剧本（通过 create / update / import 无损落库）
        bundle_dict = _load_yuejing_bundle_dict()
        bundle = CommandSetBundle.model_validate(bundle_dict)
        async with factory() as db:
            dry_res = await CommandSetService.import_bundle(
                db, owner_user_id=1, bundle=bundle, dry_run=True
            )
            assert dry_res.playbooks_created == 1
            apply_res = await CommandSetService.import_bundle(
                db, owner_user_id=1, bundle=bundle, dry_run=False
            )
            assert apply_res.playbooks_created == 1
            await db.commit()

            pb_yj = await PlaybookService.get_by_code(db, 1, "dungeon_yuejing_night")
            assert pb_yj is not None
            yj_steps = json.loads(pb_yj.steps_json)
            assign_step = next(s for s in yj_steps if s["id"] == "assign_palaces")
            assert assign_step["type"] == "assign_targets"
            assert assign_step["source_var"] == "palace_announcement"
            assert assign_step["output_var"] == "palace_target"
            assert assign_step["overflow_policy"] == "weakest_first"
            assert assign_step["counter_map"] == FIVE_ELEMENT_COUNTER_MAP

            # update 路径无损保留
            updated = await PlaybookService.update(
                db,
                pb_yj.id,
                1,
                sync_scheduler=False,
                steps=yj_steps,
                on_failure_steps=json.loads(pb_yj.on_failure_steps_json),
            )
            assert updated is not None
            await db.commit()
            assert json.loads(updated.steps_json) == yj_steps

        # 3. 全部非法反例（在清洗前精准拒绝并报步骤路径）
        valid_assign_step = {
            "id": "assign_1",
            "type": "assign_targets",
            "target_role": "leader",
            "source_var": "palace_announcement",
            "target_extract_regex": r"(?P<target>\w+)\((?P<attr>[金木水火土])\)",
            "expected_targets_min": 4,
            "account_attr_key": "elements",
            "allow_multi_attr": True,
            "unconfigured_policy": "fallback_neutral",
            "counter_map": FIVE_ELEMENT_COUNTER_MAP,
            "overflow_policy": "weakest_first",
            "output_var": "palace_target",
        }

        # 3a. 缺 (?P<target>) 或 (?P<attr>)
        bad_no_group = dict(valid_assign_step, target_extract_regex=r"(\w+)\(([金木水火土])\)")
        with pytest.raises(ValueError, match="target"):
            PlaybookStepSchema.model_validate(bad_no_group)
        with pytest.raises(ValueError, match="assign_1"):
            PlaybookService.validate_playbook_config(
                code="bad", trigger_type="manual", trigger_config="{}",
                roles=base_roles, steps=[bad_no_group], on_failure_steps=[],
            )

        # 3b. ReDoS 嵌套量词正则
        bad_redos = dict(
            valid_assign_step,
            target_extract_regex=r"(?P<target>(a+)+)(?P<attr>[金木水火土])",
        )
        with pytest.raises(ValueError, match="ReDoS|回溯"):
            PlaybookStepSchema.model_validate(bad_redos)
        with pytest.raises(ValueError, match="assign_1"):
            PlaybookService.validate_playbook_config(
                code="bad", trigger_type="manual", trigger_config="{}",
                roles=base_roles, steps=[bad_redos], on_failure_steps=[],
            )

        # 3c. 引用未声明 target_group
        bad_group = dict(valid_assign_step)
        bad_group.pop("target_role")
        bad_group["target_group"] = "undeclared_group"
        with pytest.raises(ValueError, match="undeclared_group"):
            PlaybookService.validate_playbook_config(
                code="bad", trigger_type="manual", trigger_config="{}",
                roles=base_roles, steps=[bad_group], on_failure_steps=[],
            )

        # 3d. send_command 引用未声明 {{assign.xxx}}（包括前置引用）
        with pytest.raises(ValueError, match="assign.palace_target"):
            PlaybookService.validate_playbook_config(
                code="bad",
                trigger_type="manual",
                trigger_config="{}",
                roles=base_roles,
                steps=[
                    {
                        "id": "send_before_assign",
                        "type": "send_command",
                        "target_role": "leader",
                        "command": ".迎战 {{assign.palace_target}}",
                    },
                    valid_assign_step,
                ],
                on_failure_steps=[],
            )

        # 3e. on_failure_steps 禁止包含 assign_targets
        with pytest.raises(ValueError, match="cleanup/assign_1.*on_failure_steps|assign_targets"):
            PlaybookService.validate_playbook_config(
                code="bad",
                trigger_type="manual",
                trigger_config="{}",
                roles=base_roles,
                steps=[],
                on_failure_steps=[valid_assign_step],
            )

        # 3f. 非 assign_targets 步骤显式误填任一 8 新增专用键（含值非 None 及原始 dict 传 None）
        exclusive_samples = {
            "target_extract_regex": r"(?P<target>\w+)(?P<attr>\w+)",
            "expected_targets_min": 2,
            "account_attr_key": "elements",
            "allow_multi_attr": True,
            "unconfigured_policy": "fallback_neutral",
            "counter_map": {"金": ["木"]},
            "overflow_policy": "weakest_first",
            "output_var": "slot1",
        }
        non_assign_bases = [
            {"id": "sc1", "type": "send_command", "target_role": "leader", "command": ".hi"},
            {"id": "w1", "type": "wait", "mode": "fixed", "duration_seconds": 1},
            {
                "id": "mv1",
                "type": "map_var",
                "source_var": "ctx.x",
                "target_var": "y",
                "rules": [{"match_type": "contains", "patterns": ["a"], "value": "b"}],
                "default_value": "c",
            },
            {
                "id": "lp1",
                "type": "loop",
                "max_iterations": 2,
                "steps": [{"id": "sub1", "type": "wait", "mode": "fixed", "duration_seconds": 1}],
            },
        ]
        for base_step in non_assign_bases:
            for ex_key, ex_val in exclusive_samples.items():
                for bad_val in (ex_val, None):
                    bad_step = dict(base_step)
                    bad_step[ex_key] = bad_val
                    with pytest.raises(ValueError, match=ex_key):
                        PlaybookStepSchema.model_validate(bad_step)
                    with pytest.raises(ValueError, match=ex_key):
                        PlaybookService.validate_playbook_config(
                            code="bad",
                            trigger_type="manual",
                            trigger_config="{}",
                            roles=base_roles,
                            steps=[bad_step],
                            on_failure_steps=[],
                        )

        # 3g. template_renderer 支持 {{assign.slot}} 与 {{assign.slot.attr}} 及缺失报错
        rendered = render_template(
            ".迎战 {{assign.palace_target}}({{assign.palace_target.attr}})",
            assignments={"palace_target": {"target": "青纹", "attr": "木"}},
        )
        assert rendered == ".迎战 青纹(木)"
        with pytest.raises(TemplateRenderError, match="assign.missing_slot"):
            render_template(".迎战 {{assign.missing_slot}}", assignments={})
    finally:
        await engine.dispose()


# ============================================================================
# AC02: 最优二分图分兵算法全矩阵与 CR-03 D2 判别样例
# ============================================================================


def test_ac02_target_assigner_matrix_and_d2_overflow_determinism():
    targets_4 = [("青纹", "木"), ("铁罗", "水"), ("冰妖", "土"), ("叶蛇", "火")]

    # 1. 4 人 4 殿全克制
    r1 = assign_targets_optimal(
        account_ids=[1, 2, 3, 4],
        account_attrs={1: ["金"], 2: ["土"], 3: ["木"], 4: ["水"]},
        targets=targets_4,
        counter_map=FIVE_ELEMENT_COUNTER_MAP,
    )
    assert r1["countered_targets"] == 4
    assert r1["assignments"][1]["target"] == "青纹" and r1["assignments"][1]["is_counter"] is True
    assert r1["assignments"][2]["target"] == "铁罗" and r1["assignments"][2]["is_counter"] is True
    assert r1["assignments"][3]["target"] == "冰妖" and r1["assignments"][3]["is_counter"] is True
    assert r1["assignments"][4]["target"] == "叶蛇" and r1["assignments"][4]["is_counter"] is True

    # 2. 4 人缺木（无人克制冰妖(土)）-> 3 克制且 4 殿全覆盖不漏殿
    r2 = assign_targets_optimal(
        account_ids=[1, 2, 3, 4],
        account_attrs={1: ["金"], 2: ["土"], 3: ["火"], 4: ["水"]},
        targets=targets_4,
        counter_map=FIVE_ELEMENT_COUNTER_MAP,
    )
    assert r2["countered_targets"] == 3
    assert len({v["target"] for v in r2["assignments"].values()}) == 4
    assert r2["assignments"][3]["target"] == "冰妖" and r2["assignments"][3]["is_counter"] is False

    # 3. 3 人打 4 殿 -> 覆盖 3 个不同目标，克制数达可行上限 3
    r3 = assign_targets_optimal(
        account_ids=[1, 2, 3],
        account_attrs={1: ["金"], 2: ["土"], 3: ["水"]},
        targets=targets_4,
        counter_map=FIVE_ELEMENT_COUNTER_MAP,
    )
    assert r3["countered_targets"] == 3
    assert len({v["target"] for v in r3["assignments"].values()}) == 3

    # 4. 5 人打 4 殿含 1 殿无克制（冰妖(土)无人克制）-> 第 5 人增援薄弱殿冰妖
    r4 = assign_targets_optimal(
        account_ids=[1, 2, 3, 4, 5],
        account_attrs={1: ["金"], 2: ["土"], 3: ["火"], 4: ["水"], 5: ["金"]},
        targets=targets_4,
        counter_map=FIVE_ELEMENT_COUNTER_MAP,
        overflow_policy="weakest_first",
    )
    counts_4 = {}
    for info in r4["assignments"].values():
        counts_4[info["target"]] = counts_4.get(info["target"], 0) + 1
    assert counts_4 == {"青纹": 1, "铁罗": 1, "冰妖": 2, "叶蛇": 1}

    # 5. CR-03 D2 判别样例：四殿 木/水/土/火，五人 金/土/木/水/土 -> 全克制时第 5 人(土)必须补首位殿 青纹，分布 2/1/1/1
    r5 = assign_targets_optimal(
        account_ids=[1, 2, 3, 4, 5],
        account_attrs={1: ["金"], 2: ["土"], 3: ["木"], 4: ["水"], 5: ["土"]},
        targets=targets_4,
        counter_map=FIVE_ELEMENT_COUNTER_MAP,
        overflow_policy="weakest_first",
    )
    assert r5["countered_targets"] == 4
    assert r5["assignments"][5]["target"] == "青纹"
    counts_5 = {}
    for info in r5["assignments"].values():
        counts_5[info["target"]] = counts_5.get(info["target"], 0) + 1
    assert counts_5 == {"青纹": 2, "铁罗": 1, "冰妖": 1, "叶蛇": 1}

    # 6. 多灵根增广全局最优（贪心仅 1 克制，最小费用流重排达 2/2 克制）
    r6 = assign_targets_optimal(
        account_ids=[1, 2],
        account_attrs={
            1: parse_account_attrs("金,土", allow_multi_attr=True),
            2: parse_account_attrs("金", allow_multi_attr=True),
        },
        targets=[("青纹", "木"), ("铁罗", "水")],
        counter_map=FIVE_ELEMENT_COUNTER_MAP,
    )
    assert r6["countered_targets"] == 2
    assert r6["assignments"][1]["target"] == "铁罗"
    assert r6["assignments"][1]["matched_attr"] == "土"
    assert r6["assignments"][2]["target"] == "青纹"
    assert r6["assignments"][2]["matched_attr"] == "金"

    # allow_multi_attr=False 仅取首属性
    assert parse_account_attrs("金,土", allow_multi_attr=False) == ["金"]

    # 7. 未配置五行账号：fallback_neutral 兜底 vs fail 报错
    r7 = assign_targets_optimal(
        account_ids=[1, 2],
        account_attrs={1: ["金"], 2: []},
        targets=[("青纹", "木"), ("铁罗", "水")],
        counter_map=FIVE_ELEMENT_COUNTER_MAP,
        unconfigured_policy="fallback_neutral",
    )
    assert r7["assignments"][2]["target"] == "铁罗" and r7["assignments"][2]["is_counter"] is False
    with pytest.raises(ValueError, match="unconfigured_policy='fail'"):
        assign_targets_optimal(
            account_ids=[1, 2],
            account_attrs={1: ["金"], 2: []},
            targets=[("青纹", "木"), ("铁罗", "水")],
            counter_map=FIVE_ELEMENT_COUNTER_MAP,
            unconfigured_policy="fail",
        )

    # 8. 确定性重复运行 20 次完全一致
    baseline = r5["assignments"]
    for _ in range(20):
        again = assign_targets_optimal(
            account_ids=[1, 2, 3, 4, 5],
            account_attrs={1: ["金"], 2: ["土"], 3: ["木"], 4: ["水"], 5: ["土"]},
            targets=targets_4,
            counter_map=FIVE_ELEMENT_COUNTER_MAP,
            overflow_policy="weakest_first",
        )
        assert again["assignments"] == baseline


# ============================================================================
# AC03: 真实 PlaybookExecutor 运行 assign_targets + 逐账号 .迎战 {{assign.*}}
# ============================================================================


@pytest.mark.asyncio
async def test_ac03_assign_and_send_real_executor(monkeypatch):
    engine, raw_factory = await _make_db()
    tracker = _TrackingSessionFactory(raw_factory)
    _patch_fast_runtime(monkeypatch)
    try:
        # 5 账号（CR-03 D2 判别配置：金/土/木/水/土）
        elements_by_id = {1: "金", 2: "土", 3: "木", 4: "水", 5: "土"}
        async with raw_factory() as db:
            for aid in range(1, 6):
                db.add(
                    Account(
                        id=aid,
                        owner_user_id=1,
                        name=f"道友{aid}",
                        session_data=f"ac03_s{aid}",
                        is_active=True,
                        status=AccountStatus.ACTIVE,
                        tags_json='["大号"]' if aid == 1 else '["副本小号"]',
                        custom_vars_json=json.dumps({"elements": elements_by_id[aid]}, ensure_ascii=False),
                    )
                )
            await db.commit()

        roles = {
            "leader": {"selector": {"mode": "by_tags", "required_tags": ["大号"], "limit": 1}, "min_count": 1},
            "members": {"selector": {"mode": "by_tags", "required_tags": ["副本小号"], "limit": 4}, "min_count": 2},
        }
        steps = [
            {
                "id": "gather",
                "type": "send_command",
                "target_scope": "all_roles",
                "execution_mode": "sequential",
                "require_all_targets": True,
                "command": ".集合",
                "save_success_accounts_to": "party_all",
                "wait_reply": {
                    "timeout_seconds": 2.0,
                    "poll_interval_seconds": 0.1,
                    "reply_match_mode": "direct_or_mention",
                    "extract_vars": {"palace_announcement": "(王宫四殿[\\s\\S]+)"},
                    "success_keywords": ["已集合", "王宫四殿"],
                },
            },
            {
                "id": "assign_palaces",
                "type": "assign_targets",
                "target_group": "party_all",
                "source_var": "palace_announcement",
                "target_extract_regex": r"(?P<target>[\u4e00-\u9fa5]{2,8})\s*[（(](?P<attr>[金木水火土])[）)]",
                "expected_targets_min": 4,
                "account_attr_key": "elements",
                "allow_multi_attr": True,
                "unconfigured_policy": "fallback_neutral",
                "counter_map": FIVE_ELEMENT_COUNTER_MAP,
                "overflow_policy": "weakest_first",
                "output_var": "palace_target",
            },
            {
                "id": "send_palace_challenge",
                "type": "send_command",
                "target_group": "party_all",
                "execution_mode": "sequential",
                "require_all_targets": True,
                "command": ".迎战 {{assign.palace_target}}",
                "wait_reply": {
                    "timeout_seconds": 2.0,
                    "poll_interval_seconds": 0.1,
                    "reply_match_mode": "direct_or_mention",
                    "success_keywords": ["迎战成功"],
                },
            },
        ]

        async with raw_factory() as db:
            pb = await PlaybookService.create(
                db,
                owner_user_id=1,
                sync_scheduler=False,
                code="ac03_test",
                name="AC03动态分兵测试",
                group_id=1,
                bot_identifier="@xiuxian_bot",
                roles=roles,
                steps=steps,
            )
            await db.commit()
            pb_id = pb.id

        bus = _YuejingFakeBus(tracker=tracker)
        for aid in range(1, 6):
            bus.register_account(aid, 2000 + aid, f"u{aid}", f"道友{aid}")

        def _on_send(b: _YuejingFakeBus, aid: int, mid: int, text: str):
            if text == ".集合":
                if aid == 5:
                    b.post_bot_message(
                        "已集合！王宫四殿各有一名血侍：青纹（木） 铁罗（水） 冰妖（土） 叶蛇（火）",
                        reply_to_msg_id=mid,
                    )
                else:
                    b.post_bot_message("已集合", reply_to_msg_id=mid)
            elif text.startswith(".迎战 "):
                b.post_bot_message(f"迎战成功：{text}", reply_to_msg_id=mid)

        bus.on_send = _on_send
        sess_map = {f"ac03_s{i}": i for i in range(1, 6)}
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s: asyncio.sleep(0, result=bus.make_client(sess_map[s])),
        )

        run_5 = await PlaybookExecutor().trigger_run(pb_id, 1, tracker, wait_completion=True)
        assert run_5 is not None and run_5.status == PlaybookRunStatus.COMPLETED

        async with raw_factory() as db:
            run_steps = list(
                (
                    await db.execute(
                        select(PlaybookRunStep)
                        .where(PlaybookRunStep.run_id == run_5.id)
                        .order_by(PlaybookRunStep.id.asc())
                    )
                )
                .scalars()
                .all()
            )
        assign_rows = [s for s in run_steps if s.step_id == "assign_palaces"]
        assert len(assign_rows) == 1
        ext_json = json.loads(assign_rows[0].extracted_vars_json)
        assert ext_json["countered_targets"] == 4
        assert ext_json["palace_target"]["5"]["target"] == "青纹"

        challenge_rows = [s for s in run_steps if s.step_id == "send_palace_challenge"]
        assert len(challenge_rows) == 5
        assert len({s.account_id for s in challenge_rows}) == 5
        cmd_by_acc = {s.account_id: s.rendered_command for s in challenge_rows}
        assert cmd_by_acc == {
            1: ".迎战 青纹",
            2: ".迎战 铁罗",
            3: ".迎战 冰妖",
            4: ".迎战 叶蛇",
            5: ".迎战 青纹",
        }

        # 3 人局验证（停用 4、5 号 -> 覆盖 3 个不同目标，克制数达 3）
        async with raw_factory() as db:
            for aid in (4, 5):
                acc = await db.get(Account, aid)
                acc.is_active = False
            await db.commit()

        bus_3 = _YuejingFakeBus(tracker=tracker)
        for aid in range(1, 4):
            bus_3.register_account(aid, 2000 + aid, f"u{aid}", f"道友{aid}")

        def _on_send_3(b: _YuejingFakeBus, aid: int, mid: int, text: str):
            if text == ".集合":
                if aid == 3:
                    b.post_bot_message(
                        "已集合！王宫四殿各有一名血侍：青纹（木） 铁罗（水） 冰妖（土） 叶蛇（火）",
                        reply_to_msg_id=mid,
                    )
                else:
                    b.post_bot_message("已集合", reply_to_msg_id=mid)
            elif text.startswith(".迎战 "):
                b.post_bot_message(f"迎战成功：{text}", reply_to_msg_id=mid)

        bus_3.on_send = _on_send_3
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s: asyncio.sleep(0, result=bus_3.make_client(sess_map[s])),
        )
        run_3 = await PlaybookExecutor().trigger_run(pb_id, 1, tracker, wait_completion=True)
        assert run_3 is not None and run_3.status == PlaybookRunStatus.COMPLETED
        async with raw_factory() as db:
            rows_3 = list(
                (
                    await db.execute(
                        select(PlaybookRunStep)
                        .where(
                            PlaybookRunStep.run_id == run_3.id,
                            PlaybookRunStep.step_id == "send_palace_challenge",
                        )
                    )
                )
                .scalars()
                .all()
            )
        assert len(rows_3) == 3
        assert len({r.rendered_command for r in rows_3}) == 3
        assert {r.rendered_command for r in rows_3} == {".迎战 青纹", ".迎战 铁罗", ".迎战 冰妖"}
    finally:
        await engine.dispose()


# ============================================================================
# AC04: 实际导入 dungeon_yuejing_night 模板完整 E2E（5人+3人+6征兆+成员失败+零真凰符）
# ============================================================================


@pytest.mark.asyncio
async def test_ac04_full_raid_e2e_imported_template_6_omens_and_zero_forbidden(monkeypatch):
    engine, raw_factory = await _make_db()
    tracker = _TrackingSessionFactory(raw_factory)
    _patch_fast_runtime(monkeypatch)
    try:
        # 静态断言：模板中绝对零出现 .真凰符
        bundle_dict = _load_yuejing_bundle_dict()
        assert "真凰符" not in json.dumps(bundle_dict, ensure_ascii=False)

        elements_by_id = {1: "金", 2: "土", 3: "木", 4: "水", 5: "土"}
        async with raw_factory() as db:
            for aid in range(1, 6):
                db.add(
                    Account(
                        id=aid,
                        owner_user_id=1,
                        name=f"夜行者{aid}",
                        session_data=f"yj_s{aid}",
                        is_active=True,
                        status=AccountStatus.ACTIVE,
                        tags_json='["大号"]' if aid == 1 else '["副本小号"]',
                        custom_vars_json=json.dumps({"elements": elements_by_id[aid]}, ensure_ascii=False),
                    )
                )
            await db.commit()

            bundle = CommandSetBundle.model_validate(bundle_dict)
            await CommandSetService.import_bundle(db, owner_user_id=1, bundle=bundle, dry_run=False)
            await db.commit()
            pb = await PlaybookService.get_by_code(db, 1, "dungeon_yuejing_night")
            assert pb is not None
            # 仅压缩等待秒数用于加速测试，逻辑与结构 100% 源自导入模板
            pb.steps_json = json.dumps(
                _shorten_step_delays(json.loads(pb.steps_json)), ensure_ascii=False
            )
            await db.commit()
            pb_id = pb.id

        # ---- 场景 A：5 人满编（25s 倒计时跳过 .入城 + 3轮查访含小王爷府 + 末人合并闯宫公告 + 教主 5 回合覆征兆 1..5）----
        bus_a = _YuejingFakeBus(tracker=tracker)
        for aid in range(1, 6):
            bus_a.register_account(aid, 3000 + aid, f"leader01" if aid == 1 else f"member0{aid}", f"夜行者{aid}")

        state_a = {"joins": 0, "visit_round": 1, "visit_votes": 0, "palace_hits": 0, "boss_round": 1, "boss_hits": 0}
        omens_a = [
            OMEN_1_BLOOD_WALL,
            OMEN_2_BLOOD_COCOON,
            OMEN_3_CLAW_CROUCH,
            OMEN_4_CLAW_SHADOW,
            OMEN_5_DRAIN_POOL,
        ]

        def _on_send_a(b: _YuejingFakeBus, aid: int, mid: int, text: str):
            # 群内穿插路人杂音消息
            b.post_outsider_message(".道务 简")
            if text == ".夜探越京":
                b.post_bot_message(OPEN_GATHER_RULE_REPLY, reply_to_msg_id=mid)
            elif text == ".同往":
                state_a["joins"] += 1
                if state_a["joins"] < 4:
                    b.post_bot_message(f"@member0{aid} 加入越京夜行（{state_a['joins'] + 1}/5）", reply_to_msg_id=mid)
                else:
                    b.post_bot_message(
                        "@member05 加入越京夜行（5/5），满 5 人进入 25 秒确认倒计时！",
                        reply_to_msg_id=mid,
                    )
                    b.post_bot_message("【越京夜行·查访】第1轮查访开始，请全员投票 .查访 地点！")
            elif text.startswith(".查访 "):
                state_a["visit_votes"] += 1
                if state_a["visit_votes"] < 5:
                    b.post_bot_message(f"已选择 {text}（{state_a['visit_votes']}/5）", reply_to_msg_id=mid)
                else:
                    r = state_a["visit_round"]
                    state_a["visit_votes"] = 0
                    state_a["visit_round"] += 1
                    if r == 1:
                        b.post_bot_message(
                            "已选择 .查访 集市（5/5）\n查访结果：集市探查完毕，惊动 +10，进入第2轮查访！",
                            reply_to_msg_id=mid,
                        )
                    elif r == 2:
                        b.post_bot_message(
                            "已选择 .查访 小王爷府（5/5）\n查访结果：小王爷府探查完毕，摸清黑煞底细，进入第3轮查访！",
                            reply_to_msg_id=mid,
                        )
                    else:
                        # 末人回复与闯宫公告合二为一（RISK-04）
                        b.post_bot_message(
                            "已选择 .查访 秦府（5/5），惊动 -15\n"
                            "【越京夜行·闯宫】王宫四殿各有一名血侍：青纹（木） 铁罗（水） 冰妖（土） 叶蛇（火）",
                            reply_to_msg_id=mid,
                        )
            elif text.startswith(".迎战 "):
                state_a["palace_hits"] += 1
                if state_a["palace_hits"] < 5:
                    b.post_bot_message(f"迎战命中 {text}（{state_a['palace_hits']}/5）", reply_to_msg_id=mid)
                else:
                    b.post_bot_message(
                        f"迎战命中 {text}（5/5），四殿全破！\n"
                        f"【越京夜行·黑煞教主】第1回合：{omens_a[0]}",
                        reply_to_msg_id=mid,
                    )
            elif text in (".破幕", ".闪身", ".强攻"):
                state_a["boss_hits"] += 1
                if state_a["boss_hits"] < 5:
                    b.post_bot_message(f"已出招 {text}（{state_a['boss_hits']}/5）", reply_to_msg_id=mid)
                else:
                    br = state_a["boss_round"]
                    state_a["boss_hits"] = 0
                    state_a["boss_round"] += 1
                    if br < 5:
                        b.post_bot_message(
                            f"已出招 {text}（5/5）\n"
                            f"【越京夜行·黑煞教主】第{br + 1}回合：{omens_a[br]}",
                            reply_to_msg_id=mid,
                        )
                    else:
                        b.post_bot_message(
                            f"已出招 {text}（5/5）\n"
                            "【越京夜行·战果】大获全胜！黑煞教主伏法！（本周 1/2）",
                            reply_to_msg_id=mid,
                        )

        bus_a.on_send = _on_send_a
        sess_map = {f"yj_s{i}": i for i in range(1, 6)}
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s: asyncio.sleep(0, result=bus_a.make_client(sess_map[s])),
        )

        run_a = await PlaybookExecutor().trigger_run(
            pb_id, 1, tracker, ignore_quota_check=True, wait_completion=True
        )
        assert run_a is not None and run_a.status == PlaybookRunStatus.COMPLETED
        sent_cmds_a = [(aid, txt) for aid, _mid, txt in bus_a.sent_log]
        # 5人满编倒计时跳过 .入城：1(.夜探越京) + 4(.同往) + 15(3轮查访) + 5(四殿迎战) + 25(5回合教主) = 50 条
        assert len(sent_cmds_a) == 50
        assert all(".入城" not in txt for _, txt in sent_cmds_a)
        assert all("真凰符" not in txt for _, txt in sent_cmds_a)
        # 核对三轮查访默认路线 集市 -> 小王爷府 -> 秦府，逐轮核对全部 5 个账号 ID 与顺序
        visit_cmds_a = [(aid, txt) for aid, txt in sent_cmds_a if txt.startswith(".查访 ")]
        assert visit_cmds_a == (
            [(aid, ".查访 集市") for aid in range(1, 6)]
            + [(aid, ".查访 小王爷府") for aid in range(1, 6)]
            + [(aid, ".查访 秦府") for aid in range(1, 6)]
        )
        # 核对四殿迎战 5 个不同账号 2/1/1/1
        palace_cmds_a = [(aid, txt) for aid, txt in sent_cmds_a if txt.startswith(".迎战 ")]
        assert palace_cmds_a == [
            (1, ".迎战 青纹"),
            (2, ".迎战 铁罗"),
            (3, ".迎战 冰妖"),
            (4, ".迎战 叶蛇"),
            (5, ".迎战 青纹"),
        ]
        # 核对教主 5 回合逐轮全员 5 账号 ID 与对应出招（征兆 1..5）
        boss_cmds_a = [(aid, txt) for aid, txt in sent_cmds_a if txt in (".破幕", ".闪身", ".强攻")]
        assert boss_cmds_a == [
            (aid, cmd)
            for cmd in (".破幕", ".破幕", ".闪身", ".闪身", ".强攻")
            for aid in range(1, 6)
        ]

        # ---- 场景 B：3 人手动 .入城 + 第二组完整 5 回合（覆征兆 #6/#2/#4/#5/#3，A+B 共覆盖全部 6 条征兆完整 5 回合）----
        async with raw_factory() as db:
            for aid in (4, 5):
                acc = await db.get(Account, aid)
                acc.is_active = False
            await db.commit()

        bus_b = _YuejingFakeBus(tracker=tracker)
        for aid in range(1, 4):
            bus_b.register_account(aid, 3000 + aid, f"leader01" if aid == 1 else f"member0{aid}", f"夜行者{aid}")

        state_b = {"visit_round": 1, "visit_votes": 0, "palace_hits": 0, "boss_round": 1, "boss_hits": 0}
        omens_b = [
            OMEN_6_DRAIN_SILK,
            OMEN_2_BLOOD_COCOON,
            OMEN_4_CLAW_SHADOW,
            OMEN_5_DRAIN_POOL,
            OMEN_3_CLAW_CROUCH,
        ]

        def _on_send_b(b: _YuejingFakeBus, aid: int, mid: int, text: str):
            if text == ".夜探越京":
                b.post_bot_message(OPEN_GATHER_RULE_REPLY, reply_to_msg_id=mid)
            elif text == ".同往":
                b.post_bot_message("加入越京夜行成功", reply_to_msg_id=mid)
            elif text == ".入城":
                b.post_bot_message("【越京夜行·查访】入城成功，第1轮查访开始！", reply_to_msg_id=mid)
            elif text.startswith(".查访 "):
                state_b["visit_votes"] += 1
                if state_b["visit_votes"] < 3:
                    b.post_bot_message(f"已投票 {text}", reply_to_msg_id=mid)
                else:
                    r = state_b["visit_round"]
                    state_b["visit_votes"] = 0
                    state_b["visit_round"] += 1
                    if r < 3:
                        b.post_bot_message(f"查访结果：第{r}轮完成，进入第{r + 1}轮！", reply_to_msg_id=mid)
                    else:
                        b.post_bot_message("查访结果：第3轮完成", reply_to_msg_id=mid)
                        # 分离公告测试 wait_palace_announce 兜底捕获
                        b.post_bot_message(
                            "【越京夜行·闯宫】王宫四殿各有一名血侍：青纹（木） 铁罗（水） 冰妖（土） 叶蛇（火）"
                        )
            elif text.startswith(".迎战 "):
                state_b["palace_hits"] += 1
                b.post_bot_message(f"迎战命中 {text}", reply_to_msg_id=mid)
                if state_b["palace_hits"] == 3:
                    b.post_bot_message(f"【越京夜行·黑煞教主】第1回合：{omens_b[0]}")
            elif text in (".破幕", ".闪身", ".强攻"):
                state_b["boss_hits"] += 1
                b.post_bot_message(f"已出招 {text}", reply_to_msg_id=mid)
                if state_b["boss_hits"] == 3:
                    br = state_b["boss_round"]
                    state_b["boss_hits"] = 0
                    state_b["boss_round"] += 1
                    if br < 5:
                        b.post_bot_message(f"【越京夜行·黑煞教主】第{br + 1}回合：{omens_b[br]}")
                    else:
                        b.post_bot_message("【越京夜行·战果】教主伏法！大获全胜！（本周 2/2）")

        bus_b.on_send = _on_send_b
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s: asyncio.sleep(0, result=bus_b.make_client(sess_map[s])),
        )
        run_b = await PlaybookExecutor().trigger_run(
            pb_id, 1, tracker, ignore_quota_check=True, wait_completion=True
        )
        assert run_b is not None and run_b.status == PlaybookRunStatus.COMPLETED
        sent_cmds_b = [(aid, txt) for aid, _mid, txt in bus_b.sent_log]
        assert (1, ".入城") in sent_cmds_b
        assert all("真凰符" not in txt for _, txt in sent_cmds_b)
        visit_cmds_b = [(aid, txt) for aid, txt in sent_cmds_b if txt.startswith(".查访 ")]
        assert visit_cmds_b == (
            [(aid, ".查访 集市") for aid in (1, 2, 3)]
            + [(aid, ".查访 小王爷府") for aid in (1, 2, 3)]
            + [(aid, ".查访 秦府") for aid in (1, 2, 3)]
        )
        palace_cmds_b = [(aid, txt) for aid, txt in sent_cmds_b if txt.startswith(".迎战 ")]
        assert palace_cmds_b == [
            (1, ".迎战 青纹"),
            (2, ".迎战 铁罗"),
            (3, ".迎战 冰妖"),
        ]
        boss_cmds_b = [(aid, txt) for aid, txt in sent_cmds_b if txt in (".破幕", ".闪身", ".强攻")]
        # 完整 5 回合逐轮逐账号校验（含征兆 #6 -> .强攻）
        assert boss_cmds_b == [
            (aid, cmd)
            for cmd in (".强攻", ".破幕", ".闪身", ".强攻", ".闪身")
            for aid in (1, 2, 3)
        ]

        # ---- 场景 B2：3 人第 3 回合提前战果结算（校验 break_when 跳过第 4/5 回合且逐轮逐账号准确）----
        bus_b2 = _YuejingFakeBus(tracker=tracker)
        for aid in range(1, 4):
            bus_b2.register_account(aid, 3000 + aid, f"leader01" if aid == 1 else f"member0{aid}", f"夜行者{aid}")

        state_b2 = {"visit_round": 1, "visit_votes": 0, "palace_hits": 0, "boss_round": 1, "boss_hits": 0}
        omens_b2 = [OMEN_6_DRAIN_SILK, OMEN_1_BLOOD_WALL, OMEN_3_CLAW_CROUCH]

        def _on_send_b2(b: _YuejingFakeBus, aid: int, mid: int, text: str):
            if text == ".夜探越京":
                b.post_bot_message(OPEN_GATHER_RULE_REPLY, reply_to_msg_id=mid)
            elif text == ".同往":
                b.post_bot_message("加入越京夜行成功", reply_to_msg_id=mid)
            elif text == ".入城":
                b.post_bot_message("【越京夜行·查访】入城成功，第1轮查访开始！", reply_to_msg_id=mid)
            elif text.startswith(".查访 "):
                state_b2["visit_votes"] += 1
                if state_b2["visit_votes"] < 3:
                    b.post_bot_message(f"已投票 {text}", reply_to_msg_id=mid)
                else:
                    r = state_b2["visit_round"]
                    state_b2["visit_votes"] = 0
                    state_b2["visit_round"] += 1
                    if r < 3:
                        b.post_bot_message(f"查访结果：第{r}轮完成，进入第{r + 1}轮！", reply_to_msg_id=mid)
                    else:
                        b.post_bot_message(
                            "【越京夜行·闯宫】王宫四殿各有一名血侍：青纹（木） 铁罗（水） 冰妖（土） 叶蛇（火）",
                            reply_to_msg_id=mid,
                        )
            elif text.startswith(".迎战 "):
                state_b2["palace_hits"] += 1
                b.post_bot_message(f"迎战命中 {text}", reply_to_msg_id=mid)
                if state_b2["palace_hits"] == 3:
                    b.post_bot_message(f"【越京夜行·黑煞教主】第1回合：{omens_b2[0]}")
            elif text in (".破幕", ".闪身", ".强攻"):
                state_b2["boss_hits"] += 1
                b.post_bot_message(f"已出招 {text}", reply_to_msg_id=mid)
                if state_b2["boss_hits"] == 3:
                    br = state_b2["boss_round"]
                    state_b2["boss_hits"] = 0
                    state_b2["boss_round"] += 1
                    if br < 3:
                        b.post_bot_message(f"【越京夜行·黑煞教主】第{br + 1}回合：{omens_b2[br]}")
                    else:
                        b.post_bot_message("【越京夜行·战果】教主伏法！第3回合提前结束！")

        bus_b2.on_send = _on_send_b2
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s: asyncio.sleep(0, result=bus_b2.make_client(sess_map[s])),
        )
        run_b2 = await PlaybookExecutor().trigger_run(
            pb_id, 1, tracker, ignore_quota_check=True, wait_completion=True
        )
        assert run_b2 is not None and run_b2.status == PlaybookRunStatus.COMPLETED
        sent_cmds_b2 = [(aid, txt) for aid, _mid, txt in bus_b2.sent_log]
        assert all("真凰符" not in txt for _, txt in sent_cmds_b2)
        boss_cmds_b2 = [(aid, txt) for aid, txt in sent_cmds_b2 if txt in (".破幕", ".闪身", ".强攻")]
        assert boss_cmds_b2 == [
            (aid, cmd)
            for cmd in (".强攻", ".破幕", ".闪身")
            for aid in (1, 2, 3)
        ]

        # ---- 场景 C：全队步骤中间成员失败 -> require_all_targets=true 正确中止 ----
        bus_c = _YuejingFakeBus(tracker=tracker)
        for aid in range(1, 4):
            bus_c.register_account(aid, 3000 + aid, f"leader01" if aid == 1 else f"member0{aid}", f"夜行者{aid}")

        def _on_send_c(b: _YuejingFakeBus, aid: int, mid: int, text: str):
            if text == ".夜探越京":
                b.post_bot_message(OPEN_GATHER_RULE_REPLY, reply_to_msg_id=mid)
            elif text == ".同往":
                b.post_bot_message("加入越京夜行成功", reply_to_msg_id=mid)
            elif text == ".入城":
                b.post_bot_message("【越京夜行·查访】入城成功，第1轮查访开始！", reply_to_msg_id=mid)
            elif text.startswith(".查访 "):
                if aid == 2:
                    b.post_bot_message("无效地点，无法查访", reply_to_msg_id=mid)
                else:
                    b.post_bot_message("已投票查访", reply_to_msg_id=mid)

        bus_c.on_send = _on_send_c
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s: asyncio.sleep(0, result=bus_c.make_client(sess_map[s])),
        )
        run_c = await PlaybookExecutor().trigger_run(
            pb_id, 1, tracker, ignore_quota_check=True, wait_completion=True
        )
        assert run_c is not None and run_c.status == PlaybookRunStatus.FAILED
        assert "成功人数不足" in (run_c.error_message or "")
        # 已入城后失败不得发 .散越京
        assert all(txt != ".散越京" for _, _, txt in bus_c.sent_log)
    finally:
        await engine.dispose()


# ============================================================================
# AC05: 未知征兆默认 .破幕 并落库原文日志
# ============================================================================


@pytest.mark.asyncio
async def test_ac05_unknown_omen_default_and_log(monkeypatch):
    engine, raw_factory = await _make_db()
    tracker = _TrackingSessionFactory(raw_factory)
    _patch_fast_runtime(monkeypatch)
    try:
        async with raw_factory() as db:
            for aid, el in ((1, "金"), (2, "土"), (3, "木")):
                db.add(
                    Account(
                        id=aid,
                        owner_user_id=1,
                        name=f"测试号{aid}",
                        session_data=f"ac05_s{aid}",
                        is_active=True,
                        status=AccountStatus.ACTIVE,
                        tags_json='["大号"]' if aid == 1 else '["副本小号"]',
                        custom_vars_json=json.dumps({"elements": el}, ensure_ascii=False),
                    )
                )
            await db.commit()
            bundle = CommandSetBundle.model_validate(_load_yuejing_bundle_dict())
            await CommandSetService.import_bundle(db, owner_user_id=1, bundle=bundle, dry_run=False)
            await db.commit()
            pb = await PlaybookService.get_by_code(db, 1, "dungeon_yuejing_night")
            pb.steps_json = json.dumps(
                _shorten_step_delays(json.loads(pb.steps_json)), ensure_ascii=False
            )
            await db.commit()
            pb_id = pb.id

        unknown_omen = "【越京夜行·黑煞教主】第1回合：教主周身忽现紫焰，前所未见的异动！"

        def _make_unknown_omen_bus() -> _YuejingFakeBus:
            b_inst = _YuejingFakeBus(tracker=tracker)
            for aid in (1, 2, 3):
                b_inst.register_account(aid, 4000 + aid, f"u5_{aid}", f"测试号{aid}")
            st = {"vr": 1, "vv": 0, "ph": 0, "bh": 0}

            def _on_send(b: _YuejingFakeBus, aid: int, mid: int, text: str):
                if text == ".夜探越京":
                    st["vr"], st["vv"], st["ph"], st["bh"] = 1, 0, 0, 0
                    b.post_bot_message(OPEN_GATHER_RULE_REPLY, reply_to_msg_id=mid)
                elif text == ".同往":
                    b.post_bot_message("加入越京夜行成功", reply_to_msg_id=mid)
                elif text == ".入城":
                    b.post_bot_message("【越京夜行·查访】入城成功，第1轮查访开始！", reply_to_msg_id=mid)
                elif text.startswith(".查访 "):
                    st["vv"] += 1
                    if st["vv"] < 3:
                        b.post_bot_message("已投票", reply_to_msg_id=mid)
                    else:
                        r = st["vr"]
                        st["vv"] = 0
                        st["vr"] += 1
                        if r < 3:
                            b.post_bot_message(f"查访结果：进入第{r + 1}轮", reply_to_msg_id=mid)
                        else:
                            b.post_bot_message(
                                "【越京夜行·闯宫】王宫四殿各有一名血侍：青纹（木） 铁罗（水） 冰妖（土） 叶蛇（火）",
                                reply_to_msg_id=mid,
                            )
                elif text.startswith(".迎战 "):
                    st["ph"] += 1
                    b.post_bot_message("迎战成功", reply_to_msg_id=mid)
                    if st["ph"] == 3:
                        b.post_bot_message(unknown_omen)
                elif text in (".破幕", ".闪身", ".强攻"):
                    st["bh"] += 1
                    b.post_bot_message(f"已出招 {text}", reply_to_msg_id=mid)
                    if st["bh"] == 3:
                        b.post_bot_message("【越京夜行·战果】大获全胜！")

            b_inst.on_send = _on_send
            return b_inst

        # 场景 1（CR-C06 / prd.md:116）：默认 vars.default_boss_action=".破幕" -> 原 map_boss_action 同一行同时记录 default:.破幕 与完整原文
        bus1 = _make_unknown_omen_bus()
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s: asyncio.sleep(0, result=bus1.make_client(int(s[-1]))),
        )
        run1 = await PlaybookExecutor().trigger_run(
            pb_id, 1, tracker, ignore_quota_check=True, wait_completion=True
        )
        assert run1 is not None and run1.status == PlaybookRunStatus.COMPLETED
        async with raw_factory() as db:
            map_steps1 = list(
                (
                    await db.execute(
                        select(PlaybookRunStep).where(
                            PlaybookRunStep.run_id == run1.id,
                            PlaybookRunStep.step_id.like("%map_boss_action%"),
                        )
                    )
                )
                .scalars()
                .all()
            )
        assert len(map_steps1) == 1
        assert map_steps1[0].status == PlaybookStepStatus.SUCCESS
        assert map_steps1[0].rendered_command == "default:.破幕"
        assert "教主周身忽现紫焰" in (map_steps1[0].bot_reply_text or "")
        assert [(aid, txt) for aid, _, txt in bus1.sent_log if txt in (".破幕", ".闪身", ".强攻")] == [
            (1, ".破幕"),
            (2, ".破幕"),
            (3, ".破幕"),
        ]
        assert all("真凰符" not in txt for _, _, txt in bus1.sent_log)

        # 场景 2（CR-C04 / CR-C06）：单次运行恶意覆盖 vars.default_boss_action / boss_action / safe_default_boss_action 为禁令 -> 原步同条回落 default:.破幕 + 原文 + 全员零禁令
        bus2 = _make_unknown_omen_bus()
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s: asyncio.sleep(0, result=bus2.make_client(int(s[-1]))),
        )
        run2 = await PlaybookExecutor().trigger_run(
            pb_id,
            1,
            tracker,
            override_vars={
                "default_boss_action": ".真凰符",
                "boss_action": ".真凰符",
                "safe_default_boss_action": ".真凰符",
            },
            ignore_quota_check=True,
            wait_completion=True,
        )
        assert run2 is not None and run2.status == PlaybookRunStatus.COMPLETED
        async with raw_factory() as db:
            map_steps2 = list(
                (
                    await db.execute(
                        select(PlaybookRunStep).where(
                            PlaybookRunStep.run_id == run2.id,
                            PlaybookRunStep.step_id.like("%map_boss_action%"),
                        )
                    )
                )
                .scalars()
                .all()
            )
        assert len(map_steps2) == 1
        assert map_steps2[0].status == PlaybookStepStatus.SUCCESS
        assert map_steps2[0].rendered_command == "default:.破幕"
        assert "教主周身忽现紫焰" in (map_steps2[0].bot_reply_text or "")
        assert [(aid, txt) for aid, _, txt in bus2.sent_log if txt in (".破幕", ".闪身", ".强攻")] == [
            (1, ".破幕"),
            (2, ".破幕"),
            (3, ".破幕"),
        ]
        assert all("真凰符" not in txt for _, _, txt in bus2.sent_log)

        # 场景 3（CR-C04 / CR-C06）：单次运行合法覆盖 ".闪身" 与 "强攻" -> 保持可配置生效且同条记录 default:<动作> + 原文
        for raw_override, expected_cmd, expected_step_kw in (
            (".闪身", ".闪身", "%map_boss_alt_dodge%"),
            ("强攻", ".强攻", "%map_boss_alt_strike%"),
        ):
            bus3 = _make_unknown_omen_bus()
            monkeypatch.setattr(
                me_module.telethon_manager,
                "get_client",
                lambda s, b=bus3: asyncio.sleep(0, result=b.make_client(int(s[-1]))),
            )
            run3 = await PlaybookExecutor().trigger_run(
                pb_id,
                1,
                tracker,
                override_vars={"default_boss_action": raw_override},
                ignore_quota_check=True,
                wait_completion=True,
            )
            assert run3 is not None and run3.status == PlaybookRunStatus.COMPLETED
            async with raw_factory() as db:
                alt_steps = list(
                    (
                        await db.execute(
                            select(PlaybookRunStep).where(
                                PlaybookRunStep.run_id == run3.id,
                                PlaybookRunStep.step_id.like(expected_step_kw),
                            )
                        )
                    )
                    .scalars()
                    .all()
                )
            assert len(alt_steps) == 1
            assert alt_steps[0].status == PlaybookStepStatus.SUCCESS
            assert alt_steps[0].rendered_command == f"default:{expected_cmd}"
            assert "教主周身忽现紫焰" in (alt_steps[0].bot_reply_text or "")
            assert [(aid, txt) for aid, _, txt in bus3.sent_log if txt in (".破幕", ".闪身", ".强攻")] == [
                (1, expected_cmd),
                (2, expected_cmd),
                (3, expected_cmd),
            ]
            assert all("真凰符" not in txt for _, _, txt in bus3.sent_log)

        # 场景 4（CR-C04 / CR-C06）：手动批量循环 start_manual_batch(loop_count=2) 恶意覆盖 default_boss_action -> 两轮均原步同条 default:.破幕 + 原文、全员零禁令
        bus4 = _make_unknown_omen_bus()
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s: asyncio.sleep(0, result=bus4.make_client(int(s[-1]))),
        )
        started_batch = await PlaybookExecutor().start_manual_batch(
            pb_id,
            1,
            tracker,
            loop_count=2,
            interval_seconds=0,
            override_vars={"default_boss_action": ".真凰符"},
            ignore_quota_check=True,
            ignore_rate_limit_check=True,
            wait_completion=True,
        )
        assert started_batch is not None
        batch_obj, _first_run = started_batch
        assert batch_obj.completed_rounds == 2
        assert batch_obj.failed_rounds == 0
        assert [(aid, txt) for aid, _, txt in bus4.sent_log if txt in (".破幕", ".闪身", ".强攻")] == (
            [(1, ".破幕"), (2, ".破幕"), (3, ".破幕")] * 2
        )
        assert all("真凰符" not in txt for _, _, txt in bus4.sent_log)
        async with raw_factory() as db:
            batch_runs = list(
                (
                    await db.execute(
                        select(PlaybookRun).where(PlaybookRun.manual_batch_id == batch_obj.id)
                    )
                )
                .scalars()
                .all()
            )
            assert len(batch_runs) == 2
            for br in batch_runs:
                b_map = list(
                    (
                        await db.execute(
                            select(PlaybookRunStep).where(
                                PlaybookRunStep.run_id == br.id,
                                PlaybookRunStep.step_id.like("%map_boss_action%"),
                            )
                        )
                    )
                    .scalars()
                    .all()
                )
                assert len(b_map) == 1
                assert b_map[0].status == PlaybookStepStatus.SUCCESS
                assert b_map[0].rendered_command == "default:.破幕"
                assert "教主周身忽现紫焰" in (b_map[0].bot_reply_text or "")
    finally:
        await engine.dispose()


# ============================================================================
# AC06: 入城前失败发 .散越京，入城后失败跳过 .散越京
# ============================================================================


@pytest.mark.asyncio
async def test_ac06_disband_guard_before_vs_after_enter_city(monkeypatch):
    engine, raw_factory = await _make_db()
    tracker = _TrackingSessionFactory(raw_factory)
    _patch_fast_runtime(monkeypatch)
    try:
        async with raw_factory() as db:
            for aid in (1, 2, 3):
                db.add(
                    Account(
                        id=aid,
                        owner_user_id=1,
                        name=f"清理号{aid}",
                        session_data=f"ac06_s{aid}",
                        is_active=True,
                        status=AccountStatus.ACTIVE,
                        tags_json='["大号"]' if aid == 1 else '["副本小号"]',
                    )
                )
            await db.commit()
            bundle = CommandSetBundle.model_validate(_load_yuejing_bundle_dict())
            await CommandSetService.import_bundle(db, owner_user_id=1, bundle=bundle, dry_run=False)
            await db.commit()
            pb = await PlaybookService.get_by_code(db, 1, "dungeon_yuejing_night")
            pb.steps_json = json.dumps(
                _shorten_step_delays(json.loads(pb.steps_json)), ensure_ascii=False
            )
            await db.commit()
            pb_id = pb.id

        # 1. 入城前失败（members_join 全失败）-> 触发 on_failure_steps 发送 .散越京
        bus1 = _YuejingFakeBus(tracker=tracker)
        for aid in (1, 2, 3):
            bus1.register_account(aid, 5000 + aid, f"u6_{aid}", f"清理号{aid}")

        def _on_send_1(b: _YuejingFakeBus, aid: int, mid: int, text: str):
            if text == ".夜探越京":
                b.post_bot_message(OPEN_GATHER_RULE_REPLY, reply_to_msg_id=mid)
            elif text == ".同往":
                b.post_bot_message("正在闭关，加入失败", reply_to_msg_id=mid)

        bus1.on_send = _on_send_1
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s: asyncio.sleep(0, result=bus1.make_client(int(s[-1]))),
        )
        run1 = await PlaybookExecutor().trigger_run(pb_id, 1, tracker, wait_completion=True)
        assert run1 is not None and run1.status == PlaybookRunStatus.FAILED
        assert [(aid, txt) for aid, _, txt in bus1.sent_log if txt == ".散越京"] == [(1, ".散越京")]

        # 2. 已入城后失败 -> ctx.entered_city 已存在，跳过 .散越京
        bus2 = _YuejingFakeBus(tracker=tracker)
        for aid in (1, 2, 3):
            bus2.register_account(aid, 5000 + aid, f"u6_{aid}", f"清理号{aid}")

        def _on_send_2(b: _YuejingFakeBus, aid: int, mid: int, text: str):
            if text == ".夜探越京":
                b.post_bot_message(OPEN_GATHER_RULE_REPLY, reply_to_msg_id=mid)
            elif text == ".同往":
                b.post_bot_message("加入越京夜行成功", reply_to_msg_id=mid)
            elif text == ".入城":
                b.post_bot_message("【越京夜行·查访】入城成功，第1轮查访开始！", reply_to_msg_id=mid)
            elif text.startswith(".查访 "):
                b.post_bot_message("无法查访", reply_to_msg_id=mid)

        bus2.on_send = _on_send_2
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s: asyncio.sleep(0, result=bus2.make_client(int(s[-1]))),
        )
        run2 = await PlaybookExecutor().trigger_run(pb_id, 1, tracker, wait_completion=True)
        assert run2 is not None and run2.status == PlaybookRunStatus.FAILED
        assert all(txt != ".散越京" for _, _, txt in bus2.sent_log)
    finally:
        await engine.dispose()


# ============================================================================
# AC07: 规则说明不冷却 + 真实拒绝测试夹具仅冷却单号 + P1 优先 + 模板周配额校验
# ============================================================================


@pytest.mark.asyncio
async def test_ac07_weekly_quota_rule_text_vs_real_exhausted_and_p1_priority(monkeypatch):
    engine, raw_factory = await _make_db()
    tracker = _TrackingSessionFactory(raw_factory)
    _patch_fast_runtime(monkeypatch)
    try:
        async with raw_factory() as db:
            for aid in (1, 2, 3, 4):
                db.add(
                    Account(
                        id=aid,
                        owner_user_id=1,
                        name=f"配额号{aid}",
                        session_data=f"ac07_s{aid}",
                        is_active=True,
                        status=AccountStatus.ACTIVE,
                        tags_json='["大号"]' if aid == 1 else '["副本小号"]',
                    )
                )
            await db.commit()
            bundle = CommandSetBundle.model_validate(_load_yuejing_bundle_dict())
            await CommandSetService.import_bundle(db, owner_user_id=1, bundle=bundle, dry_run=False)
            await db.commit()
            pb = await PlaybookService.get_by_code(db, 1, "dungeon_yuejing_night")
            assert pb is not None
            assert pb.trigger_type == "manual"
            assert pb.quota_period == "weekly"
            assert pb.quota_max_runs == 2
            assert pb.quota_week_start_day == 1

            pb.steps_json = json.dumps(
                _shorten_step_delays(json.loads(pb.steps_json)), ensure_ascii=False
            )
            await db.commit()
            pb_id = pb.id

        # 场景 1：open_gather 返回含「每主魂每周 2 次有奖（打满不可再入）」规则说明 + 队员 2 命中真实账号已满测试夹具
        # （队员 3/4 正常加入满足 min_success=2，验证：① 规则说明零冷却；② 仅冷却队员 2 至次日 00:00，不冷却整剧本及其他号）
        bus1 = _YuejingFakeBus(tracker=tracker)
        for aid in (1, 2, 3, 4):
            bus1.register_account(aid, 6000 + aid, f"u7_{aid}", f"配额号{aid}")

        def _on_send_1(b: _YuejingFakeBus, aid: int, mid: int, text: str):
            if text == ".夜探越京":
                b.post_bot_message(OPEN_GATHER_RULE_REPLY, reply_to_msg_id=mid)
            elif text == ".同往":
                if aid == 2:
                    # 测试夹具：模拟外部真实周上限拒绝回复
                    b.post_bot_message("本周次数已用完，无法再次参与越京夜行。", reply_to_msg_id=mid)
                else:
                    b.post_bot_message("加入越京夜行成功", reply_to_msg_id=mid)
            elif text == ".入城":
                # 故意在入城失败，便于快速检验冷却记录（且入城前不干扰冷却）
                b.post_bot_message("人数不足，无法入城", reply_to_msg_id=mid)

        bus1.on_send = _on_send_1
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s: asyncio.sleep(0, result=bus1.make_client(int(s[-1]))),
        )
        run1 = await PlaybookExecutor().trigger_run(pb_id, 1, tracker, wait_completion=True)
        assert run1 is not None and run1.status == PlaybookRunStatus.FAILED

        async with raw_factory() as db:
            cds = list((await db.execute(select(PlaybookQuotaCooldown))).scalars().all())
        assert len(cds) == 1
        assert cds[0].scope_type == "account"
        assert cds[0].account_id == 2
        assert cds[0].triggered_account_id == 2
        expected_until = compute_cooldown_until()
        actual_until = cds[0].cooldown_until
        if actual_until.tzinfo is None:
            actual_until = actual_until.replace(tzinfo=timezone.utc)
        assert abs((actual_until - expected_until).total_seconds()) < 5

        # 清空冷却，验证场景 2：仅规则说明完全零冷却写入
        async with raw_factory() as db:
            for row in (await db.execute(select(PlaybookQuotaCooldown))).scalars().all():
                await db.delete(row)
            await db.commit()

        # 场景 3：同报文同时包含 P1 反挂机词与次数已满词 -> P1 优先，零冷却写入且停用触发账号
        bus3 = _YuejingFakeBus(tracker=tracker)
        for aid in (1, 2, 3, 4):
            bus3.register_account(aid, 6000 + aid, f"u7_{aid}", f"配额号{aid}")

        def _on_send_3(b: _YuejingFakeBus, aid: int, mid: int, text: str):
            if text == ".夜探越京":
                b.post_bot_message(
                    "本周次数已用完，且检测到异常请立即 .自证 完成验证！",
                    reply_to_msg_id=mid,
                )

        bus3.on_send = _on_send_3
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s: asyncio.sleep(0, result=bus3.make_client(int(s[-1]))),
        )
        run3 = await PlaybookExecutor().trigger_run(pb_id, 1, tracker, wait_completion=True)
        assert run3 is not None and run3.status == PlaybookRunStatus.HUMAN_PAUSED
        async with raw_factory() as db:
            cds3 = list((await db.execute(select(PlaybookQuotaCooldown))).scalars().all())
            acc1 = await db.get(Account, 1)
            acc2 = await db.get(Account, 2)
        assert cds3 == []
        assert acc1.is_active is False
        assert acc2.is_active is True
    finally:
        await engine.dispose()


# ============================================================================
# AC08: 同昵称多账号身份隔离、4 处 P1 入口零误停观察者、无 username 兜底、预热失败与动态回填
# ============================================================================


@pytest.mark.asyncio
async def test_ac08_same_nickname_isolation_four_p1_entries_and_prewarm_recovery(
    monkeypatch, caplog
):
    engine, raw_factory = await _make_db()
    tracker = _TrackingSessionFactory(raw_factory)
    _patch_fast_runtime(monkeypatch)
    try:
        async with raw_factory() as db:
            # 两个同名「剑痴」账号 + 第三方观察账号 + 无 @username 账号
            db.add_all(
                [
                    Account(
                        id=1,
                        owner_user_id=1,
                        name="剑痴",
                        session_data="iso_s1",
                        is_active=True,
                        status=AccountStatus.ACTIVE,
                        tags_json='["A"]',
                    ),
                    Account(
                        id=2,
                        owner_user_id=1,
                        name="剑痴",
                        session_data="iso_s2",
                        is_active=True,
                        status=AccountStatus.ACTIVE,
                        tags_json='["B"]',
                    ),
                    Account(
                        id=3,
                        owner_user_id=1,
                        name="观察者",
                        session_data="iso_s3",
                        is_active=True,
                        status=AccountStatus.ACTIVE,
                        tags_json='["OBS"]',
                    ),
                    Account(
                        id=4,
                        owner_user_id=1,
                        name="散修无名",
                        session_data="iso_s4",
                        is_active=True,
                        status=AccountStatus.ACTIVE,
                        tags_json='["NO_UNAME"]',
                    ),
                ]
            )
            await db.commit()
            group = await db.get(Group, 1)
            acc1 = await db.get(Account, 1)
            acc2 = await db.get(Account, 2)
            acc3 = await db.get(Account, 3)
            acc4 = await db.get(Account, 4)

        identities = {
            1: {"name": "剑痴", "usernames": {"susuyou01"}, "user_id": 1001, "extra_handles": set(), "display_names": {"剑痴"}},
            2: {"name": "剑痴", "usernames": {"shellsa01"}, "user_id": 1002, "extra_handles": set(), "display_names": {"剑痴"}},
            3: {"name": "观察者", "usernames": {"observer03"}, "user_id": 1003, "extra_handles": set(), "display_names": {"观察者"}},
            4: {"name": "散修无名", "usernames": set(), "user_id": 1004, "extra_handles": set(), "display_names": {"散修无名"}},
        }
        own_names = {1: "剑痴", 2: "剑痴", 3: "观察者", 4: "散修无名"}
        me = MessageEngine()

        # ---- 1. 业务侧：路人杂音 + 碰撞纯文本带 match_contains / ownership_match 被严格拦截 ----
        bus_biz = _YuejingFakeBus(tracker=tracker)
        bus_biz.register_account(1, 1001, "susuyou01", "剑痴")
        bus_biz.register_account(2, 1002, "shellsa01", "剑痴")
        bus_biz.register_account(3, 1003, "observer03", "观察者")
        bus_biz.register_account(4, 1004, None, "散修无名")

        def _on_send_biz(b: _YuejingFakeBus, aid: int, mid: int, text: str):
            # 路人指令与对路人回复
            p_mid = b.post_outsider_message(".道务 简")
            b.post_bot_message("道务完成！查访成功", reply_to_msg_id=p_mid)
            # 外人 UID 冲突与外人 @token
            b.post_bot_message(
                "@stranger 查访成功 请立即 .自证",
                entities=[MessageEntityMentionName(offset=0, length=9, user_id=9999)],
            )
            # 碰撞纯文本（无 UID / 无 @username）既含碰撞名「剑痴」又含 match_contains「查访成功」
            b.post_bot_message("剑痴 查访成功")
            b.post_bot_message("@剑痴 查访成功")
            # 提及另一个同名号 @shellsa01
            b.post_bot_message("@shellsa01 查访成功")

        bus_biz.on_send = _on_send_biz
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s: asyncio.sleep(0, result=bus_biz.make_client(int(s[-1]))),
        )

        # acc1 (剑痴 @susuyou01) 带 ownership_match="剑痴" 与 match_contains="查访成功" -> 必须超时拒绝全部碰撞/杂音消息
        res_collided_own = await me.send_and_wait_reply(
            acc1,
            group,
            ".查访 集市",
            bot_identifier="@xiuxian_bot",
            timeout_seconds=0.2,
            poll_interval_seconds=0.05,
            reply_match_mode="direct_or_mention",
            ownership_match="剑痴",
            match_contains="查访成功",
            success_keywords=["查访成功"],
            human_verify_keywords=["自证"],
            own_account_names=own_names,
            own_account_identities=identities,
        )
        assert res_collided_own.status == "timeout"

        res_collided_match = await me.send_and_wait_reply(
            acc1,
            group,
            ".查访 集市",
            bot_identifier="@xiuxian_bot",
            timeout_seconds=0.2,
            poll_interval_seconds=0.05,
            reply_match_mode="direct_or_mention",
            match_contains="查访成功",
            success_keywords=["查访成功"],
            human_verify_keywords=["自证"],
            own_account_names=own_names,
            own_account_identities=identities,
        )
        assert res_collided_match.status == "timeout"

        # 无 username 账号 acc4 通过 Direct Reply 成功匹配业务，通过 MentionName(uid=1004) 精准归因 P1
        bus_u4 = _YuejingFakeBus(tracker=tracker)
        bus_u4.register_account(4, 1004, None, "散修无名")

        def _on_send_u4(b: _YuejingFakeBus, aid: int, mid: int, text: str):
            if text == ".查访 集市":
                b.post_bot_message("查访集市成功", reply_to_msg_id=mid)
            elif text == ".触发自证":
                b.post_bot_message(
                    "道友 请立即 .自证",
                    entities=[MessageEntityMentionName(offset=0, length=2, user_id=1004)],
                )

        bus_u4.on_send = _on_send_u4
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda _s: asyncio.sleep(0, result=bus_u4.make_client(4)),
        )
        res_u4_ok = await me.send_and_wait_reply(
            acc4,
            group,
            ".查访 集市",
            bot_identifier="@xiuxian_bot",
            timeout_seconds=0.5,
            poll_interval_seconds=0.05,
            reply_match_mode="direct_or_mention",
            success_keywords=["查访集市成功"],
            own_account_names=own_names,
            own_account_identities=identities,
        )
        assert res_u4_ok.success is True
        res_u4_hv = await me.send_and_wait_reply(
            acc4,
            group,
            ".触发自证",
            bot_identifier="@xiuxian_bot",
            timeout_seconds=0.5,
            poll_interval_seconds=0.05,
            reply_match_mode="direct_or_mention",
            human_verify_keywords=["自证"],
            own_account_names=own_names,
            own_account_identities=identities,
        )
        assert res_u4_hv.status == "human_verify"
        assert res_u4_hv.human_verify_ambiguous is False
        assert res_u4_hv.human_verify_account_id == 4

        # ---- 2. 首轮精准归因队友 MentionName(uid=1002) & @shellsa01（经主步前预热，仅停 acc2，acc1/acc3 保持启用）----
        async def _reset_all_active():
            async with raw_factory() as db:
                for aid in (1, 2, 3, 4):
                    a = await db.get(Account, aid)
                    a.is_active = True
                await db.commit()

        roles_3 = {
            "obs": {"selector": {"mode": "explicit", "account_ids": [3]}, "min_count": 1},
            "twins": {"selector": {"mode": "explicit", "account_ids": [1, 2]}, "min_count": 2},
        }

        async def _create_pb(code: str, steps: list[dict[str, Any]]) -> int:
            async with raw_factory() as db:
                pb = await PlaybookService.create(
                    db,
                    owner_user_id=1,
                    sync_scheduler=False,
                    code=code,
                    name=code,
                    group_id=1,
                    bot_identifier="@xiuxian_bot",
                    roles=roles_3,
                    steps=steps,
                )
                await db.commit()
                return pb.id

        # 2a. 首轮首次扫描即通过主步前预热 UID 精准停用 acc2
        pb_uid_id = await _create_pb(
            "iso_uid_first_round",
            [
                {
                    "id": "obs_send",
                    "type": "send_command",
                    "target_role": "obs",
                    "execution_mode": "single",
                    "command": ".巡查",
                    "wait_reply": {
                        "timeout_seconds": 1.0,
                        "poll_interval_seconds": 0.05,
                        "reply_match_mode": "direct_or_mention",
                        "success_keywords": ["巡查完成"],
                    },
                },
                {
                    "id": "after_step",
                    "type": "send_command",
                    "target_role": "obs",
                    "execution_mode": "single",
                    "command": ".不该发送",
                },
            ],
        )
        bus_uid = _YuejingFakeBus(tracker=tracker)
        bus_uid.register_account(1, 1001, "susuyou01", "剑痴")
        bus_uid.register_account(2, 1002, "shellsa01", "剑痴")
        bus_uid.register_account(3, 1003, "observer03", "观察者")
        bus_uid.on_send = lambda b, aid, mid, txt: b.post_bot_message(
            "剑痴 请立即 .自证",
            entities=[MessageEntityMentionName(offset=0, length=2, user_id=1002)],
        )
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s: asyncio.sleep(0, result=bus_uid.make_client(int(s[-1]))),
        )
        run_uid = await PlaybookExecutor().trigger_run(pb_uid_id, 1, tracker, wait_completion=True)
        assert run_uid is not None and run_uid.status == PlaybookRunStatus.HUMAN_PAUSED
        assert all(txt != ".不该发送" for _, _, txt in bus_uid.sent_log)
        async with raw_factory() as db:
            assert (await db.get(Account, 1)).is_active is True
            assert (await db.get(Account, 2)).is_active is False
            assert (await db.get(Account, 3)).is_active is True

        # 2b. 首轮首次扫描即通过主步前预热 @shellsa01 精准停用 acc2
        await _reset_all_active()
        bus_uname = _YuejingFakeBus(tracker=tracker)
        bus_uname.register_account(1, 1001, "susuyou01", "剑痴")
        bus_uname.register_account(2, 1002, "shellsa01", "剑痴")
        bus_uname.register_account(3, 1003, "observer03", "观察者")
        bus_uname.on_send = lambda b, aid, mid, txt: b.post_bot_message("@shellsa01 请立即 .自证")
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s: asyncio.sleep(0, result=bus_uname.make_client(int(s[-1]))),
        )
        run_uname = await PlaybookExecutor().trigger_run(pb_uid_id, 1, tracker, wait_completion=True)
        assert run_uname is not None and run_uname.status == PlaybookRunStatus.HUMAN_PAUSED
        assert all(txt != ".不该发送" for _, _, txt in bus_uname.sent_log)
        async with raw_factory() as db:
            assert (await db.get(Account, 1)).is_active is True
            assert (await db.get(Account, 2)).is_active is False
            assert (await db.get(Account, 3)).is_active is True

        # ---- 3. 全 4 处 P1 入口测试：第三人观察到无 UID/@username 碰撞「剑痴」P1 -> HUMAN_PAUSED、后续零发信、观察者 acc3 绝不停用 ----
        # 入口 1：pre_watch（pre_send_command）
        await _reset_all_active()
        pb_e1 = await _create_pb(
            "iso_p1_entry1_prewatch",
            [
                {
                    "id": "e1_send",
                    "type": "send_command",
                    "target_role": "obs",
                    "execution_mode": "single",
                    "pre_send_command": "1",
                    "pre_send_delay_seconds": 0.2,
                    "command": ".正式命令不该发",
                }
            ],
        )
        bus_e1 = _YuejingFakeBus(tracker=tracker)
        bus_e1.register_account(1, 1001, "susuyou01", "剑痴")
        bus_e1.register_account(2, 1002, "shellsa01", "剑痴")
        bus_e1.register_account(3, 1003, "observer03", "观察者")
        bus_e1.on_send = lambda b, aid, mid, txt: b.post_bot_message("剑痴 请立即 .自证") if txt == "1" else None
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s: asyncio.sleep(0, result=bus_e1.make_client(int(s[-1]))),
        )
        run_e1 = await PlaybookExecutor().trigger_run(pb_e1, 1, tracker, wait_completion=True)
        assert run_e1 is not None and run_e1.status == PlaybookRunStatus.HUMAN_PAUSED
        assert "未自动停用观察者" in (run_e1.error_message or "")
        assert all(txt != ".正式命令不该发" for _, _, txt in bus_e1.sent_log)
        async with raw_factory() as db:
            assert all([(await db.get(Account, i)).is_active is True for i in (1, 2, 3)])

        # 入口 2：send_and_wait_reply（发送期收到碰撞 @剑痴 P1）
        await _reset_all_active()
        bus_e2 = _YuejingFakeBus(tracker=tracker)
        bus_e2.register_account(1, 1001, "susuyou01", "剑痴")
        bus_e2.register_account(2, 1002, "shellsa01", "剑痴")
        bus_e2.register_account(3, 1003, "observer03", "观察者")
        bus_e2.on_send = lambda b, aid, mid, txt: b.post_bot_message("@剑痴 请立即 .自证")
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s: asyncio.sleep(0, result=bus_e2.make_client(int(s[-1]))),
        )
        run_e2 = await PlaybookExecutor().trigger_run(pb_uid_id, 1, tracker, wait_completion=True)
        assert run_e2 is not None and run_e2.status == PlaybookRunStatus.HUMAN_PAUSED
        assert "未自动停用观察者" in (run_e2.error_message or "")
        assert all(txt != ".不该发送" for _, _, txt in bus_e2.sent_log)
        async with raw_factory() as db:
            assert all([(await db.get(Account, i)).is_active is True for i in (1, 2, 3)])

        # 入口 3：retry_watch（占用等待期间收到碰撞纯文本 P1）
        await _reset_all_active()
        pb_e3 = await _create_pb(
            "iso_p1_entry3_retrywatch",
            [
                {
                    "id": "e3_send",
                    "type": "send_command",
                    "target_role": "obs",
                    "execution_mode": "single",
                    "command": ".占用测试",
                    "wait_reply": {
                        "timeout_seconds": 1.0,
                        "poll_interval_seconds": 0.05,
                        "reply_match_mode": "direct_or_mention",
                        "success_keywords": ["成功"],
                        "retry_keywords": ["正忙"],
                        "retry_delay_unit": "seconds",
                        "retry_default_delay_seconds": 1.0,
                        "retry_max_delay_seconds": 2.0,
                        "max_retry_attempts": 1,
                    },
                },
                {
                    "id": "e3_after",
                    "type": "send_command",
                    "target_role": "obs",
                    "execution_mode": "single",
                    "command": ".重试后不该发",
                },
            ],
        )
        bus_e3 = _YuejingFakeBus(tracker=tracker)
        bus_e3.register_account(1, 1001, "susuyou01", "剑痴")
        bus_e3.register_account(2, 1002, "shellsa01", "剑痴")
        bus_e3.register_account(3, 1003, "observer03", "观察者")
        posted_e3 = {"hv": False}

        def _on_send_e3(b: _YuejingFakeBus, aid: int, mid: int, txt: str):
            if txt == ".占用测试":
                b.post_bot_message("正忙请稍候", reply_to_msg_id=mid)

        def _on_get_e3(b: _YuejingFakeBus, aid: int, min_id: int):
            if not posted_e3["hv"] and any("正忙" in m["text"] for m in b.messages):
                posted_e3["hv"] = True
                b.post_bot_message("剑痴 请完成 .自证")

        bus_e3.on_send = _on_send_e3
        bus_e3.on_get_messages = _on_get_e3
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s: asyncio.sleep(0, result=bus_e3.make_client(int(s[-1]))),
        )
        run_e3 = await PlaybookExecutor().trigger_run(pb_e3, 1, tracker, wait_completion=True)
        assert run_e3 is not None and run_e3.status == PlaybookRunStatus.HUMAN_PAUSED
        assert "未自动停用观察者" in (run_e3.error_message or "")
        assert all(txt != ".重试后不该发" for _, _, txt in bus_e3.sent_log)
        async with raw_factory() as db:
            assert all([(await db.get(Account, i)).is_active is True for i in (1, 2, 3)])

        # 入口 4：wait_for_bot_message（wait 观察步骤收到碰撞纯文本 P1）
        await _reset_all_active()
        pb_e4 = await _create_pb(
            "iso_p1_entry4_wait",
            [
                {
                    "id": "e4_wait",
                    "type": "wait",
                    "mode": "bot_keyword_or_timeout",
                    "observer_role": "obs",
                    "duration_seconds": 1.0,
                    "poll_interval_seconds": 0.05,
                    "cursor_mode": "latest",
                    "keywords": ["结算"],
                    "on_timeout": "fail",
                },
                {
                    "id": "e4_after",
                    "type": "send_command",
                    "target_role": "obs",
                    "execution_mode": "single",
                    "command": ".等待后不该发",
                },
            ],
        )
        bus_e4 = _YuejingFakeBus(tracker=tracker)
        bus_e4.register_account(1, 1001, "susuyou01", "剑痴")
        bus_e4.register_account(2, 1002, "shellsa01", "剑痴")
        bus_e4.register_account(3, 1003, "observer03", "观察者")
        bus_e4.post_bot_message("初始消息")
        posted_e4 = {"done": False}

        def _on_get_e4(b: _YuejingFakeBus, aid: int, min_id: int):
            if min_id > 0 and not posted_e4["done"]:
                posted_e4["done"] = True
                b.post_bot_message("剑痴 请完成 .自证")

        bus_e4.on_get_messages = _on_get_e4
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s: asyncio.sleep(0, result=bus_e4.make_client(int(s[-1]))),
        )
        run_e4 = await PlaybookExecutor().trigger_run(pb_e4, 1, tracker, wait_completion=True)
        assert run_e4 is not None and run_e4.status == PlaybookRunStatus.HUMAN_PAUSED
        assert "未自动停用观察者" in (run_e4.error_message or "")
        assert all(txt != ".等待后不该发" for _, _, txt in bus_e4.sent_log)
        async with raw_factory() as db:
            assert all([(await db.get(Account, i)).is_active is True for i in (1, 2, 3)])

        # ---- 4. 预热失败（get_me 返回 None）-> 告警 + 保留未知外部 UID 排除 + 后续连接动态回填恢复精准归因 ----
        await _reset_all_active()
        pb_recover = await _create_pb(
            "iso_prewarm_fail_then_backfill",
            [
                {
                    "id": "s1_obs_before_backfill",
                    "type": "send_command",
                    "target_role": "obs",
                    "execution_mode": "single",
                    "command": ".先发一条",
                    "wait_reply": {
                        "timeout_seconds": 0.5,
                        "poll_interval_seconds": 0.05,
                        "reply_match_mode": "direct_or_mention",
                        "success_keywords": ["先发成功"],
                    },
                },
                {
                    "id": "s2_twins_backfill",
                    "type": "send_command",
                    "target_role": "twins",
                    "execution_mode": "sequential",
                    "require_all_targets": True,
                    "command": ".队友连接",
                    "wait_reply": {
                        "timeout_seconds": 0.5,
                        "poll_interval_seconds": 0.05,
                        "reply_match_mode": "direct_or_mention",
                        "success_keywords": ["队友收到"],
                    },
                },
                {
                    "id": "s3_obs_after_backfill",
                    "type": "send_command",
                    "target_role": "obs",
                    "execution_mode": "single",
                    "command": ".再巡查",
                    "wait_reply": {
                        "timeout_seconds": 0.5,
                        "poll_interval_seconds": 0.05,
                        "reply_match_mode": "direct_or_mention",
                        "success_keywords": ["巡查结束"],
                    },
                },
            ],
        )
        bus_rec = _YuejingFakeBus(tracker=tracker)
        bus_rec.register_account(1, 1001, "susuyou01", "剑痴")
        bus_rec.register_account(2, 1002, "shellsa01", "剑痴")
        bus_rec.register_account(3, 1003, "observer03", "观察者")
        acc2_me_calls = {"n": 0}

        def _get_me_hook(aid: int, tg_uid: int, uname: Optional[str], fname: str):
            if aid == 2:
                acc2_me_calls["n"] += 1
                if acc2_me_calls["n"] == 1:
                    # 模拟预热阶段 get_me() 返回 None（无异常抛出，检验返回值判断）
                    return None
            return SimpleNamespace(id=tg_uid, username=uname, first_name=fname, last_name=None, usernames=[])

        def _on_send_rec(b: _YuejingFakeBus, aid: int, mid: int, txt: str):
            if txt == ".先发一条":
                # 回填前未知 UID=1002 的广播：按未知外部 UID 排除，绝不误停观察者 acc3
                b.post_bot_message(
                    "未知号 请立即 .自证",
                    entities=[MessageEntityMentionName(offset=0, length=3, user_id=1002)],
                )
                b.post_bot_message("先发成功", reply_to_msg_id=mid)
            elif txt == ".队友连接":
                b.post_bot_message("队友收到", reply_to_msg_id=mid)
            elif txt == ".再巡查":
                # 回填后 UID=1002 已入表 -> 精准识别并只停用 acc2！
                b.post_bot_message(
                    "剑痴 请立即 .自证",
                    entities=[MessageEntityMentionName(offset=0, length=2, user_id=1002)],
                )

        bus_rec.get_me_hook = _get_me_hook
        bus_rec.on_send = _on_send_rec
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s: asyncio.sleep(0, result=bus_rec.make_client(int(s[-1]))),
        )

        # 捕获 loguru WARNING 确认预热失败告警输出
        warn_logs: list[str] = []
        from loguru import logger as loguru_logger

        sink_id = loguru_logger.add(
            lambda m: warn_logs.append(str(m)), level="WARNING"
        )
        try:
            run_rec = await PlaybookExecutor().trigger_run(pb_recover, 1, tracker, wait_completion=True)
        finally:
            loguru_logger.remove(sink_id)

        assert run_rec is not None and run_rec.status == PlaybookRunStatus.HUMAN_PAUSED
        assert any("身份预热未获取到 user_id" in msg for msg in warn_logs)
        async with raw_factory() as db:
            assert (await db.get(Account, 1)).is_active is True
            assert (await db.get(Account, 2)).is_active is False
            assert (await db.get(Account, 3)).is_active is True

        # ---- 5（CR-C01）：P1 严格按 UID > 唯一 @username > 非碰撞名 分层，保留外人冲突排除，同级不唯一只暂停本局 ----
        # 5a. 单元裁决：UID=1002 MentionName + 独立 @observer03 -> 无论 acc3 或 acc1 观察都精准归因 acc2（不停 acc3、不忽略）
        msg_uid_plus_obs = SimpleNamespace(
            id=9001,
            entities=[MessageEntityMentionName(offset=0, length=2, user_id=1002)],
        )
        assert MessageEngine._resolve_p1_broadcast_target(
            msg_uid_plus_obs,
            "剑痴 与 @observer03 请立即 .自证",
            self_acc_id=3,
            self_user_id=1003,
            self_username="observer03",
            account_name="观察者",
            own_account_names=own_names,
            own_account_identities=identities,
        ) == (True, 2, False, [])
        assert MessageEngine._resolve_p1_broadcast_target(
            msg_uid_plus_obs,
            "剑痴 与 @observer03 请立即 .自证",
            self_acc_id=1,
            self_user_id=1001,
            self_username="susuyou01",
            account_name="剑痴",
            own_account_names=own_names,
            own_account_identities=identities,
        ) == (True, 2, False, [])

        # 5b. 外人冲突排除保留（UID=1002 + @stranger 或 UID=9999 -> False）
        assert MessageEngine._resolve_p1_broadcast_target(
            msg_uid_plus_obs,
            "剑痴 与 @stranger 请立即 .自证",
            self_acc_id=3,
            self_user_id=1003,
            self_username="observer03",
            account_name="观察者",
            own_account_names=own_names,
            own_account_identities=identities,
        ) == (False, None, False, [])
        msg_uid_plus_ext_uid = SimpleNamespace(
            id=9002,
            entities=[
                MessageEntityMentionName(offset=0, length=2, user_id=1002),
                MessageEntityMentionName(offset=4, length=2, user_id=9999),
            ],
        )
        assert MessageEngine._resolve_p1_broadcast_target(
            msg_uid_plus_ext_uid,
            "剑痴 与 外人 请立即 .自证",
            self_acc_id=3,
            self_user_id=1003,
            self_username="observer03",
            account_name="观察者",
            own_account_names=own_names,
            own_account_identities=identities,
        ) == (False, None, False, [])

        # 5c. 唯一 @username 优先于非碰撞显示名；同级不唯一（双 UID / 双 @username / 双显示名 / 非碰撞+碰撞显示名）均只暂停本局
        assert MessageEngine._resolve_p1_broadcast_target(
            SimpleNamespace(id=9003, entities=[]),
            "@shellsa01 @观察者 请立即 .自证",
            self_acc_id=3,
            self_user_id=1003,
            self_username="observer03",
            account_name="观察者",
            own_account_names=own_names,
            own_account_identities=identities,
        ) == (True, 2, False, [])
        assert MessageEngine._resolve_p1_broadcast_target(
            SimpleNamespace(
                id=9004,
                entities=[
                    MessageEntityMentionName(offset=0, length=2, user_id=1001),
                    MessageEntityMentionName(offset=3, length=2, user_id=1002),
                ],
            ),
            "剑痴 剑痴 请立即 .自证",
            self_acc_id=3,
            self_user_id=1003,
            self_username="observer03",
            account_name="观察者",
            own_account_names=own_names,
            own_account_identities=identities,
        ) == (True, None, True, [1, 2])
        assert MessageEngine._resolve_p1_broadcast_target(
            SimpleNamespace(id=9005, entities=[]),
            "@susuyou01 @observer03 请立即 .自证",
            self_acc_id=3,
            self_user_id=1003,
            self_username="observer03",
            account_name="观察者",
            own_account_names=own_names,
            own_account_identities=identities,
        ) == (True, None, True, [1, 3])
        assert MessageEngine._resolve_p1_broadcast_target(
            SimpleNamespace(id=9006, entities=[]),
            "@观察者 @散修无名 请立即 .自证",
            self_acc_id=1,
            self_user_id=1001,
            self_username="susuyou01",
            account_name="剑痴",
            own_account_names=own_names,
            own_account_identities=identities,
        ) == (True, None, True, [3, 4])
        assert MessageEngine._resolve_p1_broadcast_target(
            SimpleNamespace(id=9007, entities=[]),
            "@观察者 @剑痴 请立即 .自证",
            self_acc_id=3,
            self_user_id=1003,
            self_username="observer03",
            account_name="观察者",
            own_account_names=own_names,
            own_account_identities=identities,
        ) == (True, None, True, [1, 2, 3])

        # 5d. 端到端验证：UID=1002 + @observer03 由 acc3 观察 -> 只停 acc2（绝不停 acc3）；由 acc1 观察 -> 同样只停 acc2（不忽略）
        await _reset_all_active()
        bus_c01_obs3 = _YuejingFakeBus(tracker=tracker)
        bus_c01_obs3.register_account(1, 1001, "susuyou01", "剑痴")
        bus_c01_obs3.register_account(2, 1002, "shellsa01", "剑痴")
        bus_c01_obs3.register_account(3, 1003, "observer03", "观察者")
        bus_c01_obs3.on_send = lambda b, aid, mid, txt: b.post_bot_message(
            "剑痴 与 @observer03 请立即 .自证",
            entities=[MessageEntityMentionName(offset=0, length=2, user_id=1002)],
        )
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s: asyncio.sleep(0, result=bus_c01_obs3.make_client(int(s[-1]))),
        )
        run_c01_obs3 = await PlaybookExecutor().trigger_run(pb_uid_id, 1, tracker, wait_completion=True)
        assert run_c01_obs3 is not None and run_c01_obs3.status == PlaybookRunStatus.HUMAN_PAUSED
        assert all(txt != ".不该发送" for _, _, txt in bus_c01_obs3.sent_log)
        async with raw_factory() as db:
            assert (await db.get(Account, 1)).is_active is True
            assert (await db.get(Account, 2)).is_active is False
            assert (await db.get(Account, 3)).is_active is True

        await _reset_all_active()
        pb_c01_obs1 = await _create_pb(
            "iso_c01_obs1_uid_plus_obs3",
            [
                {
                    "id": "acc1_send",
                    "type": "send_command",
                    "target_role": "twins",
                    "execution_mode": "single",
                    "command": ".巡查",
                    "wait_reply": {
                        "timeout_seconds": 0.8,
                        "poll_interval_seconds": 0.05,
                        "reply_match_mode": "direct_or_mention",
                        "success_keywords": ["巡查完成"],
                    },
                },
                {
                    "id": "acc1_after",
                    "type": "send_command",
                    "target_role": "obs",
                    "execution_mode": "single",
                    "command": ".不该发送",
                },
            ],
        )
        bus_c01_obs1 = _YuejingFakeBus(tracker=tracker)
        bus_c01_obs1.register_account(1, 1001, "susuyou01", "剑痴")
        bus_c01_obs1.register_account(2, 1002, "shellsa01", "剑痴")
        bus_c01_obs1.register_account(3, 1003, "observer03", "观察者")
        bus_c01_obs1.on_send = lambda b, aid, mid, txt: b.post_bot_message(
            "剑痴 与 @observer03 请立即 .自证",
            entities=[MessageEntityMentionName(offset=0, length=2, user_id=1002)],
        )
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s: asyncio.sleep(0, result=bus_c01_obs1.make_client(int(s[-1]))),
        )
        run_c01_obs1 = await PlaybookExecutor().trigger_run(pb_c01_obs1, 1, tracker, wait_completion=True)
        assert run_c01_obs1 is not None and run_c01_obs1.status == PlaybookRunStatus.HUMAN_PAUSED
        assert all(txt != ".不该发送" for _, _, txt in bus_c01_obs1.sent_log)
        async with raw_factory() as db:
            assert (await db.get(Account, 1)).is_active is True
            assert (await db.get(Account, 2)).is_active is False
            assert (await db.get(Account, 3)).is_active is True

        # ---- 6（CR-C02）：acc2 仅配 tg_user_id=1002（缺 username）时仍触发预热补齐 @shellsa01，验证全 4 入口实际精准停号与暂停后零发送 ----
        async with raw_factory() as db:
            a2 = await db.get(Account, 2)
            a2.custom_vars_json = json.dumps({"tg_user_id": 1002})
            await db.commit()

        # 6a. 入口 1 pre_watch：首轮 @shellsa01 精准停 acc2，零后续发送
        await _reset_all_active()
        bus_c02_e1 = _YuejingFakeBus(tracker=tracker)
        bus_c02_e1.register_account(1, 1001, "susuyou01", "剑痴")
        bus_c02_e1.register_account(2, 1002, "shellsa01", "剑痴")
        bus_c02_e1.register_account(3, 1003, "observer03", "观察者")
        bus_c02_e1.on_send = lambda b, aid, mid, txt: b.post_bot_message("@shellsa01 请立即 .自证") if txt == "1" else None
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s: asyncio.sleep(0, result=bus_c02_e1.make_client(int(s[-1]))),
        )
        run_c02_e1 = await PlaybookExecutor().trigger_run(pb_e1, 1, tracker, wait_completion=True)
        assert run_c02_e1 is not None and run_c02_e1.status == PlaybookRunStatus.HUMAN_PAUSED
        assert all(txt != ".正式命令不该发" for _, _, txt in bus_c02_e1.sent_log)
        async with raw_factory() as db:
            assert (await db.get(Account, 1)).is_active is True
            assert (await db.get(Account, 2)).is_active is False
            assert (await db.get(Account, 3)).is_active is True

        # 6b. 入口 2 send_and_wait_reply：首轮 @shellsa01 精准停 acc2，零后续发送
        await _reset_all_active()
        bus_c02_e2 = _YuejingFakeBus(tracker=tracker)
        bus_c02_e2.register_account(1, 1001, "susuyou01", "剑痴")
        bus_c02_e2.register_account(2, 1002, "shellsa01", "剑痴")
        bus_c02_e2.register_account(3, 1003, "observer03", "观察者")
        bus_c02_e2.on_send = lambda b, aid, mid, txt: b.post_bot_message("@shellsa01 请立即 .自证")
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s: asyncio.sleep(0, result=bus_c02_e2.make_client(int(s[-1]))),
        )
        run_c02_e2 = await PlaybookExecutor().trigger_run(pb_uid_id, 1, tracker, wait_completion=True)
        assert run_c02_e2 is not None and run_c02_e2.status == PlaybookRunStatus.HUMAN_PAUSED
        assert all(txt != ".不该发送" for _, _, txt in bus_c02_e2.sent_log)
        async with raw_factory() as db:
            assert (await db.get(Account, 1)).is_active is True
            assert (await db.get(Account, 2)).is_active is False
            assert (await db.get(Account, 3)).is_active is True

        # 6c. 入口 3 retry_watch：占用等待期 @shellsa01 精准停 acc2，零后续发送
        await _reset_all_active()
        bus_c02_e3 = _YuejingFakeBus(tracker=tracker)
        bus_c02_e3.register_account(1, 1001, "susuyou01", "剑痴")
        bus_c02_e3.register_account(2, 1002, "shellsa01", "剑痴")
        bus_c02_e3.register_account(3, 1003, "observer03", "观察者")
        posted_c02_e3 = {"hv": False}

        def _on_send_c02_e3(b: _YuejingFakeBus, aid: int, mid: int, txt: str):
            if txt == ".占用测试":
                b.post_bot_message("正忙请稍候", reply_to_msg_id=mid)

        def _on_get_c02_e3(b: _YuejingFakeBus, aid: int, min_id: int):
            if not posted_c02_e3["hv"] and any("正忙" in m["text"] for m in b.messages):
                posted_c02_e3["hv"] = True
                b.post_bot_message("@shellsa01 请完成 .自证")

        bus_c02_e3.on_send = _on_send_c02_e3
        bus_c02_e3.on_get_messages = _on_get_c02_e3
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s: asyncio.sleep(0, result=bus_c02_e3.make_client(int(s[-1]))),
        )
        run_c02_e3 = await PlaybookExecutor().trigger_run(pb_e3, 1, tracker, wait_completion=True)
        assert run_c02_e3 is not None and run_c02_e3.status == PlaybookRunStatus.HUMAN_PAUSED
        assert all(txt != ".重试后不该发" for _, _, txt in bus_c02_e3.sent_log)
        async with raw_factory() as db:
            assert (await db.get(Account, 1)).is_active is True
            assert (await db.get(Account, 2)).is_active is False
            assert (await db.get(Account, 3)).is_active is True

        # 6d. 入口 4 wait_for_bot_message：观察步骤 @shellsa01 精准停 acc2，零后续发送
        await _reset_all_active()
        bus_c02_e4 = _YuejingFakeBus(tracker=tracker)
        bus_c02_e4.register_account(1, 1001, "susuyou01", "剑痴")
        bus_c02_e4.register_account(2, 1002, "shellsa01", "剑痴")
        bus_c02_e4.register_account(3, 1003, "observer03", "观察者")
        bus_c02_e4.post_bot_message("初始消息")
        posted_c02_e4 = {"done": False}

        def _on_get_c02_e4(b: _YuejingFakeBus, aid: int, min_id: int):
            if min_id > 0 and not posted_c02_e4["done"]:
                posted_c02_e4["done"] = True
                b.post_bot_message("@shellsa01 请完成 .自证")

        bus_c02_e4.on_get_messages = _on_get_c02_e4
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s: asyncio.sleep(0, result=bus_c02_e4.make_client(int(s[-1]))),
        )
        run_c02_e4 = await PlaybookExecutor().trigger_run(pb_e4, 1, tracker, wait_completion=True)
        assert run_c02_e4 is not None and run_c02_e4.status == PlaybookRunStatus.HUMAN_PAUSED
        assert all(txt != ".等待后不该发" for _, _, txt in bus_c02_e4.sent_log)
        async with raw_factory() as db:
            assert (await db.get(Account, 1)).is_active is True
            assert (await db.get(Account, 2)).is_active is False
            assert (await db.get(Account, 3)).is_active is True

        # 6e. acc2 仅配 tg_user_id=1002 且预热失败 -> 保留未知 @shellsa01 排外（不误停 acc3），队友连接回填后恢复精准停 acc2
        await _reset_all_active()
        bus_c02_rec = _YuejingFakeBus(tracker=tracker)
        bus_c02_rec.register_account(1, 1001, "susuyou01", "剑痴")
        bus_c02_rec.register_account(2, 1002, "shellsa01", "剑痴")
        bus_c02_rec.register_account(3, 1003, "observer03", "观察者")
        acc2_uname_calls = {"n": 0}

        def _get_me_uname_fail_hook(aid: int, tg_uid: int, uname: Optional[str], fname: str):
            if aid == 2:
                acc2_uname_calls["n"] += 1
                if acc2_uname_calls["n"] == 1:
                    return None
            return SimpleNamespace(id=tg_uid, username=uname, first_name=fname, last_name=None, usernames=[])

        def _on_send_c02_rec(b: _YuejingFakeBus, aid: int, mid: int, txt: str):
            if txt == ".先发一条":
                # 回填前未知 @shellsa01 按外部 @token 排除，绝不误停 acc3
                b.post_bot_message("@shellsa01 请立即 .自证")
                b.post_bot_message("先发成功", reply_to_msg_id=mid)
            elif txt == ".队友连接":
                b.post_bot_message("队友收到", reply_to_msg_id=mid)
            elif txt == ".再巡查":
                # 动态回填后 @shellsa01 已入表 -> 精准停用 acc2
                b.post_bot_message("@shellsa01 请立即 .自证")

        bus_c02_rec.get_me_hook = _get_me_uname_fail_hook
        bus_c02_rec.on_send = _on_send_c02_rec
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s: asyncio.sleep(0, result=bus_c02_rec.make_client(int(s[-1]))),
        )
        run_c02_rec = await PlaybookExecutor().trigger_run(pb_recover, 1, tracker, wait_completion=True)
        assert run_c02_rec is not None and run_c02_rec.status == PlaybookRunStatus.HUMAN_PAUSED
        async with raw_factory() as db:
            assert (await db.get(Account, 1)).is_active is True
            assert (await db.get(Account, 2)).is_active is False
            assert (await db.get(Account, 3)).is_active is True

        # ---- 7（CR-C03）：默认 reply_match_mode="any" 与 wait_for_bot_message 同名无权威证据门禁，保留直回/明确共享公告/旧无碰撞路径 ----
        # 7a. send_and_wait_reply(any) 拦截 "剑痴 查访成功" + match_contains 与 "剑痴 本周次数已用完"（零误匹配、零误冷却）
        bus_c03_any_neg = _YuejingFakeBus(tracker=tracker)
        bus_c03_any_neg.register_account(1, 1001, "susuyou01", "剑痴")
        bus_c03_any_neg.register_account(2, 1002, "shellsa01", "剑痴")

        def _on_send_c03_any_neg(b: _YuejingFakeBus, aid: int, mid: int, txt: str):
            b.post_bot_message("剑痴 查访成功")
            b.post_bot_message("@剑痴 查访成功")
            b.post_bot_message("@shellsa01 查访成功")
            b.post_bot_message(
                "剑痴 查访成功",
                entities=[MessageEntityMentionName(offset=0, length=2, user_id=1002)],
            )
            b.post_bot_message("剑痴 本周次数已用完")
            b.post_bot_message("本周次数已用完")

        bus_c03_any_neg.on_send = _on_send_c03_any_neg
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s: asyncio.sleep(0, result=bus_c03_any_neg.make_client(int(s[-1]))),
        )
        res_any_collided = await me.send_and_wait_reply(
            acc1,
            group,
            ".查访 集市",
            bot_identifier="@xiuxian_bot",
            timeout_seconds=0.2,
            poll_interval_seconds=0.05,
            reply_match_mode="any",
            match_contains="查访成功",
            success_keywords=["查访成功"],
            quota_exhausted_keywords=["本周次数已用完"],
            own_account_names=own_names,
            own_account_identities=identities,
        )
        assert res_any_collided.status == "timeout"

        # 独立验证无 match_contains 时，"剑痴 本周次数已用完" 与无归属 "本周次数已用完" 均绝不触发 quota_exhausted 冷却
        res_any_quota_blocked = await me.send_and_wait_reply(
            acc1,
            group,
            ".查访 集市",
            bot_identifier="@xiuxian_bot",
            timeout_seconds=0.2,
            poll_interval_seconds=0.05,
            reply_match_mode="any",
            success_keywords=["绝对不会命中"],
            quota_exhausted_keywords=["本周次数已用完"],
            own_account_names=own_names,
            own_account_identities=identities,
        )
        assert res_any_quota_blocked.status == "timeout"

        # 7b. send_and_wait_reply(any) 保留：直回、权威 UID/@username、明确共享公告（且共享公告不触发配额冷却）
        bus_c03_any_pos = _YuejingFakeBus(tracker=tracker)
        bus_c03_any_pos.register_account(1, 1001, "susuyou01", "剑痴")

        def _on_send_c03_any_pos(b: _YuejingFakeBus, aid: int, mid: int, txt: str):
            if txt == ".直回":
                b.post_bot_message("剑痴 查访成功", reply_to_msg_id=mid)
            elif txt == ".权威提及":
                b.post_bot_message("@susuyou01 查访成功")
            elif txt == ".共享公告":
                b.post_bot_message("【越京夜行·闯宫】剑痴 领队进入四殿 本周次数已用完")

        bus_c03_any_pos.on_send = _on_send_c03_any_pos
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s: asyncio.sleep(0, result=bus_c03_any_pos.make_client(1)),
        )
        res_any_direct = await me.send_and_wait_reply(
            acc1,
            group,
            ".直回",
            bot_identifier="@xiuxian_bot",
            timeout_seconds=0.3,
            poll_interval_seconds=0.05,
            reply_match_mode="any",
            match_contains="查访成功",
            success_keywords=["查访成功"],
            own_account_names=own_names,
            own_account_identities=identities,
        )
        assert res_any_direct.success is True
        res_any_mention = await me.send_and_wait_reply(
            acc1,
            group,
            ".权威提及",
            bot_identifier="@xiuxian_bot",
            timeout_seconds=0.3,
            poll_interval_seconds=0.05,
            reply_match_mode="any",
            match_contains="查访成功",
            success_keywords=["查访成功"],
            own_account_names=own_names,
            own_account_identities=identities,
        )
        assert res_any_mention.success is True
        res_any_shared = await me.send_and_wait_reply(
            acc1,
            group,
            ".共享公告",
            bot_identifier="@xiuxian_bot",
            timeout_seconds=0.3,
            poll_interval_seconds=0.05,
            reply_match_mode="any",
            allow_broadcast_keywords=["【越京夜行·闯宫】"],
            success_keywords=["【越京夜行·闯宫】"],
            quota_exhausted_keywords=["本周次数已用完"],
            own_account_names=own_names,
            own_account_identities=identities,
        )
        assert res_any_shared.success is True and res_any_shared.status == "success"

        # 7c. 旧无碰撞路径（reply_match_mode="any" 无同名）100% 保留原有行为
        bus_c03_legacy = _YuejingFakeBus(tracker=tracker)
        bus_c03_legacy.register_account(3, 1003, "observer03", "观察者")
        bus_c03_legacy.on_send = lambda b, aid, mid, txt: b.post_bot_message("观察者 查访成功")
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s: asyncio.sleep(0, result=bus_c03_legacy.make_client(3)),
        )
        res_legacy_ok = await me.send_and_wait_reply(
            acc3,
            group,
            ".查访 集市",
            bot_identifier="@xiuxian_bot",
            timeout_seconds=0.3,
            poll_interval_seconds=0.05,
            reply_match_mode="any",
            match_contains="查访成功",
            success_keywords=["查访成功"],
            own_account_names={3: "观察者", 4: "散修无名"},
        )
        assert res_legacy_ok.success is True

        # 7d. wait_for_bot_message 拦截碰撞无归属广播（不再误当 shared_broadcast 命中正文或早停），保留直回/权威提及/无碰撞共享公告
        bus_c03_wait = _YuejingFakeBus(tracker=tracker)
        bus_c03_wait.register_account(1, 1001, "susuyou01", "剑痴")
        init_mid = bus_c03_wait.post_bot_message("基线消息")
        bus_c03_wait.post_bot_message("剑痴 查访成功")
        bus_c03_wait.post_bot_message("@剑痴 查访成功")
        bus_c03_wait.post_bot_message("@shellsa01 查访成功")
        bus_c03_wait.post_bot_message("剑痴 大获全胜")
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s: asyncio.sleep(0, result=bus_c03_wait.make_client(1)),
        )
        res_wait_blocked = await me.wait_for_bot_message(
            acc1,
            group,
            bot_identifier="@xiuxian_bot",
            duration_seconds=0.2,
            poll_interval_seconds=0.05,
            after_message_id=init_mid,
            match_contains="查访成功",
            keywords=["查访成功"],
            early_exit_keywords=["大获全胜"],
            own_account_names=own_names,
            own_account_identities=identities,
            on_timeout="fail",
        )
        assert res_wait_blocked.status == "timeout"

        # wait_for_bot_message 正例 1：明确共享公告（不含碰撞名）正常匹配
        bus_c03_wait.post_bot_message("【越京夜行·闯宫】王宫四殿各有一名血侍：青纹（木）")
        res_wait_shared = await me.wait_for_bot_message(
            acc1,
            group,
            bot_identifier="@xiuxian_bot",
            duration_seconds=0.3,
            poll_interval_seconds=0.05,
            after_message_id=init_mid,
            keywords=["【越京夜行·闯宫】"],
            own_account_names=own_names,
            own_account_identities=identities,
            on_timeout="fail",
        )
        assert res_wait_shared.success is True

        # wait_for_bot_message 正例 2：权威 @susuyou01 与本方直回均正常匹配
        bus_c03_wait2 = _YuejingFakeBus(tracker=tracker)
        bus_c03_wait2.register_account(1, 1001, "susuyou01", "剑痴")
        w2_init = bus_c03_wait2.post_bot_message("基线")
        bus_c03_wait2.post_bot_message("@susuyou01 查访成功")
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s: asyncio.sleep(0, result=bus_c03_wait2.make_client(1)),
        )
        res_wait_auth = await me.wait_for_bot_message(
            acc1,
            group,
            bot_identifier="@xiuxian_bot",
            duration_seconds=0.3,
            poll_interval_seconds=0.05,
            after_message_id=w2_init,
            match_contains="查访成功",
            keywords=["查访成功"],
            own_account_names=own_names,
            own_account_identities=identities,
            on_timeout="fail",
        )
        assert res_wait_auth.success is True

        bus_c03_wait3 = _YuejingFakeBus(tracker=tracker)
        bus_c03_wait3.register_account(1, 1001, "susuyou01", "剑痴")
        w3_init = bus_c03_wait3.post_bot_message("基线")
        bus_c03_wait3.post_bot_message("剑痴 查访成功", reply_to_msg_id=555)
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s: asyncio.sleep(0, result=bus_c03_wait3.make_client(1)),
        )
        res_wait_direct = await me.wait_for_bot_message(
            acc1,
            group,
            bot_identifier="@xiuxian_bot",
            duration_seconds=0.3,
            poll_interval_seconds=0.05,
            after_message_id=w3_init,
            own_sent_msg_ids={555},
            match_contains="查访成功",
            keywords=["查访成功"],
            own_account_names=own_names,
            own_account_identities=identities,
            on_timeout="fail",
        )
        assert res_wait_direct.success is True

        # ---- 8（CR-C05）：区分船号等非碰撞业务归属标记与碰撞昵称，恢复无碰撞原标记契约且保持 P1 独立裁决 ----
        non_collided_names = {3: "观察者", 4: "散修无名"}
        non_collided_identities = {
            3: {"name": "观察者", "usernames": {"observer03"}, "user_id": 1003, "extra_handles": set(), "display_names": {"观察者"}},
            4: {"name": "散修无名", "usernames": {"teammate04"}, "user_id": 1004, "extra_handles": set(), "display_names": {"散修无名"}},
        }

        # 8a. 无碰撞船号剧本 wait(ownership_match="青舟号")：「【赤舟号】@observer03 航程结束」绝不误早停；「【青舟号】@teammate04 航程结束」绝不丢弃
        bus_boat_nc = _YuejingFakeBus(tracker=tracker)
        bus_boat_nc.register_account(3, 1003, "observer03", "观察者")
        b_nc_init = bus_boat_nc.post_bot_message("航行基线")
        bus_boat_nc.post_bot_message("【赤舟号】@observer03 航程结束")
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s: asyncio.sleep(0, result=bus_boat_nc.make_client(3)),
        )
        res_wrong_boat = await me.wait_for_bot_message(
            acc3,
            group,
            bot_identifier="@xiuxian_bot",
            duration_seconds=0.2,
            poll_interval_seconds=0.05,
            after_message_id=b_nc_init,
            ownership_match="青舟号",
            keywords=["第1日"],
            early_exit_keywords=["航程结束"],
            early_exit_require_ownership=True,
            own_account_names=non_collided_names,
            own_account_identities=non_collided_identities,
            on_timeout="fail",
        )
        assert res_wrong_boat.status == "timeout"

        bus_boat_nc.post_bot_message("【青舟号】@teammate04 航程结束")
        res_right_boat = await me.wait_for_bot_message(
            acc3,
            group,
            bot_identifier="@xiuxian_bot",
            duration_seconds=0.3,
            poll_interval_seconds=0.05,
            after_message_id=b_nc_init,
            ownership_match="青舟号",
            keywords=["第1日"],
            early_exit_keywords=["航程结束"],
            early_exit_require_ownership=True,
            own_account_names=non_collided_names,
            own_account_identities=non_collided_identities,
            on_timeout="fail",
        )
        assert res_right_boat.success is True and res_right_boat.status == "early_exit"

        # 8b. P1 独立裁决：即便船号是「赤舟号」，点名 @observer03 的 P1 反挂机仍独立检出并归因 acc3
        bus_boat_p1 = _YuejingFakeBus(tracker=tracker)
        bus_boat_p1.register_account(3, 1003, "observer03", "观察者")
        bp1_init = bus_boat_p1.post_bot_message("航行基线")
        bus_boat_p1.post_bot_message("【赤舟号】@observer03 请立即 .自证")
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s: asyncio.sleep(0, result=bus_boat_p1.make_client(3)),
        )
        res_boat_p1 = await me.wait_for_bot_message(
            acc3,
            group,
            bot_identifier="@xiuxian_bot",
            duration_seconds=0.3,
            poll_interval_seconds=0.05,
            after_message_id=bp1_init,
            ownership_match="青舟号",
            keywords=["第1日"],
            human_verify_keywords=["自证"],
            own_account_names=non_collided_names,
            own_account_identities=non_collided_identities,
            on_timeout="fail",
        )
        assert res_boat_p1.status == "human_verify" and res_boat_p1.human_verify_account_id == 3

        # 8c. 同局存在同名「剑痴」但使用非碰撞船号 ownership_match="青舟号"：wait 与 send(any) 均严格按船号标记判定
        bus_boat_col = _YuejingFakeBus(tracker=tracker)
        bus_boat_col.register_account(1, 1001, "susuyou01", "剑痴")
        bc_init = bus_boat_col.post_bot_message("航行基线")
        bus_boat_col.post_bot_message("【赤舟号】@susuyou01 航程结束")
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s: asyncio.sleep(0, result=bus_boat_col.make_client(1)),
        )
        res_col_wrong_boat = await me.wait_for_bot_message(
            acc1,
            group,
            bot_identifier="@xiuxian_bot",
            duration_seconds=0.2,
            poll_interval_seconds=0.05,
            after_message_id=bc_init,
            ownership_match="青舟号",
            keywords=["第1日"],
            early_exit_keywords=["航程结束"],
            early_exit_require_ownership=True,
            own_account_names=own_names,
            own_account_identities=identities,
            on_timeout="fail",
        )
        assert res_col_wrong_boat.status == "timeout"

        bus_boat_col.post_bot_message("【青舟号】@shellsa01 航程结束")
        res_col_right_boat = await me.wait_for_bot_message(
            acc1,
            group,
            bot_identifier="@xiuxian_bot",
            duration_seconds=0.3,
            poll_interval_seconds=0.05,
            after_message_id=bc_init,
            ownership_match="青舟号",
            keywords=["第1日"],
            early_exit_keywords=["航程结束"],
            early_exit_require_ownership=True,
            own_account_names=own_names,
            own_account_identities=identities,
            on_timeout="fail",
        )
        assert res_col_right_boat.success is True and res_col_right_boat.status == "early_exit"

        # 同名团队 + send_and_wait_reply(any, ownership_match="青舟号")
        bus_boat_any = _YuejingFakeBus(tracker=tracker)
        bus_boat_any.register_account(1, 1001, "susuyou01", "剑痴")
        bus_boat_any.on_send = lambda b, aid, mid, txt: (
            b.post_bot_message("【赤舟号】@susuyou01 航程结束")
            if txt == ".错船"
            else b.post_bot_message("【青舟号】@shellsa01 航程结束")
        )
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s: asyncio.sleep(0, result=bus_boat_any.make_client(1)),
        )
        res_any_wrong_boat = await me.send_and_wait_reply(
            acc1,
            group,
            ".错船",
            bot_identifier="@xiuxian_bot",
            timeout_seconds=0.2,
            poll_interval_seconds=0.05,
            reply_match_mode="any",
            ownership_match="青舟号",
            success_keywords=["航程结束"],
            own_account_names=own_names,
            own_account_identities=identities,
        )
        assert res_any_wrong_boat.status == "timeout"
        res_any_right_boat = await me.send_and_wait_reply(
            acc1,
            group,
            ".对船",
            bot_identifier="@xiuxian_bot",
            timeout_seconds=0.3,
            poll_interval_seconds=0.05,
            reply_match_mode="any",
            ownership_match="青舟号",
            success_keywords=["航程结束"],
            own_account_names=own_names,
            own_account_identities=identities,
        )
        assert res_any_right_boat.success is True

        # 8d. wait(ownership_match="剑痴") 为碰撞昵称时：纯文本/他号拦截，直回与权威 @susuyou01 放行
        bus_own_col = _YuejingFakeBus(tracker=tracker)
        bus_own_col.register_account(1, 1001, "susuyou01", "剑痴")
        oc_init = bus_own_col.post_bot_message("基线")
        bus_own_col.post_bot_message("剑痴 查访成功")
        bus_own_col.post_bot_message("@剑痴 查访成功")
        bus_own_col.post_bot_message("@shellsa01 查访成功")
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s: asyncio.sleep(0, result=bus_own_col.make_client(1)),
        )
        res_oc_blocked = await me.wait_for_bot_message(
            acc1,
            group,
            bot_identifier="@xiuxian_bot",
            duration_seconds=0.2,
            poll_interval_seconds=0.05,
            after_message_id=oc_init,
            ownership_match="剑痴",
            keywords=["查访成功"],
            own_account_names=own_names,
            own_account_identities=identities,
            on_timeout="fail",
        )
        assert res_oc_blocked.status == "timeout"

        bus_own_col.post_bot_message("@susuyou01 查访成功")
        res_oc_auth = await me.wait_for_bot_message(
            acc1,
            group,
            bot_identifier="@xiuxian_bot",
            duration_seconds=0.3,
            poll_interval_seconds=0.05,
            after_message_id=oc_init,
            ownership_match="剑痴",
            keywords=["查访成功"],
            own_account_names=own_names,
            own_account_identities=identities,
            on_timeout="fail",
        )
        assert res_oc_auth.success is True

        bus_own_col_dir = _YuejingFakeBus(tracker=tracker)
        bus_own_col_dir.register_account(1, 1001, "susuyou01", "剑痴")
        ocd_init = bus_own_col_dir.post_bot_message("基线")
        bus_own_col_dir.post_bot_message("剑痴 查访成功", reply_to_msg_id=777)
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s: asyncio.sleep(0, result=bus_own_col_dir.make_client(1)),
        )
        res_oc_direct = await me.wait_for_bot_message(
            acc1,
            group,
            bot_identifier="@xiuxian_bot",
            duration_seconds=0.3,
            poll_interval_seconds=0.05,
            after_message_id=ocd_init,
            own_sent_msg_ids={777},
            ownership_match="剑痴",
            keywords=["查访成功"],
            own_account_names=own_names,
            own_account_identities=identities,
            on_timeout="fail",
        )
        assert res_oc_direct.success is True
    finally:
        await engine.dispose()


# ============================================================================
# AC09: 实际导入 5 人 dungeon_yuejing_night 滑窗限流容量预检与真实 RateLimiter 核验
# ============================================================================


@pytest.mark.asyncio
async def test_ac09_capacity_precheck_imported_5player_template_and_real_rate_limiter(monkeypatch):
    engine, factory = await _make_db()
    try:
        bundle = CommandSetBundle.model_validate(_load_yuejing_bundle_dict())
        async with factory() as db:
            await CommandSetService.import_bundle(db, owner_user_id=1, bundle=bundle, dry_run=False)
            await db.commit()
            pb = await PlaybookService.get_by_code(db, 1, "dungeon_yuejing_night")
            assert pb is not None
            roles = json.loads(pb.roles_json)
            steps = json.loads(pb.steps_json)
            vars_map = json.loads(pb.vars_json)

        # 1. 默认 5/60s 必须判定不足并给出准确建议阈值（全队 sequential 5人满局峰值 ~50-51 条）
        cap_low = PlaybookService.estimate_rate_capacity(
            roles,
            steps,
            vars_map=vars_map,
            rate_limit_enabled=True,
            group_rate_limit=5,
            global_rate_limit=50,
            account_rate_limit=20,
            rate_window_seconds=60,
        )
        assert cap_low.is_sufficient is False
        assert cap_low.estimated_peak_group_messages is not None
        assert cap_low.estimated_peak_group_messages >= 45
        assert cap_low.suggested_min_group_limit == cap_low.estimated_peak_group_messages

        # 2. 充足限流下判定通过
        cap_ok = PlaybookService.estimate_rate_capacity(
            roles,
            steps,
            vars_map=vars_map,
            rate_limit_enabled=True,
            group_rate_limit=60,
            global_rate_limit=60,
            account_rate_limit=20,
            rate_window_seconds=60,
        )
        assert cap_ok.is_sufficient is True
        assert cap_ok.warning is None

        # 3. 真实 RateLimiter.check_all_detailed 对齐 Lua ZREMRANGEBYSCORE 滑动窗口核验
        class _FakeSlidingRedis:
            def __init__(self):
                self.zsets: dict[str, list[tuple[float, str]]] = {}

            async def eval(self, _script, numkeys, *args):
                keys = list(args[:numkeys])
                argv = list(args[numkeys:])
                limits = [int(argv[0]), int(argv[1]), int(argv[2])]
                window = float(argv[3])
                now = float(argv[4])
                member = str(argv[5])
                blocked = 0
                for i in range(3):
                    lim = limits[i]
                    if lim > 0:
                        entries = [
                            (ts, m) for ts, m in self.zsets.get(keys[i], []) if ts > now - window
                        ]
                        self.zsets[keys[i]] = entries
                        if blocked == 0 and len(entries) >= lim:
                            blocked = i + 1
                if blocked > 0:
                    return blocked
                for i in range(3):
                    if limits[i] > 0:
                        self.zsets.setdefault(keys[i], []).append((now, member))
                return 0

        fake_now = {"t": 1000.0}
        monkeypatch.setattr(rl_module.time, "time", lambda: fake_now["t"])
        cfg = get_settings()

        # 5/60s 拦截第 6 条
        monkeypatch.setattr(cfg, "GROUP_RATE_LIMIT", 5)
        monkeypatch.setattr(cfg, "GLOBAL_RATE_LIMIT", 50)
        monkeypatch.setattr(cfg, "ACCOUNT_RATE_LIMIT", 20)
        monkeypatch.setattr(cfg, "RATE_WINDOW_SECONDS", 60)
        monkeypatch.setattr(rl_module, "redis", _FakeSlidingRedis())
        rl = RateLimiter()
        for idx in range(5):
            fake_now["t"] = 1000.0 + idx * 1.5
            r = await rl.check_all_detailed(account_id=(idx % 5) + 1, group_id=1)
            assert r["allowed"] is True
        fake_now["t"] = 1000.0 + 5 * 1.5
        r_block = await rl.check_all_detailed(account_id=1, group_id=1)
        assert r_block["allowed"] is False
        assert r_block["level"] == "group"

        # 60/60s 放行全部 51 条
        monkeypatch.setattr(cfg, "GROUP_RATE_LIMIT", 60)
        monkeypatch.setattr(cfg, "GLOBAL_RATE_LIMIT", 60)
        monkeypatch.setattr(rl_module, "redis", _FakeSlidingRedis())
        for idx in range(51):
            fake_now["t"] = 2000.0 + idx * 1.5
            r = await rl.check_all_detailed(account_id=(idx % 5) + 1, group_id=1)
            assert r["allowed"] is True
    finally:
        await engine.dispose()


# ============================================================================
# 真实群聊 Bot 原文回归：5人自动入城 / 3轮查访 / 分兵迎战 / 教主回合 / 30s 超时
# ============================================================================


@pytest.mark.asyncio
async def test_yuejing_real_bot_wording_and_timeout_regression(monkeypatch):
    """对齐真实群聊截图与录屏原文，回归 5 人自动入城、3 人入城防旧消息串读、3 轮查访、分兵迎战、教主 5 回合及 6 处 30s 超时。"""
    engine, raw_factory = await _make_db()
    tracker = _TrackingSessionFactory(raw_factory)
    _patch_fast_runtime(monkeypatch)
    try:
        bundle_dict = _load_yuejing_bundle_dict()
        assert "真凰符" not in json.dumps(bundle_dict, ensure_ascii=False)

        # 1. 静态核验 6 个 send_command 的 wait_reply.timeout_seconds 均为 30，且 members_join/enter_city 不保留旧回复
        raw_steps = bundle_dict["playbooks"][0]["steps"]
        flat_steps: dict[str, dict[str, Any]] = {}

        def _collect(step_list: list[dict[str, Any]]) -> None:
            for item in step_list:
                flat_steps[item["id"]] = item
                if item.get("type") == "loop" and isinstance(item.get("steps"), list):
                    _collect(item["steps"])

        _collect(raw_steps)
        expected_timeout_steps = [
            "open_gather",
            "members_join",
            "enter_city",
            "send_visit",
            "send_palace_challenge",
            "send_boss_action",
        ]
        for sid in expected_timeout_steps:
            assert flat_steps[sid]["wait_reply"]["timeout_seconds"] == 30
        assert flat_steps["members_join"]["wait_reply"].get("keep_reply_for_wait") is True
        assert flat_steps["enter_city"]["wait_reply"].get("keep_reply_for_wait") is True
        assert flat_steps["wait_visit_ready"].get("when") is None
        assert flat_steps["wait_visit_settle"].get("required_vars") == ["visit_settled"]

        # 2. 导入模板并准备 5 名不同五行账号
        elements_by_id = {1: "金", 2: "土", 3: "木", 4: "水", 5: "土"}
        async with raw_factory() as db:
            for aid in range(1, 6):
                db.add(
                    Account(
                        id=aid,
                        owner_user_id=1,
                        name=f"实机道友{aid}",
                        session_data=f"real_yj_s{aid}",
                        is_active=True,
                        status=AccountStatus.ACTIVE,
                        tags_json='["大号"]' if aid == 1 else '["副本小号"]',
                        custom_vars_json=json.dumps({"elements": elements_by_id[aid]}, ensure_ascii=False),
                    )
                )
            await db.commit()

            bundle = CommandSetBundle.model_validate(bundle_dict)
            await CommandSetService.import_bundle(db, owner_user_id=1, bundle=bundle, dry_run=False)
            await db.commit()
            pb = await PlaybookService.get_by_code(db, 1, "dungeon_yuejing_night")
            assert pb is not None
            pb.steps_json = json.dumps(
                _shorten_step_delays(json.loads(pb.steps_json)), ensure_ascii=False
            )
            await db.commit()
            pb_id = pb.id

        sess_map = {f"real_yj_s{i}": i for i in range(1, 6)}

        # ---- 场景 1：5 人满员自动入城（仅使用真实 Bot 原文，不含旧测试兼容词）----
        bus_5 = _YuejingFakeBus(tracker=tracker)
        for aid in range(1, 6):
            bus_5.register_account(
                aid, 8100 + aid, "leader01" if aid == 1 else f"member0{aid}", f"实机道友{aid}"
            )

        state_5 = {"joins": 0, "visit_round": 1, "visit_votes": 0, "palace_hits": 0, "boss_round": 1, "boss_hits": 0}
        omens_5 = [
            OMEN_1_BLOOD_WALL,
            OMEN_3_CLAW_CROUCH,
            OMEN_5_DRAIN_POOL,
            OMEN_2_BLOOD_COCOON,
            OMEN_4_CLAW_SHADOW,
        ]

        def _on_send_real_5(b: _YuejingFakeBus, aid: int, mid: int, text: str):
            b.post_outsider_message(".打坐")
            if text == ".夜探越京":
                b.post_bot_message(OPEN_GATHER_RULE_REPLY, reply_to_msg_id=mid)
            elif text == ".同往":
                state_5["joins"] += 1
                if state_5["joins"] < 4:
                    b.post_bot_message(
                        f"@member0{aid} 加入越京夜行（{state_5['joins'] + 1}/5）",
                        reply_to_msg_id=mid,
                    )
                else:
                    b.post_bot_message(
                        "@member05 加入越京夜行（5/5），满 5 人将进入 25 秒确认倒计时！",
                        reply_to_msg_id=mid,
                    )
                    # 真实 5 人自动入城原文（不含旧模板的「潜入越京」「第1轮」「【越京夜行·查访】」）
                    b.post_bot_message(
                        "【越京夜行】夜色里，@leader01 @member02 @member03 @member04 @member05 潜入越国京城。"
                        "城门戒备森严，众人分头暗探。\n"
                        "第 1/3 轮查访：.查访 地点（60 秒，1.秦府夜宴 2.散修集市 3.城南道观 4.小王爷府）"
                    )
            elif text.startswith(".查访 "):
                state_5["visit_votes"] += 1
                r = state_5["visit_round"]
                loc_names = {1: "散修集市", 2: "小王爷府", 3: "秦府夜宴"}
                if state_5["visit_votes"] < 5:
                    # 仅返回「记下了」与「人已选」，校验新增关键词生效
                    b.post_bot_message(
                        f"记下了：地点已定（{state_5['visit_votes']}/5 人已选）。",
                        reply_to_msg_id=mid,
                    )
                else:
                    state_5["visit_votes"] = 0
                    state_5["visit_round"] += 1
                    if r == 1:
                        # 真实群聊截图原文（不含「查访结果」「第2轮」）
                        b.post_bot_message(
                            "记下了：散修集市（5/5 人已选）。\n"
                            "【越京夜行·查访】散修集市：打听到四血侍动向（看清四血侍的五行，惊动 +10）\n"
                            "第 2/3 轮：.查访 秦府夜宴 城南道观 小王爷府。惊动 30。",
                            reply_to_msg_id=mid,
                        )
                    elif r == 2:
                        b.post_bot_message(
                            "记下了：小王爷府（5/5 人已选）。\n"
                            "【越京夜行·查访】小王爷府：截获血煞密函（惊动 +10）\n"
                            "第 3/3 轮：.查访 秦府夜宴 城南道观。惊动 40。",
                            reply_to_msg_id=mid,
                        )
                    else:
                        b.post_bot_message(
                            f"记下了：{loc_names[r]}（5/5 人已选）。\n"
                            "【越京夜行·查访】秦府夜宴：借夜宴掩护潜入王宫（惊动 -15）\n"
                            "【越京夜行·闯宫】王宫四殿各有一名血侍：青纹（木） 铁罗（水） 冰妖（土） 叶蛇（火）",
                            reply_to_msg_id=mid,
                        )
            elif text.startswith(".迎战 "):
                state_5["palace_hits"] += 1
                if state_5["palace_hits"] < 5:
                    # 真实「分兵：」回复（不含「迎战」「击退」「镇压」）
                    b.post_bot_message(
                        "分兵：青纹：@leader01 铁罗：@member02 冰妖：@member03 叶蛇：@member04",
                        reply_to_msg_id=mid,
                    )
                else:
                    # 末位附带【越京夜行·四殿战报】与【越京夜行·教主】及「第 1/5 回合」
                    b.post_bot_message(
                        "分兵：青纹：@leader01 @member05 铁罗：@member02 冰妖：@member03 叶蛇：@member04\n"
                        "【越京夜行·四殿战报】四殿同时告破，直逼血祭大殿！\n"
                        f"【越京夜行·教主】第 1/5 回合：{omens_5[0]}",
                        reply_to_msg_id=mid,
                    )
            elif text in (".破幕", ".闪身", ".强攻"):
                state_5["boss_hits"] += 1
                if state_5["boss_hits"] < 5:
                    # 仅含「记下了」「人已选」，不含动作词与旧词「已出招」
                    b.post_bot_message(
                        f"记下了：出手已定（{state_5['boss_hits']}/5 人已选）。",
                        reply_to_msg_id=mid,
                    )
                else:
                    br = state_5["boss_round"]
                    state_5["boss_hits"] = 0
                    state_5["boss_round"] += 1
                    if br < 5:
                        # 真实标题【越京夜行·第 N 回合】与「第 N+1/5 回合」（不含【越京夜行·黑煞教主】与「第2回合」）
                        b.post_bot_message(
                            f"记下了：出手已定（5/5 人已选）。\n"
                            f"【越京夜行·第 {br} 回合】众人合力压制血煞！\n"
                            f"第 {br + 1}/5 回合：{omens_5[br]}",
                            reply_to_msg_id=mid,
                        )
                    else:
                        b.post_bot_message(
                            "记下了：出手已定（5/5 人已选）。\n"
                            "【越京夜行·第 5 回合】血阵崩碎！\n"
                            "【越京夜行·战果】大获全胜！（本周 1/2）",
                            reply_to_msg_id=mid,
                        )

        bus_5.on_send = _on_send_real_5
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s: asyncio.sleep(0, result=bus_5.make_client(sess_map[s])),
        )

        run_5 = await PlaybookExecutor().trigger_run(
            pb_id, 1, tracker, ignore_quota_check=True, wait_completion=True
        )
        assert run_5 is not None and run_5.status == PlaybookRunStatus.COMPLETED
        sent_5 = [(aid, txt) for aid, _mid, txt in bus_5.sent_log]
        assert len(sent_5) == 50
        assert all(".入城" not in txt for _, txt in sent_5)
        assert all("真凰符" not in txt for _, txt in sent_5)
        assert [(aid, txt) for aid, txt in sent_5 if txt.startswith(".查访 ")] == (
            [(aid, ".查访 集市") for aid in range(1, 6)]
            + [(aid, ".查访 小王爷府") for aid in range(1, 6)]
            + [(aid, ".查访 秦府") for aid in range(1, 6)]
        )
        assert [(aid, txt) for aid, txt in sent_5 if txt.startswith(".迎战 ")] == [
            (1, ".迎战 青纹"),
            (2, ".迎战 铁罗"),
            (3, ".迎战 冰妖"),
            (4, ".迎战 叶蛇"),
            (5, ".迎战 青纹"),
        ]
        assert [(aid, txt) for aid, txt in sent_5 if txt in (".破幕", ".闪身", ".强攻")] == [
            (aid, cmd)
            for cmd in (".破幕", ".闪身", ".强攻", ".破幕", ".闪身")
            for aid in range(1, 6)
        ]

        # ---- 场景 2（R1）：3 人手动 .入城收到无引用、无 @ 的旧版入城裸广播，延迟首轮结算，断言结算前不提前发第二轮 ----
        async with raw_factory() as db:
            for aid in (4, 5):
                acc = await db.get(Account, aid)
                acc.is_active = False
            await db.commit()

        bus_3 = _YuejingFakeBus(tracker=tracker)
        for aid in range(1, 4):
            bus_3.register_account(
                aid, 8100 + aid, "leader01" if aid == 1 else f"member0{aid}", f"实机道友{aid}"
            )

        state_3 = {
            "visit_round": 1,
            "visit_votes": 0,
            "pending_visit_broadcast": None,
            "pending_polls_left": 0,
            "settled_rounds": set(),
            "palace_hits": 0,
            "boss_hits": 0,
        }

        def _on_send_real_3(b: _YuejingFakeBus, aid: int, mid: int, text: str):
            if text == ".夜探越京":
                b.post_bot_message(OPEN_GATHER_RULE_REPLY, reply_to_msg_id=mid)
            elif text == ".同往":
                b.post_bot_message(f"@member0{aid} 加入越京夜行", reply_to_msg_id=mid)
            elif text == ".入城":
                # 无 reply_to、无 @ 的旧版入城裸广播（触发 matched_via_broadcast=True），验证 wait_visit_ready 显式消费且首轮 wait_visit_settle 不误吞
                b.post_bot_message("【越京夜行·查访】入城成功，第1轮查访开始！")
            elif text.startswith(".查访 "):
                if text == ".查访 小王爷府":
                    assert 1 in state_3["settled_rounds"], "首轮查访结算广播未发出前不得提前发送第 2 轮查访"
                elif text == ".查访 秦府":
                    assert 2 in state_3["settled_rounds"], "第 2 轮查访结算广播未发出前不得提前发送第 3 轮查访"
                state_3["visit_votes"] += 1
                b.post_bot_message(
                    f"记下了：地点已定（{state_3['visit_votes']}/3 人已选）。",
                    reply_to_msg_id=mid,
                )
                if state_3["visit_votes"] == 3:
                    r = state_3["visit_round"]
                    state_3["visit_votes"] = 0
                    state_3["visit_round"] += 1
                    # 刻意延迟到 wait_visit_settle 多次轮询后才广播真实结算，若旧版入城裸广播未被消费或被误匹配则会在发送第 2 轮时立即断言失败
                    state_3["pending_polls_left"] = 2
                    if r == 1:
                        state_3["pending_visit_broadcast"] = (
                            1,
                            "【越京夜行·查访】散修集市：探明四血侍五行（惊动 +10）\n"
                            "第 2/3 轮：.查访 秦府夜宴 城南道观 小王爷府。惊动 30。",
                        )
                    elif r == 2:
                        state_3["pending_visit_broadcast"] = (
                            2,
                            "【越京夜行·查访】小王爷府：探明教主布局（惊动 +10）\n"
                            "第 3/3 轮：.查访 秦府夜宴 城南道观。惊动 40。",
                        )
                    else:
                        state_3["pending_visit_broadcast"] = (
                            3,
                            "【越京夜行·查访】秦府夜宴：惊动 -15\n"
                            "【越京夜行·闯宫】王宫四殿各有一名血侍：青纹（木） 铁罗（水） 冰妖（土） 叶蛇（火）",
                        )
            elif text.startswith(".迎战 "):
                state_3["palace_hits"] += 1
                b.post_bot_message(
                    "分兵：青纹：@leader01 铁罗：@member02 冰妖：@member03",
                    reply_to_msg_id=mid,
                )
                if state_3["palace_hits"] == 3:
                    b.post_bot_message(
                        "【越京夜行·四殿战报】三殿告破！\n"
                        f"【越京夜行·教主】第 1/5 回合：{OMEN_6_DRAIN_SILK}"
                    )
            elif text in (".破幕", ".闪身", ".强攻"):
                state_3["boss_hits"] += 1
                b.post_bot_message(
                    f"记下了：出手已定（{state_3['boss_hits']}/3 人已选）。",
                    reply_to_msg_id=mid,
                )
                if state_3["boss_hits"] == 3:
                    b.post_bot_message(
                        "【越京夜行·第 1 回合】一击制胜！\n"
                        "【越京夜行·战果】大获全胜！（本周 2/2）"
                    )

        def _on_get_real_3(b: _YuejingFakeBus, aid: int, min_id: int):
            pending = state_3.get("pending_visit_broadcast")
            if pending is not None and aid == 1:
                if state_3["pending_polls_left"] > 0:
                    state_3["pending_polls_left"] -= 1
                    return
                r_no, broadcast_txt = pending
                state_3["pending_visit_broadcast"] = None
                state_3["settled_rounds"].add(r_no)
                b.post_bot_message(broadcast_txt)

        bus_3.on_send = _on_send_real_3
        bus_3.on_get_messages = _on_get_real_3
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s: asyncio.sleep(0, result=bus_3.make_client(sess_map[s])),
        )

        run_3 = await PlaybookExecutor().trigger_run(
            pb_id, 1, tracker, ignore_quota_check=True, wait_completion=True
        )
        assert run_3 is not None and run_3.status == PlaybookRunStatus.COMPLETED
        assert state_3["pending_visit_broadcast"] is None
        assert state_3["settled_rounds"] == {1, 2, 3}

        # 核验 wait_visit_ready 消费了入城裸广播，且 3 轮 wait_visit_settle 依次命中 第 2/3 轮 -> 第 3/3 轮 -> 【越京夜行·闯宫】
        async with raw_factory() as db:
            ready_steps_3 = list(
                (
                    await db.execute(
                        select(PlaybookRunStep).where(
                            PlaybookRunStep.run_id == run_3.id,
                            PlaybookRunStep.step_id == "wait_visit_ready",
                        )
                    )
                )
                .scalars()
                .all()
            )
            settle_steps = list(
                (
                    await db.execute(
                        select(PlaybookRunStep)
                        .where(
                            PlaybookRunStep.run_id == run_3.id,
                            PlaybookRunStep.step_id.like("%wait_visit_settle%"),
                        )
                        .order_by(PlaybookRunStep.id.asc())
                    )
                )
                .scalars()
                .all()
            )
        assert len(ready_steps_3) == 1 and ready_steps_3[0].status == PlaybookStepStatus.SUCCESS
        assert "入城成功" in (ready_steps_3[0].bot_reply_text or "")
        assert len(settle_steps) == 3
        assert "第 2/3 轮" in (settle_steps[0].bot_reply_text or "")
        assert "入城成功" not in (settle_steps[0].bot_reply_text or "")
        assert "第1轮" not in (settle_steps[0].bot_reply_text or "")
        assert "第 3/3 轮" in (settle_steps[1].bot_reply_text or "")
        assert "【越京夜行·闯宫】" in (settle_steps[2].bot_reply_text or "")

        # ---- 场景 3（R1）：5 人 .同往末位直接收到无引用、无 @ 的旧版入城裸广播（跳过 .入城），延迟首轮结算不误吞 ----
        async with raw_factory() as db:
            for aid in (4, 5):
                acc = await db.get(Account, aid)
                acc.is_active = True
            await db.commit()

        bus_5_direct_bc = _YuejingFakeBus(tracker=tracker)
        for aid in range(1, 6):
            bus_5_direct_bc.register_account(
                aid, 8100 + aid, "leader01" if aid == 1 else f"member0{aid}", f"实机道友{aid}"
            )

        state_5b = {
            "joins": 0,
            "visit_round": 1,
            "visit_votes": 0,
            "pending_visit_broadcast": None,
            "pending_polls_left": 0,
            "settled_rounds": set(),
            "palace_hits": 0,
            "boss_hits": 0,
        }

        def _on_send_real_5b(b: _YuejingFakeBus, aid: int, mid: int, text: str):
            if text == ".夜探越京":
                b.post_bot_message(OPEN_GATHER_RULE_REPLY, reply_to_msg_id=mid)
            elif text == ".同往":
                state_5b["joins"] += 1
                if state_5b["joins"] < 4:
                    b.post_bot_message(f"@member0{aid} 加入越京夜行（{state_5b['joins'] + 1}/5）", reply_to_msg_id=mid)
                else:
                    # 末位队员直接收到无引用、无 @ 的旧版入城裸广播（不发倒计时，直接跳过 .入城）
                    b.post_bot_message("【越京夜行·查访】入城成功，第1轮查访开始！")
            elif text.startswith(".查访 "):
                if text == ".查访 小王爷府":
                    assert 1 in state_5b["settled_rounds"], "5人直入城裸广播下首轮结算前不得提前发第 2 轮"
                elif text == ".查访 秦府":
                    assert 2 in state_5b["settled_rounds"], "5人直入城裸广播下第 2 轮结算前不得提前发第 3 轮"
                state_5b["visit_votes"] += 1
                b.post_bot_message(
                    f"记下了：地点已定（{state_5b['visit_votes']}/5 人已选）。",
                    reply_to_msg_id=mid,
                )
                if state_5b["visit_votes"] == 5:
                    r = state_5b["visit_round"]
                    state_5b["visit_votes"] = 0
                    state_5b["visit_round"] += 1
                    state_5b["pending_polls_left"] = 2
                    if r == 1:
                        state_5b["pending_visit_broadcast"] = (
                            1,
                            "【越京夜行·查访】散修集市：探明四血侍五行（惊动 +10）\n"
                            "第 2/3 轮：.查访 秦府夜宴 城南道观 小王爷府。惊动 30。",
                        )
                    elif r == 2:
                        state_5b["pending_visit_broadcast"] = (
                            2,
                            "【越京夜行·查访】小王爷府：探明教主布局（惊动 +10）\n"
                            "第 3/3 轮：.查访 秦府夜宴 城南道观。惊动 40。",
                        )
                    else:
                        state_5b["pending_visit_broadcast"] = (
                            3,
                            "【越京夜行·查访】秦府夜宴：惊动 -15\n"
                            "【越京夜行·闯宫】王宫四殿各有一名血侍：青纹（木） 铁罗（水） 冰妖（土） 叶蛇（火）",
                        )
            elif text.startswith(".迎战 "):
                state_5b["palace_hits"] += 1
                b.post_bot_message(
                    "分兵：青纹：@leader01 铁罗：@member02 冰妖：@member03 叶蛇：@member04",
                    reply_to_msg_id=mid,
                )
                if state_5b["palace_hits"] == 5:
                    b.post_bot_message(
                        "【越京夜行·四殿战报】四殿全破！\n"
                        f"【越京夜行·教主】第 1/5 回合：{OMEN_1_BLOOD_WALL}"
                    )
            elif text in (".破幕", ".闪身", ".强攻"):
                state_5b["boss_hits"] += 1
                b.post_bot_message(
                    f"记下了：出手已定（{state_5b['boss_hits']}/5 人已选）。",
                    reply_to_msg_id=mid,
                )
                if state_5b["boss_hits"] == 5:
                    b.post_bot_message(
                        "【越京夜行·第 1 回合】一举破敌！\n"
                        "【越京夜行·战果】大获全胜！（本周 2/2）"
                    )

        def _on_get_real_5b(b: _YuejingFakeBus, aid: int, min_id: int):
            pending = state_5b.get("pending_visit_broadcast")
            if pending is not None and aid == 1:
                if state_5b["pending_polls_left"] > 0:
                    state_5b["pending_polls_left"] -= 1
                    return
                r_no, broadcast_txt = pending
                state_5b["pending_visit_broadcast"] = None
                state_5b["settled_rounds"].add(r_no)
                b.post_bot_message(broadcast_txt)

        bus_5_direct_bc.on_send = _on_send_real_5b
        bus_5_direct_bc.on_get_messages = _on_get_real_5b
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s: asyncio.sleep(0, result=bus_5_direct_bc.make_client(sess_map[s])),
        )

        run_5b = await PlaybookExecutor().trigger_run(
            pb_id, 1, tracker, ignore_quota_check=True, wait_completion=True
        )
        assert run_5b is not None and run_5b.status == PlaybookRunStatus.COMPLETED
        assert all(txt != ".入城" for _, _, txt in bus_5_direct_bc.sent_log)
        assert state_5b["pending_visit_broadcast"] is None
        assert state_5b["settled_rounds"] == {1, 2, 3}

        async with raw_factory() as db:
            settle_steps_5b = list(
                (
                    await db.execute(
                        select(PlaybookRunStep)
                        .where(
                            PlaybookRunStep.run_id == run_5b.id,
                            PlaybookRunStep.step_id.like("%wait_visit_settle%"),
                        )
                        .order_by(PlaybookRunStep.id.asc())
                    )
                )
                .scalars()
                .all()
            )
        assert len(settle_steps_5b) == 3
        assert "第 2/3 轮" in (settle_steps_5b[0].bot_reply_text or "")
        assert "入城成功" not in (settle_steps_5b[0].bot_reply_text or "")
        assert "第 3/3 轮" in (settle_steps_5b[1].bot_reply_text or "")
        assert "【越京夜行·闯宫】" in (settle_steps_5b[2].bot_reply_text or "")
    finally:
        await engine.dispose()
