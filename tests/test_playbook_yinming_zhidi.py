import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
import importlib
import json
from pathlib import Path
import re
from types import SimpleNamespace
from typing import Any, Optional

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from telethon.tl.types import PeerUser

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
from app.schemas.playbook import (
    BIND_GROUP_EXCLUSIVE_KEYS,
    SOLVE_PERMUTATION_EXCLUSIVE_KEYS,
    PlaybookCreate,
    PlaybookStepSchema,
)
from app.services.command_set_service import CommandSetService
from app.services.constraint_solver import solve_permutation_constraints
from app.services.playbook_quota import (
    compute_cooldown_until,
    get_playbook_quota_status,
)
from app.services.playbook_service import PlaybookService, _clean_step_dict
from app.services.regex_matcher import (
    batch_search_patterns_in_subprocess,
    evaluate_reply_text,
    finditer_single_group_in_subprocess,
)
from app.services.template_renderer import get_app_timezone
from app.workers.playbook_executor import PlaybookExecutor, PlaybookQuotaExceededError

me_module = importlib.import_module("app.services.message_engine")
pe_module = importlib.import_module("app.workers.playbook_executor")

REPO_ROOT = Path(__file__).resolve().parents[1]
TEMPLATE_PATH = REPO_ROOT / "docs" / "command-sets" / "fanren-xiuxian-template.v1.json"

# 实录截图原文（源自 docs/analysis/yinming-zhidi-dungeon-analysis.md）
REAL_OPEN_REPLY = (
    "【阴冥之地】@ccahen（本周 0/2）立在鬼雾边上，等一位同行者。"
    "2 分钟内发 .同入阴冥（元婴以上，另一主魂）。"
    "每主魂每周 2 次有奖（打满不可再入），进去后每一步的线索都公开在群里。"
)
REAL_JOIN_REPLY = "你一步踏进鬼雾（本周 1/2）。"
REAL_INTRO_BROADCAST_LEADER_SOUL = (
    "【阴冥之地】一阵鬼雾卷过，@ccahen（感魂）、@wanglaoban12139（辨路）不见了踪影。\n"
    "鬼雾翻涌，你们落在一片灰白的荒原上。体内法力像被抽干，储物袋怎么也打不开。\n"
    "每一步的线索都公开在群里：两人一起推出活路，再 .往 左/中/右。"
)
REAL_INTRO_BROADCAST_PARTNER_SOUL = (
    "【阴冥之地】一阵鬼雾卷过，@wanglaoban12139（感魂）、@ccahen（辨路）不见了踪影。\n"
    "鬼雾翻涌，你们落在一片灰白的荒原上。体内法力像被抽干，储物袋怎么也打不开。\n"
    "每一步的线索都公开在群里：两人一起推出活路，再 .往 左/中/右。"
)

REAL_MIST_PROMPTS = [
    (
        "【阴冥 第1/6步】灰雾沉沉压在荒原上，前方隐约分出三条小径。\n"
        "辨路者：死路不在左边。感魂者：阴魂不在左边。\n"
        "阳气 8/8 120 秒内 .往 左/中/右"
    ),
    (
        "【阴冥 第2/6步】远处的石碑在雾里若隐若现。\n"
        "辨路者：死路不在左边。感魂者：阴魂守在正中那条路上。\n"
        "阳气 8/8 120 秒内 .往 左/中/右"
    ),
    (
        "【阴冥 第3/6步】枯骨横陈在岔路口，风声如泣。\n"
        "辨路者：死路不在中边。感魂者：阴魂不在中边。\n"
        "阳气 8/8 120 秒内 .往 左/中/右"
    ),
    (
        "【阴冥 第4/6步】冷雾贴地而行，脚下碎石发出轻响。\n"
        "辨路者：死路不在中边。感魂者：阴魂不在中边。\n"
        "阳气 8/8 120 秒内 .往 左/中/右"
    ),
    (
        "【阴冥 第5/6步】雾中浮现三道幽影，各自指向一侧。\n"
        "辨路者：死路在阴魂的右手边。感魂者：阴魂守在正中那条路上。\n"
        "阳气 8/8 120 秒内 .往 左/中/右"
    ),
    (
        "【阴冥 第6/6步】最后一段荒原就在眼前，前方已隐约可见山影。\n"
        "辨路者：死路不在中边。感魂者：阴魂在两侧的某一条路上。\n"
        "阳气 8/8 120 秒内 .往 左/中/右"
    ),
]
REAL_MIST_EXPECTED_DIRS = ["左", "左", "中", "中", "左", "中"]

REAL_BOSS_PROMPTS = [
    (
        "【暴风山 第1/3招】温天仁出手了！破招口诀：沉肩→下压；扫腿→不动；虚晃→侧闪。\n"
        "辨路者看温天仁的起手，不是「沉肩」就是「扫腿」。\n"
        "阳气 8/8 感魂者 120 秒内 .应招 侧闪/下压/不动"
    ),
    (
        "【暴风山 第2/3招】温天仁出手了！破招口诀：沉肩→下压；扫腿→不动；虚晃→侧闪。\n"
        "辨路者看温天仁的起手，是「扫腿」。\n"
        "阳气 6/8 感魂者 120 秒内 .应招 侧闪/下压/不动"
    ),
    (
        "【暴风山 第3/3招】温天仁出手了！破招口诀：沉肩→下压；扫腿→不动；虚晃→侧闪。\n"
        "辨路者看温天仁的起手，是「沉肩」。\n"
        "阳气 6/8 感魂者 120 秒内 .应招 侧闪/下压/不动"
    ),
]
REAL_BOSS_EXPECTED_ACTIONS = [".应招 下压", ".应招 不动", ".应招 下压"]

REAL_SETTLE_BROADCAST = (
    "【走出阴冥】\n"
    "@ccahen 修为+35715 灵石+1912（本周 1/2） ✨【古修遗物】\n"
    "@wanglaoban12139 修为+185715 灵石+1912（本周 2/2）"
)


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
                name="修仙主群",
                chat_id="-100999001",
                is_active=True,
            )
        )
        db.add(
            Group(
                id=2,
                owner_user_id=1,
                name="修仙",
                chat_id="-100999002",
                is_active=True,
            )
        )
        await db.commit()
    return engine, session_factory


def _load_full_template_dict() -> dict[str, Any]:
    return json.loads(TEMPLATE_PATH.read_text(encoding="utf-8"))


def _load_yinming_playbook_dict() -> dict[str, Any]:
    raw = _load_full_template_dict()
    matched = [pb for pb in raw["playbooks"] if pb["code"] == "dungeon_yinming_zhidi"]
    assert len(matched) == 1
    return matched[0]


def _shorten_step_delays(steps: list[dict[str, Any]]) -> list[dict[str, Any]]:
    out = []
    for st in steps:
        copy = dict(st)
        if copy.get("delay_between_members"):
            copy["delay_between_members"] = [0.0, 0.0]
        if isinstance(copy.get("wait_reply"), dict):
            wr = dict(copy["wait_reply"])
            wr["poll_interval_seconds"] = 0.02
            wr["timeout_seconds"] = min(float(wr.get("timeout_seconds", 15)), 2.0)
            copy["wait_reply"] = wr
        if copy.get("type") == "wait":
            copy["poll_interval_seconds"] = 0.02
            copy["duration_seconds"] = min(float(copy.get("duration_seconds", 30)), 2.0)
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


class _YinmingFakeBus:
    """高保真 Telegram 群总线模拟器，断言零跨 I/O DB Session 持有。"""

    def __init__(
        self,
        *,
        bot_user_id: int = 99001,
        bot_username: str = "hantianzun_bot",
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
                return SimpleNamespace(id=-100999001, title="修仙")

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
                    id_set = (
                        {int(x) for x in ids}
                        if isinstance(ids, (list, tuple, set))
                        else {int(ids)}
                    )
                    return [self._to_msg_obj(m) for m in bus.messages if m["id"] in id_set]
                rows = [m for m in bus.messages if m["id"] > (min_id or 0)]
                if reverse:
                    rows = sorted(rows, key=lambda r: r["id"])[:limit]
                else:
                    rows = sorted(rows, key=lambda r: r["id"], reverse=True)[:limit]
                return [self._to_msg_obj(m) for m in rows]

        return _FakeClient()


# ==============================================================================
# V01: Schema、独占字段隔离、CR-01 自引用、loop 作用域与旧 5 类步骤零污染
# ==============================================================================


@pytest.mark.asyncio
async def test_schema_validation_exclusive_keys_and_legacy_zero_pollution():
    base_roles = {
        "leader": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1},
        "partner": {"selector": {"mode": "explicit", "account_ids": [2]}, "min_count": 1},
    }

    # 1. 旧 5 类步骤 model_dump 与 _clean_step_dict 零新字段污染
    legacy_steps = [
        {"id": "s_send", "type": "send_command", "target_role": "leader", "command": ".hi"},
        {"id": "s_wait", "type": "wait", "mode": "fixed", "duration_seconds": 1},
        {
            "id": "s_map",
            "type": "map_var",
            "source_var": "ctx.x",
            "target_var": "y",
            "rules": [{"match_type": "contains", "patterns": ["a"], "value": "b"}],
            "default_value": "c",
        },
        {
            "id": "s_assign",
            "type": "assign_targets",
            "target_role": "leader",
            "source_var": "ctx.raw",
            "target_extract_regex": r"(?P<target>\w+)\((?P<attr>\w+)\)",
            "account_attr_key": "attr",
            "counter_map": {"A": ["B"]},
            "output_var": "slot_x",
        },
        {
            "id": "s_loop",
            "type": "loop",
            "max_iterations": 2,
            "steps": [{"id": "sub_w", "type": "wait", "mode": "fixed", "duration_seconds": 1}],
        },
    ]
    all_new_keys = BIND_GROUP_EXCLUSIVE_KEYS | SOLVE_PERMUTATION_EXCLUSIVE_KEYS
    for raw_st in legacy_steps:
        parsed = PlaybookStepSchema.model_validate(raw_st)
        dumped = parsed.model_dump()
        cleaned = _clean_step_dict(dumped)
        for nk in all_new_keys:
            assert nk not in dumped, f"旧步骤 {raw_st['type']} model_dump 被污染: {nk}"
            assert nk not in cleaned, f"旧步骤 {raw_st['type']} _clean_step_dict 被污染: {nk}"

    # 2. 独占字段跨步误放（显式值与显式 None 均拒绝）
    bind_samples = {
        "extract_regex": r"(@\w+)",
        "match_mode": "username_or_name",
        "output_group": "g1",
        "min_matched": 1,
        "max_matched": 1,
        "fallback_policy": "fail",
    }
    solve_samples = {
        "slots": ["L", "R"],
        "entities": ["a", "b"],
        "query_entity": "a",
        "constraint_rules": [{"pattern": "x", "op": "at", "entity": "a", "slots": ["L"]}],
        "tie_breaker": "highest_frequency",
        "on_unsatisfiable": "use_default",
        "entity_costs": {"a": 0, "b": 1},
        "exclude_slots_var": "tried_slots",
    }
    for base in legacy_steps:
        for k, v in bind_samples.items():
            for bad_v in (v, None):
                bad = dict(base, **{k: bad_v})
                with pytest.raises(ValueError, match=k):
                    PlaybookStepSchema.model_validate(bad)
                with pytest.raises(ValueError, match=k):
                    PlaybookService.validate_playbook_config(
                        code="bad",
                        trigger_type="manual",
                        trigger_config="{}",
                        roles=base_roles,
                        steps=[bad],
                        on_failure_steps=[],
                    )
        for k, v in solve_samples.items():
            for bad_v in (v, None):
                bad = dict(base, **{k: bad_v})
                with pytest.raises(ValueError, match=k):
                    PlaybookStepSchema.model_validate(bad)
                with pytest.raises(ValueError, match=k):
                    PlaybookService.validate_playbook_config(
                        code="bad",
                        trigger_type="manual",
                        trigger_config="{}",
                        roles=base_roles,
                        steps=[bad],
                        on_failure_steps=[],
                    )


@pytest.mark.asyncio
async def test_schema_validation_bind_group_self_ref_scope_and_import():
    engine, factory = await _make_db()
    try:
        base_roles = {
            "leader": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1},
            "partner": {"selector": {"mode": "explicit", "account_ids": [2]}, "min_count": 1},
        }
        declare_party = {
            "id": "open_party",
            "type": "send_command",
            "target_role": "leader",
            "command": ".open",
            "save_success_accounts_to": "party",
        }

        # CR-01a: 未声明同名自引用拒绝
        self_ref_undeclared = {
            "id": "bg_self",
            "type": "bind_group",
            "target_group": "party",
            "source_var": "ctx.h",
            "output_group": "party",
        }
        with pytest.raises(ValueError, match="同名自引用"):
            PlaybookStepSchema.model_validate(self_ref_undeclared)
        with pytest.raises(ValueError, match="同名自引用"):
            PlaybookService.validate_playbook_config(
                code="bad",
                trigger_type="manual",
                trigger_config="{}",
                roles=base_roles,
                steps=[self_ref_undeclared],
                on_failure_steps=[],
            )

        # CR-01b: 前序已声明同名 target_group == output_group 自引用同样必须拒绝（含带空白规范化）
        self_ref_declared = {
            "id": "bg_self_decl",
            "type": "bind_group",
            "target_group": " party ",
            "source_var": "ctx.h",
            "output_group": "party",
        }
        with pytest.raises(ValueError, match="同名自引用"):
            PlaybookStepSchema.model_validate(self_ref_declared)
        with pytest.raises(ValueError, match="同名自引用"):
            PlaybookService.validate_playbook_config(
                code="bad",
                trigger_type="manual",
                trigger_config="{}",
                roles=base_roles,
                steps=[declare_party, self_ref_declared],
                on_failure_steps=[],
            )

        # CR-01b (CommandSet import 路径双验): Schema 校验与导入层均拦截已声明同名自引用
        with pytest.raises(ValueError, match="同名自引用"):
            CommandSetBundle.model_validate(
                {
                    "schema_version": "1.0",
                    "pack_name": "self-ref-check",
                    "defaults": {"group_name": "修仙主群", "bot_identifier": "@hantianzun_bot"},
                    "tasks": [],
                    "playbooks": [
                        {
                            "code": "bad_self_ref_pb",
                            "name": "bad",
                            "roles": base_roles,
                            "steps": [declare_party, self_ref_declared],
                        }
                    ],
                }
            )
        # 绕过 Schema 校验构造 model_construct 对象直通 CommandSetService.import_bundle，验证服务层同样拦住
        raw_bad_bundle = SimpleNamespace(
            schema_version="1.0",
            pack_name="self-ref-check",
            defaults=SimpleNamespace(
                group_id=None,
                group_name="修仙主群",
                bot_identifier="@hantianzun_bot",
                normalize_dot_prefix=True,
                human_verify_keywords=["自证", "验证码", "举报机器人"],
            ),
            tasks=[],
            playbooks=[
                SimpleNamespace(
                    code="bad_self_ref_pb",
                    name="bad",
                    description="",
                    group_id=None,
                    group_name="修仙主群",
                    bot_identifier="@hantianzun_bot",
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
                    human_verify_keywords=None,
                    vars={},
                    roles={
                        k: SimpleNamespace(model_dump=lambda v=v: v)
                        for k, v in base_roles.items()
                    },
                    steps=[
                        SimpleNamespace(model_dump=lambda: declare_party),
                        SimpleNamespace(model_dump=lambda: self_ref_declared),
                    ],
                    on_failure_steps=[],
                    output_template_mounts=[],
                )
            ],
        )
        async with factory() as db:
            with pytest.raises(Exception, match="同名自引用"):
                await CommandSetService.import_bundle(
                    db, owner_user_id=1, bundle=raw_bad_bundle, dry_run=True  # type: ignore[arg-type]
                )

        # CR-01c: 从异池（target_scope="all_roles"）更新外层已声明分组 party 允许
        PlaybookService.validate_playbook_config(
            code="ok_rebind_outer",
            trigger_type="manual",
            trigger_config="{}",
            roles=base_roles,
            steps=[
                declare_party,
                {
                    "id": "rebind_party",
                    "type": "bind_group",
                    "target_scope": "all_roles",
                    "source_var": "ctx.h",
                    "output_group": "party",
                },
                {
                    "id": "use_party",
                    "type": "send_command",
                    "target_group": "party",
                    "command": ".act",
                },
            ],
            on_failure_steps=[],
        )

        # D2a: on_failure_steps 禁入 bind_group
        with pytest.raises(ValueError, match="on_failure_steps"):
            PlaybookService.validate_playbook_config(
                code="bad_cleanup",
                trigger_type="manual",
                trigger_config="{}",
                roles=base_roles,
                steps=[declare_party],
                on_failure_steps=[
                    {
                        "id": "bg_clean",
                        "type": "bind_group",
                        "target_role": "leader",
                        "source_var": "ctx.h",
                        "output_group": "clean_g",
                    }
                ],
            )

        # D2b: loop 内由 bind_group 新声明的分组仅 loop 内可见，退出 loop 后不可见
        loop_with_bind = {
            "id": "lp",
            "type": "loop",
            "max_iterations": 2,
            "steps": [
                {
                    "id": "bg_in_loop",
                    "type": "bind_group",
                    "target_role": "leader",
                    "source_var": "ctx.h",
                    "output_group": "loop_only_g",
                },
                {
                    "id": "use_in_loop",
                    "type": "send_command",
                    "target_group": "loop_only_g",
                    "command": ".go",
                },
            ],
        }
        PlaybookService.validate_playbook_config(
            code="ok_loop_inner",
            trigger_type="manual",
            trigger_config="{}",
            roles=base_roles,
            steps=[loop_with_bind],
            on_failure_steps=[],
        )
        with pytest.raises(ValueError, match="loop_only_g"):
            PlaybookService.validate_playbook_config(
                code="bad_loop_leak",
                trigger_type="manual",
                trigger_config="{}",
                roles=base_roles,
                steps=[
                    loop_with_bind,
                    {
                        "id": "leak_outside",
                        "type": "send_command",
                        "target_group": "loop_only_g",
                        "command": ".leak",
                    },
                ],
                on_failure_steps=[],
            )

        # D2c: 旧 send_command 在 loop 内声明的分组仍对外层可见（100% 向后兼容）
        PlaybookService.validate_playbook_config(
            code="ok_legacy_send_loop",
            trigger_type="manual",
            trigger_config="{}",
            roles=base_roles,
            steps=[
                {
                    "id": "lp_legacy",
                    "type": "loop",
                    "max_iterations": 2,
                    "steps": [
                        {
                            "id": "s_decl",
                            "type": "send_command",
                            "target_role": "leader",
                            "command": ".join",
                            "save_success_accounts_to": "legacy_g",
                        }
                    ],
                },
                {
                    "id": "use_after_loop",
                    "type": "send_command",
                    "target_group": "legacy_g",
                    "command": ".after",
                },
            ],
            on_failure_steps=[],
        )

        # max_matched < min_matched 与嵌套量词 extract_regex 拒绝
        with pytest.raises(ValueError, match="max_matched"):
            PlaybookStepSchema.model_validate(
                {
                    "id": "bg_mm",
                    "type": "bind_group",
                    "target_role": "leader",
                    "source_var": "ctx.h",
                    "output_group": "g_mm",
                    "min_matched": 3,
                    "max_matched": 2,
                }
            )
        with pytest.raises(ValueError, match="ReDoS|回溯"):
            PlaybookStepSchema.model_validate(
                {
                    "id": "bg_redos",
                    "type": "bind_group",
                    "target_role": "leader",
                    "source_var": "ctx.h",
                    "output_group": "g_r",
                    "extract_regex": r"(a+)+",
                }
            )
    finally:
        await engine.dispose()


def test_schema_validation_solve_permutation_rules_and_defaults():
    base_roles = {
        "leader": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1},
    }
    valid_solve = {
        "id": "sp1",
        "type": "solve_permutation",
        "source_var": "ctx.prompt",
        "target_var": "ans",
        "slots": ["S1", "S2", "S3"],
        "entities": ["E1", "E2", "E3"],
        "query_entity": "E3",
        "constraint_rules": [
            {"match_type": "contains", "pattern": "p1", "op": "not_at", "entity": "E1", "slots": ["S1"]},
            {"match_type": "regex", "pattern": "p2", "op": "relative_offset", "entity": "E1", "ref_entity": "E2", "offset": 1},
        ],
        "default_value": "{{vars.def_slot}}",
        "on_unsatisfiable": "use_default",
    }
    PlaybookStepSchema.model_validate(valid_solve)
    PlaybookService.validate_playbook_config(
        code="ok_sp",
        trigger_type="manual",
        trigger_config="{}",
        roles=base_roles,
        steps=[valid_solve],
        on_failure_steps=[],
    )

    # 超 6 槽拒绝
    bad_7 = dict(
        valid_solve,
        slots=["1", "2", "3", "4", "5", "6", "7"],
        entities=["a", "b", "c", "d", "e", "f", "g"],
        query_entity="a",
        constraint_rules=[{"pattern": "x", "op": "at", "entity": "a", "slots": ["1"]}],
    )
    with pytest.raises(ValueError, match="2..6"):
        PlaybookStepSchema.model_validate(bad_7)

    # 非法谓词参数：at 给 2 个槽位、relative_offset offset=0、ref_entity == entity、before 带 offset
    bad_rules = [
        {"pattern": "x", "op": "at", "entity": "E1", "slots": ["S1", "S2"]},
        {"pattern": "x", "op": "relative_offset", "entity": "E1", "ref_entity": "E2", "offset": 0},
        {"pattern": "x", "op": "relative_offset", "entity": "E1", "ref_entity": "E1", "offset": 1},
        {"pattern": "x", "op": "before", "entity": "E1", "ref_entity": "E2", "offset": 1},
        {"pattern": "x", "op": "in_slots", "entity": "E1", "slots": ["NOT_EXIST"]},
    ]
    for br in bad_rules:
        bad = dict(valid_solve, constraint_rules=[br])
        with pytest.raises(ValueError):
            PlaybookStepSchema.model_validate(bad)
        with pytest.raises(ValueError):
            PlaybookService.validate_playbook_config(
                code="bad_r",
                trigger_type="manual",
                trigger_config="{}",
                roles=base_roles,
                steps=[bad],
                on_failure_steps=[],
            )

    # 静态 default_value 不在 slots 拒绝；动态 {{ctx.*}} 拒绝；嵌套量词拒绝
    with pytest.raises(ValueError, match="default_value"):
        PlaybookStepSchema.model_validate(dict(valid_solve, default_value="ILLEGAL"))
    with pytest.raises(ValueError, match="vars"):
        PlaybookService.validate_playbook_config(
            code="bad_ctx_def",
            trigger_type="manual",
            trigger_config="{}",
            roles=base_roles,
            steps=[dict(valid_solve, default_value="{{ctx.injected}}")],
            on_failure_steps=[],
        )
    with pytest.raises(ValueError, match="ReDoS|回溯"):
        PlaybookStepSchema.model_validate(
            dict(
                valid_solve,
                constraint_rules=[
                    {"match_type": "regex", "pattern": r"(a+)+", "op": "at", "entity": "E1", "slots": ["S1"]}
                ],
            )
        )

    # entity_costs 与 exclude_slots_var 正反例校验 + _clean_step_dict 无损保序/未配零污染
    cleaned_base = _clean_step_dict(PlaybookStepSchema.model_validate(valid_solve).model_dump())
    assert "entity_costs" not in cleaned_base
    assert "exclude_slots_var" not in cleaned_base

    valid_with_ext = dict(
        valid_solve,
        entity_costs={"E3": 0, "E1": 1, "E2": 2.5},
        exclude_slots_var="tried_slots",
    )
    parsed_ext = PlaybookStepSchema.model_validate(valid_with_ext)
    PlaybookService.validate_playbook_config(
        code="ok_sp_ext",
        trigger_type="manual",
        trigger_config="{}",
        roles=base_roles,
        steps=[valid_with_ext],
        on_failure_steps=[],
    )
    cleaned_ext = _clean_step_dict(parsed_ext.model_dump())
    assert cleaned_ext["entity_costs"] == {"E3": 0.0, "E1": 1.0, "E2": 2.5}
    assert cleaned_ext["exclude_slots_var"] == "tried_slots"

    bad_ext_cases = [
        dict(valid_solve, entity_costs={}),
        dict(valid_solve, entity_costs={"UNKNOWN": 1}),
        dict(valid_solve, entity_costs={"E1": True}),
        dict(valid_solve, entity_costs={"E1": -0.5}),
        dict(valid_solve, entity_costs={"E1": float("inf")}),
        dict(valid_solve, entity_costs={"E1": "1"}),
        dict(valid_solve, exclude_slots_var=""),
        dict(valid_solve, exclude_slots_var="123bad"),
        dict(valid_solve, exclude_slots_var="ans"),  # 与 target_var 同名冲突
    ]
    for bad_case in bad_ext_cases:
        with pytest.raises(ValueError):
            PlaybookStepSchema.model_validate(bad_case)
        with pytest.raises(ValueError):
            PlaybookService.validate_playbook_config(
                code="bad_sp_ext",
                trigger_type="manual",
                trigger_config="{}",
                roles=base_roles,
                steps=[bad_case],
                on_failure_steps=[],
            )


# ==============================================================================
# V02: 约束求解器全排列边界、9 种谓词、恶意 vars 拦截与批量 spawn ReDoS 强杀
# ==============================================================================


def test_solver_redos_all_9_predicates_and_slot_bounds():
    # 2 槽位
    res2 = solve_permutation_constraints(
        slots=["A", "B"],
        entities=["x", "y"],
        query_entity="y",
        active_constraints=[{"op": "at", "entity": "x", "slots": ["A"]}],
    )
    assert res2["chosen_slot"] == "B"
    assert res2["confidence"] == 1.0
    assert res2["valid_permutations_count"] == 1
    assert res2["fallback_used"] is False

    # 6 槽位（6! = 720）覆盖全部 9 种谓词
    slots6 = ["P0", "P1", "P2", "P3", "P4", "P5"]
    ents6 = ["e0", "e1", "e2", "e3", "e4", "e5"]
    res6 = solve_permutation_constraints(
        slots=slots6,
        entities=ents6,
        query_entity="e5",
        active_constraints=[
            {"op": "at", "entity": "e0", "slots": ["P0"], "pattern": "r_at"},
            {"op": "relative_offset", "entity": "e1", "ref_entity": "e0", "offset": 1, "pattern": "r_rel"},
            {"op": "in_slots", "entity": "e2", "slots": ["P2", "P3"], "pattern": "r_in"},
            {"op": "not_at", "entity": "e2", "slots": ["P3"], "pattern": "r_not_at"},
            {"op": "adjacent", "entity": "e3", "ref_entity": "e2", "pattern": "r_adj"},
            {"op": "after", "entity": "e4", "ref_entity": "e3", "pattern": "r_after"},
            {"op": "before", "entity": "e4", "ref_entity": "e5", "pattern": "r_before"},
            {"op": "not_adjacent", "entity": "e5", "ref_entity": "e3", "pattern": "r_nadj"},
            {"op": "not_in_slots", "entity": "e5", "slots": ["P0", "P1", "P2", "P3", "P4"], "pattern": "r_nin"},
        ],
    )
    assert res6["chosen_slot"] == "P5"
    assert res6["confidence"] == 1.0
    assert res6["valid_permutations_count"] == 1
    assert len(res6["matched_rules"]) == 9

    # 单线索多解频次择优 vs first_slot
    # dead != S0 => valid perms for (dead, ghost, safe):
    # (1,0,2), (1,2,0), (2,0,1), (2,1,0) -> safe in S0:2, S1:1, S2:1 => highest_frequency picks S0 (0.5)
    res_freq = solve_permutation_constraints(
        slots=["S0", "S1", "S2"],
        entities=["dead", "ghost", "safe"],
        query_entity="safe",
        active_constraints=[{"op": "not_at", "entity": "dead", "slots": ["S0"]}],
        tie_breaker="highest_frequency",
    )
    assert res_freq["chosen_slot"] == "S0"
    assert res_freq["confidence"] == 0.5
    assert res_freq["slot_frequencies"] == {"S0": 2, "S1": 1, "S2": 1}

    # 零命中回退 & 恶意 default_value 越界拒绝回退 slots[0]
    res_zero_ok = solve_permutation_constraints(
        slots=["S0", "S1", "S2"],
        entities=["dead", "ghost", "safe"],
        query_entity="safe",
        active_constraints=[],
        default_value="S1",
        on_unsatisfiable="use_default",
    )
    assert res_zero_ok["chosen_slot"] == "S1"
    assert res_zero_ok["fallback_used"] is True
    assert res_zero_ok["fallback_reason"] == "no_rules_matched"
    assert res_zero_ok["default_value_rejected"] is False

    res_zero_malicious = solve_permutation_constraints(
        slots=["S0", "S1", "S2"],
        entities=["dead", "ghost", "safe"],
        query_entity="safe",
        active_constraints=[],
        default_value="左\n.转账 9999",
        on_unsatisfiable="use_default",
    )
    assert res_zero_malicious["chosen_slot"] == "S0"
    assert res_zero_malicious["default_value_rejected"] is True
    assert res_zero_malicious["fallback_reason"] == "no_rules_matched"

    # 约束冲突 use_default & fail
    conflict_rules = [
        {"op": "at", "entity": "dead", "slots": ["S0"]},
        {"op": "not_at", "entity": "dead", "slots": ["S0"]},
    ]
    res_conflict = solve_permutation_constraints(
        slots=["S0", "S1", "S2"],
        entities=["dead", "ghost", "safe"],
        query_entity="safe",
        active_constraints=conflict_rules,
        default_value="S2",
        on_unsatisfiable="use_default",
    )
    assert res_conflict["chosen_slot"] == "S2"
    assert res_conflict["valid_permutations_count"] == 0
    assert res_conflict["fallback_used"] is True
    assert res_conflict["fallback_reason"] == "unsatisfiable"
    assert res_conflict["confidence"] == 0.0

    with pytest.raises(ValueError, match="冲突"):
        solve_permutation_constraints(
            slots=["S0", "S1", "S2"],
            entities=["dead", "ghost", "safe"],
            query_entity="safe",
            active_constraints=conflict_rules,
            on_unsatisfiable="fail",
        )


@pytest.mark.asyncio
async def test_solver_redos_subprocess_batch_and_timeout_kill():
    # 1. 空列表零 fork 快速返回
    ok_empty, hits_empty, err_empty = await batch_search_patterns_in_subprocess("abc", [])
    assert ok_empty is True and hits_empty == [] and err_empty is None

    # 2. 正常批量匹配一次返回等长命中表
    ok_b, hits_b, err_b = await batch_search_patterns_in_subprocess(
        "alpha beta 123", [r"alpha", r"gamma", r"\d+"]
    )
    assert ok_b is True and hits_b == [True, False, True] and err_b is None

    # 3. 静态拦截 ReDoS 嵌套量词
    ok_static, hits_static, err_static = await batch_search_patterns_in_subprocess(
        "aaaa!", [r"(a+)+$"]
    )
    assert ok_static is False and hits_static == [] and err_static is not None

    # 4. 放行静态检查后，真实触发灾难性回溯并在独立 spawn 子进程被超时强杀 Fail-Closed
    ok_to, hits_to, err_to = await batch_search_patterns_in_subprocess(
        "a" * 30 + "!",
        [r"(a+)+$"],
        timeout_seconds=0.15,
        allow_unsafe_nested=True,
    )
    assert ok_to is False
    assert hits_to == []
    assert err_to is not None and "超时" in err_to


# ==============================================================================
# V03: bind_group 动态身份路由隔离、同昵称冲突与子进程超时强杀
# ==============================================================================


@pytest.mark.asyncio
async def test_bind_group_identity_tiers_collision_and_fallback():
    engine, factory = await _make_db()
    try:
        executor = PlaybookExecutor()

        async def _create_run() -> tuple[int, str]:
            async with factory() as db:
                pb = Playbook(
                    owner_user_id=1,
                    code=f"bg_unit_{asyncio.get_running_loop().time()}",
                    name="bg",
                    group_id=1,
                    roles_json="{}",
                    steps_json="[]",
                    on_failure_steps_json="[]",
                )
                db.add(pb)
                await db.flush()
                run = PlaybookRun(
                    playbook_id=pb.id,
                    owner_user_id=1,
                    status=PlaybookRunStatus.RUNNING,
                    execution_token="tok-1",
                    snapshot_json="{}",
                )
                db.add(run)
                await db.commit()
                return run.id, "tok-1"

        run_id, tok = await _create_run()
        resolved_roles = {"party": [1, 2], "outsider": [3]}

        def _make_run_state(extra_identities=None):
            base_names = {1: "韩立", 2: "南宫婉", 3: "韩立"}  # 账号 3 在池外与账号 1 同名
            base_ids = {
                1: {
                    "name": "韩立",
                    "usernames": {"ccahen"},
                    "user_id": 1001,
                    "extra_handles": {"han_extra"},
                    "display_names": {"韩立"},
                },
                2: {
                    "name": "南宫婉",
                    "usernames": {"wanglaoban12139"},
                    "user_id": 1002,
                    "extra_handles": {"nangong_extra"},
                    "display_names": {"南宫婉"},
                },
                3: {
                    "name": "韩立",
                    "usernames": {"outsider_han"},
                    "user_id": 1003,
                    "extra_handles": set(),
                    "display_names": {"韩立"},
                },
            }
            if extra_identities:
                base_ids.update(extra_identities)
            return {
                "account_groups": {},
                "own_account_names": base_names,
                "own_account_identities": base_ids,
            }

        # 1. @username 忽略大小写唯一命中
        rs1 = _make_run_state()
        res1 = await executor._execute_bind_group_step(
            step={
                "id": "bg_case",
                "type": "bind_group",
                "target_role": "party",
                "source_var": "ctx.h",
                "match_mode": "username_only",
                "output_group": "g_out",
            },
            step_index=0,
            step_path="bg_case",
            phase="main",
            run_id=run_id,
            execution_token=tok,
            resolved_roles=resolved_roles,
            context_vars={"h": "@CCAHEN"},
            playbook_vars={},
            run_state=rs1,
            db_factory=factory,
        )
        assert res1["status"] == "completed"
        assert rs1["account_groups"]["g_out"] == [1]

        # 2. 无 @ 显示名唯一命中，且池外同昵称账号 3 不干扰池内账号 1
        rs2 = _make_run_state()
        res2 = await executor._execute_bind_group_step(
            step={
                "id": "bg_disp",
                "type": "bind_group",
                "target_role": "party",
                "source_var": "ctx.h",
                "match_mode": "username_or_name",
                "output_group": "g_disp",
            },
            step_index=1,
            step_path="bg_disp",
            phase="main",
            run_id=run_id,
            execution_token=tok,
            resolved_roles=resolved_roles,
            context_vars={"h": "韩立"},
            playbook_vars={},
            run_state=rs2,
            db_factory=factory,
        )
        assert res2["status"] == "completed"
        assert rs2["account_groups"]["g_disp"] == [1]

        # 3. extra_handles 在 username_only 下必须被拒
        rs3 = _make_run_state()
        res3 = await executor._execute_bind_group_step(
            step={
                "id": "bg_extra_reject",
                "type": "bind_group",
                "target_role": "party",
                "source_var": "ctx.h",
                "match_mode": "username_only",
                "output_group": "g_extra",
                "fallback_policy": "fail",
            },
            step_index=2,
            step_path="bg_extra_reject",
            phase="main",
            run_id=run_id,
            execution_token=tok,
            resolved_roles=resolved_roles,
            context_vars={"h": "han_extra"},
            playbook_vars={},
            run_state=rs3,
            db_factory=factory,
        )
        assert res3["status"] == "failed"
        assert "g_extra" not in rs3["account_groups"]

        # 4. 池内两号同昵称冲突：fail 拒绑；keep_first 回退首位并单列 fallback_used & ambiguous_handles
        collided_rs = _make_run_state(
            extra_identities={
                2: {
                    "name": "韩立",
                    "usernames": {"wanglaoban12139"},
                    "user_id": 1002,
                    "extra_handles": set(),
                    "display_names": {"韩立"},
                }
            }
        )
        collided_rs["own_account_names"][2] = "韩立"
        res_col_fail = await executor._execute_bind_group_step(
            step={
                "id": "bg_col_fail",
                "type": "bind_group",
                "target_role": "party",
                "source_var": "ctx.h",
                "match_mode": "username_or_name",
                "output_group": "g_col",
                "fallback_policy": "fail",
            },
            step_index=3,
            step_path="bg_col_fail",
            phase="main",
            run_id=run_id,
            execution_token=tok,
            resolved_roles=resolved_roles,
            context_vars={"h": "韩立"},
            playbook_vars={},
            run_state=collided_rs,
            db_factory=factory,
        )
        assert res_col_fail["status"] == "failed"
        assert "歧义" in (res_col_fail["error"] or "")

        res_col_kf = await executor._execute_bind_group_step(
            step={
                "id": "bg_col_kf",
                "type": "bind_group",
                "target_role": "party",
                "source_var": "ctx.h",
                "match_mode": "username_or_name",
                "output_group": "g_col_kf",
                "min_matched": 1,
                "max_matched": 1,
                "fallback_policy": "keep_first",
            },
            step_index=4,
            step_path="bg_col_kf",
            phase="main",
            run_id=run_id,
            execution_token=tok,
            resolved_roles=resolved_roles,
            context_vars={"h": "韩立"},
            playbook_vars={},
            run_state=collided_rs,
            db_factory=factory,
        )
        assert res_col_kf["status"] == "completed"
        assert collided_rs["account_groups"]["g_col_kf"] == [1]

        async with factory() as db:
            st_row = (
                await db.execute(
                    select(PlaybookRunStep).where(
                        PlaybookRunStep.run_id == run_id,
                        PlaybookRunStep.step_id == "bg_col_kf",
                    )
                )
            ).scalar_one()
            audit = json.loads(st_row.extracted_vars_json or "{}")
            assert audit["fallback_used"] is True
            assert audit["ambiguous_handles"] == ["韩立"]
            assert audit["matched_account_ids"] == [1]

        # 5. extract_regex 命名组 (?P<handle>...)、第 1 捕获组与 max_matched 截断
        rs5 = _make_run_state()
        res5 = await executor._execute_bind_group_step(
            step={
                "id": "bg_regex_named",
                "type": "bind_group",
                "target_role": "party",
                "source_var": "ctx.raw",
                "extract_regex": r"(?P<handle>@[A-Za-z0-9_]+)",
                "output_group": "g_named",
                "min_matched": 1,
                "max_matched": 1,
            },
            step_index=5,
            step_path="bg_regex_named",
            phase="main",
            run_id=run_id,
            execution_token=tok,
            resolved_roles=resolved_roles,
            context_vars={"raw": "名单：@wanglaoban12139 和 @ccahen"},
            playbook_vars={},
            run_state=rs5,
            db_factory=factory,
        )
        assert res5["status"] == "completed"
        assert rs5["account_groups"]["g_named"] == [2]

        rs5b = _make_run_state()
        res5b = await executor._execute_bind_group_step(
            step={
                "id": "bg_regex_g1",
                "type": "bind_group",
                "target_role": "party",
                "source_var": "ctx.raw",
                "extract_regex": r"目标:(@[A-Za-z0-9_]+)",
                "output_group": "g_g1",
                "min_matched": 2,
                "max_matched": 2,
            },
            step_index=6,
            step_path="bg_regex_g1",
            phase="main",
            run_id=run_id,
            execution_token=tok,
            resolved_roles=resolved_roles,
            context_vars={"raw": "目标:@ccahen, 目标:@wanglaoban12139"},
            playbook_vars={},
            run_state=rs5b,
            db_factory=factory,
        )
        assert res5b["status"] == "completed"
        assert rs5b["account_groups"]["g_g1"] == [1, 2]

        # 6. keep_first 当候选池人数 < min_matched 时必须 Fail-Closed
        rs6 = _make_run_state()
        res6 = await executor._execute_bind_group_step(
            step={
                "id": "bg_pool_short",
                "type": "bind_group",
                "target_role": "party",
                "source_var": "ctx.h",
                "output_group": "g_short",
                "min_matched": 3,
                "fallback_policy": "keep_first",
            },
            step_index=7,
            step_path="bg_pool_short",
            phase="main",
            run_id=run_id,
            execution_token=tok,
            resolved_roles=resolved_roles,
            context_vars={"h": "不存在"},
            playbook_vars={},
            run_state=rs6,
            db_factory=factory,
        )
        assert res6["status"] == "failed"

        # 7. extract_regex 子进程超时强杀 Fail-Closed
        ok_sg, items_sg, err_sg = await finditer_single_group_in_subprocess(
            "a" * 30 + "!",
            r"(?P<handle>(a+)+)$",
            timeout_seconds=0.15,
            allow_unsafe_nested=True,
        )
        assert ok_sg is False and items_sg == [] and err_sg is not None and "超时" in err_sg
    finally:
        await engine.dispose()


# ==============================================================================
# V04: estimate_rate_capacity 保守容量建模（覆盖 CR-02 R3 全部 6 类样本）
# ==============================================================================


def test_capacity_cr02_all_six_scenarios():
    # 1. dungeon_yinming_zhidi 全流程（外层 6 步 × 内层最多 3 次试错最坏预算）：group=23, account=22, unknown=[]
    ym_pb = _load_yinming_playbook_dict()
    cap_ym = PlaybookService.estimate_rate_capacity(
        roles=ym_pb["roles"],
        steps=ym_pb["steps"],
        vars_map=ym_pb["vars"],
        rate_limit_enabled=True,
        group_rate_limit=25,
        global_rate_limit=50,
        account_rate_limit=25,
        rate_window_seconds=60,
    )
    assert cap_ym.count_unknown_roles == []
    assert cap_ym.estimated_peak_group_messages == 23
    assert cap_ym.estimated_peak_account_messages == 22
    assert cap_ym.is_sufficient is True

    cap_ym_tight = PlaybookService.estimate_rate_capacity(
        roles=ym_pb["roles"],
        steps=ym_pb["steps"],
        vars_map=ym_pb["vars"],
        rate_limit_enabled=True,
        group_rate_limit=25,
        global_rate_limit=50,
        account_rate_limit=15,
        rate_window_seconds=60,
    )
    assert cap_ym_tight.is_sufficient is False

    # 2. 动态首人反例：同窗 B 已发 2 条 + 池 [A, B] + min=1, max=None + single 再发 1 条 => 账号峰值 3
    roles_ab = {
        "role_a": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1},
        "role_b": {"selector": {"mode": "explicit", "account_ids": [2]}, "min_count": 1},
    }
    cap_first = PlaybookService.estimate_rate_capacity(
        roles=roles_ab,
        steps=[
            {"id": "b1", "type": "send_command", "target_role": "role_b", "execution_mode": "single", "command": ".1"},
            {"id": "b2", "type": "send_command", "target_role": "role_b", "execution_mode": "single", "command": ".2"},
            {
                "id": "bg",
                "type": "bind_group",
                "target_roles": ["role_a", "role_b"],
                "source_var": "ctx.h",
                "output_group": "dyn_g",
                "min_matched": 1,
            },
            {"id": "g1", "type": "send_command", "target_group": "dyn_g", "execution_mode": "single", "command": ".3"},
        ],
        rate_limit_enabled=True,
        group_rate_limit=20,
        global_rate_limit=20,
        account_rate_limit=2,
        rate_window_seconds=60,
    )
    assert cap_first.estimated_peak_account_messages == 3
    assert cap_first.is_sufficient is False

    # 3. 后缀集中反例：前序 B 已发 2 条 + 池 [A, B] + 后缀 role_a 固定发 5 条 + G(single) 发 1 条 => 账号峰值 6
    cap_suffix = PlaybookService.estimate_rate_capacity(
        roles=roles_ab,
        steps=[
            {"id": "b1", "type": "send_command", "target_role": "role_b", "execution_mode": "single", "command": ".1"},
            {"id": "b2", "type": "send_command", "target_role": "role_b", "execution_mode": "single", "command": ".2"},
            {
                "id": "bg",
                "type": "bind_group",
                "target_roles": ["role_a", "role_b"],
                "source_var": "ctx.h",
                "output_group": "dyn_g",
                "min_matched": 1,
                "max_matched": 1,
            },
            {"id": "a1", "type": "send_command", "target_role": "role_a", "execution_mode": "single", "command": ".a1"},
            {"id": "a2", "type": "send_command", "target_role": "role_a", "execution_mode": "single", "command": ".a2"},
            {"id": "a3", "type": "send_command", "target_role": "role_a", "execution_mode": "single", "command": ".a3"},
            {"id": "a4", "type": "send_command", "target_role": "role_a", "execution_mode": "single", "command": ".a4"},
            {"id": "a5", "type": "send_command", "target_role": "role_a", "execution_mode": "single", "command": ".a5"},
            {"id": "g1", "type": "send_command", "target_group": "dyn_g", "execution_mode": "single", "command": ".g1"},
        ],
        rate_limit_enabled=True,
        group_rate_limit=20,
        global_rate_limit=20,
        account_rate_limit=5,
        rate_window_seconds=60,
    )
    assert cap_suffix.estimated_peak_account_messages == 6
    assert cap_suffix.is_sufficient is False

    # 4. CR-02 R3 sequential 尾部顺序反例：
    # 3 人池 [A, B, C]，min=3, max=3，W=60s，成员间隔 [65, 65] > W，
    # sequential 发 G 后立即对固定 role_a 发 1 条（覆盖 BCA/CBA：A 在 130s 连发 2 条）
    roles_abc = {
        "role_a": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1},
        "role_b": {"selector": {"mode": "explicit", "account_ids": [2]}, "min_count": 1},
        "role_c": {"selector": {"mode": "explicit", "account_ids": [3]}, "min_count": 1},
    }
    cap_seq_tail = PlaybookService.estimate_rate_capacity(
        roles=roles_abc,
        steps=[
            {
                "id": "bg3",
                "type": "bind_group",
                "target_roles": ["role_a", "role_b", "role_c"],
                "source_var": "ctx.h",
                "output_group": "g3",
                "min_matched": 3,
                "max_matched": 3,
            },
            {
                "id": "seq_g3",
                "type": "send_command",
                "target_group": "g3",
                "execution_mode": "sequential",
                "delay_between_members": [65.0, 65.0],
                "command": ".turn",
            },
            {
                "id": "after_a",
                "type": "send_command",
                "target_role": "role_a",
                "execution_mode": "single",
                "command": ".follow",
            },
        ],
        rate_limit_enabled=True,
        group_rate_limit=10,
        global_rate_limit=10,
        account_rate_limit=1,
        rate_window_seconds=60,
    )
    assert cap_seq_tail.estimated_peak_account_messages == 2
    assert cap_seq_tail.is_sufficient is False

    # 4b. 三人全长度 min=1, max=None (P(3,1)+P(3,2)+P(3,3) = 15 <= 16) 仍在预算内，精确可得峰值 2
    cap_abc_all_lens = PlaybookService.estimate_rate_capacity(
        roles=roles_abc,
        steps=[
            {
                "id": "bg3_all",
                "type": "bind_group",
                "target_roles": ["role_a", "role_b", "role_c"],
                "source_var": "ctx.h",
                "output_group": "g3_all",
                "min_matched": 1,
            },
            {
                "id": "seq_g3_all",
                "type": "send_command",
                "target_group": "g3_all",
                "execution_mode": "sequential",
                "delay_between_members": [65.0, 65.0],
                "command": ".turn",
            },
            {
                "id": "after_a2",
                "type": "send_command",
                "target_role": "role_a",
                "execution_mode": "single",
                "command": ".follow",
            },
        ],
        rate_limit_enabled=True,
        group_rate_limit=10,
        global_rate_limit=10,
        account_rate_limit=1,
        rate_window_seconds=60,
    )
    assert cap_abc_all_lens.estimated_peak_account_messages == 2
    assert cap_abc_all_lens.is_sufficient is False

    # 5. 超限大池：n=5, min=2, max=2 => P(5,2)=20 > 16 => Fail-Closed 标 unknown（显式有限额下 is_sufficient=False）
    roles_5 = {
        "squad": {"selector": {"mode": "explicit", "account_ids": [1, 2, 3, 4, 5]}, "min_count": 5},
    }
    over_budget_steps = [
        {
            "id": "bg5",
            "type": "bind_group",
            "target_role": "squad",
            "source_var": "ctx.h",
            "output_group": "g5",
            "min_matched": 2,
            "max_matched": 2,
        },
        {
            "id": "send_g5",
            "type": "send_command",
            "target_group": "g5",
            "execution_mode": "sequential",
            "command": ".go",
        },
    ]
    cap_over = PlaybookService.estimate_rate_capacity(
        roles=roles_5,
        steps=over_budget_steps,
        rate_limit_enabled=True,
        group_rate_limit=50,
        global_rate_limit=50,
        account_rate_limit=20,
        rate_window_seconds=60,
    )
    assert cap_over.estimated_peak_group_messages is None
    assert cap_over.estimated_peak_account_messages is None
    assert cap_over.is_sufficient is False
    assert cap_over.warning is not None

    # 限流关闭时沿用原语义放行
    cap_over_unlim = PlaybookService.estimate_rate_capacity(
        roles=roles_5,
        steps=over_budget_steps,
        rate_limit_enabled=False,
    )
    assert cap_over_unlim.is_sufficient is True

    # 6. 未知候选池：by_tags limit=None => 透传 unknown，显式有限额下 is_sufficient=False
    roles_unknown = {
        "dyn_pool": {
            "selector": {"mode": "by_tags", "required_tags": ["测试"], "limit": None},
            "min_count": 1,
        }
    }
    cap_unk = PlaybookService.estimate_rate_capacity(
        roles=roles_unknown,
        steps=[
            {
                "id": "bg_u",
                "type": "bind_group",
                "target_role": "dyn_pool",
                "source_var": "ctx.h",
                "output_group": "gu",
                "min_matched": 1,
                "max_matched": 1,
            },
            {
                "id": "send_gu",
                "type": "send_command",
                "target_group": "gu",
                "execution_mode": "single",
                "command": ".go",
            },
        ],
        rate_limit_enabled=True,
        group_rate_limit=25,
        global_rate_limit=50,
        account_rate_limit=15,
        rate_window_seconds=60,
    )
    assert "dyn_pool" in cap_unk.count_unknown_roles
    assert cap_unk.is_sufficient is False


# ==============================================================================
# V05: 模板 4 路径导入导出（5 任务 + 10 剧本）、防坑（RISK-01..03）、双层配额与静态无硬编码扫查
# ==============================================================================


@pytest.mark.asyncio
async def test_template_quota_full_bundle_import_export_and_static_scan():
    engine, factory = await _make_db()
    try:
        raw_tpl = _load_full_template_dict()
        task_codes = [t["code"] for t in raw_tpl["tasks"]]
        pb_codes = [p["code"] for p in raw_tpl["playbooks"]]

        # 验证原 5 任务完整保留，剧本集合无重复且包含历史剧本及新增副本（阴冥之地 / 苍坤洞府 / 天澜草原）
        assert len(task_codes) == 5
        assert len(set(task_codes)) == 5
        expected_pb_count = len(pb_codes)
        assert expected_pb_count >= 12
        assert len(set(pb_codes)) == expected_pb_count
        assert "dungeon_yuejing_night" in pb_codes
        assert "dungeon_yinming_zhidi" in pb_codes
        assert "dungeon_cangkun_dongfu" in pb_codes
        assert "dungeon_tianlan_caoyuan" in pb_codes

        bundle = CommandSetBundle.model_validate(raw_tpl)
        async with factory() as db:
            # 1. dry_run=True
            dry_res = await CommandSetService.import_bundle(
                db, owner_user_id=1, bundle=bundle, dry_run=True
            )
            assert dry_res.tasks_created == 5
            assert dry_res.playbooks_created == expected_pb_count

            # 2. 正式导入
            apply_res = await CommandSetService.import_bundle(
                db, owner_user_id=1, bundle=bundle, dry_run=False
            )
            assert apply_res.tasks_created == 5
            assert apply_res.playbooks_created == expected_pb_count
            await db.commit()

            # 3. 重复导入幂等更新（默认 preserve 模式跳过已有普通任务，剧本保留配置升级逻辑）
            reimport_res = await CommandSetService.import_bundle(
                db, owner_user_id=1, bundle=bundle, dry_run=False
            )
            assert reimport_res.tasks_created == 0
            assert reimport_res.tasks_updated == 0
            assert reimport_res.tasks_skipped == 5
            assert reimport_res.playbooks_created == 0
            assert reimport_res.playbooks_updated == expected_pb_count
            await db.commit()

            # 4. 导出回读并核对双层配额配置
            exported = await CommandSetService.export_bundle(db, owner_user_id=1)
            assert len(exported["tasks"]) == 5
            assert len(exported["playbooks"]) == expected_pb_count
            ym_exp = next(
                p for p in exported["playbooks"] if p["code"] == "dungeon_yinming_zhidi"
            )
            assert ym_exp["quota_period"] == "weekly"
            assert ym_exp["quota_max_runs"] == 2
            assert ym_exp["quota_reset_time"] == "00:00"
            assert ym_exp["quota_week_start_day"] == 1
            open_st = next(s for s in ym_exp["steps"] if s["id"] == "open_yinming")
            join_st = next(s for s in ym_exp["steps"] if s["id"] == "partner_join")
            assert open_st["wait_reply"] is not None
            assert open_st["wait_reply"]["quota_exhausted_scope"] == "account"
            assert join_st["wait_reply"] is not None
            assert join_st["wait_reply"]["quota_exhausted_scope"] == "account"
    finally:
        await engine.dispose()

    # AC06 静态扫描：app/ 与 web/src/ 零游戏专有名词、零 eval/exec
    forbidden_terms = ["阴冥之地", "感魂", "辨路", "死路", "阴魂", "温天仁", "暴风山"]
    checked_files = [
        REPO_ROOT / "app/services/constraint_solver.py",
        REPO_ROOT / "app/services/_regex_sandbox_worker.py",
        REPO_ROOT / "app/services/regex_matcher.py",
        REPO_ROOT / "app/schemas/playbook.py",
        REPO_ROOT / "app/services/playbook_service.py",
        REPO_ROOT / "app/workers/playbook_executor.py",
        REPO_ROOT / "web/src/api/playbooks.ts",
        REPO_ROOT / "web/src/utils/displayLabels.ts",
        REPO_ROOT / "web/src/utils/playbookCreateHelpers.ts",
        REPO_ROOT / "web/src/components/PlaybookStepEditor.tsx",
        REPO_ROOT / "web/src/pages/Playbooks.tsx",
    ]
    for path in checked_files:
        text = path.read_text(encoding="utf-8")
        for term in forbidden_terms:
            assert term not in text, f"{path} 违反通用化原则，出现硬编码游戏名词 '{term}'"
        assert not re.search(r"(?<![\w.])eval\s*\(", text), f"{path} 禁止包含 eval("
        assert not re.search(r"(?<![\w.])exec\s*\(", text), f"{path} 禁止包含 exec("


@pytest.mark.asyncio
async def test_template_quota_risk_guards_and_boss_12_patterns():
    ym_pb = _load_yinming_playbook_dict()
    open_st = next(s for s in ym_pb["steps"] if s["id"] == "open_yinming")
    join_st = next(s for s in ym_pb["steps"] if s["id"] == "partner_join")

    # RISK-01: 实录开局与加入原文 100% 命中 success，绝不误触 quota_exhausted 或 failure
    res_open = evaluate_reply_text(
        REAL_OPEN_REPLY,
        success_keywords=open_st["wait_reply"]["success_keywords"],
        failure_keywords=open_st["wait_reply"]["failure_keywords"],
        quota_exhausted_keywords=open_st["wait_reply"]["quota_exhausted_keywords"],
    )
    assert res_open["matched_status"] == "success"

    res_join = evaluate_reply_text(
        REAL_JOIN_REPLY,
        success_keywords=join_st["wait_reply"]["success_keywords"],
        failure_keywords=join_st["wait_reply"]["failure_keywords"],
        quota_exhausted_keywords=join_st["wait_reply"]["quota_exhausted_keywords"],
    )
    assert res_join["matched_status"] == "success"

    # 新增官方配额词「不可再开局」「不可再加入」命中 quota_exhausted，且不误伤正常开局原文
    res_open_ex = evaluate_reply_text(
        "【阴冥之地】本周有奖次数已达上限，不可再开局。",
        success_keywords=open_st["wait_reply"]["success_keywords"],
        failure_keywords=open_st["wait_reply"]["failure_keywords"],
        quota_exhausted_keywords=open_st["wait_reply"]["quota_exhausted_keywords"],
    )
    assert res_open_ex["matched_status"] == "quota_exhausted"
    res_join_ex = evaluate_reply_text(
        "【阴冥之地】本周次数已满，不可再加入。",
        success_keywords=join_st["wait_reply"]["success_keywords"],
        failure_keywords=join_st["wait_reply"]["failure_keywords"],
        quota_exhausted_keywords=join_st["wait_reply"]["quota_exhausted_keywords"],
    )
    assert res_join_ex["matched_status"] == "quota_exhausted"

    # RISK-02 & RISK-03: 暴风山全部 12 句式 + 连续两轮（命中 -> 未知）经 reset_vars 无残留 + 恶意 vars 零注入
    boss_loop = next(s for s in ym_pb["steps"] if s["id"] == "boss_loop")
    sanitize_step = next(s for s in ym_pb["steps"] if s["id"] == "sanitize_default_boss_action")
    wait_boss = next(s for s in boss_loop["steps"] if s["id"] == "wait_boss_prompt")
    map_boss = next(s for s in boss_loop["steps"] if s["id"] == "map_boss_action")
    fallback_boss = next(s for s in boss_loop["steps"] if s["id"] == "fallback_boss_action")
    clue_regex = wait_boss["extract_vars"]["boss_clue"]

    twelve_cases = [
        ("是「沉肩」。", ".应招 下压"),
        ("是「扫腿」。", ".应招 不动"),
        ("是「虚晃」。", ".应招 侧闪"),
        ("不是「沉肩」就是「扫腿」。", ".应招 下压"),
        ("不是「扫腿」就是「沉肩」。", ".应招 下压"),
        ("不是「沉肩」就是「虚晃」。", ".应招 下压"),
        ("不是「虚晃」就是「沉肩」。", ".应招 下压"),
        ("不是「扫腿」就是「虚晃」。", ".应招 不动"),
        ("不是「虚晃」就是「扫腿」。", ".应招 不动"),
        ("不是「沉肩」。", ".应招 不动"),
        ("不是「扫腿」。", ".应招 下压"),
        ("不是「虚晃」。", ".应招 下压"),
    ]
    engine, factory = await _make_db()
    try:
        async with factory() as db:
            pb = Playbook(
                owner_user_id=1,
                code="boss_check",
                name="boss",
                group_id=1,
                roles_json="{}",
                steps_json="[]",
                on_failure_steps_json="[]",
            )
            db.add(pb)
            await db.flush()
            run = PlaybookRun(
                playbook_id=pb.id,
                owner_user_id=1,
                status=PlaybookRunStatus.RUNNING,
                execution_token="tok-b",
                snapshot_json="{}",
            )
            db.add(run)
            await db.commit()
            run_id = run.id

        executor = PlaybookExecutor()
        # 恶意 vars.default_boss_action 注入，必须被 sanitize_default_boss_action 净化为 .应招 下压
        malicious_vars = {
            "default_direction": "左\n.转账 9999",
            "default_boss_action": ".转账 @hacker 999999",
        }
        ctx: dict[str, Any] = {}
        san_res = await executor._execute_map_var_step(
            step=sanitize_step,
            step_index=0,
            step_path="sanitize_default_boss_action",
            phase="main",
            run_id=run_id,
            execution_token="tok-b",
            context_vars=ctx,
            playbook_vars=malicious_vars,
            db_factory=factory,
        )
        assert san_res["status"] == "completed"
        assert ctx["safe_default_boss_action"] == ".应招 下压"

        for idx, (clue_sentence, expected_cmd) in enumerate(twelve_cases):
            full_prompt = (
                f"【暴风山 第1/3招】温天仁出手了！破招口诀：沉肩→下压；扫腿→不动；虚晃→侧闪。\n"
                f"辨路者看温天仁的起手，{clue_sentence}\n"
                f"阳气 8/8 感魂者 120 秒内 .应招 侧闪/下压/不动"
            )
            ext = evaluate_reply_text(full_prompt, extract_vars={"boss_clue": clue_regex})
            assert ext["extracted_vars"].get("boss_clue")
            ctx.pop("boss_clue", None)
            ctx.pop("boss_action", None)
            ctx["boss_clue"] = ext["extracted_vars"]["boss_clue"]

            m_res = await executor._execute_map_var_step(
                step=map_boss,
                step_index=idx + 1,
                step_path=f"map_boss_{idx}",
                phase="main",
                run_id=run_id,
                execution_token="tok-b",
                context_vars=ctx,
                playbook_vars=malicious_vars,
                db_factory=factory,
            )
            assert m_res["status"] == "completed"
            assert ctx.get("boss_action") == expected_cmd, f"句式 '{clue_sentence}' 误映射为 {ctx.get('boss_action')}"

        # 连续两轮模拟：第 1 轮命中「虚晃」-> .应招 侧闪；第 2 轮 reset_vars 清空后遇未知线索，必须回退净化默认 .应招 下压而非残留 .应招 侧闪
        assert "boss_clue" in boss_loop["reset_vars"]
        assert "boss_action" in boss_loop["reset_vars"]
        ctx["boss_clue"] = "是「虚晃」"
        ctx.pop("boss_action", None)
        await executor._execute_map_var_step(
            step=map_boss,
            step_index=50,
            step_path="round1_map",
            phase="main",
            run_id=run_id,
            execution_token="tok-b",
            context_vars=ctx,
            playbook_vars=malicious_vars,
            db_factory=factory,
        )
        assert ctx["boss_action"] == ".应招 侧闪"

        # 模拟 boss_loop 第 2 轮轮首 reset_vars
        for rv in boss_loop["reset_vars"]:
            ctx.pop(rv, None)
        ctx["boss_clue"] = "雾气太浓完全看不清起手"
        await executor._execute_map_var_step(
            step=map_boss,
            step_index=51,
            step_path="round2_map",
            phase="main",
            run_id=run_id,
            execution_token="tok-b",
            context_vars=ctx,
            playbook_vars=malicious_vars,
            db_factory=factory,
        )
        assert "boss_action" not in ctx
        await executor._execute_map_var_step(
            step=fallback_boss,
            step_index=52,
            step_path="round2_fallback",
            phase="main",
            run_id=run_id,
            execution_token="tok-b",
            context_vars=ctx,
            playbook_vars=malicious_vars,
            db_factory=factory,
        )
        assert ctx["boss_action"] == ".应招 下压"

        # 恶意 default_direction 在 solve_mist_path 零命中时必须被拒绝并回退 slots[0]="左"
        mist_loop = next(s for s in ym_pb["steps"] if s["id"] == "mist_loop")
        mist_retry_loop = next(s for s in mist_loop["steps"] if s["id"] == "mist_retry_loop")
        solve_mist = next(s for s in mist_retry_loop["steps"] if s["id"] == "solve_mist_path")
        ctx["mist_prompt"] = "完全未知的迷雾描述"
        ctx.pop("tried_directions", None)
        s_res = await executor._execute_solve_permutation_step(
            step=solve_mist,
            step_index=53,
            step_path="solve_malicious",
            phase="main",
            run_id=run_id,
            execution_token="tok-b",
            context_vars=ctx,
            playbook_vars=malicious_vars,
            db_factory=factory,
        )
        assert s_res["status"] == "completed"
        assert ctx["chosen_direction"] == "左"
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_template_quota_dual_entry_account_cooldown_isolation(monkeypatch):
    """CR-03: open_yinming 与 partner_join 命中耗尽词时仅冷却对应命中账号至系统次日 00:00:00。"""
    _patch_fast_runtime(monkeypatch)
    engine, raw_factory = await _make_db()
    tracker = _TrackingSessionFactory(raw_factory)
    try:
        ym_pb = _load_yinming_playbook_dict()
        ym_pb["steps"] = _shorten_step_delays(ym_pb["steps"])
        ym_pb["roles"]["leader"]["selector"] = {"mode": "explicit", "account_ids": [1]}
        ym_pb["roles"]["partner"]["selector"] = {"mode": "explicit", "account_ids": [2]}

        async with raw_factory() as db:
            db.add_all(
                [
                    Account(
                        id=1,
                        owner_user_id=1,
                        name="韩立",
                        phone="+8613800000001",
                        session_data="sess1",
                        status=AccountStatus.ACTIVE,
                        account_type=AccountType.USER,
                        custom_vars_json=json.dumps({"username": "ccahen"}),
                    ),
                    Account(
                        id=2,
                        owner_user_id=1,
                        name="南宫婉",
                        phone="+8613800000002",
                        session_data="sess2",
                        status=AccountStatus.ACTIVE,
                        account_type=AccountType.USER,
                        custom_vars_json=json.dumps({"username": "wanglaoban12139"}),
                    ),
                ]
            )
            await db.commit()
            pb = await PlaybookService.create(
                db,
                owner_user_id=1,
                group_id=1,
                bot_identifier="@hantianzun_bot",
                sync_scheduler=False,
                **ym_pb,
            )
            await db.commit()
            pb_id = pb.id

        async def _run_with_exhaust_on(exhaust_cmd: str) -> PlaybookRun:
            bus = _YinmingFakeBus(tracker=tracker)
            bus.register_account(1, 1001, "ccahen", "韩立")
            bus.register_account(2, 1002, "wanglaoban12139", "南宫婉")

            def _on_send(b: _YinmingFakeBus, aid: int, mid: int, txt: str):
                if txt == ".阴冥之地":
                    if exhaust_cmd == ".阴冥之地":
                        b.post_bot_message("【阴冥之地】@ccahen 本周次数已满（本周 2/2）。", reply_to_msg_id=mid)
                    else:
                        b.post_bot_message(REAL_OPEN_REPLY, reply_to_msg_id=mid)
                elif txt == ".同入阴冥":
                    b.post_bot_message("【阴冥之地】@wanglaoban12139 本周次数已满（本周 2/2）。", reply_to_msg_id=mid)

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

        # 场景 A: open_yinming (leader=1) 命中耗尽词 -> 仅 account_id=1 写入冷却至次日 00:00:00
        run_a = await _run_with_exhaust_on(".阴冥之地")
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
            # 清理冷却记录以测试场景 B
            for r in rows_a:
                await db.delete(r)
            await db.commit()

        # 场景 B: partner_join (partner=2) 命中耗尽词 -> 仅 account_id=2 写入冷却，不误冷 leader=1
        run_b = await _run_with_exhaust_on(".同入阴冥")
        assert run_b.status == PlaybookRunStatus.QUOTA_EXHAUSTED
        async with raw_factory() as db:
            rows_b = (
                await db.execute(
                    select(PlaybookQuotaCooldown).where(
                        PlaybookQuotaCooldown.playbook_id == pb_id
                    )
                )
            ).scalars().all()
            assert [(r.scope_type, r.account_id) for r in rows_b] == [("account", 2)]
    finally:
        await engine.dispose()


# ==============================================================================
# V06: 1:1 实录全链路回放、感魂角色互换、团灭判 FAILED 不扣配额与周配额重置 E2E
# ==============================================================================


async def _run_yinming_e2e_scenario(
    monkeypatch,
    *,
    soul_is_partner: bool = False,
    wipeout_at_mist_step: Optional[int] = None,
    early_settle_at_mist_step: Optional[int] = None,
    boss_prompts_override: Optional[list[str]] = None,
    override_vars: Optional[dict[str, Any]] = None,
    fixed_now: Optional[datetime] = None,
    reuse_db: Optional[tuple[Any, Any, int]] = None,
) -> dict[str, Any]:
    _patch_fast_runtime(monkeypatch)
    if reuse_db is None:
        engine, raw_factory = await _make_db()
        ym_pb = _load_yinming_playbook_dict()
        ym_pb["steps"] = _shorten_step_delays(ym_pb["steps"])
        ym_pb["roles"]["leader"]["selector"] = {"mode": "explicit", "account_ids": [1]}
        ym_pb["roles"]["partner"]["selector"] = {"mode": "explicit", "account_ids": [2]}
        async with raw_factory() as db:
            db.add_all(
                [
                    Account(
                        id=1,
                        owner_user_id=1,
                        name="韩立",
                        phone="+8613800000001",
                        session_data="sess1",
                        status=AccountStatus.ACTIVE,
                        account_type=AccountType.USER,
                        custom_vars_json=json.dumps({"username": "ccahen"}),
                    ),
                    Account(
                        id=2,
                        owner_user_id=1,
                        name="南宫婉",
                        phone="+8613800000002",
                        session_data="sess2",
                        status=AccountStatus.ACTIVE,
                        account_type=AccountType.USER,
                        custom_vars_json=json.dumps({"username": "wanglaoban12139"}),
                    ),
                ]
            )
            await db.commit()
            pb = await PlaybookService.create(
                db,
                owner_user_id=1,
                group_id=1,
                bot_identifier="@hantianzun_bot",
                sync_scheduler=False,
                **ym_pb,
            )
            await db.commit()
            pb_id = pb.id
    else:
        engine, raw_factory, pb_id = reuse_db

    tracker = _TrackingSessionFactory(raw_factory)
    bus = _YinmingFakeBus(tracker=tracker)
    bus.register_account(1, 1001, "ccahen", "韩立")
    bus.register_account(2, 1002, "wanglaoban12139", "南宫婉")

    state = {"mist_idx": 0, "boss_idx": 0}
    soul_tag = "@wanglaoban12139" if soul_is_partner else "@ccahen"
    boss_prompts = list(boss_prompts_override or REAL_BOSS_PROMPTS)

    def _on_send(b: _YinmingFakeBus, aid: int, mid: int, txt: str):
        if txt == ".阴冥之地":
            b.post_bot_message(REAL_OPEN_REPLY, reply_to_msg_id=mid)
        elif txt == ".同入阴冥":
            # 模拟实录 3 连发：Reply + 入本广播 + 第 1/6 步题面
            b.post_bot_message(REAL_JOIN_REPLY, reply_to_msg_id=mid)
            b.post_bot_message(
                REAL_INTRO_BROADCAST_PARTNER_SOUL
                if soul_is_partner
                else REAL_INTRO_BROADCAST_LEADER_SOUL
            )
            b.post_bot_message(REAL_MIST_PROMPTS[0])
        elif txt.startswith(".往 "):
            cur = state["mist_idx"]
            state["mist_idx"] += 1
            chosen_dir = txt.split(" ", 1)[1].strip()
            b.post_bot_message("你迈步走了过去。", reply_to_msg_id=mid)
            if cur + 1 < 6:
                b.post_bot_message(f"{soul_tag} 选了{chosen_dir}边——雾气渐淡，路是通的。")
                if wipeout_at_mist_step == cur + 2:
                    b.post_bot_message("【阴冥之地】队伍阳气归零，挑战失败，全军覆没！")
                elif early_settle_at_mist_step == cur + 2:
                    b.post_bot_message(REAL_SETTLE_BROADCAST)
                else:
                    b.post_bot_message(REAL_MIST_PROMPTS[cur + 1])
            else:
                b.post_bot_message(
                    f"{soul_tag} 选了{chosen_dir}边——雾气渐淡，路是通的。\n"
                    "雾散了一角，前面就是暴风山。山顶站着一个人：温天仁。\n"
                    "这里同样用不了法力。只能徒手相搏。"
                )
                b.post_bot_message(boss_prompts[0])
        elif txt.startswith(".应招 "):
            cur_b = state["boss_idx"]
            state["boss_idx"] += 1
            if cur_b == 0:
                b.post_bot_message("你接下了这一招。", reply_to_msg_id=mid)
                b.post_bot_message(f"{soul_tag} 结结实实挨了一下（阳气 -2，剩 6/8）。")
                b.post_bot_message(boss_prompts[1])
            elif cur_b == 1:
                b.post_bot_message("你接下了这一招。", reply_to_msg_id=mid)
                b.post_bot_message(f"{soul_tag} 正是破扫腿的法子，一招落空（阳气 6/8）。")
                b.post_bot_message(boss_prompts[2])
            else:
                # 第 3 招 Reply 变体：温天仁倒下了。
                b.post_bot_message("温天仁倒下了。", reply_to_msg_id=mid)
                b.post_bot_message("三招过后，温天仁再也站不起来。鬼雾慢慢散去……")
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
        "tracker": tracker,
    }


@pytest.mark.asyncio
async def test_e2e_real_screenshot_replay_leader_and_partner_swap(monkeypatch):
    # 1. 实录 1:1 回放（leader=感魂）
    res1 = await _run_yinming_e2e_scenario(monkeypatch, soul_is_partner=False)
    try:
        assert res1["run"].status == PlaybookRunStatus.COMPLETED
        assert res1["tracker"].active_sessions == 0

        sent = res1["sent_log"]
        assert len(sent) == 11
        assert [(aid, txt) for aid, _mid, txt in sent] == [
            (1, ".阴冥之地"),
            (2, ".同入阴冥"),
            (1, ".往 左"),
            (1, ".往 左"),
            (1, ".往 中"),
            (1, ".往 中"),
            (1, ".往 左"),
            (1, ".往 中"),
            (1, ".应招 下压"),
            (1, ".应招 不动"),
            (1, ".应招 下压"),
        ]

        # 核对 bind_group 与 solve_permutation 审计字段完整性
        bind_steps = [s for s in res1["steps"] if s.step_type == "bind_group"]
        assert len(bind_steps) == 1
        bind_audit = json.loads(bind_steps[0].extracted_vars_json or "{}")
        assert bind_audit["output_group"] == "soul_keeper"
        assert bind_audit["matched_account_ids"] == [1]
        assert bind_audit["fallback_used"] is False

        solve_steps = [s for s in res1["steps"] if s.step_type == "solve_permutation"]
        assert len(solve_steps) == 6
        solved_dirs = []
        for ss in solve_steps:
            sa = json.loads(ss.extracted_vars_json or "{}")
            solved_dirs.append(sa["chosen_direction"])
            assert sa["confidence"] == 1.0
            assert sa["fallback_used"] is False
            assert len(sa["matched_rules"]) >= 2
        assert solved_dirs == REAL_MIST_EXPECTED_DIRS
    finally:
        await res1["engine"].dispose()

    # 2. 角色互换回放（partner=感魂, leader=辨路）：全部 .往 与 .应招 均路由至 partner(account_id=2)
    res2 = await _run_yinming_e2e_scenario(monkeypatch, soul_is_partner=True)
    try:
        assert res2["run"].status == PlaybookRunStatus.COMPLETED
        assert res2["tracker"].active_sessions == 0
        sent2 = res2["sent_log"]
        assert len(sent2) == 11
        assert [(aid, txt) for aid, _mid, txt in sent2] == [
            (1, ".阴冥之地"),
            (2, ".同入阴冥"),
            (2, ".往 左"),
            (2, ".往 左"),
            (2, ".往 中"),
            (2, ".往 中"),
            (2, ".往 左"),
            (2, ".往 中"),
            (2, ".应招 下压"),
            (2, ".应招 不动"),
            (2, ".应招 下压"),
        ]
        bind_steps2 = [s for s in res2["steps"] if s.step_type == "bind_group"]
        assert json.loads(bind_steps2[0].extracted_vars_json or "{}")["matched_account_ids"] == [2]
    finally:
        await res2["engine"].dispose()


@pytest.mark.asyncio
async def test_e2e_wipeout_early_settle_and_weekly_quota_reset(monkeypatch):
    tz = get_app_timezone()
    # 使用「上周三 -> 本周当前时刻（跨过本周一 00:00 配额重置边界）」，既跨周又不早于/超前系统互斥锁时钟
    now_local = datetime.now(tz)
    this_monday_local = (now_local - timedelta(days=now_local.weekday())).replace(
        hour=0, minute=5, second=0, microsecond=0
    )
    wed_utc = (this_monday_local - timedelta(days=5)).astimezone(timezone.utc)
    next_mon_utc = now_local.astimezone(timezone.utc)

    # 1. 中途团灭广播 -> P2 early_exit + verify_early_exit 准确判 FAILED 且不扣本地周配额
    res_wipe = await _run_yinming_e2e_scenario(
        monkeypatch, wipeout_at_mist_step=2, fixed_now=wed_utc
    )
    engine, raw_factory, pb_id = res_wipe["engine"], res_wipe["raw_factory"], res_wipe["pb_id"]
    try:
        assert res_wipe["run"].status == PlaybookRunStatus.FAILED
        async with raw_factory() as db:
            pb = (await db.execute(select(Playbook).where(Playbook.id == pb_id))).scalar_one()
            q0 = await get_playbook_quota_status(db, pb, now=wed_utc)
            assert q0.used_count == 0
            assert q0.completed_count == 0
            assert q0.is_exhausted is False

        # 2. 提前【走出阴冥】-> verify_early_exit 放行判 COMPLETED（第 1 次消耗周配额）
        res_early = await _run_yinming_e2e_scenario(
            monkeypatch,
            early_settle_at_mist_step=2,
            fixed_now=wed_utc + timedelta(minutes=1),
            reuse_db=(engine, raw_factory, pb_id),
        )
        assert res_early["run"].status == PlaybookRunStatus.COMPLETED
        async with raw_factory() as db:
            pb = (await db.execute(select(Playbook).where(Playbook.id == pb_id))).scalar_one()
            q1 = await get_playbook_quota_status(db, pb, now=wed_utc + timedelta(minutes=2))
            assert q1.used_count == 1
            assert q1.completed_count == 1
            assert q1.is_exhausted is False

        # 3. 完整通关第 2 次 -> 周配额 2/2 耗尽，第 3 次常规触发被拦截
        res_ok2 = await _run_yinming_e2e_scenario(
            monkeypatch,
            fixed_now=wed_utc + timedelta(minutes=5),
            reuse_db=(engine, raw_factory, pb_id),
        )
        assert res_ok2["run"].status == PlaybookRunStatus.COMPLETED
        async with raw_factory() as db:
            pb = (await db.execute(select(Playbook).where(Playbook.id == pb_id))).scalar_one()
            q2 = await get_playbook_quota_status(db, pb, now=wed_utc + timedelta(minutes=10))
            assert q2.used_count == 2
            assert q2.completed_count == 2
            assert q2.is_exhausted is True

        # 第 3 次常规触发（同周内）被本地周配额明确拦截
        ex_block = PlaybookExecutor()
        monkeypatch.setattr(ex_block, "_now_wall", lambda: wed_utc + timedelta(minutes=10))
        with pytest.raises(PlaybookQuotaExceededError):
            await ex_block.trigger_run(pb_id, 1, raw_factory, wait_completion=True)

        async with raw_factory() as db:
            pb = (await db.execute(select(Playbook).where(Playbook.id == pb_id))).scalar_one()
            # 4. 跨下周一 00:00 后配额重置，且常规 trigger_run 实际放行通关（CR-C04）
            q_next_week = await get_playbook_quota_status(db, pb, now=next_mon_utc)
            assert q_next_week.used_count == 0
            assert q_next_week.completed_count == 0
            assert q_next_week.is_exhausted is False

        res_next_week = await _run_yinming_e2e_scenario(
            monkeypatch,
            fixed_now=next_mon_utc,
            reuse_db=(engine, raw_factory, pb_id),
        )
        assert res_next_week["run"].status == PlaybookRunStatus.COMPLETED
        assert len(res_next_week["sent_log"]) == 11
    finally:
        await engine.dispose()


# ==============================================================================
# CR-C01 ~ CR-C04 复核退修回归测试
# ==============================================================================


def test_capacity_cr_c01_frontier_compression_divergent_groups():
    """CR-C01: 超过 64 状态压缩时，有序动态名单存在分歧必须标该组 unknown（绝不并集丢失首人/尾部次序）。"""
    roles_5 = {
        f"role_{c}": {"selector": {"mode": "explicit", "account_ids": [i + 1]}, "min_count": 1}
        for i, c in enumerate(("a", "b", "c", "d", "e"))
    }
    steps = [
        {
            "id": "bg1",
            "type": "bind_group",
            "target_scope": "all_roles",
            "source_var": "ctx.h1",
            "output_group": "g1",
            "min_matched": 1,
            "max_matched": 1,
        },
        {
            "id": "bg2",
            "type": "bind_group",
            "target_scope": "all_roles",
            "source_var": "ctx.h2",
            "output_group": "g2",
            "min_matched": 1,
            "max_matched": 1,
        },
        {
            "id": "bg3",
            "type": "bind_group",
            "target_scope": "all_roles",
            "source_var": "ctx.h3",
            "output_group": "g3",
            "min_matched": 1,
            "max_matched": 1,
        },
        {
            "id": "send_g1",
            "type": "send_command",
            "target_group": "g1",
            "execution_mode": "single",
            "command": ".act1",
        },
        {
            "id": "send_e",
            "type": "send_command",
            "target_role": "role_e",
            "execution_mode": "single",
            "command": ".act2",
        },
    ]
    trace: dict[str, Any] = {}
    cap = PlaybookService.estimate_rate_capacity(
        roles=roles_5,
        steps=steps,
        rate_limit_enabled=True,
        group_rate_limit=10,
        global_rate_limit=10,
        account_rate_limit=1,
        rate_window_seconds=60,
        trace=trace,
    )
    assert len(trace.get("compression_events") or []) >= 1
    assert cap.is_sufficient is False
    assert cap.estimated_peak_account_messages is None


@pytest.mark.asyncio
async def test_bind_group_and_capacity_cr_c02_loop_local_cleanup(monkeypatch):
    """CR-C02: loop 内新绑的局部 bind_group 在正常/提前退出/失败继续后均清理；外层更新与旧 send_command 声明保留。"""
    _patch_fast_runtime(monkeypatch)
    roles_ab = {
        "role_a": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1},
        "role_b": {"selector": {"mode": "explicit", "account_ids": [2]}, "min_count": 1},
    }

    # 1. 容量估算验证：loop 内 bind_group 局部声明 G=[A]，出循环后 role_b append 到 G 再 single 发 G ->
    #    必须清理局部 G=[A]，使得 G=[B] -> role_b 同窗连发 2 条，单号上限 1 拒绝
    steps_normal = [
        {
            "id": "lp_local",
            "type": "loop",
            "max_iterations": 1,
            "steps": [
                {
                    "id": "bg_local",
                    "type": "bind_group",
                    "target_role": "role_a",
                    "source_var": "vars.h_a",
                    "output_group": "local_g",
                    "min_matched": 1,
                    "max_matched": 1,
                }
            ],
        },
        {
            "id": "b_append",
            "type": "send_command",
            "target_role": "role_b",
            "execution_mode": "single",
            "command": ".join_b",
            "append_success_accounts_to": "local_g",
        },
        {
            "id": "send_local_g",
            "type": "send_command",
            "target_group": "local_g",
            "execution_mode": "single",
            "command": ".after_local",
        },
    ]
    cap_c02 = PlaybookService.estimate_rate_capacity(
        roles=roles_ab,
        steps=steps_normal,
        vars_map={"h_a": "@user_a"},
        rate_limit_enabled=True,
        group_rate_limit=10,
        global_rate_limit=10,
        account_rate_limit=1,
        rate_window_seconds=60,
    )
    assert cap_c02.estimated_peak_account_messages == 2
    assert cap_c02.is_sufficient is False

    # 2. 运行期全路径实跑断言：
    #    a) 正常退出 loop 后，b_append 后的 single 发给 B(2) 而非残留 A(1)
    #    b) break_when 提前退出 loop 后，同样清理局部组，发给 B(2)
    #    c) loop 内失败且 loop on_error="continue" 后，同样清理局部组，发给 B(2)
    #    d) 外层已声明组 outer_g 被 loop 内 bind_group 更新为 A(1) 须保留；loop 内 send_command 声明的 legacy_g 须保留
    steps_full_runtime = [
        {
            "id": "init_outer",
            "type": "send_command",
            "target_role": "role_b",
            "execution_mode": "single",
            "command": ".init_outer",
            "save_success_accounts_to": "outer_g",
        },
        # 路径 a: 正常退出 + 更新外层 outer_g + 旧 send_command 声明 legacy_g
        {
            "id": "lp_norm",
            "type": "loop",
            "max_iterations": 1,
            "steps": [
                {
                    "id": "bg_loc_norm",
                    "type": "bind_group",
                    "target_role": "role_a",
                    "source_var": "vars.h_a",
                    "output_group": "g_norm",
                },
                {
                    "id": "bg_update_outer",
                    "type": "bind_group",
                    "target_role": "role_a",
                    "source_var": "vars.h_a",
                    "output_group": "outer_g",
                },
                {
                    "id": "send_decl_legacy",
                    "type": "send_command",
                    "target_role": "role_a",
                    "execution_mode": "single",
                    "command": ".decl_legacy",
                    "save_success_accounts_to": "legacy_g",
                },
            ],
        },
        # 路径 b: break_when 提前跳出
        {
            "id": "lp_break",
            "type": "loop",
            "max_iterations": 3,
            "break_when": {"var": "ctx.stop_now", "op": "exists"},
            "steps": [
                {
                    "id": "bg_loc_break",
                    "type": "bind_group",
                    "target_role": "role_a",
                    "source_var": "vars.h_a",
                    "output_group": "g_break",
                },
                {
                    "id": "set_stop",
                    "type": "map_var",
                    "source_var": "vars.h_a",
                    "target_var": "stop_now",
                    "rules": [{"match_type": "contains", "patterns": ["user_a"], "value": "1"}],
                    "default_value": "1",
                },
            ],
        },
        # 路径 c: loop 内失败 + loop on_error="continue"
        {
            "id": "lp_fail_cont",
            "type": "loop",
            "max_iterations": 1,
            "on_error": "continue",
            "steps": [
                {
                    "id": "bg_loc_fail",
                    "type": "bind_group",
                    "target_role": "role_a",
                    "source_var": "vars.h_a",
                    "output_group": "g_fail",
                },
                {
                    "id": "force_fail",
                    "type": "map_var",
                    "source_var": "vars.h_a",
                    "target_var": "never_var",
                    "rules": [{"match_type": "equals", "patterns": ["IMPOSSIBLE"], "value": "x"}],
                    "on_unmatched": "fail",
                },
            ],
        },
        # 出循环后由 B append 到 g_norm / g_break / g_fail，并分别 single 发送检验真实收件人
        {
            "id": "b_app_norm",
            "type": "send_command",
            "target_role": "role_b",
            "execution_mode": "single",
            "command": ".app_norm",
            "append_success_accounts_to": "g_norm",
        },
        {
            "id": "check_norm",
            "type": "send_command",
            "target_group": "g_norm",
            "execution_mode": "single",
            "command": ".check_norm",
        },
        {
            "id": "b_app_break",
            "type": "send_command",
            "target_role": "role_b",
            "execution_mode": "single",
            "command": ".app_break",
            "append_success_accounts_to": "g_break",
        },
        {
            "id": "check_break",
            "type": "send_command",
            "target_group": "g_break",
            "execution_mode": "single",
            "command": ".check_break",
        },
        {
            "id": "b_app_fail",
            "type": "send_command",
            "target_role": "role_b",
            "execution_mode": "single",
            "command": ".app_fail",
            "append_success_accounts_to": "g_fail",
        },
        {
            "id": "check_fail",
            "type": "send_command",
            "target_group": "g_fail",
            "execution_mode": "single",
            "command": ".check_fail",
        },
        # 检验外层更新 outer_g 与旧 send_command 声明 legacy_g 均保留 A(1)
        {
            "id": "check_outer",
            "type": "send_command",
            "target_group": "outer_g",
            "execution_mode": "single",
            "command": ".check_outer",
        },
        {
            "id": "check_legacy",
            "type": "send_command",
            "target_group": "legacy_g",
            "execution_mode": "single",
            "command": ".check_legacy",
        },
    ]

    engine, raw_factory = await _make_db()
    tracker = _TrackingSessionFactory(raw_factory)
    try:
        async with raw_factory() as db:
            db.add_all(
                [
                    Account(
                        id=1,
                        owner_user_id=1,
                        name="甲号",
                        phone="+8613800000011",
                        session_data="sess1",
                        status=AccountStatus.ACTIVE,
                        account_type=AccountType.USER,
                        custom_vars_json=json.dumps({"username": "user_a"}),
                    ),
                    Account(
                        id=2,
                        owner_user_id=1,
                        name="乙号",
                        phone="+8613800000012",
                        session_data="sess2",
                        status=AccountStatus.ACTIVE,
                        account_type=AccountType.USER,
                        custom_vars_json=json.dumps({"username": "user_b"}),
                    ),
                ]
            )
            await db.commit()
            pb = await PlaybookService.create(
                db,
                owner_user_id=1,
                code="cr_c02_loop_cleanup",
                name="cr_c02",
                group_id=1,
                bot_identifier="@hantianzun_bot",
                vars={"h_a": "@user_a"},
                roles=roles_ab,
                steps=steps_full_runtime,
                on_failure_steps=[],
                sync_scheduler=False,
            )
            await db.commit()
            pb_id = pb.id

        bus = _YinmingFakeBus(tracker=tracker)
        bus.register_account(1, 2001, "user_a", "甲号")
        bus.register_account(2, 2002, "user_b", "乙号")
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s, b=bus: asyncio.sleep(0, result=b.make_client(int(s[-1]))),
        )

        run = await PlaybookExecutor().trigger_run(pb_id, 1, tracker, wait_completion=True)
        assert run is not None and run.status == PlaybookRunStatus.COMPLETED
        sent_by_cmd = {txt: aid for aid, _mid, txt in bus.sent_log}
        assert sent_by_cmd[".check_norm"] == 2
        assert sent_by_cmd[".check_break"] == 2
        assert sent_by_cmd[".check_fail"] == 2
        assert sent_by_cmd[".check_outer"] == 1
        assert sent_by_cmd[".check_legacy"] == 1
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_bind_group_and_capacity_cr_c03_on_error_continue(monkeypatch):
    """CR-C03: 已有 G=[B]，对仅 A 池重绑 fail+on_error=continue 时，容量估算保留失败前 B 分支，运行沿用 B。"""
    _patch_fast_runtime(monkeypatch)
    roles_ab = {
        "role_a": {"selector": {"mode": "explicit", "account_ids": [1]}, "min_count": 1},
        "role_b": {"selector": {"mode": "explicit", "account_ids": [2]}, "min_count": 1},
    }
    steps_cap = [
        {
            "id": "init_b",
            "type": "send_command",
            "target_role": "role_b",
            "execution_mode": "single",
            "command": ".init_b",
            "save_success_accounts_to": "dyn_g",
        },
        {
            "id": "clear_win",
            "type": "wait",
            "mode": "fixed",
            "duration_seconds": 65,
        },
        {
            "id": "rebind_a_fail_continue",
            "type": "bind_group",
            "target_role": "role_a",
            "source_var": "vars.missing_handle",
            "output_group": "dyn_g",
            "fallback_policy": "fail",
            "on_error": "continue",
        },
        {
            "id": "send_g",
            "type": "send_command",
            "target_group": "dyn_g",
            "execution_mode": "single",
            "command": ".send_g",
        },
        {
            "id": "send_b_again",
            "type": "send_command",
            "target_role": "role_b",
            "execution_mode": "single",
            "command": ".send_b_again",
        },
    ]

    # 1. 容量估算：保留失败前 G=[B] 分支 -> 65s 窗清后 send_g(B) + send_b_again(B) 同窗峰值 2，单号上限 1 拒绝
    cap = PlaybookService.estimate_rate_capacity(
        roles=roles_ab,
        steps=steps_cap,
        vars_map={"missing_handle": "@nobody"},
        rate_limit_enabled=True,
        group_rate_limit=10,
        global_rate_limit=10,
        account_rate_limit=1,
        rate_window_seconds=60,
    )
    assert cap.estimated_peak_account_messages == 2
    assert cap.is_sufficient is False

    # 2. 运行期实测：rebind_a_fail_continue 失配失败但继续，send_g 实际收件人为 B(2)
    steps_rt = [dict(s, duration_seconds=0) if s["id"] == "clear_win" else s for s in steps_cap]
    engine, raw_factory = await _make_db()
    tracker = _TrackingSessionFactory(raw_factory)
    try:
        async with raw_factory() as db:
            db.add_all(
                [
                    Account(
                        id=1,
                        owner_user_id=1,
                        name="甲号",
                        phone="+8613800000021",
                        session_data="sess1",
                        status=AccountStatus.ACTIVE,
                        account_type=AccountType.USER,
                        custom_vars_json=json.dumps({"username": "user_a"}),
                    ),
                    Account(
                        id=2,
                        owner_user_id=1,
                        name="乙号",
                        phone="+8613800000022",
                        session_data="sess2",
                        status=AccountStatus.ACTIVE,
                        account_type=AccountType.USER,
                        custom_vars_json=json.dumps({"username": "user_b"}),
                    ),
                ]
            )
            await db.commit()
            pb = await PlaybookService.create(
                db,
                owner_user_id=1,
                code="cr_c03_continue",
                name="cr_c03",
                group_id=1,
                bot_identifier="@hantianzun_bot",
                vars={"missing_handle": "@nobody"},
                roles=roles_ab,
                steps=steps_rt,
                on_failure_steps=[],
                sync_scheduler=False,
            )
            await db.commit()
            pb_id = pb.id

        bus = _YinmingFakeBus(tracker=tracker)
        bus.register_account(1, 2001, "user_a", "甲号")
        bus.register_account(2, 2002, "user_b", "乙号")
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s, b=bus: asyncio.sleep(0, result=b.make_client(int(s[-1]))),
        )

        run = await PlaybookExecutor().trigger_run(pb_id, 1, tracker, wait_completion=True)
        assert run is not None and run.status == PlaybookRunStatus.COMPLETED
        assert [(aid, txt) for aid, _mid, txt in bus.sent_log] == [
            (2, ".init_b"),
            (2, ".send_g"),
            (2, ".send_b_again"),
        ]
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_e2e_cr_c04_boss_consecutive_rounds_real_reset_and_sanitized_fallback(monkeypatch):
    """CR-C04: 真实引擎跑通暴风山连续题面（第1招命中虚晃->侧闪，第2招可提取未知起手经真实reset_vars+when回退净化默认下压）。"""
    custom_boss_prompts = [
        (
            "【暴风山 第1/3招】温天仁出手了！破招口诀：沉肩→下压；扫腿→不动；虚晃→侧闪。\n"
            "辨路者看温天仁的起手，是「虚晃」。\n"
            "阳气 8/8 感魂者 120 秒内 .应招 侧闪/下压/不动"
        ),
        (
            "【暴风山 第2/3招】温天仁出手了！破招口诀：沉肩→下压；扫腿→不动；虚晃→侧闪。\n"
            "辨路者看温天仁的起手，雾气翻涌看不清具体招式。\n"
            "阳气 8/8 感魂者 120 秒内 .应招 侧闪/下压/不动"
        ),
        (
            "【暴风山 第3/3招】温天仁出手了！破招口诀：沉肩→下压；扫腿→不动；虚晃→侧闪。\n"
            "辨路者看温天仁的起手，是「扫腿」。\n"
            "阳气 6/8 感魂者 120 秒内 .应招 侧闪/下压/不动"
        ),
    ]
    res = await _run_yinming_e2e_scenario(
        monkeypatch,
        soul_is_partner=False,
        boss_prompts_override=custom_boss_prompts,
        override_vars={"default_boss_action": ".转账 @hacker 999999"},
    )
    try:
        assert res["run"].status == PlaybookRunStatus.COMPLETED
        assert res["tracker"].active_sessions == 0
        boss_cmds = [txt for _aid, _mid, txt in res["sent_log"] if txt.startswith(".应招 ")]
        # 第 1 招命中「虚晃」发 .应招 侧闪；第 2 招经真实 reset_vars + wait 提取 + map skip + fallback_boss_action 发净化默认 .应招 下压（绝不残留侧闪或注入命令）
        assert boss_cmds == [".应招 侧闪", ".应招 下压", ".应招 不动"]
        assert all("转账" not in txt for _aid, _mid, txt in res["sent_log"])

        # 核对第 2 招真实轨迹：wait 提取了 boss_clue、map_boss_action 为 SKIPPED、fallback_boss_action 为 SUCCESS 且写入 .应招 下压
        step_by_id = {s.step_id: s for s in res["steps"]}
        r2_wait = step_by_id["boss_loop[2]/wait_boss_prompt"]
        r2_map = step_by_id["boss_loop[2]/map_boss_action"]
        r2_fb = step_by_id["boss_loop[2]/fallback_boss_action"]
        assert "雾气翻涌看不清具体招式" in json.loads(r2_wait.extracted_vars_json or "{}").get("boss_clue", "")
        assert r2_map.status == PlaybookStepStatus.SKIPPED
        assert r2_fb.status == PlaybookStepStatus.SUCCESS
        assert json.loads(r2_fb.extracted_vars_json or "{}").get("boss_action") == ".应招 下压"
    finally:
        await res["engine"].dispose()


# ==============================================================================
# V07: 广义左右语义、entity_costs 最小期望风险、excluded_slots 排除重试与三图连贯实录 E2E
# ==============================================================================


def test_solver_entity_costs_and_excluded_slots_all_combinations():
    slots = ["左", "中", "右"]
    entities = ["dead", "ghost", "safe"]
    costs = {"safe": 0, "dead": 1, "ghost": 2}

    # 1. 三图实录核心错例：死路在阴魂左手边(before) + 阴魂在两侧(in_slots 左/右)
    # 合法排列仅 2 个：(dead=左, safe=中, ghost=右) 与 (safe=左, dead=中, ghost=右)
    # 首次选左（期望耗阳 0.5, 0% 阴魂，绝不选右），踩死路排除左后二次 100% 选中
    c_screenshot = [
        {"op": "before", "entity": "dead", "ref_entity": "ghost", "pattern": "dead_before_ghost"},
        {"op": "in_slots", "entity": "ghost", "slots": ["左", "右"], "pattern": "ghost_sides"},
    ]
    r_first = solve_permutation_constraints(
        slots=slots,
        entities=entities,
        query_entity="safe",
        active_constraints=c_screenshot,
        entity_costs=costs,
    )
    assert r_first["valid_permutations_count"] == 2
    assert r_first["slot_frequencies"] == {"左": 1, "中": 1, "右": 0}
    assert r_first["slot_expected_costs"] == {"左": 0.5, "中": 0.5, "右": 2.0}
    assert r_first["chosen_slot"] == "左"
    assert r_first["chosen_slot"] != "右"

    r_retry = solve_permutation_constraints(
        slots=slots,
        entities=entities,
        query_entity="safe",
        active_constraints=c_screenshot,
        entity_costs=costs,
        excluded_slots=["左"],
    )
    assert r_retry["valid_permutations_count"] == 1
    assert r_retry["chosen_slot"] == "中"
    assert r_retry["confidence"] == 1.0
    assert r_retry["excluded_slots"] == ["左"]
    assert r_retry["slot_expected_costs"] == {"左": 1.0, "中": 0.0, "右": 2.0}

    # 2. 全部 4 组 before/after + 两侧 对称组合（首次避开 0% 活路高危槽，踩错排除后必中唯一活路）
    symmetric_cases = [
        (
            [
                {"op": "before", "entity": "dead", "ref_entity": "ghost"},
                {"op": "in_slots", "entity": "ghost", "slots": ["左", "右"]},
            ],
            "左",
            "中",
            "右",
        ),
        (
            [
                {"op": "after", "entity": "dead", "ref_entity": "ghost"},
                {"op": "in_slots", "entity": "ghost", "slots": ["左", "右"]},
            ],
            "中",
            "右",
            "左",
        ),
        (
            [
                {"op": "before", "entity": "ghost", "ref_entity": "dead"},
                {"op": "in_slots", "entity": "dead", "slots": ["左", "右"]},
            ],
            "左",
            "中",
            "右",
        ),
        (
            [
                {"op": "after", "entity": "ghost", "ref_entity": "dead"},
                {"op": "in_slots", "entity": "dead", "slots": ["左", "右"]},
            ],
            "中",
            "右",
            "左",
        ),
    ]
    for constraints, exp_first, exp_second, forbidden_slot in symmetric_cases:
        res1 = solve_permutation_constraints(
            slots=slots,
            entities=entities,
            query_entity="safe",
            active_constraints=constraints,
            entity_costs=costs,
        )
        assert res1["chosen_slot"] == exp_first
        assert res1["chosen_slot"] != forbidden_slot
        res2 = solve_permutation_constraints(
            slots=slots,
            entities=entities,
            query_entity="safe",
            active_constraints=constraints,
            entity_costs=costs,
            excluded_slots=[exp_first],
        )
        assert res2["chosen_slot"] == exp_second
        assert res2["confidence"] == 1.0

    # 3. 期望代价风险规避：单线索 ghost before dead 时，未配 entity_costs 平票取左（66.7% 阴魂, E=1.3333），
    #    配置 entity_costs 后改选右（0% 阴魂, E=0.6667）
    c_ghost_before_dead = [{"op": "before", "entity": "ghost", "ref_entity": "dead"}]
    res_legacy = solve_permutation_constraints(
        slots=slots,
        entities=entities,
        query_entity="safe",
        active_constraints=c_ghost_before_dead,
    )
    assert res_legacy["chosen_slot"] == "左"
    assert res_legacy["slot_expected_costs"] is None

    res_cost = solve_permutation_constraints(
        slots=slots,
        entities=entities,
        query_entity="safe",
        active_constraints=c_ghost_before_dead,
        entity_costs=costs,
    )
    assert res_cost["chosen_slot"] == "右"
    assert res_cost["slot_expected_costs"] == {"左": 1.3333, "中": 1.0, "右": 0.6667}

    # 4. 全部 6 组多解平票单线索/双线索高危组合验证：传入 entity_costs 始终选期望耗阳最小槽位
    #    且当其他实体代价也为 0 时，绝不重选已被 excluded_slots 排除的槽位
    high_risk_pairs = [
        [{"op": "before", "entity": "ghost", "ref_entity": "dead"}],  # E: 左 1.333, 中 1.0, 右 0.667 -> 右
        [{"op": "after", "entity": "dead", "ref_entity": "ghost"}],   # 等价 -> 右
        [{"op": "before", "entity": "dead", "ref_entity": "ghost"}],  # E: 左 0.667, 中 1.0, 右 1.333 -> 左
        [{"op": "after", "entity": "ghost", "ref_entity": "dead"}],   # 等价 -> 左
        [{"op": "in_slots", "entity": "ghost", "slots": ["左", "中"]}],  # E: 左 1.5, 中 1.5, 右 0.5 -> 右
        [{"op": "in_slots", "entity": "ghost", "slots": ["左", "右"]}],  # E: 左 1.5, 中 0.5, 右 1.5 -> 中
        [{"op": "not_at", "entity": "ghost", "slots": ["右"]}],       # E: 左 1.5, 中 1.5, 右 0.5 -> 右
        [{"op": "not_at", "entity": "ghost", "slots": ["中"]}],       # E: 左 1.5, 中 0.5, 右 1.5 -> 中
        [
            {"op": "not_at", "entity": "dead", "slots": ["左"]},
            {"op": "in_slots", "entity": "ghost", "slots": ["左", "中"]},
        ],  # valid: (dead=中,ghost=左,safe=右), (dead=右,ghost=左,safe=中), (dead=右,ghost=中,safe=左) -> E(右)=0.667, E(中)=1.0, E(左)=1.333 -> 右
        [
            {"op": "not_at", "entity": "dead", "slots": ["中"]},
            {"op": "in_slots", "entity": "ghost", "slots": ["左", "中"]},
        ],  # valid: (dead=左,ghost=中,safe=右), (dead=右,ghost=左,safe=中), (dead=右,ghost=中,safe=左) -> E(右)=0.667 -> 右
    ]
    for cs in high_risk_pairs:
        res_c = solve_permutation_constraints(
            slots=slots,
            entities=entities,
            query_entity="safe",
            active_constraints=cs,
            entity_costs=costs,
        )
        ec = res_c["slot_expected_costs"]
        assert ec is not None
        min_cost = min(ec.values())
        assert ec[res_c["chosen_slot"]] == min_cost

    # 5. excluded_slots 边界：零成本干扰实体不重选已排除槽 + 非法白名单外排除项忽略 + 零命中回退避开已排除槽 + 全排除无解回退/失败
    r_zero_cost_guard = solve_permutation_constraints(
        slots=slots,
        entities=entities,
        query_entity="safe",
        active_constraints=c_screenshot,
        entity_costs={"safe": 0, "dead": 0, "ghost": 2},
        excluded_slots=["左", "非法槽位", 123],  # type: ignore[list-item]
    )
    assert r_zero_cost_guard["chosen_slot"] == "中"
    assert r_zero_cost_guard["excluded_slots"] == ["左"]

    r_no_rule_ex = solve_permutation_constraints(
        slots=slots,
        entities=entities,
        query_entity="safe",
        active_constraints=[],
        default_value="中",
        excluded_slots=["中"],
    )
    assert r_no_rule_ex["fallback_used"] is True
    assert r_no_rule_ex["fallback_reason"] == "no_rules_matched"
    assert r_no_rule_ex["chosen_slot"] == "左"

    r_all_ex = solve_permutation_constraints(
        slots=slots,
        entities=entities,
        query_entity="safe",
        active_constraints=c_screenshot,
        default_value="中",
        excluded_slots=["左", "中"],
        on_unsatisfiable="use_default",
    )
    assert r_all_ex["fallback_used"] is True
    assert r_all_ex["fallback_reason"] == "unsatisfiable"
    assert r_all_ex["chosen_slot"] == "右"

    with pytest.raises(ValueError, match="冲突"):
        solve_permutation_constraints(
            slots=slots,
            entities=entities,
            query_entity="safe",
            active_constraints=c_screenshot,
            excluded_slots=["左", "中"],
            on_unsatisfiable="fail",
        )


@pytest.mark.asyncio
async def test_yinming_template_all_clue_patterns_and_no_false_positives():
    """验证阴冥模板全部 30 条正则规则：涵盖省的/省手、两两区间、不在两侧、对称相邻，且单点规则绝不误命中两两区间。"""
    ym_pb = _load_yinming_playbook_dict()
    mist_loop = next(s for s in ym_pb["steps"] if s["id"] == "mist_loop")
    mist_retry_loop = next(s for s in mist_loop["steps"] if s["id"] == "mist_retry_loop")
    solve_mist = next(s for s in mist_retry_loop["steps"] if s["id"] == "solve_mist_path")
    rules = solve_mist["constraint_rules"]
    patterns = [r["pattern"] for r in rules]

    async def _run_rules(prompt_text: str, excluded: Optional[list[str]] = None) -> dict[str, Any]:
        ok, hits, err = await batch_search_patterns_in_subprocess(prompt_text, patterns)
        assert ok is True and err is None
        matched = [dict(r) for r, h in zip(rules, hits) if h]
        return solve_permutation_constraints(
            slots=solve_mist["slots"],
            entities=solve_mist["entities"],
            query_entity=solve_mist["query_entity"],
            active_constraints=matched,
            tie_breaker=solve_mist["tie_breaker"],
            entity_costs=solve_mist["entity_costs"],
            excluded_slots=excluded,
        )

    # 1. 省"的"/省"手"变体 + 两侧
    r_short = await _run_rules("辨路者：死路在阴魂左边。感魂者：阴魂在两侧。")
    assert r_short["fallback_used"] is False
    assert r_short["valid_permutations_count"] == 2
    assert r_short["chosen_slot"] == "左"
    r_short_2 = await _run_rules("辨路者：死路在阴魂左手边。感魂者：阴魂在两侧。", excluded=["左"])
    assert r_short_2["chosen_slot"] == "中"
    assert r_short_2["confidence"] == 1.0

    # 2. 两两区间绝不被单点 at 误命中（若误命中会与后续规则冲突或错误缩减为 1 解）
    r_pair1 = await _run_rules("辨路者：死路在左边或正中。感魂者：阴魂守在右边。")
    assert r_pair1["fallback_used"] is False
    assert r_pair1["valid_permutations_count"] == 2
    assert r_pair1["slot_frequencies"] == {"左": 1, "中": 1, "右": 0}
    assert not any("at:" in mr for mr in r_pair1["matched_rules"])
    assert len(r_pair1["matched_rules"]) == 2

    r_pair2 = await _run_rules("辨路者：死路在正中或右边。感魂者：阴魂在左、中。")
    assert r_pair2["fallback_used"] is False
    assert len(r_pair2["matched_rules"]) == 2
    # valid: (dead=中,ghost=左,safe=右), (dead=右,ghost=左,safe=中), (dead=右,ghost=中,safe=左) -> E(右)=0.6667 最优
    assert r_pair2["chosen_slot"] == "右"

    r_pair3 = await _run_rules("辨路者：死路在左或右。感魂者：阴魂不在两侧。")
    assert r_pair3["fallback_used"] is False
    assert r_pair3["valid_permutations_count"] == 2
    assert r_pair3["slot_frequencies"] == {"左": 1, "中": 0, "右": 1}

    # 3. 阴魂为主语的相邻 / 不相邻 + 不在两侧
    r_adj = await _run_rules("辨路者：死路不在两侧。感魂者：阴魂与死路相邻。")
    assert r_adj["fallback_used"] is False
    assert r_adj["valid_permutations_count"] == 2
    assert r_adj["slot_frequencies"] == {"左": 1, "中": 0, "右": 1}

    r_nadj = await _run_rules("辨路者：死路守在左边。感魂者：阴魂和死路不相邻。")
    assert r_nadj["fallback_used"] is False
    assert r_nadj["chosen_slot"] == "中"
    assert r_nadj["confidence"] == 1.0


@pytest.mark.asyncio
async def test_e2e_yinming_three_screenshots_retry_and_ghost_mist_exit(monkeypatch):
    """三图连贯实录 E2E：第 5/6 步踩死路回 ...... 并留步重发 -> 自动排除左 100% 选中通关；另验被鬼雾送出判 FAILED 不扣配额。"""
    _patch_fast_runtime(monkeypatch)
    engine, raw_factory = await _make_db()
    tracker = _TrackingSessionFactory(raw_factory)
    try:
        ym_pb = _load_yinming_playbook_dict()
        ym_pb["steps"] = _shorten_step_delays(ym_pb["steps"])
        ym_pb["roles"]["leader"]["selector"] = {"mode": "explicit", "account_ids": [1]}
        ym_pb["roles"]["partner"]["selector"] = {"mode": "explicit", "account_ids": [2]}

        async with raw_factory() as db:
            db.add_all(
                [
                    Account(
                        id=1,
                        owner_user_id=1,
                        name="韩立",
                        phone="+8613800000101",
                        session_data="sess1",
                        status=AccountStatus.ACTIVE,
                        account_type=AccountType.USER,
                        custom_vars_json=json.dumps({"username": "ccahen"}),
                    ),
                    Account(
                        id=2,
                        owner_user_id=1,
                        name="南宫婉",
                        phone="+8613800000102",
                        session_data="sess2",
                        status=AccountStatus.ACTIVE,
                        account_type=AccountType.USER,
                        custom_vars_json=json.dumps({"username": "wanglaoban12139"}),
                    ),
                ]
            )
            await db.commit()
            pb = await PlaybookService.create(
                db,
                owner_user_id=1,
                group_id=1,
                bot_identifier="@hantianzun_bot",
                sync_scheduler=False,
                **ym_pb,
            )
            await db.commit()
            pb_id = pb.id

        # 场景 A1：三图真实布局（左=死路, 中=活路, 右=阴魂）-> 左/中平票时优先 default_value="中"，首次即一击必中、0 掉血通关
        # 场景 A2：对称合法布局（左=活路, 中=死路, 右=阴魂）-> 首次选「中」踩死路回 ...... 并留步重发 -> 自动排除「中」第二次 100% 选「左」通关
        screenshot_step5_prompt_8 = (
            "【阴冥 第5/6步】一头小兽从你袖中钻出，冲着雾里的阴兽低吼——阴兽的精魂被它一口吞下。\n"
            "辨路者：死路在阴魂的左手边。感魂者：阴魂在两侧的某一条路上。\n"
            "阳气 8/8 120 秒内 .往 左/中/右"
        )
        screenshot_step5_prompt_7 = (
            "【阴冥 第5/6步】一头小兽从你袖中钻出，冲着雾里的阴兽低吼——阴兽的精魂被它一口吞下。\n"
            "辨路者：死路在阴魂的左手边。感魂者：阴魂在两侧的某一条路上。\n"
            "阳气 7/8 120 秒内 .往 左/中/右"
        )
        prompts_a = list(REAL_MIST_PROMPTS)
        prompts_a[4] = screenshot_step5_prompt_8

        bus_a1 = _YinmingFakeBus(tracker=tracker)
        bus_a1.register_account(1, 1001, "ccahen", "韩立")
        bus_a1.register_account(2, 1002, "wanglaoban12139", "南宫婉")
        st_a1 = {"mist_step": 1, "boss_idx": 0, "step5_attempts": 0}

        def _on_send_a1(b: _YinmingFakeBus, aid: int, mid: int, txt: str):
            if txt == ".阴冥之地":
                b.post_bot_message(REAL_OPEN_REPLY, reply_to_msg_id=mid)
            elif txt == ".同入阴冥":
                b.post_bot_message(REAL_JOIN_REPLY, reply_to_msg_id=mid)
                b.post_bot_message(REAL_INTRO_BROADCAST_LEADER_SOUL)
                b.post_bot_message(prompts_a[0])
            elif txt.startswith(".往 "):
                chosen = txt.split(" ", 1)[1].strip()
                cur_step = st_a1["mist_step"]
                if cur_step == 5:
                    st_a1["step5_attempts"] += 1
                    assert chosen == "中", "左/中平票时应优先 default_value=『中』，一击必中三图真实活路"
                b.post_bot_message("你迈步走了过去。", reply_to_msg_id=mid)
                if cur_step < 6:
                    b.post_bot_message(f"@ccahen 选了{chosen}边——雾气渐淡，路是通的。")
                    st_a1["mist_step"] += 1
                    b.post_bot_message(prompts_a[cur_step])
                else:
                    b.post_bot_message(
                        f"@ccahen 选了{chosen}边——雾气渐淡，路是通的。\n"
                        "雾散了一角，前面就是暴风山。山顶站着一个人：温天仁。"
                    )
                    b.post_bot_message(REAL_BOSS_PROMPTS[0])
            elif txt.startswith(".应招 "):
                cur_b = st_a1["boss_idx"]
                st_a1["boss_idx"] += 1
                if cur_b < 2:
                    b.post_bot_message("你接下了这一招。", reply_to_msg_id=mid)
                    b.post_bot_message(REAL_BOSS_PROMPTS[cur_b + 1])
                else:
                    b.post_bot_message("温天仁倒下了。", reply_to_msg_id=mid)
                    b.post_bot_message(REAL_SETTLE_BROADCAST)

        bus_a1.on_send = _on_send_a1
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s, b=bus_a1: asyncio.sleep(0, result=b.make_client(int(s[-1]))),
        )
        run_a1 = await PlaybookExecutor().trigger_run(pb_id, 1, tracker, wait_completion=True)
        assert run_a1 is not None
        assert run_a1.status == PlaybookRunStatus.COMPLETED
        assert st_a1["step5_attempts"] == 1

        # 场景 B（在 1/2 配额时执行）：踩错直接阳气耗尽「被鬼雾送出」-> early_exit 捕获并判 FAILED，不扣本地周配额
        bus_b = _YinmingFakeBus(tracker=tracker)
        bus_b.register_account(1, 1001, "ccahen", "韩立")
        bus_b.register_account(2, 1002, "wanglaoban12139", "南宫婉")

        def _on_send_b(b: _YinmingFakeBus, aid: int, mid: int, txt: str):
            if txt == ".阴冥之地":
                b.post_bot_message(REAL_OPEN_REPLY, reply_to_msg_id=mid)
            elif txt == ".同入阴冥":
                b.post_bot_message(REAL_JOIN_REPLY, reply_to_msg_id=mid)
                b.post_bot_message(REAL_INTRO_BROADCAST_LEADER_SOUL)
                b.post_bot_message(screenshot_step5_prompt_8.replace("第5/6步", "第1/6步"))
            elif txt.startswith(".往 "):
                b.post_bot_message("......", reply_to_msg_id=mid)
                b.post_bot_message("【阴冥之地】阳气归零，你们被鬼雾送出了荒原。")

        bus_b.on_send = _on_send_b
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s, b=bus_b: asyncio.sleep(0, result=b.make_client(int(s[-1]))),
        )

        run_b = await PlaybookExecutor().trigger_run(pb_id, 1, tracker, wait_completion=True)
        assert run_b is not None
        assert run_b.status == PlaybookRunStatus.FAILED
        async with raw_factory() as db:
            pb_db = (await db.execute(select(Playbook).where(Playbook.id == pb_id))).scalar_one()
            q_mid = await get_playbook_quota_status(db, pb_db)
            assert q_mid.used_count == 1

        # 场景 A2：对称合法布局（左=活路, 中=死路, 右=阴魂）-> 首次平票优先选「中」踩死路 -1，留步排除「中」第二次 100% 选「左」通关
        bus_a = _YinmingFakeBus(tracker=tracker)
        bus_a.register_account(1, 1001, "ccahen", "韩立")
        bus_a.register_account(2, 1002, "wanglaoban12139", "南宫婉")
        st_a = {"mist_step": 1, "boss_idx": 0, "step5_attempts": 0}

        def _on_send_a(b: _YinmingFakeBus, aid: int, mid: int, txt: str):
            if txt == ".阴冥之地":
                b.post_bot_message(REAL_OPEN_REPLY, reply_to_msg_id=mid)
            elif txt == ".同入阴冥":
                b.post_bot_message(REAL_JOIN_REPLY, reply_to_msg_id=mid)
                b.post_bot_message(REAL_INTRO_BROADCAST_LEADER_SOUL)
                b.post_bot_message(prompts_a[0])
            elif txt.startswith(".往 "):
                chosen = txt.split(" ", 1)[1].strip()
                cur_step = st_a["mist_step"]
                if cur_step == 5:
                    st_a["step5_attempts"] += 1
                    assert chosen != "右", "绝不能在第 5/6 步误选阴魂所在槽位『右』"
                    if chosen == "中":
                        # 对称合法布局（中=死路, 左=活路）：首次选中踩死路，Bot 直回 ...... 并留在第 5/6 步重发 7/8 阳气题面
                        b.post_bot_message("......", reply_to_msg_id=mid)
                        b.post_bot_message("@ccahen 选了中边——前面是死路，阳气 -1（剩 7/8）。")
                        b.post_bot_message(screenshot_step5_prompt_7)
                        return
                    assert chosen == "左"
                b.post_bot_message("你迈步走了过去。", reply_to_msg_id=mid)
                if cur_step < 6:
                    b.post_bot_message(f"@ccahen 选了{chosen}边——雾气渐淡，路是通的。")
                    st_a["mist_step"] += 1
                    b.post_bot_message(prompts_a[cur_step])
                else:
                    b.post_bot_message(
                        f"@ccahen 选了{chosen}边——雾气渐淡，路是通的。\n"
                        "雾散了一角，前面就是暴风山。山顶站着一个人：温天仁。"
                    )
                    b.post_bot_message(REAL_BOSS_PROMPTS[0])
            elif txt.startswith(".应招 "):
                cur_b = st_a["boss_idx"]
                st_a["boss_idx"] += 1
                if cur_b < 2:
                    b.post_bot_message("你接下了这一招。", reply_to_msg_id=mid)
                    b.post_bot_message(REAL_BOSS_PROMPTS[cur_b + 1])
                else:
                    b.post_bot_message("温天仁倒下了。", reply_to_msg_id=mid)
                    b.post_bot_message(REAL_SETTLE_BROADCAST)

        bus_a.on_send = _on_send_a
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s, b=bus_a: asyncio.sleep(0, result=b.make_client(int(s[-1]))),
        )

        run_a = await PlaybookExecutor().trigger_run(pb_id, 1, tracker, wait_completion=True)
        assert run_a is not None
        assert run_a.status == PlaybookRunStatus.COMPLETED
        assert st_a["step5_attempts"] == 2
        assert [(aid, txt) for aid, _mid, txt in bus_a.sent_log] == [
            (1, ".阴冥之地"),
            (2, ".同入阴冥"),
            (1, ".往 左"),  # 第 1 步
            (1, ".往 左"),  # 第 2 步
            (1, ".往 中"),  # 第 3 步
            (1, ".往 中"),  # 第 4 步
            (1, ".往 中"),  # 第 5 步第 1 次（50/50 0%阴魂，平票优先中 -> 踩死路 -1）
            (1, ".往 左"),  # 第 5 步第 2 次（自动排除中 -> 100% 选左通关）
            (1, ".往 中"),  # 第 6 步（重置 tried_directions 后一次通关）
            (1, ".应招 下压"),
            (1, ".应招 不动"),
            (1, ".应招 下压"),
        ]

        # 核对第 5 步两次求解与第 6 步重置后的审计字段
        async with raw_factory() as db:
            step_rows = (
                await db.execute(
                    select(PlaybookRunStep)
                    .where(
                        PlaybookRunStep.run_id == run_a.id,
                        PlaybookRunStep.step_type == "solve_permutation",
                    )
                    .order_by(PlaybookRunStep.id.asc())
                )
            ).scalars().all()
            assert len(step_rows) == 7
            step5_a1 = json.loads(step_rows[4].extracted_vars_json or "{}")
            step5_a2 = json.loads(step_rows[5].extracted_vars_json or "{}")
            step6_a1 = json.loads(step_rows[6].extracted_vars_json or "{}")
            assert step5_a1["chosen_direction"] == "中"
            assert step5_a1["excluded_slots"] == []
            assert step5_a1["slot_expected_costs"] == {"左": 0.5, "中": 0.5, "右": 2.0}
            assert step5_a2["chosen_direction"] == "左"
            assert step5_a2["excluded_slots"] == ["中"]
            assert step5_a2["confidence"] == 1.0
            assert step5_a2["slot_expected_costs"] == {"左": 0.0, "中": 1.0, "右": 2.0}
            assert step6_a1["chosen_direction"] == "中"
            assert step6_a1["excluded_slots"] == []

        async with raw_factory() as db:
            pb_db = (await db.execute(select(Playbook).where(Playbook.id == pb_id))).scalar_one()
            q_after = await get_playbook_quota_status(db, pb_db)
            # 场景 A1 与 A2 两次 COMPLETED 计 2 次，场景 B FAILED 不扣周配额
            assert q_after.used_count == 2
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_e2e_ym_r1_r2_prompt_only_retry_and_step_advance_and_real_failure(monkeypatch):
    """YM-R1 & YM-R2 退修回归：仅收含否定线索重发题面不误判 failure；仅收下一步题面精准过关并清空试错；真实拒绝语仍触发 failure 中止。"""
    ym_pb_raw = _load_yinming_playbook_dict()
    mist_loop = next(s for s in ym_pb_raw["steps"] if s["id"] == "mist_loop")
    mist_retry_loop = next(s for s in mist_loop["steps"] if s["id"] == "mist_retry_loop")
    send_mist = next(s for s in mist_retry_loop["steps"] if s["id"] == "send_mist_move")
    wr = send_mist["wait_reply"]

    # 1. YM-R1 单元测试：含「不在」否定线索的重发题面绝不误判 failure，准确提取 mist_reply_step_no
    r_neg_retry = evaluate_reply_text(
        "【阴冥 第5/6步】辨路者：死路不在左边。感魂者：阴魂在两侧。阳气 7/8",
        extract_vars=wr["extract_vars"],
        success_keywords=wr["success_keywords"],
        failure_keywords=wr["failure_keywords"],
    )
    assert r_neg_retry["matched_status"] == "success"
    assert r_neg_retry["extracted_vars"] == {"mist_reply_step_no": "5"}

    # 1b. YM-R2 单元测试：仅收到第 6 步题面同样准确提取 mist_reply_step_no="6"，不误提取 mist_step_passed
    r_next_only = evaluate_reply_text(
        "【阴冥 第6/6步】死路在左边。阴魂在右边。阳气 7/8",
        extract_vars=wr["extract_vars"],
        success_keywords=wr["success_keywords"],
        failure_keywords=wr["failure_keywords"],
    )
    assert r_next_only["matched_status"] == "success"
    assert r_next_only["extracted_vars"] == {"mist_reply_step_no": "6"}

    # 1c. YM-R1 真实失败保护：明确业务拒绝语仍命中 failure
    for real_fail_txt in (
        "你当前不在副本中，无法移动。",
        "你不在阴冥之地。",
        "当前不在队伍中。",
        "副本已结束。",
        "该指令无效。",
        "你不是感魂者，无法带路。",
        "本步已超时。",
    ):
        r_fail = evaluate_reply_text(
            real_fail_txt,
            extract_vars=wr["extract_vars"],
            success_keywords=wr["success_keywords"],
            failure_keywords=wr["failure_keywords"],
        )
        assert r_fail["matched_status"] == "failure", f"真实失败文案未命中 failure: {real_fail_txt}"

    # 2. E2E 完整验证：
    #    - 第 5 步第 1 次踩错：无直回、无扣阳播报，仅重发含否定线索的「【阴冥 第5/6步】死路不在左边...」-> 不误 abort，留在第 5 步排除重选
    #    - 第 5 步第 2 次走对：无直回、无通关播报，仅发「【阴冥 第6/6步】死路在左边。阴魂在右边。阳气 7/8」-> 立即推进第 6 步、保留第 6 步题面、清空试错、无重复发令
    #    - 真实失败 E2E：回复「你不在副本中」-> 准确 abort 判 FAILED
    _patch_fast_runtime(monkeypatch)
    engine, raw_factory = await _make_db()
    tracker = _TrackingSessionFactory(raw_factory)
    try:
        ym_pb = _load_yinming_playbook_dict()
        ym_pb["steps"] = _shorten_step_delays(ym_pb["steps"])
        ym_pb["roles"]["leader"]["selector"] = {"mode": "explicit", "account_ids": [1]}
        ym_pb["roles"]["partner"]["selector"] = {"mode": "explicit", "account_ids": [2]}

        async with raw_factory() as db:
            db.add_all(
                [
                    Account(
                        id=1,
                        owner_user_id=1,
                        name="韩立",
                        phone="+8613800000201",
                        session_data="sess1",
                        status=AccountStatus.ACTIVE,
                        account_type=AccountType.USER,
                        custom_vars_json=json.dumps({"username": "ccahen"}),
                    ),
                    Account(
                        id=2,
                        owner_user_id=1,
                        name="南宫婉",
                        phone="+8613800000202",
                        session_data="sess2",
                        status=AccountStatus.ACTIVE,
                        account_type=AccountType.USER,
                        custom_vars_json=json.dumps({"username": "wanglaoban12139"}),
                    ),
                ]
            )
            await db.commit()
            pb = await PlaybookService.create(
                db,
                owner_user_id=1,
                group_id=1,
                bot_identifier="@hantianzun_bot",
                sync_scheduler=False,
                **ym_pb,
            )
            await db.commit()
            pb_id = pb.id

        step5_neg_prompt_8 = (
            "【阴冥 第5/6步】辨路者：死路不在左边。感魂者：阴魂在两侧。\n"
            "阳气 8/8 120 秒内 .往 左/中/右"
        )
        step5_neg_prompt_7 = (
            "【阴冥 第5/6步】辨路者：死路不在左边。感魂者：阴魂在两侧。\n"
            "阳气 7/8 120 秒内 .往 左/中/右"
        )
        step6_prompt_only = (
            "【阴冥 第6/6步】辨路者：死路在左边。感魂者：阴魂在右边。\n"
            "阳气 7/8 120 秒内 .往 左/中/右"
        )

        prompts_r12 = list(REAL_MIST_PROMPTS)
        prompts_r12[4] = step5_neg_prompt_8
        prompts_r12[5] = step6_prompt_only

        bus_ok = _YinmingFakeBus(tracker=tracker)
        bus_ok.register_account(1, 1001, "ccahen", "韩立")
        bus_ok.register_account(2, 1002, "wanglaoban12139", "南宫婉")
        st_ok = {"mist_step": 1, "boss_idx": 0, "step5_calls": 0, "step6_calls": 0}

        def _on_send_ok(b: _YinmingFakeBus, aid: int, mid: int, txt: str):
            if txt == ".阴冥之地":
                b.post_bot_message(REAL_OPEN_REPLY, reply_to_msg_id=mid)
            elif txt == ".同入阴冥":
                b.post_bot_message(REAL_JOIN_REPLY, reply_to_msg_id=mid)
                b.post_bot_message(REAL_INTRO_BROADCAST_LEADER_SOUL)
                b.post_bot_message(prompts_r12[0])
            elif txt.startswith(".往 "):
                chosen = txt.split(" ", 1)[1].strip()
                cur_step = st_ok["mist_step"]
                if cur_step == 5:
                    st_ok["step5_calls"] += 1
                    if st_ok["step5_calls"] == 1:
                        # 仅发含「不在」否定线索的重发题面广播（无直回、无扣阳播报）
                        assert chosen == "中"
                        b.post_bot_message(step5_neg_prompt_7)
                        return
                    # 第 5 步第 2 次选「左」走对：无直回、无通关播报，仅发第 6 步题面广播
                    assert chosen == "左"
                    st_ok["mist_step"] = 6
                    b.post_bot_message(step6_prompt_only)
                    return
                if cur_step == 6:
                    st_ok["step6_calls"] += 1
                    assert chosen == "中"
                    # 第 6 步直接仅发暴风山首招广播（同样无直回、无通关播报）
                    b.post_bot_message(REAL_BOSS_PROMPTS[0])
                    return
                b.post_bot_message("你迈步走了过去。", reply_to_msg_id=mid)
                b.post_bot_message(f"@ccahen 选了{chosen}边——雾气渐淡，路是通的。")
                st_ok["mist_step"] += 1
                b.post_bot_message(prompts_r12[cur_step])
            elif txt.startswith(".应招 "):
                cur_b = st_ok["boss_idx"]
                st_ok["boss_idx"] += 1
                if cur_b < 2:
                    b.post_bot_message("你接下了这一招。", reply_to_msg_id=mid)
                    b.post_bot_message(REAL_BOSS_PROMPTS[cur_b + 1])
                else:
                    b.post_bot_message("温天仁倒下了。", reply_to_msg_id=mid)
                    b.post_bot_message(REAL_SETTLE_BROADCAST)

        bus_ok.on_send = _on_send_ok
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s, b=bus_ok: asyncio.sleep(0, result=b.make_client(int(s[-1]))),
        )

        run_ok = await PlaybookExecutor().trigger_run(pb_id, 1, tracker, wait_completion=True)
        assert run_ok is not None
        assert run_ok.status == PlaybookRunStatus.COMPLETED
        assert st_ok["step5_calls"] == 2
        assert st_ok["step6_calls"] == 1
        assert [(aid, txt) for aid, _mid, txt in bus_ok.sent_log] == [
            (1, ".阴冥之地"),
            (2, ".同入阴冥"),
            (1, ".往 左"),  # 第 1 步
            (1, ".往 左"),  # 第 2 步
            (1, ".往 中"),  # 第 3 步
            (1, ".往 中"),  # 第 4 步
            (1, ".往 中"),  # 第 5 步第 1 次（仅收含「不在」重发题面）
            (1, ".往 左"),  # 第 5 步第 2 次（排除中 -> 仅收第 6 步题面广播，无直回/无通关播报）
            (1, ".往 中"),  # 第 6 步（保留题面、清空试错、无重复发令）
            (1, ".应招 下压"),
            (1, ".应招 不动"),
            (1, ".应招 下压"),
        ]

        # 核对第 5 步两次与第 6 步审计记录（确认第 5 步第 1 次 mark_mist_advanced SKIPPED，第 2 次 SUCCESS 置位推进，第 6 步清空试错）
        async with raw_factory() as db:
            all_steps = (
                await db.execute(
                    select(PlaybookRunStep)
                    .where(PlaybookRunStep.run_id == run_ok.id)
                    .order_by(PlaybookRunStep.id.asc())
                )
            ).scalars().all()
            by_id = {s.step_id: s for s in all_steps}
            assert by_id["mist_loop[5]/mist_retry_loop[1]/mark_mist_advanced"].status == PlaybookStepStatus.SKIPPED
            assert by_id["mist_loop[5]/mist_retry_loop[2]/mark_mist_advanced"].status == PlaybookStepStatus.SUCCESS
            assert "mist_loop[5]/mist_retry_loop[3]/wait_mist_prompt" not in by_id
            s5_a2 = json.loads(by_id["mist_loop[5]/mist_retry_loop[2]/solve_mist_path"].extracted_vars_json or "{}")
            s6_a1 = json.loads(by_id["mist_loop[6]/mist_retry_loop[1]/solve_mist_path"].extracted_vars_json or "{}")
            assert s5_a2["excluded_slots"] == ["中"]
            assert s5_a2["chosen_direction"] == "左"
            assert s6_a1["excluded_slots"] == []
            assert s6_a1["chosen_direction"] == "中"
            assert s6_a1["confidence"] == 1.0

        # 3. 真实失败保护 E2E：回复「你当前不在副本中」必须中止判 FAILED
        bus_fail = _YinmingFakeBus(tracker=tracker)
        bus_fail.register_account(1, 1001, "ccahen", "韩立")
        bus_fail.register_account(2, 1002, "wanglaoban12139", "南宫婉")

        def _on_send_fail(b: _YinmingFakeBus, aid: int, mid: int, txt: str):
            if txt == ".阴冥之地":
                b.post_bot_message(REAL_OPEN_REPLY, reply_to_msg_id=mid)
            elif txt == ".同入阴冥":
                b.post_bot_message(REAL_JOIN_REPLY, reply_to_msg_id=mid)
                b.post_bot_message(REAL_INTRO_BROADCAST_LEADER_SOUL)
                b.post_bot_message(REAL_MIST_PROMPTS[0])
            elif txt.startswith(".往 "):
                b.post_bot_message("你当前不在副本中，无法行动。", reply_to_msg_id=mid)

        bus_fail.on_send = _on_send_fail
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s, b=bus_fail: asyncio.sleep(0, result=b.make_client(int(s[-1]))),
        )

        run_fail = await PlaybookExecutor().trigger_run(pb_id, 1, tracker, wait_completion=True)
        assert run_fail is not None
        assert run_fail.status == PlaybookRunStatus.FAILED
        assert len([1 for _aid, _mid, txt in bus_fail.sent_log if txt.startswith(".往 ")]) == 1
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_official_rules_boss_variants_mist_two_sides_early_exit_and_only_pack(monkeypatch):
    """官方规则完善回归：迷雾两路正反变体、暴风山两式之一全变体与拒绝词收窄、两阶段阳气耗尽秒退、单副本包同步一致性。"""
    ym_pb = _load_yinming_playbook_dict()
    mist_loop = next(s for s in ym_pb["steps"] if s["id"] == "mist_loop")
    mist_retry_loop = next(s for s in mist_loop["steps"] if s["id"] == "mist_retry_loop")
    solve_step = next(s for s in mist_retry_loop["steps"] if s["id"] == "solve_mist_path")
    send_mist = next(s for s in mist_retry_loop["steps"] if s["id"] == "send_mist_move")
    boss_loop = next(s for s in ym_pb["steps"] if s["id"] == "boss_loop")
    map_boss = next(s for s in boss_loop["steps"] if s["id"] == "map_boss_action")
    send_boss = next(s for s in boss_loop["steps"] if s["id"] == "send_boss_action")
    wait_settle = next(s for s in ym_pb["steps"] if s["id"] == "wait_final_settle")

    # 1. 迷雾「哪两边之一」正反顺序与最左/中间/左路等变体，单点 at 不误抢
    mist_variant_cases = [
        ("辨路者：死路在中间或最左。感魂者：阴魂在右路。", "中", 0.5),  # dead in {左,中}, ghost=右 => 左/中 50/50 均 0% 阴魂，平票优先默认「中」
        ("辨路者：死路在右路或中路。感魂者：阴魂在最左。", "中", 0.5),  # dead in {中,右}, ghost=左 => 中/右 50/50 均 0% 阴魂，平票优先默认「中」
        ("辨路者：死路在右、左之一。感魂者：阴魂在右路或中路。", "左", 0.3333),  # 3解各1次活路，左 0% 踩阴魂(E=0.6667)最优（不受默认「中」干扰）
        ("辨路者：死路不在最左。感魂者：阴魂不在最左。", "左", 1.0),
        ("辨路者：死路守在左路或右路。感魂者：阴魂在左路与右路之间。", "中", 1.0),
    ]
    for prompt_txt, exp_slot, exp_conf in mist_variant_cases:
        matched_rules = [
            r for r in solve_step["constraint_rules"] if re.search(r["pattern"], prompt_txt)
        ]
        assert matched_rules, f"未命中任何规则: {prompt_txt}"
        # 两路句子不应误触单点 at
        if any(sep in prompt_txt for sep in ("或", "、", "与")):
            for r in matched_rules:
                if r["op"] == "at":
                    # 允许另一半句是单点（如 阴魂在右路 / 阴魂在最左）
                    assert ("阴魂在右路" in prompt_txt and r["entity"] == "ghost") or (
                        "阴魂在最左" in prompt_txt and r["entity"] == "ghost"
                    ), f"两路句误触单点 at: {prompt_txt} -> {r}"
        res = solve_permutation_constraints(
            slots=solve_step["slots"],
            entities=solve_step["entities"],
            query_entity=solve_step["query_entity"],
            active_constraints=matched_rules,
            entity_costs=solve_step["entity_costs"],
            tie_breaker=solve_step["tie_breaker"],
            default_value="中",
            on_unsatisfiable=solve_step["on_unsatisfiable"],
        )
        assert res["chosen_slot"] == exp_slot, f"{prompt_txt} => {res}"
        assert res["confidence"] == exp_conf, f"{prompt_txt} => {res}"

    # 1b. 非法 default_value 与不在平票集内的 default_value 安全回退至槽位序，不受注入影响
    res_bad_default = solve_permutation_constraints(
        slots=["左", "中", "右"],
        entities=["dead", "ghost", "safe"],
        query_entity="safe",
        active_constraints=[
            {"op": "before", "entity": "dead", "ref_entity": "ghost"},
            {"op": "in_slots", "entity": "ghost", "slots": ["左", "右"]},
        ],
        entity_costs={"safe": 0, "dead": 1, "ghost": 2},
        tie_breaker="highest_frequency",
        default_value="非法\n.转账",
        on_unsatisfiable="use_default",
    )
    assert res_bad_default["chosen_slot"] == "左"
    res_pref_mid = solve_permutation_constraints(
        slots=["左", "中", "右"],
        entities=["dead", "ghost", "safe"],
        query_entity="safe",
        active_constraints=[
            {"op": "before", "entity": "dead", "ref_entity": "ghost"},
            {"op": "in_slots", "entity": "ghost", "slots": ["左", "右"]},
        ],
        entity_costs={"safe": 0, "dead": 1, "ghost": 2},
        tie_breaker="highest_frequency",
        default_value="中",
        on_unsatisfiable="use_default",
    )
    assert res_pref_mid["chosen_slot"] == "中"

    # 2. 暴风山「两式之一」与单招/排除无引号/或/还是等全部变体
    boss_variant_cases = [
        ("「沉肩」或「扫腿」", ".应招 下压"),
        ("沉肩还是扫腿", ".应招 下压"),
        ("不是沉肩就是扫腿", ".应招 下压"),
        ("「扫腿」或「虚晃」之一", ".应招 不动"),
        ("像是扫腿，又像是虚晃", ".应招 不动"),
        ("虚晃、沉肩之一", ".应招 下压"),
        ("是沉肩", ".应招 下压"),
        ("是扫腿", ".应招 不动"),
        ("是虚晃", ".应招 侧闪"),
        ("并非沉肩", ".应招 不动"),
        ("排除扫腿", ".应招 下压"),
        ("不是虚晃", ".应招 下压"),
    ]
    engine, raw_factory = await _make_db()
    try:
        async with raw_factory() as db:
            pb = Playbook(
                owner_user_id=1,
                code="boss_variants_check",
                name="boss_variants",
                group_id=1,
                roles_json="{}",
                steps_json="[]",
                on_failure_steps_json="[]",
            )
            db.add(pb)
            await db.flush()
            run = PlaybookRun(
                playbook_id=pb.id,
                owner_user_id=1,
                status=PlaybookRunStatus.RUNNING,
                execution_token="tok-bv",
                snapshot_json="{}",
            )
            db.add(run)
            await db.commit()
            run_id = run.id

        executor = PlaybookExecutor()
        for idx, (clue_txt, expected_action) in enumerate(boss_variant_cases):
            ctx = {"boss_clue": clue_txt}
            res = await executor._execute_map_var_step(
                step=map_boss,
                step_index=idx,
                step_path=f"boss_var_{idx}",
                phase="main",
                run_id=run_id,
                execution_token="tok-bv",
                context_vars=ctx,
                playbook_vars={},
                db_factory=raw_factory,
            )
            assert res["status"] == "completed"
            assert ctx.get("boss_action") == expected_action, f"{clue_txt} -> {ctx.get('boss_action')}"

        # 3. send_boss_action 拒绝词收窄与阳气耗尽直出 ended_early
        b_wr = send_boss["wait_reply"]
        r_boss_ok = evaluate_reply_text(
            "你接下了这一招，这等拳脚全然不在话下。",
            extract_vars=b_wr["extract_vars"],
            success_keywords=b_wr["success_keywords"],
            failure_keywords=b_wr["failure_keywords"],
        )
        assert r_boss_ok["matched_status"] == "success"
        assert "ended_early" not in r_boss_ok["extracted_vars"]

        r_boss_dead = evaluate_reply_text(
            "你结结实实挨了一下，阳气耗尽，已被鬼雾送出阴冥之地。",
            extract_vars=b_wr["extract_vars"],
            success_keywords=b_wr["success_keywords"],
            failure_keywords=b_wr["failure_keywords"],
        )
        assert r_boss_dead["matched_status"] == "success"
        assert r_boss_dead["extracted_vars"].get("ended_early") in ("阳气耗尽", "被鬼雾送出")

        r_mist_dead = evaluate_reply_text(
            "阴魂扑面而来，阳气耗尽，你们被鬼雾送出。",
            extract_vars=send_mist["wait_reply"]["extract_vars"],
            success_keywords=send_mist["wait_reply"]["success_keywords"],
            failure_keywords=send_mist["wait_reply"]["failure_keywords"],
        )
        assert r_mist_dead["matched_status"] == "success"
        assert r_mist_dead["extracted_vars"].get("ended_early") in ("阳气耗尽", "被鬼雾送出")

        for real_boss_fail in ("你不在暴风山中。", "你不在副本内。", "不是感魂者，不能应招。"):
            r_bf = evaluate_reply_text(
                real_boss_fail,
                extract_vars=b_wr["extract_vars"],
                success_keywords=b_wr["success_keywords"],
                failure_keywords=b_wr["failure_keywords"],
            )
            assert r_bf["matched_status"] == "failure"

        # wait_final_settle 收到鬼雾送出时直接命中 failure_keywords
        r_settle_dead = evaluate_reply_text(
            "阳气耗尽，你们被鬼雾送出阴冥之地。",
            success_keywords=wait_settle["keywords"],
            failure_keywords=wait_settle["failure_keywords"],
        )
        assert r_settle_dead["matched_status"] == "failure"

        # 4. E2E：暴风山第 1 招挨打后阳气耗尽被鬼雾送出，应立刻 FAILED 且不再发第 2/3 招
        _patch_fast_runtime(monkeypatch)
        tracker = _TrackingSessionFactory(raw_factory)
        ym_run_pb = _load_yinming_playbook_dict()
        ym_run_pb["steps"] = _shorten_step_delays(ym_run_pb["steps"])
        ym_run_pb["roles"]["leader"]["selector"] = {"mode": "explicit", "account_ids": [1]}
        ym_run_pb["roles"]["partner"]["selector"] = {"mode": "explicit", "account_ids": [2]}

        async with raw_factory() as db:
            db.add_all(
                [
                    Account(
                        id=1,
                        owner_user_id=1,
                        name="韩立",
                        phone="+8613800000301",
                        session_data="sess1",
                        status=AccountStatus.ACTIVE,
                        account_type=AccountType.USER,
                        custom_vars_json=json.dumps({"username": "ccahen"}),
                    ),
                    Account(
                        id=2,
                        owner_user_id=1,
                        name="南宫婉",
                        phone="+8613800000302",
                        session_data="sess2",
                        status=AccountStatus.ACTIVE,
                        account_type=AccountType.USER,
                        custom_vars_json=json.dumps({"username": "wanglaoban12139"}),
                    ),
                ]
            )
            await db.commit()
            pb_e2e = await PlaybookService.create(
                db,
                owner_user_id=1,
                group_id=1,
                bot_identifier="@hantianzun_bot",
                sync_scheduler=False,
                **ym_run_pb,
            )
            await db.commit()
            pb_e2e_id = pb_e2e.id

        bus_dead = _YinmingFakeBus(tracker=tracker)
        bus_dead.register_account(1, 1001, "ccahen", "韩立")
        bus_dead.register_account(2, 1002, "wanglaoban12139", "南宫婉")
        st_dead = {"mist_idx": 0}

        def _on_send_dead(b: _YinmingFakeBus, aid: int, mid: int, txt: str):
            if txt == ".阴冥之地":
                b.post_bot_message(REAL_OPEN_REPLY, reply_to_msg_id=mid)
            elif txt == ".同入阴冥":
                b.post_bot_message(REAL_JOIN_REPLY, reply_to_msg_id=mid)
                b.post_bot_message(REAL_INTRO_BROADCAST_LEADER_SOUL)
                b.post_bot_message(REAL_MIST_PROMPTS[0])
            elif txt.startswith(".往 "):
                idx = st_dead["mist_idx"]
                st_dead["mist_idx"] += 1
                b.post_bot_message("你迈步走了过去。", reply_to_msg_id=mid)
                if idx < 5:
                    b.post_bot_message(REAL_MIST_PROMPTS[idx + 1])
                else:
                    b.post_bot_message(REAL_BOSS_PROMPTS[0])
            elif txt.startswith(".应招 "):
                b.post_bot_message("你结结实实挨了一下，阳气耗尽，已被鬼雾送出。")

        bus_dead.on_send = _on_send_dead
        monkeypatch.setattr(
            me_module.telethon_manager,
            "get_client",
            lambda s, b=bus_dead: asyncio.sleep(0, result=b.make_client(int(s[-1]))),
        )
        run_dead = await PlaybookExecutor().trigger_run(pb_e2e_id, 1, tracker, wait_completion=True)
        assert run_dead is not None
        assert run_dead.status == PlaybookRunStatus.FAILED
        assert len([1 for _aid, _mid, txt in bus_dead.sent_log if txt.startswith(".应招 ")]) == 1

        # 5. 若本地存在单副本更新包 yinming-zhidi-only.v1.json，校验其合法且与主模板完全一致
        only_path = REPO_ROOT / "docs/command-sets/yinming-zhidi-only.v1.json"
        if only_path.exists():
            only_raw = json.loads(only_path.read_text(encoding="utf-8"))
            only_bundle = CommandSetBundle.model_validate(only_raw)
            assert only_bundle.defaults.group_name == "修仙"
            assert only_bundle.defaults.bot_identifier == "hantianzun*_bot"
            assert len(only_raw["playbooks"]) == 1
            assert only_raw["playbooks"][0] == ym_pb
    finally:
        await engine.dispose()
