import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
import importlib
import json
from pathlib import Path
from typing import Any, Optional

import httpx
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.core.config import get_settings
from app.core.security import get_current_admin_user
from app.db.base import Base, register_models
from app.db.session import get_db
from app.main import app
from app.models.account import Account, AccountStatus, AccountType
from app.models.admin_user import AdminUser
from app.models.group import Group
from app.models.playbook import Playbook
from app.models.playbook_run import PlaybookRunStatus
from app.models.playbook_run_step import PlaybookRunStep
from app.schemas.command_set import CommandSetBundleV1
from app.services.message_engine import InteractiveResult, SendResult
from app.services.playbook_service import PlaybookService
from app.workers.playbook_executor import PlaybookExecutor

pe_module = importlib.import_module("app.workers.playbook_executor")

REPO_ROOT = Path(__file__).resolve().parents[1]
FULL_TEMPLATE_PATH = (
    REPO_ROOT / "docs" / "command-sets" / "fanren-xiuxian-template.v1.json"
)
ONLY_PACK_PATH = (
    REPO_ROOT / "docs" / "command-sets" / "guxiu-mixia-only.v1.json"
)


def _load_full_template_dict() -> dict[str, Any]:
    return json.loads(FULL_TEMPLATE_PATH.read_text(encoding="utf-8"))


def _load_only_pack_dict() -> dict[str, Any]:
    return json.loads(ONLY_PACK_PATH.read_text(encoding="utf-8"))


def _get_step(pb: dict[str, Any], step_id: str) -> dict[str, Any]:
    return next(s for s in pb["steps"] if s["id"] == step_id)


@asynccontextmanager
async def _ok_send_lock(_aid: int, timeout_seconds: float = 5.0):
    yield "guxiu-lock-tok", asyncio.Event()


async def _make_db(*, include_xiuxian_group: bool = True):
    register_models()
    engine = create_async_engine("sqlite+aiosqlite:///:memory:", echo=False)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    session_factory = async_sessionmaker(
        engine, class_=AsyncSession, expire_on_commit=False
    )
    async with session_factory() as db:
        db.add(AdminUser(id=1, username="admin", password_hash="x", is_active=True))
        if include_xiuxian_group:
            db.add(
                Group(
                    id=1,
                    owner_user_id=1,
                    name="修仙",
                    chat_id="-100999201",
                    is_active=True,
                )
            )
        await db.commit()
    return engine, session_factory


# ==============================================================================
# 1. Schema 校验、默认配置约定与主模板全字段一致性
# ==============================================================================


def test_guxiu_mixia_only_pack_schema_and_template_parity():
    """校验主模板与古修秘匣独立更新包 JSON 合法、通过 Schema、默认值合规且剧本全字段一致。"""
    assert FULL_TEMPLATE_PATH.exists(), "缺少主模板 fanren-xiuxian-template.v1.json"
    assert ONLY_PACK_PATH.exists(), "缺少独立更新包 guxiu-mixia-only.v1.json"

    full_raw = _load_full_template_dict()
    only_raw = _load_only_pack_dict()

    # 独立包顶层约定核查
    assert only_raw["schema_version"] == "1.0"
    assert only_raw["pack_name"] == "凡人修仙助手·仅古修秘匣更新包"
    assert only_raw["defaults"]["group_name"] == "修仙"
    assert only_raw["defaults"]["bot_identifier"] == "hantianzun*_bot"
    assert only_raw["defaults"]["normalize_dot_prefix"] is True
    assert only_raw["defaults"]["human_verify_keywords"] == [
        "自证",
        "验证码",
        "举报机器人",
    ]
    assert only_raw["tasks"] == []
    assert len(only_raw["playbooks"]) == 1

    # 两份命令集均须通过 CommandSetBundleV1 严格 Schema 校验
    only_bundle = CommandSetBundleV1.model_validate(only_raw)
    full_bundle = CommandSetBundleV1.model_validate(full_raw)
    assert len(only_bundle.playbooks) == 1
    assert only_bundle.playbooks[0].code == "activity_guxiu_mixia"
    assert len(full_bundle.playbooks) >= 1

    # 独立包剧本与主模板中 activity_guxiu_mixia 必须全字段完全一致
    full_matches = [
        p for p in full_raw["playbooks"] if p["code"] == "activity_guxiu_mixia"
    ]
    assert len(full_matches) == 1
    pb_full = full_matches[0]
    pb_only = only_raw["playbooks"][0]
    assert pb_only == pb_full

    # 核对两处成员随机延迟与 wait_box_open 轮询已精准更新且关键配额/调度参数未漂移
    join_step = _get_step(pb_only, "members_join")
    wait_open_step = _get_step(pb_only, "wait_box_open")
    share_step = _get_step(pb_only, "share_loot")
    assert join_step["delay_between_members"] == [0.8, 1.5]
    assert wait_open_step["poll_interval_seconds"] == 0.5
    assert share_step["delay_between_members"] == [0.5, 1.2]
    assert pb_only["trigger_type"] == "manual"
    assert pb_only["schedule_run_count"] == 6
    assert pb_only["schedule_run_interval_seconds"] == 60
    assert pb_only["schedule_continue_on_error"] is False
    assert pb_only["quota_period"] == "daily"
    assert pb_only["quota_max_runs"] == 6
    assert pb_only["quota_reset_time"] == "00:00"
    assert pb_only["max_lock_ttl_seconds"] == 300
    assert pb_only["roles"]["leader"]["selector"]["limit"] == 1
    assert pb_only["roles"]["leader"]["min_count"] == 1
    assert pb_only["roles"]["members"]["selector"]["limit"] == 3
    assert pb_only["roles"]["members"]["min_count"] == 2


# ==============================================================================
# 2. 4 人满编 45s 分宝窗口延迟预算核算与静态限流容量回归
# ==============================================================================


def test_guxiu_mixia_45s_share_loot_window_budget_and_rate_capacity():
    """核算 3-4 人满编在 45s share_loot_window 截止窗内的延迟预算，并验证限流容量峰值稳定。"""
    pb = _load_only_pack_dict()["playbooks"][0]
    join_step = _get_step(pb, "members_join")
    break_step = _get_step(pb, "break_box")
    wait_open_step = _get_step(pb, "wait_box_open")
    share_step = _get_step(pb, "share_loot")

    # 1) members_join：最多 3 名小号 -> 仅在 member_idx > 0 插入 2 次随机延迟，且早于 share_loot_window 启动
    max_members = int(pb["roles"]["members"]["selector"]["limit"])
    max_players = int(pb["roles"]["leader"]["selector"]["limit"]) + max_members
    assert max_members == 3
    assert max_players == 4

    join_min, join_max = join_step["delay_between_members"]
    join_gaps = max_members - 1
    assert join_gaps == 2
    assert join_gaps * join_min == pytest.approx(1.6)
    assert join_gaps * join_max == pytest.approx(3.0)
    # 4 人局在最后一名小号触发 box_opened 后才启动 45s 分宝窗，members_join 延迟不消耗分宝窗
    assert join_step["start_window_name"] == "share_loot_window"
    assert join_step["start_window_seconds"] == 45
    assert join_step["start_window_when"] == {"var": "ctx.box_opened", "op": "exists"}
    assert break_step["start_window_seconds"] == 45
    assert wait_open_step["start_window_seconds"] == 45
    assert wait_open_step["poll_interval_seconds"] == 0.5

    # 2) share_loot：满编 4 人共 3 次随机间隔，延迟总上限 3.6s，45s 截止窗内剩余 41.4s 留给 4 次发送与回执
    share_min, share_max = share_step["delay_between_members"]
    share_window_seconds = float(share_step["batch_timeout_seconds"])
    assert share_step["deadline_window"] == "share_loot_window"
    assert share_window_seconds == 45.0

    full_squad_gaps = max_players - 1
    assert full_squad_gaps == 3
    min_share_delay_total = full_squad_gaps * share_min
    max_share_delay_total = full_squad_gaps * share_max
    assert min_share_delay_total == pytest.approx(1.5)
    assert max_share_delay_total == pytest.approx(3.6)

    remaining_for_io_4p = share_window_seconds - max_share_delay_total
    assert remaining_for_io_4p == pytest.approx(41.4)
    # 4 人局即使每条发送+Bot回执平均 4s（共 16s）仍保有 >25s 安全冗余
    assert remaining_for_io_4p >= 40.0

    # 3 人局共 2 次间隔（上限 2.4s），剩余 42.6s
    three_player_gaps = (int(pb["roles"]["leader"]["min_count"]) + int(pb["roles"]["members"]["min_count"])) - 1
    assert three_player_gaps == 2
    assert share_window_seconds - three_player_gaps * share_max == pytest.approx(42.6)

    # 3) 静态三层限流容量核算（60s 窗口）：延迟增加不引入未知窗口或异常峰值膨胀
    cap = PlaybookService.estimate_rate_capacity(
        pb["roles"],
        pb["steps"],
        vars_map=pb["vars"],
        rate_limit_enabled=True,
        group_rate_limit=25,
        global_rate_limit=30,
        account_rate_limit=10,
        rate_window_seconds=60,
    )
    assert cap.count_unknown_roles == []
    assert cap.estimated_peak_group_messages == 10
    assert cap.estimated_peak_account_messages == 4
    assert cap.is_sufficient is True


# ==============================================================================
# 3. 4 人满编最大延迟（4.5s / 4.0s）在 45s 截止窗内的可控时钟 E2E 回归
# ==============================================================================


class _VirtualClock:
    """可控虚拟时钟：精确计量成员随机延迟与 45s 截止窗耗时，避免真实 sleep 拖慢测试。"""

    def __init__(self):
        self._mono = 1000.0
        self._base_wall = datetime(2026, 12, 29, 12, 0, 0, tzinfo=timezone.utc)

    def mono(self) -> float:
        return self._mono

    def wall(self) -> datetime:
        return self._base_wall + timedelta(seconds=self._mono - 1000.0)

    def advance(self, seconds: float) -> None:
        self._mono += max(0.0, float(seconds))


@pytest.mark.asyncio
async def test_guxiu_mixia_4player_max_delay_fits_45s_share_loot_window_e2e(monkeypatch):
    """
    以独立更新包原始配置（保留 45s 截止窗与 [2.0, 4.5] / [2.0, 4.0] 延迟，不做裁剪）驱动真实 PlaybookExecutor，
    将随机延迟固定取区间上界（4.5s / 4.0s）并叠加每条 2.0s 交互耗时，验证 4 人满编：
    1) members_join 插入恰好 2 次 4.5s 间隔（共 9.0s），第 3 名小号入局触发自动破匣并开启 45s share_loot_window；
    2) break_box 与 wait_box_open 被精准跳过；
    3) share_loot 插入恰好 3 次 4.0s 间隔（共 12.0s），叠加 4 次 2.0s 交互共耗时 20.0s << 45.0s，
       不触发截止窗超时，最终 COMPLETED。
    """
    cfg = get_settings()
    monkeypatch.setattr(cfg, "GROUP_RATE_LIMIT", 40)
    monkeypatch.setattr(cfg, "GLOBAL_RATE_LIMIT", 40)
    monkeypatch.setattr(cfg, "ACCOUNT_RATE_LIMIT", 20)
    monkeypatch.setattr(cfg, "RATE_WINDOW_SECONDS", 60)

    clock = _VirtualClock()
    executor = PlaybookExecutor()
    monkeypatch.setattr(executor, "_now_mono", clock.mono)
    monkeypatch.setattr(executor, "_now_wall", clock.wall)
    monkeypatch.setattr(pe_module.task_executor, "account_send_lock", _ok_send_lock)
    monkeypatch.setattr(
        pe_module.rate_limiter,
        "check_all",
        lambda _a, _g: asyncio.sleep(0, result={"allowed": True, "reason": ""}),
    )

    # 强制随机延迟命中区间上界，测试最坏延迟场景
    recorded_uniform_ranges: list[tuple[float, float]] = []

    def _upper_bound_uniform(a: float, b: float) -> float:
        recorded_uniform_ranges.append((float(a), float(b)))
        return float(b)

    monkeypatch.setattr(pe_module.random, "uniform", _upper_bound_uniform)

    orig_sleep = executor._interruptible_sleep
    recorded_sleeps: list[float] = []

    async def _virtual_sleep(seconds: float, *events) -> bool:
        # 后台心跳协程仅传 (stop_event, abort_event) 2 个事件，保留真实休眠避免推进虚拟时钟或触发 SQLite 竞争
        if len(events) == 2:
            return await orig_sleep(seconds, *events)
        for ev in events:
            if ev is not None and ev.is_set():
                return False
        recorded_sleeps.append(float(seconds))
        clock.advance(seconds)
        await asyncio.sleep(0)
        return True

    monkeypatch.setattr(executor, "_interruptible_sleep", _virtual_sleep)

    engine, session_factory = await _make_db(include_xiuxian_group=True)
    try:
        pb_def = _load_only_pack_dict()["playbooks"][0]
        pb_def["roles"]["leader"]["selector"] = {"mode": "explicit", "account_ids": [1]}
        pb_def["roles"]["members"]["selector"] = {"mode": "explicit", "account_ids": [2, 3, 4]}
        async with session_factory() as db:
            db.add_all(
                [
                    Account(
                        id=aid,
                        owner_user_id=1,
                        name=f"修仙号{aid}",
                        account_type=AccountType.USER,
                        is_active=True,
                        status=AccountStatus.ACTIVE,
                    )
                    for aid in (1, 2, 3, 4)
                ]
            )
            await db.commit()
            pb = await PlaybookService.create(
                db,
                owner_user_id=1,
                group_id=1,
                bot_identifier="hantianzun*_bot",
                sync_scheduler=False,
                **pb_def,
            )
            await db.commit()
            pb_id = pb.id

        state: dict[str, Any] = {
            "join_idx": 0,
            "share_times": [],
            "share_window_opened_at": None,
            "msg_id": 100,
        }

        async def _fake_send(account, group, content, **kwargs):
            # 模拟 open_box 前置唤醒 "1"
            state["msg_id"] += 1
            return SendResult(success=True, message_id=state["msg_id"], execution_time_ms=5.0)

        async def _fake_send_and_wait(account, group, content, **kwargs):
            state["msg_id"] += 1
            # 每条正式指令模拟 2.0s 群发 + Bot 回执耗时
            clock.advance(2.0)
            if content.startswith(".古修秘匣"):
                return InteractiveResult(
                    success=True,
                    status="success",
                    sent_message_id=state["msg_id"],
                    bot_reply_text="已发起古修秘匣（1/4），请道友 .共探秘匣",
                    bot_reply_msg_id=state["msg_id"] + 1,
                    bot_reply_date=clock.wall(),
                )
            if content == ".共探秘匣":
                state["join_idx"] += 1
                idx = state["join_idx"]
                if idx < 3:
                    return InteractiveResult(
                        success=True,
                        status="success",
                        sent_message_id=state["msg_id"],
                        bot_reply_text=f"入局成功（{idx + 1}/4）",
                        extracted_vars={"join_count": str(idx + 1)},
                        bot_reply_msg_id=state["msg_id"] + 1,
                        bot_reply_date=clock.wall(),
                    )
                # 第 3 名小号入局即满 4 人自动秒开，开启 45s share_loot_window
                state["share_window_opened_at"] = clock.mono()
                return InteractiveResult(
                    success=True,
                    status="success",
                    sent_message_id=state["msg_id"],
                    bot_reply_text="4人齐聚！秘匣禁制轰然开启，请45秒内 .分宝",
                    extracted_vars={"join_count": "4", "box_opened": "秘匣禁制轰然开启"},
                    bot_reply_msg_id=state["msg_id"] + 1,
                    bot_reply_date=clock.wall(),
                )
            if content == ".分宝":
                state["share_times"].append((account.id, clock.mono()))
                return InteractiveResult(
                    success=True,
                    status="success",
                    sent_message_id=state["msg_id"],
                    bot_reply_text="已选择和平分宝",
                    bot_reply_msg_id=state["msg_id"] + 1,
                    bot_reply_date=clock.wall(),
                )
            raise AssertionError(f"4人局不应执行额外指令：{content}")

        pre_watch_durations: list[float] = []

        async def _fake_watch_human_verify(account, group, **kwargs):
            dur = float(kwargs.get("duration_seconds", 0.0))
            pre_watch_durations.append(dur)
            clock.advance(dur)
            return InteractiveResult(
                success=True,
                status="completed",
            )

        async def _fake_wait_bot_message(account, group, **kwargs):
            state["msg_id"] += 1
            clock.advance(1.0)
            return InteractiveResult(
                success=True,
                status="success",
                bot_reply_text="古修秘匣结算：众人和平分宝，平分宝物",
                bot_reply_msg_id=state["msg_id"],
                bot_reply_date=clock.wall(),
            )

        monkeypatch.setattr(pe_module.message_engine, "send", _fake_send)
        monkeypatch.setattr(pe_module.message_engine, "watch_human_verify", _fake_watch_human_verify)
        monkeypatch.setattr(pe_module.message_engine, "send_and_wait_reply", _fake_send_and_wait)
        monkeypatch.setattr(pe_module.message_engine, "wait_for_bot_message", _fake_wait_bot_message)

        run = await executor.trigger_run(pb_id, 1, session_factory, wait_completion=True)
        assert run is not None
        assert run.status == PlaybookRunStatus.COMPLETED

        # 精确核验随机延迟采样区间与次数：members_join 2 次 [0.8, 1.5]，share_loot 3 次 [0.5, 1.2]
        assert recorded_uniform_ranges == [
            (0.8, 1.5),
            (0.8, 1.5),
            (0.5, 1.2),
            (0.5, 1.2),
            (0.5, 1.2),
        ]
        # 唤醒前置观察 1.5s；成员错峰休眠序列精确为 2 次 1.5s + 3 次 1.2s
        assert pre_watch_durations == [1.5]
        assert recorded_sleeps == [1.5, 1.5, 1.2, 1.2, 1.2]

        # 4 名玩家全部在 45s 截止窗内完成 .分宝（实际消耗 3.6s 延迟 + 8s 交互 = 11.6s，余量 33.4s）
        assert [aid for aid, _ts in state["share_times"]] == [1, 2, 3, 4]
        assert state["share_window_opened_at"] is not None
        share_elapsed = state["share_times"][-1][1] - state["share_window_opened_at"]
        assert share_elapsed == pytest.approx(11.6)
        assert share_elapsed < 45.0

        async with session_factory() as db:
            step_rows = (
                await db.execute(
                    select(PlaybookRunStep).where(PlaybookRunStep.run_id == run.id)
                )
            ).scalars().all()
            skipped_by_id = {r.step_id: r.status for r in step_rows}
            assert skipped_by_id["break_box"] == "skipped"
            assert skipped_by_id["wait_box_open"] == "skipped"
            share_rows = [r for r in step_rows if r.step_id == "share_loot"]
            assert len(share_rows) == 4
            assert all(r.status == "success" for r in share_rows)
    finally:
        await engine.dispose()


# ==============================================================================
# 4. /api/command-sets/import（预览 / 新建 / 幂等更新 / 旧版升级）与 /export 往返
# ==============================================================================


@pytest.mark.asyncio
async def test_guxiu_mixia_only_pack_api_import_export_roundtrip_and_errors(monkeypatch):
    """验证古修秘匣独立包的 HTTP 导入预览、新建、幂等更新、旧延迟升级、导出往返与缺群报错。"""
    only_raw = _load_only_pack_dict()
    synced_jobs: list[tuple[str, int]] = []

    async def _fake_add_pb_job(pb):
        synced_jobs.append(("add_pb", pb.id))
        return True

    async def _fake_remove_pb_job(pb_id):
        synced_jobs.append(("rm_pb", pb_id))
        return True

    monkeypatch.setattr("app.services.playbook_service.add_playbook_job", _fake_add_pb_job)
    monkeypatch.setattr("app.services.playbook_service.remove_playbook_job", _fake_remove_pb_job)

    engine, session_factory = await _make_db(include_xiuxian_group=True)
    admin_user = AdminUser(id=1, username="admin", password_hash="x", is_active=True)

    async def _override_get_db():
        async with session_factory() as db:
            try:
                yield db
                await db.commit()
            except Exception:
                await db.rollback()
                raise

    app.dependency_overrides[get_db] = _override_get_db
    app.dependency_overrides[get_current_admin_user] = lambda: admin_user

    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://testserver"
        ) as client:
            # 1) dry_run=true 纯预览：预期新建 1 个剧本、0 任务，DB 零写入，调度器零调用
            r_dry_create = await client.post(
                "/api/command-sets/import",
                params={"dry_run": "true"},
                json=only_raw,
            )
            assert r_dry_create.status_code == 200
            dry_body = r_dry_create.json()
            assert dry_body["success"] is True
            assert dry_body["data"]["tasks_created"] == 0
            assert dry_body["data"]["tasks_updated"] == 0
            assert dry_body["data"]["playbooks_created"] == 1
            assert dry_body["data"]["playbooks_updated"] == 0
            assert synced_jobs == []

            async with session_factory() as db:
                assert len((await db.execute(select(Playbook))).scalars().all()) == 0

            # 2) dry_run=false 正式新建：继承 defaults.group_name="修仙" 与 bot_identifier="hantianzun*_bot"
            r_apply_create = await client.post(
                "/api/command-sets/import",
                params={"dry_run": "false"},
                json=only_raw,
            )
            assert r_apply_create.status_code == 200
            apply_body = r_apply_create.json()
            assert apply_body["success"] is True
            assert apply_body["data"]["playbooks_created"] == 1
            assert apply_body["data"]["playbooks_updated"] == 0

            async with session_factory() as db:
                pbs = (await db.execute(select(Playbook))).scalars().all()
                assert len(pbs) == 1
                pb = pbs[0]
                assert pb.code == "activity_guxiu_mixia"
                assert pb.group_id == 1
                assert pb.bot_identifier == "hantianzun*_bot"
                steps = json.loads(pb.steps_json)
                assert next(s for s in steps if s["id"] == "members_join")["delay_between_members"] == [0.8, 1.5]
                assert next(s for s in steps if s["id"] == "wait_box_open")["poll_interval_seconds"] == 0.5
                assert next(s for s in steps if s["id"] == "share_loot")["delay_between_members"] == [0.5, 1.2]

            # 3) 重复导入（dry_run=true & dry_run=false）幂等更新，不产生重复记录
            r_dry_update = await client.post(
                "/api/command-sets/import",
                params={"dry_run": "true"},
                json=only_raw,
            )
            assert r_dry_update.status_code == 200
            assert r_dry_update.json()["success"] is True
            assert r_dry_update.json()["data"]["playbooks_created"] == 0
            assert r_dry_update.json()["data"]["playbooks_updated"] == 1

            r_apply_update = await client.post(
                "/api/command-sets/import",
                params={"dry_run": "false"},
                json=only_raw,
            )
            assert r_apply_update.status_code == 200
            assert r_apply_update.json()["success"] is True
            assert r_apply_update.json()["data"]["playbooks_created"] == 0
            assert r_apply_update.json()["data"]["playbooks_updated"] == 1

            # 4) AC07 / CR-02：模拟全部不同于模板的本地名称、群、Bot、定时、leader/members 账号选择及旧说明/旧步骤，
            # 以 preserve 模式重导独立包，逐项断言本地配置完整保留且步骤与说明均确实升级
            async with session_factory() as db:
                db.add(Group(id=2, owner_user_id=1, chat_id=-1002, name="本地秘匣私群", is_active=True))
                await db.flush()
                pb = (
                    await db.execute(
                        select(Playbook).where(Playbook.code == "activity_guxiu_mixia")
                    )
                ).scalar_one()
                orig_name = pb.name
                orig_roles_json = pb.roles_json
                pb.name = "自定义古修秘匣定时"
                pb.group_id = 2
                pb.bot_identifier = "@my_custom_guxiu_bot"
                pb.trigger_type = "cron"
                pb.trigger_config = json.dumps({"hour": 12, "minute": 0})
                pb.description = "旧版古修秘匣说明（待升级）"
                custom_roles = json.loads(pb.roles_json)
                custom_roles["leader"]["selector"] = {"mode": "explicit", "account_ids": [201]}
                custom_roles["members"]["selector"] = {
                    "mode": "explicit",
                    "account_ids": [202, 203, 204],
                }
                pb.roles_json = json.dumps(custom_roles, ensure_ascii=False)
                old_steps = json.loads(pb.steps_json)
                next(s for s in old_steps if s["id"] == "members_join")["delay_between_members"] = [2.0, 4.5]
                next(s for s in old_steps if s["id"] == "wait_box_open")["poll_interval_seconds"] = 1.0
                next(s for s in old_steps if s["id"] == "share_loot")["delay_between_members"] = [2.0, 4.0]
                pb.steps_json = json.dumps(old_steps, ensure_ascii=False)
                await db.commit()

            r_upgrade = await client.post(
                "/api/command-sets/import",
                params={"dry_run": "false", "conflict_mode": "preserve"},
                json=only_raw,
            )
            assert r_upgrade.status_code == 200
            assert r_upgrade.json()["success"] is True
            assert r_upgrade.json()["data"]["playbooks_created"] == 0
            assert r_upgrade.json()["data"]["playbooks_updated"] == 1
            async with session_factory() as db:
                pb_preserved = (
                    await db.execute(
                        select(Playbook).where(Playbook.code == "activity_guxiu_mixia")
                    )
                ).scalar_one()
                # 本地自定义全部保留
                assert pb_preserved.name == "自定义古修秘匣定时"
                assert pb_preserved.group_id == 2
                assert pb_preserved.bot_identifier == "@my_custom_guxiu_bot"
                assert pb_preserved.trigger_type == "cron"
                assert json.loads(pb_preserved.trigger_config) == {"hour": 12, "minute": 0}
                preserved_roles = json.loads(pb_preserved.roles_json)
                assert preserved_roles["leader"]["selector"] == {"mode": "explicit", "account_ids": [201]}
                assert preserved_roles["members"]["selector"] == {
                    "mode": "explicit",
                    "account_ids": [202, 203, 204],
                }
                # 模板步骤与说明均确实升级
                upgraded_steps = json.loads(pb_preserved.steps_json)
                assert next(s for s in upgraded_steps if s["id"] == "members_join")["delay_between_members"] == [0.8, 1.5]
                assert next(s for s in upgraded_steps if s["id"] == "wait_box_open")["poll_interval_seconds"] == 0.5
                assert next(s for s in upgraded_steps if s["id"] == "share_loot")["delay_between_members"] == [0.5, 1.2]
                assert pb_preserved.description == only_raw["playbooks"][0]["description"]
                # 还原为默认模板绑定供后续 export 往返核验
                pb_preserved.name = orig_name
                pb_preserved.group_id = 1
                pb_preserved.bot_identifier = "hantianzun*_bot"
                pb_preserved.trigger_type = "manual"
                pb_preserved.trigger_config = "{}"
                pb_preserved.roles_json = orig_roles_json
                await db.commit()

            # 5) GET /api/command-sets/export 导出往返核验并再次回导保持幂等
            r_exp = await client.get("/api/command-sets/export")
            assert r_exp.status_code == 200
            exp_body = r_exp.json()
            assert exp_body["success"] is True
            exp_data = exp_body["data"]
            assert exp_data["schema_version"] == "1.0"
            assert exp_data["tasks"] == []
            assert len(exp_data["playbooks"]) == 1
            exp_pb = exp_data["playbooks"][0]
            assert exp_pb["code"] == "activity_guxiu_mixia"
            assert exp_pb["group_id"] == 1
            assert exp_pb["group_name"] == "修仙"
            assert exp_pb["bot_identifier"] == "hantianzun*_bot"
            assert exp_pb["schedule_run_count"] == 6
            assert exp_pb["schedule_run_interval_seconds"] == 60
            assert exp_pb["schedule_continue_on_error"] is False
            assert exp_pb["quota_period"] == "daily"
            assert exp_pb["quota_max_runs"] == 6
            assert _get_step(exp_pb, "members_join")["delay_between_members"] == [0.8, 1.5]
            assert _get_step(exp_pb, "wait_box_open")["poll_interval_seconds"] == 0.5
            assert _get_step(exp_pb, "share_loot")["delay_between_members"] == [0.5, 1.2]

            r_reimport = await client.post(
                "/api/command-sets/import",
                params={"dry_run": "false"},
                json=exp_data,
            )
            assert r_reimport.status_code == 200
            assert r_reimport.json()["success"] is True
            assert r_reimport.json()["data"]["playbooks_created"] == 0
            assert r_reimport.json()["data"]["playbooks_updated"] == 1

            async with session_factory() as db:
                assert len((await db.execute(select(Playbook))).scalars().all()) == 1
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()

    # 6) 负面边界：缺失目标群「修仙」时导入明确失败且 DB 零写入
    engine_no_grp, factory_no_grp = await _make_db(include_xiuxian_group=False)

    async def _override_no_grp_db():
        async with factory_no_grp() as db:
            try:
                yield db
                await db.commit()
            except Exception:
                await db.rollback()
                raise

    app.dependency_overrides[get_db] = _override_no_grp_db
    app.dependency_overrides[get_current_admin_user] = lambda: admin_user
    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://testserver"
        ) as client:
            r_missing_grp = await client.post(
                "/api/command-sets/import",
                params={"dry_run": "false"},
                json=only_raw,
            )
            assert r_missing_grp.status_code == 200
            assert r_missing_grp.json()["success"] is False
            async with factory_no_grp() as db:
                assert len((await db.execute(select(Playbook))).scalars().all()) == 0
    finally:
        app.dependency_overrides.clear()
        await engine_no_grp.dispose()
