from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import json
import math
import random
import re
from typing import Any, Iterable, Optional

from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.date import DateTrigger
from apscheduler.triggers.interval import IntervalTrigger
from sqlalchemy import delete, func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.account import Account, AccountStatus
from app.models.playbook import Playbook, PlaybookQuotaPeriod, PlaybookTriggerType
from app.models.playbook_manual_batch import (
    ACTIVE_MANUAL_BATCH_STATUSES,
    PlaybookManualBatch,
)
from app.models.playbook_quota_cooldown import PlaybookQuotaCooldown
from app.models.playbook_run import (
    ACTIVE_PLAYBOOK_RUN_STATUSES,
    QUOTA_COUNTING_PLAYBOOK_RUN_STATUSES,
    PlaybookRun,
    PlaybookRunStatus,
)
from app.models.task_set import TaskSet
from app.models.task_set_account import TaskSetAccount
from app.schemas.playbook import PlaybookManualBatchSummary, PlaybookQuotaStatus
from app.services.account_selector_service import parse_account_tags
from app.services.task_set_schedule import ALLOWED_CRON_KEYS, parse_iso_datetime
from app.services.template_renderer import get_app_timezone, parse_json_dict

VALID_QUOTA_PERIODS = frozenset(
    {PlaybookQuotaPeriod.NONE.value, PlaybookQuotaPeriod.DAILY.value, PlaybookQuotaPeriod.WEEKLY.value}
)
_HHMM_RE = re.compile(r"^([01]\d|2[0-3]):([0-5]\d)$")
MAX_QUOTA_RUNS = 10000


def validate_playbook_trigger_config(
    trigger_type: str,
    trigger_config: Any,
    *,
    tz=None,
) -> tuple[str, dict[str, Any]]:
    """
    剧本专用触发器严格校验（CR-01）：
    - manual：允许空对象；
    - interval：必须显式提供正有限数 seconds > 0（非布尔），若带 start_date 须为合法 ISO-8601；
    - cron：必须为非空对象且至少包含一个合法非空 cron 字段，拒绝空 {} 全通配逐秒触发与未知键；
    - date：必须显式提供非空合法 ISO-8601 run_date，拒绝缺省当前时间导致重启误触发。
    """
    ttype = str(trigger_type or "").strip().lower()
    if ttype not in {
        PlaybookTriggerType.MANUAL.value,
        PlaybookTriggerType.INTERVAL.value,
        PlaybookTriggerType.CRON.value,
        PlaybookTriggerType.DATE.value,
    }:
        raise ValueError(f"不支持的触发器类型：{trigger_type}")

    if trigger_config is None or trigger_config == "":
        cfg: dict[str, Any] = {}
    elif isinstance(trigger_config, dict):
        cfg = dict(trigger_config)
    elif isinstance(trigger_config, str):
        raw_text = trigger_config.strip()
        if not raw_text:
            cfg = {}
        else:
            try:
                parsed = json.loads(raw_text)
            except (TypeError, ValueError) as exc:
                raise ValueError(f"触发器配置 JSON 语法无效：{exc}") from exc
            if not isinstance(parsed, dict):
                raise ValueError("trigger_config 必须为 JSON 对象")
            cfg = parsed
    else:
        raise ValueError("trigger_config 必须为 JSON 对象")

    if ttype == PlaybookTriggerType.MANUAL.value:
        return ttype, cfg

    active_tz = tz or get_app_timezone()

    if ttype == PlaybookTriggerType.INTERVAL.value:
        seconds = cfg.get("seconds")
        if (
            seconds is None
            or isinstance(seconds, bool)
            or not isinstance(seconds, (int, float))
            or not math.isfinite(seconds)
            or seconds <= 0
        ):
            raise ValueError("固定间隔触发器必须提供大于 0 的 seconds 数值")
        cleaned_interval: dict[str, Any] = {"seconds": seconds}
        start_dt = None
        if "start_date" in cfg and cfg["start_date"] is not None:
            raw_start = cfg["start_date"]
            if isinstance(raw_start, str) and not raw_start.strip():
                raise ValueError("固定间隔触发器的 start_date 不能为空白字符串")
            start_dt = parse_iso_datetime(raw_start, tz=active_tz)
            cleaned_interval["start_date"] = start_dt.isoformat()
        try:
            if start_dt is not None:
                IntervalTrigger(seconds=seconds, start_date=start_dt, timezone=active_tz)
            else:
                IntervalTrigger(seconds=seconds, timezone=active_tz)
        except Exception as exc:
            raise ValueError(f"固定间隔触发器配置无效：{exc}") from exc
        return ttype, cleaned_interval

    if ttype == PlaybookTriggerType.CRON.value:
        unknown_keys = set(cfg.keys()) - ALLOWED_CRON_KEYS
        if unknown_keys:
            raise ValueError(f"Cron 触发器包含不支持的字段：{', '.join(sorted(unknown_keys))}")
        cleaned: dict[str, Any] = {}
        for k, v in cfg.items():
            if v is None:
                continue
            if isinstance(v, bool):
                raise ValueError(f"Cron 字段 {k} 不能为布尔值")
            if isinstance(v, str):
                s = v.strip()
                if not s:
                    raise ValueError(f"Cron 字段 {k} 不能为空白字符串")
                cleaned[k] = s
            else:
                cleaned[k] = v
        if not cleaned:
            raise ValueError("Cron 触发器配置不能为空，请至少指定一个有效的时间字段（如 hour / minute）")
        try:
            CronTrigger(
                year=cleaned.get("year"),
                month=cleaned.get("month"),
                day=cleaned.get("day"),
                day_of_week=cleaned.get("day_of_week"),
                hour=cleaned.get("hour"),
                minute=cleaned.get("minute"),
                second=cleaned.get("second"),
                timezone=active_tz,
            )
        except Exception as exc:
            raise ValueError(f"Cron 触发器配置无效：{exc}") from exc
        return ttype, cleaned

    # PlaybookTriggerType.DATE
    run_date_raw = cfg.get("run_date")
    if run_date_raw is None or (isinstance(run_date_raw, str) and not run_date_raw.strip()):
        raise ValueError("一次性定时触发器必须指定有效的执行时间 run_date")
    run_dt = parse_iso_datetime(run_date_raw, tz=active_tz)
    try:
        DateTrigger(run_date=run_dt, timezone=active_tz)
    except Exception as exc:
        raise ValueError(f"一次性定时触发器配置无效：{exc}") from exc
    return ttype, {"run_date": run_dt.isoformat()}


@dataclass(frozen=True)
class PlaybookRuntimeMeta:
    quota_status: PlaybookQuotaStatus
    active_run_id: Optional[int] = None
    last_run_status: Optional[str] = None
    active_manual_batch: Optional[PlaybookManualBatchSummary] = None


def _is_sqlite_session(db: AsyncSession) -> bool:
    try:
        bind = db.get_bind()
        return bind is not None and bind.dialect.name == "sqlite"
    except Exception:
        return False


def _to_db_utc(dt: datetime, *, is_sqlite: bool) -> datetime:
    dt_utc = dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
    return dt_utc.replace(tzinfo=None) if is_sqlite else dt_utc


def _from_db_utc(dt: Optional[datetime]) -> Optional[datetime]:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _tz_label(tz) -> str:
    return str(getattr(tz, "key", None) or tz)


def validate_quota_config(
    *,
    quota_period: Any = "none",
    quota_max_runs: Any = None,
    quota_reset_time: Any = "00:00",
    quota_week_start_day: Any = 1,
) -> tuple[str, Optional[int], str, int]:
    period = str(quota_period if quota_period is not None else "none").strip().lower()
    if period not in VALID_QUOTA_PERIODS:
        raise ValueError(f"不支持的周期配额类型 '{quota_period}'（仅支持 none / daily / weekly）")

    raw_reset = "00:00" if quota_reset_time is None else str(quota_reset_time).strip()
    if not raw_reset:
        raw_reset = "00:00"
    if not _HHMM_RE.fullmatch(raw_reset):
        raise ValueError(f"周期重置时间 quota_reset_time 必须为 HH:MM（00:00~23:59）：{quota_reset_time}")

    raw_day = 1 if quota_week_start_day is None else quota_week_start_day
    if type(raw_day) is not int or raw_day < 1 or raw_day > 7:
        raise ValueError("周配额起始星期 quota_week_start_day 必须为 1（周一）~ 7（周日）的整数")

    parsed_max: Optional[int] = None
    if quota_max_runs is not None:
        if type(quota_max_runs) is not int:
            raise ValueError("周期最大执行次数 quota_max_runs 必须为正整数")
        if quota_max_runs < 1 or quota_max_runs > MAX_QUOTA_RUNS:
            raise ValueError(f"周期最大执行次数 quota_max_runs 必须在 1 ~ {MAX_QUOTA_RUNS} 之间")
        parsed_max = quota_max_runs

    if period in (PlaybookQuotaPeriod.DAILY.value, PlaybookQuotaPeriod.WEEKLY.value):
        if parsed_max is None:
            raise ValueError("启用按日或按周周期配额时必须设置 quota_max_runs（1~10000）")

    return period, parsed_max, raw_reset, raw_day


def compute_quota_window(
    quota_period: str,
    *,
    now_tz: datetime,
    reset_time: str = "00:00",
    week_start_day: int = 1,
) -> tuple[Optional[datetime], Optional[datetime]]:
    """
    基于系统时区 now_tz 计算当前配额周期窗口 [window_start, window_end)。
    - daily：当天 reset_time 起算；若 now_tz < 当天 reset_time，则回退至前一日 reset_time。
    - weekly：从 week_start_day (1=周一..7=周日) 的 reset_time 起算 7 天窗口；若本周起始时刻尚未到来，则回退 7 天。
    """
    period = str(quota_period or "none").strip().lower()
    if period == PlaybookQuotaPeriod.NONE.value:
        return None, None

    tz = now_tz.tzinfo or get_app_timezone()
    local_now = now_tz.replace(tzinfo=tz) if now_tz.tzinfo is None else now_tz

    clean_reset = (reset_time or "00:00").strip()
    m = _HHMM_RE.fullmatch(clean_reset)
    if not m:
        raise ValueError(f"无效的周期重置时间：{reset_time}")
    reset_h, reset_m = int(m.group(1)), int(m.group(2))

    if period == PlaybookQuotaPeriod.DAILY.value:
        today = local_now.date()
        today_reset = datetime(today.year, today.month, today.day, reset_h, reset_m, tzinfo=tz)
        if local_now >= today_reset:
            start_date = today
            end_date = today + timedelta(days=1)
        else:
            start_date = today - timedelta(days=1)
            end_date = today
        start_dt = datetime(start_date.year, start_date.month, start_date.day, reset_h, reset_m, tzinfo=tz)
        end_dt = datetime(end_date.year, end_date.month, end_date.day, reset_h, reset_m, tzinfo=tz)
        return start_dt, end_dt

    if period == PlaybookQuotaPeriod.WEEKLY.value:
        wday = int(week_start_day or 1)
        if wday < 1 or wday > 7:
            raise ValueError(f"无效的周起始星期：{week_start_day}")
        days_since = (local_now.isoweekday() - wday) % 7
        cand_date = local_now.date() - timedelta(days=days_since)
        cand_reset = datetime(cand_date.year, cand_date.month, cand_date.day, reset_h, reset_m, tzinfo=tz)
        if local_now < cand_reset:
            start_date = cand_date - timedelta(days=7)
        else:
            start_date = cand_date
        end_date = start_date + timedelta(days=7)
        start_dt = datetime(start_date.year, start_date.month, start_date.day, reset_h, reset_m, tzinfo=tz)
        end_dt = datetime(end_date.year, end_date.month, end_date.day, reset_h, reset_m, tzinfo=tz)
        return start_dt, end_dt

    raise ValueError(f"不支持的周期配额类型：{quota_period}")


def compute_cooldown_until(*, now: Optional[datetime] = None) -> datetime:
    """
    CR-01：外部 Bot 次数已满冷却截止时刻固定为命中时刻所在系统时区（get_app_timezone）的次日 00:00:00。
    严禁复用本地周期配额的 quota_reset_time（如 04:00），确保跨日零点自动重置语义稳定一致。
    """
    tz = get_app_timezone()
    now_utc = _from_db_utc(now) or datetime.now(timezone.utc)
    now_tz = now_utc.astimezone(tz)
    next_day = now_tz.date() + timedelta(days=1)
    return datetime(next_day.year, next_day.month, next_day.day, 0, 0, tzinfo=tz)


async def upsert_playbook_quota_cooldown(
    db: AsyncSession,
    *,
    owner_user_id: int,
    playbook_id: int,
    scope_type: str,
    account_id: Optional[int],
    triggered_account_id: Optional[int],
    triggered_step_id: Optional[str],
    triggered_run_id: Optional[int],
    cooldown_until: datetime,
    reason: Optional[str],
) -> PlaybookQuotaCooldown:
    """
    并发安全幂等写入/更新外部次数已满冷却记录（不主动 commit，随调用方短事务原子提交或整体回滚）：
    - 唯一键 (playbook_id, scope_key)；
    - 并发首次插入撞唯一键时借助 savepoint (begin_nested) 回滚重查并单调取 max(cooldown_until)。
    """
    norm_scope = "account" if scope_type == "account" and account_id is not None else "playbook"
    stored_account_id = int(account_id) if norm_scope == "account" else None
    scope_key = f"account:{stored_account_id}" if norm_scope == "account" else "playbook"
    is_sqlite = _is_sqlite_session(db)
    new_until_utc = _from_db_utc(cooldown_until)
    assert new_until_utc is not None
    trimmed_reason = (str(reason)[:500] if reason else None)
    trimmed_step_id = (str(triggered_step_id)[:100] if triggered_step_id else None)

    def _select_existing():
        stmt = select(PlaybookQuotaCooldown).where(
            PlaybookQuotaCooldown.playbook_id == playbook_id,
            PlaybookQuotaCooldown.scope_key == scope_key,
        )
        if not is_sqlite:
            stmt = stmt.with_for_update()
        return stmt

    def _apply_update(existing: PlaybookQuotaCooldown) -> PlaybookQuotaCooldown:
        existing_utc = _from_db_utc(existing.cooldown_until)
        # CR-C03：仅在同一租户下做单调 max；若历史孤儿行归属不同租户则彻底覆写不继承旧冷却
        if existing.owner_user_id == owner_user_id and existing_utc is not None:
            eff_utc = max(existing_utc, new_until_utc)
        else:
            eff_utc = new_until_utc
        existing.owner_user_id = owner_user_id
        existing.scope_type = norm_scope
        existing.account_id = stored_account_id
        existing.triggered_account_id = triggered_account_id
        existing.triggered_step_id = trimmed_step_id
        existing.triggered_run_id = triggered_run_id
        existing.cooldown_until = _to_db_utc(eff_utc, is_sqlite=is_sqlite)
        existing.reason = trimmed_reason
        return existing

    res = await db.execute(_select_existing())
    existing = res.scalar_one_or_none()
    if existing is not None:
        _apply_update(existing)
        await db.flush()
        return existing

    try:
        async with db.begin_nested():
            row = PlaybookQuotaCooldown(
                owner_user_id=owner_user_id,
                playbook_id=playbook_id,
                scope_type=norm_scope,
                account_id=stored_account_id,
                scope_key=scope_key,
                triggered_account_id=triggered_account_id,
                triggered_step_id=trimmed_step_id,
                triggered_run_id=triggered_run_id,
                cooldown_until=_to_db_utc(new_until_utc, is_sqlite=is_sqlite),
                reason=trimmed_reason,
            )
            db.add(row)
            await db.flush()
            return row
    except IntegrityError:
        res2 = await db.execute(_select_existing())
        existing2 = res2.scalar_one_or_none()
        if existing2 is None:
            raise
        _apply_update(existing2)
        await db.flush()
        return existing2


async def get_active_cooldown_account_ids(
    db: AsyncSession,
    playbook_id: int,
    *,
    owner_user_id: Optional[int] = None,
    now: Optional[datetime] = None,
) -> dict[int, datetime]:
    """返回指定剧本当前处于有效账号级冷却的 {account_id: cooldown_until_utc} 映射（核对 owner_user_id 防跨租户复用污染）。"""
    now_utc = _from_db_utc(now) or datetime.now(timezone.utc)
    is_sqlite = _is_sqlite_session(db)
    now_db = _to_db_utc(now_utc, is_sqlite=is_sqlite)
    conds = [
        PlaybookQuotaCooldown.playbook_id == playbook_id,
        PlaybookQuotaCooldown.scope_type == "account",
        PlaybookQuotaCooldown.account_id.is_not(None),
        PlaybookQuotaCooldown.cooldown_until > now_db,
    ]
    if owner_user_id is not None:
        conds.append(PlaybookQuotaCooldown.owner_user_id == owner_user_id)
    res = await db.execute(
        select(PlaybookQuotaCooldown.account_id, PlaybookQuotaCooldown.cooldown_until).where(*conds)
    )
    out: dict[int, datetime] = {}
    for acc_id, until_raw in res.all():
        if acc_id is None:
            continue
        until_utc = _from_db_utc(until_raw)
        if until_utc is not None and until_utc > now_utc:
            aid = int(acc_id)
            prev = out.get(aid)
            if prev is None or until_utc > prev:
                out[aid] = until_utc
    return out


async def clear_playbook_quota_cooldowns(
    db: AsyncSession,
    *,
    owner_user_id: int,
    playbook_id: int,
    account_id: Optional[int] = None,
) -> int:
    """清除指定剧本的全部冷却记录或指定账号的账号级冷却记录（不主动 commit）。"""
    stmt = delete(PlaybookQuotaCooldown).where(
        PlaybookQuotaCooldown.owner_user_id == owner_user_id,
        PlaybookQuotaCooldown.playbook_id == playbook_id,
    )
    if account_id is not None:
        stmt = stmt.where(
            PlaybookQuotaCooldown.scope_type == "account",
            PlaybookQuotaCooldown.account_id == int(account_id),
        )
    res = await db.execute(stmt)
    await db.flush()
    return int(res.rowcount or 0)


@dataclass
class _AccountPoolContext:
    accounts_by_owner: dict[int, list[Account]] = field(default_factory=dict)
    accounts_by_id: dict[int, Account] = field(default_factory=dict)
    account_tags_by_id: dict[int, set[str]] = field(default_factory=dict)
    task_sets_by_id: dict[int, TaskSet] = field(default_factory=dict)
    task_set_account_ids_by_ts: dict[int, list[int]] = field(default_factory=dict)


async def _load_account_pool_context_for_playbooks(
    db: AsyncSession,
    playbooks_with_account_cd: list[Playbook],
) -> _AccountPoolContext:
    """
    CR-02 零 N+1 批量加载：
    - 当没有任何剧本处于账号级冷却期时执行 0 条额外 SQL；
    - 否则固定最多 3 条批量查询（Account、TaskSet、TaskSetAccount）。
    """
    ctx = _AccountPoolContext()
    if not playbooks_with_account_cd:
        return ctx

    owner_ids = sorted(
        {int(pb.owner_user_id) for pb in playbooks_with_account_cd if pb.owner_user_id is not None}
    )
    if not owner_ids:
        return ctx

    task_set_ids: set[int] = set()
    for pb in playbooks_with_account_cd:
        roles_cfg = parse_json_dict(pb.roles_json)
        for role_def in roles_cfg.values():
            if not isinstance(role_def, dict):
                continue
            sel = role_def.get("selector") or {}
            if str(sel.get("mode") or "by_tags").strip().lower() == "by_task_set":
                raw_tid = sel.get("task_set_id")
                if type(raw_tid) is int and raw_tid >= 1:
                    task_set_ids.add(raw_tid)

    acc_res = await db.execute(
        select(Account)
        .where(
            Account.owner_user_id.in_(owner_ids),
            Account.is_active.is_(True),
            Account.status == AccountStatus.ACTIVE,
        )
        .order_by(Account.id.asc())
    )
    for acc in acc_res.scalars().all():
        ctx.accounts_by_id[acc.id] = acc
        ctx.accounts_by_owner.setdefault(acc.owner_user_id, []).append(acc)
        ctx.account_tags_by_id[acc.id] = set(parse_account_tags(acc))

    if task_set_ids:
        sorted_ts_ids = sorted(task_set_ids)
        ts_res = await db.execute(select(TaskSet).where(TaskSet.id.in_(sorted_ts_ids)))
        for ts in ts_res.scalars().all():
            ctx.task_sets_by_id[ts.id] = ts

        tsa_res = await db.execute(
            select(TaskSetAccount.task_set_id, TaskSetAccount.account_id)
            .where(
                TaskSetAccount.task_set_id.in_(sorted_ts_ids),
                TaskSetAccount.is_active.is_(True),
                TaskSetAccount.risk_paused.is_(False),
            )
            .order_by(TaskSetAccount.id.asc())
        )
        for ts_id, acc_id in tsa_res.all():
            if ts_id is not None and acc_id is not None:
                ctx.task_set_account_ids_by_ts.setdefault(int(ts_id), []).append(int(acc_id))

    return ctx


def replay_frozen_roles(
    frozen_roles: list[tuple[str, list[int], Optional[int], int]],
    excluded_ids: set[int],
) -> tuple[bool, Optional[tuple[str, int, int]]]:
    """
    CR-02 全角色完整重放纯函数：
    每次调用均清空 selected 从第 1 个角色重新分配，严格复刻跨角色去重、单角色 limit 截断与 min_count 校验。
    """
    selected: set[int] = set()
    for role_name, candidates, limit, min_count in frozen_roles:
        picked = [aid for aid in candidates if aid not in selected and aid not in excluded_ids]
        if limit is not None and limit >= 0:
            picked = picked[:limit]
        if len(picked) < min_count:
            return False, (role_name, len(picked), min_count)
        selected.update(picked)
    return True, None


def _build_frozen_role_candidates(
    pb: Playbook,
    pool_ctx: _AccountPoolContext,
) -> Optional[list[tuple[str, list[int], Optional[int], int]]]:
    """按 roles_cfg 声明顺序单次冻结每角色有序候选列表（random 仅洗牌一次），不截断 limit、不排冷却、不排跨角色去重。"""
    roles_cfg = parse_json_dict(pb.roles_json)
    if not roles_cfg:
        return []

    owner_id = pb.owner_user_id
    owner_accounts = pool_ctx.accounts_by_owner.get(owner_id, [])
    frozen: list[tuple[str, list[int], Optional[int], int]] = []

    for role_name, role_def in roles_cfg.items():
        if not isinstance(role_def, dict):
            return None
        selector = role_def.get("selector") or {}
        if not isinstance(selector, dict):
            return None
        min_count = int(role_def.get("min_count", 1) or 1)
        mode = str(selector.get("mode") or "by_tags").strip().lower()
        limit_val = selector.get("limit")
        limit = int(limit_val) if limit_val is not None else None
        raw_order = selector.get("selection_order")
        selection_order = str(raw_order).strip().lower() if raw_order else None

        candidates: list[int] = []
        if mode == "by_task_set":
            raw_ts_id = selector.get("task_set_id")
            if type(raw_ts_id) is not int or raw_ts_id < 1:
                return None
            ts = pool_ctx.task_sets_by_id.get(raw_ts_id)
            if ts is None or ts.owner_user_id != owner_id or not ts.is_active:
                return None
            exclude_tags = {
                str(t).strip()
                for t in (selector.get("exclude_tags") or [])
                if str(t).strip()
            }
            for aid in pool_ctx.task_set_account_ids_by_ts.get(ts.id, []):
                acc = pool_ctx.accounts_by_id.get(aid)
                if acc is None or acc.owner_user_id != owner_id or acc.risk_paused:
                    continue
                if exclude_tags and (pool_ctx.account_tags_by_id.get(aid, set()) & exclude_tags):
                    continue
                candidates.append(aid)
            if selection_order == "id_asc":
                candidates.sort()
            elif selection_order == "id_desc":
                candidates.sort(reverse=True)
            elif selection_order == "random":
                random.shuffle(candidates)
        elif mode == "explicit":
            raw_ids = selector.get("account_ids") or []
            explicit_ids = list(dict.fromkeys(int(aid) for aid in raw_ids))
            for aid in explicit_ids:
                acc = pool_ctx.accounts_by_id.get(aid)
                if acc is not None and acc.owner_user_id == owner_id:
                    candidates.append(aid)
            if selection_order == "id_asc":
                candidates.sort()
            elif selection_order == "id_desc":
                candidates.sort(reverse=True)
            elif selection_order == "random":
                random.shuffle(candidates)
        elif mode == "by_tags":
            required_tags = {
                str(t).strip()
                for t in (selector.get("required_tags") or [])
                if str(t).strip()
            }
            exclude_tags = {
                str(t).strip()
                for t in (selector.get("exclude_tags") or [])
                if str(t).strip()
            }
            for acc in owner_accounts:
                acc_tags = pool_ctx.account_tags_by_id.get(acc.id, set())
                if required_tags and not required_tags.issubset(acc_tags):
                    continue
                if exclude_tags and (acc_tags & exclude_tags):
                    continue
                candidates.append(acc.id)
            if selection_order == "id_desc":
                candidates.sort(reverse=True)
            elif selection_order == "random":
                random.shuffle(candidates)
        else:
            return None

        frozen.append((str(role_name), candidates, limit, min_count))

    return frozen


def _evaluate_account_cooldown_shortfall(
    pb: Playbook,
    *,
    cooled_account_map: dict[int, datetime],
    pool_ctx: _AccountPoolContext,
) -> Optional[tuple[datetime, str]]:
    """
    CR-02 账号级冷却不足归因：
    1. 单次冻结全角色有序候选（random 仅洗牌一次）；
    2. Pass 1 排除冷却全角色重放：达标即返回 None（不全局阻断）；
    3. Pass 2 清空 selected 无冷却全角色重放：仍不达标则返回 None（保留非冷却缺员错误）；
    4. 仅当 Pass 1 不足且 Pass 2 达标时归为冷却阻断，按有效截止时刻升序释放重放求最早恢复时刻。
    """
    if not cooled_account_map:
        return None
    frozen_roles = _build_frozen_role_candidates(pb, pool_ctx)
    if not frozen_roles:
        return None

    ok_with_cd, fail_info = replay_frozen_roles(frozen_roles, set(cooled_account_map.keys()))
    if ok_with_cd or fail_info is None:
        return None

    ok_without_cd, _ = replay_frozen_roles(frozen_roles, set())
    if not ok_without_cd:
        return None

    distinct_unlocks = sorted(set(cooled_account_map.values()))
    if len(distinct_unlocks) == 1:
        earliest_unlock_utc = distinct_unlocks[0]
    else:
        earliest_unlock_utc = distinct_unlocks[-1]
        for unlock_ts in distinct_unlocks[:-1]:
            still_cooled = {
                aid for aid, until_ts in cooled_account_map.items() if until_ts > unlock_ts
            }
            ok_at_t, _ = replay_frozen_roles(frozen_roles, still_cooled)
            if ok_at_t:
                earliest_unlock_utc = unlock_ts
                break

    role_name, avail_cnt, min_cnt = fail_info
    reason = (
        f"账号级次数已满冷却导致角色 '{role_name}' 可用在线账号不足"
        f"（需 {min_cnt} 个，冷却排除后仅剩 {avail_cnt} 个）"
    )
    return earliest_unlock_utc, reason


def _summarize_playbook_cooldowns(
    pb: Playbook,
    rows: list[PlaybookQuotaCooldown],
    *,
    now_utc: datetime,
    tz,
    pool_ctx: Optional[_AccountPoolContext],
) -> dict[str, Any]:
    """将某剧本的全部有效冷却记录汇总为统一外部冷却视图。"""
    pb_cd_until_utc: Optional[datetime] = None
    pb_cd_reason: Optional[str] = None
    pb_cd_triggered_acc: Optional[int] = None

    cooled_account_map: dict[int, datetime] = {}
    acc_latest_reason: Optional[str] = None
    acc_latest_triggered: Optional[int] = None
    acc_latest_until: Optional[datetime] = None

    for row in rows:
        until_utc = _from_db_utc(row.cooldown_until)
        if until_utc is None or until_utc <= now_utc:
            continue
        if row.scope_type == "playbook":
            if pb_cd_until_utc is None or until_utc >= pb_cd_until_utc:
                pb_cd_until_utc = until_utc
                pb_cd_reason = row.reason
                pb_cd_triggered_acc = row.triggered_account_id
        elif row.scope_type == "account" and row.account_id is not None:
            aid = int(row.account_id)
            prev = cooled_account_map.get(aid)
            if prev is None or until_utc > prev:
                cooled_account_map[aid] = until_utc
            if acc_latest_until is None or until_utc >= acc_latest_until:
                acc_latest_until = until_utc
                acc_latest_reason = row.reason
                acc_latest_triggered = row.triggered_account_id or aid

    cooled_ids = sorted(cooled_account_map.keys())
    cooled_count = len(cooled_ids)

    shortfall: Optional[tuple[datetime, str]] = None
    if cooled_account_map and pool_ctx is not None:
        shortfall = _evaluate_account_cooldown_shortfall(
            pb, cooled_account_map=cooled_account_map, pool_ctx=pool_ctx
        )

    external_active = False
    eff_until_utc: Optional[datetime] = None
    eff_reason: Optional[str] = None
    eff_triggered_acc: Optional[int] = None

    if pb_cd_until_utc is not None and shortfall is not None:
        external_active = True
        eff_until_utc = max(pb_cd_until_utc, shortfall[0])
        eff_reason = pb_cd_reason or shortfall[1]
        eff_triggered_acc = pb_cd_triggered_acc or acc_latest_triggered
    elif pb_cd_until_utc is not None:
        external_active = True
        eff_until_utc = pb_cd_until_utc
        eff_reason = pb_cd_reason
        eff_triggered_acc = pb_cd_triggered_acc
    elif shortfall is not None:
        external_active = True
        eff_until_utc = shortfall[0]
        eff_reason = shortfall[1]
        eff_triggered_acc = acc_latest_triggered
    elif cooled_count > 0:
        # 账号级冷却存在但尚有足够未冷却账号可补位：不构成全局阻断，但透出账号冷却元数据供 UI 展示与清除
        external_active = False
        eff_until_utc = acc_latest_until
        eff_reason = acc_latest_reason
        eff_triggered_acc = acc_latest_triggered

    return {
        "external_cooldown_active": external_active,
        "cooldown_until": eff_until_utc.astimezone(tz) if eff_until_utc is not None else None,
        "cooldown_reason": eff_reason,
        "cooldown_triggered_account_id": eff_triggered_acc,
        "cooled_account_count": cooled_count,
        "cooled_account_ids": cooled_ids,
    }


def _build_quota_status(
    pb: Playbook,
    *,
    completed_count: int,
    active_count: int,
    window_start: Optional[datetime],
    window_end: Optional[datetime],
    tz,
    cooldown_info: Optional[dict[str, Any]] = None,
) -> PlaybookQuotaStatus:
    period = str(getattr(pb, "quota_period", None) or PlaybookQuotaPeriod.NONE.value)
    max_runs = getattr(pb, "quota_max_runs", None)
    reset_time = str(getattr(pb, "quota_reset_time", None) or "00:00")
    week_start_day = int(getattr(pb, "quota_week_start_day", None) or 1)

    cd = cooldown_info or {}
    ext_active = bool(cd.get("external_cooldown_active", False))
    cd_until: Optional[datetime] = cd.get("cooldown_until")
    cd_reason: Optional[str] = cd.get("cooldown_reason")
    cd_triggered_acc: Optional[int] = cd.get("cooldown_triggered_account_id")
    cooled_count = int(cd.get("cooled_account_count", 0) or 0)
    cooled_ids = list(cd.get("cooled_account_ids") or [])

    external_exhausted = ext_active and (cd_until is not None)

    if period == PlaybookQuotaPeriod.NONE.value:
        next_reset = cd_until if external_exhausted else None
        return PlaybookQuotaStatus(
            quota_period="none",
            quota_max_runs=max_runs,
            quota_reset_time=reset_time,
            quota_week_start_day=week_start_day,
            used_count=0,
            completed_count=0,
            active_count=0,
            remaining_count=None,
            is_exhausted=external_exhausted,
            window_start=None,
            window_end=None,
            next_reset_at=next_reset,
            timezone=_tz_label(tz),
            external_cooldown_active=ext_active,
            cooldown_until=cd_until,
            cooldown_reason=cd_reason,
            cooldown_triggered_account_id=cd_triggered_acc,
            cooled_account_count=cooled_count,
            cooled_account_ids=cooled_ids,
        )

    used_count = completed_count + active_count
    remaining = max(0, max_runs - used_count) if max_runs is not None else None
    local_exhausted = max_runs is not None and used_count >= max_runs
    is_exhausted = local_exhausted or external_exhausted

    # CR-01：next_reset_at 仅对实际构成阻塞的来源取最晚解除时间（避免未满周配额的 window_end 误将次日零点冷却拖至下周）
    if local_exhausted and external_exhausted:
        assert cd_until is not None
        next_reset = max(window_end, cd_until) if window_end is not None else cd_until
    elif external_exhausted:
        next_reset = cd_until
    else:
        next_reset = window_end

    return PlaybookQuotaStatus(
        quota_period=period,  # type: ignore[arg-type]
        quota_max_runs=max_runs,
        quota_reset_time=reset_time,
        quota_week_start_day=week_start_day,
        used_count=used_count,
        completed_count=completed_count,
        active_count=active_count,
        remaining_count=remaining,
        is_exhausted=is_exhausted,
        window_start=window_start,
        window_end=window_end,
        next_reset_at=next_reset,
        timezone=_tz_label(tz),
        external_cooldown_active=ext_active,
        cooldown_until=cd_until,
        cooldown_reason=cd_reason,
        cooldown_triggered_account_id=cd_triggered_acc,
        cooled_account_count=cooled_count,
        cooled_account_ids=cooled_ids,
    )


async def get_playbook_quota_status(
    db: AsyncSession,
    pb: Playbook,
    *,
    now: Optional[datetime] = None,
) -> PlaybookQuotaStatus:
    tz = get_app_timezone()
    now_utc = _from_db_utc(now) or datetime.now(timezone.utc)
    now_tz = now_utc.astimezone(tz)
    is_sqlite = _is_sqlite_session(db)
    now_db = _to_db_utc(now_utc, is_sqlite=is_sqlite)

    # 加载当前剧本的有效外部冷却记录（严格核对 owner_user_id 防 SQLite ID 复用跨租户污染）
    cd_rows: list[PlaybookQuotaCooldown] = []
    if pb.id is not None:
        cd_res = await db.execute(
            select(PlaybookQuotaCooldown).where(
                PlaybookQuotaCooldown.playbook_id == pb.id,
                PlaybookQuotaCooldown.owner_user_id == pb.owner_user_id,
                PlaybookQuotaCooldown.cooldown_until > now_db,
            )
        )
        cd_rows = [
            r
            for r in cd_res.scalars().all()
            if (_from_db_utc(r.cooldown_until) or now_utc) > now_utc
        ]

    has_account_cd = any(r.scope_type == "account" and r.account_id is not None for r in cd_rows)
    pool_ctx = (
        await _load_account_pool_context_for_playbooks(db, [pb]) if has_account_cd else None
    )
    cooldown_info = _summarize_playbook_cooldowns(
        pb, cd_rows, now_utc=now_utc, tz=tz, pool_ctx=pool_ctx
    )

    period = str(getattr(pb, "quota_period", None) or PlaybookQuotaPeriod.NONE.value)
    if period == PlaybookQuotaPeriod.NONE.value:
        return _build_quota_status(
            pb,
            completed_count=0,
            active_count=0,
            window_start=None,
            window_end=None,
            tz=tz,
            cooldown_info=cooldown_info,
        )

    window_start, window_end = compute_quota_window(
        period,
        now_tz=now_tz,
        reset_time=str(getattr(pb, "quota_reset_time", None) or "00:00"),
        week_start_day=int(getattr(pb, "quota_week_start_day", None) or 1),
    )
    assert window_start is not None and window_end is not None

    ws_db = _to_db_utc(window_start, is_sqlite=is_sqlite)
    we_db = _to_db_utc(window_end, is_sqlite=is_sqlite)

    res = await db.execute(
        select(PlaybookRun.status, func.count(PlaybookRun.id))
        .where(
            PlaybookRun.playbook_id == pb.id,
            PlaybookRun.status.in_(QUOTA_COUNTING_PLAYBOOK_RUN_STATUSES),
            PlaybookRun.created_at >= ws_db,
            PlaybookRun.created_at < we_db,
        )
        .group_by(PlaybookRun.status)
    )
    completed_count = 0
    active_count = 0
    active_set = {s.value for s in ACTIVE_PLAYBOOK_RUN_STATUSES}
    for st, cnt in res.all():
        st_val = st.value if hasattr(st, "value") else str(st)
        if st_val == PlaybookRunStatus.COMPLETED.value:
            completed_count += int(cnt)
        elif st_val in active_set:
            active_count += int(cnt)

    return _build_quota_status(
        pb,
        completed_count=completed_count,
        active_count=active_count,
        window_start=window_start,
        window_end=window_end,
        tz=tz,
        cooldown_info=cooldown_info,
    )


async def batch_get_playbook_runtime_meta(
    db: AsyncSession,
    playbooks: Iterable[Playbook],
    *,
    now: Optional[datetime] = None,
) -> dict[int, PlaybookRuntimeMeta]:
    """批量聚合列表页各剧本的配额进度、在途运行 ID 与最近运行状态，避免 N+1 查询。"""
    pb_list = list(playbooks)
    if not pb_list:
        return {}

    tz = get_app_timezone()
    now_utc = _from_db_utc(now) or datetime.now(timezone.utc)
    now_tz = now_utc.astimezone(tz)
    is_sqlite = _is_sqlite_session(db)

    pb_ids = [pb.id for pb in pb_list if pb.id is not None]
    if not pb_ids:
        return {}

    # 1. 批量查在途运行 ID（每个剧本取最新一条在途 Run）
    active_res = await db.execute(
        select(PlaybookRun.playbook_id, func.max(PlaybookRun.id))
        .where(
            PlaybookRun.playbook_id.in_(pb_ids),
            PlaybookRun.status.in_(ACTIVE_PLAYBOOK_RUN_STATUSES),
        )
        .group_by(PlaybookRun.playbook_id)
    )
    active_run_map: dict[int, int] = {
        int(pb_id): int(run_id) for pb_id, run_id in active_res.all() if pb_id is not None
    }

    # 2. 批量查每个剧本最新一条运行的状态
    latest_id_res = await db.execute(
        select(PlaybookRun.playbook_id, func.max(PlaybookRun.id))
        .where(PlaybookRun.playbook_id.in_(pb_ids))
        .group_by(PlaybookRun.playbook_id)
    )
    latest_ids = [int(rid) for _, rid in latest_id_res.all() if rid is not None]
    last_status_map: dict[int, str] = {}
    if latest_ids:
        latest_runs_res = await db.execute(
            select(PlaybookRun.playbook_id, PlaybookRun.status).where(PlaybookRun.id.in_(latest_ids))
        )
        for pb_id, st in latest_runs_res.all():
            if pb_id is not None:
                last_status_map[int(pb_id)] = st.value if hasattr(st, "value") else str(st)

    # 2b. 批量查每个剧本当前活跃的手动循环批次（零 N+1）
    active_batches_res = await db.execute(
        select(PlaybookManualBatch)
        .where(
            PlaybookManualBatch.playbook_id.in_(pb_ids),
            PlaybookManualBatch.status.in_(ACTIVE_MANUAL_BATCH_STATUSES),
        )
        .order_by(PlaybookManualBatch.id.desc())
    )
    active_batch_map: dict[int, PlaybookManualBatchSummary] = {}
    for batch in active_batches_res.scalars().all():
        if batch.playbook_id is None or int(batch.playbook_id) in active_batch_map:
            continue
        active_batch_map[int(batch.playbook_id)] = PlaybookManualBatchSummary(
            id=batch.id,
            status=batch.status,
            trigger_source=str(getattr(batch, "trigger_source", None) or "manual"),
            total_rounds=int(batch.total_rounds),
            executed_rounds=int(batch.executed_rounds),
            completed_rounds=int(batch.completed_rounds),
            failed_rounds=int(batch.failed_rounds),
            current_round=int(batch.current_round),
            interval_seconds=int(batch.interval_seconds),
            continue_on_error=bool(batch.continue_on_error),
            current_run_id=batch.current_run_id,
            next_round_at=_from_db_utc(batch.next_round_at),
            stop_reason=batch.stop_reason,
            started_at=_from_db_utc(batch.started_at),
            completed_at=_from_db_utc(batch.completed_at),
        )

    # 3. 批量聚合启用周期配额的剧本计数
    windows_by_pb: dict[int, tuple[datetime, datetime, datetime, datetime]] = {}
    for pb in pb_list:
        period = str(getattr(pb, "quota_period", None) or PlaybookQuotaPeriod.NONE.value)
        if period == PlaybookQuotaPeriod.NONE.value:
            continue
        ws, we = compute_quota_window(
            period,
            now_tz=now_tz,
            reset_time=str(getattr(pb, "quota_reset_time", None) or "00:00"),
            week_start_day=int(getattr(pb, "quota_week_start_day", None) or 1),
        )
        if ws is not None and we is not None:
            windows_by_pb[pb.id] = (
                ws,
                we,
                ws.astimezone(timezone.utc),
                we.astimezone(timezone.utc),
            )

    completed_counts: dict[int, int] = {}
    active_counts: dict[int, int] = {}
    if windows_by_pb:
        min_ws_utc = min(item[2] for item in windows_by_pb.values())
        max_we_utc = max(item[3] for item in windows_by_pb.values())
        quota_res = await db.execute(
            select(PlaybookRun.playbook_id, PlaybookRun.status, PlaybookRun.created_at).where(
                PlaybookRun.playbook_id.in_(list(windows_by_pb.keys())),
                PlaybookRun.status.in_(QUOTA_COUNTING_PLAYBOOK_RUN_STATUSES),
                PlaybookRun.created_at >= _to_db_utc(min_ws_utc, is_sqlite=is_sqlite),
                PlaybookRun.created_at < _to_db_utc(max_we_utc, is_sqlite=is_sqlite),
            )
        )
        active_set = {s.value for s in ACTIVE_PLAYBOOK_RUN_STATUSES}
        for pb_id, st, created_at in quota_res.all():
            if pb_id is None or created_at is None:
                continue
            bounds = windows_by_pb.get(int(pb_id))
            if bounds is None:
                continue
            created_utc = _from_db_utc(created_at)
            if created_utc is None or not (bounds[2] <= created_utc < bounds[3]):
                continue
            st_val = st.value if hasattr(st, "value") else str(st)
            if st_val == PlaybookRunStatus.COMPLETED.value:
                completed_counts[int(pb_id)] = completed_counts.get(int(pb_id), 0) + 1
            elif st_val in active_set:
                active_counts[int(pb_id)] = active_counts.get(int(pb_id), 0) + 1

    # 4. 批量聚合有效外部次数已满冷却记录（零 N+1 + 严格核对 owner_user_id）
    now_db = _to_db_utc(now_utc, is_sqlite=is_sqlite)
    owner_by_pb: dict[int, int] = {
        int(pb.id): int(pb.owner_user_id)
        for pb in pb_list
        if pb.id is not None and pb.owner_user_id is not None
    }
    cd_by_pb: dict[int, list[PlaybookQuotaCooldown]] = {}
    if owner_by_pb:
        cd_res = await db.execute(
            select(PlaybookQuotaCooldown).where(
                PlaybookQuotaCooldown.playbook_id.in_(pb_ids),
                PlaybookQuotaCooldown.owner_user_id.in_(sorted(set(owner_by_pb.values()))),
                PlaybookQuotaCooldown.cooldown_until > now_db,
            )
        )
        for row in cd_res.scalars().all():
            if owner_by_pb.get(int(row.playbook_id)) != int(row.owner_user_id):
                continue
            until_utc = _from_db_utc(row.cooldown_until)
            if until_utc is not None and until_utc > now_utc:
                cd_by_pb.setdefault(int(row.playbook_id), []).append(row)

    pbs_with_account_cd = [
        pb
        for pb in pb_list
        if any(
            r.scope_type == "account" and r.account_id is not None
            for r in cd_by_pb.get(pb.id, [])
        )
    ]
    pool_ctx = (
        await _load_account_pool_context_for_playbooks(db, pbs_with_account_cd)
        if pbs_with_account_cd
        else None
    )

    meta_map: dict[int, PlaybookRuntimeMeta] = {}
    for pb in pb_list:
        win = windows_by_pb.get(pb.id)
        ws = win[0] if win else None
        we = win[1] if win else None
        cooldown_info = _summarize_playbook_cooldowns(
            pb, cd_by_pb.get(pb.id, []), now_utc=now_utc, tz=tz, pool_ctx=pool_ctx
        )
        q_status = _build_quota_status(
            pb,
            completed_count=completed_counts.get(pb.id, 0),
            active_count=active_counts.get(pb.id, 0),
            window_start=ws,
            window_end=we,
            tz=tz,
            cooldown_info=cooldown_info,
        )
        meta_map[pb.id] = PlaybookRuntimeMeta(
            quota_status=q_status,
            active_run_id=active_run_map.get(pb.id),
            last_run_status=last_status_map.get(pb.id),
            active_manual_batch=active_batch_map.get(pb.id),
        )
    return meta_map
