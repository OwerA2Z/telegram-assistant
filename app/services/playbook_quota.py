from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import json
import math
import re
from typing import Any, Iterable, Optional

from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.date import DateTrigger
from apscheduler.triggers.interval import IntervalTrigger
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.playbook import Playbook, PlaybookQuotaPeriod, PlaybookTriggerType
from app.models.playbook_manual_batch import (
    ACTIVE_MANUAL_BATCH_STATUSES,
    PlaybookManualBatch,
)
from app.models.playbook_run import (
    ACTIVE_PLAYBOOK_RUN_STATUSES,
    QUOTA_COUNTING_PLAYBOOK_RUN_STATUSES,
    PlaybookRun,
    PlaybookRunStatus,
)
from app.schemas.playbook import PlaybookManualBatchSummary, PlaybookQuotaStatus
from app.services.task_set_schedule import ALLOWED_CRON_KEYS, parse_iso_datetime
from app.services.template_renderer import get_app_timezone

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


def _build_quota_status(
    pb: Playbook,
    *,
    completed_count: int,
    active_count: int,
    window_start: Optional[datetime],
    window_end: Optional[datetime],
    tz,
) -> PlaybookQuotaStatus:
    period = str(getattr(pb, "quota_period", None) or PlaybookQuotaPeriod.NONE.value)
    max_runs = getattr(pb, "quota_max_runs", None)
    reset_time = str(getattr(pb, "quota_reset_time", None) or "00:00")
    week_start_day = int(getattr(pb, "quota_week_start_day", None) or 1)

    if period == PlaybookQuotaPeriod.NONE.value:
        return PlaybookQuotaStatus(
            quota_period="none",
            quota_max_runs=max_runs,
            quota_reset_time=reset_time,
            quota_week_start_day=week_start_day,
            used_count=0,
            completed_count=0,
            active_count=0,
            remaining_count=None,
            is_exhausted=False,
            window_start=None,
            window_end=None,
            next_reset_at=None,
            timezone=_tz_label(tz),
        )

    used_count = completed_count + active_count
    remaining = max(0, max_runs - used_count) if max_runs is not None else None
    is_exhausted = max_runs is not None and used_count >= max_runs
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
        next_reset_at=window_end,
        timezone=_tz_label(tz),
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

    period = str(getattr(pb, "quota_period", None) or PlaybookQuotaPeriod.NONE.value)
    if period == PlaybookQuotaPeriod.NONE.value:
        return _build_quota_status(
            pb,
            completed_count=0,
            active_count=0,
            window_start=None,
            window_end=None,
            tz=tz,
        )

    window_start, window_end = compute_quota_window(
        period,
        now_tz=now_tz,
        reset_time=str(getattr(pb, "quota_reset_time", None) or "00:00"),
        week_start_day=int(getattr(pb, "quota_week_start_day", None) or 1),
    )
    assert window_start is not None and window_end is not None

    is_sqlite = _is_sqlite_session(db)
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

    meta_map: dict[int, PlaybookRuntimeMeta] = {}
    for pb in pb_list:
        win = windows_by_pb.get(pb.id)
        ws = win[0] if win else None
        we = win[1] if win else None
        q_status = _build_quota_status(
            pb,
            completed_count=completed_counts.get(pb.id, 0),
            active_count=active_counts.get(pb.id, 0),
            window_start=ws,
            window_end=we,
            tz=tz,
        )
        meta_map[pb.id] = PlaybookRuntimeMeta(
            quota_status=q_status,
            active_run_id=active_run_map.get(pb.id),
            last_run_status=last_status_map.get(pb.id),
            active_manual_batch=active_batch_map.get(pb.id),
        )
    return meta_map
