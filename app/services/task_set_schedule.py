from __future__ import annotations

import json
import math
import re
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.date import DateTrigger
from apscheduler.triggers.interval import IntervalTrigger

from app.models.task import TriggerType
from app.services.template_renderer import get_app_timezone, is_within_daily_window

ALLOWED_CRON_KEYS = frozenset({"year", "month", "day", "day_of_week", "hour", "minute", "second"})
ALLOWED_MANUAL_INTERVAL_KEYS = frozenset({"hours", "minutes", "seconds"})
ALLOWED_SCHEDULER_INTERVAL_KEYS = frozenset({"hours", "minutes", "seconds", "start_date"})
MIN_INTERVAL_SECONDS = 1
MAX_INTERVAL_SECONDS = 86400 * 30  # 2592000 秒（30 天 / 720 小时）
DEFAULT_INTERVAL_SECONDS = 3600
SIMPLE_CRON_WILDCARD_KEYS = ("year", "month", "day", "day_of_week")
HHMM_PATTERN = re.compile(r"^([01]\d|2[0-3]):([0-5]\d)$")
INT_STR_PATTERN = re.compile(r"^\d+$")
MIN_OFFSET_MINUTES = -720
MAX_OFFSET_MINUTES = 720
INTERVAL_PHASE_BASE = (2026, 1, 1, 0, 0, 0)


@dataclass(frozen=True)
class EffectiveScheduleResult:
    desired_enabled: bool
    effective_enabled: bool
    source_mode: str  # "inherited" | "offset" | "custom" | "disabled"
    is_time_overridden: bool
    is_window_overridden: bool
    is_enabled_overridden: bool
    applied_offset_minutes: int
    effective_trigger_type: str
    effective_trigger_config: dict[str, Any]
    effective_daily_window_start: Optional[str]
    effective_daily_window_end: Optional[str]
    cross_day_shift: int
    is_expired_date: bool
    next_run_at: Optional[datetime]
    next_send_window_start: Optional[datetime]
    next_send_window_end: Optional[datetime]
    block_reason: Optional[str]
    warnings: list[str] = field(default_factory=list)


def validate_offset_minutes(value: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError("账号偏移分钟数必须为整数")
    if value < MIN_OFFSET_MINUTES or value > MAX_OFFSET_MINUTES:
        raise ValueError(f"账号偏移分钟数必须在 {MIN_OFFSET_MINUTES} ~ {MAX_OFFSET_MINUTES} 之间")
    return value


def _parse_hhmm_minutes(raw: str) -> int:
    m = HHMM_PATTERN.fullmatch(raw)
    if not m:
        raise ValueError(f"每日活跃窗口格式无效（须为 HH:MM）：{raw}")
    return int(m.group(1)) * 60 + int(m.group(2))


def _format_hhmm_minutes(total_minutes: int) -> str:
    wrapped = total_minutes % 1440
    hour, minute = divmod(wrapped, 60)
    return f"{hour:02d}:{minute:02d}"


def validate_daily_window(
    start: Optional[str],
    end: Optional[str],
) -> tuple[Optional[str], Optional[str]]:
    clean_start = start.strip() if isinstance(start, str) and start.strip() else None
    clean_end = end.strip() if isinstance(end, str) and end.strip() else None
    if clean_start is None and clean_end is None:
        return None, None
    if clean_start is None or clean_end is None:
        raise ValueError("每日活跃窗口起止时间必须成对填写或同时留空")
    _parse_hhmm_minutes(clean_start)
    _parse_hhmm_minutes(clean_end)
    return clean_start, clean_end


def parse_trigger_config(raw: Any) -> dict[str, Any]:
    if raw is None:
        return {}
    if isinstance(raw, dict):
        return dict(raw)
    if isinstance(raw, str):
        text = raw.strip()
        if not text:
            return {}
        try:
            parsed = json.loads(text)
        except ValueError as exc:
            raise ValueError(f"触发器配置不是合法 JSON：{exc}") from exc
        if not isinstance(parsed, dict):
            raise ValueError("触发器配置必须为 JSON 对象")
        return parsed
    raise ValueError("触发器配置格式无效")


def parse_iso_datetime(raw: Any, *, tz=None) -> datetime:
    tz = tz or get_app_timezone()
    if isinstance(raw, datetime):
        dt = raw
    elif isinstance(raw, str):
        text = raw.strip()
        if not text:
            raise ValueError("一次性定时 run_date 不能为空")
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        try:
            dt = datetime.fromisoformat(text)
        except ValueError as exc:
            raise ValueError(f"一次性定时 run_date 不是合法的 ISO-8601 时间：{raw}") from exc
    else:
        raise ValueError("一次性定时 run_date 必须为 ISO-8601 时间字符串")

    if dt.tzinfo is None:
        return dt.replace(tzinfo=tz)
    return dt.astimezone(tz)


def validate_trigger_spec(
    trigger_type: str,
    trigger_config: Any,
    *,
    tz=None,
) -> tuple[str, dict[str, Any]]:
    tz = tz or get_app_timezone()
    if trigger_type not in {TriggerType.INTERVAL, TriggerType.CRON, TriggerType.DATE}:
        raise ValueError(f"不支持的触发器类型：{trigger_type}")

    cfg = parse_trigger_config(trigger_config)

    if trigger_type == TriggerType.INTERVAL:
        seconds = cfg.get("seconds")
        if (
            seconds is None
            or isinstance(seconds, bool)
            or not isinstance(seconds, (int, float))
            or not math.isfinite(seconds)
            or seconds <= 0
        ):
            raise ValueError("间隔触发器 seconds 必须为大于 0 的数字")
        # 仅保留合法数值，忽略外部手填的 start_date（受管固定相位由引擎确定性生成）
        normalized_seconds: int | float = int(seconds) if float(seconds).is_integer() else float(seconds)
        return TriggerType.INTERVAL, {"seconds": normalized_seconds}

    if trigger_type == TriggerType.CRON:
        unknown_keys = set(cfg.keys()) - ALLOWED_CRON_KEYS
        if unknown_keys:
            raise ValueError(f"cron 配置包含不支持的字段：{', '.join(sorted(unknown_keys))}")
        cleaned: dict[str, Any] = {}
        for k, v in cfg.items():
            if v is None:
                continue
            if isinstance(v, bool):
                raise ValueError(f"cron 字段 {k} 不能为布尔值")
            if isinstance(v, str):
                s = v.strip()
                if not s:
                    continue
                cleaned[k] = s
            else:
                cleaned[k] = v
        if not cleaned:
            raise ValueError("cron 配置不能为空")
        try:
            CronTrigger(
                year=cleaned.get("year"),
                month=cleaned.get("month"),
                day=cleaned.get("day"),
                day_of_week=cleaned.get("day_of_week"),
                hour=cleaned.get("hour"),
                minute=cleaned.get("minute"),
                second=cleaned.get("second"),
                timezone=tz,
            )
        except Exception as exc:
            raise ValueError(f"cron 配置无效：{exc}") from exc
        return TriggerType.CRON, cleaned

    # TriggerType.DATE
    run_date_raw = cfg.get("run_date")
    if run_date_raw is None or (isinstance(run_date_raw, str) and not run_date_raw.strip()):
        raise ValueError("一次性定时触发器必须显式提供 run_date")
    dt = parse_iso_datetime(run_date_raw, tz=tz)
    return TriggerType.DATE, {"run_date": dt.isoformat()}


def _parse_single_int_cron_field(value: Any, min_val: int, max_val: int) -> Optional[int]:
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value if min_val <= value <= max_val else None
    if isinstance(value, str):
        s = value.strip()
        if INT_STR_PATTERN.fullmatch(s):
            iv = int(s)
            return iv if min_val <= iv <= max_val else None
    return None


def _shift_cron_config(config: dict[str, Any], offset_minutes: int, *, tz=None) -> tuple[dict[str, Any], int]:
    if offset_minutes == 0:
        return dict(config), 0

    for k in SIMPLE_CRON_WILDCARD_KEYS:
        val = config.get(k)
        if val is not None and str(val).strip() not in {"", "*"}:
            raise ValueError(
                f"复杂 cron 规则（含 {k}={val}）不支持叠加非零账号偏移，请将账号偏移设为 0 或为该项设置自定义时间"
            )

    hour = _parse_single_int_cron_field(config.get("hour"), 0, 23)
    minute = _parse_single_int_cron_field(config.get("minute"), 0, 59)
    if hour is None or minute is None:
        raise ValueError(
            "复杂 cron 规则（hour/minute 非单一整数）不支持叠加非零账号偏移，请将账号偏移设为 0 或为该项设置自定义时间"
        )

    raw_second = config.get("second")
    second: Optional[int] = None
    if raw_second is not None:
        second = _parse_single_int_cron_field(raw_second, 0, 59)
        if second is None:
            raise ValueError(
                "复杂 cron 规则（second 非单一整数）不支持叠加非零账号偏移，请将账号偏移设为 0 或为该项设置自定义时间"
            )

    day_shift, rem = divmod(hour * 60 + minute + offset_minutes, 1440)
    new_hour, new_minute = divmod(rem, 60)
    shifted: dict[str, Any] = {"hour": new_hour, "minute": new_minute}
    if second is not None:
        shifted["second"] = second

    # 校验偏移后的 CronTrigger 仍然合法
    tz = tz or get_app_timezone()
    CronTrigger(
        hour=shifted["hour"],
        minute=shifted["minute"],
        second=shifted.get("second"),
        timezone=tz,
    )
    return shifted, day_shift


def is_date_task_expired(
    task_or_trigger_type: Any,
    trigger_config: Any = None,
    *,
    now: Optional[datetime] = None,
    tz=None,
) -> bool:
    """判断一次性 date 任务是否已到/超过触发时刻（统一供启动、运行期、入队与同步守卫共用）。"""
    tz = tz or get_app_timezone()
    if hasattr(task_or_trigger_type, "trigger_type"):
        ttype = getattr(task_or_trigger_type, "trigger_type", None)
        tcfg = getattr(task_or_trigger_type, "trigger_config", None)
    else:
        ttype = task_or_trigger_type
        tcfg = trigger_config

    if ttype != TriggerType.DATE:
        return False
    try:
        cfg = parse_trigger_config(tcfg)
        raw = cfg.get("run_date")
        if not raw:
            return False
        run_dt = parse_iso_datetime(raw, tz=tz)
    except Exception:
        return False

    current_now = now or datetime.now(timezone.utc)
    if current_now.tzinfo is None:
        current_now = current_now.replace(tzinfo=timezone.utc)
    return run_dt <= current_now.astimezone(tz)


def compute_next_windowed_fire_time(
    trigger,
    *,
    now_tz: datetime,
    window_start: Optional[str] = None,
    window_end: Optional[str] = None,
    tz=None,
    max_steps: int = 400,
    max_horizon_days: int = 370,
) -> tuple[Optional[datetime], bool]:
    """
    计算结合每日活跃窗口后的下一次真实可发送触发时间：
    - 返回 (next_fire_time, all_skipped_outside_window)；
    - CR-C03：按触发器类型分别推进且跳窗时严格以 previous_fire_time=None 重算：
      - DateTrigger：仅检查唯一触发时刻是否在窗口内；
      - IntervalTrigger：以 prev=None 从下一个窗口起点重算，APScheduler 内部基于 start_date 自动保留相位并 O(1) 跳跃；
      - CronTrigger：以 prev=None 从下一个窗口起点直接搜索首个 >= 窗口起点的合法触发点；
    - 若在观察期（370 天）内无任何触发落入窗口，返回 (None, True)。
    """
    tz = tz or get_app_timezone()
    tz_name = getattr(tz, "key", None)
    if now_tz.tzinfo is None:
        now_tz = now_tz.replace(tzinfo=tz)
    else:
        now_tz = now_tz.astimezone(tz)

    cand = trigger.get_next_fire_time(None, now_tz)
    if cand is None:
        return None, False

    if not (window_start and window_end):
        return cand.astimezone(tz), False

    if isinstance(trigger, DateTrigger):
        cand_tz = cand.astimezone(tz)
        if is_within_daily_window(window_start, window_end, now=cand_tz, tz_name=tz_name):
            return cand_tz, False
        return None, True

    ws_minutes = _parse_hhmm_minutes(window_start)
    ws_h, ws_m = divmod(ws_minutes, 60)
    horizon = now_tz + timedelta(days=max_horizon_days)

    for _ in range(max_steps):
        if cand is None or cand > horizon:
            return None, True
        cand_tz = cand.astimezone(tz)
        if is_within_daily_window(window_start, window_end, now=cand_tz, tz_name=tz_name):
            return cand_tz, False

        # 直接跳到下一个每日活跃窗口起点，严格传 prev=None 避免 APScheduler 3.11 逐周期/逐微秒空转
        ws_today = cand_tz.replace(hour=ws_h, minute=ws_m, second=0, microsecond=0)
        jump_target = ws_today if ws_today > cand_tz else (ws_today + timedelta(days=1))
        if jump_target <= cand_tz:
            jump_target = cand_tz + timedelta(microseconds=1)

        if isinstance(trigger, IntervalTrigger):
            nxt = trigger.get_next_fire_time(None, jump_target)
        elif isinstance(trigger, CronTrigger):
            nxt = trigger.get_next_fire_time(None, jump_target)
        else:
            nxt = trigger.get_next_fire_time(None, jump_target)

        if nxt is None or nxt <= cand_tz:
            return None, True
        cand = nxt

    return None, True


def normalize_manual_interval_config(config: dict[str, Any]) -> dict[str, int]:
    """校验并归一化普通定时任务（及命令集任务）的固定间隔配置为 {"seconds": <正整数>}。"""
    if not isinstance(config, dict):
        raise ValueError("固定间隔配置必须为 JSON 对象")

    unknown_keys = set(config.keys()) - ALLOWED_MANUAL_INTERVAL_KEYS
    if unknown_keys:
        raise ValueError(f"固定间隔配置包含不支持的字段：{', '.join(sorted(unknown_keys))}")

    if all(config.get(k) is None for k in ("hours", "minutes", "seconds")):
        raise ValueError("固定间隔周期不能为空，请至少配置小时、分钟或秒")

    parts: dict[str, int] = {}
    for key in ("hours", "minutes", "seconds"):
        val = config.get(key)
        if val is None:
            parts[key] = 0
            continue
        if isinstance(val, bool) or not isinstance(val, int):
            raise ValueError(f"固定间隔的 {key} 必须为非负整数")
        if val < 0:
            raise ValueError(f"固定间隔的 {key} 不能为负数")
        parts[key] = val

    total_seconds = parts["hours"] * 3600 + parts["minutes"] * 60 + parts["seconds"]
    if total_seconds < MIN_INTERVAL_SECONDS:
        raise ValueError("固定间隔总周期必须大于 0 秒")
    if total_seconds > MAX_INTERVAL_SECONDS:
        raise ValueError(f"固定间隔总周期不能超过 30 天（{MAX_INTERVAL_SECONDS} 秒）")

    return {"seconds": total_seconds}


def build_apscheduler_trigger(
    trigger_type: str,
    trigger_config: dict[str, Any],
    *,
    allow_interval_start_date: bool = False,
    max_interval_seconds: Optional[int | float] = None,
    tz=None,
):
    tz = tz or get_app_timezone()
    if trigger_type == TriggerType.INTERVAL:
        if not isinstance(trigger_config, dict):
            raise ValueError("Invalid interval trigger config: must be an object")

        unknown_keys = set(trigger_config.keys()) - ALLOWED_SCHEDULER_INTERVAL_KEYS
        if unknown_keys:
            raise ValueError(
                f"Invalid interval trigger keys: {', '.join(sorted(unknown_keys))}"
            )

        interval_keys_present = any(
            k in trigger_config for k in ("hours", "minutes", "seconds")
        )
        if not interval_keys_present:
            # 存量老库空 {} 或仅含 start_date 的旧夹具保持运行期 3600s 兼容兜底
            total_seconds: int | float = DEFAULT_INTERVAL_SECONDS
        else:
            if all(trigger_config.get(k) is None for k in ("hours", "minutes", "seconds")):
                raise ValueError(
                    "Invalid interval config: hours/minutes/seconds cannot all be null"
                )
            unit_multipliers = (("hours", 3600), ("minutes", 60), ("seconds", 1))
            total_seconds = 0
            for key, multiplier in unit_multipliers:
                val = trigger_config.get(key)
                if val is None:
                    continue
                if (
                    isinstance(val, bool)
                    or not isinstance(val, (int, float))
                    or not math.isfinite(val)
                    or val < 0
                ):
                    raise ValueError(f"Invalid interval {key}: {val}")
                total_seconds += val * multiplier

            if not math.isfinite(total_seconds) or total_seconds <= 0:
                raise ValueError(f"Invalid interval seconds: {total_seconds}")
            if max_interval_seconds is not None and total_seconds > max_interval_seconds:
                raise ValueError(
                    f"Invalid interval seconds (must be <= {max_interval_seconds}): {total_seconds}"
                )
            if isinstance(total_seconds, float) and total_seconds.is_integer():
                total_seconds = int(total_seconds)

        try:
            if allow_interval_start_date and trigger_config.get("start_date"):
                start_dt = parse_iso_datetime(trigger_config["start_date"], tz=tz)
                return IntervalTrigger(seconds=total_seconds, start_date=start_dt, timezone=tz)
            return IntervalTrigger(seconds=total_seconds, timezone=tz)
        except OverflowError as exc:
            raise ValueError(f"Invalid interval seconds (overflow): {total_seconds}") from exc

    if trigger_type == TriggerType.CRON:
        return CronTrigger(
            year=trigger_config.get("year"),
            month=trigger_config.get("month"),
            day=trigger_config.get("day"),
            day_of_week=trigger_config.get("day_of_week"),
            hour=trigger_config.get("hour"),
            minute=trigger_config.get("minute"),
            second=trigger_config.get("second"),
            timezone=tz,
        )

    if trigger_type == TriggerType.DATE:
        run_date = trigger_config.get("run_date")
        if run_date:
            dt = parse_iso_datetime(run_date, tz=tz)
            return DateTrigger(run_date=dt, timezone=tz)
        return DateTrigger(run_date=datetime.now(tz), timezone=tz)

    raise ValueError(f"Unknown trigger type: {trigger_type}")


def resolve_effective_schedule(
    *,
    default_trigger_type: str,
    default_trigger_config: Any,
    default_daily_window_start: Optional[str] = None,
    default_daily_window_end: Optional[str] = None,
    item_is_active: bool = True,
    set_is_active: bool = True,
    binding_is_active: bool = True,
    offset_minutes: int = 0,
    override_enabled: Optional[bool] = None,
    override_trigger_type: Optional[str] = None,
    override_trigger_config: Any = None,
    override_daily_window_start: Optional[str] = None,
    override_daily_window_end: Optional[str] = None,
    random_delay_min: float = 0.0,
    random_delay_max: float = 0.0,
    account_is_active: bool = True,
    account_logged_in: bool = True,
    risk_paused: bool = False,
    circuit_broken: bool = False,
    reject_expired_date: bool = False,
    now: Optional[datetime] = None,
    tz=None,
) -> EffectiveScheduleResult:
    """任务集合生效触发器与每日窗口纯函数计算（校验、预览、同步 100% 共用）。"""
    tz = tz or get_app_timezone()
    current_now = now or datetime.now(timezone.utc)
    if current_now.tzinfo is None:
        current_now = current_now.replace(tzinfo=timezone.utc)
    now_tz = current_now.astimezone(tz)

    validated_offset = validate_offset_minutes(offset_minutes)
    base_ttype, base_tcfg = validate_trigger_spec(
        default_trigger_type, default_trigger_config, tz=tz
    )
    base_win_start, base_win_end = validate_daily_window(
        default_daily_window_start, default_daily_window_end
    )

    has_ov_type = override_trigger_type is not None and str(override_trigger_type).strip() != ""
    has_ov_cfg = override_trigger_config is not None and (
        not isinstance(override_trigger_config, str) or override_trigger_config.strip() != ""
    )
    if has_ov_type != has_ov_cfg:
        raise ValueError("自定义覆写触发器类型与配置必须成对提供或同时留空")

    ov_win_start, ov_win_end = validate_daily_window(
        override_daily_window_start, override_daily_window_end
    )

    is_time_overridden = has_ov_type and has_ov_cfg
    is_window_overridden = ov_win_start is not None and ov_win_end is not None
    is_enabled_overridden = override_enabled is not None

    if is_time_overridden:
        chosen_ttype, chosen_tcfg = validate_trigger_spec(
            str(override_trigger_type).strip(), override_trigger_config, tz=tz
        )
        applied_offset = 0
    else:
        chosen_ttype, chosen_tcfg = base_ttype, base_tcfg
        applied_offset = validated_offset

    warnings: list[str] = []
    cross_day_shift = 0
    is_expired_date = False

    if chosen_ttype == TriggerType.INTERVAL:
        seconds = chosen_tcfg["seconds"]
        anchor = datetime(*INTERVAL_PHASE_BASE, tzinfo=tz) + timedelta(minutes=applied_offset)
        effective_tcfg: dict[str, Any] = {
            "seconds": seconds,
            "start_date": anchor.isoformat(),
        }
        if applied_offset != 0:
            offset_sec = abs(applied_offset) * 60
            ratio = offset_sec / float(seconds)
            if abs(ratio - round(ratio)) < 1e-9:
                warnings.append("偏移量恰好为周期整数倍，与默认相位同相")
    elif chosen_ttype == TriggerType.CRON:
        effective_tcfg, cross_day_shift = _shift_cron_config(
            chosen_tcfg, applied_offset, tz=tz
        )
        if cross_day_shift != 0:
            sign = "+" if cross_day_shift > 0 else ""
            warnings.append(f"跨日顺延（{sign}{cross_day_shift} 天）")
    else:
        base_dt = parse_iso_datetime(chosen_tcfg["run_date"], tz=tz)
        eff_dt = base_dt + timedelta(minutes=applied_offset)
        cross_day_shift = (eff_dt.date() - base_dt.date()).days
        effective_tcfg = {"run_date": eff_dt.isoformat()}
        is_expired_date = eff_dt <= now_tz
        if cross_day_shift != 0:
            sign = "+" if cross_day_shift > 0 else ""
            warnings.append(f"跨日顺延（{sign}{cross_day_shift} 天）")

    # 每日活跃窗口：覆写优先，否则按继承逻辑在未覆写时间且非零偏移时同步平移
    if is_window_overridden:
        eff_win_start, eff_win_end = ov_win_start, ov_win_end
    elif base_win_start is not None and base_win_end is not None:
        if not is_time_overridden and applied_offset != 0:
            eff_win_start = _format_hhmm_minutes(_parse_hhmm_minutes(base_win_start) + applied_offset)
            eff_win_end = _format_hhmm_minutes(_parse_hhmm_minutes(base_win_end) + applied_offset)
        else:
            eff_win_start, eff_win_end = base_win_start, base_win_end
    else:
        eff_win_start, eff_win_end = None, None

    desired_enabled = bool(
        set_is_active and item_is_active and binding_is_active and (override_enabled is not False)
    )

    if reject_expired_date and desired_enabled and is_expired_date:
        raise ValueError("一次性定时时间已过期，请调整触发时间或关闭对应项")

    # 按明确优先级给出阻断原因（熔断优先级高于过期 date，满足建议 3）
    block_reason: Optional[str] = None
    if not set_is_active:
        block_reason = "set_disabled"
    elif not item_is_active:
        block_reason = "item_disabled"
    elif not binding_is_active:
        block_reason = "binding_disabled"
    elif override_enabled is False:
        block_reason = "override_disabled"
    elif risk_paused:
        block_reason = "risk_paused"
    elif not account_is_active:
        block_reason = "account_inactive"
    elif not account_logged_in:
        block_reason = "account_unlogged_in"
    elif circuit_broken:
        block_reason = "circuit_broken"
    elif is_expired_date:
        block_reason = "expired_date"

    effective_enabled = desired_enabled and block_reason is None

    if override_enabled is False or not desired_enabled:
        source_mode = "disabled"
    elif is_time_overridden or is_window_overridden:
        source_mode = "custom"
    elif applied_offset != 0:
        source_mode = "offset"
    else:
        source_mode = "inherited"

    # 计算预览下次触发与发送窗口（CR-C03：严格结合每日活跃窗口过滤，预览与运行时跳过一致）
    next_run_at: Optional[datetime] = None
    next_send_start: Optional[datetime] = None
    next_send_end: Optional[datetime] = None
    if desired_enabled and not is_expired_date:
        trigger = build_apscheduler_trigger(
            chosen_ttype,
            effective_tcfg,
            allow_interval_start_date=True,
            tz=tz,
        )
        next_run_at, skipped_outside_window = compute_next_windowed_fire_time(
            trigger,
            now_tz=now_tz,
            window_start=eff_win_start,
            window_end=eff_win_end,
            tz=tz,
        )
        if skipped_outside_window:
            warnings.append("触发时间落于每日活跃窗口外，无有效可发送时间")
        if next_run_at is not None:
            next_send_start = next_run_at + timedelta(seconds=max(0.0, float(random_delay_min or 0.0)))
            next_send_end = next_run_at + timedelta(seconds=max(0.0, float(random_delay_max or 0.0)))

    return EffectiveScheduleResult(
        desired_enabled=desired_enabled,
        effective_enabled=effective_enabled,
        source_mode=source_mode,
        is_time_overridden=is_time_overridden,
        is_window_overridden=is_window_overridden,
        is_enabled_overridden=is_enabled_overridden,
        applied_offset_minutes=applied_offset,
        effective_trigger_type=chosen_ttype,
        effective_trigger_config=effective_tcfg,
        effective_daily_window_start=eff_win_start,
        effective_daily_window_end=eff_win_end,
        cross_day_shift=cross_day_shift,
        is_expired_date=is_expired_date,
        next_run_at=next_run_at,
        next_send_window_start=next_send_start,
        next_send_window_end=next_send_end,
        block_reason=block_reason,
        warnings=warnings,
    )
