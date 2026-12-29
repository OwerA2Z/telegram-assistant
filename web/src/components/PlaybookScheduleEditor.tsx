import { useMemo, useState } from "react";
import {
  Alert,
  Button,
  Card,
  Checkbox,
  Collapse,
  DatePicker,
  Divider,
  Input,
  InputNumber,
  Radio,
  Segmented,
  Select,
  Space,
  Switch,
  Tag,
  TimePicker,
  Typography,
} from "antd";
import {
  CalendarOutlined,
  ClockCircleOutlined,
  ThunderboltOutlined,
} from "@ant-design/icons";
import dayjs from "dayjs";
import type { Playbook } from "../api/playbooks";
import {
  buildIsoInTimeZone,
  formatIsoInTimeZone,
  nowPlusMinutesIsoInTimeZone,
  parseIsoToWallDayjsInTimeZone,
} from "../utils/timezone";

export interface ScheduleQuotaValue {
  trigger_type: "manual" | "interval" | "cron" | "date";
  trigger_config: string;
  daily_window_start?: string | null;
  daily_window_end?: string | null;
  schedule_run_count?: number;
  schedule_run_interval_seconds?: number;
  schedule_continue_on_error?: boolean;
  quota_period: "none" | "daily" | "weekly";
  quota_max_runs?: number | null;
  quota_reset_time: string;
  quota_week_start_day: number;
}

const WEEKDAY_OPTIONS = [
  { label: "周一", value: "mon", iso: 1 },
  { label: "周二", value: "tue", iso: 2 },
  { label: "周三", value: "wed", iso: 3 },
  { label: "周四", value: "thu", iso: 4 },
  { label: "周五", value: "fri", iso: 5 },
  { label: "周六", value: "sat", iso: 6 },
  { label: "周日", value: "sun", iso: 7 },
] as const;

const WEEKDAY_LABEL_BY_KEY: Record<string, string> = {
  mon: "周一",
  tue: "周二",
  wed: "周三",
  thu: "周四",
  fri: "周五",
  sat: "周六",
  sun: "周日",
  "0": "周一",
  "1": "周二",
  "2": "周三",
  "3": "周四",
  "4": "周五",
  "5": "周六",
  "6": "周日",
};

const ISO_DAY_LABEL: Record<number, string> = {
  1: "周一",
  2: "周二",
  3: "周三",
  4: "周四",
  5: "周五",
  6: "周六",
  7: "周日",
};

const HOUR_OPTIONS = Array.from({ length: 24 }, (_, h) => ({
  label: `${String(h).padStart(2, "0")} 时`,
  value: h,
}));

const MINUTE_OPTIONS = Array.from({ length: 60 }, (_, m) => ({
  label: `${String(m).padStart(2, "0")} 分`,
  value: m,
}));

const ALLOWED_VISUAL_CRON_KEYS = new Set(["day_of_week", "hour", "minute"]);
const ALLOWED_ALL_CRON_KEYS = new Set([
  "year",
  "month",
  "day",
  "day_of_week",
  "hour",
  "minute",
  "second",
]);

export function validateScheduleQuotaValue(value: ScheduleQuotaValue): string | null {
  if (value.quota_period !== "none") {
    const maxRuns = value.quota_max_runs;
    if (
      typeof maxRuns !== "number" ||
      !Number.isInteger(maxRuns) ||
      maxRuns < 1 ||
      maxRuns > 10000
    ) {
      return "启用按日/按周配额时必须填写 1~10000 之间的每周期最大执行次数";
    }
  }

  if (value.trigger_type === "manual") {
    return null;
  }

  const runCount = value.schedule_run_count ?? 1;
  if (
    typeof runCount !== "number" ||
    !Number.isInteger(runCount) ||
    runCount < 1 ||
    runCount > 50
  ) {
    return "每次定时触发执行次数必须为 1~50 之间的整数";
  }

  const runInterval = value.schedule_run_interval_seconds ?? 60;
  if (
    typeof runInterval !== "number" ||
    !Number.isInteger(runInterval) ||
    runInterval < 5 ||
    runInterval > 86400
  ) {
    return "定时循环轮间间隔必须为 5~86400 秒（5 秒 ~ 24 小时）之间的整数";
  }

  const cfg = safeParseConfig(value.trigger_config);
  if (!cfg) {
    return "触发器配置必须为合法 JSON 对象";
  }

  if (value.trigger_type === "interval") {
    const secs = cfg.seconds;
    if (typeof secs !== "number" || !Number.isFinite(secs) || secs <= 0) {
      return "固定间隔触发器必须填写大于 0 的有效间隔时间";
    }
    if (typeof cfg.start_date === "string" && cfg.start_date.trim().length === 0) {
      return "固定间隔触发器的 start_date 不能为空白字符串";
    }
    return null;
  }

  if (value.trigger_type === "cron") {
    const keys = Object.keys(cfg);
    const unknown = keys.filter((k) => !ALLOWED_ALL_CRON_KEYS.has(k));
    if (unknown.length > 0) {
      return `Cron 配置包含不支持的字段：${unknown.join(", ")}`;
    }
    for (const k of keys) {
      const v = cfg[k];
      if (typeof v === "string" && v.trim().length === 0) {
        return `Cron 字段 ${k} 不能为空白字符串`;
      }
    }
    const hasEffective = keys.some((k) => {
      const v = cfg[k];
      if (v === null || v === undefined) return false;
      if (typeof v === "string") return v.trim().length > 0;
      return true;
    });
    if (!hasEffective) {
      return "Cron 定时规则不能为空，请至少配置执行小时或分钟";
    }
    return null;
  }

  if (value.trigger_type === "date") {
    const raw = cfg.run_date;
    if (typeof raw !== "string" || !raw.trim()) {
      return "一次性定时必须选择有效的执行时间（run_date 不能为空）";
    }
    const parsed = parseIsoToWallDayjsInTimeZone(raw, "UTC");
    if (!parsed || !parsed.isValid()) {
      return "一次性定时 run_date 格式无效";
    }
    return null;
  }

  return null;
}

function safeParseConfig(raw: string | undefined | null): Record<string, unknown> | null {
  try {
    const parsed = JSON.parse(raw || "{}");
    if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
      return parsed as Record<string, unknown>;
    }
    return null;
  } catch {
    return null;
  }
}

function parseIntList(raw: unknown, min: number, max: number): number[] | null {
  if (typeof raw === "number" && Number.isInteger(raw) && raw >= min && raw <= max) {
    return [raw];
  }
  if (typeof raw === "string") {
    const text = raw.trim();
    if (!text) return null;
    const parts = text.split(",").map((s) => s.trim());
    const nums: number[] = [];
    for (const p of parts) {
      if (!/^\d+$/.test(p)) return null;
      const n = Number(p);
      if (n < min || n > max) return null;
      if (!nums.includes(n)) nums.push(n);
    }
    return nums.length > 0 ? nums.sort((a, b) => a - b) : null;
  }
  return null;
}

function parseSingleInt(raw: unknown, min: number, max: number): number | null {
  const list = parseIntList(raw, min, max);
  return list && list.length === 1 ? list[0] : null;
}

function parseDayOfWeekList(raw: unknown): string[] | null {
  if (raw === undefined || raw === null || raw === "" || raw === "*") {
    return [];
  }
  if (typeof raw !== "string") return null;
  const text = raw.trim().toLowerCase();
  if (!text || text === "*") return [];

  const validKeys = new Set<string>(WEEKDAY_OPTIONS.map((w) => w.value));
  const orderedKeys = WEEKDAY_OPTIONS.map((w) => w.value);
  const result: string[] = [];

  for (const segment of text.split(",").map((s) => s.trim())) {
    if (segment.includes("-")) {
      const [startKey, endKey] = segment.split("-").map((s) => s.trim());
      const si = orderedKeys.indexOf(startKey as (typeof orderedKeys)[number]);
      const ei = orderedKeys.indexOf(endKey as (typeof orderedKeys)[number]);
      if (si === -1 || ei === -1 || si > ei) return null;
      for (let i = si; i <= ei; i++) {
        if (!result.includes(orderedKeys[i])) result.push(orderedKeys[i]);
      }
    } else if (validKeys.has(segment)) {
      if (!result.includes(segment)) result.push(segment);
    } else {
      return null;
    }
  }
  return result;
}

export function formatQuotaRuleSummary(
  quotaPeriod: string | undefined,
  quotaMaxRuns: number | null | undefined,
  resetTime = "00:00",
  weekStartDay = 1
): string {
  if (!quotaPeriod || quotaPeriod === "none" || !quotaMaxRuns) {
    return "不限周期次数";
  }
  if (quotaPeriod === "daily") {
    return `每日最多 ${quotaMaxRuns} 次（${resetTime || "00:00"} 重置）`;
  }
  if (quotaPeriod === "weekly") {
    const dayLabel = ISO_DAY_LABEL[weekStartDay] ?? "周一";
    return `每周最多 ${quotaMaxRuns} 次（${dayLabel} ${resetTime || "00:00"} 重置）`;
  }
  return "不限周期次数";
}

function formatRunIntervalShort(seconds: number): string {
  if (!Number.isFinite(seconds) || seconds <= 0) return "60 秒";
  if (seconds % 3600 === 0) return `${seconds / 3600} 小时`;
  if (seconds % 60 === 0) return `${seconds / 60} 分钟`;
  return `${seconds} 秒`;
}

export function formatPlaybookScheduleSummary(
  pb: Pick<
    Playbook,
    | "trigger_type"
    | "trigger_config"
    | "daily_window_start"
    | "daily_window_end"
    | "schedule_run_count"
    | "schedule_run_interval_seconds"
  >,
  appTimezone?: string | null
): string {
  if (pb.trigger_type === "manual") {
    return "仅手动执行";
  }
  const runCount = Number(pb.schedule_run_count ?? 1);
  const runInterval = Number(pb.schedule_run_interval_seconds ?? 60);
  const batchSuffix =
    Number.isFinite(runCount) && runCount > 1
      ? ` · 每次连跑 ${runCount} 轮（间隔 ${formatRunIntervalShort(runInterval)}）`
      : "";

  const cfg = safeParseConfig(pb.trigger_config);
  if (!cfg) {
    return `${pb.trigger_type}（自定义 JSON）${batchSuffix}`;
  }
  if (pb.trigger_type === "interval") {
    const secs = Number(cfg.seconds);
    if (!Number.isFinite(secs) || secs <= 0) return `固定间隔（待配置）${batchSuffix}`;
    if (secs % 3600 === 0) return `每 ${secs / 3600} 小时${batchSuffix}`;
    if (secs % 60 === 0) return `每 ${secs / 60} 分钟${batchSuffix}`;
    return `每 ${secs} 秒${batchSuffix}`;
  }
  if (pb.trigger_type === "cron") {
    const dow = parseDayOfWeekList(cfg.day_of_week);
    const hours = parseIntList(cfg.hour, 0, 23);
    const minute = parseSingleInt(cfg.minute ?? 0, 0, 59);
    const hasExtra = Object.keys(cfg).some(
      (k) => !ALLOWED_VISUAL_CRON_KEYS.has(k) && cfg[k] !== undefined && cfg[k] !== null && cfg[k] !== ""
    );
    if (!hasExtra && dow !== null && hours !== null && minute !== null) {
      const mStr = String(minute).padStart(2, "0");
      const timeDesc =
        hours.length <= 3
          ? hours.map((h) => `${String(h).padStart(2, "0")}:${mStr}`).join(" / ")
          : `${hours.length} 个时段（:${mStr}）`;
      if (dow.length === 0 || dow.length === 7) {
        return `每天 ${timeDesc}${batchSuffix}`;
      }
      if (
        dow.length === 5 &&
        ["mon", "tue", "wed", "thu", "fri"].every((d) => dow.includes(d))
      ) {
        return `工作日 ${timeDesc}${batchSuffix}`;
      }
      if (dow.length === 2 && dow.includes("sat") && dow.includes("sun")) {
        return `周末 ${timeDesc}${batchSuffix}`;
      }
      const dowLabels = dow.map((k) => WEEKDAY_LABEL_BY_KEY[k] ?? k).join("、");
      return `每${dowLabels} ${timeDesc}${batchSuffix}`;
    }
    return `定时 Cron（${JSON.stringify(cfg)}）${batchSuffix}`;
  }
  if (pb.trigger_type === "date") {
    const runDate = typeof cfg.run_date === "string" ? cfg.run_date.trim() : "";
    if (!runDate) return `一次性定时（未设时间）${batchSuffix}`;
    const formatted = formatIsoInTimeZone(runDate, appTimezone, "YYYY-MM-DD HH:mm");
    return formatted !== "-"
      ? `一次性 ${formatted}${batchSuffix}`
      : `一次性 ${runDate}${batchSuffix}`;
  }
  return `${pb.trigger_type}${batchSuffix}`;
}

interface PlaybookScheduleEditorProps {
  value: ScheduleQuotaValue;
  onChange: (next: ScheduleQuotaValue) => void;
  appTimezone?: string | null;
}

export function PlaybookScheduleEditor({
  value,
  onChange,
  appTimezone,
}: PlaybookScheduleEditorProps) {
  const tzDisplay = appTimezone || "Asia/Shanghai";
  const [runIntervalUnit, setRunIntervalUnit] = useState<"seconds" | "minutes">("seconds");

  const parsedCfg = useMemo(() => safeParseConfig(value.trigger_config), [value.trigger_config]);
  const scheduleRunCount = value.schedule_run_count ?? 1;
  const scheduleRunIntervalSeconds = value.schedule_run_interval_seconds ?? 60;
  const scheduleContinueOnError = Boolean(value.schedule_continue_on_error);
  const effectiveRunIntervalUnit: "seconds" | "minutes" =
    runIntervalUnit === "minutes" && scheduleRunIntervalSeconds % 60 === 0
      ? "minutes"
      : "seconds";
  const displayedRunInterval =
    effectiveRunIntervalUnit === "minutes"
      ? Math.max(1, Math.round(scheduleRunIntervalSeconds / 60))
      : scheduleRunIntervalSeconds;

  // 间隔解析
  const intervalParsed = useMemo(() => {
    const secs = Number(parsedCfg?.seconds);
    if (!Number.isFinite(secs) || secs <= 0) {
      return { amount: 2, unit: "hours" as "seconds" | "minutes" | "hours" };
    }
    if (secs % 3600 === 0) {
      return { amount: secs / 3600, unit: "hours" as const };
    }
    if (secs % 60 === 0) {
      return { amount: secs / 60, unit: "minutes" as const };
    }
    return { amount: secs, unit: "seconds" as const };
  }, [parsedCfg]);

  // Cron 可视化解析
  const cronParsed = useMemo(() => {
    if (value.trigger_type !== "cron") {
      return {
        isComplex: false,
        cycleMode: "daily" as "daily" | "weekly",
        days: ["mon", "tue", "wed", "thu", "fri"] as string[],
        hours: [20],
        minute: 0,
      };
    }
    if (!parsedCfg) {
      return {
        isComplex: true,
        cycleMode: "daily" as const,
        days: [] as string[],
        hours: [20],
        minute: 0,
      };
    }
    const hasExtra = Object.keys(parsedCfg).some(
      (k) =>
        !ALLOWED_VISUAL_CRON_KEYS.has(k) &&
        parsedCfg[k] !== undefined &&
        parsedCfg[k] !== null &&
        parsedCfg[k] !== ""
    );
    const days = parseDayOfWeekList(parsedCfg.day_of_week);
    const hours = parseIntList(parsedCfg.hour, 0, 23);
    const minute = parseSingleInt(parsedCfg.minute ?? 0, 0, 59);
    if (hasExtra || days === null || hours === null || minute === null) {
      return {
        isComplex: true,
        cycleMode: "daily" as const,
        days: [] as string[],
        hours: [20],
        minute: 0,
      };
    }
    return {
      isComplex: false,
      cycleMode: days.length > 0 && days.length < 7 ? ("weekly" as const) : ("daily" as const),
      days: days.length > 0 ? days : ["mon", "tue", "wed", "thu", "fri"],
      hours,
      minute,
    };
  }, [value.trigger_type, parsedCfg]);

  const update = (patch: Partial<ScheduleQuotaValue>) => {
    onChange({ ...value, ...patch });
  };

  const applyInterval = (amount: number, unit: "seconds" | "minutes" | "hours") => {
    const safeAmount = Math.max(1, Math.round(amount || 1));
    const mult = unit === "hours" ? 3600 : unit === "minutes" ? 60 : 1;
    update({
      trigger_type: "interval",
      trigger_config: JSON.stringify({ seconds: safeAmount * mult }),
    });
  };

  const applyCron = (next: {
    cycleMode: "daily" | "weekly";
    days: string[];
    hours: number[];
    minute: number;
  }) => {
    const sortedHours = Array.from(new Set(next.hours)).sort((a, b) => a - b);
    const safeHours = sortedHours.length > 0 ? sortedHours : [9];
    const cfg: Record<string, unknown> = {
      hour: safeHours.length === 1 ? safeHours[0] : safeHours.join(","),
      minute: Math.max(0, Math.min(59, next.minute)),
    };
    if (next.cycleMode === "weekly" && next.days.length > 0 && next.days.length < 7) {
      cfg.day_of_week = next.days.join(",");
    }
    update({
      trigger_type: "cron",
      trigger_config: JSON.stringify(cfg),
    });
  };

  const handleTriggerTypeChange = (nextType: ScheduleQuotaValue["trigger_type"]) => {
    if (nextType === value.trigger_type) return;
    if (nextType === "manual") {
      update({ trigger_type: "manual", trigger_config: "{}" });
    } else if (nextType === "interval") {
      update({ trigger_type: "interval", trigger_config: JSON.stringify({ seconds: 7200 }) });
    } else if (nextType === "cron") {
      update({
        trigger_type: "cron",
        trigger_config: JSON.stringify({ hour: 20, minute: 0 }),
      });
    } else {
      const defaultDate = nowPlusMinutesIsoInTimeZone(60, tzDisplay);
      update({
        trigger_type: "date",
        trigger_config: JSON.stringify({ run_date: defaultDate }),
      });
    }
  };

  const hasWindow = Boolean(value.daily_window_start || value.daily_window_end);
  const dateRunValue =
    value.trigger_type === "date" && typeof parsedCfg?.run_date === "string"
      ? parseIsoToWallDayjsInTimeZone(parsedCfg.run_date, tzDisplay)
      : null;

  const scheduleSummary = formatPlaybookScheduleSummary(value, tzDisplay);
  const quotaSummary = formatQuotaRuleSummary(
    value.quota_period,
    value.quota_max_runs,
    value.quota_reset_time,
    value.quota_week_start_day
  );

  return (
    <Space direction="vertical" size="middle" style={{ width: "100%" }}>
      {/* 快速预设条 */}
      <Card
        size="small"
        style={{ background: "#f8fafc", borderColor: "#e2e8f0" }}
        styles={{ body: { padding: "10px 14px" } }}
      >
        <Space wrap size={8} align="center">
          <Typography.Text type="secondary" style={{ fontSize: 12 }}>
            <ThunderboltOutlined style={{ marginRight: 4, color: "#2563eb" }} />
            常用调度预设：
          </Typography.Text>
          <Button
            size="small"
            onClick={() =>
              update({
                trigger_type: "manual",
                trigger_config: "{}",
                daily_window_start: null,
                daily_window_end: null,
              })
            }
          >
            仅手动执行
          </Button>
          <Button
            size="small"
            onClick={() =>
              update({
                trigger_type: "cron",
                trigger_config: JSON.stringify({ hour: 8, minute: 0 }),
                daily_window_start: "08:00",
                daily_window_end: "23:30",
                schedule_run_count: 6,
                schedule_run_interval_seconds: 60,
                schedule_continue_on_error: false,
                quota_period: "daily",
                quota_max_runs: 6,
                quota_reset_time: "00:00",
              })
            }
          >
            每天 08:00 · 连跑 6 轮 · 日限 6 次
          </Button>
          <Button
            size="small"
            onClick={() =>
              update({
                trigger_type: "interval",
                trigger_config: JSON.stringify({ seconds: 7200 }),
                daily_window_start: "08:00",
                daily_window_end: "23:30",
                schedule_run_count: 1,
                schedule_run_interval_seconds: 60,
                schedule_continue_on_error: false,
                quota_period: "daily",
                quota_max_runs: 6,
                quota_reset_time: "00:00",
              })
            }
          >
            每 2 小时 · 08:00~23:30 · 日限 6 次
          </Button>
          <Button
            size="small"
            onClick={() =>
              update({
                trigger_type: "cron",
                trigger_config: JSON.stringify({ hour: 9, minute: 0 }),
                daily_window_start: null,
                daily_window_end: null,
                schedule_run_count: 1,
                schedule_run_interval_seconds: 60,
                schedule_continue_on_error: false,
                quota_period: "daily",
                quota_max_runs: 1,
                quota_reset_time: "00:00",
              })
            }
          >
            每天 09:00 · 日限 1 次
          </Button>
          <Button
            size="small"
            onClick={() =>
              update({
                trigger_type: "cron",
                trigger_config: JSON.stringify({
                  day_of_week: "mon,tue,wed,thu,fri",
                  hour: 20,
                  minute: 0,
                }),
                daily_window_start: null,
                daily_window_end: null,
                schedule_run_count: 1,
                schedule_run_interval_seconds: 60,
                schedule_continue_on_error: false,
                quota_period: "weekly",
                quota_max_runs: 5,
                quota_reset_time: "00:00",
                quota_week_start_day: 1,
              })
            }
          >
            周一~五 20:00 · 周限 5 次
          </Button>
        </Space>
      </Card>

      {/* 1. 触发方式可视化配置 */}
      <Card
        size="small"
        title={
          <Space size={6}>
            <ClockCircleOutlined style={{ color: "#2563eb" }} />
            <span>定时触发方式</span>
          </Space>
        }
        extra={<Tag color="blue">系统时区：{tzDisplay}</Tag>}
      >
        <div style={{ marginBottom: 14 }}>
          <Segmented
            value={value.trigger_type}
            onChange={(val) =>
              handleTriggerTypeChange(val as ScheduleQuotaValue["trigger_type"])
            }
            options={[
              { label: "仅手动执行", value: "manual" },
              { label: "固定间隔", value: "interval" },
              { label: "按日 / 按周定时", value: "cron" },
              { label: "一次性定时", value: "date" },
            ]}
          />
        </div>

        {value.trigger_type === "manual" && (
          <Typography.Text type="secondary" style={{ fontSize: 13 }}>
            当前剧本不会自动定时运行，仅在管理员手动点击「执行」时启动；下方周期次数配额仍可生效用于防超跑提醒。
          </Typography.Text>
        )}

        {value.trigger_type === "interval" && (
          <Space direction="vertical" size={10} style={{ width: "100%" }}>
            <Space wrap align="center">
              <span>每隔</span>
              <InputNumber
                min={1}
                max={86400}
                value={intervalParsed.amount}
                onChange={(v) => applyInterval(Number(v ?? 1), intervalParsed.unit)}
                style={{ width: 100 }}
              />
              <Select
                value={intervalParsed.unit}
                style={{ width: 96 }}
                onChange={(u: "seconds" | "minutes" | "hours") =>
                  applyInterval(intervalParsed.amount, u)
                }
                options={[
                  { label: "小时", value: "hours" },
                  { label: "分钟", value: "minutes" },
                  { label: "秒", value: "seconds" },
                ]}
              />
              <span>触发一次</span>
              <Divider type="vertical" />
              <Space size={6} wrap>
                <Button size="small" onClick={() => applyInterval(30, "minutes")}>
                  30分钟
                </Button>
                <Button size="small" onClick={() => applyInterval(1, "hours")}>
                  1小时
                </Button>
                <Button size="small" onClick={() => applyInterval(2, "hours")}>
                  2小时
                </Button>
                <Button size="small" onClick={() => applyInterval(4, "hours")}>
                  4小时
                </Button>
              </Space>
            </Space>
          </Space>
        )}

        {value.trigger_type === "cron" &&
          (cronParsed.isComplex ? (
            <Alert
              type="warning"
              showIcon
              message="检测到高级 Cron 表达式，已保留原始 JSON 配置"
              description="当前规则包含高级 Cron 语法，可在下方「高级 JSON 配置」中直接修改，或点击上方常用预设重新生成可视化规则。"
            />
          ) : (
            <Space direction="vertical" size={12} style={{ width: "100%" }}>
              <Space wrap align="center">
                <span style={{ color: "#475569" }}>重复周期：</span>
                <Segmented
                  size="small"
                  value={cronParsed.cycleMode}
                  onChange={(m) =>
                    applyCron({
                      ...cronParsed,
                      cycleMode: m as "daily" | "weekly",
                      days:
                        m === "weekly" && cronParsed.days.length === 0
                          ? ["mon", "tue", "wed", "thu", "fri"]
                          : cronParsed.days,
                    })
                  }
                  options={[
                    { label: "每天", value: "daily" },
                    { label: "按星期指定", value: "weekly" },
                  ]}
                />
              </Space>

              {cronParsed.cycleMode === "weekly" && (
                <div>
                  <div style={{ marginBottom: 6, color: "#475569", fontSize: 13 }}>
                    执行星期（可多选）：
                  </div>
                  <Checkbox.Group
                    value={cronParsed.days}
                    options={WEEKDAY_OPTIONS.map((w) => ({
                      label: w.label,
                      value: w.value,
                    }))}
                    onChange={(checked) =>
                      applyCron({
                        ...cronParsed,
                        cycleMode: "weekly",
                        days: checked as string[],
                      })
                    }
                  />
                </div>
              )}

              <Space wrap align="center">
                <span style={{ color: "#475569" }}>执行小时（支持多时段）：</span>
                <Select
                  mode="multiple"
                  style={{ minWidth: 260, maxWidth: 480 }}
                  value={cronParsed.hours}
                  options={HOUR_OPTIONS}
                  placeholder="选择触发小时"
                  onChange={(hrs: number[]) =>
                    applyCron({ ...cronParsed, hours: hrs })
                  }
                />
                <span style={{ color: "#475569" }}>分钟：</span>
                <Select
                  style={{ width: 96 }}
                  value={cronParsed.minute}
                  options={MINUTE_OPTIONS}
                  onChange={(min: number) => applyCron({ ...cronParsed, minute: min })}
                />
              </Space>
            </Space>
          ))}

        {value.trigger_type === "date" && (
          <Space direction="vertical" size={8} style={{ width: "100%" }}>
            <Space wrap align="center">
              <span style={{ color: "#475569" }}>执行时间（{tzDisplay}）：</span>
              <DatePicker
                showTime={{ format: "HH:mm" }}
                format="YYYY-MM-DD HH:mm"
                value={dateRunValue && dateRunValue.isValid() ? dateRunValue : null}
                placeholder="选择一次性执行时间"
                onChange={(dt) => {
                  update({
                    trigger_type: "date",
                    trigger_config: dt
                      ? JSON.stringify({
                          run_date: buildIsoInTimeZone(
                            {
                              year: dt.year(),
                              month: dt.month() + 1,
                              day: dt.date(),
                              hour: dt.hour(),
                              minute: dt.minute(),
                              second: 0,
                            },
                            tzDisplay
                          ),
                        })
                      : "{}",
                  });
                }}
              />
              <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                提交时将自动附带系统时区偏移；若时间早于当前时刻，重启时将自动跳过。
              </Typography.Text>
            </Space>
            {(!dateRunValue || !dateRunValue.isValid()) && (
              <Alert
                type="warning"
                showIcon
                message="请选择具体的一次性执行时间，未设置时间将无法保存"
              />
            )}
          </Space>
        )}

        {/* 每次定时触发循环执行次数 */}
        {value.trigger_type !== "manual" && (
          <>
            <Divider style={{ margin: "14px 0" }} />
            <Space direction="vertical" size={10} style={{ width: "100%" }}>
              <Space wrap align="center" size={10}>
                <span style={{ fontWeight: 500 }}>每次触发执行次数：</span>
                <InputNumber
                  min={1}
                  max={50}
                  precision={0}
                  value={scheduleRunCount}
                  onChange={(v) =>
                    update({
                      schedule_run_count:
                        v === null || v === undefined ? 1 : Number(v),
                    })
                  }
                  style={{ width: 112 }}
                  addonAfter="轮"
                />
                <Space size={6} wrap>
                  <Button
                    size="small"
                    type={scheduleRunCount === 1 ? "primary" : "default"}
                    ghost={scheduleRunCount === 1}
                    onClick={() => update({ schedule_run_count: 1 })}
                  >
                    1 次
                  </Button>
                  <Button
                    size="small"
                    type={scheduleRunCount === 3 ? "primary" : "default"}
                    ghost={scheduleRunCount === 3}
                    onClick={() => update({ schedule_run_count: 3 })}
                  >
                    3 次
                  </Button>
                  <Button
                    size="small"
                    type={scheduleRunCount === 6 ? "primary" : "default"}
                    ghost={scheduleRunCount === 6}
                    onClick={() => update({ schedule_run_count: 6 })}
                  >
                    6 次
                  </Button>
                </Space>
                <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                  默认 1 轮为普通单次触发；设 2~50 轮将在每次定时触发后自动连跑 N 轮
                </Typography.Text>
              </Space>

              {scheduleRunCount > 1 && (
                <>
                  <Space wrap align="center" size={10}>
                    <span style={{ color: "#475569" }}>轮间间隔：</span>
                    <InputNumber
                      min={effectiveRunIntervalUnit === "minutes" ? 1 : 5}
                      max={effectiveRunIntervalUnit === "minutes" ? 1440 : 86400}
                      precision={0}
                      value={displayedRunInterval}
                      onChange={(v) => {
                        const rawNum = Number(v ?? (effectiveRunIntervalUnit === "minutes" ? 1 : 5));
                        const nextSeconds =
                          effectiveRunIntervalUnit === "minutes"
                            ? Math.max(60, Math.min(86400, Math.round(rawNum) * 60))
                            : Math.max(5, Math.min(86400, Math.round(rawNum)));
                        update({ schedule_run_interval_seconds: nextSeconds });
                      }}
                      style={{ width: 120 }}
                    />
                    <Radio.Group
                      size="small"
                      value={effectiveRunIntervalUnit}
                      optionType="button"
                      onChange={(e) => {
                        const nextUnit = e.target.value as "seconds" | "minutes";
                        setRunIntervalUnit(nextUnit);
                        if (nextUnit === "minutes") {
                          const mins = Math.max(
                            1,
                            Math.min(1440, Math.round(scheduleRunIntervalSeconds / 60))
                          );
                          update({ schedule_run_interval_seconds: mins * 60 });
                        }
                      }}
                      options={[
                        { label: "秒", value: "seconds" },
                        { label: "分钟", value: "minutes" },
                      ]}
                    />
                    <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                      支持 5 秒 ~ 24 小时；轮间自动释放账号锁，每轮启动前重核周期配额、活跃时间窗与剧本启用状态
                    </Typography.Text>
                  </Space>

                  <Space align="center" size={8} wrap>
                    <Switch
                      size="small"
                      checked={scheduleContinueOnError}
                      onChange={(checked) =>
                        update({ schedule_continue_on_error: checked })
                      }
                    />
                    <span style={{ fontSize: 13 }}>
                      单轮普通失败后继续下一轮
                    </span>
                    <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                      （默认关闭；遇反挂机、Bot 次数已满、超出活跃时间窗、剧本停用或系统维护排空一律无条件硬停）
                    </Typography.Text>
                  </Space>

                  {value.quota_period !== "none" &&
                    value.quota_max_runs != null &&
                    scheduleRunCount > value.quota_max_runs && (
                      <Alert
                        type="warning"
                        showIcon
                        message={`每次定时连跑 ${scheduleRunCount} 轮大于周期配额上限（${value.quota_max_runs} 次）`}
                        description="定时循环每轮启动前都会严格核对周期配额（禁止跳过），达到周期上限后将自动停止后续轮次。"
                      />
                    )}

                  {value.trigger_type === "interval" &&
                    typeof parsedCfg?.seconds === "number" &&
                    parsedCfg.seconds > 0 &&
                    parsedCfg.seconds < (scheduleRunCount - 1) * scheduleRunIntervalSeconds && (
                      <Alert
                        type="warning"
                        showIcon
                        message={`单批轮间总等待时长（${formatRunIntervalShort(
                          (scheduleRunCount - 1) * scheduleRunIntervalSeconds
                        )}）已超过固定触发间隔（${formatRunIntervalShort(parsedCfg.seconds)}）`}
                        description="定时批次运行期间到达的下一次定时触发将被防重入机制自动跳过（skipped_running），建议调大触发间隔或缩短轮间间隔。"
                      />
                    )}
                </>
              )}
            </Space>
          </>
        )}

        {/* 每日活跃窗口 */}
        {value.trigger_type !== "manual" && (
          <>
            <Divider style={{ margin: "14px 0" }} />
            <Space wrap align="center" size={12}>
              <Switch
                checked={hasWindow}
                onChange={(checked) => {
                  if (checked) {
                    update({
                      daily_window_start: value.daily_window_start || "08:00",
                      daily_window_end: value.daily_window_end || "23:30",
                    });
                  } else {
                    update({ daily_window_start: null, daily_window_end: null });
                  }
                }}
              />
              <span style={{ fontWeight: 500 }}>限制每日活跃时间窗</span>
              {hasWindow && (
                <>
                  <TimePicker
                    format="HH:mm"
                    needConfirm={false}
                    allowClear={false}
                    value={
                      value.daily_window_start
                        ? dayjs(value.daily_window_start, "HH:mm")
                        : dayjs("08:00", "HH:mm")
                    }
                    onChange={(t) =>
                      update({ daily_window_start: t ? t.format("HH:mm") : "08:00" })
                    }
                  />
                  <span>至</span>
                  <TimePicker
                    format="HH:mm"
                    needConfirm={false}
                    allowClear={false}
                    value={
                      value.daily_window_end
                        ? dayjs(value.daily_window_end, "HH:mm")
                        : dayjs("23:30", "HH:mm")
                    }
                    onChange={(t) =>
                      update({ daily_window_end: t ? t.format("HH:mm") : "23:30" })
                    }
                  />
                  <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                    窗口外的定时触发将自动跳过并顺延至下一个有效时段
                  </Typography.Text>
                </>
              )}
            </Space>
          </>
        )}
      </Card>

      {/* 2. 周期执行次数配额 */}
      <Card
        size="small"
        title={
          <Space size={6}>
            <CalendarOutlined style={{ color: "#2563eb" }} />
            <span>周期执行次数配额（防超跑）</span>
          </Space>
        }
      >
        <Space direction="vertical" size={12} style={{ width: "100%" }}>
          <Segmented
            value={value.quota_period}
            onChange={(nextPeriod) => {
              const period = nextPeriod as ScheduleQuotaValue["quota_period"];
              update({
                quota_period: period,
                quota_max_runs:
                  period === "none"
                    ? null
                    : value.quota_max_runs || (period === "daily" ? 6 : 5),
                quota_reset_time: value.quota_reset_time || "00:00",
                quota_week_start_day: value.quota_week_start_day || 1,
              });
            }}
            options={[
              { label: "不限次数", value: "none" },
              { label: "按日限制", value: "daily" },
              { label: "按周限制", value: "weekly" },
            ]}
          />

          {value.quota_period !== "none" && (
            <>
              <Space wrap size={16} align="center">
                <Space size={6}>
                  <span>{value.quota_period === "daily" ? "每日" : "每周"}最多执行</span>
                  <InputNumber
                    min={1}
                    max={10000}
                    precision={0}
                    value={value.quota_max_runs ?? 1}
                    onChange={(v) => update({ quota_max_runs: v ? Number(v) : 1 })}
                    style={{ width: 96 }}
                  />
                  <span>次</span>
                </Space>

                {value.quota_period === "weekly" && (
                  <Space size={6}>
                    <span>周起始日：</span>
                    <Select
                      style={{ width: 96 }}
                      value={value.quota_week_start_day || 1}
                      onChange={(day: number) => update({ quota_week_start_day: day })}
                      options={WEEKDAY_OPTIONS.map((w) => ({
                        label: w.label,
                        value: w.iso,
                      }))}
                    />
                  </Space>
                )}

                <Space size={6}>
                  <span>重置时刻：</span>
                  <TimePicker
                    format="HH:mm"
                    needConfirm={false}
                    allowClear={false}
                    value={dayjs(value.quota_reset_time || "00:00", "HH:mm")}
                    onChange={(t) =>
                      update({ quota_reset_time: t ? t.format("HH:mm") : "00:00" })
                    }
                  />
                  <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                    ({tzDisplay})
                  </Typography.Text>
                </Space>
              </Space>

              <Alert
                type="info"
                showIcon
                message="配额计次说明：仅统计已完成与正在执行的轮次；执行失败、手动中止或触发安全暂停不扣次数，系统会自动释放名额供下次补跑。定时满额将自动跳过，手动执行支持确认后强制执行。"
              />
            </>
          )}
        </Space>
      </Card>

      {/* 3. 即时规则预览 */}
      <Card
        size="small"
        style={{ background: "#eff6ff", borderColor: "#bfdbfe" }}
        styles={{ body: { padding: "10px 14px" } }}
      >
        <Space direction="vertical" size={4}>
          <Typography.Text strong style={{ color: "#1e40af", fontSize: 13 }}>
            当前调度与配额预览
          </Typography.Text>
          <Space wrap size={8}>
            <Tag color="blue">{scheduleSummary}</Tag>
            {value.trigger_type !== "manual" && scheduleRunCount > 1 && (
              <Tag color="geekblue">
                {scheduleContinueOnError ? "普通失败继续下一轮" : "单轮失败即停"}
              </Tag>
            )}
            {hasWindow && value.trigger_type !== "manual" && (
              <Tag color="cyan">
                活跃窗口 {value.daily_window_start} ~ {value.daily_window_end}
              </Tag>
            )}
            <Tag color={value.quota_period === "none" ? "default" : "purple"}>
              {quotaSummary}
            </Tag>
          </Space>
        </Space>
      </Card>

      {/* 4. 折叠式高级 JSON 兜底 */}
      <Collapse
        size="small"
        defaultActiveKey={cronParsed.isComplex ? ["advanced-json"] : []}
        items={[
          {
            key: "advanced-json",
            label: "高级触发器配置 JSON（直接编辑或核对底层参数）",
            children: (
              <Space direction="vertical" size={6} style={{ width: "100%" }}>
                <Input.TextArea
                  rows={3}
                  value={value.trigger_config}
                  onChange={(e) => update({ trigger_config: e.target.value })}
                  style={{ fontFamily: "monospace", fontSize: 12 }}
                  placeholder='{} 或 {"seconds": 7200} 或 {"day_of_week": "mon-fri", "hour": 20, "minute": 0}'
                />
                <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                  高级参数说明：固定间隔使用 seconds，定时规则使用 day_of_week / hour / minute，一次性定时使用 run_date。
                </Typography.Text>
              </Space>
            ),
          },
        ]}
      />
    </Space>
  );
}
