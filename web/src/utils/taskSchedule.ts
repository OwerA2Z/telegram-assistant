import dayjs from "dayjs";

export const MIN_INTERVAL_SECONDS = 1;
export const MAX_INTERVAL_HOURS = 720;
export const MAX_INTERVAL_SECONDS = 86400 * 30; // 2592000 秒（30 天 / 720 小时）
export const DEFAULT_INTERVAL_SECONDS = 3600;

export type IntervalInputValue = number | string | null | undefined;

export interface IntervalParts {
  hours: number;
  minutes: number;
  seconds: number;
}

export interface IntervalPreset {
  label: string;
  seconds: number;
}

export interface IntervalValidationResult {
  valid: boolean;
  totalSeconds?: number;
  error?: string;
}

export const INTERVAL_PRESETS: readonly IntervalPreset[] = [
  { label: "15 分钟", seconds: 15 * 60 },
  { label: "30 分钟", seconds: 30 * 60 },
  { label: "1 小时", seconds: 60 * 60 },
  { label: "2 小时", seconds: 2 * 60 * 60 },
  { label: "6 小时", seconds: 6 * 60 * 60 },
  { label: "24 小时", seconds: 24 * 60 * 60 },
] as const;

const NUMERIC_TEXT_PATTERN = /^[+-]?(\d+(\.\d+)?|\.\d+)$/;

/**
 * 安全解析 trigger_config JSON 为普通对象（绝不对 "null" / 数组 / 原始值 / 损坏 JSON 抛错）。
 */
export function parseTaskTriggerObject(rawConfig?: string | null): Record<string, unknown> {
  if (typeof rawConfig !== "string") {
    return {};
  }
  const trimmed = rawConfig.trim();
  if (!trimmed) {
    return {};
  }
  try {
    const parsed: unknown = JSON.parse(trimmed);
    if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
      return {};
    }
    return parsed as Record<string, unknown>;
  } catch {
    return {};
  }
}

function parsePlainJsonObject(rawConfig?: string | null): Record<string, unknown> | null {
  if (typeof rawConfig !== "string") {
    return null;
  }
  const trimmed = rawConfig.trim();
  if (!trimmed) {
    return null;
  }
  try {
    const parsed: unknown = JSON.parse(trimmed);
    if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
      return null;
    }
    return parsed as Record<string, unknown>;
  } catch {
    return null;
  }
}

/**
 * 安全解析 interval 的 trigger_config JSON，兼容 seconds 与 hours/minutes/seconds 组合。
 * 遇到空串、损坏 JSON、JSON "null"、非有限数、负数或 <= 0 时返回 null（绝不抛异常、绝不产生 NaN）。
 */
export function parseIntervalSecondsFromConfig(rawConfig?: string | null): number | null {
  const obj = parsePlainJsonObject(rawConfig);
  if (!obj) {
    return null;
  }

  const keys = ["hours", "minutes", "seconds"] as const;
  const hasAnyKey = keys.some((k) => k in obj && obj[k] !== undefined && obj[k] !== null);
  if (!hasAnyKey) {
    return null;
  }

  const multipliers: Record<(typeof keys)[number], number> = {
    hours: 3600,
    minutes: 60,
    seconds: 1,
  };

  let total = 0;
  for (const key of keys) {
    const val = obj[key];
    if (val === undefined || val === null) {
      continue;
    }
    if (typeof val !== "number" || !Number.isFinite(val) || val < 0) {
      return null;
    }
    total += val * multipliers[key];
  }

  if (!Number.isFinite(total) || total <= 0) {
    return null;
  }
  return total;
}

/**
 * 将正数总秒数无损拆解为 { hours, minutes, seconds }（CR-05：保留存量小数秒精度，不强制舍入）。
 * 非法/非有限值安全回退为默认 1 小时，永不返回 NaN。
 */
export function splitIntervalSeconds(totalSeconds: number): IntervalParts {
  if (typeof totalSeconds !== "number" || !Number.isFinite(totalSeconds) || totalSeconds <= 0) {
    return { hours: 1, minutes: 0, seconds: 0 };
  }
  const hours = Math.floor(totalSeconds / 3600);
  const remAfterHours = totalSeconds - hours * 3600;
  const minutes = Math.floor(remAfterHours / 60);
  const rawSeconds = remAfterHours - minutes * 60;
  const seconds = Number.isInteger(totalSeconds)
    ? Math.round(rawSeconds)
    : Number(rawSeconds.toFixed(6));
  return { hours, minutes, seconds };
}

/**
 * 判断表单当前输入值是否与初始拆解数值等价（用于存量小数秒未改周期判定）。
 */
export function isSameIntervalInput(current: IntervalInputValue, expected: number): boolean {
  if (typeof current === "number") {
    return Number.isFinite(current) && Math.abs(current - expected) < 1e-9;
  }
  if (typeof current === "string") {
    const trimmed = current.trim();
    if (!trimmed || !NUMERIC_TEXT_PATTERN.test(trimmed)) {
      return false;
    }
    const parsed = Number(trimmed);
    return Number.isFinite(parsed) && Math.abs(parsed - expected) < 1e-9;
  }
  return false;
}

/**
 * 校验三段时/分/秒输入（支持保留原始字符串输入，不做自动钳制/取整）并汇总为正整数总秒数（1 秒 ~ 30 天）。
 */
export function validateIntervalParts(
  hours?: IntervalInputValue,
  minutes?: IntervalInputValue,
  seconds?: IntervalInputValue
): IntervalValidationResult {
  const entries: Array<{ label: string; value: IntervalInputValue; max: number }> = [
    { label: "小时", value: hours, max: MAX_INTERVAL_HOURS },
    { label: "分钟", value: minutes, max: 59 },
    { label: "秒", value: seconds, max: 59 },
  ];

  const nums: number[] = [];
  for (const entry of entries) {
    const raw = entry.value;
    if (raw === undefined || raw === null || (typeof raw === "string" && raw.trim() === "")) {
      nums.push(0);
      continue;
    }

    let parsed: number;
    if (typeof raw === "string") {
      const trimmed = raw.trim();
      if (!NUMERIC_TEXT_PATTERN.test(trimmed)) {
        return { valid: false, error: `${entry.label}必须为有效数字` };
      }
      parsed = Number(trimmed);
      if (!Number.isFinite(parsed)) {
        return { valid: false, error: `${entry.label}必须为有效数字` };
      }
      if (parsed < 0 || trimmed.startsWith("-")) {
        return { valid: false, error: "时、分、秒不能为负数" };
      }
      if (trimmed.includes(".") || !Number.isInteger(parsed)) {
        return { valid: false, error: "时、分、秒必须为整数" };
      }
    } else if (typeof raw === "number") {
      if (!Number.isFinite(raw)) {
        return { valid: false, error: `${entry.label}必须为有效数字` };
      }
      if (raw < 0) {
        return { valid: false, error: "时、分、秒不能为负数" };
      }
      if (!Number.isInteger(raw)) {
        return { valid: false, error: "时、分、秒必须为整数" };
      }
      parsed = raw;
    } else {
      return { valid: false, error: `${entry.label}必须为有效数字` };
    }

    if (parsed > entry.max) {
      if (entry.label === "小时") {
        return {
          valid: false,
          error: `执行间隔不能超过 30 天（${MAX_INTERVAL_HOURS} 小时 / ${MAX_INTERVAL_SECONDS} 秒）`,
        };
      }
      return { valid: false, error: `${entry.label}需在 0 ~ ${entry.max} 之间` };
    }
    nums.push(parsed);
  }

  const totalSeconds = nums[0] * 3600 + nums[1] * 60 + nums[2];
  if (totalSeconds < MIN_INTERVAL_SECONDS) {
    return { valid: false, error: "请至少设置大于 0 秒的执行间隔" };
  }
  if (totalSeconds > MAX_INTERVAL_SECONDS) {
    return {
      valid: false,
      error: `执行间隔不能超过 30 天（${MAX_INTERVAL_HOURS} 小时 / ${MAX_INTERVAL_SECONDS} 秒）`,
    };
  }
  return { valid: true, totalSeconds };
}

/**
 * 将正数总秒数格式化为自然中文复合周期文案（保留小数秒精度）。
 * 例如：3600 -> "每 1 小时"、1800 -> "每 30 分钟"、5400 -> "每 1 小时 30 分"、
 * 45 -> "每 45 秒"、12.5 -> "每 12.5 秒"、3665 -> "每 1 小时 1 分 5 秒"、90 -> "每 1 分 30 秒"。
 */
export function formatIntervalSummary(totalSeconds: number): string {
  if (typeof totalSeconds !== "number" || !Number.isFinite(totalSeconds) || totalSeconds <= 0) {
    return "固定间隔（配置异常）";
  }
  const { hours, minutes, seconds } = splitIntervalSeconds(totalSeconds);
  if (hours > 0 && minutes === 0 && seconds === 0) {
    return `每 ${hours} 小时`;
  }
  if (hours === 0 && minutes > 0 && seconds === 0) {
    return `每 ${minutes} 分钟`;
  }
  if (hours === 0 && minutes === 0 && seconds > 0) {
    return `每 ${seconds} 秒`;
  }
  const segments: string[] = [];
  if (hours > 0) {
    segments.push(`${hours} 小时`);
  }
  if (minutes > 0) {
    segments.push(`${minutes} 分`);
  }
  if (seconds > 0) {
    segments.push(`${seconds} 秒`);
  }
  return `每 ${segments.join(" ")}`;
}

function parseSingleCronInt(raw: unknown, min: number, max: number): number | null {
  if (typeof raw === "number") {
    return Number.isInteger(raw) && raw >= min && raw <= max ? raw : null;
  }
  if (typeof raw === "string") {
    const trimmed = raw.trim();
    if (/^\d+$/.test(trimmed)) {
      const parsed = Number(trimmed);
      return parsed >= min && parsed <= max ? parsed : null;
    }
  }
  return null;
}

function isWildcardOrEmpty(raw: unknown): boolean {
  if (raw === undefined || raw === null) {
    return true;
  }
  if (typeof raw === "string") {
    const trimmed = raw.trim();
    return trimmed === "" || trimmed === "*";
  }
  return false;
}

function pad2(n: number): string {
  return String(n).padStart(2, "0");
}

function formatCronSummary(rawConfig?: string | null): string {
  const obj = parsePlainJsonObject(rawConfig);
  if (!obj || Object.keys(obj).length === 0) {
    return "定时规则（配置异常）";
  }

  const wildcardKeys = ["year", "month", "day", "day_of_week"] as const;
  const isDailySimple = wildcardKeys.every((k) => isWildcardOrEmpty(obj[k]));
  const hour = parseSingleCronInt(obj.hour, 0, 23);
  const minute = parseSingleCronInt(obj.minute, 0, 59);
  const hasSecond = obj.second !== undefined && obj.second !== null && String(obj.second).trim() !== "";
  const second = hasSecond ? parseSingleCronInt(obj.second, 0, 59) : 0;

  if (isDailySimple && hour !== null && minute !== null && second !== null) {
    if (hasSecond && second !== 0) {
      return `每天 ${pad2(hour)}:${pad2(minute)}:${pad2(second)}`;
    }
    return `每天 ${pad2(hour)}:${pad2(minute)}`;
  }

  const fieldLabels: Array<[string, string]> = [
    ["year", "年"],
    ["month", "月"],
    ["day", "日"],
    ["day_of_week", "周"],
    ["hour", "时"],
    ["minute", "分"],
    ["second", "秒"],
  ];
  const parts: string[] = [];
  for (const [key, label] of fieldLabels) {
    const val = obj[key];
    if (val === undefined || val === null) {
      continue;
    }
    const text = String(val).trim();
    if (!text || text === "*") {
      continue;
    }
    parts.push(`${label}=${text}`);
  }
  return parts.length > 0 ? `Cron(${parts.join(" ")})` : "定时规则（配置异常）";
}

function formatDateSummary(rawConfig?: string | null): string {
  const obj = parsePlainJsonObject(rawConfig);
  if (!obj || typeof obj.run_date !== "string" || !obj.run_date.trim()) {
    return "一次性（未设时间）";
  }
  const parsed = dayjs(obj.run_date);
  if (!parsed.isValid()) {
    return "一次性（未设时间）";
  }
  return `一次性 ${parsed.format("YYYY-MM-DD HH:mm")}`;
}

/**
 * 面向普通任务列表「执行周期 / 发送方式」列的全类型可读周期摘要。
 * 遇到异常、JSON "null" 或损坏 JSON 时降级返回可读提示，永不抛出异常。
 */
export function formatTaskScheduleSummary(record: {
  trigger_type: string;
  trigger_config?: string | null;
}): string {
  if (record.trigger_type === "interval") {
    const totalSeconds = parseIntervalSecondsFromConfig(record.trigger_config);
    return totalSeconds !== null ? formatIntervalSummary(totalSeconds) : "固定间隔（配置异常）";
  }
  if (record.trigger_type === "cron") {
    return formatCronSummary(record.trigger_config);
  }
  if (record.trigger_type === "date") {
    return formatDateSummary(record.trigger_config);
  }
  return record.trigger_type || "未知周期";
}
