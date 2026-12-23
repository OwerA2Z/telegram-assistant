import dayjs, { type Dayjs } from "dayjs";

export interface WallClockParts {
  year: number;
  month: number;
  day: number;
  hour: number;
  minute: number;
  second: number;
}

const HAS_EXPLICIT_TZ_RE = /(?:[zZ]|[+-]\d{2}:?\d{2})$/;
const NAIVE_ISO_RE = /^(\d{4})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2})(?::(\d{2}))?/;

function pad2(n: number): string {
  return String(Math.trunc(n)).padStart(2, "0");
}

function safeTimeZone(tz?: string | null): string {
  const candidate = (tz || "").trim();
  if (!candidate) return "Asia/Shanghai";
  try {
    new Intl.DateTimeFormat("en-US", { timeZone: candidate }).format(new Date());
    return candidate;
  } catch {
    return "Asia/Shanghai";
  }
}

export function getWallPartsInTimeZone(date: Date, timeZone?: string | null): WallClockParts {
  const tz = safeTimeZone(timeZone);
  const formatter = new Intl.DateTimeFormat("en-CA", {
    timeZone: tz,
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    hourCycle: "h23",
  });
  const parts = formatter.formatToParts(date);
  const map: Record<string, string> = {};
  for (const p of parts) {
    if (p.type !== "literal") map[p.type] = p.value;
  }
  const rawHour = Number(map.hour ?? 0);
  return {
    year: Number(map.year ?? date.getUTCFullYear()),
    month: Number(map.month ?? date.getUTCMonth() + 1),
    day: Number(map.day ?? date.getUTCDate()),
    hour: rawHour === 24 ? 0 : rawHour,
    minute: Number(map.minute ?? 0),
    second: Number(map.second ?? 0),
  };
}

export function getOffsetMinutesInTimeZone(date: Date, timeZone?: string | null): number {
  const wall = getWallPartsInTimeZone(date, timeZone);
  const asUtcMs = Date.UTC(
    wall.year,
    wall.month - 1,
    wall.day,
    wall.hour,
    wall.minute,
    wall.second
  );
  const actualSecMs = Math.floor(date.getTime() / 1000) * 1000;
  return Math.round((asUtcMs - actualSecMs) / 60000);
}

export function formatOffsetString(offsetMinutes: number): string {
  const sign = offsetMinutes >= 0 ? "+" : "-";
  const abs = Math.abs(offsetMinutes);
  const h = Math.floor(abs / 60);
  const m = abs % 60;
  return `${sign}${pad2(h)}:${pad2(m)}`;
}

/**
 * 将系统时区下的墙钟时间转换为带精确时区偏移的 ISO-8601 字符串（如 2026-12-23T20:00:00+08:00）。
 * 无论浏览器本地处于 UTC 还是任意时区，提交给后端的 run_date 语义都严格锚定系统时区。
 */
export function buildIsoInTimeZone(
  wall: Omit<WallClockParts, "second"> & { second?: number },
  timeZone?: string | null
): string {
  const tz = safeTimeZone(timeZone);
  const sec = wall.second ?? 0;
  const wallAsUtcMs = Date.UTC(
    wall.year,
    wall.month - 1,
    wall.day,
    wall.hour,
    wall.minute,
    sec
  );
  // 两轮定点迭代解析精确偏移（兼容 DST 切换边界）
  let offsetMin = getOffsetMinutesInTimeZone(new Date(wallAsUtcMs), tz);
  let instant = new Date(wallAsUtcMs - offsetMin * 60_000);
  offsetMin = getOffsetMinutesInTimeZone(instant, tz);
  const offsetStr = formatOffsetString(offsetMin);
  return `${wall.year}-${pad2(wall.month)}-${pad2(wall.day)}T${pad2(wall.hour)}:${pad2(
    wall.minute
  )}:${pad2(sec)}${offsetStr}`;
}

/**
 * 基于当前真实时刻 + addMinutes，在目标系统时区下生成带偏移的 ISO-8601 字符串。
 */
export function nowPlusMinutesIsoInTimeZone(
  addMinutes: number,
  timeZone?: string | null
): string {
  const tz = safeTimeZone(timeZone);
  const targetDate = new Date(Date.now() + addMinutes * 60_000);
  const wall = getWallPartsInTimeZone(targetDate, tz);
  return buildIsoInTimeZone(
    {
      year: wall.year,
      month: wall.month,
      day: wall.day,
      hour: wall.hour,
      minute: wall.minute,
      second: 0,
    },
    tz
  );
}

/**
 * 将 ISO 时间字符串还原为目标系统时区的墙钟 Dayjs（供 AntD DatePicker 显示与编辑）。
 * - 若带偏移/Z：先转真实瞬间再映射到目标系统时区墙钟；
 * - 若无偏移：后端按系统时区解释，直接保留墙钟字段。
 */
export function parseIsoToWallDayjsInTimeZone(
  iso: string | null | undefined,
  timeZone?: string | null
): Dayjs | null {
  if (!iso || typeof iso !== "string") return null;
  const text = iso.trim();
  if (!text) return null;

  if (HAS_EXPLICIT_TZ_RE.test(text)) {
    const parsed = new Date(text);
    if (Number.isNaN(parsed.getTime())) return null;
    const w = getWallPartsInTimeZone(parsed, timeZone);
    return dayjs(
      `${w.year}-${pad2(w.month)}-${pad2(w.day)} ${pad2(w.hour)}:${pad2(w.minute)}:${pad2(w.second)}`,
      "YYYY-MM-DD HH:mm:ss"
    );
  }

  const m = NAIVE_ISO_RE.exec(text);
  if (m) {
    return dayjs(
      `${m[1]}-${m[2]}-${m[3]} ${m[4]}:${m[5]}:${m[6] ?? "00"}`,
      "YYYY-MM-DD HH:mm:ss"
    );
  }
  const fallback = dayjs(text);
  return fallback.isValid() ? fallback : null;
}

/**
 * 严格按指定系统时区格式化 ISO 时间字符串，绝不误用浏览器本地时区。
 */
export function formatIsoInTimeZone(
  iso: string | null | undefined,
  timeZone?: string | null,
  pattern: "YYYY-MM-DD HH:mm:ss" | "YYYY-MM-DD HH:mm" | "MM-DD HH:mm:ss" | "MM-DD HH:mm" = "MM-DD HH:mm"
): string {
  if (!iso || typeof iso !== "string") return "-";
  const text = iso.trim();
  if (!text) return "-";

  let w: WallClockParts | null = null;
  if (HAS_EXPLICIT_TZ_RE.test(text)) {
    const d = new Date(text);
    if (!Number.isNaN(d.getTime())) {
      w = getWallPartsInTimeZone(d, timeZone);
    }
  } else {
    const m = NAIVE_ISO_RE.exec(text);
    if (m) {
      w = {
        year: Number(m[1]),
        month: Number(m[2]),
        day: Number(m[3]),
        hour: Number(m[4]),
        minute: Number(m[5]),
        second: Number(m[6] ?? 0),
      };
    }
  }

  if (!w) {
    const d = dayjs(text);
    return d.isValid() ? d.format(pattern) : text;
  }

  switch (pattern) {
    case "YYYY-MM-DD HH:mm:ss":
      return `${w.year}-${pad2(w.month)}-${pad2(w.day)} ${pad2(w.hour)}:${pad2(w.minute)}:${pad2(w.second)}`;
    case "YYYY-MM-DD HH:mm":
      return `${w.year}-${pad2(w.month)}-${pad2(w.day)} ${pad2(w.hour)}:${pad2(w.minute)}`;
    case "MM-DD HH:mm:ss":
      return `${pad2(w.month)}-${pad2(w.day)} ${pad2(w.hour)}:${pad2(w.minute)}:${pad2(w.second)}`;
    case "MM-DD HH:mm":
    default:
      return `${pad2(w.month)}-${pad2(w.day)} ${pad2(w.hour)}:${pad2(w.minute)}`;
  }
}
