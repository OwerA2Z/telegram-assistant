import type { Account } from "../api/accounts";
import type { PlaybookOutputTemplateMount } from "../api/outputTemplates";
import type {
  Playbook,
  PlaybookRoleConfig,
  PlaybookStep,
} from "../api/playbooks";
import type { TaskSetSummary } from "../api/taskSets";
import type { ScheduleQuotaValue } from "../components/PlaybookScheduleEditor";

export type RoleRowForm = {
  role_name: string;
  mode: "by_tags" | "explicit" | "by_task_set";
  task_set_id?: number;
  account_ids?: number[];
  required_tags?: string[];
  exclude_tags?: string[];
  only_active?: boolean;
  only_idle?: boolean;
  limit?: number;
  selection_order?: "id_asc" | "id_desc" | "random";
  min_count: number;
};

export type PlaybookPresetId =
  | "single_sequence"
  | "team_dungeon"
  | "duo_coop"
  | "blank";

export interface PlaybookPreset {
  id: PlaybookPresetId;
  title: string;
  subtitle: string;
  badge: string;
  roles: RoleRowForm[];
  steps: PlaybookStep[];
  vars?: Record<string, unknown>;
}

export interface PlaybookDraft {
  code: string;
  codeManuallyEdited?: boolean;
  name: string;
  description: string;
  group_id?: number | null;
  group_name?: string | null;
  bot_identifier?: string | null;
  is_active: boolean;
  exclusive_lock: boolean;
  max_lock_ttl_seconds: number;
  cancel_queued_conflict_tasks: boolean;
  normalize_dot_prefix: boolean;
  human_verify_keywords: string[];
  vars: Record<string, unknown>;
  roles_list: RoleRowForm[];
  steps: PlaybookStep[];
  on_failure_steps: PlaybookStep[];
  scheduleQuota: ScheduleQuotaValue;
  output_template_mounts: PlaybookOutputTemplateMount[];
  presetId?: PlaybookPresetId;
  clonedFromName?: string;
  clonedFromCode?: string;
  requiresExpertMode?: boolean;
  expertLockReasons?: string[];
}

export interface RoleAccountEstimate {
  matchedCount: number;
  cappedCount: number;
  minCount: number;
  isTruncated: boolean;
  isInsufficient: boolean;
  inactiveCount: number;
  busyOrRiskCount: number;
  missingCount: number;
  modeNote: string;
  truncationNote?: string;
}

export interface DraftValidationIssue {
  step: 0 | 1 | 2;
  tabKey: "basic" | "roles" | "steps" | "schedule" | "cleanup";
  field: string;
  message: string;
  roleIndex?: number;
  stepIndex?: number;
}

export interface AccountTagOption {
  value: string;
  label: string;
  count: number;
}

export const DEFAULT_HUMAN_VERIFY_KEYWORDS = ["自证", "验证码", "举报机器人"];

export const DEFAULT_SCHEDULE_QUOTA_DRAFT: ScheduleQuotaValue = {
  trigger_type: "manual",
  trigger_config: "{}",
  daily_window_start: null,
  daily_window_end: null,
  schedule_run_count: 1,
  schedule_run_interval_seconds: 60,
  schedule_continue_on_error: false,
  quota_period: "none",
  quota_max_runs: null,
  quota_reset_time: "00:00",
  quota_week_start_day: 1,
};

const KNOWN_STEP_KEYS = new Set([
  "id",
  "type",
  "when",
  "on_error",
  "target_role",
  "target_roles",
  "target_scope",
  "target_group",
  "execution_mode",
  "pre_send_command",
  "pre_send_delay_seconds",
  "command",
  "delay_between_members",
  "wait_reply",
  "min_success",
  "require_all_targets",
  "save_success_accounts_to",
  "append_success_accounts_to",
  "start_window_name",
  "start_window_seconds",
  "start_window_when",
  "deadline_window",
  "batch_timeout_seconds",
  "on_deadline_exceeded",
  "mode",
  "duration_seconds",
  "observer_role",
  "poll_interval_seconds",
  "keywords",
  "cursor_mode",
  "ignore_replies_to_others",
  "ownership_match",
  "early_exit_require_ownership",
  "match_contains",
  "extract_vars",
  "required_vars",
  "failure_keywords",
  "early_exit_keywords",
  "early_exit_exclude_keywords",
  "early_exit_var",
  "on_timeout",
  "source_var",
  "target_var",
  "rules",
  "default_value",
  "on_unmatched",
  "target_extract_regex",
  "expected_targets_min",
  "account_attr_key",
  "allow_multi_attr",
  "unconfigured_policy",
  "counter_map",
  "overflow_policy",
  "output_var",
  "extract_regex",
  "match_mode",
  "output_group",
  "min_matched",
  "max_matched",
  "fallback_policy",
  "slots",
  "entities",
  "query_entity",
  "constraint_rules",
  "tie_breaker",
  "on_unsatisfiable",
  "entity_costs",
  "exclude_slots_var",
  "max_iterations",
  "iterations_var",
  "index_var",
  "start_index",
  "reset_vars",
  "reset_windows",
  "break_when",
  "steps",
]);

const KNOWN_WAIT_REPLY_KEYS = new Set([
  "timeout_seconds",
  "poll_interval_seconds",
  "extract_vars",
  "required_vars",
  "success_keywords",
  "failure_keywords",
  "human_verify_keywords",
  "match_contains",
  "reply_match_mode",
  "ownership_match",
  "allow_broadcast_keywords",
  "keep_reply_for_wait",
  "retry_keywords",
  "retry_delay_regex",
  "retry_delay_unit",
  "retry_delay_buffer_seconds",
  "retry_default_delay_seconds",
  "retry_max_delay_seconds",
  "max_retry_attempts",
  "quota_exhausted_keywords",
  "quota_exhausted_regex",
  "quota_exhausted_scope",
]);

function checkConditionLossless(
  cond: unknown,
  depth = 0
): { ok: boolean; reason?: string } {
  if (cond === null || cond === undefined) return { ok: true };
  if (typeof cond !== "object" || Array.isArray(cond)) {
    return { ok: false, reason: "条件必须为对象" };
  }
  if (depth > 2) {
    return { ok: false, reason: "条件嵌套深度超过 2 层，需在高级 JSON 模式编辑" };
  }
  const obj = cond as Record<string, unknown>;
  for (const k of Object.keys(obj)) {
    if (!["var", "op", "value", "all", "any"].includes(k)) {
      return { ok: false, reason: `条件包含未知字段 '${k}'` };
    }
  }
  if (Array.isArray(obj.all)) {
    for (const sub of obj.all) {
      const r = checkConditionLossless(sub, depth + 1);
      if (!r.ok) return r;
    }
  }
  if (Array.isArray(obj.any)) {
    for (const sub of obj.any) {
      const r = checkConditionLossless(sub, depth + 1);
      if (!r.ok) return r;
    }
  }
  return { ok: true };
}

export function checkStepsLossless(
  steps: unknown,
  depth = 0
): { ok: boolean; reason?: string } {
  if (!Array.isArray(steps)) {
    return { ok: false, reason: "步骤配置必须为 JSON 数组" };
  }
  if (depth > 3) {
    return { ok: false, reason: "步骤循环嵌套深度超过 3 层，已锁定高级 JSON 模式" };
  }
  for (const raw of steps) {
    if (!raw || typeof raw !== "object" || Array.isArray(raw)) {
      return { ok: false, reason: "存在非对象类型的步骤项" };
    }
    const step = raw as Record<string, unknown>;
    const sid = String(step.id ?? "unknown");
    const stype = String(step.type ?? "");
    if (stype === "assign_targets") {
      return {
        ok: false,
        reason: `步骤 '${sid}' 为动态分兵步骤 (assign_targets)，已锁定高级 JSON 模式以防字段丢失`,
      };
    }
    if (stype === "bind_group") {
      return {
        ok: false,
        reason: `步骤 '${sid}' 为动态路由步骤 (bind_group)，已锁定高级 JSON 模式以防字段丢失`,
      };
    }
    if (stype === "solve_permutation") {
      return {
        ok: false,
        reason: `步骤 '${sid}' 为排列推理步骤 (solve_permutation)，已锁定高级 JSON 模式以防字段丢失`,
      };
    }
    if (!["send_command", "wait", "map_var", "loop"].includes(stype)) {
      return {
        ok: false,
        reason: `步骤 '${sid}' 包含未支持的步骤类型 '${stype}'`,
      };
    }
    for (const k of Object.keys(step)) {
      if (!KNOWN_STEP_KEYS.has(k)) {
        return {
          ok: false,
          reason: `步骤 '${sid}' 包含高级扩展字段 '${k}'，已锁定高级 JSON 模式防覆写`,
        };
      }
    }
    if (
      step.wait_reply &&
      typeof step.wait_reply === "object" &&
      !Array.isArray(step.wait_reply)
    ) {
      for (const wk of Object.keys(step.wait_reply as Record<string, unknown>)) {
        if (!KNOWN_WAIT_REPLY_KEYS.has(wk)) {
          return {
            ok: false,
            reason: `步骤 '${sid}' wait_reply 包含高级扩展字段 '${wk}'`,
          };
        }
      }
    }
    for (const cf of ["when", "start_window_when", "break_when"] as const) {
      const cr = checkConditionLossless(step[cf], 0);
      if (!cr.ok) return { ok: false, reason: `步骤 '${sid}' ${cf}: ${cr.reason}` };
    }
    if (stype === "loop") {
      const lr = checkStepsLossless(step.steps ?? [], depth + 1);
      if (!lr.ok) return lr;
    }
  }
  return { ok: true };
}

export function canVarsBeRows(vars: Record<string, unknown>): boolean {
  return Object.values(vars).every(
    (v) =>
      v === null ||
      typeof v === "string" ||
      (typeof v === "number" && Number.isFinite(v)) ||
      typeof v === "boolean"
  );
}

export const PLAYBOOK_PRESETS: PlaybookPreset[] = [
  {
    id: "single_sequence",
    title: "单人顺序指令",
    subtitle: "单个账号依次发送多条日常命令，适合签到、领奖或连续操作。",
    badge: "最常用",
    roles: [
      {
        role_name: "actor",
        mode: "by_tags",
        required_tags: [],
        exclude_tags: [],
        only_active: true,
        only_idle: true,
        limit: 1,
        min_count: 1,
      },
    ],
    steps: [
      {
        id: "step_1",
        type: "send_command",
        target_role: "actor",
        execution_mode: "single",
        command: "",
        on_error: "abort",
      },
      {
        id: "step_2",
        type: "send_command",
        target_role: "actor",
        execution_mode: "single",
        command: "",
        on_error: "abort",
      },
    ],
  },
  {
    id: "team_dungeon",
    title: "队长开房 + 队员加入",
    subtitle: "队长开房提取房间号，队员依次加入后进入并等待结算公告。",
    badge: "多人组队",
    roles: [
      {
        role_name: "leader",
        mode: "by_tags",
        required_tags: [],
        exclude_tags: [],
        only_active: true,
        only_idle: true,
        limit: 1,
        min_count: 1,
      },
      {
        role_name: "members",
        mode: "by_tags",
        required_tags: [],
        exclude_tags: [],
        only_active: true,
        only_idle: true,
        limit: 4,
        min_count: 1,
      },
    ],
    steps: [
      {
        id: "open_room",
        type: "send_command",
        target_role: "leader",
        execution_mode: "single",
        command: "",
        wait_reply: {
          timeout_seconds: 20,
          poll_interval_seconds: 1,
          extract_vars: {
            room_id: "(?:房间[号ID]*|编号)[：:\\s#]*([A-Za-z0-9_-]+)",
          },
          required_vars: ["room_id"],
          success_keywords: [],
          failure_keywords: [],
        },
        on_error: "abort",
      },
      {
        id: "members_join",
        type: "send_command",
        target_role: "members",
        execution_mode: "sequential",
        command: "加入 {{ctx.room_id}}",
        delay_between_members: [0.5, 1.2],
        on_error: "abort",
      },
      {
        id: "leader_enter",
        type: "send_command",
        target_role: "leader",
        execution_mode: "single",
        command: "",
        on_error: "abort",
      },
      {
        id: "wait_settle",
        type: "wait",
        mode: "bot_keyword_or_timeout",
        observer_role: "leader",
        duration_seconds: 120,
        poll_interval_seconds: 5,
        cursor_mode: "continue",
        ignore_replies_to_others: true,
        keywords: [],
        on_timeout: "continue",
        on_error: "abort",
      },
    ],
  },
  {
    id: "duo_coop",
    title: "双人协同",
    subtitle: "发起方先发指令并等待回执，配合方再接续执行对应指令。",
    badge: "双号配合",
    roles: [
      {
        role_name: "initiator",
        mode: "by_tags",
        required_tags: [],
        exclude_tags: [],
        only_active: true,
        only_idle: true,
        limit: 1,
        min_count: 1,
      },
      {
        role_name: "partner",
        mode: "by_tags",
        required_tags: [],
        exclude_tags: [],
        only_active: true,
        only_idle: true,
        limit: 1,
        min_count: 1,
      },
    ],
    steps: [
      {
        id: "step_1",
        type: "send_command",
        target_role: "initiator",
        execution_mode: "single",
        command: "",
        wait_reply: {
          timeout_seconds: 15,
          poll_interval_seconds: 1,
          extract_vars: {},
          required_vars: [],
          success_keywords: [],
          failure_keywords: [],
        },
        on_error: "abort",
      },
      {
        id: "step_2",
        type: "send_command",
        target_role: "partner",
        execution_mode: "single",
        command: "",
        on_error: "abort",
      },
    ],
  },
  {
    id: "blank",
    title: "空白自定义",
    subtitle: "从 1 个空白角色和 1 条发送指令起步，按需自由扩展。",
    badge: "自由编排",
    roles: [
      {
        role_name: "leader",
        mode: "by_tags",
        required_tags: [],
        exclude_tags: [],
        only_active: true,
        only_idle: true,
        limit: 1,
        min_count: 1,
      },
    ],
    steps: [
      {
        id: "step_1",
        type: "send_command",
        target_role: "leader",
        execution_mode: "single",
        command: "",
        on_error: "abort",
      },
    ],
  },
];

export function clonePresetContent(presetId: PlaybookPresetId): {
  roles: RoleRowForm[];
  steps: PlaybookStep[];
  vars: Record<string, unknown>;
} {
  const preset =
    PLAYBOOK_PRESETS.find((p) => p.id === presetId) ?? PLAYBOOK_PRESETS[0];
  return {
    roles: JSON.parse(JSON.stringify(preset.roles)) as RoleRowForm[],
    steps: JSON.parse(JSON.stringify(preset.steps)) as PlaybookStep[],
    vars: JSON.parse(JSON.stringify(preset.vars ?? {})) as Record<string, unknown>,
  };
}

function sanitizeCodeToken(raw: string): string {
  return raw
    .trim()
    .toLowerCase()
    .replace(/[^a-z0-9_-]+/g, "_")
    .replace(/_+/g, "_")
    .replace(/^[_-]+|[_-]+$/g, "");
}

function formatYyyymmdd(d: Date): string {
  const y = d.getFullYear();
  const m = String(d.getMonth() + 1).padStart(2, "0");
  const day = String(d.getDate()).padStart(2, "0");
  return `${y}${m}${day}`;
}

function makeShortRandom4(): string {
  const alphabet = "abcdefghijklmnopqrstuvwxyz0123456789";
  let out = "";
  for (let i = 0; i < 4; i++) {
    out += alphabet[Math.floor(Math.random() * alphabet.length)];
  }
  return out;
}

function fitCodeWithSuffix(base: string, suffix: string, maxLen = 100): string {
  const allowedBaseLen = Math.max(1, maxLen - suffix.length);
  const trimmedBase = base.slice(0, allowedBaseLen).replace(/[_-]+$/, "") || "pb";
  return `${trimmedBase}${suffix}`.slice(0, maxLen);
}

export function generatePlaybookCode(
  name: string,
  existingCodes: Iterable<string>,
  options?: {
    baseCode?: string;
    now?: Date;
    randomSuffix?: string;
  }
): string {
  const existingSet = new Set<string>();
  for (const c of existingCodes) {
    const cleaned = String(c ?? "").trim().toLowerCase();
    if (cleaned) existingSet.add(cleaned);
  }

  if (options?.baseCode !== undefined) {
    const base = sanitizeCodeToken(options.baseCode) || "pb";
    const first = fitCodeWithSuffix(base, "_copy", 100);
    if (!existingSet.has(first.toLowerCase())) {
      return first;
    }
    for (let idx = 2; idx < 10000; idx++) {
      const candidate = fitCodeWithSuffix(base, `_copy_${idx}`, 100);
      if (!existingSet.has(candidate.toLowerCase())) {
        return candidate;
      }
    }
    return fitCodeWithSuffix(base, `_copy_${makeShortRandom4()}`, 100);
  }

  const slug = sanitizeCodeToken(name);
  if (slug.length >= 3) {
    const direct = slug.slice(0, 100).replace(/[_-]+$/, "") || "pb";
    if (!existingSet.has(direct.toLowerCase())) {
      return direct;
    }
    for (let idx = 2; idx < 10000; idx++) {
      const candidate = fitCodeWithSuffix(direct, `_${idx}`, 100);
      if (!existingSet.has(candidate.toLowerCase())) {
        return candidate;
      }
    }
  }

  const datePart = formatYyyymmdd(options?.now ?? new Date());
  const rawSuffix = options?.randomSuffix
    ? sanitizeCodeToken(options.randomSuffix).slice(0, 8)
    : makeShortRandom4();
  const suffix = rawSuffix || makeShortRandom4();
  const initial = `pb_${datePart}_${suffix}`.slice(0, 100);
  if (!existingSet.has(initial.toLowerCase())) {
    return initial;
  }
  for (let idx = 2; idx < 10000; idx++) {
    const candidate = fitCodeWithSuffix(initial, `_${idx}`, 100);
    if (!existingSet.has(candidate.toLowerCase())) {
      return candidate;
    }
  }
  return `pb_${datePart}_${makeShortRandom4()}_${makeShortRandom4()}`.slice(0, 100);
}

export function inferFrequentGroupAndBot(playbooks: Playbook[]): {
  groupId?: number;
  groupName?: string | null;
  botIdentifier?: string;
  botSuggestions: string[];
} {
  type Stat<T> = { value: T; count: number; latestTs: string; latestId: number; extra?: string | null };

  const groupStats = new Map<number, Stat<number>>();
  const botStats = new Map<string, Stat<string>>();

  for (const pb of playbooks) {
    const ts = pb.updated_at || pb.created_at || "";
    if (typeof pb.group_id === "number" && pb.group_id > 0) {
      const prev = groupStats.get(pb.group_id);
      if (!prev) {
        groupStats.set(pb.group_id, {
          value: pb.group_id,
          count: 1,
          latestTs: ts,
          latestId: pb.id,
          extra: pb.group_name ?? null,
        });
      } else {
        prev.count += 1;
        if (ts > prev.latestTs || (ts === prev.latestTs && pb.id > prev.latestId)) {
          prev.latestTs = ts;
          prev.latestId = pb.id;
          if (pb.group_name) prev.extra = pb.group_name;
        }
      }
    }

    const bot = (pb.bot_identifier ?? "").trim();
    if (bot) {
      const prev = botStats.get(bot);
      if (!prev) {
        botStats.set(bot, { value: bot, count: 1, latestTs: ts, latestId: pb.id });
      } else {
        prev.count += 1;
        if (ts > prev.latestTs || (ts === prev.latestTs && pb.id > prev.latestId)) {
          prev.latestTs = ts;
          prev.latestId = pb.id;
        }
      }
    }
  }

  const compareStat = <T,>(a: Stat<T>, b: Stat<T>) => {
    if (b.count !== a.count) return b.count - a.count;
    if (b.latestTs !== a.latestTs) return b.latestTs.localeCompare(a.latestTs);
    return b.latestId - a.latestId;
  };

  const sortedGroups = Array.from(groupStats.values()).sort(compareStat);
  const sortedBots = Array.from(botStats.values()).sort(compareStat);

  return {
    groupId: sortedGroups[0]?.value,
    groupName: sortedGroups[0]?.extra ?? null,
    botIdentifier: sortedBots[0]?.value,
    botSuggestions: sortedBots.map((s) => s.value),
  };
}

export function collectAvailableAccountTags(accounts: Account[]): AccountTagOption[] {
  const counts = new Map<string, number>();
  for (const acc of accounts) {
    for (const rawTag of acc.tags ?? []) {
      const tag = String(rawTag ?? "").trim();
      if (!tag) continue;
      counts.set(tag, (counts.get(tag) ?? 0) + 1);
    }
  }
  return Array.from(counts.entries())
    .sort((a, b) => (b[1] !== a[1] ? b[1] - a[1] : a[0].localeCompare(b[0], "zh-CN")))
    .map(([tag, count]) => ({
      value: tag,
      label: `${tag} (${count})`,
      count,
    }));
}

export function estimateRoleAccounts(
  role: RoleRowForm,
  allAccounts: Account[],
  accountsTotal: number,
  taskSetMap: Map<number, TaskSetSummary>
): RoleAccountEstimate {
  const minCount = Math.max(1, Number(role.min_count ?? 1) || 1);
  const limit = role.limit && role.limit > 0 ? Math.trunc(role.limit) : undefined;
  const mode = role.mode ?? "by_tags";
  const onlyActive = role.only_active !== false;
  const onlyIdle = Boolean(role.only_idle);

  if (mode === "by_task_set") {
    const ts = role.task_set_id != null ? taskSetMap.get(role.task_set_id) : undefined;
    if (!ts) {
      return {
        matchedCount: 0,
        cappedCount: 0,
        minCount,
        isTruncated: false,
        isInsufficient: true,
        inactiveCount: 0,
        busyOrRiskCount: 0,
        missingCount: 0,
        modeNote:
          role.task_set_id != null
            ? "所选任务集合不存在或待加载"
            : "请先选择任务集合（静态集合绑定数，排除标签与空闲状态于运行时过滤）",
      };
    }
    const matchedCount = Math.max(0, ts.account_count ?? 0);
    const cappedCount = limit ? Math.min(matchedCount, limit) : matchedCount;
    return {
      matchedCount,
      cappedCount,
      minCount,
      isTruncated: false,
      isInsufficient: !ts.is_active || matchedCount < minCount,
      inactiveCount: 0,
      busyOrRiskCount: ts.risk_paused_account_count ?? 0,
      missingCount: 0,
      modeNote: "静态集合绑定数，排除标签与空闲状态于运行时过滤",
    };
  }

  if (mode === "explicit") {
    const accById = new Map<number, Account>(allAccounts.map((a) => [a.id, a]));
    const uniqueIds = Array.from(new Set(role.account_ids ?? []));
    let matchedCount = 0;
    let inactiveCount = 0;
    let busyOrRiskCount = 0;
    let missingCount = 0;
    for (const id of uniqueIds) {
      const acc = accById.get(id);
      if (!acc) {
        missingCount += 1;
        continue;
      }
      const isInactive = !acc.is_active;
      const isBusyOrRisk = Boolean(acc.active_lock || acc.risk_paused);
      if (isInactive) inactiveCount += 1;
      if (isBusyOrRisk) busyOrRiskCount += 1;
      if (onlyActive && isInactive) continue;
      if (onlyIdle && isBusyOrRisk) continue;
      matchedCount += 1;
    }
    const cappedCount = limit ? Math.min(matchedCount, limit) : matchedCount;
    const isTruncated = accountsTotal > allAccounts.length && missingCount > 0;
    return {
      matchedCount,
      cappedCount,
      minCount,
      isTruncated,
      isInsufficient: matchedCount < minCount,
      inactiveCount,
      busyOrRiskCount,
      missingCount,
      modeNote: "静态预计（以运行时在线空闲账号为准）",
      truncationNote: isTruncated
        ? `当前仅加载前 ${allAccounts.length}/${accountsTotal} 个账号，部分已选账号未在当前列表内`
        : undefined,
    };
  }

  const reqTags = (role.required_tags ?? []).map((t) => t.trim()).filter(Boolean);
  const excTags = (role.exclude_tags ?? []).map((t) => t.trim()).filter(Boolean);

  let matchedCount = 0;
  let inactiveCount = 0;
  let busyOrRiskCount = 0;
  for (const acc of allAccounts) {
    const accTags = new Set((acc.tags ?? []).map((t) => t.trim()).filter(Boolean));
    if (reqTags.length > 0 && !reqTags.every((t) => accTags.has(t))) continue;
    if (excTags.length > 0 && excTags.some((t) => accTags.has(t))) continue;
    if (!acc.is_active) {
      inactiveCount += 1;
      if (onlyActive) continue;
    }
    if (acc.active_lock || acc.risk_paused) {
      busyOrRiskCount += 1;
      if (onlyIdle) continue;
    }
    matchedCount += 1;
  }

  const cappedCount = limit ? Math.min(matchedCount, limit) : matchedCount;
  const isTruncated = accountsTotal > allAccounts.length;
  return {
    matchedCount,
    cappedCount,
    minCount,
    isTruncated,
    isInsufficient: matchedCount < minCount,
    inactiveCount,
    busyOrRiskCount,
    missingCount: 0,
    modeNote: "静态预计（以运行时在线空闲账号为准）",
    truncationNote: isTruncated
      ? `账号总数 ${accountsTotal} 超过前端加载上限 ${allAccounts.length}，实际命中数可能更多`
      : undefined,
  };
}

export function playbookRolesToFormList(
  roles: Record<string, PlaybookRoleConfig> | undefined
): RoleRowForm[] {
  return Object.entries(roles ?? {}).map(([role_name, cfg]) => ({
    role_name,
    mode: cfg.selector?.mode ?? "by_tags",
    task_set_id: cfg.selector?.task_set_id ?? undefined,
    account_ids: [...(cfg.selector?.account_ids ?? [])],
    required_tags: [...(cfg.selector?.required_tags ?? [])],
    exclude_tags: [...(cfg.selector?.exclude_tags ?? [])],
    only_active: cfg.selector?.only_active ?? true,
    only_idle: cfg.selector?.only_idle ?? true,
    limit: cfg.selector?.limit,
    selection_order: cfg.selector?.selection_order,
    min_count: cfg.min_count ?? 1,
  }));
}

export function buildInitialWizardDraft(
  existingPlaybooks: Playbook[],
  presetId: PlaybookPresetId = "single_sequence",
  now?: Date
): PlaybookDraft {
  const existingCodes = existingPlaybooks.map((p) => p.code);
  const freq = inferFrequentGroupAndBot(existingPlaybooks);
  const presetContent = clonePresetContent(presetId);

  return {
    code: generatePlaybookCode("", existingCodes, { now }),
    codeManuallyEdited: false,
    name: "",
    description: "",
    group_id: freq.groupId ?? null,
    group_name: freq.groupName ?? null,
    bot_identifier: freq.botIdentifier ?? null,
    is_active: true,
    exclusive_lock: true,
    max_lock_ttl_seconds: 600,
    cancel_queued_conflict_tasks: false,
    normalize_dot_prefix: true,
    human_verify_keywords: [...DEFAULT_HUMAN_VERIFY_KEYWORDS],
    vars: presetContent.vars,
    roles_list: presetContent.roles,
    steps: presetContent.steps,
    on_failure_steps: [],
    scheduleQuota: { ...DEFAULT_SCHEDULE_QUOTA_DRAFT },
    output_template_mounts: [],
    presetId,
  };
}

export function buildClonedPlaybookDraft(
  source: Playbook,
  existingCodes: Iterable<string>
): PlaybookDraft {
  const clonedVars = JSON.parse(JSON.stringify(source.vars ?? {})) as Record<
    string,
    unknown
  >;
  const clonedSteps = JSON.parse(JSON.stringify(source.steps ?? [])) as PlaybookStep[];
  const clonedCleanup = JSON.parse(
    JSON.stringify(source.on_failure_steps ?? [])
  ) as PlaybookStep[];

  const lockReasons: string[] = [];
  if (!canVarsBeRows(clonedVars)) {
    lockReasons.push("变量包含嵌套对象或数组，已锁定 JSON 模式防覆写");
  }
  const stepsCheck = checkStepsLossless(clonedSteps);
  if (!stepsCheck.ok) {
    lockReasons.push(stepsCheck.reason ?? "主步骤流包含不可无损高级配置");
  }
  const cleanupCheck = checkStepsLossless(clonedCleanup);
  if (!cleanupCheck.ok) {
    lockReasons.push(cleanupCheck.reason ?? "失败清理步骤包含不可无损高级配置");
  }

  const baseName = `${source.name} (副本)`;
  const safeName = baseName.length > 200 ? baseName.slice(0, 200) : baseName;

  return {
    code: generatePlaybookCode(safeName, existingCodes, { baseCode: source.code }),
    codeManuallyEdited: true,
    name: safeName,
    description: source.description ?? "",
    group_id: source.group_id ?? null,
    group_name: source.group_name ?? null,
    bot_identifier: source.bot_identifier ?? null,
    is_active: source.is_active,
    exclusive_lock: source.exclusive_lock,
    max_lock_ttl_seconds: source.max_lock_ttl_seconds,
    cancel_queued_conflict_tasks: source.cancel_queued_conflict_tasks,
    normalize_dot_prefix: source.normalize_dot_prefix,
    human_verify_keywords: [
      ...(source.human_verify_keywords ?? DEFAULT_HUMAN_VERIFY_KEYWORDS),
    ],
    vars: clonedVars,
    roles_list: playbookRolesToFormList(source.roles),
    steps: clonedSteps,
    on_failure_steps: clonedCleanup,
    scheduleQuota: {
      trigger_type: source.trigger_type,
      trigger_config: source.trigger_config || "{}",
      daily_window_start: source.daily_window_start ?? null,
      daily_window_end: source.daily_window_end ?? null,
      schedule_run_count: source.schedule_run_count ?? 1,
      schedule_run_interval_seconds: source.schedule_run_interval_seconds ?? 60,
      schedule_continue_on_error: Boolean(source.schedule_continue_on_error),
      quota_period: source.quota_period || "none",
      quota_max_runs: source.quota_max_runs ?? null,
      quota_reset_time: source.quota_reset_time || "00:00",
      quota_week_start_day: source.quota_week_start_day || 1,
    },
    output_template_mounts: (source.output_template_mounts ?? []).map((m) => ({
      template_id: m.template_id,
      mount_point: m.mount_point,
      enabled: m.enabled,
    })),
    clonedFromName: source.name,
    clonedFromCode: source.code,
    requiresExpertMode: lockReasons.length > 0,
    expertLockReasons: lockReasons,
  };
}

export function validateRolesList(
  roles: RoleRowForm[] | undefined,
  options?: {
    taskSetMap?: Map<number, TaskSetSummary>;
    taskSetsLoaded?: boolean;
    requireNonEmpty?: boolean;
  }
): { issues: DraftValidationIssue[]; definedRoleNames: Set<string> } {
  const issues: DraftValidationIssue[] = [];
  const definedRoleNames = new Set<string>();
  const list = roles ?? [];

  if (list.length === 0) {
    if (options?.requireNonEmpty !== false) {
      issues.push({
        step: 1,
        tabKey: "roles",
        field: "roles_list",
        message: "请至少配置 1 个参与角色",
      });
    }
    return { issues, definedRoleNames };
  }

  list.forEach((role, rIdx) => {
    const rName = (role?.role_name ?? "").trim();
    if (!rName) {
      issues.push({
        step: 1,
        tabKey: "roles",
        field: "roles_list",
        roleIndex: rIdx,
        message: `第 ${rIdx + 1} 个角色未填写角色名（不能留空或仅空白字符）`,
      });
    } else if (definedRoleNames.has(rName)) {
      issues.push({
        step: 1,
        tabKey: "roles",
        field: "roles_list",
        roleIndex: rIdx,
        message: `角色名 "${rName}" 重复，请修改为唯一名称`,
      });
    } else {
      definedRoleNames.add(rName);
    }

    const minCount = Number(role?.min_count ?? 1);
    if (!Number.isInteger(minCount) || minCount < 1) {
      issues.push({
        step: 1,
        tabKey: "roles",
        field: "roles_list",
        roleIndex: rIdx,
        message: `角色 "${rName || `#${rIdx + 1}`}" 的最少人数必须为大于等于 1 的整数`,
      });
    } else if (role?.limit != null && role.limit < minCount) {
      issues.push({
        step: 1,
        tabKey: "roles",
        field: "roles_list",
        roleIndex: rIdx,
        message: `角色 "${rName || `#${rIdx + 1}`}" 的上限人数 (${role.limit}) 不能小于最少人数 (${minCount})`,
      });
    }

    if (role?.mode === "by_task_set") {
      const tsId = role.task_set_id;
      if (typeof tsId !== "number" || !Number.isInteger(tsId) || tsId < 1) {
        issues.push({
          step: 1,
          tabKey: "roles",
          field: "roles_list",
          roleIndex: rIdx,
          message: `角色 "${rName || `#${rIdx + 1}`}" 请选择一个有效的任务集合`,
        });
      } else if (options?.taskSetMap && options.taskSetsLoaded) {
        const ts = options.taskSetMap.get(tsId);
        if (!ts) {
          issues.push({
            step: 1,
            tabKey: "roles",
            field: "roles_list",
            roleIndex: rIdx,
            message: `角色 "${rName || `#${rIdx + 1}`}" 所选任务集合 #${tsId} 不存在或无权访问`,
          });
        } else if (!ts.is_active) {
          issues.push({
            step: 1,
            tabKey: "roles",
            field: "roles_list",
            roleIndex: rIdx,
            message: `角色 "${rName || `#${rIdx + 1}`}" 所选任务集合 "${ts.name}" 已停用，请先启用或更换集合`,
          });
        }
      }
    }
  });

  return { issues, definedRoleNames };
}

export function validateStepsAgainstRoles(
  steps: unknown,
  definedRoleNames: Set<string>,
  options: {
    tabKey: "steps" | "cleanup";
    requireNonEmpty?: boolean;
    hiddenInWizard?: boolean;
  }
): DraftValidationIssue[] {
  const issues: DraftValidationIssue[] = [];
  const { tabKey, requireNonEmpty = false, hiddenInWizard = false } = options;
  const phasePrefix = tabKey === "cleanup" ? "失败清理步骤" : "";

  if (!Array.isArray(steps)) {
    issues.push({
      step: hiddenInWizard ? 1 : 2,
      tabKey,
      field: tabKey,
      message: `${phasePrefix || "主步骤流"}必须为 JSON 数组`,
    });
    return issues;
  }

  if (requireNonEmpty && steps.length === 0) {
    issues.push({
      step: 2,
      tabKey,
      field: tabKey,
      message: "请至少添加 1 个执行步骤",
    });
    return issues;
  }

  const walk = (list: unknown[], topIndex?: number) => {
    list.forEach((raw, idx) => {
      const effectiveTopIdx = topIndex ?? idx;
      if (!raw || typeof raw !== "object" || Array.isArray(raw)) {
        issues.push({
          step: hiddenInWizard ? 1 : 2,
          tabKey,
          field: tabKey,
          stepIndex: effectiveTopIdx,
          message: `${phasePrefix}第 #${effectiveTopIdx + 1} 步必须为对象`,
        });
        return;
      }
      const st = raw as PlaybookStep;
      const stepLabel = `${phasePrefix}第 #${effectiveTopIdx + 1} 步${
        st.id ? `（${st.id}）` : ""
      }`;
      const hiddenHint = hiddenInWizard
        ? "，请保留对应角色或点击「切换完整专业视图」同步修改失败清理步骤"
        : "";

      if (!(st.id ?? "").trim()) {
        issues.push({
          step: hiddenInWizard ? 1 : 2,
          tabKey,
          field: tabKey,
          stepIndex: effectiveTopIdx,
          message: `${phasePrefix}第 #${effectiveTopIdx + 1} 步缺少步骤 ID${hiddenHint}`,
        });
      }
      if (st.type === "send_command") {
        if (!(st.command ?? "").trim()) {
          issues.push({
            step: hiddenInWizard ? 1 : 2,
            tabKey,
            field: tabKey,
            stepIndex: effectiveTopIdx,
            message: `${stepLabel}未填写发送命令${hiddenHint}`,
          });
        }
        if (st.target_group) {
          // 动态名单在运行期解析
        } else if (st.target_scope === "all_roles") {
          // 全角色模式
        } else if (Array.isArray(st.target_roles) && st.target_roles.length > 0) {
          for (const tr of st.target_roles) {
            if (!definedRoleNames.has(tr)) {
              issues.push({
                step: hiddenInWizard ? 1 : 2,
                tabKey,
                field: tabKey,
                stepIndex: effectiveTopIdx,
                message: `${stepLabel}引用了未定义或已删除的角色 "${tr}"${hiddenHint}`,
              });
            }
          }
        } else {
          const tr = (st.target_role ?? "").trim();
          if (!tr) {
            issues.push({
              step: hiddenInWizard ? 1 : 2,
              tabKey,
              field: tabKey,
              stepIndex: effectiveTopIdx,
              message: `${stepLabel}未指定目标角色${hiddenHint}`,
            });
          } else if (!definedRoleNames.has(tr)) {
            issues.push({
              step: hiddenInWizard ? 1 : 2,
              tabKey,
              field: tabKey,
              stepIndex: effectiveTopIdx,
              message: `${stepLabel}引用了未定义或已删除的角色 "${tr}"${hiddenHint}`,
            });
          }
        }
      } else if (
        st.type === "wait" &&
        (st.mode ?? "fixed") === "bot_keyword_or_timeout"
      ) {
        const obs = (st.observer_role ?? "").trim();
        if (obs && !definedRoleNames.has(obs)) {
          issues.push({
            step: hiddenInWizard ? 1 : 2,
            tabKey,
            field: tabKey,
            stepIndex: effectiveTopIdx,
            message: `${stepLabel}的观察角色 "${obs}" 未定义或已被删除${hiddenHint}`,
          });
        }
      } else if (st.type === "assign_targets") {
        if (tabKey === "cleanup") {
          issues.push({
            step: hiddenInWizard ? 1 : 2,
            tabKey,
            field: tabKey,
            stepIndex: effectiveTopIdx,
            message: `${stepLabel}失败清理步骤中禁止包含动态分兵 (assign_targets)${hiddenHint}`,
          });
        }
        if (st.target_group) {
          // 动态名单在运行期解析
        } else if (st.target_scope === "all_roles") {
          // 全角色模式
        } else if (Array.isArray(st.target_roles) && st.target_roles.length > 0) {
          for (const tr of st.target_roles) {
            if (!definedRoleNames.has(tr)) {
              issues.push({
                step: hiddenInWizard ? 1 : 2,
                tabKey,
                field: tabKey,
                stepIndex: effectiveTopIdx,
                message: `${stepLabel}引用了未定义或已删除的角色 "${tr}"${hiddenHint}`,
              });
            }
          }
        } else {
          const tr = (st.target_role ?? "").trim();
          if (!tr) {
            issues.push({
              step: hiddenInWizard ? 1 : 2,
              tabKey,
              field: tabKey,
              stepIndex: effectiveTopIdx,
              message: `${stepLabel}未指定目标池（target_role / target_roles / target_scope / target_group）${hiddenHint}`,
            });
          } else if (!definedRoleNames.has(tr)) {
            issues.push({
              step: hiddenInWizard ? 1 : 2,
              tabKey,
              field: tabKey,
              stepIndex: effectiveTopIdx,
              message: `${stepLabel}引用了未定义或已删除的角色 "${tr}"${hiddenHint}`,
            });
          }
        }
        if (!(st.source_var ?? "").trim()) {
          issues.push({
            step: hiddenInWizard ? 1 : 2,
            tabKey,
            field: tabKey,
            stepIndex: effectiveTopIdx,
            message: `${stepLabel}缺少 source_var${hiddenHint}`,
          });
        }
        if (!(st.target_extract_regex ?? "").trim()) {
          issues.push({
            step: hiddenInWizard ? 1 : 2,
            tabKey,
            field: tabKey,
            stepIndex: effectiveTopIdx,
            message: `${stepLabel}缺少 target_extract_regex${hiddenHint}`,
          });
        }
        if (!(st.account_attr_key ?? "").trim()) {
          issues.push({
            step: hiddenInWizard ? 1 : 2,
            tabKey,
            field: tabKey,
            stepIndex: effectiveTopIdx,
            message: `${stepLabel}缺少 account_attr_key${hiddenHint}`,
          });
        }
        if (!(st.output_var ?? "").trim()) {
          issues.push({
            step: hiddenInWizard ? 1 : 2,
            tabKey,
            field: tabKey,
            stepIndex: effectiveTopIdx,
            message: `${stepLabel}缺少 output_var${hiddenHint}`,
          });
        }
        if (
          !st.counter_map ||
          typeof st.counter_map !== "object" ||
          Array.isArray(st.counter_map) ||
          Object.keys(st.counter_map).length === 0
        ) {
          issues.push({
            step: hiddenInWizard ? 1 : 2,
            tabKey,
            field: tabKey,
            stepIndex: effectiveTopIdx,
            message: `${stepLabel}缺少有效的 counter_map 匹配规则${hiddenHint}`,
          });
        }
      } else if (st.type === "bind_group") {
        if (tabKey === "cleanup") {
          issues.push({
            step: hiddenInWizard ? 1 : 2,
            tabKey,
            field: tabKey,
            stepIndex: effectiveTopIdx,
            message: `${stepLabel}失败清理步骤中禁止包含动态路由 (bind_group)${hiddenHint}`,
          });
        }
        if (st.target_group) {
          // 动态名单在运行期解析
        } else if (st.target_scope === "all_roles") {
          // 全角色模式
        } else if (Array.isArray(st.target_roles) && st.target_roles.length > 0) {
          for (const tr of st.target_roles) {
            if (!definedRoleNames.has(tr)) {
              issues.push({
                step: hiddenInWizard ? 1 : 2,
                tabKey,
                field: tabKey,
                stepIndex: effectiveTopIdx,
                message: `${stepLabel}引用了未定义或已删除的角色 "${tr}"${hiddenHint}`,
              });
            }
          }
        } else {
          const tr = (st.target_role ?? "").trim();
          if (!tr) {
            issues.push({
              step: hiddenInWizard ? 1 : 2,
              tabKey,
              field: tabKey,
              stepIndex: effectiveTopIdx,
              message: `${stepLabel}未指定目标池（target_role / target_roles / target_scope / target_group）${hiddenHint}`,
            });
          } else if (!definedRoleNames.has(tr)) {
            issues.push({
              step: hiddenInWizard ? 1 : 2,
              tabKey,
              field: tabKey,
              stepIndex: effectiveTopIdx,
              message: `${stepLabel}引用了未定义或已删除的角色 "${tr}"${hiddenHint}`,
            });
          }
        }
        if (!(st.source_var ?? "").trim()) {
          issues.push({
            step: hiddenInWizard ? 1 : 2,
            tabKey,
            field: tabKey,
            stepIndex: effectiveTopIdx,
            message: `${stepLabel}缺少 source_var${hiddenHint}`,
          });
        }
        if (!(st.output_group ?? "").trim()) {
          issues.push({
            step: hiddenInWizard ? 1 : 2,
            tabKey,
            field: tabKey,
            stepIndex: effectiveTopIdx,
            message: `${stepLabel}缺少 output_group${hiddenHint}`,
          });
        }
      } else if (st.type === "solve_permutation") {
        if (!(st.source_var ?? "").trim()) {
          issues.push({
            step: hiddenInWizard ? 1 : 2,
            tabKey,
            field: tabKey,
            stepIndex: effectiveTopIdx,
            message: `${stepLabel}缺少 source_var${hiddenHint}`,
          });
        }
        if (!(st.target_var ?? "").trim()) {
          issues.push({
            step: hiddenInWizard ? 1 : 2,
            tabKey,
            field: tabKey,
            stepIndex: effectiveTopIdx,
            message: `${stepLabel}缺少 target_var${hiddenHint}`,
          });
        }
        if (!Array.isArray(st.slots) || st.slots.length < 2 || st.slots.length > 6) {
          issues.push({
            step: hiddenInWizard ? 1 : 2,
            tabKey,
            field: tabKey,
            stepIndex: effectiveTopIdx,
            message: `${stepLabel}的 slots 必须为 2..6 个槽位${hiddenHint}`,
          });
        }
        if (
          !Array.isArray(st.entities) ||
          !Array.isArray(st.slots) ||
          st.entities.length !== st.slots.length
        ) {
          issues.push({
            step: hiddenInWizard ? 1 : 2,
            tabKey,
            field: tabKey,
            stepIndex: effectiveTopIdx,
            message: `${stepLabel}的 entities 数量必须与 slots 一致${hiddenHint}`,
          });
        }
        if (!(st.query_entity ?? "").trim()) {
          issues.push({
            step: hiddenInWizard ? 1 : 2,
            tabKey,
            field: tabKey,
            stepIndex: effectiveTopIdx,
            message: `${stepLabel}缺少 query_entity${hiddenHint}`,
          });
        }
        if (!Array.isArray(st.constraint_rules) || st.constraint_rules.length === 0) {
          issues.push({
            step: hiddenInWizard ? 1 : 2,
            tabKey,
            field: tabKey,
            stepIndex: effectiveTopIdx,
            message: `${stepLabel}至少需要 1 条 constraint_rules${hiddenHint}`,
          });
        }
      } else if (st.type === "loop") {
        if (Array.isArray(st.steps)) {
          walk(st.steps, effectiveTopIdx);
        }
      }
    });
  };

  walk(steps);
  return issues;
}

export function validatePlaybookDraft(
  draft: PlaybookDraft,
  options?: {
    taskSetMap?: Map<number, TaskSetSummary>;
    taskSetsLoaded?: boolean;
    scheduleValidator?: (sq: ScheduleQuotaValue) => string | null;
    maxStep?: 0 | 1 | 2;
  }
): DraftValidationIssue[] {
  const issues: DraftValidationIssue[] = [];
  const maxStep = options?.maxStep ?? 2;

  const trimmedName = (draft.name ?? "").trim();
  if (!trimmedName) {
    issues.push({
      step: 0,
      tabKey: "basic",
      field: "name",
      message: "请填写剧本名称",
    });
  } else if (trimmedName.length > 200) {
    issues.push({
      step: 0,
      tabKey: "basic",
      field: "name",
      message: "剧本名称长度不能超过 200 个字符",
    });
  }

  const trimmedCode = (draft.code ?? "").trim();
  if (!trimmedCode) {
    issues.push({
      step: 0,
      tabKey: "basic",
      field: "code",
      message: "剧本唯一 Code 不能为空，请在「高级基础设置」中填写或点击重新生成",
    });
  } else if (trimmedCode.length > 100) {
    issues.push({
      step: 0,
      tabKey: "basic",
      field: "code",
      message: "剧本唯一 Code 长度不能超过 100 个字符",
    });
  }

  if (options?.scheduleValidator) {
    const schedErr = options.scheduleValidator(draft.scheduleQuota);
    if (schedErr) {
      issues.push({
        step: 0,
        tabKey: "schedule",
        field: "scheduleQuota",
        message: schedErr,
      });
    }
  } else if (draft.scheduleQuota.quota_period !== "none") {
    const maxRuns = draft.scheduleQuota.quota_max_runs;
    if (
      typeof maxRuns !== "number" ||
      !Number.isInteger(maxRuns) ||
      maxRuns < 1 ||
      maxRuns > 10000
    ) {
      issues.push({
        step: 0,
        tabKey: "schedule",
        field: "scheduleQuota",
        message: "启用按日/按周配额时必须填写 1~10000 之间的每周期最大执行次数",
      });
    }
  }

  if (maxStep < 1) return issues;

  const { issues: roleIssues, definedRoleNames } = validateRolesList(
    draft.roles_list,
    {
      taskSetMap: options?.taskSetMap,
      taskSetsLoaded: options?.taskSetsLoaded,
    }
  );
  issues.push(...roleIssues);

  // 向导内隐藏的失败清理步骤（如复制带清理步骤的剧本）在改删角色后亦须校验引用一致性
  if ((draft.on_failure_steps ?? []).length > 0 && roleIssues.length === 0) {
    issues.push(
      ...validateStepsAgainstRoles(draft.on_failure_steps, definedRoleNames, {
        tabKey: "cleanup",
        requireNonEmpty: false,
        hiddenInWizard: true,
      })
    );
  }

  if (maxStep < 2) return issues;

  issues.push(
    ...validateStepsAgainstRoles(draft.steps, definedRoleNames, {
      tabKey: "steps",
      requireNonEmpty: true,
    })
  );

  return issues;
}

export function buildPlaybookPayloadFromDraft(
  draft: PlaybookDraft
): Record<string, unknown> {
  const roles: Record<string, PlaybookRoleConfig> = {};
  for (const r of draft.roles_list ?? []) {
    const name = (r.role_name || "").trim();
    if (!name) continue;
    const mode = r.mode ?? "by_tags";
    if (mode === "by_task_set") {
      roles[name] = {
        selector: {
          mode: "by_task_set",
          task_set_id: r.task_set_id ?? null,
          account_ids: [],
          required_tags: [],
          exclude_tags: r.exclude_tags ?? [],
          only_active: r.only_active ?? true,
          only_idle: Boolean(r.only_idle),
          limit: r.limit ? Number(r.limit) : undefined,
          selection_order: r.selection_order || undefined,
        },
        min_count: Number(r.min_count ?? 1),
      };
    } else {
      roles[name] = {
        selector: {
          mode,
          account_ids: mode === "explicit" ? (r.account_ids ?? []) : [],
          required_tags: mode === "by_tags" ? (r.required_tags ?? []) : [],
          exclude_tags: mode === "by_tags" ? (r.exclude_tags ?? []) : [],
          only_active: r.only_active ?? true,
          only_idle: Boolean(r.only_idle),
          limit: r.limit ? Number(r.limit) : undefined,
          selection_order: r.selection_order || undefined,
        },
        min_count: Number(r.min_count ?? 1),
      };
    }
  }

  return {
    code: String(draft.code || "").trim(),
    name: String(draft.name || "").trim(),
    description: String(draft.description || ""),
    group_id: draft.group_id ?? null,
    bot_identifier: draft.bot_identifier ? String(draft.bot_identifier).trim() : null,
    trigger_type: draft.scheduleQuota.trigger_type,
    trigger_config: String(draft.scheduleQuota.trigger_config || "{}"),
    daily_window_start: draft.scheduleQuota.daily_window_start
      ? String(draft.scheduleQuota.daily_window_start).trim()
      : null,
    daily_window_end: draft.scheduleQuota.daily_window_end
      ? String(draft.scheduleQuota.daily_window_end).trim()
      : null,
    schedule_run_count: Number(draft.scheduleQuota.schedule_run_count ?? 1),
    schedule_run_interval_seconds: Number(
      draft.scheduleQuota.schedule_run_interval_seconds ?? 60
    ),
    schedule_continue_on_error: Boolean(draft.scheduleQuota.schedule_continue_on_error),
    quota_period: draft.scheduleQuota.quota_period,
    quota_max_runs:
      draft.scheduleQuota.quota_period === "none"
        ? null
        : Number(draft.scheduleQuota.quota_max_runs),
    quota_reset_time: draft.scheduleQuota.quota_reset_time || "00:00",
    quota_week_start_day: Number(draft.scheduleQuota.quota_week_start_day || 1),
    is_active: Boolean(draft.is_active),
    exclusive_lock: Boolean(draft.exclusive_lock),
    max_lock_ttl_seconds: Number(draft.max_lock_ttl_seconds ?? 600),
    cancel_queued_conflict_tasks: Boolean(draft.cancel_queued_conflict_tasks),
    normalize_dot_prefix: Boolean(draft.normalize_dot_prefix),
    human_verify_keywords:
      draft.human_verify_keywords ?? [...DEFAULT_HUMAN_VERIFY_KEYWORDS],
    vars: draft.vars ?? {},
    roles,
    steps: draft.steps ?? [],
    on_failure_steps: draft.on_failure_steps ?? [],
    output_template_mounts: draft.output_template_mounts ?? [],
  };
}

export function collectStepVarHints(
  steps: PlaybookStep[],
  upToIndex: number,
  varKeys: string[] = []
): string[] {
  const hints: string[] = [];
  const seen = new Set<string>();
  const addHint = (token: string) => {
    const clean = token.trim();
    if (!clean || seen.has(clean)) return;
    seen.add(clean);
    hints.push(clean);
  };

  const scanStep = (st: PlaybookStep) => {
    if (st.wait_reply?.extract_vars) {
      for (const k of Object.keys(st.wait_reply.extract_vars)) {
        if (k.trim()) addHint(`ctx.${k.trim()}`);
      }
    }
    if (st.extract_vars) {
      for (const k of Object.keys(st.extract_vars)) {
        if (k.trim()) addHint(`ctx.${k.trim()}`);
      }
    }
    if (st.type === "map_var" && st.target_var?.trim()) {
      addHint(`ctx.${st.target_var.trim()}`);
    }
    if (st.type === "solve_permutation" && st.target_var?.trim()) {
      addHint(`ctx.${st.target_var.trim()}`);
    }
    if (st.type === "assign_targets" && st.output_var?.trim()) {
      addHint(`assign.${st.output_var.trim()}`);
      addHint(`ctx.${st.output_var.trim()}_summary`);
    }
    if (st.type === "wait" && st.early_exit_var?.trim()) {
      addHint(`ctx.${st.early_exit_var.trim()}`);
    }
    if (st.type === "loop") {
      if (st.index_var?.trim()) addHint(`ctx.${st.index_var.trim()}`);
      for (const sub of st.steps ?? []) {
        scanStep(sub);
      }
    }
  };

  for (let i = 0; i < Math.min(upToIndex, steps.length); i++) {
    scanStep(steps[i]);
  }
  for (const k of varKeys) {
    if (k.trim()) addHint(`vars.${k.trim()}`);
  }
  addHint("account.name");
  addHint("account.username");
  return hints;
}

function fitStepIdWithSuffix(base: string, suffix: string, maxLen = 100): string {
  const allowedBaseLen = Math.max(1, maxLen - suffix.length);
  const trimmedBase = base.slice(0, allowedBaseLen).replace(/[_-]+$/, "") || "step";
  return `${trimmedBase}${suffix}`.slice(0, maxLen);
}

export function makeUniqueStepId(
  baseId: string,
  existingSteps: PlaybookStep[],
  maxLen = 100
): string {
  const used = new Set<string>();
  const walk = (list: PlaybookStep[]) => {
    for (const st of list) {
      if (st.id) used.add(st.id);
      if (st.steps?.length) walk(st.steps);
    }
  };
  walk(existingSteps);

  const cleanBase = (baseId || "step").trim() || "step";
  const first = fitStepIdWithSuffix(cleanBase, "_copy", maxLen);
  if (!used.has(first)) return first;
  for (let i = 2; i < 10000; i++) {
    const candidate = fitStepIdWithSuffix(cleanBase, `_copy_${i}`, maxLen);
    if (!used.has(candidate)) return candidate;
  }
  return fitStepIdWithSuffix(cleanBase, `_copy_${Date.now()}`, maxLen);
}

export function isCodeConflictError(errMsg: string): boolean {
  const lower = String(errMsg ?? "").toLowerCase();
  const hasConflictWord =
    lower.includes("存在") ||
    lower.includes("占用") ||
    lower.includes("唯一") ||
    lower.includes("重复") ||
    lower.includes("duplicate") ||
    lower.includes("unique") ||
    lower.includes("conflict");
  const hasCodeSubject =
    lower.includes("code") ||
    lower.includes("剧本代码") ||
    lower.includes("代码") ||
    lower.includes("标识") ||
    lower.includes("编码");
  return (
    (hasCodeSubject && hasConflictWord) ||
    lower.includes("uq_playbooks_owner_code")
  );
}
