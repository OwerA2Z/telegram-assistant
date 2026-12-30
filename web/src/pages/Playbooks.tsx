import { useEffect, useMemo, useRef, useState } from "react";
import { Link } from "react-router-dom";
import {
  Alert,
  Badge,
  Button,
  Card,
  Checkbox,
  Col,
  Collapse,
  Descriptions,
  Drawer,
  Dropdown,
  Form,
  Input,
  InputNumber,
  Modal,
  Popconfirm,
  Progress,
  Radio,
  Row,
  Segmented,
  Select,
  Space,
  Statistic,
  Switch,
  Table,
  Tabs,
  Tag,
  Timeline,
  Tooltip,
  Typography,
  message,
} from "antd";
import type { MenuProps } from "antd";
import {
  ApartmentOutlined,
  AppstoreAddOutlined,
  ArrowDownOutlined,
  ArrowUpOutlined,
  CalendarOutlined,
  CheckCircleOutlined,
  ClockCircleOutlined,
  CodeOutlined,
  CopyOutlined,
  DeleteOutlined,
  DownloadOutlined,
  EditOutlined,
  EllipsisOutlined,
  HistoryOutlined,
  PauseCircleOutlined,
  PlayCircleOutlined,
  PlusOutlined,
  SearchOutlined,
  StopOutlined,
  ToolOutlined,
  UploadOutlined,
  WarningOutlined,
} from "@ant-design/icons";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import dayjs from "dayjs";
import { BatchCountdown } from "../components/BatchCountdown";
import { extractApiErrorMessage, type ApiBusinessError } from "../api/client";
import {
  cancelManualBatch,
  cancelPlaybookRun,
  clearPlaybookQuotaCooldown,
  createPlaybook,
  deletePlaybook,
  fetchManualBatches,
  fetchPlaybookRunDetail,
  fetchPlaybookRuns,
  fetchPlaybooks,
  pausePlaybook,
  resumePlaybook,
  runPlaybookNow,
  testPlaybookRegex,
  updatePlaybook,
  type Playbook,
  type PlaybookCapacityCheck,
  type PlaybookManualBatch,
  type PlaybookQuotaStatus,
  type PlaybookRoleConfig,
  type PlaybookRun,
  type PlaybookStep,
  type RunPlaybookNowOptions,
  type TestRegexResult,
} from "../api/playbooks";
import {
  fetchOutputTemplates,
  type OutputTemplate,
  type OutputTemplateMountPoint,
  type PlaybookOutputTemplateMount,
} from "../api/outputTemplates";
import {
  exportCommandSet,
  importCommandSet,
  type CommandSetConflictMode,
  type CommandSetDiffItem,
  type CommandSetImportResult,
} from "../api/commandSets";
import { fetchAccounts, type Account } from "../api/accounts";
import { fetchAllTaskSets, type TaskSetSummary } from "../api/taskSets";
import { GroupSelect } from "../components/GroupSelect";
import { OutputTemplateManagerModal } from "../components/OutputTemplateManagerModal";
import { PageHeader } from "../components/PageHeader";
import {
  MANUAL_BATCH_STATUS_LABELS,
  OUTPUT_TEMPLATE_MOUNT_LABELS,
  OUTPUT_TEMPLATE_TYPE_LABELS,
  getDisplayMeta,
} from "../utils/displayLabels";
import {
  PlaybookScheduleEditor,
  formatPlaybookScheduleSummary,
  formatQuotaRuleSummary,
  validateScheduleQuotaValue,
  type ScheduleQuotaValue,
} from "../components/PlaybookScheduleEditor";
import { formatIsoInTimeZone } from "../utils/timezone";
import {
  PlaybookStepEditor,
  checkStepsLossless,
  type StepRoleMeta,
} from "../components/PlaybookStepEditor";
import { PlaybookCreateWizard } from "../components/PlaybookCreateWizard";
import {
  DEFAULT_HUMAN_VERIFY_KEYWORDS,
  buildClonedPlaybookDraft,
  buildInitialWizardDraft,
  canVarsBeRows,
  collectAvailableAccountTags,
  estimateRoleAccounts,
  isCodeConflictError,
  validateRolesList,
  validateStepsAgainstRoles,
  type PlaybookDraft,
  type RoleRowForm,
} from "../utils/playbookCreateHelpers";

type VarValueType = "string" | "number" | "boolean" | "null";

type VarRowItem = {
  key: string;
  valueType: VarValueType;
  value: string;
};

type RunVarRowItem = {
  key: string;
  valueType: VarValueType | "json";
  value: string;
  initialValue: string;
  initialType: VarValueType | "json";
  dirty: boolean;
};

const VAR_TYPE_OPTIONS: { label: string; value: VarValueType }[] = [
  { label: "字符串", value: "string" },
  { label: "数字", value: "number" },
  { label: "布尔", value: "boolean" },
  { label: "空值", value: "null" },
];

const IMPORT_CONFLICT_MODE_LABELS: Record<CommandSetConflictMode, string> = {
  preserve: "保留本地配置（推荐）",
  skip: "仅导入新增项（跳过全部已有）",
  overwrite: "全量覆盖已有配置（备份恢复）",
};

const PRESERVED_FIELD_LABELS: Record<string, string> = {
  all_task_config: "保留全部定时任务配置",
  all_playbook_config: "保留全部协同剧本配置",
  name: "剧本名称",
  schedule: "定时触发与连跑配置",
  roles: "已有角色与账号绑定",
  group_bot: "目标群组与 Bot 标识",
  is_active: "启停开关",
  quota: "周期配额规则",
  vars: "本地已配变量值",
  lock_policy: "独占锁与风控策略",
  output_template_mounts: "共用输出模板挂载",
};

const RUN_VAR_TYPE_OPTIONS: { label: string; value: VarValueType | "json" }[] = [
  ...VAR_TYPE_OPTIONS,
  { label: "JSON", value: "json" },
];

const runStatusColor: Record<string, string> = {
  pending: "default",
  locking: "processing",
  running: "processing",
  waiting: "cyan",
  cleaning: "orange",
  completed: "green",
  failed: "red",
  cancelled: "volcano",
  human_paused: "magenta",
  quota_exhausted: "orange",
};

const runStatusLabel: Record<string, string> = {
  pending: "排队中",
  locking: "申请锁",
  running: "执行中",
  waiting: "等待回复",
  cleaning: "清理中",
  completed: "已完成",
  failed: "失败",
  cancelled: "已中止",
  human_paused: "人工暂停",
  quota_exhausted: "次数已满",
};

const stepStatusColor: Record<string, string> = {
  running: "blue",
  success: "green",
  failed: "red",
  timeout: "orange",
  human_paused: "magenta",
  quota_exhausted: "orange",
  skipped: "default",
};

const stepStatusLabel: Record<string, string> = {
  running: "执行中",
  success: "成功",
  failed: "失败",
  timeout: "超时",
  human_paused: "人工暂停",
  quota_exhausted: "次数已满",
  skipped: "已跳过",
};

const stepTypeLabel: Record<string, string> = {
  send_command: "发送命令",
  wait: "等待",
  map_var: "变量映射",
  assign_targets: "动态分兵",
  bind_group: "动态路由",
  solve_permutation: "排列推理",
  loop: "循环",
};

const scheduleSkipLabel: Record<string, string> = {
  skipped_quota: "配额已满跳过",
  skipped_running: "运行中防重入",
  skipped_window: "非活跃窗口跳过",
  skipped_rate_limit: "限流容量拦截",
  skipped_selector: "任务集合异常跳过",
  skipped_maintenance: "维护中跳过",
  invalid_config: "触发配置无效",
  expired: "一次性已过期",
  trigger_error: "定时触发异常",
};

const DEFAULT_SCHEDULE_QUOTA: ScheduleQuotaValue = {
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

function formatRunDuration(startedAt?: string | null, completedAt?: string | null): string {
  if (!startedAt || !completedAt) return "-";
  const diffSec = Math.max(0, dayjs(completedAt).diff(dayjs(startedAt), "second"));
  if (diffSec < 60) return `${diffSec} 秒`;
  const mins = Math.floor(diffSec / 60);
  const secs = diffSec % 60;
  return secs > 0 ? `${mins} 分 ${secs} 秒` : `${mins} 分钟`;
}

function detectVarType(value: unknown): VarValueType | "json" {
  if (value === null || value === undefined) return "null";
  if (typeof value === "boolean") return "boolean";
  if (typeof value === "number" && Number.isFinite(value)) return "number";
  if (typeof value === "string") return "string";
  return "json";
}

function formatTypedVarValue(value: unknown, vtype: VarValueType | "json"): string {
  if (vtype === "null") return "";
  if (vtype === "boolean") return value ? "true" : "false";
  if (vtype === "number") return String(value);
  if (vtype === "string") return String(value ?? "");
  return JSON.stringify(value);
}

function parseTypedVarValue(key: string, vtype: VarValueType | "json", raw: string): unknown {
  if (vtype === "null") return null;
  if (vtype === "boolean") {
    if (raw === "true") return true;
    if (raw === "false") return false;
    throw new Error(`变量 "${key}" 的布尔值必须为 true 或 false`);
  }
  if (vtype === "number") {
    const trimmed = raw.trim();
    if (trimmed === "") {
      throw new Error(`变量 "${key}" 的数字值不能为空`);
    }
    const num = Number(trimmed);
    if (!Number.isFinite(num)) {
      throw new Error(`变量 "${key}" 的数字值 "${raw}" 无效`);
    }
    return num;
  }
  if (vtype === "json") {
    try {
      return JSON.parse(raw);
    } catch (err) {
      throw new Error(`变量 "${key}" 的 JSON 格式错误：${(err as Error).message}`);
    }
  }
  return raw;
}

function varsObjectToRows(vars: Record<string, unknown>): VarRowItem[] {
  return Object.entries(vars).map(([key, value]) => {
    const detected = detectVarType(value);
    const valueType: VarValueType = detected === "json" ? "string" : detected;
    return {
      key,
      valueType,
      value: formatTypedVarValue(value, valueType),
    };
  });
}

function rowsToVarsObject(rows: VarRowItem[]): Record<string, unknown> {
  const out: Record<string, unknown> = {};
  for (const row of rows) {
    const k = row.key.trim();
    if (!k) continue;
    out[k] = parseTypedVarValue(k, row.valueType, row.value);
  }
  return out;
}

function varsObjectToRunRows(
  baseVars: Record<string, unknown>,
  overrideVars?: Record<string, unknown>
): RunVarRowItem[] {
  const keys = Array.from(
    new Set([...Object.keys(baseVars ?? {}), ...Object.keys(overrideVars ?? {})])
  );
  return keys.map((key) => {
    const hasOverride =
      overrideVars !== undefined && Object.prototype.hasOwnProperty.call(overrideVars, key);
    const baseVal = baseVars?.[key];
    const baseType = detectVarType(baseVal);
    const initialValue = formatTypedVarValue(baseVal, baseType);
    if (hasOverride) {
      const ovVal = overrideVars[key];
      const ovType = detectVarType(ovVal);
      const ovStr = formatTypedVarValue(ovVal, ovType);
      return {
        key,
        valueType: ovType,
        value: ovStr,
        initialValue,
        initialType: baseType,
        dirty: true,
      };
    }
    return {
      key,
      valueType: baseType,
      value: initialValue,
      initialValue,
      initialType: baseType,
      dirty: false,
    };
  });
}

function buildDirtyRunVarsOverride(
  rows: RunVarRowItem[]
): Record<string, unknown> | undefined {
  const out: Record<string, unknown> = {};
  for (const row of rows) {
    if (!row.dirty) continue;
    const k = row.key.trim();
    if (!k) continue;
    out[k] = parseTypedVarValue(k, row.valueType, row.value);
  }
  return Object.keys(out).length > 0 ? out : undefined;
}

function isAllRateLimitDisabled(
  cap: PlaybookCapacityCheck | null | undefined
): boolean {
  if (!cap) return false;
  if (cap.rate_limit_enabled === false) return true;
  return (
    cap.group_rate_limit <= 0 &&
    cap.global_rate_limit <= 0 &&
    cap.account_rate_limit <= 0
  );
}

function formatRateLimit(limit: number): string {
  return limit <= 0 ? "不限" : String(limit);
}

function isStaticUnknownOnlyTaskSet(
  record: Playbook | null,
  cap: PlaybookCapacityCheck | null | undefined
): boolean {
  if (!record || !cap) return false;
  if (isAllRateLimitDisabled(cap)) return false;
  const hasTaskSetRole = Object.values(record.roles ?? {}).some(
    (r) => r?.selector?.mode === "by_task_set"
  );
  if (!hasTaskSetRole) return false;
  if (!cap.count_unknown_roles || cap.count_unknown_roles.length === 0) return false;
  const grpPeak = cap.estimated_peak_group_messages;
  const accPeak = cap.estimated_peak_account_messages;
  const grpExceeded =
    grpPeak != null &&
    ((cap.group_rate_limit > 0 && grpPeak > cap.group_rate_limit) ||
      (cap.global_rate_limit > 0 && grpPeak > cap.global_rate_limit));
  const accExceeded =
    accPeak != null && cap.account_rate_limit > 0 && accPeak > cap.account_rate_limit;
  return !grpExceeded && !accExceeded;
}

function formatSchedulerSyncErrors(rawErrors: unknown): string[] {
  if (Array.isArray(rawErrors)) {
    return rawErrors.map((item) => String(item).trim()).filter(Boolean);
  }
  if (rawErrors && typeof rawErrors === "object") {
    // 后端 CommandSetSchedulerSyncError.errors 为 dict[int, str]，JSON 序列化后为 { [taskId]: reason }
    return Object.entries(rawErrors as Record<string, unknown>)
      .map(([taskId, reason]) => {
        const cleanReason = String(reason ?? "").trim();
        return cleanReason ? `任务 #${taskId}：${cleanReason}` : `任务 #${taskId}：调度对账失败`;
      })
      .filter(Boolean);
  }
  return [];
}

export function Playbooks() {
  const qc = useQueryClient();
  const [editOpen, setEditOpen] = useState(false);
  const [editRecord, setEditRecord] = useState<Playbook | null>(null);
  const [editActiveTab, setEditActiveTab] = useState<string>("basic");
  const [formErrorMsg, setFormErrorMsg] = useState<string | null>(null);
  const [expertDraftBanner, setExpertDraftBanner] = useState<string | null>(null);
  const [editHighlightStepIndex, setEditHighlightStepIndex] = useState<number | null>(null);
  const [cleanupHighlightStepIndex, setCleanupHighlightStepIndex] = useState<number | null>(null);
  const [wizardOpen, setWizardOpen] = useState(false);
  const [wizardInitialDraft, setWizardInitialDraft] = useState<PlaybookDraft | null>(null);
  const [wizardSubmitError, setWizardSubmitError] = useState<string | null>(null);
  const [wizardSubmitErrorSeq, setWizardSubmitErrorSeq] = useState(0);
  // 编辑/新建弹窗会话序号：用于隔离提交中慢响应，杜绝迟到回包污染或误关新开草稿（CR-04）
  const editorSessionRef = useRef(0);
  const [form] = Form.useForm();
  const watchedRoles = Form.useWatch("roles_list", form) as RoleRowForm[] | undefined;

  // 列表搜索与多维筛选
  const [searchText, setSearchText] = useState("");
  const [triggerFilter, setTriggerFilter] = useState<"all" | "manual" | "scheduled">("all");
  const [activeFilter, setActiveFilter] = useState<"all" | "active" | "paused">("all");
  const [quotaFilter, setQuotaFilter] = useState<"all" | "enabled" | "exhausted">("all");

  // 定时与周期配额编辑状态（独立于后台轮询，打开弹窗期间绝不被覆盖）
  const [scheduleQuota, setScheduleQuota] = useState<ScheduleQuotaValue>(DEFAULT_SCHEDULE_QUOTA);

  // 变量键值行 / JSON 双模编辑状态（独立于列表查询，绝不被后台轮询覆盖）
  const [varsMode, setVarsMode] = useState<"form" | "json">("form");
  const [varsRows, setVarsRows] = useState<VarRowItem[]>([]);
  const [varsJsonText, setVarsJsonText] = useState("{}");
  const [varsLockedReason, setVarsLockedReason] = useState<string | null>(null);

  // 主步骤流 / 清理步骤：可视化表单与高级 JSON 双向无损状态
  const [stepsMode, setStepsMode] = useState<"form" | "json">("form");
  const [stepsValue, setStepsValue] = useState<PlaybookStep[]>([]);
  const [stepsJsonText, setStepsJsonText] = useState("[]");
  const [stepsLockedReason, setStepsLockedReason] = useState<string | null>(null);

  const [cleanupMode, setCleanupMode] = useState<"form" | "json">("form");
  const [cleanupValue, setCleanupValue] = useState<PlaybookStep[]>([]);
  const [cleanupJsonText, setCleanupJsonText] = useState("[]");
  const [cleanupLockedReason, setCleanupLockedReason] = useState<string | null>(null);

  // 执行参数、手动循环配置、周期配额与容量告警统一确认弹窗（D4 / D5 / D02）
  const [runModalRecord, setRunModalRecord] = useState<Playbook | null>(null);
  const [runModalVars, setRunModalVars] = useState<RunVarRowItem[]>([]);
  const [runModalCapacity, setRunModalCapacity] = useState<PlaybookCapacityCheck | null>(null);
  const [runModalBlockedMsg, setRunModalBlockedMsg] = useState<string | null>(null);
  const [forceIgnoreRateLimit, setForceIgnoreRateLimit] = useState(false);
  const [runModalQuotaStatus, setRunModalQuotaStatus] = useState<PlaybookQuotaStatus | null>(null);
  const [runModalQuotaMsg, setRunModalQuotaMsg] = useState<string | null>(null);
  const [forceIgnoreQuota, setForceIgnoreQuota] = useState(false);
  const [runLoopCount, setRunLoopCount] = useState<number>(1);
  const [runIntervalValue, setRunIntervalValue] = useState<number>(60);
  const [runIntervalUnit, setRunIntervalUnit] = useState<"seconds" | "minutes">("seconds");
  const [runContinueOnError, setRunContinueOnError] = useState<boolean>(false);

  // 共用输出模板管理与剧本级挂载草稿（独立于主步骤流 steps_json，不破坏可视化无损编辑）
  const [tplModalOpen, setTplModalOpen] = useState(false);
  const [outputTemplateMounts, setOutputTemplateMounts] = useState<
    PlaybookOutputTemplateMount[]
  >([]);
  const [selectedAddTplId, setSelectedAddTplId] = useState<number | undefined>(undefined);

  // 正则测试器弹窗
  const [regexOpen, setRegexOpen] = useState(false);
  const [regexForm] = Form.useForm();
  const [regexResult, setRegexResult] = useState<TestRegexResult | null>(null);

  // 命令集 JSON 导入/导出弹窗
  const [importOpen, setImportOpen] = useState(false);
  const [importJsonText, setImportJsonText] = useState("");
  const [importConflictMode, setImportConflictMode] =
    useState<CommandSetConflictMode>("preserve");
  const [importPreview, setImportPreview] = useState<CommandSetImportResult | null>(null);
  const [importError, setImportError] = useState<{
    title: string;
    detail: string;
    savedSummary?: string;
    items?: string[];
    recoveryHint?: string;
  } | null>(null);
  const [pendingImport, setPendingImport] = useState<{
    dryRun: boolean;
    requestSeq: number;
  } | null>(null);
  // 弹窗会话版本、输入文本版本与请求序号，用于隔离迟到响应，避免覆盖新输入或新弹窗状态（CR-C06）
  const importSessionRef = useRef(0);
  const importInputRevisionRef = useRef(0);
  const importRequestSeqRef = useRef(0);
  const [exportOpen, setExportOpen] = useState(false);
  const [exportJsonText, setExportJsonText] = useState("");

  // 运行时间线抽屉
  const [runsDrawerOpen, setRunsDrawerOpen] = useState(false);
  const [filterPlaybookId, setFilterPlaybookId] = useState<number | undefined>(undefined);
  const [selectedRunId, setSelectedRunId] = useState<number | null>(null);
  const [clearCooldownConfirmId, setClearCooldownConfirmId] = useState<number | null>(null);

  // CR-C05 / R-RES-02：包含新建向导、编辑弹窗、importOpen、regexOpen 与清除冷却确认气泡在内的全部交互期间均暂停后台轮询
  const anyModalOpen =
    wizardOpen ||
    editOpen ||
    Boolean(runModalRecord) ||
    tplModalOpen ||
    importOpen ||
    regexOpen ||
    clearCooldownConfirmId !== null;

  const { data: playbooksData, isLoading } = useQuery({
    queryKey: ["playbooks"],
    queryFn: () => fetchPlaybooks(0, 200),
    refetchInterval: anyModalOpen ? false : 3_000,
  });

  const { data: outputTemplatesData } = useQuery({
    queryKey: ["output-templates"],
    queryFn: fetchOutputTemplates,
    enabled: editOpen || tplModalOpen,
  });

  const { data: accountsData } = useQuery({
    queryKey: ["accounts", "playbook-selectors"],
    queryFn: () => fetchAccounts(0, 200),
  });

  const {
    data: taskSetsData,
    isLoading: taskSetsLoading,
    isError: taskSetsError,
    isSuccess: taskSetsLoaded,
    refetch: refetchTaskSets,
  } = useQuery({
    queryKey: ["task-sets-all"],
    queryFn: fetchAllTaskSets,
  });

  const { data: runsData, isLoading: runsLoading } = useQuery({
    queryKey: ["playbook-runs", filterPlaybookId],
    queryFn: () => fetchPlaybookRuns({ playbook_id: filterPlaybookId, limit: 50 }),
    enabled: runsDrawerOpen,
    refetchInterval: runsDrawerOpen ? 3000 : false,
  });

  const { data: manualBatchesData, isLoading: manualBatchesLoading } = useQuery({
    queryKey: ["playbook-manual-batches", filterPlaybookId],
    queryFn: () => fetchManualBatches({ playbook_id: filterPlaybookId, limit: 20 }),
    enabled: runsDrawerOpen,
    refetchInterval: runsDrawerOpen ? 3000 : false,
  });

  const { data: runDetail } = useQuery({
    queryKey: ["playbook-run-detail", selectedRunId],
    queryFn: () => fetchPlaybookRunDetail(selectedRunId!),
    enabled: runsDrawerOpen && selectedRunId !== null,
    refetchInterval: runsDrawerOpen && selectedRunId !== null ? 3000 : false,
  });

  const allOutputTemplates: OutputTemplate[] = outputTemplatesData?.items ?? [];
  const outputTemplateMap = useMemo(
    () => new Map<number, OutputTemplate>(allOutputTemplates.map((t) => [t.id, t])),
    [allOutputTemplates]
  );

  const allAccounts: Account[] = accountsData?.items ?? [];
  const accountsTotal: number = accountsData?.total ?? allAccounts.length;
  const availableAccountTags = useMemo(
    () => collectAvailableAccountTags(allAccounts),
    [allAccounts]
  );
  const allTaskSets: TaskSetSummary[] = taskSetsData ?? [];
  const taskSetMap = useMemo(
    () => new Map<number, TaskSetSummary>(allTaskSets.map((ts) => [ts.id, ts])),
    [allTaskSets]
  );
  const currentRoleNames: string[] = (watchedRoles ?? [])
    .map((r) => (r?.role_name || "").trim())
    .filter(Boolean);
  const currentRoleMetaMap = useMemo(() => {
    const map: Record<string, StepRoleMeta> = {};
    for (const r of watchedRoles ?? []) {
      const name = (r?.role_name || "").trim();
      if (!name) continue;
      map[name] = {
        limit: r.limit,
        minCount: r.min_count,
        mode: r.mode,
        accountCount: r.account_ids?.length,
      };
    }
    return map;
  }, [watchedRoles]);
  const currentVarKeys = useMemo(() => {
    if (varsMode === "form") {
      return varsRows.map((r) => r.key.trim()).filter(Boolean);
    }
    try {
      const parsed = JSON.parse(varsJsonText || "{}");
      if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
        return Object.keys(parsed);
      }
    } catch {
      // ignore invalid transient json
    }
    return [];
  }, [varsMode, varsRows, varsJsonText]);

  const createMut = useMutation({
    mutationFn: ({
      payload,
    }: {
      payload: Record<string, unknown>;
      sessionId: number;
      source: "wizard" | "expert";
    }) => createPlaybook(payload),
    onSuccess: (_data, variables) => {
      message.success("协同剧本创建成功");
      qc.invalidateQueries({ queryKey: ["playbooks"] });
      if (variables.sessionId !== editorSessionRef.current) return;
      editorSessionRef.current += 1;
      setWizardOpen(false);
      setWizardInitialDraft(null);
      setWizardSubmitError(null);
      setEditOpen(false);
      setEditRecord(null);
      setFormErrorMsg(null);
      setExpertDraftBanner(null);
      setEditHighlightStepIndex(null);
      setCleanupHighlightStepIndex(null);
      form.resetFields();
    },
    onError: (err: Error, variables) => {
      const msg = extractApiErrorMessage(err, "创建剧本失败");
      message.error(msg);
      if (variables.sessionId !== editorSessionRef.current) return;
      if (variables.source === "wizard") {
        setWizardSubmitError(msg);
        setWizardSubmitErrorSeq((prev) => prev + 1);
      } else {
        setFormErrorMsg(msg);
        if (isCodeConflictError(msg)) {
          setEditActiveTab("basic");
          form.setFields([{ name: "code", errors: [msg] }]);
        }
      }
    },
  });

  const updateMut = useMutation({
    mutationFn: ({
      id,
      payload,
    }: {
      id: number;
      payload: Record<string, unknown>;
      sessionId: number;
    }) => updatePlaybook(id, payload),
    onSuccess: (_data, variables) => {
      message.success("协同剧本更新成功");
      qc.invalidateQueries({ queryKey: ["playbooks"] });
      if (variables.sessionId !== editorSessionRef.current) return;
      editorSessionRef.current += 1;
      setEditOpen(false);
      setEditRecord(null);
      setFormErrorMsg(null);
      setExpertDraftBanner(null);
      setEditHighlightStepIndex(null);
      setCleanupHighlightStepIndex(null);
      form.resetFields();
    },
    onError: (err: Error, variables) => {
      const msg = extractApiErrorMessage(err, "更新剧本失败");
      message.error(msg);
      if (variables.sessionId !== editorSessionRef.current) return;
      setFormErrorMsg(msg);
      if (isCodeConflictError(msg)) {
        setEditActiveTab("basic");
        form.setFields([{ name: "code", errors: [msg] }]);
      }
    },
  });

  const deleteMut = useMutation({
    mutationFn: (id: number) => deletePlaybook(id),
    onSuccess: () => {
      message.success("剧本已删除");
      qc.invalidateQueries({ queryKey: ["playbooks"] });
    },
    onError: (err: Error) => message.error(err.message || "删除剧本失败"),
  });

  const runNowMut = useMutation({
    mutationFn: ({
      record,
      vars,
      ignoreRateLimitCheck,
      ignoreQuotaCheck,
      loopOptions,
    }: {
      record: Playbook;
      vars?: Record<string, unknown>;
      ignoreRateLimitCheck?: boolean;
      ignoreQuotaCheck?: boolean;
      loopOptions?: RunPlaybookNowOptions;
    }) =>
      runPlaybookNow(
        record.id,
        vars,
        ignoreRateLimitCheck,
        ignoreQuotaCheck,
        loopOptions
      ),
    onSuccess: (res, variables) => {
      if (res.batch_id) {
        message.success(
          `已启动手动循环执行（共 ${res.total_rounds} 轮，轮间间隔 ${res.interval_seconds} 秒，首轮运行 #${res.run_id}）`
        );
      } else {
        message.success(`剧本已启动（运行 #${res.run_id}）`);
      }
      setRunModalRecord(null);
      setRunModalBlockedMsg(null);
      setForceIgnoreRateLimit(false);
      setRunModalQuotaStatus(null);
      setRunModalQuotaMsg(null);
      setForceIgnoreQuota(false);
      setFilterPlaybookId(variables.record.id);
      setSelectedRunId(res.run_id);
      setRunsDrawerOpen(true);
      qc.invalidateQueries({ queryKey: ["playbooks"] });
      qc.invalidateQueries({ queryKey: ["playbook-runs"] });
      qc.invalidateQueries({ queryKey: ["playbook-manual-batches"] });
    },
    onError: (err: ApiBusinessError, variables) => {
      const respData = err.responseData as
        | {
            rate_limit_blocked?: boolean;
            capacity_check?: PlaybookCapacityCheck;
            quota_blocked?: boolean;
            quota_status?: PlaybookQuotaStatus;
            already_running?: boolean;
            active_run_id?: number;
            active_batch_id?: number;
          }
        | undefined;
      if (respData?.already_running) {
        message.warning(err.message || "该剧本当前已有正在执行的实例或循环批次");
        setFilterPlaybookId(variables.record.id);
        if (respData.active_run_id) {
          setSelectedRunId(respData.active_run_id);
        }
        setRunsDrawerOpen(true);
        qc.invalidateQueries({ queryKey: ["playbooks"] });
        qc.invalidateQueries({ queryKey: ["playbook-manual-batches"] });
        return;
      }
      if (respData?.quota_blocked) {
        setRunModalRecord(variables.record);
        setRunModalVars((prev) =>
          runModalRecord?.id === variables.record.id && prev.length > 0
            ? prev
            : varsObjectToRunRows(variables.record.vars ?? {}, variables.vars)
        );
        setRunModalQuotaStatus(respData.quota_status ?? variables.record.quota_status ?? null);
        setRunModalQuotaMsg(err.message || "该剧本已达到周期配额上限");
        setForceIgnoreQuota(false);
        qc.invalidateQueries({ queryKey: ["playbooks"] });
        return;
      }
      if (respData?.rate_limit_blocked) {
        // 后端实查 DB 后触发容量阻断 -> 打开/更新确认弹窗供人工显式勾选强制放行，并无损保留变量与改值标记
        setRunModalRecord(variables.record);
        setRunModalVars((prev) =>
          runModalRecord?.id === variables.record.id && prev.length > 0
            ? prev
            : varsObjectToRunRows(variables.record.vars ?? {}, variables.vars)
        );
        setRunModalCapacity(
          respData.capacity_check ?? variables.record.capacity_check ?? null
        );
        setRunModalBlockedMsg(err.message || "限流容量预检未通过");
        setForceIgnoreRateLimit(false);
        return;
      }
      message.error(err.message || "启动剧本失败");
    },
  });

  const pauseMut = useMutation({
    mutationFn: (id: number) => pausePlaybook(id),
    onSuccess: () => qc.invalidateQueries({ queryKey: ["playbooks"] }),
  });

  const resumeMut = useMutation({
    mutationFn: (id: number) => resumePlaybook(id),
    onSuccess: () => qc.invalidateQueries({ queryKey: ["playbooks"] }),
  });

  const clearCooldownMut = useMutation({
    mutationFn: ({ id, accountId }: { id: number; accountId?: number }) =>
      clearPlaybookQuotaCooldown(id, accountId),
    onSuccess: (res, variables) => {
      message.success(res.message || "已清除次数已满冷却");
      qc.invalidateQueries({ queryKey: ["playbooks"] });
      if (runModalRecord && runModalRecord.id === variables.id) {
        const updatedPb = res.data?.playbook;
        const nextQs = updatedPb?.quota_status ?? null;
        setRunModalRecord(updatedPb ?? runModalRecord);
        setRunModalQuotaStatus(nextQs);
        if (nextQs?.is_exhausted) {
          if (nextQs.external_cooldown_active) {
            const tz = nextQs.timezone || defaultAppTimezone;
            const untilTxt = nextQs.cooldown_until
              ? formatIsoInTimeZone(nextQs.cooldown_until, tz, "MM-DD HH:mm")
              : "次日零点";
            setRunModalQuotaMsg(
              `该剧本当前处于 Bot 次数已满冷却期（预计 ${untilTxt} 重置）${nextQs.cooldown_reason ? `：${nextQs.cooldown_reason}` : ""}`
            );
          } else {
            const periodText = nextQs.quota_period === "daily" ? "今日" : "本周";
            setRunModalQuotaMsg(
              `该剧本${periodText}已执行 ${nextQs.used_count}/${nextQs.quota_max_runs} 次，已达到周期配额上限。`
            );
          }
        } else {
          setRunModalQuotaMsg(null);
          setForceIgnoreQuota(false);
        }
      }
    },
    onError: (err: Error) => message.error(err.message || "清除冷却失败"),
  });

  const cancelRunMut = useMutation({
    mutationFn: (runId: number) => cancelPlaybookRun(runId),
    onSuccess: (res) => {
      message.success(res.message || "运行已中止并解锁");
      qc.invalidateQueries({ queryKey: ["playbooks"] });
      qc.invalidateQueries({ queryKey: ["playbook-runs"] });
      qc.invalidateQueries({ queryKey: ["playbook-manual-batches"] });
      qc.invalidateQueries({ queryKey: ["playbook-run-detail"] });
      qc.invalidateQueries({ queryKey: ["accounts"] });
    },
    onError: (err: Error) => message.error(err.message || "中止运行失败"),
  });

  const cancelBatchMut = useMutation({
    mutationFn: (batchId: number) => cancelManualBatch(batchId),
    onSuccess: (res) => {
      message.success(res.message || "手动循环批次已停止");
      qc.invalidateQueries({ queryKey: ["playbooks"] });
      qc.invalidateQueries({ queryKey: ["playbook-runs"] });
      qc.invalidateQueries({ queryKey: ["playbook-manual-batches"] });
      qc.invalidateQueries({ queryKey: ["accounts"] });
    },
    onError: (err: Error) => message.error(err.message || "停止循环批次失败"),
  });

  const regexMut = useMutation({
    mutationFn: testPlaybookRegex,
    onSuccess: (res) => setRegexResult(res),
    onError: (err: Error) => message.error(err.message || "正则测试失败"),
  });

  type ImportMutationVars = {
    bundle: Record<string, unknown>;
    dryRun: boolean;
    conflictMode: CommandSetConflictMode;
    sessionId: number;
    inputRevision: number;
    requestSeq: number;
  };

  const isCurrentImportContext = (vars: ImportMutationVars) =>
    importSessionRef.current === vars.sessionId &&
    importInputRevisionRef.current === vars.inputRevision &&
    importRequestSeqRef.current === vars.requestSeq;

  const importMut = useMutation({
    mutationFn: ({ bundle, dryRun, conflictMode }: ImportMutationVars) =>
      importCommandSet(bundle, dryRun, conflictMode),
    onSuccess: (res, variables) => {
      const isCurrent = isCurrentImportContext(variables);
      if (res.dry_run) {
        if (!isCurrent) return;
        setImportError(null);
        setImportPreview(res);
        message.success("校验通过，请核对下方变更预览后确认导入");
        return;
      }

      // 正式导入已真实落库：无论弹窗是否已关闭或输入已修改，都必须刷新列表缓存并给出明确反馈
      qc.invalidateQueries({ queryKey: ["playbooks"] });
      qc.invalidateQueries({ queryKey: ["tasks"] });
      const baseSummary = `任务 +${res.tasks_created} / 更新 ${res.tasks_updated} / 跳过 ${res.tasks_skipped ?? 0}，剧本 +${res.playbooks_created} / 更新 ${res.playbooks_updated} / 跳过 ${res.playbooks_skipped ?? 0}`;
      const preserveSuffix =
        res.conflict_mode === "preserve" && res.playbooks_updated > 0
          ? "（已保留本地定时与账号配置）"
          : "";
      const summaryText = `${baseSummary}${preserveSuffix}`;

      if (!isCurrent) {
        message.success(`先前提交的命令集导入已完成：${summaryText}`);
        return;
      }

      setImportError(null);
      setImportPreview(null);
      setImportConflictMode("preserve");
      setImportOpen(false);
      importSessionRef.current += 1;
      message.success(`导入成功：${summaryText}`);
    },
    onError: (err: ApiBusinessError, variables) => {
      const respData = err.responseData as
        | {
            result?: Partial<CommandSetImportResult>;
            scheduler_sync_failed?: boolean;
            errors?: unknown;
            recovery_hint?: unknown;
          }
        | undefined;
      const isSchedulerSyncFailed = Boolean(respData?.scheduler_sync_failed);
      const title = isSchedulerSyncFailed
        ? "命令集已保存，但调度同步部分失败"
        : variables.dryRun
          ? "命令集校验预览失败"
          : "命令集导入失败";
      const detail = extractApiErrorMessage(err, title);
      const items = formatSchedulerSyncErrors(respData?.errors);
      const recoveryHint =
        typeof respData?.recovery_hint === "string" && respData.recovery_hint.trim()
          ? respData.recovery_hint.trim()
          : undefined;
      const savedResult = respData?.result;
      const savedSummary =
        isSchedulerSyncFailed &&
        savedResult &&
        typeof savedResult.tasks_created === "number" &&
        typeof savedResult.tasks_updated === "number" &&
        typeof savedResult.playbooks_created === "number" &&
        typeof savedResult.playbooks_updated === "number"
          ? `配置已写入数据库（任务 +${savedResult.tasks_created} / 更新 ${savedResult.tasks_updated} / 跳过 ${savedResult.tasks_skipped ?? 0}，剧本 +${savedResult.playbooks_created} / 更新 ${savedResult.playbooks_updated} / 跳过 ${savedResult.playbooks_skipped ?? 0}），以下任务调度对账失败：`
          : undefined;

      if (isSchedulerSyncFailed) {
        // 调度同步失败前配置已提交入库，必须刷新列表缓存
        qc.invalidateQueries({ queryKey: ["playbooks"] });
        qc.invalidateQueries({ queryKey: ["tasks"] });
      }

      if (!isCurrentImportContext(variables)) {
        // 迟到失败仅对已落库的调度对账失败做全局提示，绝不污染当前弹窗或新输入
        if (isSchedulerSyncFailed) {
          message.warning(`先前提交的命令集已保存，但调度同步部分失败：${detail}`);
        }
        return;
      }

      // 失败后清理陈旧预览，避免误导用户以为旧预览仍有效
      setImportPreview(null);
      setImportError({
        title,
        detail,
        savedSummary,
        items: items.length > 0 ? items : undefined,
        recoveryHint,
      });
      message.error(detail);
    },
    onSettled: (_data, _error, variables) => {
      setPendingImport((prev) => (prev?.requestSeq === variables.requestSeq ? null : prev));
    },
  });

  const openExpertModalFromDraft = (draft: PlaybookDraft) => {
    editorSessionRef.current += 1;
    setWizardOpen(false);
    setWizardSubmitError(null);
    setEditRecord(null);
    setEditActiveTab("basic");
    setFormErrorMsg(null);
    setEditHighlightStepIndex(null);
    setCleanupHighlightStepIndex(null);
    if (draft.clonedFromName && draft.requiresExpertMode) {
      setExpertDraftBanner(
        `复制自「${draft.clonedFromName}」：检测到不可无损高级配置（${(
          draft.expertLockReasons ?? []
        ).join("；")}），已自动以完整专业视图（JSON 无损锁）打开，确保字段零丢失。`
      );
    } else if (draft.clonedFromName) {
      setExpertDraftBanner(
        `已从「${draft.clonedFromName}」复制全部配置，当前处于完整专业视图新建模式。`
      );
    } else {
      setExpertDraftBanner("已从快速向导无损带入当前草稿，您可在完整专业视图中继续配置。");
    }

    form.resetFields();
    form.setFieldsValue({
      code: draft.code,
      name: draft.name,
      description: draft.description,
      group_id: draft.group_id ?? undefined,
      bot_identifier: draft.bot_identifier ?? undefined,
      is_active: draft.is_active,
      exclusive_lock: draft.exclusive_lock,
      max_lock_ttl_seconds: draft.max_lock_ttl_seconds,
      cancel_queued_conflict_tasks: draft.cancel_queued_conflict_tasks,
      normalize_dot_prefix: draft.normalize_dot_prefix,
      human_verify_keywords:
        draft.human_verify_keywords ?? [...DEFAULT_HUMAN_VERIFY_KEYWORDS],
      roles_list: draft.roles_list,
    });
    setScheduleQuota({ ...draft.scheduleQuota });

    const draftVars = draft.vars ?? {};
    setVarsJsonText(JSON.stringify(draftVars, null, 2));
    if (canVarsBeRows(draftVars)) {
      setVarsRows(varsObjectToRows(draftVars));
      setVarsMode("form");
      setVarsLockedReason(null);
    } else {
      setVarsRows([]);
      setVarsMode("json");
      setVarsLockedReason("变量包含嵌套对象或数组，已自动锁定 JSON 模式以保持无损");
    }

    const rawSteps = (draft.steps ?? []) as PlaybookStep[];
    const stepLossless = checkStepsLossless(rawSteps);
    setStepsJsonText(JSON.stringify(rawSteps, null, 2));
    if (stepLossless.ok) {
      setStepsValue(JSON.parse(JSON.stringify(rawSteps)));
      setStepsMode("form");
      setStepsLockedReason(null);
    } else {
      setStepsValue([]);
      setStepsMode("json");
      setStepsLockedReason(stepLossless.reason ?? "包含高级配置，已锁定高级 JSON 模式");
    }

    const rawCleanup = (draft.on_failure_steps ?? []) as PlaybookStep[];
    const cleanupLossless = checkStepsLossless(rawCleanup);
    setCleanupJsonText(JSON.stringify(rawCleanup, null, 2));
    if (cleanupLossless.ok) {
      setCleanupValue(JSON.parse(JSON.stringify(rawCleanup)));
      setCleanupMode("form");
      setCleanupLockedReason(null);
    } else {
      setCleanupValue([]);
      setCleanupMode("json");
      setCleanupLockedReason(cleanupLossless.reason ?? "包含高级配置，已锁定高级 JSON 模式");
    }

    setOutputTemplateMounts([...(draft.output_template_mounts ?? [])]);
    setSelectedAddTplId(undefined);
    setEditOpen(true);
  };

  const openCreateModal = () => {
    editorSessionRef.current += 1;
    const initialDraft = buildInitialWizardDraft(
      playbooksData?.items ?? [],
      "single_sequence"
    );
    setWizardSubmitError(null);
    setWizardInitialDraft(initialDraft);
    setWizardOpen(true);
  };

  const handleClonePlaybook = (record: Playbook) => {
    const existingCodes = (playbooksData?.items ?? []).map((p) => p.code);
    const clonedDraft = buildClonedPlaybookDraft(record, existingCodes);
    if (clonedDraft.requiresExpertMode) {
      openExpertModalFromDraft(clonedDraft);
      return;
    }
    editorSessionRef.current += 1;
    setWizardSubmitError(null);
    setWizardInitialDraft(clonedDraft);
    setWizardOpen(true);
  };

  const openEditModal = (record: Playbook) => {
    editorSessionRef.current += 1;
    setEditRecord(record);
    setEditActiveTab("basic");
    setFormErrorMsg(null);
    setExpertDraftBanner(null);
    setEditHighlightStepIndex(null);
    setCleanupHighlightStepIndex(null);
    const rolesList: RoleRowForm[] = Object.entries(record.roles ?? {}).map(
      ([role_name, cfg]) => ({
        role_name,
        mode: cfg.selector?.mode ?? "by_tags",
        task_set_id: cfg.selector?.task_set_id ?? undefined,
        account_ids: cfg.selector?.account_ids ?? [],
        required_tags: cfg.selector?.required_tags ?? [],
        exclude_tags: cfg.selector?.exclude_tags ?? [],
        only_active: cfg.selector?.only_active ?? true,
        only_idle: cfg.selector?.only_idle ?? true,
        limit: cfg.selector?.limit,
        selection_order: cfg.selector?.selection_order,
        min_count: cfg.min_count ?? 1,
      })
    );
    form.setFieldsValue({
      code: record.code,
      name: record.name,
      description: record.description,
      group_id: record.group_id ?? undefined,
      bot_identifier: record.bot_identifier ?? undefined,
      is_active: record.is_active,
      exclusive_lock: record.exclusive_lock,
      max_lock_ttl_seconds: record.max_lock_ttl_seconds,
      cancel_queued_conflict_tasks: record.cancel_queued_conflict_tasks,
      normalize_dot_prefix: record.normalize_dot_prefix,
      human_verify_keywords: record.human_verify_keywords ?? ["自证", "验证码", "举报机器人"],
      roles_list: rolesList,
    });
    setScheduleQuota({
      trigger_type: record.trigger_type,
      trigger_config: record.trigger_config || "{}",
      daily_window_start: record.daily_window_start ?? null,
      daily_window_end: record.daily_window_end ?? null,
      schedule_run_count: record.schedule_run_count ?? 1,
      schedule_run_interval_seconds: record.schedule_run_interval_seconds ?? 60,
      schedule_continue_on_error: Boolean(record.schedule_continue_on_error),
      quota_period: record.quota_period || "none",
      quota_max_runs: record.quota_max_runs ?? null,
      quota_reset_time: record.quota_reset_time || "00:00",
      quota_week_start_day: record.quota_week_start_day || 1,
    });

    const recVars = record.vars ?? {};
    setVarsJsonText(JSON.stringify(recVars, null, 2));
    if (canVarsBeRows(recVars)) {
      setVarsRows(varsObjectToRows(recVars));
      setVarsMode("form");
      setVarsLockedReason(null);
    } else {
      setVarsRows([]);
      setVarsMode("json");
      setVarsLockedReason("变量包含嵌套对象或数组，已自动锁定 JSON 模式以保持无损");
    }

    // 严格按后端原始步骤回显，不做任何旧默认语义改写；不可无损时自动锁定 JSON 模式
    const rawSteps = (record.steps ?? []) as PlaybookStep[];
    const stepLossless = checkStepsLossless(rawSteps);
    setStepsJsonText(JSON.stringify(rawSteps, null, 2));
    if (stepLossless.ok) {
      setStepsValue(JSON.parse(JSON.stringify(rawSteps)));
      setStepsMode("form");
      setStepsLockedReason(null);
    } else {
      setStepsValue([]);
      setStepsMode("json");
      setStepsLockedReason(stepLossless.reason ?? "包含高级配置，已锁定高级 JSON 模式");
    }

    const rawCleanup = (record.on_failure_steps ?? []) as PlaybookStep[];
    const cleanupLossless = checkStepsLossless(rawCleanup);
    setCleanupJsonText(JSON.stringify(rawCleanup, null, 2));
    if (cleanupLossless.ok) {
      setCleanupValue(JSON.parse(JSON.stringify(rawCleanup)));
      setCleanupMode("form");
      setCleanupLockedReason(null);
    } else {
      setCleanupValue([]);
      setCleanupMode("json");
      setCleanupLockedReason(cleanupLossless.reason ?? "包含高级配置，已锁定高级 JSON 模式");
    }

    setOutputTemplateMounts(
      (record.output_template_mounts ?? []).map((m) => ({
        template_id: m.template_id,
        mount_point: m.mount_point,
        enabled: m.enabled,
      }))
    );
    setSelectedAddTplId(undefined);

    setEditOpen(true);
  };

  const handleSwitchVarsMode = (nextMode: "form" | "json") => {
    if (nextMode === varsMode) return;
    if (nextMode === "json") {
      try {
        setVarsJsonText(JSON.stringify(rowsToVarsObject(varsRows), null, 2));
        setVarsMode("json");
      } catch (err) {
        message.error((err as Error).message);
      }
    } else {
      try {
        const parsed = JSON.parse(varsJsonText || "{}");
        if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
          message.error("变量 JSON 必须为对象格式");
          return;
        }
        if (!canVarsBeRows(parsed as Record<string, unknown>)) {
          const reason = "变量包含嵌套对象或数组，已锁定 JSON 模式以保持无损";
          setVarsLockedReason(reason);
          message.warning(reason);
          return;
        }
        setVarsRows(varsObjectToRows(parsed as Record<string, unknown>));
        setVarsLockedReason(null);
        setVarsMode("form");
      } catch (err) {
        message.error(`变量 JSON 语法错误：${(err as Error).message}`);
      }
    }
  };

  const handleSwitchStepsMode = (isCleanup: boolean, nextMode: "form" | "json") => {
    const curMode = isCleanup ? cleanupMode : stepsMode;
    if (nextMode === curMode) return;
    if (nextMode === "json") {
      const val = isCleanup ? cleanupValue : stepsValue;
      const text = JSON.stringify(val, null, 2);
      if (isCleanup) {
        setCleanupJsonText(text);
        setCleanupMode("json");
      } else {
        setStepsJsonText(text);
        setStepsMode("json");
      }
    } else {
      const text = isCleanup ? cleanupJsonText : stepsJsonText;
      try {
        const parsed = JSON.parse(text || "[]");
        const check = checkStepsLossless(parsed);
        if (!check.ok) {
          if (isCleanup) {
            setCleanupLockedReason(check.reason ?? "不可无损切换");
          } else {
            setStepsLockedReason(check.reason ?? "不可无损切换");
          }
          message.warning(check.reason || "当前 JSON 包含表单无法无损表示的配置，已保持 JSON 模式");
          return;
        }
        if (isCleanup) {
          setCleanupValue(parsed as PlaybookStep[]);
          setCleanupLockedReason(null);
          setCleanupMode("form");
        } else {
          setStepsValue(parsed as PlaybookStep[]);
          setStepsLockedReason(null);
          setStepsMode("form");
        }
      } catch (err) {
        message.error(`步骤 JSON 语法错误：${(err as Error).message}`);
      }
    }
  };

  const handleFormFinishFailed = (errorInfo: {
    errorFields?: Array<{ name: (string | number)[]; errors: string[] }>;
  }) => {
    const firstErr = errorInfo.errorFields?.[0];
    const rootField = String(firstErr?.name?.[0] ?? "");
    const targetTab = rootField === "roles_list" ? "roles" : "basic";
    setEditActiveTab(targetTab);
    const firstMsg = firstErr?.errors?.[0] || "请检查表单中的必填项";
    const totalCount = errorInfo.errorFields?.length ?? 1;
    const summary =
      totalCount > 1
        ? `表单校验未通过（共 ${totalCount} 项），已自动跳转至对应页签：${firstMsg}`
        : `表单校验未通过，已自动跳转至对应页签：${firstMsg}`;
    setFormErrorMsg(summary);
    message.error(firstMsg);
  };

  const handleSavePlaybook = (submittedVals: Record<string, unknown>) => {
    if (createMut.isPending || updateMut.isPending) return;
    setFormErrorMsg(null);
    setEditHighlightStepIndex(null);
    setCleanupHighlightStepIndex(null);
    let parseStage: "basic" | "steps" | "cleanup" = "basic";
    try {
      // CR-C07：合并全表单 store（含未切换 Tab 字段），杜绝直接保存基础信息时清空角色
      const vals: Record<string, unknown> = {
        ...form.getFieldsValue(true),
        ...submittedVals,
      };
      // CR-06：编辑原本 roles 为空 / steps 为空的存量记录且保持为空时放行，不强迫自动补填；新建及原本非空记录维持非空校验
      const requireNonEmptyRoles =
        !editRecord || Object.keys(editRecord.roles ?? {}).length > 0;
      const requireNonEmptySteps =
        !editRecord || (editRecord.steps ?? []).length > 0;

      const rolesList = (vals.roles_list as RoleRowForm[]) ?? [];
      const { issues: roleIssues, definedRoleNames } = validateRolesList(
        rolesList,
        {
          taskSetMap,
          taskSetsLoaded,
          requireNonEmpty: requireNonEmptyRoles,
        }
      );
      if (roleIssues.length > 0) {
        const firstRoleErr = roleIssues[0];
        setEditActiveTab("roles");
        setFormErrorMsg(firstRoleErr.message);
        message.error(firstRoleErr.message);
        return;
      }

      const roles: Record<string, PlaybookRoleConfig> = {};
      for (const r of rolesList) {
        const name = (r.role_name || "").trim();
        const mode = r.mode ?? "by_tags";
        if (mode === "by_task_set") {
          const tsId = r.task_set_id!;
          roles[name] = {
            selector: {
              mode: "by_task_set",
              task_set_id: tsId,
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

      parseStage = "basic";
      const vars =
        varsMode === "json"
          ? JSON.parse(varsJsonText || "{}")
          : rowsToVarsObject(varsRows);
      parseStage = "steps";
      const steps =
        stepsMode === "json" ? JSON.parse(stepsJsonText || "[]") : stepsValue;
      parseStage = "cleanup";
      const on_failure_steps =
        cleanupMode === "json"
          ? JSON.parse(cleanupJsonText || "[]")
          : cleanupValue;

      const stepIssues = validateStepsAgainstRoles(steps, definedRoleNames, {
        tabKey: "steps",
        requireNonEmpty: requireNonEmptySteps,
      });
      if (stepIssues.length > 0) {
        const firstStepErr = stepIssues[0];
        setEditActiveTab("steps");
        setEditHighlightStepIndex(
          stepsMode === "form" ? (firstStepErr.stepIndex ?? null) : null
        );
        setFormErrorMsg(firstStepErr.message);
        message.error(firstStepErr.message);
        return;
      }

      const cleanupIssues = validateStepsAgainstRoles(
        on_failure_steps,
        definedRoleNames,
        {
          tabKey: "cleanup",
          requireNonEmpty: false,
        }
      );
      if (cleanupIssues.length > 0) {
        const firstCleanupErr = cleanupIssues[0];
        setEditActiveTab("cleanup");
        setCleanupHighlightStepIndex(
          cleanupMode === "form" ? (firstCleanupErr.stepIndex ?? null) : null
        );
        setFormErrorMsg(firstCleanupErr.message);
        message.error(firstCleanupErr.message);
        return;
      }

      const scheduleErr = validateScheduleQuotaValue(scheduleQuota);
      if (scheduleErr) {
        setEditActiveTab("schedule");
        setFormErrorMsg(scheduleErr);
        message.error(scheduleErr);
        return;
      }

      const payload: Record<string, unknown> = {
        code: String(vals.code || "").trim(),
        name: String(vals.name || "").trim(),
        description: String(vals.description || ""),
        group_id: vals.group_id ?? null,
        bot_identifier: vals.bot_identifier ? String(vals.bot_identifier).trim() : null,
        trigger_type: scheduleQuota.trigger_type,
        trigger_config: String(scheduleQuota.trigger_config || "{}"),
        daily_window_start: scheduleQuota.daily_window_start
          ? String(scheduleQuota.daily_window_start).trim()
          : null,
        daily_window_end: scheduleQuota.daily_window_end
          ? String(scheduleQuota.daily_window_end).trim()
          : null,
        schedule_run_count: Number(scheduleQuota.schedule_run_count ?? 1),
        schedule_run_interval_seconds: Number(
          scheduleQuota.schedule_run_interval_seconds ?? 60
        ),
        schedule_continue_on_error: Boolean(scheduleQuota.schedule_continue_on_error),
        quota_period: scheduleQuota.quota_period,
        quota_max_runs:
          scheduleQuota.quota_period === "none" ? null : Number(scheduleQuota.quota_max_runs),
        quota_reset_time: scheduleQuota.quota_reset_time || "00:00",
        quota_week_start_day: Number(scheduleQuota.quota_week_start_day || 1),
        is_active: Boolean(vals.is_active),
        exclusive_lock: Boolean(vals.exclusive_lock),
        max_lock_ttl_seconds: Number(vals.max_lock_ttl_seconds ?? 600),
        cancel_queued_conflict_tasks: Boolean(vals.cancel_queued_conflict_tasks),
        normalize_dot_prefix: Boolean(vals.normalize_dot_prefix),
        human_verify_keywords: vals.human_verify_keywords ?? ["自证", "验证码", "举报机器人"],
        vars,
        roles,
        steps,
        on_failure_steps,
        output_template_mounts: outputTemplateMounts,
      };

      const sessionId = editorSessionRef.current;
      if (editRecord) {
        updateMut.mutate({ id: editRecord.id, payload, sessionId });
      } else {
        createMut.mutate({ payload, sessionId, source: "expert" });
      }
    } catch (err) {
      const errMsg = `JSON 格式解析失败：${(err as Error).message}`;
      setEditActiveTab(parseStage);
      setFormErrorMsg(errMsg);
      message.error(errMsg);
    }
  };

  const handleClickExecute = (record: Playbook) => {
    if (record.active_run_id || record.active_manual_batch) {
      const batchSourceLabel =
        record.active_manual_batch?.trigger_source === "scheduled" ? "定时循环" : "手动循环";
      const hint = record.active_manual_batch
        ? `该剧本当前有进行中的${batchSourceLabel}（第 ${record.active_manual_batch.current_round}/${record.active_manual_batch.total_rounds} 轮），已为您打开运行记录`
        : `该剧本当前已有运行中实例 #${record.active_run_id}，已为您打开运行记录`;
      message.warning(hint);
      setFilterPlaybookId(record.id);
      setSelectedRunId(record.active_run_id ?? record.active_manual_batch?.current_run_id ?? null);
      setRunsDrawerOpen(true);
      return;
    }

    const capInsufficient = record.capacity_check && !record.capacity_check.is_sufficient;
    const staticUnknownOnly = isStaticUnknownOnlyTaskSet(record, record.capacity_check);
    const quotaExhausted = Boolean(record.quota_status?.is_exhausted);

    // D4：点击「执行」统一打开执行弹窗（默认循环 1 次，次数 > 1 时展开轮间间隔与失败策略）
    setRunModalRecord(record);
    setRunModalVars(varsObjectToRunRows(record.vars ?? {}));
    setRunModalCapacity(record.capacity_check ?? null);
    setRunModalBlockedMsg(
      capInsufficient && !staticUnknownOnly
        ? (record.capacity_check?.warning ?? "限流容量不足")
        : null
    );
    setForceIgnoreRateLimit(false);
    setRunModalQuotaStatus(record.quota_status ?? null);
    if (quotaExhausted && record.quota_status) {
      const qs = record.quota_status;
      if (qs.external_cooldown_active) {
        const pbTz = qs.timezone || record.app_timezone || defaultAppTimezone;
        const untilTxt = qs.cooldown_until
          ? formatIsoInTimeZone(qs.cooldown_until, pbTz, "MM-DD HH:mm")
          : "次日零点";
        setRunModalQuotaMsg(
          `该剧本当前处于 Bot 次数已满冷却期，预计 ${untilTxt}（${pbTz}）自动重置${qs.cooldown_reason ? `：${qs.cooldown_reason}` : ""}`
        );
      } else {
        const periodText = qs.quota_period === "daily" ? "今日" : "本周";
        setRunModalQuotaMsg(
          `该剧本${periodText}已执行 ${qs.used_count}/${qs.quota_max_runs} 次，已达到周期配额上限。`
        );
      }
    } else {
      setRunModalQuotaMsg(null);
    }
    setForceIgnoreQuota(false);
    setRunLoopCount(1);
    setRunIntervalValue(60);
    setRunIntervalUnit("seconds");
    setRunContinueOnError(false);
  };

  const handleConfirmRunModal = () => {
    if (!runModalRecord) return;
    const needForceRateLimit = Boolean(
      runModalBlockedMsg ||
        (runModalCapacity &&
          !runModalCapacity.is_sufficient &&
          !isStaticUnknownOnlyTaskSet(runModalRecord, runModalCapacity))
    );
    const needForceQuota = Boolean(runModalQuotaMsg || runModalQuotaStatus?.is_exhausted);
    if (needForceQuota && !forceIgnoreQuota) {
      message.warning("当前剧本周期配额已满，请勾选「忽略周期配额强制执行」后再确认");
      return;
    }
    if (needForceRateLimit && !forceIgnoreRateLimit) {
      message.warning("请先勾选确认强制放行限流预检，或前往「系统设置 → 发送限流与排队」调整限流阈值后重试");
      return;
    }

    const normalizedLoopCount = Math.trunc(Number(runLoopCount || 1));
    if (!Number.isInteger(normalizedLoopCount) || normalizedLoopCount < 1 || normalizedLoopCount > 50) {
      message.error("循环次数必须为 1 ~ 50 之间的整数");
      return;
    }
    let loopOptions: RunPlaybookNowOptions | undefined;
    if (normalizedLoopCount > 1) {
      const rawSecs =
        runIntervalUnit === "minutes"
          ? Math.round(Number(runIntervalValue || 0) * 60)
          : Math.round(Number(runIntervalValue || 0));
      if (!Number.isInteger(rawSecs) || rawSecs < 5 || rawSecs > 86400) {
        message.error("轮间间隔必须在 5 秒 ~ 24 小时（86400 秒）之间");
        return;
      }
      loopOptions = {
        loop_count: normalizedLoopCount,
        interval_seconds: rawSecs,
        continue_on_error: runContinueOnError,
      };
    }

    let overrideVars: Record<string, unknown> | undefined;
    try {
      overrideVars = buildDirtyRunVarsOverride(runModalVars);
    } catch (err) {
      message.error((err as Error).message);
      return;
    }
    runNowMut.mutate({
      record: runModalRecord,
      vars: overrideVars,
      ignoreRateLimitCheck: needForceRateLimit ? forceIgnoreRateLimit : false,
      ignoreQuotaCheck: needForceQuota ? forceIgnoreQuota : false,
      loopOptions,
    });
  };

  const openImportModal = () => {
    importSessionRef.current += 1;
    setImportConflictMode("preserve");
    setImportError(null);
    setImportPreview(null);
    setPendingImport(null);
    setImportOpen(true);
  };

  const closeImportModal = () => {
    importSessionRef.current += 1;
    setImportOpen(false);
    setImportConflictMode("preserve");
    setImportError(null);
    setImportPreview(null);
    setPendingImport(null);
  };

  const handleImportConflictModeChange = (nextMode: CommandSetConflictMode) => {
    // 切换冲突模式时递增版本并清空陈旧预览/报错/待提交状态，避免旧模式预览误导后续应用（R-IMP-06）
    importInputRevisionRef.current += 1;
    setImportConflictMode(nextMode);
    if (importError) {
      setImportError(null);
    }
    if (importPreview) {
      setImportPreview(null);
    }
    if (pendingImport) {
      setPendingImport(null);
    }
  };

  const handleImportSubmit = (dryRun: boolean) => {
    setImportError(null);
    const trimmed = importJsonText.trim();
    if (!trimmed) {
      const detail = "请先粘贴包含 schema_version 的完整命令集 JSON 内容。";
      setImportPreview(null);
      setImportError({ title: "请输入命令集 JSON", detail });
      message.error(detail);
      return;
    }

    let parsed: unknown;
    try {
      parsed = JSON.parse(trimmed);
    } catch (err) {
      const detail = (err as Error).message || "无法解析 JSON";
      setImportPreview(null);
      setImportError({ title: "JSON 语法错误", detail });
      message.error(`JSON 语法错误：${detail}`);
      return;
    }

    if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
      const detail = '命令集 JSON 根节点必须为对象格式（例如 {"schema_version": "1.0", ...}）。';
      setImportPreview(null);
      setImportError({ title: "命令集 JSON 格式错误", detail });
      message.error(detail);
      return;
    }

    const requestSeq = ++importRequestSeqRef.current;
    setPendingImport({ dryRun, requestSeq });
    importMut.mutate({
      bundle: parsed as Record<string, unknown>,
      dryRun,
      conflictMode: importConflictMode,
      sessionId: importSessionRef.current,
      inputRevision: importInputRevisionRef.current,
      requestSeq,
    });
  };

  const handleExport = async () => {
    try {
      const bundle = await exportCommandSet();
      setExportJsonText(JSON.stringify(bundle, null, 2));
      setExportOpen(true);
    } catch (err) {
      message.error((err as Error).message || "导出失败");
    }
  };

  const handleTestRegexSubmit = (vals: Record<string, unknown>) => {
    try {
      const extractVars = vals.extract_vars_json
        ? JSON.parse(String(vals.extract_vars_json))
        : {};
      const quotaExhaustedRegexRaw = vals.quota_exhausted_regex
        ? String(vals.quota_exhausted_regex).trim()
        : "";
      const retryDelayRegexRaw = vals.retry_delay_regex
        ? String(vals.retry_delay_regex).trim()
        : "";
      regexMut.mutate({
        sample_text: String(vals.sample_text ?? ""),
        extract_vars: extractVars,
        required_vars: (vals.required_vars as string[]) ?? [],
        success_keywords: (vals.success_keywords as string[]) ?? [],
        failure_keywords: (vals.failure_keywords as string[]) ?? [],
        human_verify_keywords: (vals.human_verify_keywords as string[]) ?? [
          "自证",
          "验证码",
          "举报机器人",
        ],
        quota_exhausted_keywords: (vals.quota_exhausted_keywords as string[]) ?? [],
        quota_exhausted_regex: quotaExhaustedRegexRaw || undefined,
        retry_keywords: (vals.retry_keywords as string[]) ?? [],
        retry_delay_regex: retryDelayRegexRaw || undefined,
        retry_delay_unit: (vals.retry_delay_unit as "minutes" | "seconds") ?? "minutes",
        retry_delay_buffer_seconds:
          vals.retry_delay_buffer_seconds !== null &&
          vals.retry_delay_buffer_seconds !== undefined
            ? Number(vals.retry_delay_buffer_seconds)
            : 30,
        retry_default_delay_seconds:
          vals.retry_default_delay_seconds !== null &&
          vals.retry_default_delay_seconds !== undefined
            ? Number(vals.retry_default_delay_seconds)
            : 150,
        retry_max_delay_seconds:
          vals.retry_max_delay_seconds !== null &&
          vals.retry_max_delay_seconds !== undefined
            ? Number(vals.retry_max_delay_seconds)
            : 600,
      });
    } catch (err) {
      message.error(`提取正则 JSON 格式错误：${(err as Error).message}`);
    }
  };

  const renderDualModeStepsTab = (isCleanup: boolean) => {
    const mode = isCleanup ? cleanupMode : stepsMode;
    const lockedReason = isCleanup ? cleanupLockedReason : stepsLockedReason;
    const value = isCleanup ? cleanupValue : stepsValue;
    const jsonText = isCleanup ? cleanupJsonText : stepsJsonText;

    return (
      <div>
        <Space style={{ marginBottom: 10, justifyContent: "space-between", width: "100%" }} wrap>
          <Segmented
            value={mode}
            options={[
              {
                label: "可视化表单",
                value: "form",
                disabled: Boolean(lockedReason),
              },
              { label: "高级 JSON", value: "json" },
            ]}
            onChange={(val) =>
              handleSwitchStepsMode(isCleanup, val as "form" | "json")
            }
          />
          <Typography.Text type="secondary" style={{ fontSize: 12 }}>
            {mode === "form"
              ? "支持 send_command / wait / map_var / loop 全原语无损编辑与条件编排"
              : "直接编辑步骤 JSON 数组，切换回表单时将自动核验无损性"}
          </Typography.Text>
        </Space>

        {lockedReason && (
          <Alert
            type="warning"
            showIcon
            style={{ marginBottom: 10 }}
            message={`已锁定高级 JSON 模式防覆写：${lockedReason}`}
          />
        )}

        {mode === "form" ? (
          <PlaybookStepEditor
            steps={value}
            onChange={(next) => {
              if (isCleanup) {
                setCleanupValue(next);
                setCleanupHighlightStepIndex(null);
              } else {
                setStepsValue(next);
                setEditHighlightStepIndex(null);
              }
            }}
            roleNames={currentRoleNames}
            isCleanup={isCleanup}
            idPrefix={isCleanup ? "cleanup" : "step"}
            defaultSimplified={true}
            roleMetaMap={currentRoleMetaMap}
            availableVarHints={currentVarKeys}
            highlightStepIndex={
              isCleanup ? cleanupHighlightStepIndex : editHighlightStepIndex
            }
          />
        ) : (
          <Input.TextArea
            rows={16}
            value={jsonText}
            onChange={(e) => {
              if (isCleanup) {
                setCleanupJsonText(e.target.value);
              } else {
                setStepsJsonText(e.target.value);
              }
            }}
            style={{ fontFamily: "monospace" }}
            placeholder='[{"id": "step_1", "type": "send_command", ...}]'
          />
        )}
      </div>
    );
  };

  const allPlaybooks = playbooksData?.items ?? [];
  const defaultAppTimezone =
    playbooksData?.app_timezone ||
    allPlaybooks.find((p) => p.app_timezone)?.app_timezone ||
    "Asia/Shanghai";

  const kpiStats = useMemo(() => {
    const total = allPlaybooks.length;
    const activeCount = allPlaybooks.filter((p) => p.is_active).length;
    const scheduledCount = allPlaybooks.filter((p) => p.trigger_type !== "manual").length;
    const activeScheduledCount = allPlaybooks.filter(
      (p) => p.is_active && p.trigger_type !== "manual"
    ).length;
    const runningCount = allPlaybooks.filter((p) => p.active_run_id != null).length;
    const quotaEnabledCount = allPlaybooks.filter((p) => p.quota_period !== "none").length;
    const quotaExhaustedCount = allPlaybooks.filter((p) => p.quota_status?.is_exhausted).length;
    return {
      total,
      activeCount,
      scheduledCount,
      activeScheduledCount,
      runningCount,
      quotaEnabledCount,
      quotaExhaustedCount,
    };
  }, [allPlaybooks]);

  const filteredPlaybooks = useMemo(() => {
    const q = searchText.trim().toLowerCase();
    return allPlaybooks.filter((pb) => {
      if (q) {
        const hitName = pb.name.toLowerCase().includes(q);
        const hitCode = pb.code.toLowerCase().includes(q);
        const hitDesc = (pb.description || "").toLowerCase().includes(q);
        if (!hitName && !hitCode && !hitDesc) return false;
      }
      if (triggerFilter === "manual" && pb.trigger_type !== "manual") return false;
      if (triggerFilter === "scheduled" && pb.trigger_type === "manual") return false;
      if (activeFilter === "active" && !pb.is_active) return false;
      if (activeFilter === "paused" && pb.is_active) return false;
      if (quotaFilter === "enabled" && pb.quota_period === "none") return false;
      if (quotaFilter === "exhausted" && !pb.quota_status?.is_exhausted) return false;
      return true;
    });
  }, [allPlaybooks, searchText, triggerFilter, activeFilter, quotaFilter]);

  const columns = [
    {
      title: "剧本名称",
      width: 215,
      render: (_: unknown, record: Playbook) => {
        const batch = record.active_manual_batch;
        const batchMeta = batch
          ? getDisplayMeta(MANUAL_BATCH_STATUS_LABELS, batch.status)
          : null;
        return (
          <div>
            <Space size={6} align="center" wrap>
              <span style={{ fontWeight: 600, color: "#0f172a" }}>{record.name}</span>
              {record.active_run_id && !batch && (
                <Badge
                  status="processing"
                  text={<span style={{ fontSize: 12, color: "#2563eb" }}>运行中</span>}
                />
              )}
            </Space>
            <div style={{ marginTop: 4 }}>
              <Tag color="geekblue" style={{ marginInlineEnd: 4 }}>
                {record.code}
              </Tag>
              <Tag color={record.is_active ? "green" : "default"}>
                {record.is_active ? "已启用" : "已暂停"}
              </Tag>
              {record.output_template_mounts && record.output_template_mounts.length > 0 && (
                <Tag color="gold">
                  已挂 {record.output_template_mounts.filter((m) => m.enabled).length} 模板
                </Tag>
              )}
            </div>
            {batch && batchMeta && (
              <div style={{ marginTop: 4 }}>
                <Tag color={batchMeta.color} style={{ marginInlineEnd: 4 }}>
                  {batch.trigger_source === "scheduled" ? "定时循环" : "手动循环"}{" "}
                  {batch.current_round}/{batch.total_rounds} 轮 · {batchMeta.label}
                  {batch.status === "waiting_next_round" && batch.next_round_at ? (
                    <BatchCountdown
                      nextRoundAt={batch.next_round_at}
                      prefix="（"
                      suffix="）"
                    />
                  ) : null}
                </Tag>
              </div>
            )}
          </div>
        );
      },
    },
    {
      title: "目标群组 / 机器人",
      width: 135,
      render: (_: unknown, record: Playbook) => (
        <div>
          <div style={{ color: "#1e293b", fontWeight: 500 }}>
            {record.group_name || (record.group_id ? `群组 #${record.group_id}` : "-")}
          </div>
          {record.bot_identifier && (
            <div style={{ fontSize: 12, color: "#64748b", marginTop: 2 }}>
              {record.bot_identifier}
            </div>
          )}
        </div>
      ),
    },
    {
      title: "定时调度与下次触发",
      width: 205,
      render: (_: unknown, record: Playbook) => {
        const pbTz = record.app_timezone || defaultAppTimezone;
        const summary = formatPlaybookScheduleSummary(record, pbTz);
        const isScheduled = record.trigger_type !== "manual";
        const skipLabel = record.last_schedule_status
          ? scheduleSkipLabel[record.last_schedule_status]
          : undefined;
        return (
          <Space direction="vertical" size={3} style={{ width: "100%" }}>
            <Space size={4} wrap>
              <Tag color={isScheduled ? "blue" : "default"}>{summary}</Tag>
              {isScheduled && record.daily_window_start && record.daily_window_end && (
                <Tag color="cyan">
                  {record.daily_window_start}~{record.daily_window_end}
                </Tag>
              )}
            </Space>
            {isScheduled && (
              <div style={{ fontSize: 12, color: "#475569" }}>
                下次：
                {record.next_run_at
                  ? formatIsoInTimeZone(record.next_run_at, pbTz, "MM-DD HH:mm")
                  : record.is_active
                  ? "无有效触发"
                  : "已暂停"}
              </div>
            )}
            {skipLabel && (
              <Tooltip
                title={
                  <div>
                    <div>{record.last_schedule_message || skipLabel}</div>
                    {record.last_schedule_checked_at && (
                      <div style={{ marginTop: 4, opacity: 0.8 }}>
                        检查时间：
                        {formatIsoInTimeZone(
                          record.last_schedule_checked_at,
                          pbTz,
                          "MM-DD HH:mm:ss"
                        )}
                      </div>
                    )}
                  </div>
                }
              >
                <Tag color="orange" icon={<WarningOutlined />} style={{ cursor: "help" }}>
                  {skipLabel}
                </Tag>
              </Tooltip>
            )}
          </Space>
        );
      },
    },
    {
      title: "周期配额",
      width: 175,
      render: (_: unknown, record: Playbook) => {
        const qs = record.quota_status;
        const pbTz = qs?.timezone || record.app_timezone || defaultAppTimezone;
        const hasLocalQuota = Boolean(
          record.quota_period && record.quota_period !== "none" && record.quota_max_runs
        );
        const extCooldown = Boolean(qs?.external_cooldown_active);
        const cooledCount = qs?.cooled_account_count ?? 0;
        const hasAnyCooldown = extCooldown || cooledCount > 0;

        if (!hasLocalQuota && !hasAnyCooldown) {
          return <Typography.Text type="secondary">不限</Typography.Text>;
        }

        const used = qs?.used_count ?? 0;
        const max = qs?.quota_max_runs ?? record.quota_max_runs ?? 1;
        const pct = Math.min(100, Math.round((used / Math.max(1, max)) * 100));
        const localExhausted = hasLocalQuota && used >= max;
        const periodLabel = record.quota_period === "daily" ? "今日" : "本周";
        const ruleDesc = hasLocalQuota
          ? formatQuotaRuleSummary(
              record.quota_period,
              record.quota_max_runs,
              record.quota_reset_time,
              record.quota_week_start_day
            )
          : "本地周期配额：不限";
        const cooldownUntilLabel = qs?.cooldown_until
          ? formatIsoInTimeZone(qs.cooldown_until, pbTz, "MM-DD HH:mm")
          : null;

        return (
          <Space direction="vertical" size={4} style={{ minWidth: 150 }}>
            {hasLocalQuota && (
              <Tooltip
                title={
                  <div>
                    <div>{ruleDesc}</div>
                    <div>
                      已完成 {qs?.completed_count ?? 0} 次，在途 {qs?.active_count ?? 0} 次，剩余{" "}
                      {qs?.remaining_count ?? Math.max(0, max - used)} 次
                    </div>
                    {qs?.next_reset_at && (
                      <div>
                        下次重置：{formatIsoInTimeZone(qs.next_reset_at, pbTz, "MM-DD HH:mm")}（{pbTz}）
                      </div>
                    )}
                  </div>
                }
              >
                <div>
                  <div
                    style={{
                      display: "flex",
                      justifyContent: "space-between",
                      fontSize: 12,
                      marginBottom: 2,
                    }}
                  >
                    <span style={{ color: localExhausted ? "#d97706" : "#334155", fontWeight: 500 }}>
                      {periodLabel} {used}/{max}
                    </span>
                    {localExhausted && (
                      <Tag
                        color="warning"
                        style={{ marginInlineEnd: 0, lineHeight: "16px", fontSize: 11 }}
                      >
                        已满
                      </Tag>
                    )}
                  </div>
                  <Progress
                    percent={pct}
                    size="small"
                    showInfo={false}
                    strokeColor={localExhausted ? "#f59e0b" : "#2563eb"}
                  />
                </div>
              </Tooltip>
            )}
            {hasAnyCooldown && (
              <Space direction="vertical" size={2} style={{ width: "100%" }}>
                <Tooltip
                  title={
                    <div>
                      <div>
                        {extCooldown
                          ? "已触发 Bot 次数已满冷却（定时与默认手动执行将跳过）"
                          : `已有 ${cooledCount} 个账号处于账号级次数已满冷却（其余账号仍可补位）`}
                      </div>
                      {cooldownUntilLabel && (
                        <div>
                          冷却截止：{cooldownUntilLabel}（{pbTz}）
                        </div>
                      )}
                      {qs?.cooldown_reason && <div>原因：{qs.cooldown_reason}</div>}
                      {(qs?.cooled_account_ids?.length ?? 0) > 0 && (
                        <div>冷却账号 ID：{qs?.cooled_account_ids?.join(", ")}</div>
                      )}
                    </div>
                  }
                >
                  <Tag
                    color={extCooldown ? "orange" : "gold"}
                    style={{ marginInlineEnd: 0, cursor: "help" }}
                  >
                    {extCooldown
                      ? cooldownUntilLabel
                        ? `次数已满至 ${cooldownUntilLabel}`
                        : "次数已满冷却中"
                      : `${cooledCount} 号冷却${cooldownUntilLabel ? `至 ${cooldownUntilLabel}` : ""}`}
                  </Tag>
                </Tooltip>
                <Popconfirm
                  title="确认清除该剧本的次数已满冷却？"
                  description="清除外部次数已满冷却记录；若本地周期配额未满，定时调度与手动执行将立即恢复。"
                  okText="确认清除"
                  cancelText="取消"
                  onOpenChange={(open) =>
                    setClearCooldownConfirmId(open ? record.id : null)
                  }
                  onConfirm={() => {
                    setClearCooldownConfirmId(null);
                    clearCooldownMut.mutate({ id: record.id });
                  }}
                >
                  <Button
                    type="link"
                    size="small"
                    loading={
                      clearCooldownMut.isPending &&
                      clearCooldownMut.variables?.id === record.id
                    }
                    style={{ padding: 0, height: "auto", fontSize: 12 }}
                  >
                    清除冷却
                  </Button>
                </Popconfirm>
              </Space>
            )}
          </Space>
        );
      },
    },
    {
      title: "规模与容量",
      width: 148,
      render: (_: unknown, record: Playbook) => {
        const cap = record.capacity_check;
        return (
          <Space direction="vertical" size={3}>
            <span style={{ fontSize: 12, color: "#475569" }}>
              {Object.keys(record.roles ?? {}).length} 角色 · {record.steps?.length ?? 0} 步骤
              {record.exclusive_lock ? ` · 锁${record.max_lock_ttl_seconds}s` : ""}
            </span>
            {cap &&
              (isAllRateLimitDisabled(cap) ? (
                <Tag color="default">限流已关闭</Tag>
              ) : cap.is_sufficient ? (
                <Tag color="green">
                  容量充足（{cap.estimated_peak_group_messages ?? 0}/
                  {formatRateLimit(cap.group_rate_limit)}）
                </Tag>
              ) : (
                <Tooltip title={cap.warning || "容量预检未通过"}>
                  <Tag color="volcano" icon={<WarningOutlined />}>
                    {cap.count_unknown_roles.length > 0
                      ? `人数未知(${cap.count_unknown_roles.join(",")})`
                      : cap.group_rate_limit > 0 &&
                          cap.estimated_peak_group_messages != null &&
                          cap.estimated_peak_group_messages > cap.group_rate_limit
                        ? `预计群 ${cap.estimated_peak_group_messages}/${cap.group_rate_limit} 超限`
                        : cap.global_rate_limit > 0 &&
                            cap.estimated_peak_group_messages != null &&
                            cap.estimated_peak_group_messages > cap.global_rate_limit
                          ? `预计全局 ${cap.estimated_peak_group_messages}/${cap.global_rate_limit} 超限`
                          : cap.account_rate_limit > 0 &&
                              cap.estimated_peak_account_messages != null &&
                              cap.estimated_peak_account_messages > cap.account_rate_limit
                            ? `预计单号 ${cap.estimated_peak_account_messages}/${cap.account_rate_limit} 超限`
                            : `预计 ${cap.estimated_peak_group_messages ?? "-"}/${formatRateLimit(cap.group_rate_limit)} 超限`}
                  </Tag>
                </Tooltip>
              ))}
          </Space>
        );
      },
    },
    {
      title: "上次运行",
      dataIndex: "last_run_at",
      width: 105,
      render: (v: string | null | undefined, record: Playbook) => (
        <div>
          <div style={{ fontSize: 12, color: "#334155" }}>
            {v
              ? formatIsoInTimeZone(v, record.app_timezone || defaultAppTimezone, "MM-DD HH:mm")
              : "-"}
          </div>
          {record.last_run_status && (
            <Tag
              color={runStatusColor[record.last_run_status] ?? "default"}
              style={{ marginTop: 3, fontSize: 11 }}
            >
              {runStatusLabel[record.last_run_status] ?? record.last_run_status}
            </Tag>
          )}
        </div>
      ),
    },
    {
      title: "操作",
      key: "actions",
      width: 168,
      render: (_: unknown, record: Playbook) => {
        const moreItems: MenuProps["items"] = [
          {
            key: "clone",
            icon: <CopyOutlined />,
            label: "复制为新剧本",
            onClick: () => handleClonePlaybook(record),
          },
          {
            key: "runs",
            icon: <HistoryOutlined />,
            label: "运行记录",
            onClick: () => {
              setFilterPlaybookId(record.id);
              setSelectedRunId(record.active_run_id ?? null);
              setRunsDrawerOpen(true);
            },
          },
          {
            key: "toggle",
            icon: record.is_active ? <PauseCircleOutlined /> : <PlayCircleOutlined />,
            label: record.is_active ? "暂停调度" : "启用剧本",
            onClick: () =>
              record.is_active
                ? pauseMut.mutate(record.id)
                : resumeMut.mutate(record.id),
          },
          { type: "divider" },
          {
            key: "delete",
            icon: <DeleteOutlined />,
            label: "删除剧本",
            danger: true,
            onClick: () => {
              Modal.confirm({
                title: `确认删除协同剧本「${record.name}」？`,
                content: "删除后将同步移除定时调度任务，历史运行记录中的剧本关联将置空。",
                okText: "确认删除",
                okButtonProps: { danger: true },
                cancelText: "取消",
                onOk: () => deleteMut.mutate(record.id),
              });
            },
          },
        ];

        return (
          <Space size={6} wrap>
            {record.active_manual_batch ? (
              <Popconfirm
                title={`确认立即停止${
                  record.active_manual_batch.trigger_source === "scheduled" ? "定时" : "手动"
                }循环（当前第 ${record.active_manual_batch.current_round}/${record.active_manual_batch.total_rounds} 轮）？`}
                description="将立即终止后续轮次；若本轮正在执行，也会同步中止并释放账号锁。"
                onConfirm={() => cancelBatchMut.mutate(record.active_manual_batch!.id)}
              >
                <Button
                  size="small"
                  danger
                  icon={<StopOutlined />}
                  loading={cancelBatchMut.isPending}
                >
                  停止循环
                </Button>
              </Popconfirm>
            ) : (
              <Tooltip
                title={
                  record.active_run_id
                    ? `运行中（运行 #${record.active_run_id}），点击查看详情`
                    : record.quota_status?.is_exhausted
                    ? "本周期配额已满，点击可查看配额或强制执行"
                    : "单次或循环执行该剧本"
                }
              >
                <Button
                  size="small"
                  type="primary"
                  ghost={Boolean(record.active_run_id || record.quota_status?.is_exhausted)}
                  icon={<PlayCircleOutlined />}
                  loading={runNowMut.isPending}
                  onClick={() => handleClickExecute(record)}
                >
                  {record.active_run_id ? "查看" : "执行"}
                </Button>
              </Tooltip>
            )}
            <Button
              size="small"
              icon={<EditOutlined />}
              onClick={() => openEditModal(record)}
            >
              编辑
            </Button>
            <Dropdown menu={{ items: moreItems }} trigger={["click"]} placement="bottomRight">
              <Button size="small" icon={<EllipsisOutlined />} aria-label="更多操作" />
            </Dropdown>
          </Space>
        );
      },
    },
  ];

  const needForceRateLimit = Boolean(
    runModalBlockedMsg ||
      (runModalCapacity &&
        !runModalCapacity.is_sufficient &&
        !isStaticUnknownOnlyTaskSet(runModalRecord, runModalCapacity))
  );
  const needForceQuota = Boolean(runModalQuotaMsg || runModalQuotaStatus?.is_exhausted);
  const hasPartialAccountCooldownInModal = Boolean(
    !needForceQuota &&
      runModalQuotaStatus &&
      (runModalQuotaStatus.cooled_account_count ?? 0) > 0
  );
  const needAnyForceConfirm = needForceRateLimit || needForceQuota;
  const canConfirmRun =
    (!needForceRateLimit || forceIgnoreRateLimit) &&
    (!needForceQuota || forceIgnoreQuota);

  const toolsMenuItems: MenuProps["items"] = [
    {
      key: "import",
      icon: <UploadOutlined />,
      label: "导入命令集 JSON",
      onClick: openImportModal,
    },
    {
      key: "export",
      icon: <DownloadOutlined />,
      label: "导出命令集 JSON",
      onClick: () => void handleExport(),
    },
    { type: "divider" },
    {
      key: "regex",
      icon: <CodeOutlined />,
      label: "在线正则测试器",
      onClick: () => {
        setRegexResult(null);
        regexForm.resetFields();
        regexForm.setFieldsValue({
          sample_text: "【副本】开启成功，房间号：AB-9021，请在60秒内加入",
          extract_vars_json:
            '{"room_id": "(?:房间[号ID]*|编号)[：:\\\\s#]*([A-Za-z0-9_-]+)"}',
          required_vars: ["room_id"],
          success_keywords: [],
          failure_keywords: ["冷却", "不足"],
          human_verify_keywords: ["自证", "验证码", "举报机器人"],
          quota_exhausted_keywords: ["已打满", "今日次数已满"],
          quota_exhausted_regex:
            "今日[^。\\n]{0,40}已打满\\s*[（(]\\s*(\\d+)\\s*/\\s*(\\d+)\\s*局?\\s*[)）]",
          retry_keywords: [],
          retry_delay_regex: "",
          retry_delay_unit: "minutes",
          retry_delay_buffer_seconds: 30,
          retry_default_delay_seconds: 150,
          retry_max_delay_seconds: 600,
        });
        setRegexOpen(true);
      },
    },
  ];

  return (
    <Space direction="vertical" size={16} style={{ width: "100%" }}>
      <PageHeader
        title="协同剧本"
        subtitle={`支持多账号按步骤协同执行、共用输出模板挂载、单次/循环手动执行及定时配额管理（当前时区：${defaultAppTimezone}）`}
        extra={
          <>
            <Button
              icon={<AppstoreAddOutlined />}
              onClick={() => setTplModalOpen(true)}
            >
              共用输出模板
            </Button>
            <Dropdown menu={{ items: toolsMenuItems }} trigger={["click"]}>
              <Button icon={<ToolOutlined />}>工具箱</Button>
            </Dropdown>
            <Button
              icon={<HistoryOutlined />}
              onClick={() => {
                setFilterPlaybookId(undefined);
                setSelectedRunId(null);
                setRunsDrawerOpen(true);
              }}
            >
              全部运行记录
            </Button>
            <Button type="primary" icon={<PlusOutlined />} onClick={openCreateModal}>
              新建协同剧本
            </Button>
          </>
        }
      />

      {/* KPI 摘要条 */}
      <Row gutter={[14, 14]}>
        <Col xs={12} lg={6}>
          <Card className="app-kpi-card" styles={{ body: { padding: "14px 18px" } }}>
            <Statistic
              title="启用 / 剧本总数"
              value={`${kpiStats.activeCount} / ${kpiStats.total}`}
              prefix={<ApartmentOutlined style={{ color: "#2563eb" }} />}
            />
          </Card>
        </Col>
        <Col xs={12} lg={6}>
          <Card className="app-kpi-card" styles={{ body: { padding: "14px 18px" } }}>
            <Statistic
              title="定时启用 / 定时总数"
              value={`${kpiStats.activeScheduledCount} / ${kpiStats.scheduledCount}`}
              prefix={<ClockCircleOutlined style={{ color: "#0284c7" }} />}
            />
          </Card>
        </Col>
        <Col xs={12} lg={6}>
          <Card className="app-kpi-card" styles={{ body: { padding: "14px 18px" } }}>
            <Statistic
              title="当前运行中剧本"
              value={kpiStats.runningCount}
              prefix={<PlayCircleOutlined style={{ color: "#16a34a" }} />}
              valueStyle={kpiStats.runningCount > 0 ? { color: "#16a34a" } : undefined}
            />
          </Card>
        </Col>
        <Col xs={12} lg={6}>
          <Card className="app-kpi-card" styles={{ body: { padding: "14px 18px" } }}>
            <Statistic
              title="配额已满 / 已设配额"
              value={`${kpiStats.quotaExhaustedCount} / ${kpiStats.quotaEnabledCount}`}
              prefix={
                <CalendarOutlined
                  style={{
                    color: kpiStats.quotaExhaustedCount > 0 ? "#d97706" : "#64748b",
                  }}
                />
              }
              valueStyle={kpiStats.quotaExhaustedCount > 0 ? { color: "#d97706" } : undefined}
            />
          </Card>
        </Col>
      </Row>

      {/* 筛选栏 + 列表 */}
      <Card className="app-section-card" styles={{ body: { padding: 16 } }}>
        <Space
          style={{ width: "100%", justifyContent: "space-between", marginBottom: 14 }}
          wrap
          size={10}
        >
          <Space wrap size={10}>
            <Input
              allowClear
              prefix={<SearchOutlined style={{ color: "#94a3b8" }} />}
              placeholder="搜索剧本名称、唯一标识或说明"
              value={searchText}
              onChange={(e) => setSearchText(e.target.value)}
              style={{ width: 250 }}
            />
            <Select
              value={triggerFilter}
              onChange={setTriggerFilter}
              style={{ width: 120 }}
              options={[
                { label: "全部触发", value: "all" },
                { label: "定时调度", value: "scheduled" },
                { label: "仅手动", value: "manual" },
              ]}
            />
            <Select
              value={activeFilter}
              onChange={setActiveFilter}
              style={{ width: 112 }}
              options={[
                { label: "全部状态", value: "all" },
                { label: "已启用", value: "active" },
                { label: "已暂停", value: "paused" },
              ]}
            />
            <Select
              value={quotaFilter}
              onChange={setQuotaFilter}
              style={{ width: 120 }}
              options={[
                { label: "全部配额", value: "all" },
                { label: "已设配额", value: "enabled" },
                { label: "配额已满", value: "exhausted" },
              ]}
            />
          </Space>
          <Typography.Text type="secondary" style={{ fontSize: 12 }}>
            {playbooksData && playbooksData.total > allPlaybooks.length
              ? `共显示 ${filteredPlaybooks.length} / 已加载 ${allPlaybooks.length}（总计 ${playbooksData.total} 个）`
              : `共显示 ${filteredPlaybooks.length} / ${allPlaybooks.length} 个剧本`}
          </Typography.Text>
        </Space>

        <Table
          rowKey="id"
          size="middle"
          columns={columns}
          dataSource={filteredPlaybooks}
          loading={isLoading}
          pagination={false}
          scroll={{ x: 1086 }}
        />
      </Card>

      {/* 3 步新建 / 复制协同剧本向导 */}
      <PlaybookCreateWizard
        open={wizardOpen}
        initialDraft={wizardInitialDraft}
        allPlaybooks={allPlaybooks}
        allAccounts={allAccounts}
        accountsTotal={accountsTotal}
        allTaskSets={allTaskSets}
        taskSetsLoading={taskSetsLoading}
        taskSetsError={taskSetsError}
        taskSetsLoaded={taskSetsLoaded}
        onRefetchTaskSets={() => void refetchTaskSets()}
        appTimezone={defaultAppTimezone}
        submitting={createMut.isPending}
        submitError={wizardSubmitError}
        submitErrorSeq={wizardSubmitErrorSeq}
        onClearSubmitError={() => setWizardSubmitError(null)}
        onCancel={() => {
          if (createMut.isPending) return;
          editorSessionRef.current += 1;
          setWizardOpen(false);
          setWizardInitialDraft(null);
          setWizardSubmitError(null);
        }}
        onSwitchToExpert={(draft) => {
          if (createMut.isPending) return;
          openExpertModalFromDraft(draft);
        }}
        onSubmit={(payload) => {
          if (createMut.isPending) return;
          setWizardSubmitError(null);
          createMut.mutate({
            payload,
            sessionId: editorSessionRef.current,
            source: "wizard",
          });
        }}
      />

      {/* 完整专业视图：新建 / 编辑剧本弹窗 */}
      <Modal
        title={editRecord ? `编辑剧本：${editRecord.name}` : "新建协同剧本（完整专业视图）"}
        open={editOpen}
        width={1060}
        style={{ maxWidth: "calc(100vw - 24px)" }}
        closable={!(createMut.isPending || updateMut.isPending)}
        maskClosable={!(createMut.isPending || updateMut.isPending)}
        keyboard={!(createMut.isPending || updateMut.isPending)}
        cancelButtonProps={{ disabled: createMut.isPending || updateMut.isPending }}
        onCancel={() => {
          if (createMut.isPending || updateMut.isPending) return;
          editorSessionRef.current += 1;
          setEditOpen(false);
          setEditRecord(null);
          setFormErrorMsg(null);
          setExpertDraftBanner(null);
          setEditHighlightStepIndex(null);
          setCleanupHighlightStepIndex(null);
        }}
        onOk={() => {
          if (createMut.isPending || updateMut.isPending) return;
          form.submit();
        }}
        confirmLoading={createMut.isPending || updateMut.isPending}
      >
        {expertDraftBanner && (
          <Alert
            type="info"
            showIcon
            closable
            style={{ marginBottom: 12 }}
            message={expertDraftBanner}
            onClose={() => setExpertDraftBanner(null)}
          />
        )}
        {formErrorMsg && (
          <Alert
            type="error"
            showIcon
            closable
            style={{ marginBottom: 12 }}
            message={formErrorMsg}
            onClose={() => setFormErrorMsg(null)}
          />
        )}
        <Form
          form={form}
          layout="vertical"
          onFinish={handleSavePlaybook}
          onFinishFailed={handleFormFinishFailed}
        >
          <Tabs
            activeKey={editActiveTab}
            onChange={setEditActiveTab}
            items={[
              {
                key: "basic",
                label: "基础、变量与风控",
                forceRender: true,
                children: (
                  <>
                    <Space style={{ width: "100%" }} size="middle" align="start" wrap>
                      <Form.Item
                        name="code"
                        label="剧本唯一 Code"
                        rules={[{ required: true, whitespace: true, message: "请填写剧本唯一 Code" }]}
                        style={{ flex: 1, minWidth: 220 }}
                      >
                        <Input placeholder="如 custom_team_checkin" />
                      </Form.Item>
                      <Form.Item
                        name="name"
                        label="剧本名称"
                        rules={[{ required: true, whitespace: true, message: "请填写剧本名称" }]}
                        style={{ flex: 2, minWidth: 240 }}
                      >
                        <Input placeholder="如 协同签到" />
                      </Form.Item>
                      <Form.Item name="is_active" label="启用剧本" valuePropName="checked">
                        <Switch />
                      </Form.Item>
                    </Space>
                    <Form.Item name="description" label="描述">
                      <Input />
                    </Form.Item>
                    <Space style={{ width: "100%" }} size="middle" align="start" wrap>
                      <Form.Item name="group_id" label="目标群组" style={{ flex: 1, minWidth: 240 }}>
                        <GroupSelect
                          allowClear
                          fallbackGroupName={editRecord?.group_name}
                        />
                      </Form.Item>
                      <Form.Item
                        name="bot_identifier"
                        label="目标机器人（@用户名或数字 ID）"
                        style={{ flex: 1, minWidth: 240 }}
                      >
                        <Input placeholder="@your_game_bot" />
                      </Form.Item>
                    </Space>

                    <Form.Item noStyle shouldUpdate>
                      {() => {
                        const exLock = form.getFieldValue("exclusive_lock");
                        const lockTtl = form.getFieldValue("max_lock_ttl_seconds");
                        const cancelConflict = form.getFieldValue("cancel_queued_conflict_tasks");
                        const normDot = form.getFieldValue("normalize_dot_prefix");
                        const hvKws = (form.getFieldValue("human_verify_keywords") ?? []) as string[];
                        let customRiskCount = 0;
                        if (exLock === false) customRiskCount += 1;
                        if (lockTtl != null && Number(lockTtl) !== 600) customRiskCount += 1;
                        if (cancelConflict === true) customRiskCount += 1;
                        if (normDot === false) customRiskCount += 1;
                        if (
                          hvKws.length !== DEFAULT_HUMAN_VERIFY_KEYWORDS.length ||
                          hvKws.some((k, idx) => k !== DEFAULT_HUMAN_VERIFY_KEYWORDS[idx])
                        ) {
                          customRiskCount += 1;
                        }
                        return (
                          <Collapse
                            size="small"
                            style={{ marginBottom: 14 }}
                            items={[
                              {
                                key: "risk_controls",
                                forceRender: true,
                                label: (
                                  <Space size={6}>
                                    <span>风控锁、前缀规范化与反挂机词（低频高级项）</span>
                                    {customRiskCount > 0 && (
                                      <Tag color="blue" style={{ marginInlineEnd: 0 }}>
                                        已自定义 {customRiskCount} 项
                                      </Tag>
                                    )}
                                  </Space>
                                ),
                                children: (
                                  <>
                                    <Space size="large" wrap>
                                      <Form.Item
                                        name="exclusive_lock"
                                        label="执行时锁定账号防冲突"
                                        valuePropName="checked"
                                      >
                                        <Switch />
                                      </Form.Item>
                                      <Form.Item
                                        name="max_lock_ttl_seconds"
                                        label="最长锁定保护（秒）"
                                      >
                                        <InputNumber min={30} max={86400} />
                                      </Form.Item>
                                      <Form.Item
                                        name="cancel_queued_conflict_tasks"
                                        label="开跑前取消同账号既有冲突排队任务"
                                        tooltip="默认关闭（冲突单任务将在剧本结束后自动继续发送）；开启后仅取消取得剧本锁前已排队的单任务，不取消执行期间新入队的等待项。"
                                        valuePropName="checked"
                                      >
                                        <Switch />
                                      </Form.Item>
                                      <Form.Item
                                        name="normalize_dot_prefix"
                                        label="自动把开头中文句号转为英文点（。→.）"
                                        valuePropName="checked"
                                      >
                                        <Switch />
                                      </Form.Item>
                                    </Space>
                                    <Form.Item
                                      name="human_verify_keywords"
                                      label="反挂机验证暂停关键词（命中即停号并中止，严禁自动解题）"
                                      style={{ marginBottom: 0 }}
                                    >
                                      <Select mode="tags" />
                                    </Form.Item>
                                  </>
                                ),
                              },
                            ]}
                          />
                        );
                      }}
                    </Form.Item>

                    <Card
                      size="small"
                      title="剧本静态变量（供 {{vars.*}} 引用，执行时可临时覆写）"
                      extra={
                        <Segmented
                          size="small"
                          value={varsMode}
                          options={[
                            { label: "键值行", value: "form" },
                            { label: "JSON", value: "json" },
                          ]}
                          onChange={(v) => handleSwitchVarsMode(v as "form" | "json")}
                        />
                      }
                    >
                      {varsLockedReason && varsMode === "json" && (
                        <Alert
                          type="warning"
                          showIcon
                          style={{ marginBottom: 8 }}
                          message={varsLockedReason}
                        />
                      )}
                      {varsMode === "form" ? (
                        <div>
                          <Button
                            size="small"
                            type="dashed"
                            icon={<PlusOutlined />}
                            style={{ marginBottom: 8 }}
                            onClick={() =>
                              setVarsRows([
                                ...varsRows,
                                { key: "", valueType: "string", value: "" },
                              ])
                            }
                          >
                            添加变量
                          </Button>
                          {varsRows.map((row, idx) => (
                            <Space key={idx} style={{ display: "flex", marginBottom: 6 }} wrap>
                              <Input
                                size="small"
                                style={{ width: 180 }}
                                placeholder="变量名，如 stake / red_cmd"
                                value={row.key}
                                onChange={(e) => {
                                  const next = [...varsRows];
                                  next[idx] = { ...row, key: e.target.value };
                                  setVarsRows(next);
                                }}
                              />
                              <Select
                                size="small"
                                style={{ width: 92 }}
                                value={row.valueType}
                                options={VAR_TYPE_OPTIONS}
                                onChange={(nextType: VarValueType) => {
                                  const next = [...varsRows];
                                  next[idx] = {
                                    ...row,
                                    valueType: nextType,
                                    value:
                                      nextType === "null"
                                        ? ""
                                        : nextType === "boolean"
                                        ? row.value === "true"
                                          ? "true"
                                          : "false"
                                        : row.value,
                                  };
                                  setVarsRows(next);
                                }}
                              />
                              {row.valueType === "boolean" ? (
                                <Select
                                  size="small"
                                  style={{ width: 260 }}
                                  value={row.value === "true" ? "true" : "false"}
                                  options={[
                                    { label: "true", value: "true" },
                                    { label: "false", value: "false" },
                                  ]}
                                  onChange={(val) => {
                                    const next = [...varsRows];
                                    next[idx] = { ...row, value: val };
                                    setVarsRows(next);
                                  }}
                                />
                              ) : row.valueType === "null" ? (
                                <Input
                                  size="small"
                                  style={{ width: 260 }}
                                  value="null"
                                  disabled
                                />
                              ) : (
                                <Input
                                  size="small"
                                  style={{ width: 260 }}
                                  placeholder={
                                    row.valueType === "number"
                                      ? "数字值，如 20000"
                                      : "原样字符串，如 001 / 收到甲"
                                  }
                                  value={row.value}
                                  onChange={(e) => {
                                    const next = [...varsRows];
                                    next[idx] = { ...row, value: e.target.value };
                                    setVarsRows(next);
                                  }}
                                />
                              )}
                              <Button
                                size="small"
                                danger
                                type="text"
                                icon={<DeleteOutlined />}
                                onClick={() =>
                                  setVarsRows(varsRows.filter((_, i) => i !== idx))
                                }
                              />
                            </Space>
                          ))}
                        </div>
                      ) : (
                        <Input.TextArea
                          rows={4}
                          value={varsJsonText}
                          onChange={(e) => setVarsJsonText(e.target.value)}
                          style={{ fontFamily: "monospace" }}
                        />
                      )}
                    </Card>
                  </>
                ),
              },
              {
                key: "roles",
                label: "角色与账号池",
                forceRender: true,
                children: (
                  <Form.List name="roles_list">
                    {(fields, { add, remove }) => (
                      <div>
                        <Button
                          type="dashed"
                          icon={<PlusOutlined />}
                          style={{ marginBottom: 12 }}
                          onClick={() =>
                            add({
                              role_name: `role_${fields.length + 1}`,
                              mode: "by_tags",
                              account_ids: [],
                              required_tags: [],
                              exclude_tags: [],
                              only_active: true,
                              only_idle: true,
                              min_count: 1,
                            })
                          }
                        >
                          添加角色
                        </Button>
                        {fields.map((field) => (
                          <Card
                            key={field.key}
                            size="small"
                            style={{ marginBottom: 10 }}
                            extra={
                              <Button
                                size="small"
                                danger
                                type="text"
                                onClick={() => remove(field.name)}
                              >
                                删除
                              </Button>
                            }
                          >
                            <Space style={{ width: "100%" }} size="middle" align="start" wrap>
                              <Form.Item
                                name={[field.name, "role_name"]}
                                label="角色名"
                                rules={[{ required: true, whitespace: true, message: "请填写角色名" }]}
                                style={{ width: 130 }}
                              >
                                <Input placeholder="leader / members" />
                              </Form.Item>
                              <Form.Item
                                name={[field.name, "mode"]}
                                label="选择模式"
                                style={{ width: 135 }}
                              >
                                <Select
                                  options={[
                                    { label: "按标签池", value: "by_tags" },
                                    { label: "指定账号", value: "explicit" },
                                    { label: "按任务集合", value: "by_task_set" },
                                  ]}
                                />
                              </Form.Item>
                              <Form.Item noStyle shouldUpdate>
                                {() => {
                                  const rMode =
                                    form.getFieldValue(["roles_list", field.name, "mode"]) ||
                                    "by_tags";
                                  if (rMode === "explicit") {
                                    return (
                                      <Form.Item
                                        name={[field.name, "account_ids"]}
                                        label="指定账号列表"
                                        style={{ width: 280 }}
                                      >
                                        <Select
                                          mode="multiple"
                                          placeholder="按顺序选择账号"
                                          options={allAccounts.map((acc) => ({
                                            label: `${acc.name || `账号 ${acc.id}`}${
                                              acc.is_active ? "" : "（已停用）"
                                            }`,
                                            value: acc.id,
                                          }))}
                                        />
                                      </Form.Item>
                                    );
                                  }
                                  if (rMode === "by_task_set") {
                                    const selectedTsId = form.getFieldValue([
                                      "roles_list",
                                      field.name,
                                      "task_set_id",
                                    ]) as number | undefined;
                                    const matchedTs =
                                      selectedTsId != null
                                        ? taskSetMap.get(selectedTsId)
                                        : undefined;
                                    const tsOptions: Array<{
                                      label: string;
                                      value: number;
                                      disabled?: boolean;
                                    }> = allTaskSets.map((ts) => ({
                                      label: `${ts.name} (#${ts.id}) · ${ts.account_count} 账号${
                                        ts.is_active ? "" : "（已停用）"
                                      }`,
                                      value: ts.id,
                                      disabled: !ts.is_active,
                                    }));
                                    if (selectedTsId != null && !matchedTs) {
                                      tsOptions.unshift({
                                        label: taskSetsError
                                          ? `#${selectedTsId}（待加载）`
                                          : taskSetsLoading
                                          ? `#${selectedTsId}（加载中...）`
                                          : `#${selectedTsId}（已删除或无权访问）`,
                                        value: selectedTsId,
                                        disabled: true,
                                      });
                                    }
                                    return (
                                      <>
                                        <Form.Item
                                          name={[field.name, "task_set_id"]}
                                          label="任务集合"
                                          rules={[{ required: true, message: "请选择任务集合" }]}
                                          style={{ width: 260 }}
                                        >
                                          <Select
                                            showSearch
                                            optionFilterProp="label"
                                            loading={taskSetsLoading}
                                            placeholder="选择任务集合"
                                            options={tsOptions}
                                          />
                                        </Form.Item>
                                        <Form.Item
                                          name={[field.name, "exclude_tags"]}
                                          label="排除标签"
                                          style={{ width: 160 }}
                                        >
                                          <Select
                                            mode="tags"
                                            placeholder="选择或输入标签"
                                            options={availableAccountTags.map((t) => ({
                                              value: t.value,
                                              label: t.label,
                                            }))}
                                          />
                                        </Form.Item>
                                      </>
                                    );
                                  }
                                  return (
                                    <>
                                      <Form.Item
                                        name={[field.name, "required_tags"]}
                                        label="必须标签"
                                        style={{ width: 210 }}
                                      >
                                        <Select
                                          mode="tags"
                                          placeholder="选择已有标签或直接输入"
                                          options={availableAccountTags.map((t) => ({
                                            value: t.value,
                                            label: t.label,
                                          }))}
                                        />
                                      </Form.Item>
                                      <Form.Item
                                        name={[field.name, "exclude_tags"]}
                                        label="排除标签"
                                        style={{ width: 160 }}
                                      >
                                        <Select
                                          mode="tags"
                                          placeholder="选择或输入标签"
                                          options={availableAccountTags.map((t) => ({
                                            value: t.value,
                                            label: t.label,
                                          }))}
                                        />
                                      </Form.Item>
                                    </>
                                  );
                                }}
                              </Form.Item>
                              <Form.Item noStyle shouldUpdate>
                                {() => {
                                  const rMode =
                                    form.getFieldValue(["roles_list", field.name, "mode"]) ||
                                    "by_tags";
                                  return (
                                    <Form.Item
                                      name={[field.name, "selection_order"]}
                                      label="排序（可选）"
                                      style={{ width: 170 }}
                                    >
                                      <Select
                                        allowClear
                                        placeholder={
                                          rMode === "by_task_set"
                                            ? "默认（按集合绑定顺序）"
                                            : "默认"
                                        }
                                        options={[
                                          { label: "ID 升序", value: "id_asc" },
                                          { label: "ID 降序", value: "id_desc" },
                                          { label: "随机", value: "random" },
                                        ]}
                                      />
                                    </Form.Item>
                                  );
                                }}
                              </Form.Item>
                              <Form.Item name={[field.name, "limit"]} label="上限人数">
                                <InputNumber min={1} max={50} />
                              </Form.Item>
                              <Form.Item name={[field.name, "min_count"]} label="最少人数">
                                <InputNumber min={1} max={50} />
                              </Form.Item>
                              <Form.Item
                                name={[field.name, "only_idle"]}
                                label="仅空闲"
                                valuePropName="checked"
                              >
                                <Switch />
                              </Form.Item>
                            </Space>
                            <Form.Item noStyle shouldUpdate>
                              {() => {
                                const roleVal = form.getFieldValue([
                                  "roles_list",
                                  field.name,
                                ]) as RoleRowForm | undefined;
                                if (!roleVal) return null;
                                const est = estimateRoleAccounts(
                                  roleVal,
                                  allAccounts,
                                  accountsTotal,
                                  taskSetMap
                                );
                                return (
                                  <div
                                    style={{
                                      marginTop: 6,
                                      padding: "5px 10px",
                                      borderRadius: 6,
                                      background: est.isInsufficient ? "#fffbe6" : "#f8fafc",
                                      border: `1px solid ${
                                        est.isInsufficient ? "#ffe58f" : "#e2e8f0"
                                      }`,
                                      fontSize: 12,
                                      display: "flex",
                                      justifyContent: "space-between",
                                      alignItems: "center",
                                      flexWrap: "wrap",
                                      gap: 6,
                                    }}
                                  >
                                    <Space size={6} wrap>
                                      {est.isInsufficient ? (
                                        <WarningOutlined style={{ color: "#d97706" }} />
                                      ) : (
                                        <CheckCircleOutlined style={{ color: "#16a34a" }} />
                                      )}
                                      <span>
                                        静态预计命中 <strong>{est.matchedCount}</strong> 个可用账号
                                        {roleVal.limit ? `（最多选取 ${est.cappedCount} 个）` : ""}
                                      </span>
                                      <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                                        · {est.modeNote}
                                      </Typography.Text>
                                    </Space>
                                    <Space size={6} wrap>
                                      {est.isInsufficient && (
                                        <Tag color="warning" style={{ marginInlineEnd: 0 }}>
                                          低于最少人数 {est.minCount}
                                        </Tag>
                                      )}
                                      {est.isTruncated && est.truncationNote && (
                                        <Tag color="processing" style={{ marginInlineEnd: 0 }}>
                                          {est.truncationNote}
                                        </Tag>
                                      )}
                                    </Space>
                                  </div>
                                );
                              }}
                            </Form.Item>
                            <Form.Item noStyle shouldUpdate>
                              {() => {
                                const rMode =
                                  form.getFieldValue(["roles_list", field.name, "mode"]) ||
                                  "by_tags";
                                if (rMode !== "by_task_set") return null;
                                const selectedTsId = form.getFieldValue([
                                  "roles_list",
                                  field.name,
                                  "task_set_id",
                                ]) as number | undefined;
                                const matchedTs =
                                  selectedTsId != null
                                    ? taskSetMap.get(selectedTsId)
                                    : undefined;
                                if (taskSetsError) {
                                  return (
                                    <Alert
                                      type="error"
                                      showIcon
                                      style={{ marginTop: 8 }}
                                      message="任务集合列表加载失败（未加载完整），已保留原选择，请点击重试"
                                      action={
                                        <Button
                                          size="small"
                                          onClick={() => void refetchTaskSets()}
                                        >
                                          重试
                                        </Button>
                                      }
                                    />
                                  );
                                }
                                if (taskSetsLoaded && selectedTsId != null && !matchedTs) {
                                  return (
                                    <Alert
                                      type="error"
                                      showIcon
                                      style={{ marginTop: 8 }}
                                      message={`任务集合 #${selectedTsId} 已删除或无权访问，请重新选择有效集合后再保存`}
                                    />
                                  );
                                }
                                if (matchedTs && !matchedTs.is_active) {
                                  return (
                                    <Alert
                                      type="warning"
                                      showIcon
                                      style={{ marginTop: 8 }}
                                      message={`任务集合 "${matchedTs.name}" (#${matchedTs.id}) 已停用，保存与运行均会被拒绝，请先启用该集合或改选其他集合`}
                                    />
                                  );
                                }
                                if (matchedTs && matchedTs.account_count === 0) {
                                  return (
                                    <Alert
                                      type="warning"
                                      showIcon
                                      style={{ marginTop: 8 }}
                                      message="当前集合暂无绑定账号，可保存草稿，但运行前需先绑定有效账号"
                                    />
                                  );
                                }
                                return null;
                              }}
                            </Form.Item>
                          </Card>
                        ))}
                      </div>
                    )}
                  </Form.List>
                ),
              },
              {
                key: "steps",
                label: "主步骤流",
                forceRender: true,
                children: renderDualModeStepsTab(false),
              },
              {
                key: "schedule",
                label: "定时与周期配额",
                forceRender: true,
                children: (
                  <PlaybookScheduleEditor
                    value={scheduleQuota}
                    onChange={setScheduleQuota}
                    appTimezone={editRecord?.app_timezone ?? defaultAppTimezone}
                  />
                ),
              },
              {
                key: "output_templates",
                label: `共用输出模板 (${outputTemplateMounts.length})`,
                forceRender: true,
                children: (
                  <Space direction="vertical" size={12} style={{ width: "100%" }}>
                    <Alert
                      type="info"
                      showIcon
                      message="共用输出模板会在每次运行展开时自动生效，不会改写「主步骤流」中的原始步骤，保持可视化步骤编辑器完全无损。若某步骤本身已配置步骤级前置唤醒，则优先使用步骤自带配置，不会重复发两次唤醒消息。"
                    />
                    <Space wrap>
                      <Select
                        style={{ width: 360 }}
                        placeholder="选择要挂载的共用输出模板"
                        value={selectedAddTplId}
                        onChange={(v) => setSelectedAddTplId(v)}
                        options={allOutputTemplates.map((t) => ({
                          value: t.id,
                          label: `${t.name}（${getDisplayMeta(OUTPUT_TEMPLATE_TYPE_LABELS, t.template_type).label}${t.is_active ? "" : " · 已停用"}）`,
                        }))}
                      />
                      <Button
                        type="primary"
                        icon={<PlusOutlined />}
                        disabled={!selectedAddTplId}
                        onClick={() => {
                          if (!selectedAddTplId) return;
                          const tpl = outputTemplateMap.get(selectedAddTplId);
                          if (!tpl) return;
                          const mp = tpl.default_mount_point;
                          const exists = outputTemplateMounts.some(
                            (m) => m.template_id === tpl.id && m.mount_point === mp
                          );
                          if (exists) {
                            message.warning("该模板已在同一挂载位置挂载，无需重复添加");
                            return;
                          }
                          setOutputTemplateMounts((prev) => [
                            ...prev,
                            { template_id: tpl.id, mount_point: mp, enabled: true },
                          ]);
                          setSelectedAddTplId(undefined);
                        }}
                      >
                        挂载到当前剧本
                      </Button>
                      <Button
                        icon={<AppstoreAddOutlined />}
                        onClick={() => setTplModalOpen(true)}
                      >
                        管理全部共用模板
                      </Button>
                    </Space>

                    {outputTemplateMounts.length === 0 ? (
                      <Card size="small">
                        <Typography.Text type="secondary">
                          暂未挂载共用输出模板。可从上方下拉选择内置的「长修行防吞消息唤醒」或自定义片段模板。
                        </Typography.Text>
                      </Card>
                    ) : (
                      <Space direction="vertical" size={8} style={{ width: "100%" }}>
                        {outputTemplateMounts.map((m, idx) => {
                          const tpl = outputTemplateMap.get(m.template_id);
                          const mpOptions: Array<{ value: OutputTemplateMountPoint; label: string }> =
                            tpl?.template_type === "pre_send_warmup"
                              ? [{ value: "before_first_send", label: "首条发信前" }]
                              : [
                                  { value: "before_steps", label: "主流程开始前" },
                                  { value: "after_steps", label: "主流程结束后" },
                                ];
                          return (
                            <Card key={`${m.template_id}-${m.mount_point}-${idx}`} size="small">
                              <div
                                style={{
                                  display: "flex",
                                  justifyContent: "space-between",
                                  alignItems: "center",
                                  gap: 12,
                                  flexWrap: "wrap",
                                }}
                              >
                                <Space size={8} wrap>
                                  <Tag color="blue">#{idx + 1}</Tag>
                                  <Typography.Text strong>
                                    {tpl ? tpl.name : `模板 #${m.template_id}`}
                                  </Typography.Text>
                                  {tpl && (
                                    <Tag
                                      color={
                                        getDisplayMeta(
                                          OUTPUT_TEMPLATE_TYPE_LABELS,
                                          tpl.template_type
                                        ).color
                                      }
                                    >
                                      {
                                        getDisplayMeta(
                                          OUTPUT_TEMPLATE_TYPE_LABELS,
                                          tpl.template_type
                                        ).label
                                      }
                                    </Tag>
                                  )}
                                  {tpl && !tpl.is_active && <Tag color="warning">模板全局已停用</Tag>}
                                </Space>
                                <Space size={8} wrap>
                                  <Select
                                    size="small"
                                    style={{ width: 145 }}
                                    value={m.mount_point}
                                    options={mpOptions}
                                    onChange={(nextMp) =>
                                      setOutputTemplateMounts((prev) =>
                                        prev.map((item, i) =>
                                          i === idx ? { ...item, mount_point: nextMp } : item
                                        )
                                      )
                                    }
                                  />
                                  <Switch
                                    size="small"
                                    checked={m.enabled}
                                    checkedChildren="启用"
                                    unCheckedChildren="停用"
                                    onChange={(checked) =>
                                      setOutputTemplateMounts((prev) =>
                                        prev.map((item, i) =>
                                          i === idx ? { ...item, enabled: checked } : item
                                        )
                                      )
                                    }
                                  />
                                  <Button
                                    size="small"
                                    icon={<ArrowUpOutlined />}
                                    disabled={idx === 0}
                                    onClick={() =>
                                      setOutputTemplateMounts((prev) => {
                                        const arr = [...prev];
                                        [arr[idx - 1], arr[idx]] = [arr[idx], arr[idx - 1]];
                                        return arr;
                                      })
                                    }
                                  />
                                  <Button
                                    size="small"
                                    icon={<ArrowDownOutlined />}
                                    disabled={idx === outputTemplateMounts.length - 1}
                                    onClick={() =>
                                      setOutputTemplateMounts((prev) => {
                                        const arr = [...prev];
                                        [arr[idx], arr[idx + 1]] = [arr[idx + 1], arr[idx]];
                                        return arr;
                                      })
                                    }
                                  />
                                  <Button
                                    size="small"
                                    danger
                                    icon={<DeleteOutlined />}
                                    onClick={() =>
                                      setOutputTemplateMounts((prev) =>
                                        prev.filter((_, i) => i !== idx)
                                      )
                                    }
                                  />
                                </Space>
                              </div>
                              {tpl?.template_type === "pre_send_warmup" && (
                                <Typography.Text
                                  type="secondary"
                                  style={{ fontSize: 12, display: "block", marginTop: 6 }}
                                >
                                  效果预览：每个账号发出首条正式指令前，先发送「
                                  {tpl.config.pre_send_command}」并停顿{" "}
                                  {tpl.config.pre_send_delay_seconds ?? 1.5} 秒
                                </Typography.Text>
                              )}
                              {tpl?.template_type === "step_snippet" && (
                                <Typography.Text
                                  type="secondary"
                                  style={{ fontSize: 12, display: "block", marginTop: 6 }}
                                >
                                  效果预览：在「
                                  {getDisplayMeta(OUTPUT_TEMPLATE_MOUNT_LABELS, m.mount_point).label}
                                  」自动插入 {tpl.config.steps?.length ?? 0} 条步骤
                                </Typography.Text>
                              )}
                            </Card>
                          );
                        })}
                      </Space>
                    )}
                  </Space>
                ),
              },
              {
                key: "cleanup",
                label: "失败清理步骤",
                forceRender: true,
                children: renderDualModeStepsTab(true),
              },
            ]}
          />
        </Form>
      </Modal>

      {/* 执行参数、周期配额与限流容量确认弹窗 */}
      <Modal
        title={`执行剧本：${runModalRecord?.name ?? ""}`}
        open={Boolean(runModalRecord)}
        width={660}
        onCancel={() => {
          setRunModalRecord(null);
          setRunModalBlockedMsg(null);
          setForceIgnoreRateLimit(false);
          setRunModalQuotaStatus(null);
          setRunModalQuotaMsg(null);
          setForceIgnoreQuota(false);
        }}
        onOk={handleConfirmRunModal}
        okText={needAnyForceConfirm ? "确认强制放行并执行" : "开始执行"}
        okButtonProps={{
          danger: needAnyForceConfirm,
          disabled: !canConfirmRun,
          loading: runNowMut.isPending,
        }}
      >
        {needForceQuota && (
          <Alert
            type="warning"
            showIcon
            style={{ marginBottom: 14 }}
            message={
              runModalQuotaStatus?.external_cooldown_active
                ? "Bot 次数已满冷却提醒"
                : "周期执行配额已满提醒"
            }
            description={
              <div>
                <div>{runModalQuotaMsg || "该剧本当前已达到执行次数上限或处于冷却期。"}</div>
                {runModalQuotaStatus && (
                  <div style={{ marginTop: 6, fontSize: 12 }}>
                    {runModalQuotaStatus.quota_period !== "none" &&
                      runModalQuotaStatus.quota_max_runs != null && (
                        <span>
                          本地配额进度：已完成 {runModalQuotaStatus.completed_count} 次，在途{" "}
                          {runModalQuotaStatus.active_count} 次（上限{" "}
                          {runModalQuotaStatus.quota_max_runs} 次）
                        </span>
                      )}
                    {runModalQuotaStatus.external_cooldown_active &&
                      runModalQuotaStatus.cooldown_until && (
                        <span>
                          {runModalQuotaStatus.quota_period !== "none" &&
                          runModalQuotaStatus.quota_max_runs != null
                            ? " ｜ "
                            : ""}
                          冷却截止：
                          {formatIsoInTimeZone(
                            runModalQuotaStatus.cooldown_until,
                            runModalQuotaStatus.timezone || defaultAppTimezone,
                            "MM-DD HH:mm"
                          )}
                          （{runModalQuotaStatus.timezone || defaultAppTimezone}）
                        </span>
                      )}
                    {runModalQuotaStatus.next_reset_at &&
                      !runModalQuotaStatus.external_cooldown_active && (
                        <span>
                          {" ｜ "}下次重置：
                          {formatIsoInTimeZone(
                            runModalQuotaStatus.next_reset_at,
                            runModalQuotaStatus.timezone || defaultAppTimezone,
                            "MM-DD HH:mm"
                          )}
                          （{runModalQuotaStatus.timezone || defaultAppTimezone}）
                        </span>
                      )}
                    {(runModalQuotaStatus.cooled_account_count ?? 0) > 0 && (
                      <div style={{ marginTop: 4 }}>
                        已冷却账号数：{runModalQuotaStatus.cooled_account_count}（ID:{" "}
                        {runModalQuotaStatus.cooled_account_ids?.join(", ")}）
                      </div>
                    )}
                    {runModalRecord &&
                      (runModalQuotaStatus.external_cooldown_active ||
                        (runModalQuotaStatus.cooled_account_count ?? 0) > 0) && (
                        <div style={{ marginTop: 8 }}>
                          <Button
                            size="small"
                            loading={
                              clearCooldownMut.isPending &&
                              clearCooldownMut.variables?.id === runModalRecord.id
                            }
                            onClick={() => clearCooldownMut.mutate({ id: runModalRecord.id })}
                          >
                            立即清除次数已满冷却
                          </Button>
                        </div>
                      )}
                  </div>
                )}
              </div>
            }
          />
        )}

        {hasPartialAccountCooldownInModal && runModalQuotaStatus && (
          <Alert
            type="info"
            showIcon
            style={{ marginBottom: 14 }}
            message="部分账号处于次数已满冷却（可直接执行，运行期将自动排除冷却账号）"
            description={
              <div style={{ fontSize: 12 }}>
                <div>
                  已冷却账号数：{runModalQuotaStatus.cooled_account_count}（ID:{" "}
                  {runModalQuotaStatus.cooled_account_ids?.join(", ")}）
                  {runModalQuotaStatus.cooldown_until && (
                    <>
                      {" ｜ "}冷却截止：
                      {formatIsoInTimeZone(
                        runModalQuotaStatus.cooldown_until,
                        runModalQuotaStatus.timezone || defaultAppTimezone,
                        "MM-DD HH:mm"
                      )}
                      （{runModalQuotaStatus.timezone || defaultAppTimezone}）
                    </>
                  )}
                </div>
                {runModalQuotaStatus.cooldown_reason && (
                  <div style={{ marginTop: 4 }}>
                    原因：{runModalQuotaStatus.cooldown_reason}
                  </div>
                )}
                {runModalRecord && (
                  <div style={{ marginTop: 8 }}>
                    <Button
                      size="small"
                      loading={
                        clearCooldownMut.isPending &&
                        clearCooldownMut.variables?.id === runModalRecord.id
                      }
                      onClick={() => clearCooldownMut.mutate({ id: runModalRecord.id })}
                    >
                      立即清除次数已满冷却
                    </Button>
                  </div>
                )}
              </div>
            }
          />
        )}

        {runModalCapacity && !runModalCapacity.is_sufficient && (
          needForceRateLimit ? (
            <Alert
              type="error"
              showIcon
              style={{ marginBottom: 14 }}
              message="三层限流容量预检告警"
              description={
                <div>
                  <div>{runModalBlockedMsg || runModalCapacity.warning}</div>
                  <div style={{ marginTop: 6, fontSize: 12 }}>
                    当前限流（{runModalCapacity.rate_window_seconds}s 滑窗）：
                    群 {formatRateLimit(runModalCapacity.group_rate_limit)} / 全局{" "}
                    {formatRateLimit(runModalCapacity.global_rate_limit)} / 单号{" "}
                    {formatRateLimit(runModalCapacity.account_rate_limit)}
                    {runModalCapacity.estimated_peak_group_messages != null && (
                      <>
                        {" ｜ "}预计峰值：群 {runModalCapacity.estimated_peak_group_messages} 条，单号{" "}
                        {runModalCapacity.estimated_peak_account_messages ?? "-"} 条
                      </>
                    )}
                    {runModalCapacity.count_unknown_roles.length > 0 && (
                      <>
                        {" ｜ "}人数未知角色：{runModalCapacity.count_unknown_roles.join(", ")}
                      </>
                    )}
                  </div>
                  <div style={{ marginTop: 6, fontSize: 12 }}>
                    可前往{" "}
                    <Link to="/system-settings" onClick={() => setRunModalRecord(null)}>
                      系统设置 → 发送限流
                    </Link>{" "}
                    即时调高阈值或将单层设为 0（不限），保存即刻生效无需重启。
                  </div>
                </div>
              }
            />
          ) : (
            <Alert
              type="info"
              showIcon
              style={{ marginBottom: 14 }}
              message="启动时将实时核验任务集合人数与限流容量"
              description={
                <div>
                  <div>
                    当前剧本含未设人数上限的任务集合角色（
                    {runModalCapacity.count_unknown_roles.join(", ")}
                    ），提交后后端将实时查询集合内可用账号并校验三层限流；若确有超限再提示是否强制放行。
                  </div>
                </div>
              }
            />
          )
        )}

        {runModalVars.length > 0 && (
          <Card
            size="small"
            title="本次运行参数（仅提交明确修改项，未改项严格沿用剧本原值与原类型）"
            style={{ marginBottom: 12 }}
          >
            {runModalVars.map((row, idx) => {
              const updateRunRow = (nextType: VarValueType | "json", nextVal: string) => {
                const next = [...runModalVars];
                next[idx] = {
                  ...row,
                  valueType: nextType,
                  value: nextVal,
                  dirty: nextType !== row.initialType || nextVal !== row.initialValue,
                };
                setRunModalVars(next);
              };
              return (
                <Space
                  key={row.key}
                  align="start"
                  style={{ display: "flex", marginBottom: 8 }}
                  wrap
                >
                  <Typography.Text strong style={{ width: 130, display: "inline-block" }}>
                    {row.key}
                  </Typography.Text>
                  <Select
                    size="small"
                    style={{ width: 88 }}
                    value={row.valueType}
                    options={RUN_VAR_TYPE_OPTIONS}
                    onChange={(nextType: VarValueType | "json") => {
                      const nextVal =
                        nextType === "null"
                          ? ""
                          : nextType === "boolean"
                          ? row.value === "true"
                            ? "true"
                            : "false"
                          : row.value;
                      updateRunRow(nextType, nextVal);
                    }}
                  />
                  {row.valueType === "boolean" ? (
                    <Select
                      size="small"
                      style={{ width: 270 }}
                      value={row.value === "true" ? "true" : "false"}
                      options={[
                        { label: "true", value: "true" },
                        { label: "false", value: "false" },
                      ]}
                      onChange={(val) => updateRunRow("boolean", val)}
                    />
                  ) : row.valueType === "null" ? (
                    <Input size="small" style={{ width: 270 }} value="null" disabled />
                  ) : row.valueType === "json" ? (
                    <Input.TextArea
                      size="small"
                      autoSize={{ minRows: 1, maxRows: 4 }}
                      style={{ width: 270, fontFamily: "monospace" }}
                      value={row.value}
                      onChange={(e) => updateRunRow("json", e.target.value)}
                    />
                  ) : (
                    <Input
                      size="small"
                      style={{ width: 270 }}
                      value={row.value}
                      onChange={(e) => updateRunRow(row.valueType, e.target.value)}
                    />
                  )}
                  {row.dirty && <Tag color="blue">已改值</Tag>}
                </Space>
              );
            })}
          </Card>
        )}

        <Card
          size="small"
          title="执行次数与循环间隔（单次 / 循环合一）"
          style={{ marginBottom: 12 }}
        >
          <Space direction="vertical" size={10} style={{ width: "100%" }}>
            <Space align="center" wrap size={12}>
              <span>执行次数：</span>
              <InputNumber
                min={1}
                max={50}
                precision={0}
                value={runLoopCount}
                onChange={(v) => setRunLoopCount(Number(v ?? 1))}
                style={{ width: 110 }}
                addonAfter="次"
              />
              <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                默认 1 次为普通单次执行；填 2~50 次将按轮次循环执行并在轮间自动释放账号锁
              </Typography.Text>
            </Space>

            {runLoopCount > 1 && (
              <>
                <Space align="center" wrap size={12}>
                  <span>轮间间隔：</span>
                  <InputNumber
                    min={runIntervalUnit === "minutes" ? 1 : 5}
                    max={runIntervalUnit === "minutes" ? 1440 : 86400}
                    precision={0}
                    value={runIntervalValue}
                    onChange={(v) => setRunIntervalValue(Number(v ?? 5))}
                    style={{ width: 130 }}
                  />
                  <Radio.Group
                    size="small"
                    value={runIntervalUnit}
                    optionType="button"
                    onChange={(e) => {
                      const nextUnit = e.target.value as "seconds" | "minutes";
                      if (nextUnit === "minutes" && runIntervalUnit === "seconds") {
                        setRunIntervalValue(Math.max(1, Math.round(runIntervalValue / 60)));
                      } else if (nextUnit === "seconds" && runIntervalUnit === "minutes") {
                        setRunIntervalValue(Math.max(5, runIntervalValue * 60));
                      }
                      setRunIntervalUnit(nextUnit);
                    }}
                    options={[
                      { label: "秒", value: "seconds" },
                      { label: "分钟", value: "minutes" },
                    ]}
                  />
                  <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                    支持 5 秒 ~ 24 小时，等待期间不占用账号锁
                  </Typography.Text>
                </Space>

                <Space align="center" size={8}>
                  <Switch
                    size="small"
                    checked={runContinueOnError}
                    onChange={setRunContinueOnError}
                  />
                  <span style={{ fontSize: 13 }}>
                    单轮普通失败后继续执行下一轮（遇反挂机验证暂停、手动停止或系统维护排空一律立即终止）
                  </span>
                </Space>

                {runModalQuotaStatus &&
                  runModalQuotaStatus.quota_period !== "none" &&
                  runModalQuotaStatus.remaining_count != null &&
                  !runModalQuotaStatus.is_exhausted &&
                  runLoopCount > runModalQuotaStatus.remaining_count && (
                    <Alert
                      type="warning"
                      showIcon
                      message={`当前周期剩余配额仅 ${runModalQuotaStatus.remaining_count} 次，少于计划的 ${runLoopCount} 轮`}
                      description="每轮开始前都会重新核对剩余配额；未勾选忽略配额时，跑完剩余配额后会自动停止后续轮次。"
                    />
                  )}
              </>
            )}
          </Space>
        </Card>

        <Space direction="vertical" size={8} style={{ width: "100%" }}>
          {needForceQuota && (
            <Checkbox
              checked={forceIgnoreQuota}
              onChange={(e) => setForceIgnoreQuota(e.target.checked)}
            >
              忽略本周期次数配额限制，本次强制手动执行（将记录强推留痕）
            </Checkbox>
          )}
          {needForceRateLimit && (
            <Checkbox
              checked={forceIgnoreRateLimit}
              onChange={(e) => setForceIgnoreRateLimit(e.target.checked)}
            >
              我已知晓容量风险，本次跳过启动预检强制放行（运行期仍严格受真实 RateLimiter 保护，撞限将中止失败）
            </Checkbox>
          )}
        </Space>
      </Modal>

      {/* 在线正则测试器 */}
      <Modal
        title="Bot 回复正则提取在线测试器（子进程安全超时保护）"
        open={regexOpen}
        width={780}
        onCancel={() => {
          setRegexOpen(false);
          setRegexResult(null);
        }}
        onOk={() => regexForm.submit()}
        okText="运行测试"
        confirmLoading={regexMut.isPending}
      >
        <Form form={regexForm} layout="vertical" onFinish={handleTestRegexSubmit}>
          <Form.Item name="sample_text" label="Bot 回复文本样例" rules={[{ required: true }]}>
            <Input.TextArea rows={3} />
          </Form.Item>
          <Form.Item name="extract_vars_json" label="提取正则 JSON（变量名 -> 正则）">
            <Input.TextArea rows={3} />
          </Form.Item>
          <Space style={{ width: "100%" }} size="middle" align="start">
            <Form.Item name="required_vars" label="必填变量" style={{ flex: 1 }}>
              <Select mode="tags" />
            </Form.Item>
            <Form.Item name="success_keywords" label="成功关键词" style={{ flex: 1 }}>
              <Select mode="tags" />
            </Form.Item>
          </Space>
          <Space style={{ width: "100%" }} size="middle" align="start">
            <Form.Item name="failure_keywords" label="失败关键词" style={{ flex: 1 }}>
              <Select mode="tags" />
            </Form.Item>
            <Form.Item name="human_verify_keywords" label="反挂机验证关键词" style={{ flex: 1 }}>
              <Select mode="tags" />
            </Form.Item>
          </Space>
          <Space style={{ width: "100%" }} size="middle" align="start">
            <Form.Item
              name="quota_exhausted_keywords"
              label="次数已满关键词（可选）"
              style={{ flex: 1 }}
            >
              <Select mode="tags" placeholder="如 已打满, 今日次数已满" />
            </Form.Item>
            <Form.Item
              name="quota_exhausted_regex"
              label="次数已满正则（可选）"
              style={{ flex: 1 }}
            >
              <Input
                placeholder="如 今日[^。\n]{0,40}已打满\s*[（(]\s*(\d+)\s*/\s*(\d+)\s*局?\s*[)）]"
                style={{ fontFamily: "monospace" }}
              />
            </Form.Item>
          </Space>
          <Space style={{ width: "100%" }} size="middle" align="start">
            <Form.Item name="retry_keywords" label="占用/重试关键词（可选）" style={{ flex: 1 }}>
              <Select mode="tags" placeholder="如 正在占用, 稍后重试" />
            </Form.Item>
            <Form.Item name="retry_delay_regex" label="等待时长正则（可选）" style={{ flex: 1 }}>
              <Input placeholder="如 稍等\s*(\d+)\s*分钟" style={{ fontFamily: "monospace" }} />
            </Form.Item>
          </Space>
          <Space style={{ width: "100%" }} size="middle" align="start" wrap>
            <Form.Item name="retry_delay_unit" label="时长单位">
              <Select
                style={{ width: 120 }}
                options={[
                  { label: "分钟", value: "minutes" },
                  { label: "秒", value: "seconds" },
                ]}
              />
            </Form.Item>
            <Form.Item name="retry_delay_buffer_seconds" label="缓冲(s)">
              <InputNumber min={0} max={600} style={{ width: 110 }} />
            </Form.Item>
            <Form.Item name="retry_default_delay_seconds" label="兜底(s)">
              <InputNumber min={1} max={3600} style={{ width: 110 }} />
            </Form.Item>
            <Form.Item name="retry_max_delay_seconds" label="上限(s)">
              <InputNumber min={1} max={3600} style={{ width: 110 }} />
            </Form.Item>
          </Space>
        </Form>
        {regexResult && (
          <Card size="small" title="测试结果" style={{ marginTop: 12 }}>
            <Descriptions size="small" column={1} bordered>
              <Descriptions.Item label="判定状态">
                <Tag
                  color={
                    regexResult.matched_status === "success"
                      ? "green"
                      : regexResult.matched_status === "retry" ||
                        regexResult.matched_status === "quota_exhausted"
                      ? "orange"
                      : "red"
                  }
                >
                  {regexResult.matched_status === "quota_exhausted"
                    ? "quota_exhausted（次数已满）"
                    : regexResult.matched_status}
                </Tag>
              </Descriptions.Item>
              {regexResult.matched_quota_regex && (
                <Descriptions.Item label="命中次数已满正则">
                  <code>{regexResult.matched_quota_regex}</code>
                </Descriptions.Item>
              )}
              {regexResult.matched_status === "retry" &&
                regexResult.retry_delay_seconds !== null &&
                regexResult.retry_delay_seconds !== undefined && (
                  <Descriptions.Item label="预计重试等待">
                    {regexResult.retry_delay_seconds} 秒
                    {regexResult.parsed_retry_delay_value !== null &&
                    regexResult.parsed_retry_delay_value !== undefined
                      ? `（正则提取数值：${regexResult.parsed_retry_delay_value}）`
                      : "（使用兜底或上限钳位）"}
                  </Descriptions.Item>
                )}
              <Descriptions.Item label="提取变量">
                <code>{JSON.stringify(regexResult.extracted_vars)}</code>
              </Descriptions.Item>
              {regexResult.missing_required_vars.length > 0 && (
                <Descriptions.Item label="缺失必填变量">
                  {regexResult.missing_required_vars.join(", ")}
                </Descriptions.Item>
              )}
              {regexResult.matched_keywords.length > 0 && (
                <Descriptions.Item label="命中关键词">
                  {regexResult.matched_keywords.join(", ")}
                </Descriptions.Item>
              )}
              {regexResult.errors.length > 0 && (
                <Descriptions.Item label="错误">
                  <Typography.Text type="danger">{regexResult.errors.join("; ")}</Typography.Text>
                </Descriptions.Item>
              )}
            </Descriptions>
          </Card>
        )}
      </Modal>

      {/* 导入命令集 JSON 弹窗 */}
      <Modal
        title="导入命令集 JSON（Command Set Bundle v1）"
        open={importOpen}
        width={820}
        onCancel={closeImportModal}
        footer={[
          <Button key="cancel" onClick={closeImportModal}>
            取消
          </Button>,
          <Button
            key="preview"
            loading={pendingImport?.dryRun === true}
            disabled={Boolean(pendingImport)}
            onClick={() => handleImportSubmit(true)}
          >
            校验预览 (dry_run)
          </Button>,
          <Button
            key="apply"
            type="primary"
            danger={importConflictMode === "overwrite"}
            loading={pendingImport?.dryRun === false}
            disabled={Boolean(pendingImport)}
            onClick={() => handleImportSubmit(false)}
          >
            确认导入并应用
          </Button>,
        ]}
      >
        <Alert
          type="info"
          showIcon
          style={{ marginBottom: 12 }}
          message="请直接粘贴以 schema_version: '1.0' 为根键的原始命令集 JSON；支持先预览新增/更新/跳过 Diff 再正式落库（默认保护已有定时与账号配置）。"
        />
        <Card size="small" title="冲突处理模式（命中本地已有 code 时）" style={{ marginBottom: 12 }}>
          <Radio.Group
            value={importConflictMode}
            onChange={(e) =>
              handleImportConflictModeChange(e.target.value as CommandSetConflictMode)
            }
            style={{ width: "100%" }}
          >
            <Space direction="vertical" size={8} style={{ width: "100%" }}>
              <Radio value="preserve">
                <Space size={6} wrap>
                  <Typography.Text strong>保留本地配置，仅升级剧本步骤</Typography.Text>
                  <Tag color="green">推荐</Tag>
                </Space>
                <div>
                  <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                    已有定时任务直接跳过；已有协同剧本保留定时、账号/角色、群组、Bot、启停、配额、本地变量与名称，仅更新步骤逻辑并补入新增角色/变量。
                  </Typography.Text>
                </div>
              </Radio>
              <Radio value="skip">
                <Typography.Text strong>仅导入新增项（跳过全部已有）</Typography.Text>
                <div>
                  <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                    所有本地已存在的定时任务与协同剧本均跳过不动，仅创建导入包中的新条目。
                  </Typography.Text>
                </div>
              </Radio>
              <Radio value="overwrite">
                <Space size={6} wrap>
                  <Typography.Text strong>全量覆盖已有配置（用于备份恢复）</Typography.Text>
                  <Tag color="orange">谨慎</Tag>
                </Space>
                <div>
                  <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                    按导入 JSON 全量覆盖已有任务与剧本的定时、账号、群组、启停等配置，并重新同步调度器。
                  </Typography.Text>
                </div>
              </Radio>
            </Space>
          </Radio.Group>
          {importConflictMode === "overwrite" && (
            <Alert
              type="warning"
              showIcon
              style={{ marginTop: 10 }}
              message="高风险提示：当前已选择「全量覆盖」模式"
              description="将覆盖已有任务与剧本的定时配置、账号绑定、群组与启停开关，请确认这是备份恢复操作。"
            />
          )}
        </Card>
        {importError && (
          <Alert
            type="error"
            showIcon
            closable
            onClose={() => setImportError(null)}
            style={{ marginBottom: 12 }}
            message={importError.title}
            description={
              <div style={{ whiteSpace: "pre-wrap", wordBreak: "break-word" }}>
                <div>{importError.detail}</div>
                {importError.savedSummary && (
                  <div style={{ marginTop: 6 }}>{importError.savedSummary}</div>
                )}
                {importError.items && importError.items.length > 0 && (
                  <ul style={{ margin: "6px 0 0", paddingLeft: 18 }}>
                    {importError.items.map((item, idx) => (
                      <li key={idx}>{item}</li>
                    ))}
                  </ul>
                )}
                {importError.recoveryHint && (
                  <div style={{ marginTop: 6 }}>
                    <Typography.Text type="secondary">
                      恢复建议：{importError.recoveryHint}
                    </Typography.Text>
                  </div>
                )}
              </div>
            }
          />
        )}
        <Input.TextArea
          rows={12}
          value={importJsonText}
          onChange={(e) => {
            // 输入变动时递增版本并清理陈旧预览/报错/当前提交态，避免旧请求或旧预览误导后续应用
            importInputRevisionRef.current += 1;
            setImportJsonText(e.target.value);
            if (importError) {
              setImportError(null);
            }
            if (importPreview) {
              setImportPreview(null);
            }
            if (pendingImport) {
              setPendingImport(null);
            }
          }}
          placeholder='{"schema_version": "1.0", "pack_name": "...", "defaults": {...}, "tasks": [...], "playbooks": [...]}'
          style={{ fontFamily: "monospace" }}
        />
        {importPreview && (
          <Card
            size="small"
            title={`变更预览：${importPreview.pack_name}（${IMPORT_CONFLICT_MODE_LABELS[importPreview.conflict_mode] ?? importPreview.conflict_mode}）`}
            style={{ marginTop: 12 }}
          >
            <Space wrap style={{ marginBottom: 8 }}>
              <Tag color="green">新增任务 {importPreview.tasks_created}</Tag>
              <Tag color={importPreview.conflict_mode === "overwrite" ? "orange" : "blue"}>
                更新任务 {importPreview.tasks_updated}
              </Tag>
              <Tag>跳过任务 {importPreview.tasks_skipped ?? 0}</Tag>
              <Tag color="green">新增剧本 {importPreview.playbooks_created}</Tag>
              <Tag color={importPreview.conflict_mode === "overwrite" ? "orange" : "blue"}>
                更新剧本 {importPreview.playbooks_updated}
              </Tag>
              <Tag>跳过剧本 {importPreview.playbooks_skipped ?? 0}</Tag>
            </Space>
            {importPreview.warnings && importPreview.warnings.length > 0 && (
              <Alert
                type="warning"
                showIcon
                style={{ marginBottom: 10 }}
                message={`导入与核对提醒（${importPreview.warnings.length} 条）`}
                description={
                  <ul style={{ margin: 0, paddingLeft: 18 }}>
                    {importPreview.warnings.map((w, idx) => (
                      <li key={idx}>{w}</li>
                    ))}
                  </ul>
                }
              />
            )}
            <Table
              size="small"
              rowKey={(r) => `${r.resource_type}-${r.code}`}
              pagination={false}
              dataSource={importPreview.items}
              columns={[
                {
                  title: "资源类型",
                  dataIndex: "resource_type",
                  width: 110,
                  render: (v: string) => (
                    <Tag>{v === "playbook" ? "协同剧本" : v === "task" ? "定时任务" : v}</Tag>
                  ),
                },
                { title: "唯一标识", dataIndex: "code", width: 180 },
                { title: "名称", dataIndex: "name" },
                {
                  title: "变更动作",
                  dataIndex: "action",
                  width: 165,
                  render: (v: CommandSetDiffItem["action"], record: CommandSetDiffItem) => {
                    const preserved = record.preserved_fields ?? [];
                    if (v === "create") {
                      return <Tag color="green">新增</Tag>;
                    }
                    if (v === "skip") {
                      const tip = preserved
                        .map((k) => PRESERVED_FIELD_LABELS[k] ?? k)
                        .join("、");
                      return (
                        <Tooltip title={tip || "保留原有全部配置，不做修改"}>
                          <Tag>跳过（保留原配置）</Tag>
                        </Tooltip>
                      );
                    }
                    if (preserved.length > 0) {
                      const tip = `已保留：${preserved
                        .map((k) => PRESERVED_FIELD_LABELS[k] ?? k)
                        .join("、")}`;
                      return (
                        <Tooltip title={tip}>
                          <Tag color="blue">更新（保留配置）</Tag>
                        </Tooltip>
                      );
                    }
                    return <Tag color="orange">覆盖更新</Tag>;
                  },
                },
              ]}
            />
          </Card>
        )}
      </Modal>

      {/* 导出命令集 JSON 弹窗 */}
      <Modal
        title="导出当前命令集 JSON"
        open={exportOpen}
        width={820}
        onCancel={() => setExportOpen(false)}
        footer={[
          <Button
            key="copy"
            type="primary"
            onClick={() => {
              void navigator.clipboard.writeText(exportJsonText);
              message.success("已复制到剪贴板");
            }}
          >
            复制 JSON
          </Button>,
          <Button key="close" onClick={() => setExportOpen(false)}>
            关闭
          </Button>,
        ]}
      >
        <Input.TextArea
          rows={16}
          value={exportJsonText}
          readOnly
          style={{ fontFamily: "monospace" }}
        />
      </Modal>

      {/* 运行记录与步骤时间线抽屉 */}
      <Drawer
        title="协同剧本运行记录与循环批次"
        open={runsDrawerOpen}
        width={1000}
        onClose={() => setRunsDrawerOpen(false)}
      >
        {(manualBatchesData?.items?.length ?? 0) > 0 && (
          <Card
            size="small"
            title="循环执行批次（定时 / 手动）"
            style={{ marginBottom: 14 }}
          >
            <Table<PlaybookManualBatch>
              size="small"
              rowKey="id"
              loading={manualBatchesLoading}
              dataSource={manualBatchesData?.items ?? []}
              pagination={false}
              columns={[
                { title: "批次", dataIndex: "id", width: 70, render: (v: number) => `#${v}` },
                {
                  title: "来源",
                  dataIndex: "trigger_source",
                  width: 96,
                  render: (src?: string) => (
                    <Tag color={src === "scheduled" ? "blue" : "default"}>
                      {src === "scheduled" ? "定时循环" : "手动循环"}
                    </Tag>
                  ),
                },
                { title: "剧本名称", dataIndex: "playbook_name", width: 150, ellipsis: true },
                {
                  title: "进度",
                  width: 150,
                  render: (_: unknown, b: PlaybookManualBatch) => (
                    <span>
                      第 {b.current_round}/{b.total_rounds} 轮（成 {b.completed_rounds} / 败{" "}
                      {b.failed_rounds}）
                    </span>
                  ),
                },
                {
                  title: "状态",
                  dataIndex: "status",
                  width: 180,
                  render: (st: string, b: PlaybookManualBatch) => {
                    const m = getDisplayMeta(MANUAL_BATCH_STATUS_LABELS, st);
                    return (
                      <Space size={4} wrap>
                        <Tag color={m.color}>{m.label}</Tag>
                        {st === "waiting_next_round" && b.next_round_at && (
                          <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                            <BatchCountdown nextRoundAt={b.next_round_at} />
                          </Typography.Text>
                        )}
                      </Space>
                    );
                  },
                },
                {
                  title: "说明",
                  dataIndex: "stop_reason",
                  ellipsis: true,
                  render: (v?: string | null) => v || "-",
                },
                {
                  title: "操作",
                  width: 105,
                  render: (_: unknown, b: PlaybookManualBatch) =>
                    ["running", "waiting_next_round"].includes(b.status) ? (
                      <Popconfirm
                        title={`确认停止该${
                          b.trigger_source === "scheduled" ? "定时" : "手动"
                        }循环批次？`}
                        onConfirm={() => cancelBatchMut.mutate(b.id)}
                      >
                        <Button
                          size="small"
                          danger
                          icon={<StopOutlined />}
                          loading={cancelBatchMut.isPending}
                        >
                          停止循环
                        </Button>
                      </Popconfirm>
                    ) : (
                      "-"
                    ),
                },
              ]}
            />
          </Card>
        )}

        <Table
          size="small"
          rowKey="id"
          loading={runsLoading}
          dataSource={runsData?.items ?? []}
          pagination={false}
          columns={[
            { title: "运行编号", dataIndex: "id", width: 82, render: (v: number) => `#${v}` },
            {
              title: "剧本名称",
              dataIndex: "playbook_name",
              width: 190,
              render: (name: string, r: PlaybookRun) => (
                <Space size={4} wrap>
                  <span>{name || "-"}</span>
                  {r.batch_round_index && r.batch_total_rounds && (
                    <Tag color="gold">
                      第 {r.batch_round_index}/{r.batch_total_rounds} 轮
                    </Tag>
                  )}
                </Space>
              ),
            },
            {
              title: "触发方式",
              dataIndex: "trigger_source",
              width: 120,
              render: (v: string, r: PlaybookRun) => (
                <Space size={4} wrap>
                  <Tag color={v === "scheduled" ? "blue" : "default"}>
                    {v === "scheduled" ? "定时自动" : "手动执行"}
                  </Tag>
                  {r.ignore_quota_check && <Tag color="orange">忽略配额</Tag>}
                </Space>
              ),
            },
            {
              title: "状态",
              dataIndex: "status",
              width: 96,
              render: (v: string) => (
                <Tag color={runStatusColor[v] ?? "default"}>
                  {runStatusLabel[v] ?? v}
                </Tag>
              ),
            },
            {
              title: "耗时",
              width: 90,
              render: (_: unknown, r: PlaybookRun) =>
                formatRunDuration(r.started_at, r.completed_at),
            },
            {
              title: "开始时间",
              dataIndex: "started_at",
              width: 140,
              render: (v?: string | null) =>
                v ? formatIsoInTimeZone(v, defaultAppTimezone, "MM-DD HH:mm:ss") : "-",
            },
            {
              title: "操作",
              width: 150,
              render: (_: unknown, r: PlaybookRun) => (
                <Space>
                  <Button size="small" onClick={() => setSelectedRunId(r.id)}>
                    时间线
                  </Button>
                  {["pending", "locking", "running", "waiting", "cleaning"].includes(r.status) && (
                    <Popconfirm
                      title="确认立即中止该运行并释放全员互斥锁？"
                      onConfirm={() => cancelRunMut.mutate(r.id)}
                    >
                      <Button size="small" danger icon={<StopOutlined />}>
                        中止
                      </Button>
                    </Popconfirm>
                  )}
                </Space>
              ),
            },
          ]}
        />

        {runDetail && (
          <Card
            size="small"
            style={{ marginTop: 16 }}
            title={`运行 #${runDetail.id} - ${runDetail.playbook_name || ""} 执行详情`}
            extra={
              <Space size={6}>
                <Tag color={runDetail.trigger_source === "scheduled" ? "blue" : "default"}>
                  {runDetail.trigger_source === "scheduled" ? "定时调度" : "手动执行"}
                </Tag>
                {runDetail.ignore_quota_check && <Tag color="orange">已强推配额</Tag>}
                <Tag color={runStatusColor[runDetail.status] ?? "default"}>
                  {runStatusLabel[runDetail.status] ?? runDetail.status}
                </Tag>
              </Space>
            }
          >
            {runDetail.error_message && (
              <Alert
                type={runDetail.status === "human_paused" ? "error" : "warning"}
                showIcon
                style={{ marginBottom: 12 }}
                message={runDetail.error_message}
              />
            )}
            <Descriptions size="small" column={2} bordered style={{ marginBottom: 16 }}>
              <Descriptions.Item label="开始 / 耗时">
                {runDetail.started_at
                  ? formatIsoInTimeZone(
                      runDetail.started_at,
                      defaultAppTimezone,
                      "YYYY-MM-DD HH:mm:ss"
                    )
                  : "-"}
                {" · "}
                {formatRunDuration(runDetail.started_at, runDetail.completed_at)}
              </Descriptions.Item>
              <Descriptions.Item label="解析角色">
                <code>{JSON.stringify(runDetail.resolved_roles)}</code>
              </Descriptions.Item>
              <Descriptions.Item label="上下文变量" span={2}>
                <code>{JSON.stringify(runDetail.context_vars)}</code>
              </Descriptions.Item>
            </Descriptions>

            <Timeline
              items={runDetail.steps.map((s) => {
                const isSkipped = s.status === "skipped";
                const isLoopBreak = s.step_id.endsWith("/__break__");
                return {
                  color: stepStatusColor[s.status] ?? "gray",
                  children: (
                    <div>
                      <Space wrap>
                        <Tag color={s.phase === "cleanup" ? "orange" : "blue"}>
                          {s.phase === "cleanup" ? "失败清理" : "主流程"}
                        </Tag>
                        <strong style={isSkipped ? { color: "#8c8c8c" } : undefined}>
                          {s.step_id}
                        </strong>
                        <Tag>{stepTypeLabel[s.step_type] ?? s.step_type}</Tag>
                        {isLoopBreak && <Tag color="default">循环提前跳出</Tag>}
                        {s.account_name && <Tag color="cyan">{s.account_name}</Tag>}
                        <Tag color={stepStatusColor[s.status] ?? "default"}>
                          {stepStatusLabel[s.status] ?? s.status}
                        </Tag>
                        {s.duration_ms != null && (
                          <span style={{ fontSize: 12, color: "#888" }}>
                            {s.duration_ms.toFixed(0)}ms
                          </span>
                        )}
                      </Space>
                      {s.rendered_command && (
                        <div style={{ marginTop: 4 }}>
                          {s.step_type === "map_var"
                            ? "映射结果："
                            : s.step_type === "assign_targets"
                            ? "分兵摘要："
                            : s.step_type === "bind_group"
                            ? "路由结果："
                            : s.step_type === "solve_permutation"
                            ? "推理结果："
                            : "发送命令："}
                          <code>{s.rendered_command}</code>
                        </div>
                      )}
                      {s.bot_reply_text && (
                        <div style={{ marginTop: 4, color: "#333", whiteSpace: "pre-wrap" }}>
                          {s.step_type === "map_var" ||
                          s.step_type === "assign_targets" ||
                          s.step_type === "bind_group" ||
                          s.step_type === "solve_permutation"
                            ? "源文本："
                            : "Bot 回复："}
                          {s.bot_reply_text}
                        </div>
                      )}
                      {s.extracted_vars && Object.keys(s.extracted_vars).length > 0 && (
                        <div style={{ marginTop: 4 }}>
                          提取变量：<code>{JSON.stringify(s.extracted_vars)}</code>
                        </div>
                      )}
                      {s.error_message &&
                        (isSkipped ? (
                          <div style={{ marginTop: 4 }}>
                            <Typography.Text type="secondary">
                              {isLoopBreak ? "跳出说明：" : "跳过原因："}
                              {s.error_message}
                            </Typography.Text>
                          </div>
                        ) : (
                          <div style={{ marginTop: 4, color: "#cf1322" }}>
                            错误：{s.error_message}
                          </div>
                        ))}
                    </div>
                  ),
                };
              })}
            />
          </Card>
        )}
      </Drawer>

      <OutputTemplateManagerModal
        open={tplModalOpen}
        onClose={() => setTplModalOpen(false)}
      />
    </Space>
  );
}
