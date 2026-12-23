import { useState } from "react";
import { Link } from "react-router-dom";
import {
  Alert,
  Button,
  Card,
  Checkbox,
  Descriptions,
  Drawer,
  Form,
  Input,
  InputNumber,
  Modal,
  Popconfirm,
  Segmented,
  Select,
  Space,
  Switch,
  Table,
  Tabs,
  Tag,
  Timeline,
  Tooltip,
  Typography,
  message,
} from "antd";
import {
  CodeOutlined,
  DeleteOutlined,
  DownloadOutlined,
  HistoryOutlined,
  PlayCircleOutlined,
  PlusOutlined,
  StopOutlined,
  UploadOutlined,
  WarningOutlined,
} from "@ant-design/icons";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import dayjs from "dayjs";
import type { ApiBusinessError } from "../api/client";
import {
  cancelPlaybookRun,
  createPlaybook,
  deletePlaybook,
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
  type PlaybookRoleConfig,
  type PlaybookRun,
  type PlaybookStep,
  type TestRegexResult,
} from "../api/playbooks";
import {
  exportCommandSet,
  importCommandSet,
  type CommandSetImportResult,
} from "../api/commandSets";
import { fetchGroups, type Group } from "../api/groups";
import { fetchAccounts, type Account } from "../api/accounts";
import { fetchAllTaskSets, type TaskSetSummary } from "../api/taskSets";
import {
  PlaybookStepEditor,
  checkStepsLossless,
} from "../components/PlaybookStepEditor";

type RoleRowForm = {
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
};

const stepStatusColor: Record<string, string> = {
  running: "blue",
  success: "green",
  failed: "red",
  timeout: "orange",
  human_paused: "magenta",
  skipped: "default",
};

function canVarsBeRows(vars: Record<string, unknown>): boolean {
  return Object.values(vars).every(
    (v) =>
      v === null ||
      typeof v === "string" ||
      (typeof v === "number" && Number.isFinite(v)) ||
      typeof v === "boolean"
  );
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

export function Playbooks() {
  const qc = useQueryClient();
  const [editOpen, setEditOpen] = useState(false);
  const [editRecord, setEditRecord] = useState<Playbook | null>(null);
  const [form] = Form.useForm();
  const watchedRoles = Form.useWatch("roles_list", form) as RoleRowForm[] | undefined;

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

  // 执行参数 & 容量告警确认弹窗（D6=B / D7=A；无损保留类型并仅提交明确修改的参数）
  const [runModalRecord, setRunModalRecord] = useState<Playbook | null>(null);
  const [runModalVars, setRunModalVars] = useState<RunVarRowItem[]>([]);
  const [runModalCapacity, setRunModalCapacity] = useState<PlaybookCapacityCheck | null>(null);
  const [runModalBlockedMsg, setRunModalBlockedMsg] = useState<string | null>(null);
  const [forceIgnoreRateLimit, setForceIgnoreRateLimit] = useState(false);

  // 正则测试器弹窗
  const [regexOpen, setRegexOpen] = useState(false);
  const [regexForm] = Form.useForm();
  const [regexResult, setRegexResult] = useState<TestRegexResult | null>(null);

  // 命令集 JSON 导入/导出弹窗
  const [importOpen, setImportOpen] = useState(false);
  const [importJsonText, setImportJsonText] = useState("");
  const [importPreview, setImportPreview] = useState<CommandSetImportResult | null>(null);
  const [exportOpen, setExportOpen] = useState(false);
  const [exportJsonText, setExportJsonText] = useState("");

  // 运行时间线抽屉
  const [runsDrawerOpen, setRunsDrawerOpen] = useState(false);
  const [filterPlaybookId, setFilterPlaybookId] = useState<number | undefined>(undefined);
  const [selectedRunId, setSelectedRunId] = useState<number | null>(null);

  const { data: playbooksData, isLoading } = useQuery({
    queryKey: ["playbooks"],
    queryFn: () => fetchPlaybooks(0, 100),
  });

  const { data: groupsData } = useQuery({
    queryKey: ["groups", "targets"],
    queryFn: () => fetchGroups(0, 100),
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

  const { data: runDetail } = useQuery({
    queryKey: ["playbook-run-detail", selectedRunId],
    queryFn: () => fetchPlaybookRunDetail(selectedRunId!),
    enabled: runsDrawerOpen && selectedRunId !== null,
    refetchInterval: runsDrawerOpen && selectedRunId !== null ? 3000 : false,
  });

  const groups: Group[] = groupsData?.items ?? [];
  const allAccounts: Account[] = accountsData?.items ?? [];
  const allTaskSets: TaskSetSummary[] = taskSetsData ?? [];
  const taskSetMap = new Map<number, TaskSetSummary>(
    allTaskSets.map((ts) => [ts.id, ts])
  );
  const currentRoleNames: string[] = (watchedRoles ?? [])
    .map((r) => (r?.role_name || "").trim())
    .filter(Boolean);

  const createMut = useMutation({
    mutationFn: (payload: Record<string, unknown>) => createPlaybook(payload),
    onSuccess: () => {
      message.success("协同剧本创建成功");
      qc.invalidateQueries({ queryKey: ["playbooks"] });
      setEditOpen(false);
      form.resetFields();
    },
    onError: (err: Error) => message.error(err.message || "创建剧本失败"),
  });

  const updateMut = useMutation({
    mutationFn: ({ id, ...payload }: { id: number } & Record<string, unknown>) =>
      updatePlaybook(id, payload),
    onSuccess: () => {
      message.success("协同剧本更新成功");
      qc.invalidateQueries({ queryKey: ["playbooks"] });
      setEditOpen(false);
      setEditRecord(null);
      form.resetFields();
    },
    onError: (err: Error) => message.error(err.message || "更新剧本失败"),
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
    }: {
      record: Playbook;
      vars?: Record<string, unknown>;
      ignoreRateLimitCheck?: boolean;
    }) => runPlaybookNow(record.id, vars, ignoreRateLimitCheck),
    onSuccess: (res, variables) => {
      message.success(`剧本已启动（Run #${res.run_id}）`);
      setRunModalRecord(null);
      setRunModalBlockedMsg(null);
      setForceIgnoreRateLimit(false);
      setFilterPlaybookId(variables.record.id);
      setSelectedRunId(res.run_id);
      setRunsDrawerOpen(true);
      qc.invalidateQueries({ queryKey: ["playbook-runs"] });
    },
    onError: (err: ApiBusinessError, variables) => {
      const respData = err.responseData as
        | { rate_limit_blocked?: boolean; capacity_check?: PlaybookCapacityCheck }
        | undefined;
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

  const cancelRunMut = useMutation({
    mutationFn: (runId: number) => cancelPlaybookRun(runId),
    onSuccess: (res) => {
      message.success(res.message || "运行已中止并解锁");
      qc.invalidateQueries({ queryKey: ["playbook-runs"] });
      qc.invalidateQueries({ queryKey: ["playbook-run-detail"] });
      qc.invalidateQueries({ queryKey: ["accounts"] });
    },
    onError: (err: Error) => message.error(err.message || "中止运行失败"),
  });

  const regexMut = useMutation({
    mutationFn: testPlaybookRegex,
    onSuccess: (res) => setRegexResult(res),
    onError: (err: Error) => message.error(err.message || "正则测试失败"),
  });

  const importMut = useMutation({
    mutationFn: ({ bundle, dryRun }: { bundle: Record<string, unknown>; dryRun: boolean }) =>
      importCommandSet(bundle, dryRun),
    onSuccess: (res) => {
      setImportPreview(res);
      if (res.dry_run) {
        message.success("校验通过，请核对下方变更预览后确认导入");
      } else {
        message.success(
          `导入成功：任务 +${res.tasks_created}/更新 ${res.tasks_updated}，剧本 +${res.playbooks_created}/更新 ${res.playbooks_updated}`
        );
        qc.invalidateQueries({ queryKey: ["playbooks"] });
        qc.invalidateQueries({ queryKey: ["tasks"] });
        setImportOpen(false);
        setImportPreview(null);
      }
    },
    onError: (err: Error) => message.error(err.message || "命令集导入校验失败"),
  });

  const openCreateModal = () => {
    setEditRecord(null);
    form.resetFields();
    form.setFieldsValue({
      trigger_type: "manual",
      trigger_config: "{}",
      is_active: true,
      exclusive_lock: true,
      max_lock_ttl_seconds: 600,
      cancel_queued_conflict_tasks: false,
      normalize_dot_prefix: true,
      human_verify_keywords: ["自证", "验证码", "举报机器人"],
      roles_list: [
        {
          role_name: "leader",
          mode: "by_tags",
          required_tags: ["大号"],
          exclude_tags: [],
          only_active: true,
          only_idle: true,
          limit: 1,
          min_count: 1,
        },
      ],
    });
    setVarsMode("form");
    setVarsRows([]);
    setVarsJsonText("{}");
    setVarsLockedReason(null);

    const defaultSteps: PlaybookStep[] = [
      {
        id: "step_1",
        type: "send_command",
        target_role: "leader",
        execution_mode: "single",
        command: "",
        on_error: "abort",
      },
    ];
    setStepsMode("form");
    setStepsValue(defaultSteps);
    setStepsJsonText(JSON.stringify(defaultSteps, null, 2));
    setStepsLockedReason(null);

    setCleanupMode("form");
    setCleanupValue([]);
    setCleanupJsonText("[]");
    setCleanupLockedReason(null);

    setEditOpen(true);
  };

  const openEditModal = (record: Playbook) => {
    setEditRecord(record);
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
      trigger_type: record.trigger_type,
      trigger_config: record.trigger_config || "{}",
      daily_window_start: record.daily_window_start ?? undefined,
      daily_window_end: record.daily_window_end ?? undefined,
      is_active: record.is_active,
      exclusive_lock: record.exclusive_lock,
      max_lock_ttl_seconds: record.max_lock_ttl_seconds,
      cancel_queued_conflict_tasks: record.cancel_queued_conflict_tasks,
      normalize_dot_prefix: record.normalize_dot_prefix,
      human_verify_keywords: record.human_verify_keywords ?? ["自证", "验证码", "举报机器人"],
      roles_list: rolesList,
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

  const handleSavePlaybook = (submittedVals: Record<string, unknown>) => {
    try {
      // CR-C07：合并全表单 store（含未切换 Tab 字段），杜绝直接保存基础信息时清空角色
      const vals: Record<string, unknown> = {
        ...form.getFieldsValue(true),
        ...submittedVals,
      };
      const roles: Record<string, PlaybookRoleConfig> = {};
      for (const r of (vals.roles_list as RoleRowForm[]) ?? []) {
        const name = (r.role_name || "").trim();
        if (!name) continue;
        const mode = r.mode ?? "by_tags";
        if (mode === "by_task_set") {
          const tsId = r.task_set_id;
          if (typeof tsId !== "number" || !Number.isInteger(tsId) || tsId < 1) {
            message.error(`角色 "${name}" 请选择一个有效的任务集合`);
            return;
          }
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

      const vars =
        varsMode === "json"
          ? JSON.parse(varsJsonText || "{}")
          : rowsToVarsObject(varsRows);
      const steps =
        stepsMode === "json" ? JSON.parse(stepsJsonText || "[]") : stepsValue;
      const on_failure_steps =
        cleanupMode === "json"
          ? JSON.parse(cleanupJsonText || "[]")
          : cleanupValue;

      const payload: Record<string, unknown> = {
        code: String(vals.code || "").trim(),
        name: String(vals.name || "").trim(),
        description: String(vals.description || ""),
        group_id: vals.group_id ?? null,
        bot_identifier: vals.bot_identifier ? String(vals.bot_identifier).trim() : null,
        trigger_type: vals.trigger_type,
        trigger_config: String(vals.trigger_config || "{}"),
        daily_window_start: vals.daily_window_start
          ? String(vals.daily_window_start).trim()
          : null,
        daily_window_end: vals.daily_window_end ? String(vals.daily_window_end).trim() : null,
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
      };

      if (editRecord) {
        updateMut.mutate({ id: editRecord.id, ...payload });
      } else {
        createMut.mutate(payload);
      }
    } catch (err) {
      message.error(`JSON 格式解析失败：${(err as Error).message}`);
    }
  };

  const handleClickExecute = (record: Playbook) => {
    const hasVars = record.vars && Object.keys(record.vars).length > 0;
    const capInsufficient = record.capacity_check && !record.capacity_check.is_sufficient;
    const staticUnknownOnly = isStaticUnknownOnlyTaskSet(record, record.capacity_check);

    // CR-01：仅含任务集合且静态人数未知（非已知超限）时，无变量直接首发正常请求交后端实查；有变量弹中性参数窗不预勾选强制放行
    if (staticUnknownOnly) {
      if (hasVars) {
        setRunModalRecord(record);
        setRunModalVars(varsObjectToRunRows(record.vars ?? {}));
        setRunModalCapacity(record.capacity_check ?? null);
        setRunModalBlockedMsg(null);
        setForceIgnoreRateLimit(false);
        return;
      }
      runNowMut.mutate({ record });
      return;
    }

    if (hasVars || capInsufficient) {
      setRunModalRecord(record);
      setRunModalVars(varsObjectToRunRows(record.vars ?? {}));
      setRunModalCapacity(record.capacity_check ?? null);
      setRunModalBlockedMsg(
        capInsufficient ? (record.capacity_check?.warning ?? "限流容量不足") : null
      );
      setForceIgnoreRateLimit(false);
      return;
    }
    runNowMut.mutate({ record });
  };

  const handleConfirmRunModal = () => {
    if (!runModalRecord) return;
    const needForce = Boolean(
      runModalBlockedMsg ||
        (runModalCapacity &&
          !runModalCapacity.is_sufficient &&
          !isStaticUnknownOnlyTaskSet(runModalRecord, runModalCapacity))
    );
    if (needForce && !forceIgnoreRateLimit) {
      message.warning("请先勾选确认强制放行限流预检，或前往「系统设置 → 限流与队列」调整限流阈值后重试");
      return;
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
      ignoreRateLimitCheck: needForce ? forceIgnoreRateLimit : false,
    });
  };

  const handleImportSubmit = (dryRun: boolean) => {
    try {
      const parsed = JSON.parse(importJsonText);
      importMut.mutate({ bundle: parsed, dryRun });
    } catch (err) {
      message.error(`JSON 语法错误：${(err as Error).message}`);
    }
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
              } else {
                setStepsValue(next);
              }
            }}
            roleNames={currentRoleNames}
            isCleanup={isCleanup}
            idPrefix={isCleanup ? "cleanup" : "step"}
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

  const columns = [
    { title: "ID", dataIndex: "id", width: 60 },
    {
      title: "剧本名称 / Code",
      width: 210,
      render: (_: unknown, record: Playbook) => (
        <div>
          <div style={{ fontWeight: 600 }}>{record.name}</div>
          <Tag color="geekblue" style={{ marginTop: 2 }}>
            {record.code}
          </Tag>
        </div>
      ),
    },
    {
      title: "目标群 / Bot",
      width: 170,
      render: (_: unknown, record: Playbook) => (
        <div>
          <div>{record.group_name || (record.group_id ? `群组 #${record.group_id}` : "-")}</div>
          {record.bot_identifier && (
            <span style={{ fontSize: 12, color: "#666" }}>{record.bot_identifier}</span>
          )}
        </div>
      ),
    },
    {
      title: "触发与互斥",
      width: 160,
      render: (_: unknown, record: Playbook) => (
        <Space size={4} wrap>
          <Tag>{record.trigger_type}</Tag>
          {record.exclusive_lock && <Tag color="purple">独占锁 {record.max_lock_ttl_seconds}s</Tag>}
          {record.normalize_dot_prefix && <Tag color="gold">。→.</Tag>}
        </Space>
      ),
    },
    {
      title: "角色 / 步骤 / 容量",
      width: 200,
      render: (_: unknown, record: Playbook) => {
        const cap = record.capacity_check;
        return (
          <Space direction="vertical" size={2}>
            <span>
              {Object.keys(record.roles ?? {}).length} 角色 / {record.steps?.length ?? 0} 步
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
      title: "状态",
      width: 80,
      render: (_: unknown, record: Playbook) => (
        <Tag color={record.is_active ? "green" : "orange"}>
          {record.is_active ? "启用" : "暂停"}
        </Tag>
      ),
    },
    {
      title: "上次运行",
      dataIndex: "last_run_at",
      width: 145,
      render: (v?: string | null) => (v ? dayjs(v).format("MM-DD HH:mm:ss") : "-"),
    },
    {
      title: "操作",
      key: "actions",
      width: 310,
      render: (_: unknown, record: Playbook) => (
        <Space wrap>
          <Button
            size="small"
            type="primary"
            icon={<PlayCircleOutlined />}
            loading={runNowMut.isPending}
            onClick={() => handleClickExecute(record)}
          >
            执行
          </Button>
          <Button
            size="small"
            icon={<HistoryOutlined />}
            onClick={() => {
              setFilterPlaybookId(record.id);
              setSelectedRunId(null);
              setRunsDrawerOpen(true);
            }}
          >
            记录
          </Button>
          {record.is_active ? (
            <Button size="small" onClick={() => pauseMut.mutate(record.id)}>
              暂停
            </Button>
          ) : (
            <Button size="small" onClick={() => resumeMut.mutate(record.id)}>
              启用
            </Button>
          )}
          <Button size="small" onClick={() => openEditModal(record)}>
            编辑
          </Button>
          <Popconfirm title="确认删除该协同剧本？" onConfirm={() => deleteMut.mutate(record.id)}>
            <Button size="small" danger>
              删除
            </Button>
          </Popconfirm>
        </Space>
      ),
    },
  ];

  const needForceConfirm = Boolean(
    runModalBlockedMsg ||
      (runModalCapacity &&
        !runModalCapacity.is_sufficient &&
        !isStaticUnknownOnlyTaskSet(runModalRecord, runModalCapacity))
  );

  return (
    <div>
      <h2>协同剧本与动态命令集</h2>
      <Alert
        type="info"
        showIcon
        style={{ marginBottom: 14 }}
        message="与具体玩法完全解耦的通用多账号协同引擎：支持后台从零可视化配置多角色、动态参与名单、有界循环、公告游标续接与归属隔离、正则提取、条件分支、预设映射、时间窗约束与三层限流容量预检。"
      />

      <Space style={{ marginBottom: 16 }} wrap>
        <Button type="primary" icon={<PlusOutlined />} onClick={openCreateModal}>
          新建协同剧本
        </Button>
        <Button
          icon={<UploadOutlined />}
          onClick={() => {
            setImportPreview(null);
            setImportOpen(true);
          }}
        >
          导入命令集 JSON
        </Button>
        <Button icon={<DownloadOutlined />} onClick={() => void handleExport()}>
          导出命令集 JSON
        </Button>
        <Button
          icon={<CodeOutlined />}
          onClick={() => {
            setRegexResult(null);
            regexForm.setFieldsValue({
              sample_text: "【副本】开启成功，房间号：AB-9021，请在60秒内加入",
              extract_vars_json: '{"room_id": "(?:房间[号ID]*|编号)[：:\\\\s#]*([A-Za-z0-9_-]+)"}',
              required_vars: ["room_id"],
              success_keywords: [],
              failure_keywords: ["冷却", "不足"],
              human_verify_keywords: ["自证", "验证码", "举报机器人"],
            });
            setRegexOpen(true);
          }}
        >
          在线正则测试器
        </Button>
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
      </Space>

      <Table
        rowKey="id"
        columns={columns}
        dataSource={playbooksData?.items ?? []}
        loading={isLoading}
        pagination={false}
        scroll={{ x: 1380 }}
      />

      {/* 新建 / 编辑剧本弹窗 */}
      <Modal
        title={editRecord ? `编辑剧本：${editRecord.name}` : "新建协同剧本"}
        open={editOpen}
        width={1060}
        onCancel={() => {
          setEditOpen(false);
          setEditRecord(null);
        }}
        onOk={() => form.submit()}
        confirmLoading={createMut.isPending || updateMut.isPending}
      >
        <Form form={form} layout="vertical" onFinish={handleSavePlaybook}>
          <Tabs
            items={[
              {
                key: "basic",
                label: "基础、变量与风控",
                forceRender: true,
                children: (
                  <>
                    <Space style={{ width: "100%" }} size="middle" align="start">
                      <Form.Item
                        name="code"
                        label="剧本唯一 Code"
                        rules={[{ required: true, message: "必填" }]}
                        style={{ flex: 1 }}
                      >
                        <Input placeholder="如 custom_team_checkin" />
                      </Form.Item>
                      <Form.Item
                        name="name"
                        label="剧本名称"
                        rules={[{ required: true, message: "必填" }]}
                        style={{ flex: 2 }}
                      >
                        <Input placeholder="如 协同签到" />
                      </Form.Item>
                    </Space>
                    <Form.Item name="description" label="描述">
                      <Input />
                    </Form.Item>
                    <Space style={{ width: "100%" }} size="middle" align="start">
                      <Form.Item name="group_id" label="目标群组" style={{ flex: 1 }}>
                        <Select
                          allowClear
                          placeholder="选择目标群"
                          options={groups.map((g) => ({ label: g.name, value: g.id }))}
                        />
                      </Form.Item>
                      <Form.Item name="bot_identifier" label="目标 Bot (@username 或 ID)" style={{ flex: 1 }}>
                        <Input placeholder="@your_game_bot" />
                      </Form.Item>
                    </Space>
                    <Space style={{ width: "100%" }} size="middle" align="start">
                      <Form.Item name="trigger_type" label="触发方式" style={{ width: 160 }}>
                        <Select
                          options={[
                            { label: "manual（手动）", value: "manual" },
                            { label: "interval（间隔）", value: "interval" },
                            { label: "cron（定时）", value: "cron" },
                            { label: "date（一次性）", value: "date" },
                          ]}
                        />
                      </Form.Item>
                      <Form.Item name="trigger_config" label="触发器配置 JSON" style={{ flex: 1 }}>
                        <Input placeholder='{} 或 {"hour": 20, "minute": 0}' />
                      </Form.Item>
                      <Form.Item name="daily_window_start" label="窗口开始" style={{ width: 110 }}>
                        <Input placeholder="08:00" />
                      </Form.Item>
                      <Form.Item name="daily_window_end" label="窗口结束" style={{ width: 110 }}>
                        <Input placeholder="23:30" />
                      </Form.Item>
                    </Space>
                    <Space size="large" wrap>
                      <Form.Item name="exclusive_lock" label="启用账号互斥锁" valuePropName="checked">
                        <Switch />
                      </Form.Item>
                      <Form.Item name="max_lock_ttl_seconds" label="锁最大 TTL(秒)">
                        <InputNumber min={30} max={86400} />
                      </Form.Item>
                      <Form.Item
                        name="cancel_queued_conflict_tasks"
                        label="加锁时取消冲突待发队列"
                        valuePropName="checked"
                      >
                        <Switch />
                      </Form.Item>
                      <Form.Item
                        name="normalize_dot_prefix"
                        label="句号前缀规范化（。→.）"
                        valuePropName="checked"
                      >
                        <Switch />
                      </Form.Item>
                      <Form.Item name="is_active" label="启用" valuePropName="checked">
                        <Switch />
                      </Form.Item>
                    </Space>
                    <Form.Item
                      name="human_verify_keywords"
                      label="反挂机验证暂停关键词（命中即停号并中止，严禁自动解题）"
                    >
                      <Select mode="tags" />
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
                                rules={[{ required: true, message: "必填" }]}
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
                                          style={{ width: 150 }}
                                        >
                                          <Select mode="tags" />
                                        </Form.Item>
                                      </>
                                    );
                                  }
                                  return (
                                    <>
                                      <Form.Item
                                        name={[field.name, "required_tags"]}
                                        label="必须标签"
                                        style={{ width: 200 }}
                                      >
                                        <Select mode="tags" placeholder="如 大号 / 协同小号" />
                                      </Form.Item>
                                      <Form.Item
                                        name={[field.name, "exclude_tags"]}
                                        label="排除标签"
                                        style={{ width: 150 }}
                                      >
                                        <Select mode="tags" />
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
                key: "cleanup",
                label: "失败清理步骤",
                forceRender: true,
                children: renderDualModeStepsTab(true),
              },
            ]}
          />
        </Form>
      </Modal>

      {/* 执行参数与 D6 容量告警确认弹窗 */}
      <Modal
        title={`执行剧本：${runModalRecord?.name ?? ""}`}
        open={Boolean(runModalRecord)}
        width={640}
        onCancel={() => {
          setRunModalRecord(null);
          setRunModalBlockedMsg(null);
          setForceIgnoreRateLimit(false);
        }}
        onOk={handleConfirmRunModal}
        okText={needForceConfirm ? "确认强制放行并执行" : "开始执行"}
        okButtonProps={{
          danger: needForceConfirm,
          disabled: needForceConfirm && !forceIgnoreRateLimit,
          loading: runNowMut.isPending,
        }}
      >
        {runModalCapacity && !runModalCapacity.is_sufficient && (
          needForceConfirm ? (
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

        {needForceConfirm && (
          <Checkbox
            checked={forceIgnoreRateLimit}
            onChange={(e) => setForceIgnoreRateLimit(e.target.checked)}
          >
            我已知晓容量风险，本次跳过启动预检强制放行（运行期仍严格受真实 RateLimiter 保护，撞限将中止失败）
          </Checkbox>
        )}
      </Modal>

      {/* 在线正则测试器 */}
      <Modal
        title="Bot 回复正则提取在线测试器（子进程安全超时保护）"
        open={regexOpen}
        width={760}
        onCancel={() => setRegexOpen(false)}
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
        </Form>
        {regexResult && (
          <Card size="small" title="测试结果" style={{ marginTop: 12 }}>
            <Descriptions size="small" column={1} bordered>
              <Descriptions.Item label="判定状态">
                <Tag color={regexResult.matched_status === "success" ? "green" : "red"}>
                  {regexResult.matched_status}
                </Tag>
              </Descriptions.Item>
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
        onCancel={() => setImportOpen(false)}
        footer={[
          <Button key="cancel" onClick={() => setImportOpen(false)}>
            取消
          </Button>,
          <Button
            key="preview"
            loading={importMut.isPending}
            onClick={() => handleImportSubmit(true)}
          >
            校验预览 (dry_run)
          </Button>,
          <Button
            key="apply"
            type="primary"
            loading={importMut.isPending}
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
          message="请直接粘贴以 schema_version: '1.0' 为根键的原始命令集 JSON；支持先预览新增/更新 Diff 再正式落库（单事务提交后刷新调度）。"
        />
        <Input.TextArea
          rows={12}
          value={importJsonText}
          onChange={(e) => setImportJsonText(e.target.value)}
          placeholder='{"schema_version": "1.0", "pack_name": "...", "defaults": {...}, "tasks": [...], "playbooks": [...]}'
          style={{ fontFamily: "monospace" }}
        />
        {importPreview && (
          <Card size="small" title={`变更预览：${importPreview.pack_name}`} style={{ marginTop: 12 }}>
            <Space style={{ marginBottom: 8 }}>
              <Tag color="green">新增任务 {importPreview.tasks_created}</Tag>
              <Tag color="blue">更新任务 {importPreview.tasks_updated}</Tag>
              <Tag color="green">新增剧本 {importPreview.playbooks_created}</Tag>
              <Tag color="blue">更新剧本 {importPreview.playbooks_updated}</Tag>
            </Space>
            {importPreview.warnings && importPreview.warnings.length > 0 && (
              <Alert
                type="warning"
                showIcon
                style={{ marginBottom: 10 }}
                message={`跨环境核对提醒（${importPreview.warnings.length} 条）`}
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
                { title: "类型", dataIndex: "resource_type", width: 100 },
                { title: "Code", dataIndex: "code", width: 180 },
                { title: "名称", dataIndex: "name" },
                {
                  title: "动作",
                  dataIndex: "action",
                  width: 90,
                  render: (v: string) => (
                    <Tag color={v === "create" ? "green" : "blue"}>{v}</Tag>
                  ),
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
        title="协同剧本运行记录与步骤时间线"
        open={runsDrawerOpen}
        width={960}
        onClose={() => setRunsDrawerOpen(false)}
      >
        <Table
          size="small"
          rowKey="id"
          loading={runsLoading}
          dataSource={runsData?.items ?? []}
          pagination={false}
          columns={[
            { title: "Run ID", dataIndex: "id", width: 80 },
            { title: "剧本", dataIndex: "playbook_name", width: 180 },
            {
              title: "状态",
              dataIndex: "status",
              width: 110,
              render: (v: string) => <Tag color={runStatusColor[v] ?? "default"}>{v}</Tag>,
            },
            {
              title: "上下文变量",
              dataIndex: "context_vars",
              render: (v?: Record<string, unknown>) =>
                v && Object.keys(v).length > 0 ? <code>{JSON.stringify(v)}</code> : "-",
            },
            {
              title: "开始时间",
              dataIndex: "started_at",
              width: 140,
              render: (v?: string | null) => (v ? dayjs(v).format("MM-DD HH:mm:ss") : "-"),
            },
            {
              title: "操作",
              width: 170,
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
            title={`Run #${runDetail.id} - ${runDetail.playbook_name || ""} 详情`}
            extra={
              <Tag color={runStatusColor[runDetail.status] ?? "default"}>{runDetail.status}</Tag>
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
              <Descriptions.Item label="解析角色">
                <code>{JSON.stringify(runDetail.resolved_roles)}</code>
              </Descriptions.Item>
              <Descriptions.Item label="上下文变量">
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
                        <Tag color={s.phase === "cleanup" ? "orange" : "blue"}>{s.phase}</Tag>
                        <strong style={isSkipped ? { color: "#8c8c8c" } : undefined}>
                          {s.step_id}
                        </strong>
                        <Tag>{s.step_type}</Tag>
                        {isLoopBreak && <Tag color="default">循环提前跳出</Tag>}
                        {s.account_name && <Tag color="cyan">{s.account_name}</Tag>}
                        <Tag color={stepStatusColor[s.status] ?? "default"}>{s.status}</Tag>
                        {s.duration_ms != null && (
                          <span style={{ fontSize: 12, color: "#888" }}>
                            {s.duration_ms.toFixed(0)}ms
                          </span>
                        )}
                      </Space>
                      {s.rendered_command && (
                        <div style={{ marginTop: 4 }}>
                          {s.step_type === "map_var" ? "映射结果：" : "发送命令："}
                          <code>{s.rendered_command}</code>
                        </div>
                      )}
                      {s.bot_reply_text && (
                        <div style={{ marginTop: 4, color: "#333", whiteSpace: "pre-wrap" }}>
                          {s.step_type === "map_var" ? "源文本：" : "Bot 回复："}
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
    </div>
  );
}
