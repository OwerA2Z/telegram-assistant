import { useEffect, useMemo, useState } from "react";
import { useSearchParams } from "react-router-dom";
import {
  Alert,
  Badge,
  Button,
  Card,
  Collapse,
  DatePicker,
  Empty,
  Form,
  Input,
  InputNumber,
  Modal,
  Popconfirm,
  Radio,
  Select,
  Space,
  Switch,
  Table,
  Tag,
  Tooltip,
  Typography,
  message,
} from "antd";
import {
  ClockCircleOutlined,
  DeleteOutlined,
  EditOutlined,
  EyeOutlined,
  PlusOutlined,
  ReloadOutlined,
  SafetyOutlined,
  TeamOutlined,
  UndoOutlined,
} from "@ant-design/icons";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import dayjs, { type Dayjs } from "dayjs";
import { fetchAccounts, type Account } from "../api/accounts";
import { fetchGroups, type Group } from "../api/groups";
import {
  addTaskSetItem,
  createTaskSet,
  deleteTaskSet,
  deleteTaskSetItem,
  deleteTaskSetOverride,
  fetchTaskSetDetail,
  fetchTaskSets,
  previewTaskSet,
  removeTaskSetAccountBinding,
  replaceTaskSetAccounts,
  resetTaskSetItemFailure,
  resumeTaskSetAccountRisk,
  setTaskSetStatus,
  syncTaskSet,
  updateTaskSet,
  updateTaskSetAccountBinding,
  updateTaskSetItem,
  upsertTaskSetOverrides,
  type TaskSetBinding,
  type TaskSetDetail,
  type TaskSetItem,
  type TaskSetItemMessage,
  type TaskSetMatrixCell,
  type TaskSetOverride,
  type TaskSetSummary,
} from "../api/taskSets";

type SetFormValues = {
  name: string;
  code?: string;
  group_id: number;
  description?: string;
  is_active?: boolean;
};

type ItemFormValues = {
  name: string;
  default_trigger_type: "interval" | "cron" | "date";
  interval_seconds?: number;
  cron_year?: string | number;
  cron_month?: string | number;
  cron_day?: string | number;
  cron_day_of_week?: string | number;
  cron_hour?: string | number;
  cron_minute?: string | number;
  cron_second?: string | number;
  run_date?: Dayjs;
  default_daily_window_start?: string;
  default_daily_window_end?: string;
  messages: TaskSetItemMessage[];
  send_strategy: "fixed" | "all" | "random" | "round_robin";
  random_delay_min?: number;
  random_delay_max?: number;
  conflict_policy: "block_when_busy" | "ignore_busy";
  skip_duplicate_enqueue: boolean;
  normalize_dot_prefix: boolean;
  capture_reply: boolean;
  bot_identifier?: string;
  pause_keywords?: string;
  max_retries?: number;
  is_active?: boolean;
};

type OverrideFormValues = {
  enabled_mode: "inherit" | "enabled" | "disabled";
  override_time: boolean;
  trigger_type: "interval" | "cron" | "date";
  interval_seconds?: number;
  cron_year?: string | number;
  cron_month?: string | number;
  cron_day?: string | number;
  cron_day_of_week?: string | number;
  cron_hour?: string | number;
  cron_minute?: string | number;
  cron_second?: string | number;
  run_date?: Dayjs;
  override_window: boolean;
  daily_window_start?: string;
  daily_window_end?: string;
};

type AccountDraftRow = {
  account_id: number;
  is_active: boolean;
  offset_minutes: number;
};

const CRON_SEVEN_KEYS = [
  "year",
  "month",
  "day",
  "day_of_week",
  "hour",
  "minute",
  "second",
] as const;

function hasVal(v: unknown): boolean {
  return v !== undefined && v !== null && String(v).trim() !== "";
}

function pad2(val: unknown): string {
  const num = Number(val);
  if (Number.isInteger(num) && num >= 0 && num < 10) return `0${num}`;
  return String(val ?? "0");
}

function formatTriggerSummary(
  triggerType: string,
  config: Record<string, unknown> | null | undefined,
  appliedOffsetMinutes = 0
): string {
  const cfg = config ?? {};
  if (triggerType === "interval") {
    const secs = Number(cfg.seconds ?? 0);
    let base = "";
    if (secs >= 3600 && secs % 3600 === 0) {
      base = `每 ${secs / 3600} 小时`;
    } else if (secs >= 60 && secs % 60 === 0) {
      base = `每 ${secs / 60} 分钟`;
    } else {
      base = `每 ${secs} 秒`;
    }
    if (appliedOffsetMinutes !== 0) {
      const sign = appliedOffsetMinutes > 0 ? "+" : "";
      return `${base} (相位 ${sign}${appliedOffsetMinutes}m)`;
    }
    return base;
  }
  if (triggerType === "cron") {
    // CR-C02：如实展示全部 7 键（year/month/day/day_of_week/hour/minute/second），不丢 0、不把月/年/指定日误报为“每日”
    const hasYear = hasVal(cfg.year);
    const hasMonth = hasVal(cfg.month);
    const hasDay = hasVal(cfg.day);
    const hasDow = hasVal(cfg.day_of_week);
    const hasHour = hasVal(cfg.hour);
    const hasMinute = hasVal(cfg.minute);
    const hasSecond = hasVal(cfg.second);

    const isSimpleInt = (v: unknown) =>
      typeof v === "number" ? Number.isInteger(v) : /^\d+$/.test(String(v ?? "").trim());

    if (
      !hasYear &&
      !hasMonth &&
      !hasDay &&
      !hasSecond &&
      hasHour &&
      hasMinute &&
      isSimpleInt(cfg.hour) &&
      isSimpleInt(cfg.minute)
    ) {
      const dowSuffix = hasDow ? ` [周:${String(cfg.day_of_week)}]` : "";
      return `每日 ${pad2(cfg.hour)}:${pad2(cfg.minute)}${dowSuffix}`;
    }

    const parts: string[] = [];
    if (hasYear) parts.push(`年=${String(cfg.year)}`);
    if (hasMonth) parts.push(`月=${String(cfg.month)}`);
    if (hasDay) parts.push(`日=${String(cfg.day)}`);
    if (hasDow) parts.push(`周=${String(cfg.day_of_week)}`);
    if (hasHour) parts.push(`时=${String(cfg.hour)}`);
    if (hasMinute) parts.push(`分=${String(cfg.minute)}`);
    if (hasSecond) parts.push(`秒=${String(cfg.second)}`);
    return parts.length > 0 ? `Cron(${parts.join(" ")})` : "Cron";
  }
  if (triggerType === "date") {
    const raw = typeof cfg.run_date === "string" ? cfg.run_date : "";
    return raw ? `一次性 ${dayjs(raw).format("YYYY-MM-DD HH:mm")}` : "一次性任务";
  }
  return triggerType;
}

function extractTriggerFormValues(
  triggerType: string,
  config: Record<string, unknown> | null | undefined
) {
  const cfg = config ?? {};
  // CR-C02：无损回填全部 7 键（保留数值 0，不擅补缺失 hour/minute）
  return {
    interval_seconds:
      triggerType === "interval" && typeof cfg.seconds === "number" ? cfg.seconds : 1800,
    cron_year: hasVal(cfg.year) ? String(cfg.year) : undefined,
    cron_month: hasVal(cfg.month) ? String(cfg.month) : undefined,
    cron_day: hasVal(cfg.day) ? String(cfg.day) : undefined,
    cron_day_of_week: hasVal(cfg.day_of_week) ? String(cfg.day_of_week) : undefined,
    cron_hour: hasVal(cfg.hour) ? String(cfg.hour) : undefined,
    cron_minute: hasVal(cfg.minute) ? String(cfg.minute) : undefined,
    cron_second: hasVal(cfg.second) ? String(cfg.second) : undefined,
    run_date: typeof cfg.run_date === "string" ? dayjs(cfg.run_date) : undefined,
  };
}

function buildTriggerPayload(
  triggerType: "interval" | "cron" | "date",
  vals: {
    interval_seconds?: number;
    cron_year?: string | number;
    cron_month?: string | number;
    cron_day?: string | number;
    cron_day_of_week?: string | number;
    cron_hour?: string | number;
    cron_minute?: string | number;
    cron_second?: string | number;
    run_date?: Dayjs;
  }
): Record<string, unknown> {
  if (triggerType === "interval") {
    return { seconds: Number(vals.interval_seconds ?? 1800) };
  }
  if (triggerType === "cron") {
    // CR-C02：7 键无损往返，不擅补 hour，保留 0 与字符串表达式
    const fieldMap: Record<(typeof CRON_SEVEN_KEYS)[number], string | number | undefined> = {
      year: vals.cron_year,
      month: vals.cron_month,
      day: vals.cron_day,
      day_of_week: vals.cron_day_of_week,
      hour: vals.cron_hour,
      minute: vals.cron_minute,
      second: vals.cron_second,
    };
    const out: Record<string, unknown> = {};
    for (const key of CRON_SEVEN_KEYS) {
      const rawVal = fieldMap[key];
      if (!hasVal(rawVal)) continue;
      const s = String(rawVal).trim();
      out[key] = /^\d+$/.test(s) ? Number(s) : s;
    }
    return out;
  }
  return {
    run_date: (vals.run_date ?? dayjs().add(1, "hour")).toISOString(),
  };
}

function triggerFormSignature(
  triggerType: string,
  vals: {
    interval_seconds?: number;
    cron_year?: string | number;
    cron_month?: string | number;
    cron_day?: string | number;
    cron_day_of_week?: string | number;
    cron_hour?: string | number;
    cron_minute?: string | number;
    cron_second?: string | number;
    run_date?: Dayjs;
  }
): string {
  return JSON.stringify({
    triggerType,
    interval_seconds: triggerType === "interval" ? Number(vals.interval_seconds ?? 0) : null,
    cron_year: triggerType === "cron" && hasVal(vals.cron_year) ? String(vals.cron_year).trim() : null,
    cron_month: triggerType === "cron" && hasVal(vals.cron_month) ? String(vals.cron_month).trim() : null,
    cron_day: triggerType === "cron" && hasVal(vals.cron_day) ? String(vals.cron_day).trim() : null,
    cron_day_of_week:
      triggerType === "cron" && hasVal(vals.cron_day_of_week)
        ? String(vals.cron_day_of_week).trim()
        : null,
    cron_hour: triggerType === "cron" && hasVal(vals.cron_hour) ? String(vals.cron_hour).trim() : null,
    cron_minute: triggerType === "cron" && hasVal(vals.cron_minute) ? String(vals.cron_minute).trim() : null,
    cron_second: triggerType === "cron" && hasVal(vals.cron_second) ? String(vals.cron_second).trim() : null,
    run_date: triggerType === "date" && vals.run_date ? vals.run_date.toISOString() : null,
  });
}

const BLOCK_REASON_META: Record<string, { color: string; text: string }> = {
  risk_paused: { color: "red", text: "风控待人工恢复" },
  account_unlogged_in: { color: "orange", text: "未登录待启用" },
  account_inactive: { color: "red", text: "账号全局已停用" },
  circuit_broken: { color: "volcano", text: "连续失败已熔断" },
  expired_date: { color: "default", text: "一次性已过期" },
  set_disabled: { color: "default", text: "集合已停用" },
  binding_disabled: { color: "default", text: "账号在本集合停用" },
  item_disabled: { color: "default", text: "命令项已停用" },
  override_disabled: { color: "default", text: "单账号已关闭此项" },
};

const SOURCE_MODE_META: Record<
  TaskSetMatrixCell["source_mode"],
  { color: string; label: string }
> = {
  inherited: { color: "blue", label: "继承默认" },
  offset: { color: "cyan", label: "阶梯错峰" },
  custom: { color: "purple", label: "自定义" },
  disabled: { color: "default", label: "已关闭" },
};

export function TaskSets() {
  const qc = useQueryClient();
  const [searchParams, setSearchParams] = useSearchParams();
  const urlSetId = Number(searchParams.get("id") || 0) || null;
  const [selectedSetId, setSelectedSetId] = useState<number | null>(urlSetId);
  const [setsPage, setSetsPage] = useState(1);
  const [setsPageSize, setSetsPageSize] = useState(20);

  // Local offset inline edit buffer: { [accountId]: number }
  const [offsetDrafts, setOffsetDrafts] = useState<Record<number, number>>({});

  // Modals state (initialized ONLY on explicit open, never overwritten by refetch)
  const [setModalOpen, setSetModalOpen] = useState(false);
  const [editingSet, setEditingSet] = useState<TaskSetSummary | null>(null);
  const [setForm] = Form.useForm<SetFormValues>();

  const [itemModalOpen, setItemModalOpen] = useState(false);
  const [editingItem, setEditingItem] = useState<TaskSetItem | null>(null);
  const [itemInitialTriggerSig, setItemInitialTriggerSig] = useState<string>("");
  const [itemForm] = Form.useForm<ItemFormValues>();

  const [accountsModalOpen, setAccountsModalOpen] = useState(false);
  const [accountDrafts, setAccountDrafts] = useState<AccountDraftRow[]>([]);
  const [selectedTags, setSelectedTags] = useState<string[]>([]);
  const [previewResult, setPreviewResult] = useState<{
    bindings: TaskSetBinding[];
    matrix: TaskSetMatrixCell[];
  } | null>(null);
  const [previewModalOpen, setPreviewModalOpen] = useState(false);

  const [overrideTarget, setOverrideTarget] = useState<{
    binding: TaskSetBinding;
    item: TaskSetItem;
    cell?: TaskSetMatrixCell;
    existing?: TaskSetOverride;
    initialTriggerSig?: string;
  } | null>(null);
  const [overrideForm] = Form.useForm<OverrideFormValues>();

  // Queries（支持分页与深链直拉，深链超出当前页也不跳回首项）
  const { data: setsData, isLoading: setsLoading } = useQuery({
    queryKey: ["task-sets", setsPage, setsPageSize],
    queryFn: () => fetchTaskSets((setsPage - 1) * setsPageSize, setsPageSize),
  });

  const sets = setsData?.items ?? [];
  const setsTotal = setsData?.total ?? sets.length;

  useEffect(() => {
    if (urlSetId) {
      setSelectedSetId(urlSetId);
      return;
    }
    if (!selectedSetId && sets.length > 0) {
      setSelectedSetId(sets[0].id);
    } else if (sets.length === 0 && setsTotal === 0) {
      setSelectedSetId(null);
    }
  }, [sets, setsTotal, urlSetId, selectedSetId]);

  const { data: detail, isLoading: detailLoading } = useQuery({
    queryKey: ["task-set", selectedSetId],
    queryFn: () => fetchTaskSetDetail(selectedSetId!),
    enabled: Boolean(selectedSetId),
  });

  const { data: accountsData } = useQuery({
    queryKey: ["accounts", "task-sets-picker"],
    queryFn: () => fetchAccounts(0, 200),
  });
  const { data: groupsData } = useQuery({
    queryKey: ["groups", "task-sets-picker"],
    queryFn: () => fetchGroups(0, 200),
  });

  const allAccounts: Account[] = useMemo(
    () =>
      ((accountsData?.items ?? []) as Account[]).filter(
        (acc) => acc.account_type === "user"
      ),
    [accountsData]
  );
  const activeGroups: Group[] = useMemo(
    () => ((groupsData?.items ?? []) as Group[]).filter((g) => g.is_active),
    [groupsData]
  );
  const allTags = useMemo(
    () => Array.from(new Set(allAccounts.flatMap((a) => a.tags ?? []))),
    [allAccounts]
  );

  const invalidateSet = (setId?: number | null) => {
    qc.invalidateQueries({ queryKey: ["task-sets"] });
    qc.invalidateQueries({ queryKey: ["tasks"] });
    qc.invalidateQueries({ queryKey: ["tasks", "stats"] });
    if (setId) {
      qc.invalidateQueries({ queryKey: ["task-set", setId] });
    }
  };

  const selectSet = (id: number) => {
    setSelectedSetId(id);
    setOffsetDrafts({});
    setSearchParams({ id: String(id) });
  };

  // Mutations
  const createSetMut = useMutation({
    mutationFn: (payload: Record<string, unknown>) => createTaskSet(payload),
    onSuccess: (created) => {
      message.success("任务集合已创建");
      setSetModalOpen(false);
      setEditingSet(null);
      setForm.resetFields();
      invalidateSet(created.id);
      selectSet(created.id);
    },
    onError: (err: Error) => message.error(err.message || "创建任务集合失败"),
  });

  const updateSetMut = useMutation({
    mutationFn: ({ id, payload }: { id: number; payload: Record<string, unknown> }) =>
      updateTaskSet(id, payload),
    onSuccess: (updated) => {
      message.success("任务集合已更新");
      setSetModalOpen(false);
      setEditingSet(null);
      invalidateSet(updated.id);
    },
    onError: (err: Error) => message.error(err.message || "更新任务集合失败"),
  });

  const statusMut = useMutation({
    mutationFn: ({ id, isActive }: { id: number; isActive: boolean }) =>
      setTaskSetStatus(id, isActive),
    onSuccess: (updated) => {
      message.success(updated.is_active ? "任务集合已启用" : "任务集合已停用");
      invalidateSet(updated.id);
    },
    onError: (err: Error) => message.error(err.message || "切换状态失败"),
  });

  const deleteSetMut = useMutation({
    mutationFn: (id: number) => deleteTaskSet(id),
    onSuccess: (_res, id) => {
      message.success("任务集合已删除");
      if (selectedSetId === id) {
        setSelectedSetId(null);
        setSearchParams({});
      }
      invalidateSet(id);
    },
    onError: (err: Error) => message.error(err.message || "删除任务集合失败"),
  });

  const syncMut = useMutation({
    mutationFn: (id: number) => syncTaskSet(id),
    onSuccess: (updated) => {
      message.success("同步与对账完成");
      invalidateSet(updated.id);
    },
    onError: (err: Error) => message.error(err.message || "同步失败"),
  });

  const addItemMut = useMutation({
    mutationFn: ({ setId, payload }: { setId: number; payload: Record<string, unknown> }) =>
      addTaskSetItem(setId, payload),
    onSuccess: (updated) => {
      message.success("命令项已添加并同步各账号");
      setItemModalOpen(false);
      setEditingItem(null);
      itemForm.resetFields();
      invalidateSet(updated.id);
    },
    onError: (err: Error) => message.error(err.message || "添加命令项失败"),
  });

  const updateItemMut = useMutation({
    mutationFn: ({
      setId,
      itemId,
      payload,
    }: {
      setId: number;
      itemId: number;
      payload: Record<string, unknown>;
    }) => updateTaskSetItem(setId, itemId, payload),
    onSuccess: (updated) => {
      message.success("命令项已更新，单账号个性化时间已保留");
      setItemModalOpen(false);
      setEditingItem(null);
      invalidateSet(updated.id);
    },
    onError: (err: Error) => message.error(err.message || "更新命令项失败"),
  });

  const deleteItemMut = useMutation({
    mutationFn: ({ setId, itemId }: { setId: number; itemId: number }) =>
      deleteTaskSetItem(setId, itemId),
    onSuccess: (updated) => {
      message.success("命令项已删除");
      invalidateSet(updated.id);
    },
    onError: (err: Error) => message.error(err.message || "删除命令项失败"),
  });

  const replaceAccountsMut = useMutation({
    mutationFn: ({ setId, accounts }: { setId: number; accounts: AccountDraftRow[] }) =>
      replaceTaskSetAccounts(setId, accounts),
    onSuccess: (updated) => {
      message.success("绑定账号与错峰配置已保存");
      setAccountsModalOpen(false);
      setOffsetDrafts({});
      invalidateSet(updated.id);
    },
    onError: (err: Error) => message.error(err.message || "保存绑定账号失败"),
  });

  const updateBindingMut = useMutation({
    mutationFn: ({
      setId,
      accountId,
      payload,
    }: {
      setId: number;
      accountId: number;
      payload: { is_active?: boolean; offset_minutes?: number };
    }) => updateTaskSetAccountBinding(setId, accountId, payload),
    onSuccess: (updated, vars) => {
      message.success("账号绑定配置已更新");
      setOffsetDrafts((prev) => {
        const next = { ...prev };
        delete next[vars.accountId];
        return next;
      });
      invalidateSet(updated.id);
    },
    onError: (err: Error) => message.error(err.message || "更新账号配置失败"),
  });

  const removeBindingMut = useMutation({
    mutationFn: ({ setId, accountId }: { setId: number; accountId: number }) =>
      removeTaskSetAccountBinding(setId, accountId),
    onSuccess: (updated) => {
      message.success("账号已解绑");
      invalidateSet(updated.id);
    },
    onError: (err: Error) => message.error(err.message || "解绑账号失败"),
  });

  const upsertOverrideMut = useMutation({
    mutationFn: ({
      setId,
      overrides,
    }: {
      setId: number;
      overrides: Array<Record<string, unknown>>;
    }) => upsertTaskSetOverrides(setId, overrides),
    onSuccess: (updated) => {
      message.success("个性化覆写已保存");
      setOverrideTarget(null);
      overrideForm.resetFields();
      invalidateSet(updated.id);
    },
    onError: (err: Error) => message.error(err.message || "保存个性化覆写失败"),
  });

  const deleteOverrideMut = useMutation({
    mutationFn: ({
      setId,
      accountId,
      itemId,
    }: {
      setId: number;
      accountId: number;
      itemId: number;
    }) => deleteTaskSetOverride(setId, accountId, itemId),
    onSuccess: (updated) => {
      message.success("已恢复继承默认规则（仅影响当前单元格）");
      invalidateSet(updated.id);
    },
    onError: (err: Error) => message.error(err.message || "恢复默认失败"),
  });

  const resumeRiskMut = useMutation({
    mutationFn: ({ setId, accountId }: { setId: number; accountId: number }) =>
      resumeTaskSetAccountRisk(setId, accountId),
    onSuccess: (updated) => {
      message.success("已恢复该账号在本集合的调度");
      invalidateSet(updated.id);
    },
    onError: (err: Error) => message.error(err.message || "恢复风控失败"),
  });

  const resetFailureMut = useMutation({
    mutationFn: ({
      setId,
      accountId,
      itemId,
    }: {
      setId: number;
      accountId: number;
      itemId: number;
    }) => resetTaskSetItemFailure(setId, accountId, itemId),
    onSuccess: (updated) => {
      message.success("已重置单项熔断并恢复调度");
      invalidateSet(updated.id);
    },
    onError: (err: Error) => message.error(err.message || "重置熔断失败"),
  });

  const previewMut = useMutation({
    mutationFn: (payload: Record<string, unknown>) => previewTaskSet(payload),
    onSuccess: (res) => {
      setPreviewResult(res);
      setPreviewModalOpen(true);
    },
    onError: (err: Error) => message.error(err.message || "预览计算失败"),
  });

  // Open modal handlers
  const openCreateSetModal = () => {
    setEditingSet(null);
    setForm.resetFields();
    setForm.setFieldsValue({
      is_active: true,
      group_id: activeGroups[0]?.id,
    });
    setSetModalOpen(true);
  };

  const openEditSetModal = (record: TaskSetSummary) => {
    setEditingSet(record);
    setForm.setFieldsValue({
      name: record.name,
      code: record.code ?? undefined,
      group_id: record.group_id,
      description: record.description ?? "",
      is_active: record.is_active,
    });
    setSetModalOpen(true);
  };

  const openCreateItemModal = () => {
    setEditingItem(null);
    setItemInitialTriggerSig("");
    itemForm.resetFields();
    itemForm.setFieldsValue({
      default_trigger_type: "cron",
      interval_seconds: 1500,
      cron_year: undefined,
      cron_month: undefined,
      cron_day: undefined,
      cron_day_of_week: undefined,
      cron_hour: "8",
      cron_minute: "0",
      cron_second: undefined,
      messages: [{ content: "", delay_after_min: 0, delay_after_max: 0 }],
      send_strategy: "fixed",
      random_delay_min: 1,
      random_delay_max: 10,
      conflict_policy: "block_when_busy",
      skip_duplicate_enqueue: true,
      normalize_dot_prefix: true,
      capture_reply: false,
      max_retries: 3,
      is_active: true,
    });
    setItemModalOpen(true);
  };

  const openEditItemModal = (item: TaskSetItem) => {
    setEditingItem(item);
    const trig = extractTriggerFormValues(item.default_trigger_type, item.default_trigger_config);
    setItemInitialTriggerSig(triggerFormSignature(item.default_trigger_type, trig));
    itemForm.resetFields();
    itemForm.setFieldsValue({
      name: item.name,
      default_trigger_type: item.default_trigger_type,
      ...trig,
      default_daily_window_start: item.default_daily_window_start ?? undefined,
      default_daily_window_end: item.default_daily_window_end ?? undefined,
      messages:
        item.messages?.length > 0
          ? item.messages.map((m) => ({
              content: m.content,
              delay_after_min: m.delay_after_min ?? 0,
              delay_after_max: m.delay_after_max ?? 0,
            }))
          : [{ content: item.message_content || "", delay_after_min: 0, delay_after_max: 0 }],
      send_strategy: item.send_strategy,
      random_delay_min: item.random_delay_min,
      random_delay_max: item.random_delay_max,
      conflict_policy: item.conflict_policy,
      skip_duplicate_enqueue: item.skip_duplicate_enqueue,
      normalize_dot_prefix: item.normalize_dot_prefix,
      capture_reply: item.capture_reply,
      bot_identifier: item.bot_identifier ?? undefined,
      pause_keywords: item.pause_keywords ?? undefined,
      max_retries: item.max_retries,
      is_active: item.is_active,
    });
    setItemModalOpen(true);
  };

  const openAccountsModal = (current: TaskSetDetail) => {
    setSelectedTags([]);
    setAccountDrafts(
      current.bindings.map((b) => ({
        account_id: b.account_id,
        is_active: b.is_active,
        offset_minutes: b.offset_minutes,
      }))
    );
    setAccountsModalOpen(true);
  };

  const openOverrideModal = (
    binding: TaskSetBinding,
    item: TaskSetItem,
    cell?: TaskSetMatrixCell,
    existing?: TaskSetOverride
  ) => {
    const hasCustomTime = Boolean(existing?.trigger_type && existing?.trigger_config);
    const hasCustomWindow = Boolean(
      existing?.daily_window_start && existing?.daily_window_end
    );
    const baseTriggerType =
      (existing?.trigger_type as "interval" | "cron" | "date" | undefined) ||
      item.default_trigger_type;
    const baseTriggerCfg = existing?.trigger_config || item.default_trigger_config;
    const trig = extractTriggerFormValues(baseTriggerType, baseTriggerCfg);
    const initSig = triggerFormSignature(baseTriggerType, trig);
    setOverrideTarget({ binding, item, cell, existing, initialTriggerSig: initSig });
    overrideForm.resetFields();
    overrideForm.setFieldsValue({
      enabled_mode:
        existing?.enabled === true
          ? "enabled"
          : existing?.enabled === false
          ? "disabled"
          : "inherit",
      override_time: hasCustomTime,
      trigger_type: baseTriggerType,
      ...trig,
      override_window: hasCustomWindow,
      daily_window_start:
        existing?.daily_window_start ?? item.default_daily_window_start ?? undefined,
      daily_window_end:
        existing?.daily_window_end ?? item.default_daily_window_end ?? undefined,
    });
  };

  const handleSetFormSubmit = (vals: SetFormValues) => {
    const payload = {
      name: vals.name.trim(),
      code: vals.code?.trim() ? vals.code.trim() : null,
      group_id: vals.group_id,
      description: vals.description ?? "",
      is_active: vals.is_active ?? true,
    };
    if (editingSet) {
      updateSetMut.mutate({ id: editingSet.id, payload });
    } else {
      createSetMut.mutate(payload);
    }
  };

  const handleItemFormSubmit = (vals: ItemFormValues) => {
    if (!detail) return;
    // CR-C02：编辑项时若未修改任何触发时间字段，原样保留原 default_trigger_config，绝不重建覆盖
    const curSig = triggerFormSignature(vals.default_trigger_type, vals);
    const triggerConfig =
      editingItem &&
      vals.default_trigger_type === editingItem.default_trigger_type &&
      curSig === itemInitialTriggerSig
        ? editingItem.default_trigger_config
        : buildTriggerPayload(vals.default_trigger_type, vals);

    if (vals.default_trigger_type === "cron" && Object.keys(triggerConfig).length === 0) {
      message.error("Cron 触发器至少需要填写一个时间字段（如小时/分钟/日/周）");
      return;
    }

    const payload = {
      name: vals.name.trim(),
      default_trigger_type: vals.default_trigger_type,
      default_trigger_config: triggerConfig,
      default_daily_window_start: vals.default_daily_window_start?.trim() || null,
      default_daily_window_end: vals.default_daily_window_end?.trim() || null,
      message_content: vals.messages[0]?.content ?? "",
      messages: vals.messages,
      send_strategy: vals.send_strategy ?? "fixed",
      random_delay_min: vals.random_delay_min ?? 1,
      random_delay_max: vals.random_delay_max ?? 10,
      conflict_policy: vals.conflict_policy ?? "block_when_busy",
      skip_duplicate_enqueue: vals.skip_duplicate_enqueue ?? true,
      normalize_dot_prefix: vals.normalize_dot_prefix ?? true,
      capture_reply: Boolean(vals.capture_reply),
      bot_identifier: vals.bot_identifier?.trim() || null,
      pause_keywords: vals.pause_keywords?.trim() || null,
      max_retries: vals.max_retries ?? 3,
      is_active: vals.is_active ?? true,
    };
    if (editingItem) {
      updateItemMut.mutate({ setId: detail.id, itemId: editingItem.id, payload });
    } else {
      addItemMut.mutate({ setId: detail.id, payload });
    }
  };

  const handleOverrideFormSubmit = (vals: OverrideFormValues) => {
    if (!detail || !overrideTarget) return;
    const enabledVal =
      vals.enabled_mode === "enabled"
        ? true
        : vals.enabled_mode === "disabled"
        ? false
        : null;

    let ovTriggerType: string | null = null;
    let ovTriggerConfig: Record<string, unknown> | null = null;
    if (vals.override_time) {
      ovTriggerType = vals.trigger_type;
      const curSig = triggerFormSignature(vals.trigger_type, vals);
      const ex = overrideTarget.existing;
      // CR-C02：仅修改单格开关/窗口未改时间时，原样保留原覆写 trigger_config
      if (
        ex?.trigger_type &&
        ex?.trigger_config &&
        vals.trigger_type === ex.trigger_type &&
        curSig === overrideTarget.initialTriggerSig
      ) {
        ovTriggerConfig = ex.trigger_config;
      } else {
        ovTriggerConfig = buildTriggerPayload(vals.trigger_type, vals);
      }
      if (vals.trigger_type === "cron" && Object.keys(ovTriggerConfig).length === 0) {
        message.error("自定义 Cron 触发器至少需要填写一个时间字段");
        return;
      }
    }

    const payload: Record<string, unknown> = {
      task_set_item_id: overrideTarget.item.id,
      account_id: overrideTarget.binding.account_id,
      enabled: enabledVal,
      trigger_type: ovTriggerType,
      trigger_config: ovTriggerConfig,
      daily_window_start: vals.override_window
        ? vals.daily_window_start?.trim() || null
        : null,
      daily_window_end: vals.override_window
        ? vals.daily_window_end?.trim() || null
        : null,
    };
    upsertOverrideMut.mutate({ setId: detail.id, overrides: [payload] });
  };

  const runPreview = (current: TaskSetDetail, accountsOverride?: AccountDraftRow[]) => {
    const accountsPayload =
      accountsOverride ??
      current.bindings.map((b) => ({
        account_id: b.account_id,
        is_active: b.is_active,
        offset_minutes: offsetDrafts[b.account_id] ?? b.offset_minutes,
      }));
    const validAccSet = new Set(accountsPayload.map((a) => a.account_id));
    previewMut.mutate({
      task_set_id: current.id,
      is_active: current.is_active,
      group_id: current.group_id,
      items: current.items.map((it) => ({
        id: it.id,
        sort_order: it.sort_order,
        name: it.name,
        default_trigger_type: it.default_trigger_type,
        default_trigger_config: it.default_trigger_config,
        default_daily_window_start: it.default_daily_window_start,
        default_daily_window_end: it.default_daily_window_end,
        message_content: it.message_content,
        messages: it.messages,
        send_strategy: it.send_strategy,
        random_delay_min: it.random_delay_min,
        random_delay_max: it.random_delay_max,
        conflict_policy: it.conflict_policy,
        skip_duplicate_enqueue: it.skip_duplicate_enqueue,
        capture_reply: it.capture_reply,
        bot_identifier: it.bot_identifier,
        pause_keywords: it.pause_keywords,
        normalize_dot_prefix: it.normalize_dot_prefix,
        max_retries: it.max_retries,
        is_active: it.is_active,
      })),
      accounts: accountsPayload,
      overrides: current.overrides
        .filter((ov) => validAccSet.has(ov.account_id))
        .map((ov) => ({
          task_set_item_id: ov.task_set_item_id,
          account_id: ov.account_id,
          enabled: ov.enabled,
          trigger_type: ov.trigger_type,
          trigger_config: ov.trigger_config,
          daily_window_start: ov.daily_window_start,
          daily_window_end: ov.daily_window_end,
        })),
    });
  };

  // Lookup maps for current detail
  const cellMap = useMemo(() => {
    const map = new Map<string, TaskSetMatrixCell>();
    for (const c of detail?.matrix ?? []) {
      map.set(`${c.account_id}:${c.task_set_item_id}`, c);
    }
    return map;
  }, [detail]);

  const overrideMap = useMemo(() => {
    const map = new Map<string, TaskSetOverride>();
    for (const ov of detail?.overrides ?? []) {
      map.set(`${ov.account_id}:${ov.task_set_item_id}`, ov);
    }
    return map;
  }, [detail]);

  const accountById = useMemo(
    () => new Map(allAccounts.map((a) => [a.id, a])),
    [allAccounts]
  );

  const itemTriggerType = Form.useWatch("default_trigger_type", itemForm);
  const itemCaptureReply = Form.useWatch("capture_reply", itemForm);
  const ovOverrideTime = Form.useWatch("override_time", overrideForm);
  const ovTriggerType = Form.useWatch("trigger_type", overrideForm);
  const ovOverrideWindow = Form.useWatch("override_window", overrideForm);

  // Build matrix columns (one per command item)
  const matrixColumns = useMemo(() => {
    if (!detail) return [];
    const accountCol = {
      title: "发送账号 / 偏移设置",
      key: "account",
      fixed: "left" as const,
      width: 260,
      render: (_: unknown, binding: TaskSetBinding) => {
        const draftOffset = offsetDrafts[binding.account_id];
        const currentOffset = draftOffset ?? binding.offset_minutes;
        const dirty = draftOffset !== undefined && draftOffset !== binding.offset_minutes;
        return (
          <Space direction="vertical" size={6} style={{ width: "100%" }}>
            <Space size={4} wrap>
              <Typography.Text strong>{binding.account_name}</Typography.Text>
              {binding.account_logged_in ? (
                <Tag color="green">已登录</Tag>
              ) : (
                <Tag color="orange">未登录</Tag>
              )}
              {binding.risk_paused && <Tag color="red">风控冻结</Tag>}
              {!binding.account_is_active && <Tag color="red">账号停用</Tag>}
            </Space>
            {binding.account_tags?.length > 0 && (
              <Space size={4} wrap>
                {binding.account_tags.map((t) => (
                  <Tag key={t} style={{ fontSize: 11 }}>
                    {t}
                  </Tag>
                ))}
              </Space>
            )}
            <Space size={8} align="center" wrap>
              <Switch
                size="small"
                checked={binding.is_active}
                checkedChildren="启"
                unCheckedChildren="停"
                loading={updateBindingMut.isPending}
                onChange={(checked) =>
                  updateBindingMut.mutate({
                    setId: detail.id,
                    accountId: binding.account_id,
                    payload: { is_active: checked },
                  })
                }
              />
              <span style={{ fontSize: 12, color: "#666" }}>偏移</span>
              <InputNumber
                size="small"
                min={-720}
                max={720}
                value={currentOffset}
                style={{ width: 82 }}
                suffix="m"
                onChange={(val) =>
                  setOffsetDrafts((prev) => ({
                    ...prev,
                    [binding.account_id]: Number(val ?? 0),
                  }))
                }
              />
              {dirty && (
                <Button
                  size="small"
                  type="primary"
                  loading={updateBindingMut.isPending}
                  onClick={() =>
                    updateBindingMut.mutate({
                      setId: detail.id,
                      accountId: binding.account_id,
                      payload: { offset_minutes: currentOffset },
                    })
                  }
                >
                  应用
                </Button>
              )}
            </Space>
            <Space size={4} wrap>
              {binding.risk_paused && (
                <Popconfirm
                  title="确认已完成人工反挂机处理并恢复本集合调度？"
                  description={
                    binding.account_is_active
                      ? "仅恢复该账号在当前集合的调度，不会影响其他集合冻结态。"
                      : "注意：该账号在账号管理中仍处于停用态，请先启用账号再恢复。"
                  }
                  onConfirm={() =>
                    resumeRiskMut.mutate({
                      setId: detail.id,
                      accountId: binding.account_id,
                    })
                  }
                >
                  <Button size="small" type="primary" danger icon={<SafetyOutlined />}>
                    恢复风控
                  </Button>
                </Popconfirm>
              )}
              <Popconfirm
                title={`确认将「${binding.account_name}」从当前集合解绑？`}
                description="将移除该账号对应的派生定时任务并取消其待发队列。"
                onConfirm={() =>
                  removeBindingMut.mutate({
                    setId: detail.id,
                    accountId: binding.account_id,
                  })
                }
              >
                <Button size="small" type="link" danger>
                  解绑
                </Button>
              </Popconfirm>
            </Space>
          </Space>
        );
      },
    };

    const itemCols = detail.items.map((item) => ({
      title: (
        <div>
          <Space size={4} wrap>
            <span>{item.name}</span>
            {!item.is_active && <Tag>已停用</Tag>}
          </Space>
          <div style={{ fontSize: 12, fontWeight: 400, color: "#666", marginTop: 2 }}>
            默认: {formatTriggerSummary(item.default_trigger_type, item.default_trigger_config)}
            {item.default_daily_window_start && item.default_daily_window_end
              ? ` · ${item.default_daily_window_start}~${item.default_daily_window_end}`
              : ""}
          </div>
        </div>
      ),
      key: `item_${item.id}`,
      width: 245,
      render: (_: unknown, binding: TaskSetBinding) => {
        const cell = cellMap.get(`${binding.account_id}:${item.id}`);
        const ov = overrideMap.get(`${binding.account_id}:${item.id}`);
        if (!cell) return "-";
        const modeMeta = SOURCE_MODE_META[cell.source_mode] ?? SOURCE_MODE_META.inherited;
        const blockMeta = cell.block_reason ? BLOCK_REASON_META[cell.block_reason] : null;
        return (
          <div
            style={{
              padding: "8px 10px",
              borderRadius: 6,
              background: !cell.effective_enabled
                ? "#fafafa"
                : cell.source_mode === "custom"
                ? "#f9f0ff"
                : cell.source_mode === "offset"
                ? "#e6fffb"
                : "#f0f5ff",
              border: `1px solid ${
                cell.block_reason === "risk_paused" || cell.block_reason === "circuit_broken"
                  ? "#ffa39e"
                  : cell.source_mode === "custom"
                  ? "#d3adf7"
                  : "#e8e8e8"
              }`,
            }}
          >
            <Space size={4} wrap style={{ marginBottom: 4 }}>
              <Tag color={modeMeta.color}>
                {cell.source_mode === "offset"
                  ? `${modeMeta.label} ${
                      cell.applied_offset_minutes >= 0
                        ? `+${cell.applied_offset_minutes}m`
                        : `${cell.applied_offset_minutes}m`
                    }`
                  : modeMeta.label}
              </Tag>
              {cell.cross_day_shift !== 0 && (
                <Tag color="gold">
                  {cell.cross_day_shift > 0 ? "跨日 +1天" : "跨日 -1天"}
                </Tag>
              )}
              {cell.is_expired_date && <Tag>已过期</Tag>}
            </Space>
            <div style={{ fontWeight: 600, fontSize: 13, color: cell.effective_enabled ? "#222" : "#999" }}>
              {formatTriggerSummary(
                cell.effective_trigger_type,
                cell.effective_trigger_config,
                cell.applied_offset_minutes
              )}
            </div>
            {cell.effective_daily_window_start && cell.effective_daily_window_end && (
              <div style={{ fontSize: 12, color: "#666", marginTop: 2 }}>
                窗口 {cell.effective_daily_window_start}~{cell.effective_daily_window_end}
              </div>
            )}
            <div style={{ fontSize: 12, color: "#888", marginTop: 2 }}>
              <ClockCircleOutlined style={{ marginRight: 4 }} />
              {cell.next_run_at
                ? dayjs(cell.next_run_at).format("MM-DD HH:mm:ss")
                : "暂不调度"}
            </div>
            {blockMeta && (
              <div style={{ marginTop: 4 }}>
                <Tag color={blockMeta.color}>{blockMeta.text}</Tag>
                {cell.block_reason === "circuit_broken" && (
                  <Button
                    size="small"
                    type="link"
                    style={{ padding: 0 }}
                    onClick={() =>
                      resetFailureMut.mutate({
                        setId: detail.id,
                        accountId: binding.account_id,
                        itemId: item.id,
                      })
                    }
                  >
                    重置熔断
                  </Button>
                )}
              </div>
            )}
            {cell.warnings?.filter((w) => !w.includes("跨日")).length > 0 && (
              <div style={{ marginTop: 4 }}>
                {cell.warnings
                  .filter((w) => !w.includes("跨日"))
                  .map((w, idx) => (
                    <Tooltip title={w} key={idx}>
                      <Tag color="gold" style={{ fontSize: 11, maxWidth: 210, overflow: "hidden", textOverflow: "ellipsis" }}>
                        {w}
                      </Tag>
                    </Tooltip>
                  ))}
              </div>
            )}
            <Space size={6} style={{ marginTop: 6 }}>
              <Button
                size="small"
                icon={<EditOutlined />}
                onClick={() => openOverrideModal(binding, item, cell, ov)}
              >
                自定义
              </Button>
              {ov && (
                <Popconfirm
                  title="恢复继承默认规则？"
                  description="仅清除当前账号此命令项的自定义覆写，不影响其他单元格。"
                  onConfirm={() =>
                    deleteOverrideMut.mutate({
                      setId: detail.id,
                      accountId: binding.account_id,
                      itemId: item.id,
                    })
                  }
                >
                  <Button size="small" icon={<UndoOutlined />}>
                    恢复默认
                  </Button>
                </Popconfirm>
              )}
            </Space>
          </div>
        );
      },
    }));

    return [accountCol, ...itemCols];
  }, [detail, cellMap, overrideMap, offsetDrafts, updateBindingMut.isPending]);

  const setListColumns = [
    {
      title: "任务集合",
      width: 280,
      render: (_: unknown, record: TaskSetSummary) => (
        <Space direction="vertical" size={2}>
          <Space size={6} wrap>
            <Typography.Link
              strong
              onClick={() => selectSet(record.id)}
              style={{
                color: selectedSetId === record.id ? "#1677ff" : undefined,
                whiteSpace: "nowrap",
              }}
            >
              {record.name}
            </Typography.Link>
            {selectedSetId === record.id && <Tag color="processing">当前查看</Tag>}
            {record.code && <Tag>{record.code}</Tag>}
          </Space>
          {record.description && (
            <Typography.Text type="secondary" style={{ fontSize: 12 }}>
              {record.description}
            </Typography.Text>
          )}
        </Space>
      ),
    },
    {
      title: "目标群组",
      dataIndex: "group_name",
      width: 160,
    },
    {
      title: "命令 / 账号 / 活跃派生",
      width: 190,
      render: (_: unknown, r: TaskSetSummary) => (
        <Space size={4} wrap>
          <Tag color="blue">{r.item_count} 项命令</Tag>
          <Tag color="cyan">{r.account_count} 个账号</Tag>
          <Tag color="green">{r.active_derived_count} 活跃</Tag>
        </Space>
      ),
    },
    {
      title: "风险 / 状态提示",
      width: 210,
      render: (_: unknown, r: TaskSetSummary) => (
        <Space size={4} wrap>
          {r.risk_paused_account_count > 0 && (
            <Tag color="red">风控冻结 {r.risk_paused_account_count}</Tag>
          )}
          {r.circuit_broken_task_count > 0 && (
            <Tag color="volcano">熔断 {r.circuit_broken_task_count}</Tag>
          )}
          {r.unlogged_account_count > 0 && (
            <Tag color="orange">未登录 {r.unlogged_account_count}</Tag>
          )}
          {r.risk_paused_account_count === 0 &&
            r.circuit_broken_task_count === 0 &&
            r.unlogged_account_count === 0 && <Tag color="success">正常</Tag>}
        </Space>
      ),
    },
    {
      title: "总开关",
      width: 90,
      render: (_: unknown, r: TaskSetSummary) => (
        <Switch
          checked={r.is_active}
          checkedChildren="开"
          unCheckedChildren="关"
          loading={statusMut.isPending}
          onChange={(checked) => statusMut.mutate({ id: r.id, isActive: checked })}
        />
      ),
    },
    {
      title: "操作",
      width: 230,
      render: (_: unknown, r: TaskSetSummary) => (
        <Space size={4} wrap>
          <Button size="small" onClick={() => selectSet(r.id)}>
            查看矩阵
          </Button>
          <Button size="small" onClick={() => openEditSetModal(r)}>
            编辑
          </Button>
          <Button
            size="small"
            icon={<ReloadOutlined />}
            onClick={() => syncMut.mutate(r.id)}
          >
            同步
          </Button>
          <Popconfirm
            title={`确认删除任务集合「${r.name}」？`}
            description="将原子删除全部受管派生任务并取消其待发队列，保留历史日志。"
            onConfirm={() => deleteSetMut.mutate(r.id)}
          >
            <Button size="small" danger icon={<DeleteOutlined />} />
          </Popconfirm>
        </Space>
      ),
    },
  ];

  const applyQuickStagger = (stepMinutes: number) => {
    if (!detail || detail.bindings.length === 0) return;
    const nextAccounts = detail.bindings.map((b, idx) => ({
      account_id: b.account_id,
      is_active: b.is_active,
      offset_minutes: idx * stepMinutes,
    }));
    replaceAccountsMut.mutate({ setId: detail.id, accounts: nextAccounts });
  };

  return (
    <div>
      <Space
        style={{ width: "100%", justifyContent: "space-between", marginBottom: 12 }}
        wrap
      >
        <div>
          <h2 style={{ margin: 0 }}>任务集合（挂机方案）</h2>
          <div style={{ color: "#666", marginTop: 4 }}>
            统一维护共享命令模板，按标签或逐个勾选绑定多账号并自定义执行时间；编辑命令模板不会丢失单账号个性化时间，也不会误启风控停用账号。
          </div>
        </div>
        <Button type="primary" icon={<PlusOutlined />} onClick={openCreateSetModal}>
          新建任务集合
        </Button>
      </Space>

      <Card
        size="small"
        title={`我的任务集合 (${setsTotal})`}
        style={{ marginBottom: 16 }}
      >
        <Table
          rowKey="id"
          size="small"
          loading={setsLoading}
          columns={setListColumns}
          dataSource={sets}
          pagination={
            setsTotal > setsPageSize
              ? {
                  current: setsPage,
                  pageSize: setsPageSize,
                  total: setsTotal,
                  showSizeChanger: true,
                  pageSizeOptions: ["10", "20", "50", "100"],
                  showTotal: (t) => `共 ${t} 个集合`,
                  onChange: (p, ps) => {
                    setSetsPage(p);
                    setSetsPageSize(ps);
                  },
                }
              : false
          }
          scroll={{ x: 1000 }}
        />
      </Card>

      {!selectedSetId || !detail ? (
        <Card loading={detailLoading}>
          <Empty description="暂无选中的任务集合，点击右上角「新建任务集合」开始配置" />
        </Card>
      ) : (
        <Space direction="vertical" size="middle" style={{ width: "100%" }}>
          {(detail.risk_paused_account_count > 0 ||
            detail.unlogged_account_count > 0 ||
            detail.circuit_broken_task_count > 0) && (
            <Alert
              type={detail.risk_paused_account_count > 0 ? "error" : "warning"}
              showIcon
              message="存在暂停或待恢复的受管调度项"
              description={`风控冻结账号 ${detail.risk_paused_account_count} 个、未登录待启用账号 ${detail.unlogged_account_count} 个、连续失败熔断项 ${detail.circuit_broken_task_count} 项。编辑命令模板或开启集合总开关不会自动解除风控冻结或失败熔断，请在人工核实后点击对应「恢复风控」或「重置熔断」。`}
            />
          )}

          {/* 1. 账号 × 命令项生效时间同屏矩阵 */}
          <Card
            title={
              <Space wrap>
                <span>
                  生效时间矩阵 — {detail.name}（目标群：{detail.group_name}）
                </span>
                <Badge
                  status={detail.is_active ? "success" : "default"}
                  text={detail.is_active ? "集合已启用" : "集合已停用"}
                />
              </Space>
            }
            extra={
              <Space wrap>
                <Button
                  icon={<TeamOutlined />}
                  onClick={() => openAccountsModal(detail)}
                >
                  管理绑定账号 / 标签全选
                </Button>
                <Popconfirm
                  title="为当前已绑定账号按顺序应用 0 / +10 / +20 ... 分钟阶梯错峰？"
                  description="仅更新账号级偏移，不覆盖各单元格已设置的自定义覆写时间。"
                  onConfirm={() => applyQuickStagger(10)}
                  disabled={detail.bindings.length === 0}
                >
                  <Button disabled={detail.bindings.length === 0}>
                    一键阶梯错峰 (+10m)
                  </Button>
                </Popconfirm>
                <Button
                  icon={<EyeOutlined />}
                  loading={previewMut.isPending}
                  onClick={() => runPreview(detail)}
                >
                  预览生效矩阵
                </Button>
                <Button
                  icon={<ReloadOutlined />}
                  loading={syncMut.isPending}
                  onClick={() => syncMut.mutate(detail.id)}
                >
                  重新同步
                </Button>
              </Space>
            }
          >
            <Space size={8} wrap style={{ marginBottom: 12 }}>
              <span style={{ fontSize: 12, color: "#666" }}>图例：</span>
              <Tag color="blue">继承默认</Tag>
              <Tag color="cyan">阶梯错峰 (+Xm)</Tag>
              <Tag color="purple">自定义（不叠加偏移）</Tag>
              <Tag>已关闭</Tag>
              <Tag color="orange">未登录待启用</Tag>
              <Tag color="red">风控待恢复</Tag>
              <Tag color="volcano">失败熔断</Tag>
            </Space>
            {detail.bindings.length === 0 ? (
              <Empty description="尚未绑定发送账号，点击上方「管理绑定账号 / 标签全选」添加账号" />
            ) : detail.items.length === 0 ? (
              <Empty description="尚未配置命令模板项，请在下方添加命令项" />
            ) : (
              <Table
                rowKey="account_id"
                loading={detailLoading}
                columns={matrixColumns}
                dataSource={detail.bindings}
                pagination={false}
                bordered
                size="small"
                scroll={{ x: "max-content" }}
              />
            )}
          </Card>

          {/* 2. 命令模板项列表 */}
          <Card
            title={`命令模板项 (${detail.items.length})`}
            extra={
              <Button
                type="primary"
                icon={<PlusOutlined />}
                onClick={openCreateItemModal}
              >
                添加命令项
              </Button>
            }
          >
            <Table
              rowKey="id"
              size="small"
              pagination={false}
              dataSource={detail.items}
              scroll={{ x: 1000 }}
              columns={[
                { title: "排序", dataIndex: "sort_order", width: 65 },
                {
                  title: "命令名称",
                  width: 170,
                  render: (_: unknown, it: TaskSetItem) => (
                    <Space direction="vertical" size={2}>
                      <strong>{it.name}</strong>
                      {!it.is_active && <Tag>已停用</Tag>}
                    </Space>
                  ),
                },
                {
                  title: "默认执行时间 / 窗口",
                  width: 210,
                  render: (_: unknown, it: TaskSetItem) => (
                    <Space direction="vertical" size={2}>
                      <span>
                        {formatTriggerSummary(
                          it.default_trigger_type,
                          it.default_trigger_config
                        )}
                      </span>
                      {it.default_daily_window_start && it.default_daily_window_end && (
                        <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                          每日窗口 {it.default_daily_window_start}~{it.default_daily_window_end}
                        </Typography.Text>
                      )}
                    </Space>
                  ),
                },
                {
                  title: "消息内容",
                  width: 250,
                  render: (_: unknown, it: TaskSetItem) => (
                    <Space direction="vertical" size={2}>
                      <Typography.Text ellipsis style={{ maxWidth: 230 }}>
                        {it.messages?.map((m) => m.content).join(" → ") || it.message_content}
                      </Typography.Text>
                      <Space size={4} wrap>
                        <Tag>{it.send_strategy}</Tag>
                        <Tag>{it.messages?.length || 1} 条</Tag>
                        {it.normalize_dot_prefix && <Tag color="gold">。→.</Tag>}
                        {it.skip_duplicate_enqueue && <Tag color="green">去重</Tag>}
                        {it.conflict_policy === "block_when_busy" && (
                          <Tag color="purple">互斥避让</Tag>
                        )}
                        {it.capture_reply && <Tag color="cyan">回复捕获</Tag>}
                      </Space>
                    </Space>
                  ),
                },
                {
                  title: "操作",
                  width: 150,
                  render: (_: unknown, it: TaskSetItem) => (
                    <Space>
                      <Button size="small" onClick={() => openEditItemModal(it)}>
                        编辑
                      </Button>
                      <Popconfirm
                        title={`确认删除命令项「${it.name}」？`}
                        description="将同步移除该命令项下所有账号的派生任务与待发队列。"
                        onConfirm={() =>
                          deleteItemMut.mutate({ setId: detail.id, itemId: it.id })
                        }
                      >
                        <Button size="small" danger>
                          删除
                        </Button>
                      </Popconfirm>
                    </Space>
                  ),
                },
              ]}
            />
          </Card>
        </Space>
      )}

      {/* Modal 1: 新建/编辑任务集合 */}
      <Modal
        title={editingSet ? "编辑任务集合" : "新建任务集合"}
        open={setModalOpen}
        onCancel={() => {
          setSetModalOpen(false);
          setEditingSet(null);
        }}
        onOk={() => setForm.submit()}
        confirmLoading={createSetMut.isPending || updateSetMut.isPending}
      >
        <Form form={setForm} layout="vertical" onFinish={handleSetFormSubmit}>
          <Form.Item
            name="name"
            label="集合名称"
            rules={[{ required: true, message: "请输入集合名称" }]}
          >
            <Input placeholder="例如：修仙日常挂机方案" />
          </Form.Item>
          <Form.Item name="code" label="唯一代码（可选）">
            <Input placeholder="例如：xiuxian_daily" />
          </Form.Item>
          <Form.Item
            name="group_id"
            label="共享目标群组"
            rules={[{ required: true, message: "请选择目标群组" }]}
          >
            <Select
              placeholder="选择目标群组"
              options={activeGroups.map((g) => ({
                label: `${g.name}${g.can_send ? "" : "（待校验）"}`,
                value: g.id,
              }))}
            />
          </Form.Item>
          <Form.Item name="description" label="方案描述">
            <Input.TextArea rows={2} placeholder="简要说明该挂机方案适用场景" />
          </Form.Item>
          <Form.Item name="is_active" label="启用集合" valuePropName="checked">
            <Switch />
          </Form.Item>
        </Form>
      </Modal>

      {/* Modal 2: 添加/编辑命令模板项 */}
      <Modal
        title={editingItem ? `编辑命令项 — ${editingItem.name}` : "添加命令模板项"}
        open={itemModalOpen}
        width={820}
        onCancel={() => {
          setItemModalOpen(false);
          setEditingItem(null);
        }}
        onOk={() => itemForm.submit()}
        confirmLoading={addItemMut.isPending || updateItemMut.isPending}
      >
        <Form form={itemForm} layout="vertical" onFinish={handleItemFormSubmit}>
          <Space style={{ width: "100%" }} size="middle" align="start">
            <Form.Item
              name="name"
              label="命令项名称"
              rules={[{ required: true, message: "请输入命令项名称" }]}
              style={{ flex: 2 }}
            >
              <Input placeholder="例如：道务 / 闭关修炼 / 野外历练" />
            </Form.Item>
            <Form.Item name="default_trigger_type" label="默认触发类型" style={{ flex: 1 }}>
              <Select
                options={[
                  { label: "Cron（每日/定时）", value: "cron" },
                  { label: "Interval（固定间隔）", value: "interval" },
                  { label: "Date（一次性）", value: "date" },
                ]}
              />
            </Form.Item>
          </Space>

          {itemTriggerType === "interval" && (
            <Space style={{ width: "100%" }} align="end" wrap>
              <Form.Item
                name="interval_seconds"
                label="默认间隔（秒）"
                rules={[{ required: true, message: "请输入间隔秒数" }]}
              >
                <InputNumber min={1} max={86400 * 30} style={{ width: 200 }} />
              </Form.Item>
              <Space style={{ marginBottom: 24 }}>
                <Button size="small" onClick={() => itemForm.setFieldValue("interval_seconds", 1500)}>
                  25分钟
                </Button>
                <Button size="small" onClick={() => itemForm.setFieldValue("interval_seconds", 1800)}>
                  30分钟
                </Button>
                <Button size="small" onClick={() => itemForm.setFieldValue("interval_seconds", 3600)}>
                  60分钟
                </Button>
              </Space>
            </Space>
          )}

          {itemTriggerType === "cron" && (
            <>
              <Space style={{ width: "100%" }} size="middle" align="start">
                <Form.Item
                  name="cron_hour"
                  label="小时（0-23 或表达式，可选）"
                  style={{ flex: 1 }}
                >
                  <Input placeholder="8 或 8,20 或 */2" />
                </Form.Item>
                <Form.Item
                  name="cron_minute"
                  label="分钟（0-59 或表达式，可选）"
                  style={{ flex: 1 }}
                >
                  <Input placeholder="0" />
                </Form.Item>
                <Form.Item
                  name="cron_day_of_week"
                  label="星期（可选，如 0 或 mon-fri）"
                  style={{ flex: 1 }}
                >
                  <Input placeholder="留空不限" />
                </Form.Item>
              </Space>
              <Space style={{ width: "100%" }} size="middle" align="start">
                <Form.Item name="cron_year" label="年（可选）" style={{ flex: 1 }}>
                  <Input placeholder="如 2026" />
                </Form.Item>
                <Form.Item name="cron_month" label="月（可选）" style={{ flex: 1 }}>
                  <Input placeholder="如 1-12" />
                </Form.Item>
                <Form.Item name="cron_day" label="日（可选）" style={{ flex: 1 }}>
                  <Input placeholder="如 1 或 last" />
                </Form.Item>
                <Form.Item name="cron_second" label="秒（可选）" style={{ flex: 1 }}>
                  <Input placeholder="如 0 或 30" />
                </Form.Item>
              </Space>
            </>
          )}

          {itemTriggerType === "date" && (
            <Form.Item
              name="run_date"
              label="一次性执行时间"
              rules={[{ required: true, message: "请选择执行时间" }]}
            >
              <DatePicker showTime style={{ width: "100%" }} />
            </Form.Item>
          )}

          <Space style={{ width: "100%" }} size="middle" align="start">
            <Form.Item
              name="default_daily_window_start"
              label="默认每日窗口开始 (HH:MM)"
              style={{ flex: 1 }}
            >
              <Input placeholder="如 08:00（留空全天）" />
            </Form.Item>
            <Form.Item
              name="default_daily_window_end"
              label="默认每日窗口结束 (HH:MM)"
              style={{ flex: 1 }}
            >
              <Input placeholder="如 23:00（支持跨午夜）" />
            </Form.Item>
            <Form.Item name="send_strategy" label="多消息发送策略" style={{ flex: 1 }}>
              <Select
                options={[
                  { label: "fixed（按序全发）", value: "fixed" },
                  { label: "all（按序全发）", value: "all" },
                  { label: "random（随机 1 条）", value: "random" },
                  { label: "round_robin（按号轮换）", value: "round_robin" },
                ]}
              />
            </Form.Item>
          </Space>

          <Form.List name="messages">
            {(fields, { add, remove }) => (
              <>
                <div
                  style={{
                    display: "flex",
                    justifyContent: "space-between",
                    marginBottom: 8,
                  }}
                >
                  <span style={{ fontWeight: 600 }}>命令消息列表</span>
                  <Button
                    size="small"
                    type="dashed"
                    icon={<PlusOutlined />}
                    onClick={() =>
                      add({ content: "", delay_after_min: 0, delay_after_max: 0 })
                    }
                  >
                    添加一条消息
                  </Button>
                </div>
                {fields.map((field, index) => (
                  <Card
                    key={field.key}
                    size="small"
                    style={{ marginBottom: 10 }}
                    title={`消息 ${index + 1}`}
                    extra={
                      fields.length > 1 ? (
                        <Button danger type="text" onClick={() => remove(field.name)}>
                          删除
                        </Button>
                      ) : null
                    }
                  >
                    <Form.Item
                      name={[field.name, "content"]}
                      label="消息内容"
                      rules={[{ required: true, message: "请输入消息内容" }]}
                    >
                      <Input.TextArea rows={2} placeholder="如 .道务 或 。闭关修炼" />
                    </Form.Item>
                    <Space style={{ width: "100%" }} size="middle">
                      <Form.Item
                        name={[field.name, "delay_after_min"]}
                        label="发送后最小延迟(秒)"
                        style={{ flex: 1 }}
                      >
                        <InputNumber min={0} max={86400} style={{ width: "100%" }} />
                      </Form.Item>
                      <Form.Item
                        name={[field.name, "delay_after_max"]}
                        label="发送后最大延迟(秒)"
                        style={{ flex: 1 }}
                      >
                        <InputNumber min={0} max={86400} style={{ width: "100%" }} />
                      </Form.Item>
                    </Space>
                  </Card>
                ))}
              </>
            )}
          </Form.List>

          <Collapse
            ghost
            items={[
              {
                key: "advanced",
                label: "高级选项（随机延迟、互斥避让、回复捕获与风控暂停词）",
                children: (
                  <>
                    <Space style={{ width: "100%" }} size="middle">
                      <Form.Item
                        name="random_delay_min"
                        label="最小随机延迟(秒)"
                        style={{ flex: 1 }}
                      >
                        <InputNumber min={0} max={86400} style={{ width: "100%" }} />
                      </Form.Item>
                      <Form.Item
                        name="random_delay_max"
                        label="最大随机延迟(秒)"
                        style={{ flex: 1 }}
                      >
                        <InputNumber min={0} max={86400} style={{ width: "100%" }} />
                      </Form.Item>
                      <Form.Item name="conflict_policy" label="互斥策略" style={{ flex: 1 }}>
                        <Select
                          options={[
                            { label: "block_when_busy（推荐）", value: "block_when_busy" },
                            { label: "ignore_busy", value: "ignore_busy" },
                          ]}
                        />
                      </Form.Item>
                      <Form.Item name="max_retries" label="失败熔断阈值" style={{ flex: 1 }}>
                        <InputNumber min={0} max={20} style={{ width: "100%" }} />
                      </Form.Item>
                    </Space>
                    <Space size="large" wrap>
                      <Form.Item
                        name="normalize_dot_prefix"
                        label="规范化句号前缀（。→.）"
                        valuePropName="checked"
                      >
                        <Switch />
                      </Form.Item>
                      <Form.Item
                        name="skip_duplicate_enqueue"
                        label="防重复入队"
                        valuePropName="checked"
                      >
                        <Switch />
                      </Form.Item>
                      <Form.Item
                        name="capture_reply"
                        label="捕获 Bot 回复与反挂机检测"
                        valuePropName="checked"
                      >
                        <Switch />
                      </Form.Item>
                      <Form.Item name="is_active" label="启用此命令项" valuePropName="checked">
                        <Switch />
                      </Form.Item>
                    </Space>
                    {itemCaptureReply && (
                      <Space style={{ width: "100%" }} size="middle">
                        <Form.Item name="bot_identifier" label="目标 Bot" style={{ flex: 1 }}>
                          <Input placeholder="@game_bot" />
                        </Form.Item>
                        <Form.Item
                          name="pause_keywords"
                          label="额外风控暂停词（逗号分隔）"
                          style={{ flex: 2 }}
                        >
                          <Input placeholder="默认内置 自证,验证码,举报机器人" />
                        </Form.Item>
                      </Space>
                    )}
                  </>
                ),
              },
            ]}
          />
        </Form>
      </Modal>

      {/* Modal 3: 管理绑定账号 & 按标签全选 */}
      <Modal
        title="管理绑定账号与阶梯错峰"
        open={accountsModalOpen}
        width={760}
        onCancel={() => setAccountsModalOpen(false)}
        footer={[
          <Button key="cancel" onClick={() => setAccountsModalOpen(false)}>
            取消
          </Button>,
          <Button
            key="preview"
            icon={<EyeOutlined />}
            loading={previewMut.isPending}
            onClick={() => detail && runPreview(detail, accountDrafts)}
          >
            预览生效矩阵
          </Button>,
          <Button
            key="save"
            type="primary"
            loading={replaceAccountsMut.isPending}
            onClick={() =>
              detail &&
              replaceAccountsMut.mutate({ setId: detail.id, accounts: accountDrafts })
            }
          >
            保存绑定账号
          </Button>,
        ]}
      >
        <Space direction="vertical" size="middle" style={{ width: "100%" }}>
          <Card size="small" title="快速选择与批量错峰">
            <Space wrap style={{ width: "100%" }}>
              <Select
                mode="multiple"
                allowClear
                style={{ minWidth: 240 }}
                placeholder="按账号标签筛选"
                value={selectedTags}
                onChange={setSelectedTags}
                options={allTags.map((t) => ({ label: t, value: t }))}
              />
              <Button
                onClick={() => {
                  const matched = allAccounts.filter(
                    (a) =>
                      selectedTags.length === 0 ||
                      selectedTags.every((t) => (a.tags ?? []).includes(t))
                  );
                  const existingMap = new Map(
                    accountDrafts.map((row) => [row.account_id, row])
                  );
                  const merged = [...accountDrafts];
                  for (const acc of matched) {
                    if (!existingMap.has(acc.id)) {
                      merged.push({
                        account_id: acc.id,
                        is_active: true,
                        offset_minutes: 0,
                      });
                    }
                  }
                  setAccountDrafts(merged);
                  message.success(`已加入 ${matched.length} 个匹配账号`);
                }}
              >
                按标签全选加入
              </Button>
              <Button
                onClick={() =>
                  setAccountDrafts((prev) =>
                    prev.map((row, idx) => ({
                      ...row,
                      offset_minutes: idx * 10,
                    }))
                  )
                }
              >
                一键阶梯错峰 (+10m)
              </Button>
            </Space>
            <div style={{ marginTop: 10 }}>
              <Select
                mode="multiple"
                style={{ width: "100%" }}
                placeholder="勾选要绑定的发送账号（支持预绑定未登录账号）"
                value={accountDrafts.map((d) => d.account_id)}
                onChange={(ids: number[]) => {
                  const map = new Map(accountDrafts.map((d) => [d.account_id, d]));
                  setAccountDrafts(
                    ids.map(
                      (id) =>
                        map.get(id) ?? {
                          account_id: id,
                          is_active: true,
                          offset_minutes: 0,
                        }
                    )
                  );
                }}
                options={allAccounts.map((acc) => ({
                  label: `${acc.name || acc.phone || `账号${acc.id}`} [${
                    acc.status === "active" ? "已登录" : "未登录"
                  }]${acc.tags?.length ? ` (${acc.tags.join("/")})` : ""}`,
                  value: acc.id,
                }))}
              />
            </div>
          </Card>

          <Table
            rowKey="account_id"
            size="small"
            pagination={false}
            dataSource={accountDrafts}
            columns={[
              {
                title: "账号",
                render: (_: unknown, row: AccountDraftRow) => {
                  const acc = accountById.get(row.account_id);
                  return (
                    <Space size={4} wrap>
                      <span>{acc?.name || acc?.phone || `账号 ${row.account_id}`}</span>
                      {acc?.status === "active" ? (
                        <Tag color="green">已登录</Tag>
                      ) : (
                        <Tag color="orange">未登录待启用</Tag>
                      )}
                      {acc?.risk_paused && <Tag color="red">账号风控冻结</Tag>}
                    </Space>
                  );
                },
              },
              {
                title: "本集合开关",
                width: 110,
                render: (_: unknown, row: AccountDraftRow) => (
                  <Switch
                    checked={row.is_active}
                    onChange={(checked) =>
                      setAccountDrafts((prev) =>
                        prev.map((item) =>
                          item.account_id === row.account_id
                            ? { ...item, is_active: checked }
                            : item
                        )
                      )
                    }
                  />
                ),
              },
              {
                title: "时间偏移（分钟）",
                width: 170,
                render: (_: unknown, row: AccountDraftRow) => (
                  <InputNumber
                    min={-720}
                    max={720}
                    value={row.offset_minutes}
                    suffix="分钟"
                    style={{ width: 130 }}
                    onChange={(val) =>
                      setAccountDrafts((prev) =>
                        prev.map((item) =>
                          item.account_id === row.account_id
                            ? { ...item, offset_minutes: Number(val ?? 0) }
                            : item
                        )
                      )
                    }
                  />
                ),
              },
              {
                title: "移除",
                width: 80,
                render: (_: unknown, row: AccountDraftRow) => (
                  <Button
                    size="small"
                    danger
                    type="link"
                    onClick={() =>
                      setAccountDrafts((prev) =>
                        prev.filter((item) => item.account_id !== row.account_id)
                      )
                    }
                  >
                    移除
                  </Button>
                ),
              },
            ]}
          />
        </Space>
      </Modal>

      {/* Modal 4: 单账号单命令项自定义覆写 */}
      <Modal
        title={
          overrideTarget
            ? `自定义执行时间 — ${overrideTarget.binding.account_name} × ${overrideTarget.item.name}`
            : "自定义执行时间"
        }
        open={Boolean(overrideTarget)}
        width={640}
        onCancel={() => setOverrideTarget(null)}
        onOk={() => overrideForm.submit()}
        confirmLoading={upsertOverrideMut.isPending}
      >
        {overrideTarget && (
          <Alert
            type="info"
            showIcon
            style={{ marginBottom: 14 }}
            message={`模板默认：${formatTriggerSummary(
              overrideTarget.item.default_trigger_type,
              overrideTarget.item.default_trigger_config
            )} · 当前账号偏移：${overrideTarget.binding.offset_minutes} 分钟`}
            description="开启「自定义触发时间」后将严格按此处显式时间执行，不再叠加账号偏移量；关闭则恢复继承默认规则 + 账号偏移。"
          />
        )}
        <Form form={overrideForm} layout="vertical" onFinish={handleOverrideFormSubmit}>
          <Form.Item name="enabled_mode" label="启用状态">
            <Radio.Group>
              <Radio.Button value="inherit">继承集合与命令项默认</Radio.Button>
              <Radio.Button value="enabled">显式启用</Radio.Button>
              <Radio.Button value="disabled">仅对该账号关闭此项</Radio.Button>
            </Radio.Group>
          </Form.Item>

          <Form.Item
            name="override_time"
            label="自定义触发时间（开启后不叠加账号偏移）"
            valuePropName="checked"
          >
            <Switch />
          </Form.Item>

          {ovOverrideTime && (
            <Card size="small" style={{ marginBottom: 14 }}>
              <Form.Item name="trigger_type" label="触发类型">
                <Select
                  options={[
                    { label: "Cron（每日/定时）", value: "cron" },
                    { label: "Interval（固定间隔）", value: "interval" },
                    { label: "Date（一次性）", value: "date" },
                  ]}
                />
              </Form.Item>
              {ovTriggerType === "interval" && (
                <Space align="end" wrap>
                  <Form.Item
                    name="interval_seconds"
                    label="间隔（秒）"
                    rules={[{ required: true, message: "请输入间隔秒数" }]}
                  >
                    <InputNumber min={1} max={86400 * 30} style={{ width: 180 }} />
                  </Form.Item>
                  <Space style={{ marginBottom: 24 }}>
                    <Button
                      size="small"
                      onClick={() => overrideForm.setFieldValue("interval_seconds", 1500)}
                    >
                      25分钟
                    </Button>
                    <Button
                      size="small"
                      onClick={() => overrideForm.setFieldValue("interval_seconds", 1800)}
                    >
                      30分钟
                    </Button>
                  </Space>
                </Space>
              )}
              {ovTriggerType === "cron" && (
                <>
                  <Space style={{ width: "100%" }} size="middle">
                    <Form.Item name="cron_hour" label="小时（可选）" style={{ flex: 1 }}>
                      <Input placeholder="8" />
                    </Form.Item>
                    <Form.Item name="cron_minute" label="分钟（可选）" style={{ flex: 1 }}>
                      <Input placeholder="30" />
                    </Form.Item>
                    <Form.Item name="cron_day_of_week" label="星期（可选，含 0）" style={{ flex: 1 }}>
                      <Input placeholder="留空不限" />
                    </Form.Item>
                  </Space>
                  <Space style={{ width: "100%" }} size="middle">
                    <Form.Item name="cron_year" label="年（可选）" style={{ flex: 1 }}>
                      <Input placeholder="如 2026" />
                    </Form.Item>
                    <Form.Item name="cron_month" label="月（可选）" style={{ flex: 1 }}>
                      <Input placeholder="如 1-12" />
                    </Form.Item>
                    <Form.Item name="cron_day" label="日（可选）" style={{ flex: 1 }}>
                      <Input placeholder="如 1" />
                    </Form.Item>
                    <Form.Item name="cron_second" label="秒（可选）" style={{ flex: 1 }}>
                      <Input placeholder="如 0" />
                    </Form.Item>
                  </Space>
                </>
              )}
              {ovTriggerType === "date" && (
                <Form.Item
                  name="run_date"
                  label="执行时间"
                  rules={[{ required: true, message: "请选择执行时间" }]}
                >
                  <DatePicker showTime style={{ width: "100%" }} />
                </Form.Item>
              )}
            </Card>
          )}

          <Form.Item
            name="override_window"
            label="自定义每日活跃窗口"
            valuePropName="checked"
          >
            <Switch />
          </Form.Item>

          {ovOverrideWindow && (
            <Space style={{ width: "100%" }} size="middle">
              <Form.Item
                name="daily_window_start"
                label="窗口开始 (HH:MM)"
                rules={[{ required: true, message: "请输入开始时间" }]}
                style={{ flex: 1 }}
              >
                <Input placeholder="08:00" />
              </Form.Item>
              <Form.Item
                name="daily_window_end"
                label="窗口结束 (HH:MM)"
                rules={[{ required: true, message: "请输入结束时间" }]}
                style={{ flex: 1 }}
              >
                <Input placeholder="23:00" />
              </Form.Item>
            </Space>
          )}
        </Form>
      </Modal>

      {/* Modal 5: 生效时间预览结果 */}
      <Modal
        title="生效时间预览（无落库校验）"
        open={previewModalOpen}
        width={900}
        onCancel={() => setPreviewModalOpen(false)}
        footer={[
          <Button key="close" type="primary" onClick={() => setPreviewModalOpen(false)}>
            关闭
          </Button>,
        ]}
      >
        <Table
          rowKey={(r) => `${r.account_id}:${r.item_index}:${r.task_set_item_id ?? "new"}`}
          size="small"
          pagination={false}
          dataSource={previewResult?.matrix ?? []}
          scroll={{ x: 820 }}
          columns={[
            { title: "账号", dataIndex: "account_name", width: 130 },
            { title: "命令项", dataIndex: "item_name", width: 130 },
            {
              title: "来源模式",
              width: 130,
              render: (_: unknown, c: TaskSetMatrixCell) => {
                const m = SOURCE_MODE_META[c.source_mode] ?? SOURCE_MODE_META.inherited;
                return (
                  <Tag color={m.color}>
                    {c.source_mode === "offset"
                      ? `${m.label} ${c.applied_offset_minutes >= 0 ? `+${c.applied_offset_minutes}m` : `${c.applied_offset_minutes}m`}`
                      : m.label}
                  </Tag>
                );
              },
            },
            {
              title: "生效规则",
              width: 200,
              render: (_: unknown, c: TaskSetMatrixCell) => (
                <span>
                  {formatTriggerSummary(
                    c.effective_trigger_type,
                    c.effective_trigger_config,
                    c.applied_offset_minutes
                  )}
                  {c.effective_daily_window_start && c.effective_daily_window_end
                    ? ` (${c.effective_daily_window_start}~${c.effective_daily_window_end})`
                    : ""}
                </span>
              ),
            },
            {
              title: "下次触发时间",
              width: 150,
              render: (_: unknown, c: TaskSetMatrixCell) =>
                c.next_run_at ? dayjs(c.next_run_at).format("MM-DD HH:mm:ss") : "-",
            },
            {
              title: "状态 / 提示",
              render: (_: unknown, c: TaskSetMatrixCell) => (
                <Space size={4} wrap>
                  {c.cross_day_shift !== 0 && (
                    <Tag color="gold">
                      {c.cross_day_shift > 0 ? "跨日 +1天" : "跨日 -1天"}
                    </Tag>
                  )}
                  {c.block_reason && BLOCK_REASON_META[c.block_reason] && (
                    <Tag color={BLOCK_REASON_META[c.block_reason].color}>
                      {BLOCK_REASON_META[c.block_reason].text}
                    </Tag>
                  )}
                  {c.warnings
                    .filter((w) => !w.includes("跨日"))
                    .map((w, i) => (
                      <Tag color="gold" key={i}>
                        {w}
                      </Tag>
                    ))}
                  {!c.block_reason && c.warnings.length === 0 && (
                    <Tag color="success">可执行</Tag>
                  )}
                </Space>
              ),
            },
          ]}
        />
      </Modal>
    </div>
  );
}
