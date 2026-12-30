import { type Key, useState } from "react";
import { useNavigate } from "react-router-dom";
import { PageHeader } from "../components/PageHeader";
import {
  Button,
  Card,
  Collapse,
  DatePicker,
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
  message,
} from "antd";
import { DeleteOutlined, PlusOutlined } from "@ant-design/icons";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import dayjs, { type Dayjs } from "dayjs";
import { fetchAccounts, type Account } from "../api/accounts";
import { fetchAllGroups, type Group } from "../api/groups";
import { GroupSelect } from "../components/GroupSelect";
import {
  SEND_STRATEGY_LABELS,
  TASK_STATUS_LABELS,
  TRIGGER_TYPE_LABELS,
  getDisplayMeta,
} from "../utils/displayLabels";
import {
  DEFAULT_INTERVAL_SECONDS,
  INTERVAL_PRESETS,
  formatIntervalSummary,
  formatTaskScheduleSummary,
  isSameIntervalInput,
  parseIntervalSecondsFromConfig,
  parseTaskTriggerObject,
  splitIntervalSeconds,
  validateIntervalParts,
  type IntervalInputValue,
  type IntervalParts,
} from "../utils/taskSchedule";
import {
  batchDeleteTasks,
  createTask,
  deleteTask,
  fetchTasks,
  fetchTaskStats,
  pauseTask,
  resumeTask,
  runTaskNow,
  testSendTask,
  updateTask,
  type AccountSelector,
  type Task,
  type TaskMessageItem,
} from "../api/tasks";

type AccountMode = "single" | "by_tags" | "explicit";

type TaskFormValues = {
  code?: string;
  name: string;
  account_mode: AccountMode;
  account_id?: number;
  selector_account_ids?: number[];
  selector_required_tags?: string[];
  selector_exclude_tags?: string[];
  selector_only_active?: boolean;
  selector_only_idle?: boolean;
  selector_limit?: number;
  selector_selection_order?: "id_asc" | "id_desc" | "random";
  group_id: number;
  trigger_type: "interval" | "cron" | "date";
  interval_hours?: IntervalInputValue;
  interval_minutes?: IntervalInputValue;
  interval_seconds?: IntervalInputValue;
  cron_hour?: number;
  cron_minute?: number;
  run_date?: Dayjs;
  send_strategy: "fixed" | "all" | "random" | "round_robin";
  messages: TaskMessageItem[];
  stagger_min_seconds?: number;
  stagger_max_seconds?: number;
  conflict_policy: "block_when_busy" | "ignore_busy";
  skip_duplicate_enqueue: boolean;
  daily_window_start?: string;
  daily_window_end?: string;
  capture_reply: boolean;
  bot_identifier?: string;
  pause_keywords?: string;
  normalize_dot_prefix: boolean;
  random_delay_min?: number;
  random_delay_max?: number;
  start_time?: Dayjs;
  end_time?: Dayjs;
  max_retries?: number;
  is_active?: boolean;
};

function HiddenValidatorSlot() {
  return null;
}

function buildTriggerConfig(values: TaskFormValues) {
  if (values.trigger_type === "interval") {
    const check = validateIntervalParts(
      values.interval_hours,
      values.interval_minutes,
      values.interval_seconds
    );
    if (!check.valid || check.totalSeconds === undefined) {
      throw new Error(check.error || "固定间隔配置无效");
    }
    return JSON.stringify({ seconds: check.totalSeconds });
  }
  if (values.trigger_type === "cron") {
    return JSON.stringify({
      hour: values.cron_hour ?? 9,
      minute: values.cron_minute ?? 0,
    });
  }
  return JSON.stringify({
    run_date: (values.run_date ?? dayjs()).toISOString(),
  });
}

function extractTriggerFields(task: Task) {
  const config = parseTaskTriggerObject(task.trigger_config);

  const parsedIntervalSeconds =
    task.trigger_type === "interval"
      ? parseIntervalSecondsFromConfig(task.trigger_config)
      : null;
  const intervalParts = splitIntervalSeconds(
    parsedIntervalSeconds ?? DEFAULT_INTERVAL_SECONDS
  );

  return {
    interval_hours: intervalParts.hours,
    interval_minutes: intervalParts.minutes,
    interval_seconds: intervalParts.seconds,
    cron_hour: typeof config.hour === "number" ? config.hour : 9,
    cron_minute: typeof config.minute === "number" ? config.minute : 0,
    run_date: typeof config.run_date === "string" ? dayjs(config.run_date) : undefined,
  };
}

function normalizeMessages(task: Task): TaskMessageItem[] {
  if (task.messages?.length) {
    return task.messages.map((item) => ({
      content: item.content,
      delay_after_min: item.delay_after_min ?? 0,
      delay_after_max: item.delay_after_max ?? 0,
    }));
  }
  if (task.message_content) {
    return [
      {
        content: task.message_content,
        delay_after_min: 0,
        delay_after_max: 0,
      },
    ];
  }
  return [
    {
      content: "",
      delay_after_min: 0,
      delay_after_max: 0,
    },
  ];
}

export function Tasks() {
  const navigate = useNavigate();
  const [open, setOpen] = useState(false);
  const [editRecord, setEditRecord] = useState<Task | null>(null);
  const [legacyIntervalSnapshot, setLegacyIntervalSnapshot] = useState<{
    totalSeconds: number;
    parts: IntervalParts;
  } | null>(null);
  const [selectedRowKeys, setSelectedRowKeys] = useState<Key[]>([]);
  const [source, setSource] = useState<"manual" | "task_set" | "all">("manual");
  const [page, setPage] = useState(1);
  const [pageSize, setPageSize] = useState(20);
  const [form] = Form.useForm<TaskFormValues>();
  const qc = useQueryClient();

  const { data, isLoading } = useQuery({
    queryKey: ["tasks", source, page, pageSize],
    queryFn: () => fetchTasks((page - 1) * pageSize, pageSize, undefined, source),
  });
  const { data: statsData } = useQuery({
    queryKey: ["tasks", "stats"],
    queryFn: fetchTaskStats,
  });
  const { data: accountsData } = useQuery({
    queryKey: ["accounts", "senders"],
    queryFn: () => fetchAccounts(0, 200),
  });
  const { data: allGroupsData } = useQuery({
    queryKey: ["groups", "all"],
    queryFn: fetchAllGroups,
    staleTime: 30_000,
  });

  const allAccounts: Account[] = accountsData?.items ?? [];
  const activeAccounts = allAccounts.filter((account: Account) => account.status === "active");
  const allGroupsList: Group[] = allGroupsData ?? [];
  const allTagOptions = Array.from(
    new Set(allAccounts.flatMap((a) => a.tags ?? []))
  ).map((t) => ({ label: t, value: t }));

  const createMut = useMutation({
    mutationFn: (vals: Record<string, unknown>) => createTask(vals),
    onSuccess: () => {
      message.success("任务创建成功");
      qc.invalidateQueries({ queryKey: ["tasks"] });
      setOpen(false);
      form.resetFields();
    },
    onError: (err: Error) => message.error(err.message || "创建任务失败"),
  });

  const updateMut = useMutation({
    mutationFn: ({ id, ...vals }: { id: number } & Record<string, unknown>) =>
      updateTask(id, vals),
    onSuccess: () => {
      message.success("任务更新成功");
      qc.invalidateQueries({ queryKey: ["tasks"] });
      setOpen(false);
      setEditRecord(null);
      setLegacyIntervalSnapshot(null);
      form.resetFields();
    },
    onError: (err: Error) => message.error(err.message || "更新任务失败"),
  });

  const deleteMut = useMutation({
    mutationFn: (id: number) => deleteTask(id),
    onSuccess: (_res, id) => {
      message.success("任务已删除");
      setSelectedRowKeys((prev) => prev.filter((key) => Number(key) !== id));
      qc.invalidateQueries({ queryKey: ["tasks"] });
      qc.invalidateQueries({ queryKey: ["task-queue"] });
    },
    onError: (err: Error) => {
      message.error(err.message || "删除任务失败");
    },
  });

  const batchDeleteMut = useMutation({
    mutationFn: (ids: number[]) => batchDeleteTasks(ids),
    onSuccess: (res) => {
      message.success(res.message);
      setSelectedRowKeys([]);
      qc.invalidateQueries({ queryKey: ["tasks"] });
      qc.invalidateQueries({ queryKey: ["task-queue"] });
    },
    onError: (err: Error) => {
      message.error(err.message || "批量删除任务失败");
    },
  });

  const pauseMut = useMutation({
    mutationFn: (id: number) => pauseTask(id),
    onSuccess: () => qc.invalidateQueries({ queryKey: ["tasks"] }),
    onError: (err: Error) => message.error(err.message || "暂停任务失败"),
  });

  const resumeMut = useMutation({
    mutationFn: (id: number) => resumeTask(id),
    onSuccess: () => qc.invalidateQueries({ queryKey: ["tasks"] }),
    onError: (err: Error) => message.error(err.message || "恢复任务失败"),
  });

  const runNowMut = useMutation({
    mutationFn: (id: number) => runTaskNow(id),
    onSuccess: (result) => {
      message.success(result.message);
      qc.invalidateQueries({ queryKey: ["tasks"] });
      qc.invalidateQueries({ queryKey: ["task-queue"] });
      qc.invalidateQueries({ queryKey: ["logs"] });
    },
    onError: (err: Error) => message.error(err.message || "立即执行失败"),
  });

  const testSendMut = useMutation({
    mutationFn: (payload: {
      account_id: number;
      group_id: number;
      messages: TaskMessageItem[];
      max_retries: number;
      normalize_dot_prefix?: boolean;
    }) => testSendTask(payload),
    onSuccess: (result) => {
      message[result.success ? "success" : "warning"](result.message);
      qc.invalidateQueries({ queryKey: ["logs"] });
    },
    onError: (err: Error) => message.error(err.message || "测试发送失败"),
  });

  const buildPayload = (vals: TaskFormValues) => {
    let account_id: number | null = null;
    let account_selector: AccountSelector | null = null;

    if (vals.account_mode === "single") {
      account_id = vals.account_id ?? null;
      account_selector = null;
    } else if (vals.account_mode === "explicit") {
      account_id = null;
      account_selector = {
        mode: "explicit",
        account_ids: vals.selector_account_ids ?? [],
        only_active: vals.selector_only_active ?? true,
        only_idle: Boolean(vals.selector_only_idle),
        limit: vals.selector_limit || undefined,
        selection_order: vals.selector_selection_order || undefined,
      };
    } else {
      account_id = null;
      account_selector = {
        mode: "by_tags",
        required_tags: vals.selector_required_tags ?? [],
        exclude_tags: vals.selector_exclude_tags ?? [],
        only_active: vals.selector_only_active ?? true,
        only_idle: Boolean(vals.selector_only_idle),
        limit: vals.selector_limit || undefined,
        selection_order: vals.selector_selection_order || undefined,
      };
    }

    const preserveLegacyInterval =
      Boolean(editRecord && legacyIntervalSnapshot && vals.trigger_type === "interval") &&
      isSameIntervalInput(vals.interval_hours, legacyIntervalSnapshot!.parts.hours) &&
      isSameIntervalInput(vals.interval_minutes, legacyIntervalSnapshot!.parts.minutes) &&
      isSameIntervalInput(vals.interval_seconds, legacyIntervalSnapshot!.parts.seconds);

    const payload: Record<string, unknown> = {
      code: vals.code?.trim() ? vals.code.trim() : null,
      name: vals.name,
      message_content: vals.messages[0]?.content ?? "",
      messages: vals.messages,
      account_id,
      account_selector,
      group_id: vals.group_id,
      send_strategy: vals.send_strategy ?? "fixed",
      random_delay_min: vals.random_delay_min ?? 1,
      random_delay_max: vals.random_delay_max ?? 10,
      stagger_min_seconds: vals.stagger_min_seconds ?? 0,
      stagger_max_seconds: vals.stagger_max_seconds ?? 0,
      conflict_policy: vals.conflict_policy ?? "block_when_busy",
      skip_duplicate_enqueue: vals.skip_duplicate_enqueue ?? true,
      daily_window_start: vals.daily_window_start?.trim() ? vals.daily_window_start.trim() : null,
      daily_window_end: vals.daily_window_end?.trim() ? vals.daily_window_end.trim() : null,
      capture_reply: Boolean(vals.capture_reply),
      bot_identifier: vals.bot_identifier?.trim() ? vals.bot_identifier.trim() : null,
      pause_keywords: vals.pause_keywords?.trim() ? vals.pause_keywords.trim() : null,
      normalize_dot_prefix: Boolean(vals.normalize_dot_prefix),
      start_time: vals.start_time ? vals.start_time.toISOString() : null,
      end_time: vals.end_time ? vals.end_time.toISOString() : null,
      max_retries: vals.max_retries ?? 3,
      is_active: vals.is_active ?? true,
    };

    if (!preserveLegacyInterval) {
      payload.trigger_type = vals.trigger_type;
      payload.trigger_config = buildTriggerConfig(vals);
    }

    return payload;
  };

  const onFinish = (vals: TaskFormValues) => {
    let payload: Record<string, unknown>;
    try {
      payload = buildPayload(vals);
    } catch (err) {
      message.error(err instanceof Error ? err.message : "周期配置无效");
      return;
    }
    if (editRecord) {
      updateMut.mutate({ id: editRecord.id, ...payload });
    } else {
      createMut.mutate(payload);
    }
  };

  const handleTestSend = async () => {
    const values = await form.validateFields();
    const testAccountId =
      values.account_mode === "single"
        ? values.account_id
        : values.account_mode === "explicit"
        ? values.selector_account_ids?.[0]
        : activeAccounts[0]?.id;
    if (!testAccountId) {
      message.warning("请先选择至少一个可用的发送账号");
      return;
    }
    testSendMut.mutate({
      account_id: testAccountId,
      group_id: values.group_id,
      messages: values.messages,
      max_retries: values.max_retries ?? 1,
      normalize_dot_prefix: Boolean(values.normalize_dot_prefix),
    });
  };

  const openCreateModal = () => {
    setEditRecord(null);
    setLegacyIntervalSnapshot(null);
    form.resetFields();
    form.setFieldsValue({
      account_mode: "single",
      selector_only_active: true,
      trigger_type: "interval",
      interval_hours: 1,
      interval_minutes: 0,
      interval_seconds: 0,
      send_strategy: "fixed",
      messages: [{ content: "", delay_after_min: 0, delay_after_max: 0 }],
      stagger_min_seconds: 0,
      stagger_max_seconds: 0,
      conflict_policy: "block_when_busy",
      skip_duplicate_enqueue: true,
      capture_reply: false,
      normalize_dot_prefix: false,
      random_delay_min: 1,
      random_delay_max: 10,
      max_retries: 3,
      is_active: true,
    });
    setOpen(true);
  };

  const openEditModal = (record: Task) => {
    setEditRecord(record);
    const parsedLegacySeconds =
      record.trigger_type === "interval"
        ? parseIntervalSecondsFromConfig(record.trigger_config)
        : null;
    if (parsedLegacySeconds !== null && !Number.isInteger(parsedLegacySeconds)) {
      setLegacyIntervalSnapshot({
        totalSeconds: parsedLegacySeconds,
        parts: splitIntervalSeconds(parsedLegacySeconds),
      });
    } else {
      setLegacyIntervalSnapshot(null);
    }
    form.resetFields();
    const sel = record.account_selector;
    const account_mode: AccountMode = sel
      ? sel.mode === "explicit"
        ? "explicit"
        : "by_tags"
      : "single";

    form.setFieldsValue({
      code: record.code ?? undefined,
      name: record.name,
      account_mode,
      account_id: record.account_id ?? undefined,
      selector_account_ids: sel?.account_ids ?? [],
      selector_required_tags: sel?.required_tags ?? [],
      selector_exclude_tags: sel?.exclude_tags ?? [],
      selector_only_active: sel?.only_active ?? true,
      selector_only_idle: Boolean(sel?.only_idle),
      selector_limit: sel?.limit,
      selector_selection_order: sel?.selection_order,
      group_id: record.group_id,
      trigger_type: record.trigger_type as TaskFormValues["trigger_type"],
      ...extractTriggerFields(record),
      send_strategy: (record.send_strategy as TaskFormValues["send_strategy"]) || "fixed",
      messages: normalizeMessages(record),
      stagger_min_seconds: record.stagger_min_seconds ?? 0,
      stagger_max_seconds: record.stagger_max_seconds ?? 0,
      conflict_policy: record.conflict_policy ?? "block_when_busy",
      skip_duplicate_enqueue: record.skip_duplicate_enqueue ?? true,
      daily_window_start: record.daily_window_start ?? undefined,
      daily_window_end: record.daily_window_end ?? undefined,
      capture_reply: Boolean(record.capture_reply),
      bot_identifier: record.bot_identifier ?? undefined,
      pause_keywords: record.pause_keywords ?? undefined,
      normalize_dot_prefix: Boolean(record.normalize_dot_prefix),
      random_delay_min: record.random_delay_min,
      random_delay_max: record.random_delay_max,
      start_time: record.start_time ? dayjs(record.start_time) : undefined,
      end_time: record.end_time ? dayjs(record.end_time) : undefined,
      max_retries: record.max_retries,
      is_active: record.is_active,
    });
    setOpen(true);
  };

  const accountNameMap = new Map(
    allAccounts.map((account: Account) => [
      account.id,
      account.name || account.phone || `账号 #${account.id}`,
    ])
  );
  const groupNameMap = new Map(
    allGroupsList.map((group: Group) => [
      group.id,
      group.is_active ? group.name : `${group.name}（已停用）`,
    ])
  );

  const columns = [
    { title: "编号", dataIndex: "id", width: 64 },
    {
      title: "来源",
      width: 150,
      render: (_: unknown, record: Task) =>
        record.is_managed && record.task_set_id ? (
          <Tag
            color="purple"
            style={{ cursor: "pointer" }}
            onClick={() => navigate(`/task-sets?id=${record.task_set_id}`)}
          >
            任务集合: {record.task_set_name || `#${record.task_set_id}`}
          </Tag>
        ) : (
          <Tag>手动任务</Tag>
        ),
    },
    {
      title: "任务名称",
      width: 190,
      render: (_: unknown, record: Task) => (
        <div>
          <div style={{ fontWeight: 500 }}>{record.name}</div>
          {record.code && <Tag style={{ marginTop: 2 }}>{record.code}</Tag>}
        </div>
      ),
    },
    {
      title: "发送账号",
      width: 190,
      render: (_: unknown, record: Task) => {
        const sel = record.account_selector;
        if (sel) {
          if (sel.mode === "explicit") {
            return <Tag color="geekblue">指定 {sel.account_ids?.length ?? 0} 个账号</Tag>;
          }
          return (
            <Space size={4} wrap>
              <Tag color="cyan">标签池</Tag>
              {(sel.required_tags ?? []).map((t) => (
                <Tag key={t} color="blue">
                  +{t}
                </Tag>
              ))}
            </Space>
          );
        }
        return record.account_id
          ? accountNameMap.get(record.account_id) ?? `账号 ${record.account_id}`
          : "-";
      },
    },
    {
      title: "目标群组",
      dataIndex: "group_id",
      width: 140,
      render: (value?: number) =>
        value ? groupNameMap.get(value) ?? `群组 ${value}` : "-",
    },
    {
      title: "执行周期 / 发送方式",
      width: 210,
      render: (_: unknown, record: Task) => {
        const trigMeta = getDisplayMeta(TRIGGER_TYPE_LABELS, record.trigger_type);
        const stratMeta = getDisplayMeta(SEND_STRATEGY_LABELS, record.send_strategy);
        const scheduleSummary = formatTaskScheduleSummary(record);
        return (
          <Space direction="vertical" size={2}>
            <Space size={4} wrap>
              <Tag color={trigMeta.color}>{trigMeta.label}</Tag>
              <Tag color={stratMeta.color}>{stratMeta.label}</Tag>
            </Space>
            <span style={{ fontSize: 12, color: "#333", fontWeight: 500 }}>
              {scheduleSummary}
            </span>
            {record.daily_window_start && record.daily_window_end && (
              <span style={{ fontSize: 12, color: "#666" }}>
                每日时段 {record.daily_window_start}~{record.daily_window_end}
              </span>
            )}
          </Space>
        );
      },
    },
    {
      title: "错峰与防冲突",
      width: 175,
      render: (_: unknown, record: Task) => (
        <Space direction="vertical" size={2}>
          <span style={{ fontSize: 12 }}>
            错峰 {record.stagger_min_seconds}~{record.stagger_max_seconds}秒
          </span>
          <Space size={4} wrap>
            <Tag color={record.conflict_policy === "block_when_busy" ? "purple" : "default"}>
              {record.conflict_policy === "block_when_busy" ? "忙时排队等待" : "忽略忙碌直发"}
            </Tag>
            {record.skip_duplicate_enqueue && <Tag color="green">防重复</Tag>}
            {record.normalize_dot_prefix && <Tag color="gold">。转.</Tag>}
          </Space>
        </Space>
      ),
    },
    {
      title: "下次发送窗口",
      width: 180,
      render: (_: unknown, record: Task) => {
        if (!record.next_send_window_start || !record.next_send_window_end) {
          return "-";
        }
        const start = dayjs(record.next_send_window_start).format("MM-DD HH:mm:ss");
        const end = dayjs(record.next_send_window_end).format("MM-DD HH:mm:ss");
        return start === end ? start : `${start} ~ ${end}`;
      },
    },
    {
      title: "状态",
      dataIndex: "status",
      width: 100,
      render: (value: string) => {
        const meta = getDisplayMeta(TASK_STATUS_LABELS, value);
        return <Tag color={meta.color}>{meta.label}</Tag>;
      },
    },
    {
      title: "操作",
      key: "actions",
      width: 260,
      render: (_: unknown, record: Task) => (
        <Space wrap>
          <Button size="small" onClick={() => runNowMut.mutate(record.id)}>
            立即执行
          </Button>
          {record.is_managed ? (
            <Button
              size="small"
              type="link"
              onClick={() =>
                navigate(record.task_set_id ? `/task-sets?id=${record.task_set_id}` : "/task-sets")
              }
            >
              前往集合管理
            </Button>
          ) : (
            <>
              {record.status === "active" ? (
                <Button size="small" onClick={() => pauseMut.mutate(record.id)}>
                  暂停
                </Button>
              ) : (
                <Button size="small" onClick={() => resumeMut.mutate(record.id)}>
                  恢复
                </Button>
              )}
              <Button size="small" onClick={() => openEditModal(record)}>
                编辑
              </Button>
              <Popconfirm title="确认删除?" onConfirm={() => deleteMut.mutate(record.id)}>
                <Button size="small" danger>
                  删除
                </Button>
              </Popconfirm>
            </>
          )}
        </Space>
      ),
    },
  ];

  const triggerType = Form.useWatch("trigger_type", form);
  const intervalHours = Form.useWatch("interval_hours", form);
  const intervalMinutes = Form.useWatch("interval_minutes", form);
  const intervalSeconds = Form.useWatch("interval_seconds", form);
  const isPreservingLegacyInterval =
    Boolean(editRecord && legacyIntervalSnapshot && triggerType === "interval") &&
    isSameIntervalInput(intervalHours, legacyIntervalSnapshot!.parts.hours) &&
    isSameIntervalInput(intervalMinutes, legacyIntervalSnapshot!.parts.minutes) &&
    isSameIntervalInput(intervalSeconds, legacyIntervalSnapshot!.parts.seconds);
  const intervalValidation = validateIntervalParts(
    intervalHours,
    intervalMinutes,
    intervalSeconds
  );
  const intervalHasError = !isPreservingLegacyInterval && !intervalValidation.valid;
  const accountMode = Form.useWatch("account_mode", form);
  const captureReply = Form.useWatch("capture_reply", form);
  const managedIdSet = new Set(
    (data?.items ?? []).filter((item) => item.is_managed).map((item) => item.id)
  );
  const selectedIds = selectedRowKeys
    .map((key) => Number(key))
    .filter((id) => !managedIdSet.has(id));

  return (
    <div>
      <PageHeader
        title="任务管理"
        subtitle="按固定间隔或每天定时自动给群组发消息，支持多账号错峰、每日活跃时段与防重复排队。"
      />
      <Space
        style={{ marginBottom: 16, width: "100%", justifyContent: "space-between" }}
        wrap
      >
        <Space wrap>
          <Button type="primary" icon={<PlusOutlined />} onClick={openCreateModal}>
            创建任务
          </Button>
          <Popconfirm
            title={`确认删除选中的 ${selectedIds.length} 个普通任务？`}
            description="将同时移除定时调度并取消这些任务尚未执行的排队记录"
            disabled={selectedIds.length === 0}
            onConfirm={() => batchDeleteMut.mutate(selectedIds)}
          >
            <Button
              danger
              icon={<DeleteOutlined />}
              disabled={selectedIds.length === 0}
              loading={batchDeleteMut.isPending}
            >
              批量删除{selectedIds.length > 0 ? ` (${selectedIds.length})` : ""}
            </Button>
          </Popconfirm>
          <Radio.Group
            value={source}
            optionType="button"
            buttonStyle="solid"
            onChange={(e) => {
              setSource(e.target.value);
              setPage(1);
              setSelectedRowKeys([]);
            }}
            options={[
              {
                label: `普通任务 (${statsData?.manual_total ?? "-"})`,
                value: "manual",
              },
              {
                label: `集合受管 (${statsData?.managed_total ?? "-"})`,
                value: "task_set",
              },
              {
                label: `全部 (${statsData?.total ?? "-"})`,
                value: "all",
              },
            ]}
          />
        </Space>
        <Button onClick={() => navigate("/task-sets")}>前往任务集合</Button>
      </Space>
      <Table
        rowKey="id"
        rowSelection={{
          selectedRowKeys,
          onChange: (keys) => setSelectedRowKeys(keys),
          getCheckboxProps: (record: Task) => ({
            disabled: Boolean(record.is_managed),
          }),
        }}
        columns={columns}
        dataSource={data?.items ?? []}
        loading={isLoading}
        pagination={{
          current: page,
          pageSize,
          total: data?.total ?? 0,
          showSizeChanger: true,
          pageSizeOptions: ["10", "20", "50", "100"],
          showTotal: (total) => `共 ${total} 条`,
          onChange: (nextPage, nextPageSize) => {
            setPage(nextPage);
            setPageSize(nextPageSize);
            setSelectedRowKeys([]);
          },
        }}
        scroll={{ x: 1680 }}
      />

      <Modal
        title={editRecord ? "编辑任务" : "创建任务"}
        open={open}
        onCancel={() => {
          setOpen(false);
          setEditRecord(null);
          setLegacyIntervalSnapshot(null);
        }}
        width={900}
        footer={[
          <Button
            key="cancel"
            onClick={() => {
              setOpen(false);
              setEditRecord(null);
              setLegacyIntervalSnapshot(null);
            }}
          >
            取消
          </Button>,
          <Button key="test" onClick={() => void handleTestSend()} loading={testSendMut.isPending}>
            测试发送整组消息
          </Button>,
          <Button
            key="submit"
            type="primary"
            onClick={() => form.submit()}
            loading={createMut.isPending || updateMut.isPending}
          >
            保存任务
          </Button>,
        ]}
      >
        <Form form={form} layout="vertical" onFinish={onFinish}>
          <Form.Item name="selector_only_active" valuePropName="checked" hidden>
            <Switch />
          </Form.Item>
          <Space style={{ width: "100%" }} size="middle" align="start">
            <Form.Item
              name="name"
              label="任务名称"
              rules={[{ required: true, message: "请输入任务名称" }]}
              style={{ flex: 2 }}
            >
              <Input />
            </Form.Item>
            <Form.Item
              name="code"
              label="任务代码（可选，用于 JSON 导入幂等更新）"
              style={{ flex: 1 }}
            >
              <Input placeholder="如 daily_cultivation" />
            </Form.Item>
          </Space>

          <Form.Item name="account_mode" label="账号选择模式">
            <Radio.Group>
              <Radio.Button value="single">单账号（兼容旧模式）</Radio.Button>
              <Radio.Button value="by_tags">按标签池动态筛选</Radio.Button>
              <Radio.Button value="explicit">指定多个账号</Radio.Button>
            </Radio.Group>
          </Form.Item>

          {accountMode === "single" && (
            <Form.Item
              name="account_id"
              label="发送账号"
              rules={[{ required: true, message: "请选择发送账号" }]}
            >
              <Select
                placeholder="选择已登录账号"
                options={activeAccounts.map((account: Account) => ({
                  label: `${account.name || `账号 ${account.id}`}${
                    account.phone ? ` (${account.phone})` : ""
                  }`,
                  value: account.id,
                }))}
              />
            </Form.Item>
          )}

          {accountMode === "explicit" && (
            <Card size="small" style={{ marginBottom: 16 }} title="指定多账号配置">
              <Form.Item
                name="selector_account_ids"
                label="选择多个发送账号（按选择顺序执行）"
                rules={[{ required: true, message: "请至少选择一个账号" }]}
              >
                <Select
                  mode="multiple"
                  placeholder="选择一个或多个账号"
                  options={allAccounts.map((account: Account) => ({
                    label: `${account.name || `账号 ${account.id}`}${
                      account.is_active ? "" : "（已停用）"
                    }`,
                    value: account.id,
                  }))}
                />
              </Form.Item>
              <Space size="middle" wrap>
                <Form.Item name="selector_only_idle" label="仅选未锁定空闲账号" valuePropName="checked">
                  <Switch />
                </Form.Item>
                <Form.Item name="selector_limit" label="最多选几个账号（留空不限）">
                  <InputNumber min={1} max={200} />
                </Form.Item>
                <Form.Item name="selector_selection_order" label="排序（留空保持显式顺序）">
                  <Select
                    allowClear
                    style={{ width: 160 }}
                    placeholder="保持显式顺序"
                    options={[
                      { label: "ID 升序", value: "id_asc" },
                      { label: "ID 降序", value: "id_desc" },
                      { label: "随机", value: "random" },
                    ]}
                  />
                </Form.Item>
              </Space>
            </Card>
          )}

          {accountMode === "by_tags" && (
            <Card size="small" style={{ marginBottom: 16 }} title="标签池筛选条件">
              <Space style={{ width: "100%" }} size="middle" align="start">
                <Form.Item name="selector_required_tags" label="必须包含标签" style={{ flex: 1 }}>
                  <Select mode="tags" options={allTagOptions} placeholder="如 挂机号" />
                </Form.Item>
                <Form.Item name="selector_exclude_tags" label="排除标签" style={{ flex: 1 }}>
                  <Select mode="tags" options={allTagOptions} placeholder="如 休眠" />
                </Form.Item>
              </Space>
              <Space size="large" wrap>
                <Form.Item name="selector_only_idle" label="仅选未锁定空闲账号" valuePropName="checked">
                  <Switch />
                </Form.Item>
                <Form.Item name="selector_limit" label="最多选几个账号（留空不限）">
                  <InputNumber min={1} max={200} />
                </Form.Item>
                <Form.Item name="selector_selection_order" label="排序（可选）">
                  <Select
                    allowClear
                    style={{ width: 150 }}
                    placeholder="默认 ID 升序"
                    options={[
                      { label: "ID 升序", value: "id_asc" },
                      { label: "ID 降序", value: "id_desc" },
                      { label: "随机", value: "random" },
                    ]}
                  />
                </Form.Item>
              </Space>
            </Card>
          )}

          <Space style={{ width: "100%" }} size="middle" align="start">
            <Form.Item
              name="group_id"
              label="目标群组"
              rules={[{ required: true, message: "请选择目标群组" }]}
              style={{ flex: 2 }}
            >
              <GroupSelect
                fallbackGroupName={
                  editRecord?.group_id ? groupNameMap.get(editRecord.group_id) : undefined
                }
              />
            </Form.Item>
            <Form.Item name="send_strategy" label="多条消息发送方式" style={{ flex: 1 }}>
              <Select
                options={[
                  { label: "固定发送首条", value: "fixed" },
                  { label: "按顺序全部发送", value: "all" },
                  { label: "随机选 1 条发送", value: "random" },
                  { label: "按账号轮流发 1 条", value: "round_robin" },
                ]}
              />
            </Form.Item>
          </Space>

          <Form.Item
            name="trigger_type"
            label="执行周期"
            rules={[{ required: true, message: "请选择执行周期" }]}
          >
            <Select
              options={[
                { label: "固定间隔循环", value: "interval" },
                { label: "每天定时（Cron）", value: "cron" },
                { label: "指定时间单次执行", value: "date" },
              ]}
            />
          </Form.Item>

          {triggerType === "interval" && (
            <Form.Item
              label="固定间隔周期"
              required
              validateStatus={intervalHasError ? "error" : undefined}
              help={intervalHasError ? intervalValidation.error : undefined}
              style={{ marginBottom: 16 }}
            >
              <Space style={{ width: "100%" }} size="middle" align="start" wrap>
                <Form.Item name="interval_hours" noStyle>
                  <Input
                    inputMode="numeric"
                    addonAfter="时"
                    placeholder="0"
                    style={{ width: 150 }}
                  />
                </Form.Item>
                <Form.Item name="interval_minutes" noStyle>
                  <Input
                    inputMode="numeric"
                    addonAfter="分"
                    placeholder="0"
                    style={{ width: 140 }}
                  />
                </Form.Item>
                <Form.Item name="interval_seconds" noStyle>
                  <Input
                    inputMode="numeric"
                    addonAfter="秒"
                    placeholder="0"
                    style={{ width: 140 }}
                  />
                </Form.Item>
              </Space>

              <div style={{ marginTop: 8 }}>
                <Space size={6} wrap>
                  <span style={{ fontSize: 12, color: "#666" }}>快捷预设：</span>
                  {INTERVAL_PRESETS.map((preset) => {
                    const matched =
                      !isPreservingLegacyInterval &&
                      intervalValidation.valid &&
                      intervalValidation.totalSeconds === preset.seconds;
                    return (
                      <Button
                        key={preset.seconds}
                        size="small"
                        type={matched ? "primary" : "default"}
                        ghost={matched}
                        onClick={() => {
                          const parts = splitIntervalSeconds(preset.seconds);
                          form.setFieldsValue({
                            interval_hours: parts.hours,
                            interval_minutes: parts.minutes,
                            interval_seconds: parts.seconds,
                          });
                          void form.validateFields(["_interval_guard"]).catch(() => {});
                        }}
                      >
                        {preset.label}
                      </Button>
                    );
                  })}
                </Space>
              </div>

              {isPreservingLegacyInterval && legacyIntervalSnapshot && (
                <div style={{ marginTop: 6, fontSize: 12, color: "#d48806" }}>
                  保留存量周期：{formatIntervalSummary(legacyIntervalSnapshot.totalSeconds)}（共{" "}
                  {legacyIntervalSnapshot.totalSeconds} 秒；未修改周期将原样保留，如需调整请改为正整数）
                </div>
              )}

              {!isPreservingLegacyInterval &&
                intervalValidation.valid &&
                intervalValidation.totalSeconds !== undefined && (
                  <div style={{ marginTop: 6, fontSize: 12, color: "#1677ff" }}>
                    执行频率：{formatIntervalSummary(intervalValidation.totalSeconds)}（共{" "}
                    {intervalValidation.totalSeconds} 秒）
                  </div>
                )}

              <Form.Item
                name="_interval_guard"
                dependencies={["interval_hours", "interval_minutes", "interval_seconds"]}
                noStyle
                rules={[
                  {
                    validator: async () => {
                      const h = form.getFieldValue("interval_hours");
                      const m = form.getFieldValue("interval_minutes");
                      const s = form.getFieldValue("interval_seconds");
                      if (
                        editRecord &&
                        legacyIntervalSnapshot &&
                        form.getFieldValue("trigger_type") === "interval" &&
                        isSameIntervalInput(h, legacyIntervalSnapshot.parts.hours) &&
                        isSameIntervalInput(m, legacyIntervalSnapshot.parts.minutes) &&
                        isSameIntervalInput(s, legacyIntervalSnapshot.parts.seconds)
                      ) {
                        return;
                      }
                      const check = validateIntervalParts(h, m, s);
                      if (!check.valid) {
                        throw new Error(check.error || "固定间隔配置无效");
                      }
                    },
                  },
                ]}
              >
                <HiddenValidatorSlot />
              </Form.Item>
            </Form.Item>
          )}
          {triggerType === "cron" && (
            <Space style={{ width: "100%" }} size="middle" align="start">
              <Form.Item
                name="cron_hour"
                label="小时"
                rules={[{ required: true, message: "请输入小时" }]}
                style={{ flex: 1 }}
              >
                <InputNumber min={0} max={23} style={{ width: "100%" }} />
              </Form.Item>
              <Form.Item
                name="cron_minute"
                label="分钟"
                rules={[{ required: true, message: "请输入分钟" }]}
                style={{ flex: 1 }}
              >
                <InputNumber min={0} max={59} style={{ width: "100%" }} />
              </Form.Item>
            </Space>
          )}
          {triggerType === "date" && (
            <Form.Item
              name="run_date"
              label="执行时间"
              rules={[{ required: true, message: "请选择执行时间" }]}
            >
              <DatePicker showTime style={{ width: "100%" }} />
            </Form.Item>
          )}

          <Form.List name="messages">
            {(fields, { add, remove }) => (
              <>
                <div style={{ display: "flex", justifyContent: "space-between", marginBottom: 8 }}>
                  <span style={{ fontWeight: 600 }}>消息列表（支持 {"{{account.*}}"} 变量）</span>
                  <Button
                    type="dashed"
                    icon={<PlusOutlined />}
                    onClick={() =>
                      add({
                        content: "",
                        delay_after_min: 0,
                        delay_after_max: 0,
                      })
                    }
                  >
                    添加一条消息
                  </Button>
                </div>
                {fields.map((field, index) => (
                  <Card
                    key={field.key}
                    size="small"
                    style={{ marginBottom: 12 }}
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
                      <Input.TextArea rows={3} placeholder="如 .闭关修炼 或带 {{account.custom_var}}" />
                    </Form.Item>
                    <Space style={{ width: "100%" }} size="middle" align="start">
                      <Form.Item
                        name={[field.name, "delay_after_min"]}
                        label="发送后最小间隔(秒)"
                        style={{ flex: 1 }}
                      >
                        <InputNumber min={0} max={86400} style={{ width: "100%" }} />
                      </Form.Item>
                      <Form.Item
                        name={[field.name, "delay_after_max"]}
                        label="发送后最大间隔(秒)"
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
            defaultActiveKey={["multi"]}
            items={[
              {
                key: "multi",
                label: "多账号错峰、互斥、作息窗口与回复捕获",
                children: (
                  <>
                    <Space style={{ width: "100%" }} size="middle" align="start">
                      <Form.Item name="stagger_min_seconds" label="账号间最小错峰(秒)" style={{ flex: 1 }}>
                        <InputNumber min={0} max={3600} style={{ width: "100%" }} />
                      </Form.Item>
                      <Form.Item name="stagger_max_seconds" label="账号间最大错峰(秒)" style={{ flex: 1 }}>
                        <InputNumber min={0} max={3600} style={{ width: "100%" }} />
                      </Form.Item>
                      <Form.Item name="conflict_policy" label="账号忙碌处理方式" style={{ flex: 1 }}>
                        <Select
                          options={[
                            { label: "账号忙碌时排队等待协同剧本（推荐）", value: "block_when_busy" },
                            { label: "忽略占用直接发送", value: "ignore_busy" },
                          ]}
                        />
                      </Form.Item>
                    </Space>

                    <Space style={{ width: "100%" }} size="middle" align="start">
                      <Form.Item
                        name="daily_window_start"
                        label="每日活跃窗口开始 (HH:MM)"
                        style={{ flex: 1 }}
                      >
                        <Input placeholder="如 07:30（留空全天）" />
                      </Form.Item>
                      <Form.Item
                        name="daily_window_end"
                        label="每日活跃窗口结束 (HH:MM)"
                        style={{ flex: 1 }}
                      >
                        <Input placeholder="如 23:45（支持 22:00~02:00 跨午夜）" />
                      </Form.Item>
                    </Space>

                    <Space size="large" wrap>
                      <Form.Item
                        name="skip_duplicate_enqueue"
                        label="防重复入队"
                        valuePropName="checked"
                      >
                        <Switch />
                      </Form.Item>
                      <Form.Item
                        name="normalize_dot_prefix"
                        label="规范化中文句号前缀（。→.）"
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
                    </Space>

                    {captureReply && (
                      <Space style={{ width: "100%" }} size="middle" align="start">
                        <Form.Item name="bot_identifier" label="目标 Bot (@username 或 ID)" style={{ flex: 1 }}>
                          <Input placeholder="@your_bot" />
                        </Form.Item>
                        <Form.Item
                          name="pause_keywords"
                          label="额外暂停告警关键词（逗号分隔）"
                          style={{ flex: 2 }}
                        >
                          <Input placeholder="默认已内置 自证,验证码,举报机器人" />
                        </Form.Item>
                      </Space>
                    )}
                  </>
                ),
              },
              {
                key: "advanced",
                label: "基础高级设置",
                children: (
                  <>
                    <Space style={{ width: "100%" }} size="middle" align="start">
                      <Form.Item
                        name="random_delay_min"
                        label="任务开始前最小随机延迟(秒)"
                        style={{ flex: 1 }}
                      >
                        <InputNumber min={0} max={86400} style={{ width: "100%" }} />
                      </Form.Item>
                      <Form.Item
                        name="random_delay_max"
                        label="任务开始前最大随机延迟(秒)"
                        style={{ flex: 1 }}
                      >
                        <InputNumber min={0} max={86400} style={{ width: "100%" }} />
                      </Form.Item>
                    </Space>
                    <Space style={{ width: "100%" }} size="middle" align="start">
                      <Form.Item name="start_time" label="开始时间" style={{ flex: 1 }}>
                        <DatePicker showTime style={{ width: "100%" }} />
                      </Form.Item>
                      <Form.Item name="end_time" label="结束时间" style={{ flex: 1 }}>
                        <DatePicker showTime style={{ width: "100%" }} />
                      </Form.Item>
                    </Space>
                    <Form.Item name="max_retries" label="最大重试次数">
                      <InputNumber min={0} max={10} style={{ width: "100%" }} />
                    </Form.Item>
                    <Form.Item name="is_active" label="启用任务" valuePropName="checked">
                      <Switch />
                    </Form.Item>
                  </>
                ),
              },
            ]}
          />
        </Form>
      </Modal>
    </div>
  );
}
