import { useState } from "react";
import {
  Alert,
  Button,
  Card,
  Descriptions,
  Drawer,
  Form,
  Input,
  InputNumber,
  Modal,
  Popconfirm,
  Select,
  Space,
  Switch,
  Table,
  Tabs,
  Tag,
  Timeline,
  Typography,
  message,
} from "antd";
import {
  ArrowDownOutlined,
  ArrowUpOutlined,
  CodeOutlined,
  DownloadOutlined,
  HistoryOutlined,
  PlayCircleOutlined,
  PlusOutlined,
  StopOutlined,
  UploadOutlined,
} from "@ant-design/icons";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import dayjs from "dayjs";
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

type RoleRowForm = {
  role_name: string;
  mode: "by_tags" | "explicit";
  account_ids?: number[];
  required_tags?: string[];
  exclude_tags?: string[];
  only_active?: boolean;
  only_idle?: boolean;
  limit?: number;
  selection_order?: "id_asc" | "id_desc" | "random";
  min_count: number;
};

type StepRowForm = {
  id: string;
  type: "send_command" | "wait";
  target_role?: string;
  execution_mode?: "single" | "sequential";
  command?: string;
  delay_min?: number;
  delay_max?: number;
  min_success?: number;
  on_error?: "abort" | "continue";
  enable_wait_reply?: boolean;
  timeout_seconds?: number;
  wait_reply_poll_interval_seconds?: number;
  extract_vars_json?: string;
  required_vars?: string[];
  success_keywords?: string[];
  failure_keywords?: string[];
  wait_reply_human_verify_keywords?: string[];
  match_contains?: string;
  mode?: "fixed" | "bot_keyword_or_timeout";
  duration_seconds?: number;
  observer_role?: string;
  poll_interval_seconds?: number;
  keywords?: string[];
};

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

function stepToFormRow(step: PlaybookStep): StepRowForm {
  return {
    id: step.id,
    type: step.type,
    target_role: step.target_role,
    execution_mode: step.execution_mode ?? "single",
    command: step.command,
    delay_min: step.delay_between_members?.[0] ?? 0,
    delay_max: step.delay_between_members?.[1] ?? 0,
    min_success: step.min_success ?? undefined,
    on_error: step.on_error ?? "abort",
    enable_wait_reply: Boolean(step.wait_reply),
    timeout_seconds: step.wait_reply?.timeout_seconds ?? 15,
    wait_reply_poll_interval_seconds: step.wait_reply?.poll_interval_seconds ?? 1,
    extract_vars_json: step.wait_reply?.extract_vars
      ? JSON.stringify(step.wait_reply.extract_vars, null, 2)
      : "{}",
    required_vars: step.wait_reply?.required_vars ?? [],
    success_keywords: step.wait_reply?.success_keywords ?? [],
    failure_keywords: step.wait_reply?.failure_keywords ?? [],
    wait_reply_human_verify_keywords: step.wait_reply?.human_verify_keywords ?? undefined,
    match_contains: step.wait_reply?.match_contains ?? "",
    mode: step.mode ?? "fixed",
    duration_seconds: step.duration_seconds ?? 30,
    observer_role: step.observer_role ?? undefined,
    poll_interval_seconds: step.poll_interval_seconds ?? 15,
    keywords: step.keywords ?? [],
  };
}

function formRowToStep(row: StepRowForm): PlaybookStep {
  if (row.type === "wait") {
    return {
      id: row.id.trim(),
      type: "wait",
      mode: row.mode ?? "fixed",
      duration_seconds: Number(row.duration_seconds ?? 30),
      observer_role: row.mode === "bot_keyword_or_timeout" ? row.observer_role : null,
      poll_interval_seconds: Number(row.poll_interval_seconds ?? 15),
      keywords: row.keywords ?? [],
      on_error: row.on_error ?? "abort",
    };
  }

  let wait_reply = null;
  if (row.enable_wait_reply) {
    let extractVars: Record<string, string> = {};
    if (row.extract_vars_json?.trim()) {
      extractVars = JSON.parse(row.extract_vars_json);
    }
    wait_reply = {
      timeout_seconds: Number(row.timeout_seconds ?? 15),
      poll_interval_seconds: Number(row.wait_reply_poll_interval_seconds ?? 1),
      extract_vars: extractVars,
      required_vars: row.required_vars ?? [],
      success_keywords: row.success_keywords ?? [],
      failure_keywords: row.failure_keywords ?? [],
      human_verify_keywords:
        row.wait_reply_human_verify_keywords && row.wait_reply_human_verify_keywords.length > 0
          ? row.wait_reply_human_verify_keywords
          : undefined,
      match_contains: row.match_contains?.trim() || undefined,
    };
  }

  const dMin = Number(row.delay_min ?? 0);
  const dMax = Math.max(Number(row.delay_max ?? 0), dMin);

  return {
    id: row.id.trim(),
    type: "send_command",
    target_role: row.target_role?.trim(),
    execution_mode: row.execution_mode ?? "single",
    command: row.command ?? "",
    delay_between_members: dMax > 0 ? [dMin, dMax] : null,
    wait_reply,
    min_success: row.min_success ? Number(row.min_success) : null,
    on_error: row.on_error ?? "abort",
  };
}

export function Playbooks() {
  const qc = useQueryClient();
  const [editOpen, setEditOpen] = useState(false);
  const [editRecord, setEditRecord] = useState<Playbook | null>(null);
  const [form] = Form.useForm();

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
    mutationFn: (id: number) => runPlaybookNow(id),
    onSuccess: (res, playbookId) => {
      message.success(`剧本已启动（Run #${res.run_id}）`);
      setFilterPlaybookId(playbookId);
      setSelectedRunId(res.run_id);
      setRunsDrawerOpen(true);
      qc.invalidateQueries({ queryKey: ["playbook-runs"] });
    },
    onError: (err: Error) => message.error(err.message || "启动剧本失败"),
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
      vars_json: "{}",
      roles_list: [
        {
          role_name: "leader",
          mode: "by_tags",
          required_tags: ["大号"],
          exclude_tags: [],
          only_idle: true,
          limit: 1,
          min_count: 1,
        },
      ],
      steps_list: [
        {
          id: "step_1",
          type: "send_command",
          target_role: "leader",
          execution_mode: "single",
          command: "",
          on_error: "abort",
          enable_wait_reply: true,
          timeout_seconds: 15,
          extract_vars_json: "{}",
          required_vars: [],
          success_keywords: [],
          failure_keywords: [],
        },
      ],
      cleanup_steps_list: [],
    });
    setEditOpen(true);
  };

  const openEditModal = (record: Playbook) => {
    setEditRecord(record);
    const rolesList: RoleRowForm[] = Object.entries(record.roles ?? {}).map(
      ([role_name, cfg]) => ({
        role_name,
        mode: cfg.selector?.mode ?? "by_tags",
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
      vars_json: JSON.stringify(record.vars ?? {}, null, 2),
      roles_list: rolesList,
      steps_list: (record.steps ?? []).map(stepToFormRow),
      cleanup_steps_list: (record.on_failure_steps ?? []).map(stepToFormRow),
    });
    setEditOpen(true);
  };

  const handleSavePlaybook = (submittedVals: Record<string, unknown>) => {
    try {
      // CR-C07：合并全表单 store（含未切换 Tab 字段），杜绝直接保存基础信息时清空角色/步骤/清理
      const vals: Record<string, unknown> = {
        ...form.getFieldsValue(true),
        ...submittedVals,
      };
      const roles: Record<string, PlaybookRoleConfig> = {};
      for (const r of (vals.roles_list as RoleRowForm[]) ?? []) {
        const name = (r.role_name || "").trim();
        if (!name) continue;
        const mode = r.mode ?? "by_tags";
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

      const vars = vals.vars_json ? JSON.parse(String(vals.vars_json)) : {};
      const steps = ((vals.steps_list as StepRowForm[]) ?? []).map(formRowToStep);
      const on_failure_steps = ((vals.cleanup_steps_list as StepRowForm[]) ?? []).map(
        formRowToStep
      );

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

  const renderStepEditor = (listName: string, titlePrefix: string) => (
    <Form.List name={listName}>
      {(fields, { add, remove, move }) => (
        <div>
          <Space style={{ marginBottom: 12 }}>
            <Button
              type="dashed"
              icon={<PlusOutlined />}
              onClick={() =>
                add({
                  id: `${titlePrefix}_${fields.length + 1}`,
                  type: "send_command",
                  execution_mode: "single",
                  on_error: "abort",
                  enable_wait_reply: true,
                  timeout_seconds: 15,
                  extract_vars_json: "{}",
                })
              }
            >
              添加命令步骤 (send_command)
            </Button>
            <Button
              type="dashed"
              icon={<PlusOutlined />}
              onClick={() =>
                add({
                  id: `wait_${fields.length + 1}`,
                  type: "wait",
                  mode: "bot_keyword_or_timeout",
                  duration_seconds: 120,
                  poll_interval_seconds: 15,
                  keywords: [],
                  on_error: "abort",
                })
              }
            >
              添加等待步骤 (wait)
            </Button>
          </Space>

          {fields.map((field, idx) => (
            <Card
              key={field.key}
              size="small"
              style={{ marginBottom: 12 }}
              title={`#${idx + 1} 步骤`}
              extra={
                <Space>
                  {idx > 0 && (
                    <Button
                      size="small"
                      icon={<ArrowUpOutlined />}
                      onClick={() => move(idx, idx - 1)}
                    />
                  )}
                  {idx < fields.length - 1 && (
                    <Button
                      size="small"
                      icon={<ArrowDownOutlined />}
                      onClick={() => move(idx, idx + 1)}
                    />
                  )}
                  <Button size="small" danger type="text" onClick={() => remove(field.name)}>
                    删除
                  </Button>
                </Space>
              }
            >
              <Space style={{ width: "100%" }} size="middle" align="start">
                <Form.Item
                  name={[field.name, "id"]}
                  label="步骤 ID"
                  rules={[{ required: true, message: "必填" }]}
                  style={{ flex: 1 }}
                >
                  <Input placeholder="如 create_room" />
                </Form.Item>
                <Form.Item name={[field.name, "type"]} label="类型" style={{ width: 160 }}>
                  <Select
                    options={[
                      { label: "send_command", value: "send_command" },
                      { label: "wait", value: "wait" },
                    ]}
                  />
                </Form.Item>
                <Form.Item name={[field.name, "on_error"]} label="失败策略" style={{ width: 130 }}>
                  <Select
                    options={[
                      { label: "abort 中止", value: "abort" },
                      { label: "continue 继续", value: "continue" },
                    ]}
                  />
                </Form.Item>
              </Space>

              <Form.Item noStyle shouldUpdate>
                {() => {
                  const stepType = form.getFieldValue([listName, field.name, "type"]);
                  const enableWait = form.getFieldValue([
                    listName,
                    field.name,
                    "enable_wait_reply",
                  ]);
                  const waitMode = form.getFieldValue([listName, field.name, "mode"]);

                  if (stepType === "wait") {
                    return (
                      <>
                        <Space style={{ width: "100%" }} size="middle" align="start">
                          <Form.Item name={[field.name, "mode"]} label="等待模式" style={{ flex: 1 }}>
                            <Select
                              options={[
                                { label: "fixed（固定时长）", value: "fixed" },
                                {
                                  label: "bot_keyword_or_timeout（监听关键词/超时）",
                                  value: "bot_keyword_or_timeout",
                                },
                              ]}
                            />
                          </Form.Item>
                          <Form.Item
                            name={[field.name, "duration_seconds"]}
                            label="最大时长(秒)"
                            style={{ width: 140 }}
                          >
                            <InputNumber min={1} max={86400} style={{ width: "100%" }} />
                          </Form.Item>
                        </Space>
                        {waitMode === "bot_keyword_or_timeout" && (
                          <Space style={{ width: "100%" }} size="middle" align="start">
                            <Form.Item
                              name={[field.name, "observer_role"]}
                              label="观察角色"
                              style={{ width: 160 }}
                            >
                              <Input placeholder="leader" />
                            </Form.Item>
                            <Form.Item
                              name={[field.name, "poll_interval_seconds"]}
                              label="轮询间隔(秒)"
                              style={{ width: 130 }}
                            >
                              <InputNumber min={1} max={300} style={{ width: "100%" }} />
                            </Form.Item>
                            <Form.Item
                              name={[field.name, "keywords"]}
                              label="提前结束关键词"
                              style={{ flex: 1 }}
                            >
                              <Select mode="tags" placeholder="如 副本通关、副本结算" />
                            </Form.Item>
                          </Space>
                        )}
                      </>
                    );
                  }

                  return (
                    <>
                      <Space style={{ width: "100%" }} size="middle" align="start">
                        <Form.Item
                          name={[field.name, "target_role"]}
                          label="执行角色"
                          rules={[{ required: true, message: "必填" }]}
                          style={{ width: 150 }}
                        >
                          <Input placeholder="leader / members" />
                        </Form.Item>
                        <Form.Item
                          name={[field.name, "execution_mode"]}
                          label="执行方式"
                          style={{ width: 150 }}
                        >
                          <Select
                            options={[
                              { label: "single（单号）", value: "single" },
                              { label: "sequential（依次）", value: "sequential" },
                            ]}
                          />
                        </Form.Item>
                        <Form.Item
                          name={[field.name, "command"]}
                          label="发送命令（支持 {{ctx.*}} / {{account.*}}）"
                          rules={[{ required: true, message: "必填" }]}
                          style={{ flex: 1 }}
                        >
                          <Input placeholder="如 .加入副本 {{ctx.room_id}}" />
                        </Form.Item>
                      </Space>
                      <Space style={{ width: "100%" }} size="middle" align="start">
                        <Form.Item name={[field.name, "delay_min"]} label="成员最小间隔(秒)">
                          <InputNumber min={0} step={0.5} />
                        </Form.Item>
                        <Form.Item name={[field.name, "delay_max"]} label="成员最大间隔(秒)">
                          <InputNumber min={0} step={0.5} />
                        </Form.Item>
                        <Form.Item name={[field.name, "min_success"]} label="最少成功数">
                          <InputNumber min={1} />
                        </Form.Item>
                        <Form.Item
                          name={[field.name, "enable_wait_reply"]}
                          label="等待 Bot 回复"
                          valuePropName="checked"
                        >
                          <Switch />
                        </Form.Item>
                      </Space>
                      {enableWait && (
                        <Card size="small" type="inner" title="回复捕获与变量提取配置">
                          <Space style={{ width: "100%" }} size="middle" align="start">
                            <Form.Item
                              name={[field.name, "timeout_seconds"]}
                              label="超时(秒)"
                              style={{ width: 100 }}
                            >
                              <InputNumber min={1} max={300} style={{ width: "100%" }} />
                            </Form.Item>
                            <Form.Item
                              name={[field.name, "wait_reply_poll_interval_seconds"]}
                              label="轮询(秒)"
                              style={{ width: 100 }}
                            >
                              <InputNumber min={0.1} max={30} step={0.5} style={{ width: "100%" }} />
                            </Form.Item>
                            <Form.Item
                              name={[field.name, "required_vars"]}
                              label="必填提取变量"
                              style={{ flex: 1 }}
                            >
                              <Select mode="tags" placeholder="如 room_id" />
                            </Form.Item>
                            <Form.Item
                              name={[field.name, "match_contains"]}
                              label="防串房特征词（可选）"
                              style={{ flex: 1 }}
                            >
                              <Input placeholder="非直接回复时必须包含的文本" />
                            </Form.Item>
                          </Space>
                          <Form.Item
                            name={[field.name, "extract_vars_json"]}
                            label="变量正则提取映射 (JSON)"
                          >
                            <Input.TextArea
                              rows={2}
                              placeholder='{"room_id": "(?:房间号|编号)[：:\\s#]*([A-Za-z0-9_-]+)"}'
                            />
                          </Form.Item>
                          <Space style={{ width: "100%" }} size="middle" align="start">
                            <Form.Item
                              name={[field.name, "success_keywords"]}
                              label="成功关键词"
                              style={{ flex: 1 }}
                            >
                              <Select mode="tags" placeholder="如 加入成功、已加入" />
                            </Form.Item>
                            <Form.Item
                              name={[field.name, "failure_keywords"]}
                              label="失败关键词"
                              style={{ flex: 1 }}
                            >
                              <Select mode="tags" placeholder="如 冷却、已满、不足" />
                            </Form.Item>
                            <Form.Item
                              name={[field.name, "wait_reply_human_verify_keywords"]}
                              label="步骤额外验证词"
                              style={{ flex: 1 }}
                            >
                              <Select mode="tags" placeholder="可选，叠加剧本默认词" />
                            </Form.Item>
                          </Space>
                        </Card>
                      )}
                    </>
                  );
                }}
              </Form.Item>
            </Card>
          ))}
        </div>
      )}
    </Form.List>
  );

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
      width: 180,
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
      width: 170,
      render: (_: unknown, record: Playbook) => (
        <Space size={4} wrap>
          <Tag>{record.trigger_type}</Tag>
          {record.exclusive_lock && <Tag color="purple">独占锁 {record.max_lock_ttl_seconds}s</Tag>}
          {record.normalize_dot_prefix && <Tag color="gold">。→.</Tag>}
        </Space>
      ),
    },
    {
      title: "角色 / 步骤",
      width: 140,
      render: (_: unknown, record: Playbook) => (
        <span>
          {Object.keys(record.roles ?? {}).length} 角色 / {record.steps?.length ?? 0} 步
        </span>
      ),
    },
    {
      title: "状态",
      width: 85,
      render: (_: unknown, record: Playbook) => (
        <Tag color={record.is_active ? "green" : "orange"}>
          {record.is_active ? "启用" : "暂停"}
        </Tag>
      ),
    },
    {
      title: "上次运行",
      dataIndex: "last_run_at",
      width: 150,
      render: (v?: string | null) => (v ? dayjs(v).format("MM-DD HH:mm:ss") : "-"),
    },
    {
      title: "操作",
      key: "actions",
      width: 320,
      render: (_: unknown, record: Playbook) => (
        <Space wrap>
          <Button
            size="small"
            type="primary"
            icon={<PlayCircleOutlined />}
            loading={runNowMut.isPending}
            onClick={() => runNowMut.mutate(record.id)}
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

  return (
    <div>
      <h2>协同剧本与动态命令集</h2>
      <Alert
        type="info"
        showIcon
        style={{ marginBottom: 14 }}
        message="与具体玩法解耦的通用多账号协同引擎：支持开房确认提取动态变量（如 room_id）、队员依次错峰跟进、全员互斥锁屏蔽日常任务、反挂机验证自动停号与 JSON 一键导入导出。"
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
        scroll={{ x: 1320 }}
      />

      {/* 新建 / 编辑剧本弹窗 */}
      <Modal
        title={editRecord ? `编辑剧本：${editRecord.name}` : "新建协同剧本"}
        open={editOpen}
        width={960}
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
                label: "基础与风控配置",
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
                        <Input placeholder="如 dungeon_xiaojigong" />
                      </Form.Item>
                      <Form.Item
                        name="name"
                        label="剧本名称"
                        rules={[{ required: true, message: "必填" }]}
                        style={{ flex: 2 }}
                      >
                        <Input placeholder="如 5人组队副本" />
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
                    <Form.Item name="vars_json" label="剧本静态变量 (JSON，供 {{vars.*}} 引用)">
                      <Input.TextArea rows={2} />
                    </Form.Item>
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
                                style={{ width: 130 }}
                              >
                                <Select
                                  options={[
                                    { label: "按标签池", value: "by_tags" },
                                    { label: "指定账号", value: "explicit" },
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
                                  return (
                                    <>
                                      <Form.Item
                                        name={[field.name, "required_tags"]}
                                        label="必须标签"
                                        style={{ width: 200 }}
                                      >
                                        <Select mode="tags" placeholder="如 大号 / 元婴小号" />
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
                              <Form.Item
                                name={[field.name, "selection_order"]}
                                label="排序（可选）"
                                style={{ width: 130 }}
                              >
                                <Select
                                  allowClear
                                  placeholder="默认"
                                  options={[
                                    { label: "ID 升序", value: "id_asc" },
                                    { label: "ID 降序", value: "id_desc" },
                                    { label: "随机", value: "random" },
                                  ]}
                                />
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
                children: renderStepEditor("steps_list", "step"),
              },
              {
                key: "cleanup",
                label: "失败清理步骤",
                forceRender: true,
                children: renderStepEditor("cleanup_steps_list", "cleanup"),
              },
            ]}
          />
        </Form>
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
              items={runDetail.steps.map((s) => ({
                color: stepStatusColor[s.status] ?? "gray",
                children: (
                  <div>
                    <Space wrap>
                      <Tag color={s.phase === "cleanup" ? "orange" : "blue"}>{s.phase}</Tag>
                      <strong>{s.step_id}</strong>
                      <Tag>{s.step_type}</Tag>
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
                        发送命令：<code>{s.rendered_command}</code>
                      </div>
                    )}
                    {s.bot_reply_text && (
                      <div style={{ marginTop: 4, color: "#333", whiteSpace: "pre-wrap" }}>
                        Bot 回复：{s.bot_reply_text}
                      </div>
                    )}
                    {s.extracted_vars && Object.keys(s.extracted_vars).length > 0 && (
                      <div style={{ marginTop: 4 }}>
                        提取变量：<code>{JSON.stringify(s.extracted_vars)}</code>
                      </div>
                    )}
                    {s.error_message && (
                      <div style={{ marginTop: 4, color: "#cf1322" }}>错误：{s.error_message}</div>
                    )}
                  </div>
                ),
              }))}
            />
          </Card>
        )}
      </Drawer>
    </div>
  );
}
