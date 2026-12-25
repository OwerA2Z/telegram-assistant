import { useMemo, useRef, useState } from "react";
import {
  Alert,
  Button,
  Card,
  Checkbox,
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
  Tabs,
  Tag,
  Tooltip,
  Typography,
  message,
} from "antd";
import type { ColumnsType } from "antd/es/table";
import {
  DeleteOutlined,
  DownloadOutlined,
  EditOutlined,
  EyeOutlined,
  HistoryOutlined,
  PlayCircleOutlined,
  PlusOutlined,
  ReloadOutlined,
  RobotOutlined,
  SafetyCertificateOutlined,
} from "@ant-design/icons";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import type { Dayjs } from "dayjs";
import { fetchAccounts, type Account } from "../api/accounts";
import {
  backfillCaptureRule,
  clearCaptureMessages,
  createCaptureRule,
  deleteCaptureRule,
  exportCaptureMessages,
  fetchCaptureMessages,
  fetchCaptureRules,
  runCaptureRuleNow,
  updateCaptureRule,
  type TranscriptBackfillPayload,
  type TranscriptCaptureRule,
  type TranscriptCaptureRulePayload,
  type TranscriptMessage,
} from "../api/transcriptCaptures";
import { GroupSelect } from "../components/GroupSelect";
import { PageHeader } from "../components/PageHeader";
import { formatIsoInTimeZone } from "../utils/timezone";

const { RangePicker } = DatePicker;

const RULE_STATUS_META: Record<string, { label: string; color: string }> = {
  idle: { label: "待运行", color: "default" },
  ok: { label: "正常", color: "green" },
  anchored: { label: "已锚定", color: "blue" },
  flood_wait: { label: "限流冷却", color: "orange" },
  skipped_account: { label: "账号跳过", color: "gold" },
  skipped_group: { label: "群组跳过", color: "gold" },
  paused_deleted_ref: { label: "关联已删停用", color: "red" },
  error: { label: "异常", color: "red" },
};

const MATCH_REASON_META: Record<string, { label: string; color: string }> = {
  all: { label: "全量", color: "default" },
  keyword_hit: { label: "关键词命中", color: "blue" },
  context_before: { label: "上文", color: "cyan" },
  context_window: { label: "窗口内", color: "geekblue" },
  reply_chain: { label: "引用链", color: "purple" },
  reply_parent: { label: "引用上文", color: "magenta" },
};

export function TranscriptCaptures() {
  const qc = useQueryClient();
  const [activeTab, setActiveTab] = useState<string>("rules");

  // 规则弹窗状态与会话版本隔离，防在途回包覆盖新草稿
  const [ruleModalOpen, setRuleModalOpen] = useState(false);
  const [editingRule, setEditingRule] = useState<TranscriptCaptureRule | null>(null);
  const [ruleForm] = Form.useForm<TranscriptCaptureRulePayload>();
  const editorSessionRef = useRef(0);

  // 回溯弹窗状态
  const [backfillRule, setBackfillRule] = useState<TranscriptCaptureRule | null>(null);
  const [backfillForm] = Form.useForm<TranscriptBackfillPayload>();
  const backfillMode = Form.useWatch("mode", backfillForm) || "hours";

  // 单行操作加载状态
  const [runningRuleId, setRunningRuleId] = useState<number | null>(null);
  const [togglingRuleId, setTogglingRuleId] = useState<number | null>(null);

  // 实录筛选与分页状态
  const [filterRuleId, setFilterRuleId] = useState<number | undefined>(undefined);
  const [filterKeyword, setFilterKeyword] = useState<string>("");
  const [keywordDraft, setKeywordDraft] = useState<string>("");
  const [filterBotOnly, setFilterBotOnly] = useState<boolean>(false);
  const [filterOrder, setFilterOrder] = useState<"asc" | "desc">("desc");
  const [filterRange, setFilterRange] = useState<[Dayjs | null, Dayjs | null] | null>(
    null
  );
  const [msgPage, setMsgPage] = useState(1);
  const [msgPageSize, setMsgPageSize] = useState(50);
  const [anonymizePlayers, setAnonymizePlayers] = useState(false);
  const [exportingFormat, setExportingFormat] = useState<"markdown" | "json" | null>(
    null
  );

  // 弹窗打开期间暂停后台轮询，防止异步回包干扰编辑或回溯表单
  const isAnyModalOpen = ruleModalOpen || backfillRule !== null;

  const {
    data: rulesData,
    isLoading: rulesLoading,
    refetch: refetchRules,
  } = useQuery({
    queryKey: ["transcript-capture-rules"],
    queryFn: () => fetchCaptureRules(0, 200),
    refetchInterval: isAnyModalOpen ? false : 15000,
  });

  const { data: accountsData } = useQuery({
    queryKey: ["accounts", "capture-selector"],
    queryFn: () => fetchAccounts(0, 200),
    staleTime: 30_000,
  });

  const startIso = filterRange?.[0]?.toISOString();
  const endIso = filterRange?.[1]?.toISOString();

  const {
    data: messagesData,
    isLoading: messagesLoading,
    refetch: refetchMessages,
  } = useQuery({
    queryKey: [
      "transcript-capture-messages",
      filterRuleId,
      filterKeyword,
      filterBotOnly,
      filterOrder,
      startIso,
      endIso,
      msgPage,
      msgPageSize,
    ],
    queryFn: () =>
      fetchCaptureMessages({
        rule_id: filterRuleId,
        keyword: filterKeyword || undefined,
        bot_only: filterBotOnly ? true : undefined,
        start_time: startIso,
        end_time: endIso,
        order: filterOrder,
        skip: (msgPage - 1) * msgPageSize,
        limit: msgPageSize,
      }),
    enabled: activeTab === "messages",
    refetchInterval: activeTab === "messages" && !isAnyModalOpen ? 15000 : false,
  });

  const appTimezone =
    rulesData?.app_timezone || messagesData?.app_timezone || "Asia/Shanghai";
  const rulesList = rulesData?.items ?? [];
  const accountsList: Account[] = accountsData?.items ?? [];
  const messagesTabCount =
    messagesData !== undefined
      ? messagesData.total
      : rulesList.reduce((sum, r) => sum + (r.message_count || 0), 0);

  const accountOptions = useMemo(() => {
    return accountsList.map((acc) => {
      const flags: string[] = [];
      if (!acc.is_active) flags.push("已停用");
      if (acc.risk_paused) flags.push("风控暂停");
      if (acc.status !== "active") flags.push(acc.status);
      const suffix = flags.length > 0 ? `（${flags.join(" / ")}）` : "";
      return {
        value: acc.id,
        label: `${acc.name || acc.phone || `账号#${acc.id}`}${suffix}`,
      };
    });
  }, [accountsList]);

  const ruleFilterOptions = useMemo(
    () =>
      rulesList.map((r) => ({
        value: r.id,
        label: `${r.name}（${r.message_count} 条）`,
      })),
    [rulesList]
  );

  // -------------------- Mutations --------------------

  const saveRuleMut = useMutation({
    mutationFn: async (args: {
      sessionId: number;
      editingId: number | null;
      payload: TranscriptCaptureRulePayload;
    }) => {
      if (args.editingId !== null) {
        return updateCaptureRule(args.editingId, args.payload);
      }
      return createCaptureRule(args.payload);
    },
    onSuccess: (_data, vars) => {
      qc.invalidateQueries({ queryKey: ["transcript-capture-rules"] });
      if (vars.sessionId !== editorSessionRef.current) return;
      message.success(vars.editingId !== null ? "采集规则已更新" : "采集规则已创建");
      setRuleModalOpen(false);
      setEditingRule(null);
      ruleForm.resetFields();
    },
    onError: (err: Error, vars) => {
      if (vars.sessionId !== editorSessionRef.current) return;
      message.error(err.message || "保存采集规则失败");
    },
  });

  const deleteRuleMut = useMutation({
    mutationFn: (ruleId: number) => deleteCaptureRule(ruleId),
    onSuccess: (res, ruleId) => {
      message.success(res.message || "采集规则已删除");
      if (filterRuleId === ruleId) {
        setFilterRuleId(undefined);
      }
      qc.invalidateQueries({ queryKey: ["transcript-capture-rules"] });
      qc.invalidateQueries({ queryKey: ["transcript-capture-messages"] });
    },
    onError: (err: Error) => {
      message.error(err.message || "删除采集规则失败");
    },
  });

  const toggleRuleMut = useMutation({
    mutationFn: ({ ruleId, isActive }: { ruleId: number; isActive: boolean }) =>
      updateCaptureRule(ruleId, { is_active: isActive }),
    onMutate: ({ ruleId }) => setTogglingRuleId(ruleId),
    onSuccess: (_data, { isActive }) => {
      message.success(isActive ? "规则已启用，定时静默增量已开启" : "规则已停用");
      qc.invalidateQueries({ queryKey: ["transcript-capture-rules"] });
    },
    onError: (err: Error) => {
      message.error(err.message || "切换规则状态失败");
    },
    onSettled: () => setTogglingRuleId(null),
  });

  const runNowMut = useMutation({
    mutationFn: (ruleId: number) => runCaptureRuleNow(ruleId),
    onMutate: (ruleId) => setRunningRuleId(ruleId),
    onSuccess: (res) => {
      if (res.data?.partial) {
        message.warning(res.message || "触发限流，已保存部分实录");
      } else {
        message.success(res.message || "立即增量采集完成");
      }
      qc.invalidateQueries({ queryKey: ["transcript-capture-rules"] });
      qc.invalidateQueries({ queryKey: ["transcript-capture-messages"] });
    },
    onError: (err: Error) => {
      message.error(err.message || "立即增量采集失败");
      qc.invalidateQueries({ queryKey: ["transcript-capture-rules"] });
    },
    onSettled: () => setRunningRuleId(null),
  });

  const backfillMut = useMutation({
    mutationFn: ({
      ruleId,
      payload,
    }: {
      ruleId: number;
      payload: TranscriptBackfillPayload;
    }) => backfillCaptureRule(ruleId, payload),
    onSuccess: (res) => {
      if (res.data?.partial) {
        message.warning(res.message || "触发限流，已保存已拉取的历史实录");
      } else {
        message.success(res.message || "历史回溯完成");
      }
      qc.invalidateQueries({ queryKey: ["transcript-capture-rules"] });
      qc.invalidateQueries({ queryKey: ["transcript-capture-messages"] });
      setBackfillRule(null);
      backfillForm.resetFields();
    },
    onError: (err: Error) => {
      message.error(err.message || "历史回溯失败");
      qc.invalidateQueries({ queryKey: ["transcript-capture-rules"] });
    },
  });

  const clearMut = useMutation({
    mutationFn: () =>
      clearCaptureMessages({
        rule_id: filterRuleId,
        keyword: filterKeyword || undefined,
        bot_only: filterBotOnly ? true : undefined,
        start_time: startIso,
        end_time: endIso,
        confirm_all: filterRuleId === undefined,
      }),
    onSuccess: (res) => {
      message.success(res.message || "已清空实录");
      setMsgPage(1);
      qc.invalidateQueries({ queryKey: ["transcript-capture-rules"] });
      qc.invalidateQueries({ queryKey: ["transcript-capture-messages"] });
    },
    onError: (err: Error) => {
      message.error(err.message || "清空实录失败");
    },
  });

  // -------------------- Handlers --------------------

  const openCreateModal = () => {
    editorSessionRef.current += 1;
    setEditingRule(null);
    ruleForm.resetFields();
    ruleForm.setFieldsValue({
      bot_identifier: "hantianzun*_bot",
      context_before_count: 10,
      context_after_seconds: 600,
      interval_seconds: 60,
      retention_days: 30,
      is_active: true,
    });
    setRuleModalOpen(true);
  };

  const openEditModal = (record: TranscriptCaptureRule) => {
    editorSessionRef.current += 1;
    setEditingRule(record);
    ruleForm.resetFields();
    ruleForm.setFieldsValue({
      name: record.name,
      account_id: record.account_id ?? undefined,
      group_id: record.group_id ?? undefined,
      bot_identifier: record.bot_identifier ?? "",
      keywords_text: record.keywords_text ?? "",
      context_before_count: record.context_before_count,
      context_after_seconds: record.context_after_seconds,
      interval_seconds: record.interval_seconds,
      retention_days: record.retention_days,
      is_active: record.is_active,
    });
    setRuleModalOpen(true);
  };

  const handleSaveRule = async () => {
    if (saveRuleMut.isPending) return;
    try {
      const values = await ruleForm.validateFields();
      const payload: TranscriptCaptureRulePayload = {
        name: values.name.trim(),
        account_id: Number(values.account_id),
        group_id: Number(values.group_id),
        bot_identifier: values.bot_identifier?.trim() || "",
        keywords_text: values.keywords_text?.trim() || "",
        context_before_count: Number(values.context_before_count ?? 10),
        context_after_seconds: Number(values.context_after_seconds ?? 600),
        interval_seconds: Number(values.interval_seconds ?? 60),
        retention_days: Number(values.retention_days ?? 30),
        is_active: Boolean(values.is_active),
      };
      saveRuleMut.mutate({
        sessionId: editorSessionRef.current,
        editingId: editingRule ? editingRule.id : null,
        payload,
      });
    } catch {
      // 表单校验错误由 AntD 高亮展示
    }
  };

  const openBackfillModal = (record: TranscriptCaptureRule) => {
    setBackfillRule(record);
    backfillForm.resetFields();
    backfillForm.setFieldsValue({
      mode: "hours",
      hours: 24,
      limit: 200,
    });
  };

  const handleBackfillSubmit = async () => {
    if (!backfillRule || backfillMut.isPending) return;
    try {
      const values = await backfillForm.validateFields();
      const payload: TranscriptBackfillPayload =
        values.mode === "hours"
          ? { mode: "hours", hours: Number(values.hours ?? 24) }
          : { mode: "count", limit: Number(values.limit ?? 200) };
      backfillMut.mutate({ ruleId: backfillRule.id, payload });
    } catch {
      // 表单校验错误由 AntD 提示
    }
  };

  const handleExport = async (format: "markdown" | "json") => {
    if (exportingFormat) return;
    setExportingFormat(format);
    try {
      const filename = await exportCaptureMessages({
        format,
        anonymize_players: anonymizePlayers,
        rule_id: filterRuleId,
        keyword: filterKeyword || undefined,
        bot_only: filterBotOnly ? true : undefined,
        start_time: startIso,
        end_time: endIso,
      });
      message.success(`已导出文件：${filename}`);
    } catch (err) {
      message.error(err instanceof Error ? err.message : "导出实录失败");
    } finally {
      setExportingFormat(null);
    }
  };

  const jumpToRuleMessages = (ruleId: number) => {
    setFilterRuleId(ruleId);
    setMsgPage(1);
    setActiveTab("messages");
  };

  // -------------------- Columns --------------------

  const ruleColumns: ColumnsType<TranscriptCaptureRule> = [
    {
      title: "采集规则",
      dataIndex: "name",
      key: "name",
      width: 175,
      render: (name: string, record) => {
        const hasKeywords = Boolean(record.keywords_text && record.keywords_text.trim());
        return (
          <Space direction="vertical" size={2}>
            <Typography.Text strong>{name}</Typography.Text>
            <Space size={4} wrap>
              {hasKeywords ? (
                <Tooltip title={`关键词：${record.keywords_text}（前 ${record.context_before_count} 条 / 后 ${record.context_after_seconds}s + 引用链）`}>
                  <Tag color="blue" style={{ marginInlineEnd: 0 }}>关键词窗口</Tag>
                </Tooltip>
              ) : (
                <Tag color="cyan" style={{ marginInlineEnd: 0 }}>全量采集</Tag>
              )}
              {record.bot_identifier && (
                <Tag icon={<RobotOutlined />} color="geekblue" style={{ marginInlineEnd: 0 }}>
                  {record.bot_identifier}
                </Tag>
              )}
            </Space>
          </Space>
        );
      },
    },
    {
      title: "观察账号 / 目标群组",
      key: "target",
      width: 170,
      render: (_, record) => (
        <Space direction="vertical" size={2}>
          <Space size={4} wrap>
            <Typography.Text type="secondary">号：</Typography.Text>
            {record.account_id ? (
              <>
                <Typography.Text>{record.account_name || `账号#${record.account_id}`}</Typography.Text>
                {record.account_risk_paused && <Tag color="red">风控暂停</Tag>}
                {record.account_is_active === false && <Tag color="orange">已停用</Tag>}
              </>
            ) : (
              <Tag color="red">账号已删（请编辑重绑）</Tag>
            )}
          </Space>
          <Space size={4} wrap>
            <Typography.Text type="secondary">群：</Typography.Text>
            {record.group_id ? (
              <>
                <Typography.Text>{record.group_name || `群#${record.group_id}`}</Typography.Text>
                {record.group_is_active === false && <Tag color="orange">已停用</Tag>}
              </>
            ) : (
              <Tooltip title="原群组已删除，历史实录已完整保留；如需继续采集请编辑重选目标群">
                <Tag color="red">
                  {record.group_name_snapshot
                    ? `${record.group_name_snapshot}（群已删）`
                    : "群组已删（请重绑）"}
                </Tag>
              </Tooltip>
            )}
          </Space>
        </Space>
      ),
    },
    {
      title: "间隔 / 保留期",
      key: "schedule",
      width: 98,
      render: (_, record) => (
        <Space direction="vertical" size={2}>
          <Typography.Text>每 {record.interval_seconds} 秒</Typography.Text>
          <Typography.Text type="secondary" style={{ fontSize: 12 }}>
            {record.retention_days > 0 ? `保留 ${record.retention_days} 天` : "永久保留"}
          </Typography.Text>
        </Space>
      ),
    },
    {
      title: "游标 / 已采",
      key: "cursor",
      width: 98,
      render: (_, record) => (
        <Space direction="vertical" size={2}>
          <Typography.Text code>
            {record.last_message_id != null ? `#${record.last_message_id}` : "未锚定"}
          </Typography.Text>
          <Typography.Link onClick={() => jumpToRuleMessages(record.id)}>
            已采 {record.message_count} 条
          </Typography.Link>
        </Space>
      ),
    },
    {
      title: "采集状态",
      key: "status",
      width: 130,
      render: (_, record) => {
        const meta = RULE_STATUS_META[record.last_status] ?? {
          label: record.last_status,
          color: "default",
        };
        return (
          <Space direction="vertical" size={2}>
            <Space size={4} wrap>
              <Tag color={meta.color} style={{ marginInlineEnd: 0 }}>{meta.label}</Tag>
              {record.cooldown_until && (
                <Tag color="orange" style={{ marginInlineEnd: 0 }}>
                  冷却至 {formatIsoInTimeZone(record.cooldown_until, appTimezone, "MM-DD HH:mm:ss")}
                </Tag>
              )}
            </Space>
            <Typography.Text type="secondary" style={{ fontSize: 12 }}>
              {record.last_run_at
                ? formatIsoInTimeZone(record.last_run_at, appTimezone, "MM-DD HH:mm:ss")
                : "尚未运行"}
            </Typography.Text>
            {record.last_error && (
              <Tooltip title={record.last_error}>
                <Typography.Text
                  type="danger"
                  ellipsis
                  style={{ maxWidth: 145, fontSize: 12 }}
                >
                  {record.last_error}
                </Typography.Text>
              </Tooltip>
            )}
          </Space>
        );
      },
    },
    {
      title: "启用",
      dataIndex: "is_active",
      key: "is_active",
      width: 56,
      render: (val: boolean, record) => (
        <Switch
          size="small"
          checked={val}
          loading={togglingRuleId === record.id}
          disabled={!val && (!record.account_id || !record.group_id)}
          onChange={(checked) =>
            toggleRuleMut.mutate({ ruleId: record.id, isActive: checked })
          }
        />
      ),
    },
    {
      title: "操作",
      key: "actions",
      width: 220,
      render: (_, record) => {
        const missingRef = !record.account_id || !record.group_id;
        return (
          <Space size={4} wrap>
            <Tooltip title={missingRef ? "请先编辑重新绑定观察账号和目标群组" : "立即执行一次只读增量拉取"}>
              <Button
                size="small"
                icon={<PlayCircleOutlined />}
                loading={runningRuleId === record.id}
                disabled={missingRef}
                onClick={() => runNowMut.mutate(record.id)}
              >
                增量
              </Button>
            </Tooltip>
            <Tooltip title={missingRef ? "请先编辑重新绑定观察账号和目标群组" : "按小时数或条数回溯历史群消息"}>
              <Button
                size="small"
                icon={<HistoryOutlined />}
                disabled={missingRef}
                onClick={() => openBackfillModal(record)}
              >
                回溯
              </Button>
            </Tooltip>
            <Button
              size="small"
              icon={<EyeOutlined />}
              onClick={() => jumpToRuleMessages(record.id)}
            >
              实录
            </Button>
            <Button
              size="small"
              icon={<EditOutlined />}
              onClick={() => openEditModal(record)}
            />
            <Popconfirm
              title="确认删除该采集规则？"
              description="删除规则将同时清理该规则下已采集的实录消息，请确认已导出所需数据。"
              okText="删除"
              okType="danger"
              cancelText="取消"
              onConfirm={() => deleteRuleMut.mutate(record.id)}
            >
              <Button size="small" danger icon={<DeleteOutlined />} />
            </Popconfirm>
          </Space>
        );
      },
    },
  ];

  const messageColumns: ColumnsType<TranscriptMessage> = [
    {
      title: "时间 / 消息 ID",
      key: "time",
      width: 175,
      render: (_, record) => (
        <Space direction="vertical" size={2}>
          <Typography.Text style={{ fontSize: 13 }}>
            {formatIsoInTimeZone(record.message_date, appTimezone, "YYYY-MM-DD HH:mm:ss")}
          </Typography.Text>
          <Space size={4}>
            <Typography.Text code style={{ fontSize: 12 }}>
              #{record.telegram_message_id}
            </Typography.Text>
            {record.topic_id != null && (
              <Tag style={{ marginInlineEnd: 0 }}>Topic #{record.topic_id}</Tag>
            )}
            {record.edit_date && (
              <Tooltip
                title={`编辑于 ${formatIsoInTimeZone(record.edit_date, appTimezone, "YYYY-MM-DD HH:mm:ss")}`}
              >
                <Tag color="processing" style={{ marginInlineEnd: 0 }}>
                  已编辑
                </Tag>
              </Tooltip>
            )}
          </Space>
        </Space>
      ),
    },
    {
      title: "发送者",
      key: "sender",
      width: 185,
      render: (_, record) => (
        <Space direction="vertical" size={2}>
          <Space size={4} wrap>
            {record.is_bot_message && (
              <Tag color="blue" icon={<RobotOutlined />} style={{ marginInlineEnd: 0 }}>
                Bot
              </Tag>
            )}
            <Typography.Text strong={record.is_bot_message}>
              {record.sender_name ||
                (record.sender_username ? `@${record.sender_username}` : "未知用户")}
            </Typography.Text>
          </Space>
          {record.sender_username && (
            <Typography.Text type="secondary" style={{ fontSize: 12 }}>
              @{record.sender_username}
            </Typography.Text>
          )}
        </Space>
      ),
    },
    {
      title: "实录正文与引用关系",
      key: "content",
      render: (_, record) => (
        <Space direction="vertical" size={4} style={{ width: "100%" }}>
          {record.reply_to_msg_id != null && (
            <div
              style={{
                background: "#f1f5f9",
                borderLeft: "3px solid #2563eb",
                padding: "2px 8px",
                borderRadius: 4,
                fontSize: 12,
                color: "#475569",
              }}
            >
              <Typography.Text strong style={{ fontSize: 12, color: "#1d4ed8" }}>
                回复 #{record.reply_to_msg_id}
              </Typography.Text>
              {record.reply_sender_name ? `（${record.reply_sender_name}）` : ""}
              {record.reply_preview ? `：${record.reply_preview}` : ""}
            </div>
          )}
          <div
            style={{
              whiteSpace: "pre-wrap",
              wordBreak: "break-word",
              lineHeight: 1.55,
            }}
          >
            {record.media_type && (
              <Tag color="default" style={{ marginBottom: 4 }}>
                媒体: {record.media_type}
              </Tag>
            )}
            {record.text_content || (record.media_type ? "" : "(空消息)")}
          </div>
        </Space>
      ),
    },
    {
      title: "命中 / 规则",
      key: "meta",
      width: 150,
      render: (_, record) => {
        const meta = MATCH_REASON_META[record.match_reason] ?? {
          label: record.match_reason,
          color: "default",
        };
        return (
          <Space direction="vertical" size={2}>
            <Tag color={meta.color}>{meta.label}</Tag>
            <Typography.Text type="secondary" style={{ fontSize: 12 }}>
              {record.rule_name || `规则#${record.rule_id}`}
            </Typography.Text>
          </Space>
        );
      },
    },
  ];

  return (
    <div>
      <PageHeader
        title="群内副本实录采集"
        tags={
          <Tag color="green" icon={<SafetyCertificateOutlined />}>
            严格只读 · 零发信隔离
          </Tag>
        }
        subtitle={`静默增量采集或历史回溯群内副本完整对话与引用关系，绝不发送任何消息、不占用发信锁与剧本独占锁（当前时区：${appTimezone}）。`}
        extra={
          activeTab === "rules" ? (
            <>
              <Button icon={<ReloadOutlined />} onClick={() => refetchRules()}>
                刷新
              </Button>
              <Button type="primary" icon={<PlusOutlined />} onClick={openCreateModal}>
                新建采集规则
              </Button>
            </>
          ) : (
            <Button icon={<ReloadOutlined />} onClick={() => refetchMessages()}>
              刷新实录
            </Button>
          )
        }
      />

      <Card bordered={false}>
        <Tabs
          activeKey={activeTab}
          onChange={setActiveTab}
          items={[
            {
              key: "rules",
              label: `采集规则（${rulesData?.total ?? 0}）`,
              children: (
                <Space direction="vertical" size={12} style={{ width: "100%" }}>
                  <Alert
                    type="info"
                    showIcon
                    message="只读静默架构说明"
                    description="首次启用规则仅静默锚定当前最新消息 ID，不会自动倒灌旧历史；如需拉取今天/昨天的历史副本对话，请点击对应规则的「回溯」按钮。采集全程不调用任何发信接口，不影响该账号日常挂机与协同剧本。"
                  />
                  <Table<TranscriptCaptureRule>
                    rowKey="id"
                    loading={rulesLoading}
                    columns={ruleColumns}
                    dataSource={rulesList}
                    scroll={{ x: 950 }}
                    pagination={{ pageSize: 20, showTotal: (t) => `共 ${t} 条规则` }}
                  />
                </Space>
              ),
            },
            {
              key: "messages",
              label: `采集实录（${messagesTabCount}）`,
              children: (
                <Space direction="vertical" size={12} style={{ width: "100%" }}>
                  <Space wrap size={8} style={{ justifyContent: "space-between", width: "100%" }}>
                    <Space wrap size={8}>
                      <Select
                        allowClear
                        placeholder="按采集规则筛选"
                        style={{ width: 220 }}
                        value={filterRuleId}
                        options={ruleFilterOptions}
                        onChange={(v) => {
                          setFilterRuleId(v);
                          setMsgPage(1);
                        }}
                      />
                      <Input.Search
                        allowClear
                        placeholder="搜索正文 / 发送者"
                        style={{ width: 220 }}
                        value={keywordDraft}
                        onChange={(e) => {
                          const val = e.target.value;
                          setKeywordDraft(val);
                          if (!val) {
                            setFilterKeyword("");
                            setMsgPage(1);
                          }
                        }}
                        onSearch={(val) => {
                          setFilterKeyword(val.trim());
                          setMsgPage(1);
                        }}
                      />
                      <RangePicker
                        showTime
                        value={filterRange}
                        onChange={(vals) => {
                          setFilterRange(vals);
                          setMsgPage(1);
                        }}
                      />
                      <Select<"asc" | "desc">
                        style={{ width: 150 }}
                        value={filterOrder}
                        onChange={(v) => {
                          setFilterOrder(v);
                          setMsgPage(1);
                        }}
                        options={[
                          { value: "desc", label: "最新消息在前" },
                          { value: "asc", label: "按时间正序对话流" },
                        ]}
                      />
                      <Checkbox
                        checked={filterBotOnly}
                        onChange={(e) => {
                          setFilterBotOnly(e.target.checked);
                          setMsgPage(1);
                        }}
                      >
                        仅看 Bot
                      </Checkbox>
                    </Space>
                  </Space>

                  <Space
                    wrap
                    size={8}
                    style={{
                      width: "100%",
                      justifyContent: "space-between",
                      background: "#f8fafc",
                      padding: "10px 12px",
                      borderRadius: 8,
                    }}
                  >
                    <Space wrap size={12}>
                      <Checkbox
                        checked={anonymizePlayers}
                        onChange={(e) => setAnonymizePlayers(e.target.checked)}
                      >
                        导出时匿名化非 Bot 玩家（映射为 玩家1 / 玩家2…）
                      </Checkbox>
                      <Button
                        type="primary"
                        icon={<DownloadOutlined />}
                        loading={exportingFormat === "markdown"}
                        onClick={() => handleExport("markdown")}
                      >
                        导出 Markdown 对话流
                      </Button>
                      <Button
                        icon={<DownloadOutlined />}
                        loading={exportingFormat === "json"}
                        onClick={() => handleExport("json")}
                      >
                        导出 JSON
                      </Button>
                    </Space>

                    <Popconfirm
                      title="确认按当前筛选条件清空实录？"
                      description={
                        filterRuleId
                          ? "仅清空当前筛选命中的实录消息，不会回退采集游标。"
                          : "当前未选择特定规则，将按当前筛选条件清空你名下所有命中的实录消息！"
                      }
                      okText="确认清空"
                      okType="danger"
                      cancelText="取消"
                      onConfirm={() => clearMut.mutate()}
                    >
                      <Button danger icon={<DeleteOutlined />} loading={clearMut.isPending}>
                        按筛选清空
                      </Button>
                    </Popconfirm>
                  </Space>

                  <Table<TranscriptMessage>
                    rowKey="id"
                    loading={messagesLoading}
                    columns={messageColumns}
                    dataSource={messagesData?.items ?? []}
                    pagination={{
                      current: msgPage,
                      pageSize: msgPageSize,
                      total: messagesData?.total ?? 0,
                      showSizeChanger: true,
                      pageSizeOptions: [20, 50, 100, 200],
                      showTotal: (t) => `共 ${t} 条实录`,
                      onChange: (p, ps) => {
                        setMsgPage(p);
                        setMsgPageSize(ps);
                      },
                    }}
                  />
                </Space>
              ),
            },
          ]}
        />
      </Card>

      {/* 新建 / 编辑采集规则弹窗 */}
      <Modal
        title={editingRule ? "编辑采集规则" : "新建采集规则"}
        open={ruleModalOpen}
        width={640}
        maskClosable={!saveRuleMut.isPending}
        closable={!saveRuleMut.isPending}
        confirmLoading={saveRuleMut.isPending}
        okText="保存"
        cancelText="取消"
        cancelButtonProps={{ disabled: saveRuleMut.isPending }}
        onOk={handleSaveRule}
        onCancel={() => {
          if (saveRuleMut.isPending) return;
          editorSessionRef.current += 1;
          setRuleModalOpen(false);
          setEditingRule(null);
        }}
      >
        <Form form={ruleForm} layout="vertical">
          <Form.Item
            label="规则名称"
            name="name"
            rules={[
              { required: true, whitespace: true, message: "请输入规则名称" },
              { max: 120, message: "最多 120 个字符" },
            ]}
          >
            <Input placeholder="例如：修仙主群-天澜草原实录采集" />
          </Form.Item>

          <Space style={{ display: "flex", width: "100%" }} size={12} align="start">
            <Form.Item
              label="观察账号（只读，不发信）"
              name="account_id"
              style={{ flex: 1, minWidth: 260 }}
              rules={[{ required: true, message: "请选择观察账号" }]}
            >
              <Select
                showSearch
                optionFilterProp="label"
                placeholder="选择已登录账号"
                options={accountOptions}
              />
            </Form.Item>

            <Form.Item
              label="目标群组（含论坛主题）"
              name="group_id"
              style={{ flex: 1, minWidth: 260 }}
              rules={[{ required: true, message: "请选择目标群组" }]}
              extra={
                editingRule && editingRule.message_count > 0
                  ? "该规则已有历史实录，如需采集其他群组请新建规则（或先清空本规则实录）。"
                  : undefined
              }
            >
              <GroupSelect
                fallbackGroupName={editingRule?.group_name_snapshot ?? undefined}
              />
            </Form.Item>
          </Space>

          <Form.Item
            label="Bot 标识（支持多 Bot 逗号分隔与 * 通配符，留空按 Telegram Bot 标记识别）"
            name="bot_identifier"
          >
            <Input placeholder="例如：hantianzun*_bot" />
          </Form.Item>

          <Form.Item
            label="过滤关键词（逗号或换行分隔；留空=全量采集目标群/主题消息）"
            name="keywords_text"
            extra="填写关键词（如“天澜草原”）后，命中时会自动保留前若干条上文、后续时间窗口内互动（Bot 互动自动续期）及 reply_to 引用链，防止副本中段换标题或短指令漏采。"
          >
            <Input.TextArea
              rows={2}
              placeholder="留空为全量采集；或输入如：天澜草原, 以鼎收兽"
            />
          </Form.Item>

          <Space wrap size={12}>
            <Form.Item
              label="命中前保留条数"
              name="context_before_count"
              rules={[{ required: true, message: "请输入 0~50" }]}
            >
              <InputNumber min={0} max={50} precision={0} style={{ width: 130 }} />
            </Form.Item>
            <Form.Item
              label="命中后窗口（秒）"
              name="context_after_seconds"
              rules={[{ required: true, message: "请输入 60~3600" }]}
            >
              <InputNumber min={60} max={3600} precision={0} style={{ width: 140 }} />
            </Form.Item>
            <Form.Item
              label="增量间隔（秒）"
              name="interval_seconds"
              rules={[{ required: true, message: "请输入 30~86400" }]}
            >
              <InputNumber min={30} max={86400} precision={0} style={{ width: 130 }} />
            </Form.Item>
            <Form.Item
              label="保留天数（0=永久）"
              name="retention_days"
              rules={[{ required: true, message: "请输入 0~3650" }]}
            >
              <InputNumber min={0} max={3650} precision={0} style={{ width: 140 }} />
            </Form.Item>
          </Space>

          <Form.Item label="启用定时静默增量采集" name="is_active" valuePropName="checked">
            <Switch />
          </Form.Item>
        </Form>
      </Modal>

      {/* 手动历史回溯弹窗 */}
      <Modal
        title={backfillRule ? `历史消息回溯 — ${backfillRule.name}` : "历史消息回溯"}
        open={backfillRule !== null}
        width={520}
        maskClosable={!backfillMut.isPending}
        closable={!backfillMut.isPending}
        confirmLoading={backfillMut.isPending}
        okText="开始只读回溯"
        cancelText="取消"
        cancelButtonProps={{ disabled: backfillMut.isPending }}
        onOk={handleBackfillSubmit}
        onCancel={() => {
          if (backfillMut.isPending) return;
          setBackfillRule(null);
        }}
      >
        <Space direction="vertical" size={12} style={{ width: "100%" }}>
          <Alert
            type="info"
            showIcon
            message="有界只读回溯说明"
            description="回溯按 (规则, 消息ID) 自动幂等去重并刷新已编辑正文，绝不回退已有更大增量游标；单次回溯最多拉取 2000 条，如遇 Telegram 限流将保存已拉取部分并提示冷却后继续。"
          />
          <Form form={backfillForm} layout="vertical">
            <Form.Item label="回溯方式" name="mode" initialValue="hours">
              <Radio.Group>
                <Radio.Button value="hours">按最近小时数</Radio.Button>
                <Radio.Button value="count">按最近消息条数</Radio.Button>
              </Radio.Group>
            </Form.Item>

            {backfillMode === "hours" ? (
              <Form.Item
                label="回溯最近小时数（1~168 小时，硬上限 2000 条）"
                name="hours"
                rules={[{ required: true, message: "请输入 1~168 之间的整数" }]}
              >
                <InputNumber min={1} max={168} precision={0} style={{ width: "100%" }} />
              </Form.Item>
            ) : (
              <Form.Item
                label="回溯最近消息条数（10~2000 条）"
                name="limit"
                rules={[{ required: true, message: "请输入 10~2000 之间的整数" }]}
              >
                <InputNumber min={10} max={2000} precision={0} style={{ width: "100%" }} />
              </Form.Item>
            )}
          </Form>
        </Space>
      </Modal>
    </div>
  );
}
