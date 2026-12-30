import { type Key, useMemo, useState } from "react";
import { PageHeader } from "../components/PageHeader";
import {
  Button,
  InputNumber,
  Popconfirm,
  Select,
  Space,
  Table,
  Tag,
  Tooltip,
  Typography,
  message,
} from "antd";
import { DeleteOutlined, RobotOutlined } from "@ant-design/icons";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import dayjs from "dayjs";
import {
  batchDeleteLogs,
  clearLogs,
  deleteLog,
  fetchLogs,
  type MessageLog,
} from "../api/logs";
import { fetchTasks, type Task } from "../api/tasks";
import { fetchAccounts, type Account } from "../api/accounts";
import {
  type AiDrawerScopeMode,
  LogAiDiagnosisDrawer,
} from "../components/LogAiDiagnosisDrawer";
import { LOG_STATUS_LABELS, getDisplayMeta } from "../utils/displayLabels";

export function Logs() {
  const qc = useQueryClient();
  const [status, setStatus] = useState<string | undefined>(undefined);
  const [taskId, setTaskId] = useState<number | undefined>(undefined);
  const [accountId, setAccountId] = useState<number | undefined>(undefined);
  const [playbookRunId, setPlaybookRunId] = useState<number | undefined>(undefined);
  const [page, setPage] = useState(1);
  const [pageSize, setPageSize] = useState(20);
  const [selectedRowKeys, setSelectedRowKeys] = useState<Key[]>([]);
  const [aiDrawerOpen, setAiDrawerOpen] = useState(false);
  const [aiScopeMode, setAiScopeMode] = useState<AiDrawerScopeMode>("filter");
  const [aiTargetLogId, setAiTargetLogId] = useState<number | null>(null);

  const { data, isLoading } = useQuery({
    queryKey: ["logs", status, taskId, accountId, playbookRunId, page, pageSize],
    queryFn: () =>
      fetchLogs((page - 1) * pageSize, pageSize, taskId, status, accountId, playbookRunId),
    refetchInterval: aiDrawerOpen ? false : 5000,
  });

  const { data: tasksData } = useQuery({
    queryKey: ["tasks", "filter-options"],
    queryFn: () => fetchTasks(0, 200),
  });

  const { data: accountsData } = useQuery({
    queryKey: ["accounts", "filter-options"],
    queryFn: () => fetchAccounts(0, 200),
  });

  const deleteMut = useMutation({
    mutationFn: (id: number) => deleteLog(id),
    onSuccess: (res, id) => {
      message.success(res.message);
      setSelectedRowKeys((prev) => prev.filter((key) => Number(key) !== id));
      qc.invalidateQueries({ queryKey: ["logs"] });
    },
    onError: (err: Error) => {
      message.error(err.message || "删除日志失败");
    },
  });

  const batchDeleteMut = useMutation({
    mutationFn: (ids: number[]) => batchDeleteLogs(ids),
    onSuccess: (res) => {
      message.success(res.message);
      setSelectedRowKeys([]);
      qc.invalidateQueries({ queryKey: ["logs"] });
    },
    onError: (err: Error) => {
      message.error(err.message || "批量删除日志失败");
    },
  });

  const clearMut = useMutation({
    mutationFn: () =>
      clearLogs({
        task_id: taskId,
        status,
        account_id: accountId,
        playbook_run_id: playbookRunId,
      }),
    onSuccess: (res) => {
      message.success(res.message);
      setSelectedRowKeys([]);
      setPage(1);
      qc.invalidateQueries({ queryKey: ["logs"] });
    },
    onError: (err: Error) => {
      message.error(err.message || "清空日志失败");
    },
  });

  const taskOptions = useMemo(
    () =>
      (tasksData?.items ?? []).map((item: Task) => ({
        label: item.name || `任务 #${item.id}`,
        value: item.id,
      })),
    [tasksData]
  );

  const accountOptions = useMemo(
    () =>
      (accountsData?.items ?? []).map((item: Account) => ({
        label: item.name || item.phone || `账号 #${item.id}`,
        value: item.id,
      })),
    [accountsData]
  );

  const hasFilters = Boolean(
    status || taskId !== undefined || accountId !== undefined || playbookRunId !== undefined
  );
  const selectedIds = selectedRowKeys.map((key) => Number(key));

  const columns = [
    { title: "编号", dataIndex: "id", width: 70 },
    {
      title: "来源（任务 / 剧本）",
      width: 170,
      render: (_: unknown, record: MessageLog) => {
        if (record.playbook_run_id) {
          return <Tag color="purple">协同剧本运行 #{record.playbook_run_id}</Tag>;
        }
        return record.task_name || (record.task_id ? `任务 #${record.task_id}` : "手动测试发送");
      },
    },
    {
      title: "发送账号",
      width: 140,
      render: (_: unknown, record: MessageLog) =>
        record.account_name || (record.account_id ? `账号 #${record.account_id}` : "-"),
    },
    {
      title: "目标群组",
      width: 140,
      render: (_: unknown, record: MessageLog) =>
        record.group_name || (record.group_id ? `群组 #${record.group_id}` : "-"),
    },
    { title: "发送内容", dataIndex: "message_content", width: 200, ellipsis: true },
    {
      title: "机器人回复与提取结果",
      width: 240,
      render: (_: unknown, record: MessageLog) => {
        const hasReply = Boolean(record.bot_reply_text);
        const hasVars = Boolean(
          record.extracted_vars && Object.keys(record.extracted_vars).length > 0
        );
        if (!hasReply && !hasVars) return <span style={{ color: "#999" }}>-</span>;
        return (
          <div>
            {hasReply && (
              <Tooltip title={record.bot_reply_text}>
                <Typography.Text ellipsis style={{ maxWidth: 210, display: "block" }}>
                  {record.bot_reply_text}
                </Typography.Text>
              </Tooltip>
            )}
            {hasVars && (
              <Tag color="cyan" style={{ marginTop: 2 }}>
                {JSON.stringify(record.extracted_vars)}
              </Tag>
            )}
          </div>
        );
      },
    },
    {
      title: "发送结果",
      dataIndex: "status",
      width: 100,
      render: (value: string) => {
        const meta = getDisplayMeta(LOG_STATUS_LABELS, value);
        return <Tag color={meta.color}>{meta.label}</Tag>;
      },
    },
    {
      title: "失败原因",
      dataIndex: "error_message",
      width: 220,
      render: (value?: string) =>
        value ? <Typography.Text copyable>{value}</Typography.Text> : "-",
    },
    {
      title: "耗时（毫秒）",
      dataIndex: "execution_time_ms",
      width: 108,
      render: (value?: number) => (value ? value.toFixed(0) : "-"),
    },
    {
      title: "发送时间",
      dataIndex: "executed_at",
      width: 145,
      render: (value: string) => (value ? dayjs(value).format("MM-DD HH:mm:ss") : "-"),
    },
    {
      title: "操作",
      key: "actions",
      width: 130,
      fixed: "right" as const,
      render: (_: unknown, record: MessageLog) => (
        <Space size={0}>
          {record.status === "failed" && (
            <Button
              size="small"
              type="link"
              onClick={() => {
                setAiTargetLogId(record.id);
                setAiScopeMode("single");
                setAiDrawerOpen(true);
              }}
            >
              诊断
            </Button>
          )}
          <Popconfirm
            title="确认删除这条发送日志？"
            onConfirm={() => deleteMut.mutate(record.id)}
          >
            <Button size="small" danger type="link" loading={deleteMut.isPending}>
              删除
            </Button>
          </Popconfirm>
        </Space>
      ),
    },
  ];

  return (
    <div>
      <PageHeader
        title="发送日志"
        subtitle="每 5 秒自动刷新，随时查看定时任务与协同剧本的发送记录、机器人回复内容与提取结果。"
      />
      <Space style={{ marginBottom: 16 }} wrap>
        <Select
          placeholder="筛选状态"
          allowClear
          style={{ width: 130 }}
          value={status}
          onChange={(value) => {
            setStatus(value);
            setPage(1);
            setSelectedRowKeys([]);
          }}
          options={[
            { label: "发送成功", value: "success" },
            { label: "发送失败", value: "failed" },
            { label: "待发送", value: "pending" },
          ]}
        />
        <Select
          placeholder="筛选任务"
          allowClear
          style={{ width: 170 }}
          value={taskId}
          onChange={(value) => {
            setTaskId(value);
            setPage(1);
            setSelectedRowKeys([]);
          }}
          options={taskOptions}
        />
        <Select
          placeholder="筛选账号"
          allowClear
          style={{ width: 170 }}
          value={accountId}
          onChange={(value) => {
            setAccountId(value);
            setPage(1);
            setSelectedRowKeys([]);
          }}
          options={accountOptions}
        />
        <InputNumber
          placeholder="剧本运行编号"
          min={1}
          style={{ width: 140 }}
          value={playbookRunId}
          onChange={(val) => {
            setPlaybookRunId(val ?? undefined);
            setPage(1);
            setSelectedRowKeys([]);
          }}
        />
        <Button
          icon={<RobotOutlined />}
          onClick={() => {
            setAiTargetLogId(null);
            setAiScopeMode(selectedIds.length > 0 ? "selected" : "filter");
            setAiDrawerOpen(true);
          }}
        >
          AI 失败诊断{selectedIds.length > 0 ? ` (已选 ${selectedIds.length} 条)` : ""}
        </Button>
        <Popconfirm
          title={`确认删除选中的 ${selectedIds.length} 条发送日志？`}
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
        <Popconfirm
          title={hasFilters ? "确认清空当前筛选条件下的全部日志？" : "确认清空全部发送日志？"}
          description="删除后无法恢复"
          disabled={(data?.total ?? 0) === 0}
          onConfirm={() => clearMut.mutate()}
        >
          <Button
            danger
            disabled={(data?.total ?? 0) === 0}
            loading={clearMut.isPending}
          >
            {hasFilters ? "清空筛选日志" : "清空全部日志"}
          </Button>
        </Popconfirm>
      </Space>
      <Table
        rowKey="id"
        rowSelection={{
          selectedRowKeys,
          onChange: (keys) => setSelectedRowKeys(keys),
        }}
        columns={columns}
        dataSource={data?.items ?? []}
        loading={isLoading}
        pagination={{
          current: page,
          pageSize,
          total: data?.total ?? 0,
          showSizeChanger: true,
          showTotal: (total) => `共 ${total} 条`,
          onChange: (nextPage, nextPageSize) => {
            setPage(nextPage);
            setPageSize(nextPageSize);
            setSelectedRowKeys([]);
          },
        }}
        scroll={{ x: 1670 }}
      />
      <LogAiDiagnosisDrawer
        open={aiDrawerOpen}
        onClose={() => {
          setAiDrawerOpen(false);
          setAiTargetLogId(null);
        }}
        scopeMode={aiScopeMode}
        onScopeModeChange={(nextMode) => {
          setAiTargetLogId(null);
          setAiScopeMode(nextMode);
        }}
        targetLogId={aiTargetLogId}
        selectedLogIds={selectedIds}
        filters={{
          status,
          taskId,
          accountId,
          playbookRunId,
        }}
      />
    </div>
  );
}
