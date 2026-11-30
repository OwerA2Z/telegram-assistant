import { type Key, useMemo, useState } from "react";
import { Button, Popconfirm, Select, Space, Table, Tag, Typography, message } from "antd";
import { DeleteOutlined } from "@ant-design/icons";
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

export function Logs() {
  const qc = useQueryClient();
  const [status, setStatus] = useState<string | undefined>(undefined);
  const [taskId, setTaskId] = useState<number | undefined>(undefined);
  const [accountId, setAccountId] = useState<number | undefined>(undefined);
  const [page, setPage] = useState(1);
  const [pageSize, setPageSize] = useState(20);
  const [selectedRowKeys, setSelectedRowKeys] = useState<Key[]>([]);

  const { data, isLoading } = useQuery({
    queryKey: ["logs", status, taskId, accountId, page, pageSize],
    queryFn: () => fetchLogs((page - 1) * pageSize, pageSize, taskId, status, accountId),
    refetchInterval: 5000,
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
    mutationFn: () => clearLogs({ task_id: taskId, status, account_id: accountId }),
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

  const statusColor: Record<string, string> = {
    success: "green",
    failed: "red",
    pending: "orange",
  };

  const taskOptions = useMemo(
    () =>
      (tasksData?.items ?? []).map((item: Task) => ({
        label: item.name || `Task ${item.id}`,
        value: item.id,
      })),
    [tasksData]
  );

  const accountOptions = useMemo(
    () =>
      (accountsData?.items ?? []).map((item: Account) => ({
        label: item.name || item.phone || `账号 ${item.id}`,
        value: item.id,
      })),
    [accountsData]
  );

  const hasFilters = Boolean(status || taskId !== undefined || accountId !== undefined);
  const selectedIds = selectedRowKeys.map((key) => Number(key));

  const columns = [
    { title: "ID", dataIndex: "id", width: 70 },
    {
      title: "任务",
      width: 150,
      render: (_: unknown, record: MessageLog) =>
        record.task_name || (record.task_id ? `Task ${record.task_id}` : "测试发送"),
    },
    {
      title: "账号",
      width: 150,
      render: (_: unknown, record: MessageLog) =>
        record.account_name || (record.account_id ? `账号 ${record.account_id}` : "-"),
    },
    {
      title: "群组",
      width: 150,
      render: (_: unknown, record: MessageLog) =>
        record.group_name || (record.group_id ? `群组 ${record.group_id}` : "-"),
    },
    { title: "消息内容", dataIndex: "message_content", width: 220, ellipsis: true },
    {
      title: "状态",
      dataIndex: "status",
      width: 80,
      render: (value: string) => <Tag color={statusColor[value] ?? "default"}>{value}</Tag>,
    },
    {
      title: "错误信息",
      dataIndex: "error_message",
      width: 240,
      render: (value?: string) =>
        value ? <Typography.Text copyable>{value}</Typography.Text> : "-",
    },
    {
      title: "耗时(ms)",
      dataIndex: "execution_time_ms",
      width: 100,
      render: (value?: number) => (value ? value.toFixed(0) : "-"),
    },
    {
      title: "执行时间",
      dataIndex: "executed_at",
      width: 150,
      render: (value: string) => (value ? dayjs(value).format("MM-DD HH:mm:ss") : "-"),
    },
    {
      title: "操作",
      key: "actions",
      width: 90,
      fixed: "right" as const,
      render: (_: unknown, record: MessageLog) => (
        <Popconfirm
          title="确认删除这条发送日志？"
          onConfirm={() => deleteMut.mutate(record.id)}
        >
          <Button size="small" danger type="link" loading={deleteMut.isPending}>
            删除
          </Button>
        </Popconfirm>
      ),
    },
  ];

  return (
    <div>
      <h2>发送日志</h2>
      <div style={{ marginBottom: 12, color: "#666" }}>
        页面每 5 秒自动刷新一次，方便确认测试发送、立即执行和定时任务的最新结果。
      </div>
      <Space style={{ marginBottom: 16 }} wrap>
        <Select
          placeholder="筛选状态"
          allowClear
          style={{ width: 150 }}
          value={status}
          onChange={(value) => {
            setStatus(value);
            setPage(1);
            setSelectedRowKeys([]);
          }}
          options={[
            { label: "成功", value: "success" },
            { label: "失败", value: "failed" },
            { label: "待处理", value: "pending" },
          ]}
        />
        <Select
          placeholder="筛选任务"
          allowClear
          style={{ width: 180 }}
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
          style={{ width: 180 }}
          value={accountId}
          onChange={(value) => {
            setAccountId(value);
            setPage(1);
            setSelectedRowKeys([]);
          }}
          options={accountOptions}
        />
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
        scroll={{ x: 1420 }}
      />
    </div>
  );
}
