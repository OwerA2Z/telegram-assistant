import { useMemo, useState } from "react";
import { Table, Tag, Select, Space, Typography } from "antd";
import { useQuery } from "@tanstack/react-query";
import { fetchLogs, type MessageLog } from "../api/logs";
import dayjs from "dayjs";

export function Logs() {
  const [status, setStatus] = useState<string | undefined>(undefined);
  const [taskId, setTaskId] = useState<number | undefined>(undefined);
  const [accountId, setAccountId] = useState<number | undefined>(undefined);

  const { data, isLoading } = useQuery({
    queryKey: ["logs", status, taskId, accountId],
    queryFn: () => fetchLogs(0, 200, taskId, status, accountId),
    refetchInterval: 5000,
  });

  const statusColor: Record<string, string> = {
    success: "green",
    failed: "red",
    pending: "orange",
  };

  const taskOptions = useMemo(
    () =>
      (data?.items ?? [])
        .filter((item: MessageLog) => item.task_id)
        .map((item: MessageLog) => ({
          label: item.task_name || `Task ${item.task_id}`,
          value: item.task_id as number,
        }))
        .filter(
          (item: { value: number }, index: number, array: { value: number }[]) =>
            array.findIndex((candidate) => candidate.value === item.value) === index
        ),
    [data]
  );

  const accountOptions = useMemo(
    () =>
      (data?.items ?? [])
        .filter((item: MessageLog) => item.account_id)
        .map((item: MessageLog) => ({
          label: item.account_name || `账号 ${item.account_id}`,
          value: item.account_id as number,
        }))
        .filter(
          (item: { value: number }, index: number, array: { value: number }[]) =>
            array.findIndex((candidate) => candidate.value === item.value) === index
        ),
    [data]
  );

  const columns = [
    { title: "ID", dataIndex: "id", width: 60 },
    {
      title: "任务",
      width: 150,
      render: (_: unknown, record: MessageLog) => record.task_name || (record.task_id ? `Task ${record.task_id}` : "测试发送"),
    },
    {
      title: "账号",
      width: 150,
      render: (_: unknown, record: MessageLog) => record.account_name || (record.account_id ? `账号 ${record.account_id}` : "-"),
    },
    {
      title: "群组",
      width: 150,
      render: (_: unknown, record: MessageLog) => record.group_name || (record.group_id ? `群组 ${record.group_id}` : "-"),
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
      width: 260,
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
      width: 160,
      render: (value: string) => (value ? dayjs(value).format("MM-DD HH:mm:ss") : "-"),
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
          onChange={(value) => setStatus(value)}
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
          onChange={(value) => setTaskId(value)}
          options={taskOptions}
        />
        <Select
          placeholder="筛选账号"
          allowClear
          style={{ width: 180 }}
          value={accountId}
          onChange={(value) => setAccountId(value)}
          options={accountOptions}
        />
      </Space>
      <Table
        rowKey="id"
        columns={columns}
        dataSource={data?.items ?? []}
        loading={isLoading}
        pagination={{ pageSize: 20 }}
        scroll={{ x: 1300 }}
      />
    </div>
  );
}
