import { Table, Tag, Typography } from "antd";
import { useQuery } from "@tanstack/react-query";
import dayjs from "dayjs";
import { fetchTaskQueue, type TaskQueueItem } from "../api/taskQueue";

const statusLabels: Record<string, { text: string; color: string }> = {
  pending: { text: "待执行", color: "blue" },
  delayed: { text: "延迟等待", color: "orange" },
  running: { text: "执行中", color: "processing" },
  completed: { text: "已完成", color: "green" },
  failed: { text: "失败", color: "red" },
  cancelled: { text: "已取消", color: "default" },
};

export function TaskQueue() {
  const { data, isLoading } = useQuery({
    queryKey: ["task-queue"],
    queryFn: () => fetchTaskQueue(),
    refetchInterval: 3000,
  });

  const columns = [
    { title: "队列 ID", dataIndex: "id", width: 90 },
    { title: "任务", dataIndex: "task_name", width: 180 },
    { title: "账号", render: (_: unknown, item: TaskQueueItem) => item.account_id ? `账号 ${item.account_id}` : "-" },
    {
      title: "状态",
      dataIndex: "status",
      render: (value: string) => {
        const item = statusLabels[value] ?? { text: value, color: "default" };
        return <Tag color={item.color}>{item.text}</Tag>;
      },
    },
    {
      title: "可执行时间",
      dataIndex: "available_at",
      render: (value: string) => dayjs(value).format("MM-DD HH:mm:ss"),
    },
    { title: "尝试次数", render: (_: unknown, item: TaskQueueItem) => `${item.attempts}/${item.max_attempts}` },
    {
      title: "错误信息",
      dataIndex: "last_error",
      render: (value?: string) => value ? <Typography.Text ellipsis={{ tooltip: value }}>{value}</Typography.Text> : "-",
    },
  ];

  return (
    <div>
      <h2>任务队列</h2>
      <div style={{ marginBottom: 12, color: "#666" }}>同一账号按入队顺序执行，前一个任务完成后才会调度下一个任务。</div>
      <Table rowKey="id" columns={columns} dataSource={data?.items ?? []} loading={isLoading} pagination={{ pageSize: 20 }} scroll={{ x: 1000 }} />
    </div>
  );
}
