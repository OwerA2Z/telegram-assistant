import { useState } from "react";
import { PageHeader } from "../components/PageHeader";
import { Button, Popconfirm, Select, Space, Table, Tag, Typography, message } from "antd";
import { ReloadOutlined } from "@ant-design/icons";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import dayjs from "dayjs";
import {
  cancelTaskQueueItem,
  fetchTaskQueue,
  retryTaskQueueItem,
  type TaskQueueItem,
} from "../api/taskQueue";

const statusLabels: Record<string, { text: string; color: string }> = {
  pending: { text: "待执行", color: "blue" },
  delayed: { text: "延迟等待", color: "orange" },
  running: { text: "执行中", color: "processing" },
  completed: { text: "已完成", color: "green" },
  failed: { text: "失败", color: "red" },
  cancelled: { text: "已取消", color: "default" },
};

const statusOptions = Object.entries(statusLabels).map(([value, meta]) => ({
  value,
  label: meta.text,
}));

export function TaskQueue() {
  const queryClient = useQueryClient();
  const [statusFilter, setStatusFilter] = useState<string | undefined>(undefined);
  const [page, setPage] = useState(1);
  const [pageSize, setPageSize] = useState(20);

  const { data, isLoading, isFetching, refetch } = useQuery({
    queryKey: ["task-queue", statusFilter, page, pageSize],
    queryFn: () =>
      fetchTaskQueue({
        skip: (page - 1) * pageSize,
        limit: pageSize,
        status: statusFilter,
      }),
    refetchInterval: 3000,
  });

  const cancelMut = useMutation({
    mutationFn: (id: number) => cancelTaskQueueItem(id),
    onSuccess: (res) => {
      message.success(res.message);
      queryClient.invalidateQueries({ queryKey: ["task-queue"] });
    },
    onError: (err: Error) => {
      message.error(err.message || "取消失败");
    },
  });

  const retryMut = useMutation({
    mutationFn: (id: number) => retryTaskQueueItem(id),
    onSuccess: (res) => {
      message.success(res.message);
      queryClient.invalidateQueries({ queryKey: ["task-queue"] });
    },
    onError: (err: Error) => {
      message.error(err.message || "重试失败");
    },
  });

  const columns = [
    { title: "队列 ID", dataIndex: "id", width: 90 },
    {
      title: "来源",
      width: 150,
      render: (_: unknown, item: TaskQueueItem) =>
        item.is_managed ? (
          <Tag color="geekblue">
            集合: {item.task_set_name || `#${item.managed_task_set_id}`}
          </Tag>
        ) : (
          <Tag>手动任务</Tag>
        ),
    },
    { title: "任务", dataIndex: "task_name", width: 180, ellipsis: true },
    {
      title: "账号",
      width: 150,
      render: (_: unknown, item: TaskQueueItem) =>
        item.account_name || (item.account_id ? `账号 ${item.account_id}` : "-"),
    },
    {
      title: "目标群组",
      width: 160,
      ellipsis: true,
      render: (_: unknown, item: TaskQueueItem) =>
        item.group_name || (item.group_id ? `群组 ${item.group_id}` : "-"),
    },
    {
      title: "状态",
      dataIndex: "status",
      width: 100,
      render: (value: string) => {
        const item = statusLabels[value] ?? { text: value, color: "default" };
        return <Tag color={item.color}>{item.text}</Tag>;
      },
    },
    {
      title: "可执行时间",
      dataIndex: "available_at",
      width: 150,
      render: (value: string) => dayjs(value).format("MM-DD HH:mm:ss"),
    },
    {
      title: "尝试次数",
      width: 90,
      render: (_: unknown, item: TaskQueueItem) => `${item.attempts}/${item.max_attempts}`,
    },
    {
      title: "错误信息",
      dataIndex: "last_error",
      render: (value?: string | null) =>
        value ? <Typography.Text ellipsis={{ tooltip: value }}>{value}</Typography.Text> : "-",
    },
    {
      title: "操作",
      width: 130,
      fixed: "right" as const,
      render: (_: unknown, item: TaskQueueItem) => {
        const canCancel = item.status === "pending" || item.status === "delayed";
        const canRetry = item.status === "failed" || item.status === "cancelled";
        if (!canCancel && !canRetry) {
          return "-";
        }
        return (
          <Space size="small">
            {canCancel && (
              <Popconfirm
                title="确认取消这条排队任务？"
                onConfirm={() => cancelMut.mutate(item.id)}
              >
                <Button type="link" size="small" danger loading={cancelMut.isPending}>
                  取消
                </Button>
              </Popconfirm>
            )}
            {canRetry && (
              <Button
                type="link"
                size="small"
                loading={retryMut.isPending}
                onClick={() => retryMut.mutate(item.id)}
              >
                重试
              </Button>
            )}
          </Space>
        );
      },
    },
  ];

  return (
    <div>
      <PageHeader
        title="任务队列"
        subtitle="同一账号按入队顺序串行执行，支持按状态筛选、重试或取消待发队列。"
      />
      <Space style={{ marginBottom: 16 }} wrap>
        <Select
          allowClear
          placeholder="按状态筛选"
          style={{ width: 160 }}
          options={statusOptions}
          value={statusFilter}
          onChange={(val) => {
            setStatusFilter(val);
            setPage(1);
          }}
        />
        <Button icon={<ReloadOutlined />} loading={isFetching} onClick={() => void refetch()}>
          刷新
        </Button>
      </Space>
      <Table
        rowKey="id"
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
          },
        }}
        scroll={{ x: 1180 }}
      />
    </div>
  );
}
