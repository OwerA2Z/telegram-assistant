import { useState } from "react";
import { PageHeader } from "../components/PageHeader";
import { Button, Popconfirm, Select, Space, Table, Tag, Tooltip, Typography, message } from "antd";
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
  pending: { text: "排队等待", color: "blue" },
  delayed: { text: "延时等待", color: "orange" },
  running: { text: "正在发送", color: "processing" },
  completed: { text: "发送成功", color: "green" },
  failed: { text: "发送失败", color: "red" },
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
    { title: "排队编号", dataIndex: "id", width: 92 },
    {
      title: "任务来源",
      width: 155,
      render: (_: unknown, item: TaskQueueItem) =>
        item.is_managed ? (
          <Tag color="geekblue">
            任务集合：{item.task_set_name || `#${item.managed_task_set_id}`}
          </Tag>
        ) : (
          <Tag>单独任务</Tag>
        ),
    },
    { title: "任务名称", dataIndex: "task_name", width: 180, ellipsis: true },
    {
      title: "发送账号",
      width: 150,
      render: (_: unknown, item: TaskQueueItem) =>
        item.account_name || (item.account_id ? `账号 #${item.account_id}` : "-"),
    },
    {
      title: "目标群组",
      width: 160,
      ellipsis: true,
      render: (_: unknown, item: TaskQueueItem) =>
        item.group_name || (item.group_id ? `群组 #${item.group_id}` : "-"),
    },
    {
      title: "排队状态",
      dataIndex: "status",
      width: 155,
      render: (value: string, item: TaskQueueItem) => {
        const isWaitingPlaybook =
          (value === "pending" || value === "delayed") && Boolean(item.waiting_for_playbook);
        if (isWaitingPlaybook) {
          const tip =
            item.waiting_reason ||
            (item.lock_playbook_name
              ? `等待协同剧本「${item.lock_playbook_name}」完成`
              : "等待协同剧本执行完成");
          return (
            <div>
              <Tooltip title={tip}>
                <Tag color="purple">等待剧本完成</Tag>
              </Tooltip>
              {item.lock_playbook_name && (
                <Typography.Text
                  type="secondary"
                  ellipsis={{ tooltip: item.lock_playbook_name }}
                  style={{ display: "block", fontSize: 12, maxWidth: 135, marginTop: 2 }}
                >
                  {item.lock_playbook_name}
                </Typography.Text>
              )}
            </div>
          );
        }
        const meta = statusLabels[value] ?? { text: value, color: "default" };
        return <Tag color={meta.color}>{meta.text}</Tag>;
      },
    },
    {
      title: "预计发送时间",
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
      title: "状态说明 / 失败原因",
      dataIndex: "last_error",
      render: (value: string | null | undefined, item: TaskQueueItem) => {
        if (value) {
          return <Typography.Text ellipsis={{ tooltip: value }}>{value}</Typography.Text>;
        }
        if (item.waiting_for_playbook && item.waiting_reason) {
          return (
            <Typography.Text type="secondary" ellipsis={{ tooltip: item.waiting_reason }}>
              {item.waiting_reason}
            </Typography.Text>
          );
        }
        return "-";
      },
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
        subtitle="同一账号按顺序逐条发送；协同剧本优先独占执行，期间触发的单定时任务将自动排队等待，待剧本结束后按序发送。"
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
        scroll={{ x: 1260 }}
      />
    </div>
  );
}
