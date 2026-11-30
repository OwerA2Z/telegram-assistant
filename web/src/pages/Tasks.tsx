import { type Key, useState } from "react";
import {
  Button,
  Table,
  Tag,
  Space,
  Modal,
  Form,
  Input,
  Select,
  InputNumber,
  Popconfirm,
  DatePicker,
  Switch,
  Collapse,
  message,
  Card,
} from "antd";
import { DeleteOutlined, PlusOutlined } from "@ant-design/icons";
import { useQuery, useMutation, useQueryClient } from "@tanstack/react-query";
import {
  fetchTasks,
  createTask,
  updateTask,
  deleteTask,
  batchDeleteTasks,
  pauseTask,
  resumeTask,
  runTaskNow,
  testSendTask,
  type Task,
  type TaskMessageItem,
} from "../api/tasks";
import { fetchAccounts, type Account } from "../api/accounts";
import { fetchGroups, type Group } from "../api/groups";
import dayjs, { type Dayjs } from "dayjs";

type TaskFormValues = {
  name: string;
  trigger_type: "interval" | "cron" | "date";
  interval_seconds?: number;
  cron_hour?: number;
  cron_minute?: number;
  run_date?: Dayjs;
  messages: TaskMessageItem[];
  account_id: number;
  group_id: number;
  random_delay_min?: number;
  random_delay_max?: number;
  start_time?: Dayjs;
  end_time?: Dayjs;
  max_retries?: number;
  is_active?: boolean;
};

function buildTriggerConfig(values: TaskFormValues) {
  if (values.trigger_type === "interval") {
    return JSON.stringify({ seconds: values.interval_seconds ?? 3600 });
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
  let config: Record<string, unknown> = {};
  try {
    config = task.trigger_config ? JSON.parse(task.trigger_config) : {};
  } catch {
    config = {};
  }

  return {
    interval_seconds: typeof config.seconds === "number" ? config.seconds : 3600,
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
  const [open, setOpen] = useState(false);
  const [editRecord, setEditRecord] = useState<Task | null>(null);
  const [selectedRowKeys, setSelectedRowKeys] = useState<Key[]>([]);
  const [form] = Form.useForm<TaskFormValues>();
  const qc = useQueryClient();

  const { data, isLoading } = useQuery({
    queryKey: ["tasks"],
    queryFn: () => fetchTasks(0, 100),
  });
  const { data: accountsData } = useQuery({
    queryKey: ["accounts", "senders"],
    queryFn: () => fetchAccounts(0, 100),
  });
  const { data: groupsData } = useQuery({
    queryKey: ["groups", "targets"],
    queryFn: () => fetchGroups(0, 100),
  });

  const accounts = (accountsData?.items ?? []).filter(
    (account: Account) => account.status === "active"
  );
  const groups = (groupsData?.items ?? []).filter((group: Group) => group.is_active);

  const createMut = useMutation({
    mutationFn: (vals: Record<string, unknown>) => createTask(vals),
    onSuccess: () => {
      qc.invalidateQueries({ queryKey: ["tasks"] });
      setOpen(false);
      form.resetFields();
    },
  });

  const updateMut = useMutation({
    mutationFn: ({ id, ...vals }: { id: number } & Record<string, unknown>) =>
      updateTask(id, vals),
    onSuccess: () => {
      qc.invalidateQueries({ queryKey: ["tasks"] });
      setOpen(false);
      setEditRecord(null);
      form.resetFields();
    },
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
  });

  const resumeMut = useMutation({
    mutationFn: (id: number) => resumeTask(id),
    onSuccess: () => qc.invalidateQueries({ queryKey: ["tasks"] }),
  });

  const runNowMut = useMutation({
    mutationFn: (id: number) => runTaskNow(id),
    onSuccess: (result) => {
      message.success(result.message);
      qc.invalidateQueries({ queryKey: ["tasks"] });
      qc.invalidateQueries({ queryKey: ["logs"] });
    },
  });

  const testSendMut = useMutation({
    mutationFn: (payload: {
      account_id: number;
      group_id: number;
      messages: TaskMessageItem[];
      max_retries: number;
    }) => testSendTask(payload),
    onSuccess: (result) => {
      message[result.success ? "success" : "warning"](result.message);
      qc.invalidateQueries({ queryKey: ["logs"] });
    },
  });

  const buildPayload = (vals: TaskFormValues) => ({
    name: vals.name,
    trigger_type: vals.trigger_type,
    trigger_config: buildTriggerConfig(vals),
    message_content: vals.messages[0]?.content ?? "",
    messages: vals.messages,
    account_id: vals.account_id,
    group_id: vals.group_id,
    send_strategy: "fixed",
    random_delay_min: vals.random_delay_min ?? 1,
    random_delay_max: vals.random_delay_max ?? 10,
    start_time: vals.start_time ? vals.start_time.toISOString() : null,
    end_time: vals.end_time ? vals.end_time.toISOString() : null,
    max_retries: vals.max_retries ?? 3,
    is_active: vals.is_active ?? true,
  });

  const onFinish = (vals: TaskFormValues) => {
    const payload = buildPayload(vals);
    if (editRecord) {
      updateMut.mutate({ id: editRecord.id, ...payload });
    } else {
      createMut.mutate(payload);
    }
  };

  const handleTestSend = async () => {
    const values = await form.validateFields();
    testSendMut.mutate({
      account_id: values.account_id,
      group_id: values.group_id,
      messages: values.messages,
      max_retries: values.max_retries ?? 1,
    });
  };

  const openCreateModal = () => {
    setEditRecord(null);
    form.resetFields();
    form.setFieldsValue({
      trigger_type: "interval",
      interval_seconds: 3600,
      messages: [
        {
          content: "",
          delay_after_min: 0,
          delay_after_max: 0,
        },
      ],
      random_delay_min: 1,
      random_delay_max: 600,
      max_retries: 3,
      is_active: true,
    });
    setOpen(true);
  };

  const openEditModal = (record: Task) => {
    setEditRecord(record);
    form.setFieldsValue({
      name: record.name,
      trigger_type: record.trigger_type as TaskFormValues["trigger_type"],
      ...extractTriggerFields(record),
      messages: normalizeMessages(record),
      account_id: record.account_id,
      group_id: record.group_id,
      random_delay_min: record.random_delay_min,
      random_delay_max: record.random_delay_max,
      start_time: record.start_time ? dayjs(record.start_time) : undefined,
      end_time: record.end_time ? dayjs(record.end_time) : undefined,
      max_retries: record.max_retries,
      is_active: record.is_active,
    });
    setOpen(true);
  };

  const statusColor: Record<string, string> = {
    active: "green",
    paused: "orange",
    completed: "blue",
    failed: "red",
  };

  const accountNameMap = new Map(
    (accountsData?.items ?? []).map((account: Account) => [
      account.id,
      account.name || account.phone || `账号 ${account.id}`,
    ])
  );
  const groupNameMap = new Map(
    (groupsData?.items ?? []).map((group: Group) => [
      group.id,
      group.name || `群组 ${group.id}`,
    ])
  );

  const columns = [
    { title: "ID", dataIndex: "id", width: 60 },
    { title: "名称", dataIndex: "name", width: 160 },
    {
      title: "消息数",
      dataIndex: "message_count",
      width: 80,
    },
    {
      title: "发送账号",
      dataIndex: "account_id",
      width: 150,
      render: (value?: number) =>
        value ? accountNameMap.get(value) ?? `账号 ${value}` : "-",
    },
    {
      title: "目标群组",
      dataIndex: "group_id",
      width: 160,
      render: (value?: number) =>
        value ? groupNameMap.get(value) ?? `群组 ${value}` : "-",
    },
    {
      title: "执行周期",
      width: 100,
      render: (_: unknown, record: Task) => <Tag>{record.trigger_type}</Tag>,
    },
    {
      title: "下次发送窗口",
      width: 220,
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
      width: 80,
      render: (value: string) => <Tag color={statusColor[value] ?? "default"}>{value}</Tag>,
    },
    {
      title: "上次运行",
      dataIndex: "last_run_at",
      width: 160,
      render: (value: string) => (value ? dayjs(value).format("MM-DD HH:mm:ss") : "-"),
    },
    {
      title: "操作",
      key: "actions",
      render: (_: unknown, record: Task) => (
        <Space wrap>
          <Button size="small" onClick={() => runNowMut.mutate(record.id)}>
            立即执行
          </Button>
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
        </Space>
      ),
    },
  ];

  const triggerType = Form.useWatch("trigger_type", form);
  const selectedIds = selectedRowKeys.map((key) => Number(key));

  return (
    <div>
      <h2>任务管理</h2>
      <div style={{ marginBottom: 12, color: "#666" }}>
        一个任务可配置多条消息。每次任务触发后，会先等待任务级随机延迟，再按消息顺序全部发完；每条消息发完后，再按该消息配置的间隔等待下一条。
      </div>
      <Space style={{ marginBottom: 16 }} wrap>
        <Button type="primary" icon={<PlusOutlined />} onClick={openCreateModal}>
          创建任务
        </Button>
        <Popconfirm
          title={`确认删除选中的 ${selectedIds.length} 个任务？`}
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
        pagination={false}
        scroll={{ x: 1400 }}
      />

      <Modal
        title={editRecord ? "编辑任务" : "创建任务"}
        open={open}
        onCancel={() => {
          setOpen(false);
          setEditRecord(null);
        }}
        width={860}
        footer={[
          <Button key="cancel" onClick={() => setOpen(false)}>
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
          <Form.Item name="name" label="任务名称" rules={[{ required: true, message: "请输入任务名称" }]}>
            <Input />
          </Form.Item>
          <Form.Item name="account_id" label="发送账号" rules={[{ required: true, message: "请选择发送账号" }]}>
            <Select
              placeholder="选择已登录账号"
              options={accounts.map((account: Account) => ({
                label: `${account.name || `账号 ${account.id}`}${account.phone ? ` (${account.phone})` : ""}`,
                value: account.id,
              }))}
            />
          </Form.Item>
          <Form.Item name="group_id" label="目标群组" rules={[{ required: true, message: "请选择目标群组" }]}>
            <Select
              placeholder="选择已配置群组"
              options={groups.map((group: Group) => ({
                label: `${group.name}${group.can_send ? "" : "（待校验）"}`,
                value: group.id,
              }))}
            />
          </Form.Item>
          <Form.Item name="trigger_type" label="执行周期" rules={[{ required: true, message: "请选择执行周期" }]}>
            <Select
              options={[
                { label: "Interval (间隔)", value: "interval" },
                { label: "Cron (定时)", value: "cron" },
                { label: "Date (一次性)", value: "date" },
              ]}
            />
          </Form.Item>

          {triggerType === "interval" && (
            <Form.Item
              name="interval_seconds"
              label="每隔多少秒执行"
              rules={[{ required: true, message: "请输入间隔秒数" }]}
            >
              <InputNumber min={1} style={{ width: "100%" }} />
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
                  <span style={{ fontWeight: 600 }}>消息列表</span>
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
                      <Input.TextArea rows={4} placeholder="这里填写第几条消息的内容" />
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
                    <div style={{ color: "#666", fontSize: 12 }}>
                      这一组间隔会在当前消息发送成功或失败后，到下一条消息开始前生效；最后一条消息后的间隔会被忽略。
                    </div>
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
                label: "高级设置",
                children: (
                  <>
                    <div style={{ marginBottom: 12, color: "#666", fontSize: 12 }}>
                      任务级随机延迟作用在整组消息开始发送之前，因此任务列表里会显示“下次发送窗口”，而不是单个精确时间点。
                    </div>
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
                    <Form.Item name="is_active" label="创建后立即启用" valuePropName="checked">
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
