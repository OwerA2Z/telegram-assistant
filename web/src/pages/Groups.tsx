import { useState } from "react";
import { PageHeader } from "../components/PageHeader";
import {
  Button, Table, Tag, Space, Modal, Form, Input, InputNumber, Popconfirm, Switch, Select, message,
} from "antd";
import { PlusOutlined } from "@ant-design/icons";
import { useQuery, useMutation, useQueryClient } from "@tanstack/react-query";
import { fetchGroups, createGroup, updateGroup, deleteGroup, validateGroup, type Group } from "../api/groups";
import { fetchAccounts, type Account } from "../api/accounts";
import { testSendTask } from "../api/tasks";

export function Groups() {
  const [open, setOpen] = useState(false);
  const [editRecord, setEditRecord] = useState<Group | null>(null);
  const [validateTarget, setValidateTarget] = useState<Group | null>(null);
  const [testTarget, setTestTarget] = useState<Group | null>(null);
  const [form] = Form.useForm();
  const [validateForm] = Form.useForm();
  const [testForm] = Form.useForm();
  const qc = useQueryClient();

  const { data, isLoading } = useQuery({
    queryKey: ["groups"],
    queryFn: () => fetchGroups(0, 100),
  });
  const { data: accountsData } = useQuery({
    queryKey: ["accounts", "senders"],
    queryFn: () => fetchAccounts(0, 100),
  });

  const createMut = useMutation({
    mutationFn: (vals: Record<string, unknown>) => createGroup(vals),
    onSuccess: () => {
      qc.invalidateQueries({ queryKey: ["groups"] });
      setOpen(false);
      form.resetFields();
    },
  });

  const updateMut = useMutation({
    mutationFn: ({ id, ...vals }: { id: number } & Record<string, unknown>) =>
      updateGroup(id, vals),
    onSuccess: () => {
      qc.invalidateQueries({ queryKey: ["groups"] });
      setOpen(false);
      setEditRecord(null);
      form.resetFields();
    },
  });

  const deleteMut = useMutation({
    mutationFn: (id: number) => deleteGroup(id),
    onSuccess: () => qc.invalidateQueries({ queryKey: ["groups"] }),
  });
  const validateMut = useMutation({
    mutationFn: ({ groupId, accountId }: { groupId: number; accountId: number }) =>
      validateGroup(groupId, accountId),
    onSuccess: (result) => {
      message[result.can_send ? "success" : "warning"](result.message);
      qc.invalidateQueries({ queryKey: ["groups"] });
      setValidateTarget(null);
      validateForm.resetFields();
    },
  });
  const testSendMut = useMutation({
    mutationFn: (payload: {
      account_id: number;
      group_id: number;
      message_content: string;
      max_retries: number;
    }) => testSendTask(payload),
    onSuccess: (result) => {
      message[result.success ? "success" : "warning"](result.message);
      qc.invalidateQueries({ queryKey: ["logs"] });
      setTestTarget(null);
      testForm.resetFields();
    },
  });

  const onFinish = (vals: Record<string, unknown>) => {
    if (editRecord) {
      updateMut.mutate({ id: editRecord.id, ...vals });
    } else {
      createMut.mutate(vals);
    }
  };

  const columns = [
    { title: "ID", dataIndex: "id", width: 60 },
    { title: "名称", dataIndex: "name", width: 150 },
    { title: "Chat ID", dataIndex: "chat_id", width: 150 },
    { title: "Username", dataIndex: "username", width: 150 },
    {
      title: "可发消息", dataIndex: "can_send", width: 100,
      render: (v: boolean) => <Tag color={v ? "green" : "red"}>{v ? "是" : "否"}</Tag>,
    },
    {
      title: "活跃", dataIndex: "is_active", width: 80,
      render: (v: boolean) => <Tag color={v ? "green" : "red"}>{v ? "是" : "否"}</Tag>,
    },
    {
      title: "操作",
      key: "actions",
      render: (_: unknown, record: Group) => (
        <Space>
          <Button size="small" onClick={() => {
            setEditRecord(record);
            form.setFieldsValue(record);
            setOpen(true);
          }}>编辑</Button>
          <Button size="small" onClick={() => {
            setValidateTarget(record);
            validateForm.resetFields();
          }}>校验目标</Button>
          <Button size="small" onClick={() => {
            setTestTarget(record);
            testForm.resetFields();
          }}>测试消息</Button>
          <Popconfirm title="确认删除?" onConfirm={() => deleteMut.mutate(record.id)}>
            <Button size="small" danger>删除</Button>
          </Popconfirm>
        </Space>
      ),
    },
  ];

  return (
    <div>
      <PageHeader
        title="群组管理"
        subtitle="管理发送目标群组、频道与话题（Topic）配置，并支持群组可用性校验与测试发送。"
        extra={
          <Button
            type="primary"
            icon={<PlusOutlined />}
            onClick={() => {
              setEditRecord(null);
              form.resetFields();
              setOpen(true);
            }}
          >
            添加群组
          </Button>
        }
      />
      <Table rowKey="id" columns={columns} dataSource={data?.items ?? []} loading={isLoading} pagination={false} />

      <Modal
        title={editRecord ? "编辑群组" : "添加群组"}
        open={open}
        onCancel={() => { setOpen(false); setEditRecord(null); }}
        onOk={() => form.submit()}
        confirmLoading={createMut.isPending || updateMut.isPending}
      >
        <Form form={form} layout="vertical" onFinish={onFinish}>
          <Form.Item name="name" label="群组名称" rules={[{ required: true }]}>
            <Input />
          </Form.Item>
          <Form.Item name="chat_id" label="Chat ID">
            <InputNumber style={{ width: "100%" }} placeholder="如 -1001234567890" />
          </Form.Item>
          <Form.Item name="username" label="Username">
            <Input placeholder="如 @mygroup" />
          </Form.Item>
          <Form.Item name="invite_link" label="邀请链接 / 主题消息链接">
            <Input placeholder="普通群填 https://t.me/...；论坛主题可填具体主题消息链接" />
          </Form.Item>
          <Form.Item name="can_send" label="可发消息" valuePropName="checked" initialValue={true}>
            <Switch />
          </Form.Item>
        </Form>
      </Modal>

      <Modal
        title={validateTarget ? `校验发送目标 - ${validateTarget.name}` : "校验发送目标"}
        open={!!validateTarget}
        onCancel={() => setValidateTarget(null)}
        onOk={() => validateForm.submit()}
        confirmLoading={validateMut.isPending}
      >
        <Form
          form={validateForm}
          layout="vertical"
          onFinish={(vals: { account_id: number }) => {
            if (!validateTarget) return;
            validateMut.mutate({ groupId: validateTarget.id, accountId: vals.account_id });
          }}
        >
          <Form.Item
            name="account_id"
            label="使用哪个发送账号校验"
            rules={[{ required: true, message: "请选择发送账号" }]}
          >
            <Select
              placeholder="选择已登录的发送账号"
              options={(accountsData?.items ?? [])
                .filter((account: Account) => account.status === "active")
                .map((account: Account) => ({
                  label: `${account.name || `账号 ${account.id}`}${account.phone ? ` (${account.phone})` : ""}`,
                  value: account.id,
                }))}
            />
          </Form.Item>
          <div style={{ color: "#666", fontSize: 12 }}>
            这里只校验目标群是否可解析，真正的发言权限请再用“测试发送”确认。
          </div>
        </Form>
      </Modal>

      <Modal
        title={testTarget ? `测试发送消息 - ${testTarget.name}` : "测试发送消息"}
        open={!!testTarget}
        onCancel={() => setTestTarget(null)}
        onOk={() => testForm.submit()}
        confirmLoading={testSendMut.isPending}
      >
        <Form
          form={testForm}
          layout="vertical"
          onFinish={(vals: { account_id: number; message_content: string }) => {
            if (!testTarget) return;
            testSendMut.mutate({
              account_id: vals.account_id,
              group_id: testTarget.id,
              message_content: vals.message_content,
              max_retries: 1,
            });
          }}
        >
          <Form.Item
            name="account_id"
            label="使用哪个发送账号测试"
            rules={[{ required: true, message: "请选择发送账号" }]}
          >
            <Select
              placeholder="选择已登录的发送账号"
              options={(accountsData?.items ?? [])
                .filter((account: Account) => account.status === "active")
                .map((account: Account) => ({
                  label: `${account.name || `账号 ${account.id}`}${account.phone ? ` (${account.phone})` : ""}`,
                  value: account.id,
                }))}
            />
          </Form.Item>
          <Form.Item
            name="message_content"
            label="测试消息内容"
            rules={[{ required: true, message: "请输入测试消息内容" }]}
          >
            <Input.TextArea rows={4} placeholder="这里输入要发到该群组的测试消息" />
          </Form.Item>
        </Form>
      </Modal>
    </div>
  );
}
