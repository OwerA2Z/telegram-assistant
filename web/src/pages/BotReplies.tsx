import { useState } from "react";
import {
  Alert, Button, Table, Tag, Space, Modal, Form, Input, Select, InputNumber, Popconfirm, Switch,
} from "antd";
import { PlusOutlined } from "@ant-design/icons";
import { useQuery, useMutation, useQueryClient } from "@tanstack/react-query";
import {
  fetchBotReplies, createBotReply, updateBotReply, deleteBotReply, type BotReplyRule,
} from "../api/botReplies";

export function BotReplies() {
  const [open, setOpen] = useState(false);
  const [editRecord, setEditRecord] = useState<BotReplyRule | null>(null);
  const [form] = Form.useForm();
  const qc = useQueryClient();

  const { data, isLoading } = useQuery({
    queryKey: ["botReplies"],
    queryFn: () => fetchBotReplies(0, 100),
  });

  const createMut = useMutation({
    mutationFn: (vals: Record<string, unknown>) => createBotReply(vals),
    onSuccess: () => {
      qc.invalidateQueries({ queryKey: ["botReplies"] });
      setOpen(false); form.resetFields();
    },
  });

  const updateMut = useMutation({
    mutationFn: ({ id, ...vals }: { id: number } & Record<string, unknown>) =>
      updateBotReply(id, vals),
    onSuccess: () => {
      qc.invalidateQueries({ queryKey: ["botReplies"] });
      setOpen(false); setEditRecord(null); form.resetFields();
    },
  });

  const deleteMut = useMutation({
    mutationFn: (id: number) => deleteBotReply(id),
    onSuccess: () => qc.invalidateQueries({ queryKey: ["botReplies"] }),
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
    { title: "名称", dataIndex: "name", width: 120 },
    { title: "关键词", dataIndex: "keyword", width: 150 },
    {
      title: "匹配方式", dataIndex: "match_type", width: 100,
      render: (v: string) => <Tag>{v}</Tag>,
    },
    { title: "回复内容", dataIndex: "reply_text", width: 200, ellipsis: true },
    {
      title: "作用域", dataIndex: "chat_type", width: 80,
      render: (v: string) => <Tag color={v === "both" ? "blue" : v === "group" ? "green" : "orange"}>{v}</Tag>,
    },
    { title: "优先级", dataIndex: "priority", width: 70 },
    {
      title: "启用", dataIndex: "is_active", width: 70,
      render: (v: boolean) => <Tag color={v ? "green" : "red"}>{v ? "是" : "否"}</Tag>,
    },
    {
      title: "操作",
      key: "actions",
      render: (_: unknown, record: BotReplyRule) => (
        <Space>
          <Button size="small" onClick={() => {
            setEditRecord(record);
            form.setFieldsValue(record);
            setOpen(true);
          }}>编辑</Button>
          <Popconfirm title="确认删除?" onConfirm={() => deleteMut.mutate(record.id)}>
            <Button size="small" danger>删除</Button>
          </Popconfirm>
        </Space>
      ),
    },
  ];

  return (
    <div>
      <h2>Bot 回复规则</h2>
      <Alert
        type="info"
        showIcon
        style={{ marginBottom: 16 }}
        message="回复规则按后台用户隔离生效。当前后台用户名下的所有活跃 Bot 账号都会加载这套规则；群聊按群组归属隔离，私聊按收到消息的那个 Bot 账号归属隔离。"
      />
      <Button type="primary" icon={<PlusOutlined />} onClick={() => {
        setEditRecord(null);
        form.resetFields();
        form.setFieldsValue({ match_type: "contains", chat_type: "both", priority: 0, is_active: true });
        setOpen(true);
      }} style={{ marginBottom: 16 }}>
        添加规则
      </Button>
      <Table rowKey="id" columns={columns} dataSource={data?.items ?? []} loading={isLoading} pagination={false} />

      <Modal
        title={editRecord ? "编辑规则" : "添加规则"}
        open={open}
        onCancel={() => { setOpen(false); setEditRecord(null); }}
        onOk={() => form.submit()}
        confirmLoading={createMut.isPending || updateMut.isPending}
      >
        <Form form={form} layout="vertical" onFinish={onFinish}>
          <Form.Item name="name" label="规则名称">
            <Input />
          </Form.Item>
          <Form.Item name="keyword" label="关键词" rules={[{ required: true, message: "请输入关键词" }]}>
            <Input placeholder="如: 你好" />
          </Form.Item>
          <Form.Item name="match_type" label="匹配方式">
            <Select options={[
              { label: "精确匹配 (exact)", value: "exact" },
              { label: "包含匹配 (contains)", value: "contains" },
              { label: "正则匹配 (regex)", value: "regex" },
            ]} />
          </Form.Item>
          <Form.Item name="reply_text" label="回复内容" rules={[{ required: true, message: "请输入回复内容" }]}>
            <Input.TextArea rows={3} />
          </Form.Item>
          <Form.Item name="chat_type" label="作用范围">
            <Select options={[
              { label: "群聊", value: "group" },
              { label: "私聊", value: "private" },
              { label: "全部", value: "both" },
            ]} />
          </Form.Item>
          <Form.Item name="priority" label="优先级">
            <InputNumber style={{ width: "100%" }} placeholder="数字越大越优先" />
          </Form.Item>
          <Form.Item name="is_active" label="启用" valuePropName="checked">
            <Switch />
          </Form.Item>
        </Form>
      </Modal>
    </div>
  );
}
