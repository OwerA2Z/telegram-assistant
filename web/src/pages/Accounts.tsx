import { useState } from "react";
import {
  Button,
  Table,
  Tag,
  Space,
  Modal,
  Form,
  Input,
  message,
  Popconfirm,
  Alert,
} from "antd";
import { PlusOutlined } from "@ant-design/icons";
import { useQuery, useMutation, useQueryClient } from "@tanstack/react-query";
import {
  fetchAccounts,
  createAccount,
  updateAccount,
  deleteAccount,
  sendCode,
  verifyCode,
  checkStatus,
  type Account,
} from "../api/accounts";

export function Accounts() {
  const [open, setOpen] = useState(false);
  const [editAccount, setEditAccount] = useState<Account | null>(null);
  const [codeModal, setCodeModal] = useState<{ id: number; phone?: string } | null>(null);
  const [form] = Form.useForm();
  const [codeForm] = Form.useForm();
  const qc = useQueryClient();

  const { data, isLoading } = useQuery({
    queryKey: ["accounts"],
    queryFn: () => fetchAccounts(0, 100),
  });

  const createMut = useMutation({
    mutationFn: (vals: Record<string, unknown>) => createAccount(vals),
    onSuccess: () => {
      qc.invalidateQueries({ queryKey: ["accounts"] });
      setOpen(false);
      form.resetFields();
    },
  });

  const updateMut = useMutation({
    mutationFn: ({ id, ...vals }: { id: number } & Record<string, unknown>) =>
      updateAccount(id, vals),
    onSuccess: () => {
      qc.invalidateQueries({ queryKey: ["accounts"] });
      setOpen(false);
      setEditAccount(null);
      form.resetFields();
    },
  });

  const deleteMut = useMutation({
    mutationFn: (id: number) => deleteAccount(id),
    onSuccess: () => qc.invalidateQueries({ queryKey: ["accounts"] }),
  });

  const sendCodeMut = useMutation({
    mutationFn: (id: number) => sendCode(id),
    onSuccess: () => message.success("验证码已发送"),
  });

  const verifyMut = useMutation({
    mutationFn: ({ id, code, password }: { id: number; code: string; password?: string }) =>
      verifyCode(id, code, password),
    onSuccess: (data) => {
      if (data?.need_2fa) {
        message.warning("需要两步验证密码");
      } else {
        message.success("登录成功");
        setCodeModal(null);
        codeForm.resetFields();
        qc.invalidateQueries({ queryKey: ["accounts"] });
      }
    },
  });

  const checkStatusMut = useMutation({
    mutationFn: (id: number) => checkStatus(id),
    onSuccess: () => {
      message.success("状态已刷新");
      qc.invalidateQueries({ queryKey: ["accounts"] });
    },
  });

  const onFinish = (vals: Record<string, unknown>) => {
    // 一期账号页仅维护 Telegram 用户发送账号，api_id/api_hash 统一走后端环境变量。
    if (editAccount) {
      updateMut.mutate({ id: editAccount.id, ...vals });
    } else {
      createMut.mutate({ ...vals, account_type: "user" });
    }
  };

  const statusColor: Record<string, string> = {
    active: "green",
    logged_out: "red",
    banned: "red",
    pending_code: "orange",
  };

  const columns = [
    { title: "ID", dataIndex: "id", width: 60 },
    { title: "名称", dataIndex: "name", width: 120 },
    { title: "手机号", dataIndex: "phone", width: 140 },
    {
      title: "状态",
      dataIndex: "status",
      width: 100,
      render: (v: string) => <Tag color={statusColor[v] ?? "default"}>{v}</Tag>,
    },
    {
      title: "操作",
      key: "actions",
      render: (_: unknown, record: Account) => (
        <Space>
          <Button
            size="small"
            onClick={() => {
              setEditAccount(record);
              form.setFieldsValue(record);
              setOpen(true);
            }}
          >
            编辑
          </Button>
          {record.account_type === "user" && (
            <Button
              size="small"
              onClick={() => {
                setCodeModal({ id: record.id, phone: record.phone });
                sendCodeMut.mutate(record.id);
              }}
            >
              登录
            </Button>
          )}
          <Button
            size="small"
            onClick={() => checkStatusMut.mutate(record.id)}
          >
            检测状态
          </Button>
          <Popconfirm
            title="确认删除?"
            onConfirm={() => deleteMut.mutate(record.id)}
          >
            <Button size="small" danger>删除</Button>
          </Popconfirm>
        </Space>
      ),
    },
  ];

  return (
    <div>
      <h2>发送账号管理</h2>
      <Alert
        type="info"
        showIcon
        style={{ marginBottom: 16 }}
        message="仅支持维护 Telegram 用户发送账号，用于定时任务发送。"
      />
      <Button
        type="primary"
        icon={<PlusOutlined />}
        onClick={() => {
          setEditAccount(null);
          form.resetFields();
          setOpen(true);
        }}
        style={{ marginBottom: 16 }}
      >
        添加发送账号
      </Button>
      <Table
        rowKey="id"
        columns={columns}
        // 只展示真实可用的用户发送账号。
        dataSource={(data?.items ?? []).filter((item: Account) => item.account_type === "user")}
        loading={isLoading}
        pagination={false}
      />

      <Modal
        title={editAccount ? "编辑发送账号" : "添加发送账号"}
        open={open}
        onCancel={() => {
          setOpen(false);
          setEditAccount(null);
        }}
        onOk={() => form.submit()}
        confirmLoading={createMut.isPending || updateMut.isPending}
      >
        <Form form={form} layout="vertical" onFinish={onFinish}>
            <Form.Item name="name" label="名称">
              <Input placeholder="给发送账号起个便于识别的名称" />
            </Form.Item>
            <Form.Item name="phone" label="手机号" rules={[{ required: true, message: "请输入手机号" }]}>
              <Input placeholder="请输入 Telegram 用户手机号，例如 +8613800000000" />
            </Form.Item>
            <Form.Item>
              <div style={{ color: "rgba(0, 0, 0, 0.45)", fontSize: 12 }}>
                登录所需的 API 凭据由系统环境变量统一提供，这里只需维护发送账号名称和手机号。
              </div>
            </Form.Item>
          </Form>
      </Modal>

      <Modal
        title={codeModal?.phone ? `验证登录 - ${codeModal.phone}` : "验证登录"}
        open={!!codeModal}
        onCancel={() => setCodeModal(null)}
        onOk={() => codeForm.submit()}
        confirmLoading={verifyMut.isPending}
      >
        <Form
          form={codeForm}
          layout="vertical"
          onFinish={(vals) => {
            if (codeModal) {
              verifyMut.mutate({ id: codeModal.id, ...vals });
            }
          }}
        >
          <Form.Item name="code" label="验证码" rules={[{ required: true, message: "请输入验证码" }]}>
            <Input placeholder="12345" />
          </Form.Item>
          <Form.Item name="password" label="2FA 密码（如需要）">
            <Input.Password placeholder="可选" />
          </Form.Item>
        </Form>
      </Modal>
    </div>
  );
}
