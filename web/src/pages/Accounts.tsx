import { useState } from "react";
import { useNavigate } from "react-router-dom";
import {
  Alert,
  Button,
  Form,
  Input,
  Modal,
  Popconfirm,
  Select,
  Space,
  Table,
  Tag,
  message,
} from "antd";
import { PlusOutlined } from "@ant-design/icons";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import {
  checkStatus,
  createAccount,
  deleteAccount,
  fetchAccounts,
  sendCode,
  updateAccountProfile,
  updateAccountSecrets,
  verifyCode,
  type Account,
} from "../api/accounts";

type AccountFormValues = {
  account_type: "user" | "bot";
  name?: string;
  phone?: string;
  api_id?: number;
  api_hash?: string;
  bot_token?: string;
};

export function Accounts() {
  const navigate = useNavigate();
  const [createOpen, setCreateOpen] = useState(false);
  const [profileOpen, setProfileOpen] = useState(false);
  const [secretOpen, setSecretOpen] = useState(false);
  const [selectedAccount, setSelectedAccount] = useState<Account | null>(null);
  const [createType, setCreateType] = useState<"user" | "bot">("user");
  const [codeModal, setCodeModal] = useState<{ id: number; phone?: string } | null>(null);
  const [createForm] = Form.useForm<AccountFormValues>();
  const [profileForm] = Form.useForm<Pick<AccountFormValues, "name" | "phone">>();
  const [secretForm] = Form.useForm<AccountFormValues>();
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
      setCreateOpen(false);
      createForm.resetFields();
    },
  });

  const updateProfileMut = useMutation({
    mutationFn: ({ id, ...vals }: { id: number } & Record<string, unknown>) =>
      updateAccountProfile(id, vals),
    onSuccess: () => {
      qc.invalidateQueries({ queryKey: ["accounts"] });
      setProfileOpen(false);
      setSelectedAccount(null);
      profileForm.resetFields();
    },
  });

  const updateSecretMut = useMutation({
    mutationFn: ({ id, ...vals }: { id: number } & Record<string, unknown>) =>
      updateAccountSecrets(id, vals),
    onSuccess: () => {
      qc.invalidateQueries({ queryKey: ["accounts"] });
      setSecretOpen(false);
      setSelectedAccount(null);
      secretForm.resetFields();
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
    onSuccess: (result) => {
      if (result?.need_2fa) {
        message.warning("需要两步验证密码");
        return;
      }
      message.success("登录成功");
      setCodeModal(null);
      codeForm.resetFields();
      qc.invalidateQueries({ queryKey: ["accounts"] });
    },
  });

  const checkStatusMut = useMutation({
    mutationFn: (id: number) => checkStatus(id),
    onSuccess: () => {
      message.success("状态已刷新");
      qc.invalidateQueries({ queryKey: ["accounts"] });
    },
  });

  const openCreateModal = (accountType: "user" | "bot") => {
    setCreateType(accountType);
    createForm.resetFields();
    createForm.setFieldsValue({ account_type: accountType });
    setCreateOpen(true);
  };

  const openProfileModal = (account: Account) => {
    setSelectedAccount(account);
    profileForm.resetFields();
    profileForm.setFieldsValue({
      name: account.name,
      phone: account.phone,
    });
    setProfileOpen(true);
  };

  const openSecretModal = (account: Account) => {
    setSelectedAccount(account);
    secretForm.resetFields();
    secretForm.setFieldsValue({
      account_type: account.account_type as "user" | "bot",
      api_id: account.api_id,
      api_hash: undefined,
      bot_token: undefined,
    });
    setSecretOpen(true);
  };

  const currentSecretType = selectedAccount
    ? (selectedAccount.account_type as "user" | "bot")
    : createType;

  const onCreateFinish = (vals: AccountFormValues) => {
    const payload: Record<string, unknown> = {
      account_type: vals.account_type,
      name: vals.name ?? "",
    };

    if (vals.account_type === "user") {
      payload.phone = vals.phone ?? "";
      payload.api_id = vals.api_id ?? 0;
      if ((vals.api_hash ?? "").trim()) {
        payload.api_hash = vals.api_hash?.trim();
      }
    } else if ((vals.bot_token ?? "").trim()) {
      payload.bot_token = vals.bot_token?.trim();
    }

    if (vals.account_type === "bot" && !payload.bot_token) {
      message.warning("请输入 Bot Token");
      return;
    }
    createMut.mutate(payload);
  };

  const onProfileFinish = (vals: Pick<AccountFormValues, "name" | "phone">) => {
    if (!selectedAccount) return;
    const payload: Record<string, unknown> = {
      name: vals.name ?? "",
    };
    if (selectedAccount.account_type === "user") {
      payload.phone = vals.phone ?? "";
    }
    updateProfileMut.mutate({ id: selectedAccount.id, ...payload });
  };

  const onSecretFinish = (vals: AccountFormValues) => {
    if (!selectedAccount) return;
    const payload: Record<string, unknown> = {};
    if (selectedAccount.account_type === "user") {
      payload.api_id = vals.api_id ?? 0;
      if ((vals.api_hash ?? "").trim()) {
        payload.api_hash = vals.api_hash?.trim();
      }
    } else if ((vals.bot_token ?? "").trim()) {
      payload.bot_token = vals.bot_token?.trim();
    }
    if (Object.keys(payload).length === 0) {
      message.warning(selectedAccount.account_type === "user" ? "请至少更新 API 配置" : "请输入 Bot Token");
      return;
    }
    updateSecretMut.mutate({ id: selectedAccount.id, ...payload });
  };

  const statusColor: Record<string, string> = {
    active: "green",
    logged_out: "red",
    banned: "red",
    pending_code: "orange",
  };

  const typeColor: Record<string, string> = {
    user: "blue",
    bot: "purple",
  };

  const columns = [
    { title: "ID", dataIndex: "id", width: 60 },
    {
      title: "类型",
      dataIndex: "account_type",
      width: 90,
      render: (value: string) => (
        <Tag color={typeColor[value] ?? "default"}>{value === "bot" ? "Bot" : "用户"}</Tag>
      ),
    },
    { title: "名称", dataIndex: "name", width: 140 },
    {
      title: "手机号 / Bot",
      width: 180,
      render: (_: unknown, record: Account) =>
        record.account_type === "user"
          ? (record.phone || "-")
          : "数据库托管 Token",
    },
    {
      title: "API ID",
      dataIndex: "api_id",
      width: 100,
      render: (value: number, record: Account) => (record.account_type === "user" ? value || "-" : "-"),
    },
    {
      title: "密钥状态",
      width: 120,
      render: (_: unknown, record: Account) => (
        <Tag color={record.account_type === "user" ? (record.api_hash_configured ? "green" : "red") : (record.bot_token_configured ? "green" : "red")}>
          {record.account_type === "user"
            ? (record.api_hash_configured ? "API HASH 已配置" : "API HASH 未配置")
            : (record.bot_token_configured ? "Bot Token 已配置" : "Bot Token 未配置")}
        </Tag>
      ),
    },
    {
      title: "状态",
      dataIndex: "status",
      width: 100,
      render: (value: string) => <Tag color={statusColor[value] ?? "default"}>{value}</Tag>,
    },
    {
      title: "操作",
      key: "actions",
      render: (_: unknown, record: Account) => (
        <Space wrap>
          <Button size="small" onClick={() => openProfileModal(record)}>
            编辑资料
          </Button>
          <Button size="small" onClick={() => openSecretModal(record)}>
            更新密钥
          </Button>
          <Button
            size="small"
            onClick={() =>
              navigate(`/account-secret-audit-logs?accountId=${record.id}`)
            }
          >
            审计日志
          </Button>
          {record.account_type === "user" ? (
            <>
              <Button
                size="small"
                onClick={() => {
                  setCodeModal({ id: record.id, phone: record.phone });
                  sendCodeMut.mutate(record.id);
                }}
              >
                登录
              </Button>
              <Button size="small" onClick={() => checkStatusMut.mutate(record.id)}>
                检测状态
              </Button>
            </>
          ) : (
            <Button size="small" onClick={() => message.info("Bot 密钥更新后会自动重载轮询")}>
              查看说明
            </Button>
          )}
          <Popconfirm title="确认删除?" onConfirm={() => deleteMut.mutate(record.id)}>
            <Button size="small" danger>
              删除
            </Button>
          </Popconfirm>
        </Space>
      ),
    },
  ];

  return (
    <div>
      <h2>账号管理</h2>
      <Alert
        type="info"
        showIcon
        style={{ marginBottom: 16 }}
        message="用户发送账号与 Bot 账号都保存在数据库里，并按后台用户隔离。用户账号用于 Telethon 发送；Bot 账号用于 Bot 发送与自动回复轮询。"
      />
      <Space style={{ marginBottom: 16 }} wrap>
        <Button type="primary" icon={<PlusOutlined />} onClick={() => openCreateModal("user")}>
          添加用户发送账号
        </Button>
        <Button icon={<PlusOutlined />} onClick={() => openCreateModal("bot")}>
          添加 Bot 账号
        </Button>
      </Space>
      <Table
        rowKey="id"
        columns={columns}
        dataSource={data?.items ?? []}
        loading={isLoading}
        pagination={false}
      />

      <Modal
        title={createType === "bot" ? "添加 Bot 账号" : "添加用户发送账号"}
        open={createOpen}
        onCancel={() => {
          setCreateOpen(false);
        }}
        onOk={() => createForm.submit()}
        confirmLoading={createMut.isPending}
      >
        <Form form={createForm} layout="vertical" onFinish={onCreateFinish}>
          <Form.Item name="account_type" label="账号类型">
            <Select
              disabled
              options={[
                { label: "用户发送账号", value: "user" },
                { label: "Bot 账号", value: "bot" },
              ]}
            />
          </Form.Item>
          <Form.Item name="name" label="名称">
            <Input placeholder="给账号起个便于识别的名称" />
          </Form.Item>

          {createType === "user" ? (
            <>
              <Form.Item
                name="phone"
                label="手机号"
                rules={[{ required: true, message: "请输入手机号" }]}
              >
                <Input placeholder="请输入 Telegram 用户手机号，例如 +8613800000000" />
              </Form.Item>
              <Form.Item
                name="api_id"
                label="API ID"
                rules={[{ required: true, message: "请输入 API ID" }]}
              >
                <Input placeholder="请输入 my.telegram.org/apps 里的 API ID" />
              </Form.Item>
              <Form.Item
                name="api_hash"
                label="API HASH"
                rules={[{ required: true, message: "请输入 API HASH" }]}
              >
                <Input.Password placeholder="请输入 my.telegram.org/apps 里的 API HASH" />
              </Form.Item>
              <div style={{ color: "rgba(0, 0, 0, 0.45)", fontSize: 12, marginTop: -8 }}>
                保存后会加密存入数据库，不会再通过接口回传明文。
              </div>
            </>
          ) : (
            <>
              <Form.Item
                name="bot_token"
                label="Bot Token"
                rules={[{ required: true, message: "请输入 Bot Token" }]}
              >
                <Input.Password placeholder="请输入 @BotFather 提供的 Bot Token" />
              </Form.Item>
              <div style={{ color: "rgba(0, 0, 0, 0.45)", fontSize: 12 }}>
                保存后会加密存入数据库，并自动启动该 Bot 的轮询。
              </div>
            </>
          )}
        </Form>
      </Modal>

      <Modal
        title={selectedAccount ? `编辑资料 - ${selectedAccount.name || `账号 ${selectedAccount.id}`}` : "编辑资料"}
        open={profileOpen}
        onCancel={() => {
          setProfileOpen(false);
          setSelectedAccount(null);
        }}
        onOk={() => profileForm.submit()}
        confirmLoading={updateProfileMut.isPending}
      >
        <Form form={profileForm} layout="vertical" onFinish={onProfileFinish}>
          <Form.Item name="name" label="名称">
            <Input placeholder="给账号起个便于识别的名称" />
          </Form.Item>
          {selectedAccount?.account_type === "user" && (
            <Form.Item
              name="phone"
              label="手机号"
              rules={[{ required: true, message: "请输入手机号" }]}
            >
              <Input placeholder="请输入 Telegram 用户手机号，例如 +8613800000000" />
            </Form.Item>
          )}
        </Form>
      </Modal>

      <Modal
        title={selectedAccount ? `更新密钥 - ${selectedAccount.name || `账号 ${selectedAccount.id}`}` : "更新密钥"}
        open={secretOpen}
        onCancel={() => {
          setSecretOpen(false);
          setSelectedAccount(null);
        }}
        onOk={() => secretForm.submit()}
        confirmLoading={updateSecretMut.isPending}
      >
        <Form form={secretForm} layout="vertical" onFinish={onSecretFinish}>
          {currentSecretType === "user" ? (
            <>
              <Form.Item
                name="api_id"
                label="API ID"
                rules={[{ required: true, message: "请输入 API ID" }]}
              >
                <Input placeholder="请输入 my.telegram.org/apps 里的 API ID" />
              </Form.Item>
              <Form.Item name="api_hash" label="API HASH">
                <Input.Password placeholder="留空表示保持当前 API HASH 不变" />
              </Form.Item>
              <div style={{ color: "rgba(0, 0, 0, 0.45)", fontSize: 12, marginTop: -8 }}>
                这里单独更新 Telegram API 凭据；留空的 API HASH 不会覆盖现有值。
              </div>
            </>
          ) : (
            <>
              <Form.Item name="bot_token" label="Bot Token">
                <Input.Password placeholder="留空表示保持当前 Bot Token 不变" />
              </Form.Item>
              <div style={{ color: "rgba(0, 0, 0, 0.45)", fontSize: 12 }}>
                这里单独更新 Bot Token；保存后系统会自动重载该后台用户的 Bot 轮询。
              </div>
            </>
          )}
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
