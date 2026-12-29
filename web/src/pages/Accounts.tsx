import { useState } from "react";
import { PageHeader } from "../components/PageHeader";
import {
  Alert,
  Button,
  Form,
  Input,
  Modal,
  Popconfirm,
  Select,
  Space,
  Switch,
  Table,
  Tag,
  Tooltip,
  message,
} from "antd";
import { LockOutlined, PlusOutlined, UnlockOutlined } from "@ant-design/icons";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import dayjs from "dayjs";
import {
  checkStatus,
  createAccount,
  deleteAccount,
  fetchAccounts,
  forceReleaseAccountLock,
  sendCode,
  updateAccount,
  verifyCode,
  type Account,
} from "../api/accounts";
import {
  ACCOUNT_STATUS_LABELS,
  LOCK_HOLDER_TYPE_LABELS,
  getDisplayMeta,
} from "../utils/displayLabels";

type CustomVarRow = { key: string; value: string };

const ELEMENT_OPTIONS = ["金", "木", "水", "火", "土"] as const;
const ELEMENT_OPTION_SET = new Set<string>(ELEMENT_OPTIONS);
const ELEMENT_TAG_COLORS: Record<string, string> = {
  金: "gold",
  木: "green",
  水: "blue",
  火: "volcano",
  土: "orange",
};

function parseElementsValue(raw?: string): {
  known: string[];
  unknown: string[];
  all: string[];
} {
  if (!raw || !raw.trim()) {
    return { known: [], unknown: [], all: [] };
  }
  const seen = new Set<string>();
  const known: string[] = [];
  const unknown: string[] = [];
  const all: string[] = [];
  for (const part of raw.split(/[,，、/\s;；|]+/)) {
    const cleaned = part.trim();
    if (!cleaned || seen.has(cleaned)) continue;
    seen.add(cleaned);
    all.push(cleaned);
    if (ELEMENT_OPTION_SET.has(cleaned)) {
      known.push(cleaned);
    } else {
      unknown.push(cleaned);
    }
  }
  return { known, unknown, all };
}

function normalizeUsernameInput(raw?: string): string | null {
  const cleaned = (raw ?? "").trim().replace(/^@+/, "").trim();
  return cleaned ? cleaned : null;
}

type AccountFormValues = {
  name: string;
  username?: string;
  phone: string;
  tags?: string[];
  elements?: string[];
  custom_vars_list?: CustomVarRow[];
  is_active?: boolean;
};

export function Accounts() {
  const [open, setOpen] = useState(false);
  const [editAccount, setEditAccount] = useState<Account | null>(null);
  const [preservedUnknownElements, setPreservedUnknownElements] = useState<string[]>([]);
  const [codeModal, setCodeModal] = useState<{ id: number; phone?: string } | null>(null);
  const [form] = Form.useForm<AccountFormValues>();
  const [codeForm] = Form.useForm();
  const qc = useQueryClient();

  const { data, isLoading } = useQuery({
    queryKey: ["accounts"],
    queryFn: () => fetchAccounts(0, 100),
    refetchInterval: open || Boolean(codeModal) ? false : 5000,
  });

  const createMut = useMutation({
    mutationFn: (vals: Record<string, unknown>) => createAccount(vals),
    onSuccess: () => {
      message.success("账号创建成功");
      qc.invalidateQueries({ queryKey: ["accounts"] });
      setOpen(false);
      setPreservedUnknownElements([]);
      form.resetFields();
    },
    onError: (err: Error) => message.error(err.message || "创建账号失败"),
  });

  const updateMut = useMutation({
    mutationFn: ({ id, ...vals }: { id: number } & Record<string, unknown>) =>
      updateAccount(id, vals),
    onSuccess: () => {
      message.success("账号更新成功");
      qc.invalidateQueries({ queryKey: ["accounts"] });
      setOpen(false);
      setEditAccount(null);
      setPreservedUnknownElements([]);
      form.resetFields();
    },
    onError: (err: Error) => message.error(err.message || "更新账号失败"),
  });

  const deleteMut = useMutation({
    mutationFn: (id: number) => deleteAccount(id),
    onSuccess: () => {
      message.success("账号已删除");
      qc.invalidateQueries({ queryKey: ["accounts"] });
    },
    onError: (err: Error) => message.error(err.message || "删除账号失败"),
  });

  const releaseLockMut = useMutation({
    mutationFn: (accountId: number) => forceReleaseAccountLock(accountId),
    onSuccess: (res) => {
      message.success(res.message || "已强制释放互斥锁");
      qc.invalidateQueries({ queryKey: ["accounts"] });
    },
    onError: (err: Error) => message.error(err.message || "强制解锁失败"),
  });

  const sendCodeMut = useMutation({
    mutationFn: (id: number) => sendCode(id),
    onSuccess: () => message.success("验证码已发送"),
    onError: (err: Error) => message.error(err.message || "发送验证码失败"),
  });

  const verifyMut = useMutation({
    mutationFn: ({ id, code, password }: { id: number; code: string; password?: string }) =>
      verifyCode(id, code, password),
    onSuccess: (res) => {
      if (res?.need_2fa) {
        message.warning("需要两步验证密码");
      } else {
        message.success("登录成功");
        setCodeModal(null);
        codeForm.resetFields();
        qc.invalidateQueries({ queryKey: ["accounts"] });
      }
    },
    onError: (err: Error) => message.error(err.message || "验证登录失败"),
  });

  const checkStatusMut = useMutation({
    mutationFn: (id: number) => checkStatus(id),
    onSuccess: () => {
      message.success("状态已刷新");
      qc.invalidateQueries({ queryKey: ["accounts"] });
    },
    onError: (err: Error) => message.error(err.message || "检测状态失败"),
  });

  const onFinish = (vals: AccountFormValues) => {
    const customVars: Record<string, string> = {};
    for (const row of vals.custom_vars_list ?? []) {
      const k = (row?.key ?? "").trim();
      if (k) {
        customVars[k] = String(row?.value ?? "");
      }
    }
    const selectedKnown = ELEMENT_OPTIONS.filter((el) =>
      (vals.elements ?? []).includes(el)
    );
    const mergedElements = Array.from(
      new Set<string>([...selectedKnown, ...preservedUnknownElements])
    );
    if (mergedElements.length > 0) {
      customVars.elements = mergedElements.join(",");
    } else if (!Object.prototype.hasOwnProperty.call(customVars, "elements")) {
      delete customVars.elements;
    }
    const payload: Record<string, unknown> = {
      name: vals.name ?? "",
      username: normalizeUsernameInput(vals.username),
      phone: vals.phone,
      tags: vals.tags ?? [],
      custom_vars: customVars,
    };
    if (editAccount) {
      payload.is_active = vals.is_active ?? true;
      updateMut.mutate({ id: editAccount.id, ...payload });
    } else {
      createMut.mutate({ ...payload, account_type: "user" });
    }
  };

  const openCreateModal = () => {
    setEditAccount(null);
    setPreservedUnknownElements([]);
    form.resetFields();
    form.setFieldsValue({
      username: "",
      tags: [],
      elements: [],
      custom_vars_list: [],
      is_active: true,
    });
    setOpen(true);
  };

  const openEditModal = (record: Account) => {
    setEditAccount(record);
    const parsedElements = parseElementsValue(record.custom_vars?.elements);
    setPreservedUnknownElements(parsedElements.unknown);
    const varsList: CustomVarRow[] = Object.entries(record.custom_vars ?? {})
      .filter(([key]) => key.trim() !== "elements")
      .map(([key, value]) => ({ key, value: String(value) }));
    form.setFieldsValue({
      name: record.name,
      username: record.username ?? "",
      phone: record.phone ?? "",
      tags: record.tags ?? [],
      elements: parsedElements.known,
      custom_vars_list: varsList,
      is_active: record.is_active,
    });
    setOpen(true);
  };

  const accounts: Account[] = (data?.items ?? []).filter(
    (item: Account) => item.account_type === "user"
  );
  const disabledAccounts = accounts.filter((a) => !a.is_active);
  const lockedAccounts = accounts.filter((a) => Boolean(a.active_lock));

  const columns = [
    { title: "编号", dataIndex: "id", width: 64 },
    { title: "账号名称", dataIndex: "name", width: 130 },
    {
      title: "用户名",
      dataIndex: "username",
      width: 150,
      render: (username?: string | null) => {
        const cleaned = (username ?? "").trim().replace(/^@+/, "");
        return cleaned ? (
          <span>@{cleaned}</span>
        ) : (
          <span style={{ color: "#999" }}>-</span>
        );
      },
    },
    { title: "手机号", dataIndex: "phone", width: 140 },
    {
      title: "分组标签",
      dataIndex: "tags",
      width: 200,
      render: (tags?: string[]) =>
        tags && tags.length > 0 ? (
          <Space size={[4, 4]} wrap>
            {tags.map((t) => (
              <Tag color="blue" key={t}>
                {t}
              </Tag>
            ))}
          </Space>
        ) : (
          <span style={{ color: "#999" }}>-</span>
        ),
    },
    {
      title: "五行属性",
      dataIndex: "custom_vars",
      key: "elements",
      width: 140,
      render: (vars?: Record<string, string>) => {
        const parsed = parseElementsValue(vars?.elements);
        if (!parsed.all.length) return <span style={{ color: "#999" }}>-</span>;
        return (
          <Space size={[4, 4]} wrap>
            {parsed.all.map((el) => (
              <Tag color={ELEMENT_TAG_COLORS[el] ?? "default"} key={el}>
                {el}
              </Tag>
            ))}
          </Space>
        );
      },
    },
    {
      title: "账号变量",
      dataIndex: "custom_vars",
      width: 160,
      render: (vars?: Record<string, string>) => {
        const entries = Object.entries(vars ?? {});
        if (!entries.length) return <span style={{ color: "#999" }}>-</span>;
        return (
          <Tooltip
            title={entries.map(([k, v]) => `${k} = ${v}`).join(" | ")}
          >
            <Tag>{entries.length} 项变量</Tag>
          </Tooltip>
        );
      },
    },
    {
      title: "登录与启用状态",
      width: 190,
      render: (_: unknown, record: Account) => {
        const stMeta = getDisplayMeta(ACCOUNT_STATUS_LABELS, record.status);
        return (
          <Space size={4} wrap>
            <Tag color={stMeta.color}>{stMeta.label}</Tag>
            {record.is_active ? (
              <Tag color="success">已启用</Tag>
            ) : (
              <Tag color="error">已停用（风控/手动）</Tag>
            )}
          </Space>
        );
      },
    },
    {
      title: "当前占用状态",
      width: 220,
      render: (_: unknown, record: Account) => {
        const lock = record.active_lock;
        if (!lock) {
          return <Tag color="default">空闲</Tag>;
        }
        const holderMeta = getDisplayMeta(LOCK_HOLDER_TYPE_LABELS, lock.holder_type, "purple");
        return (
          <Space direction="vertical" size={2}>
            <Tag icon={<LockOutlined />} color={holderMeta.color}>
              {holderMeta.label} #{lock.holder_id}
            </Tag>
            <span style={{ fontSize: 12, color: "#888" }}>
              自动释放：{dayjs(lock.expires_at).format("HH:mm:ss")}
            </span>
          </Space>
        );
      },
    },
    {
      title: "操作",
      key: "actions",
      width: 290,
      render: (_: unknown, record: Account) => (
        <Space wrap>
          <Button size="small" onClick={() => openEditModal(record)}>
            编辑
          </Button>
          {record.active_lock && (
            <Popconfirm
              title="确认强制释放该账号互斥锁？"
              description="正在执行的协同剧本会在下一步发信前感知失锁并自动中止"
              onConfirm={() => releaseLockMut.mutate(record.id)}
            >
              <Button size="small" danger icon={<UnlockOutlined />}>
                强制解锁
              </Button>
            </Popconfirm>
          )}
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
          <Button size="small" onClick={() => checkStatusMut.mutate(record.id)}>
            检测状态
          </Button>
          <Popconfirm
            title="确认删除?"
            onConfirm={() => deleteMut.mutate(record.id)}
          >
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
      <PageHeader
        title="账号管理"
        subtitle="管理用于发送消息的 Telegram 账号、分组标签与个人参数（可在消息中用 {{account.参数名}} 引用），剧本执行期间自动防冲突保护。"
      />
      {disabledAccounts.length > 0 && (
        <Alert
          type="error"
          showIcon
          style={{ marginBottom: 12 }}
          message={`当前有 ${disabledAccounts.length} 个账号处于停用状态：${disabledAccounts
            .map((a) => a.name || a.phone || `#${a.id}`)
            .join("、")}`}
          description="若因触发反挂机验证自动停用，请先在 Telegram 客户端手动处理验证后再编辑启用账号；关联的单账号日常任务需在「任务管理」中另行点击恢复。"
        />
      )}
      {lockedAccounts.length > 0 && (
        <Alert
          type="warning"
          showIcon
          style={{ marginBottom: 12 }}
          message={`当前有 ${lockedAccounts.length} 个账号正被协同剧本独占锁定（每 5 秒自动刷新）。`}
        />
      )}

      <Button
        type="primary"
        icon={<PlusOutlined />}
        onClick={openCreateModal}
        style={{ marginBottom: 16 }}
      >
        添加发送账号
      </Button>
      <Table
        rowKey="id"
        columns={columns}
        dataSource={accounts}
        loading={isLoading}
        pagination={false}
        scroll={{ x: 1610 }}
      />

      <Modal
        title={editAccount ? "编辑发送账号" : "添加发送账号"}
        open={open}
        width={620}
        maskClosable={!(createMut.isPending || updateMut.isPending)}
        closable={!(createMut.isPending || updateMut.isPending)}
        cancelButtonProps={{ disabled: createMut.isPending || updateMut.isPending }}
        onCancel={() => {
          if (createMut.isPending || updateMut.isPending) return;
          setOpen(false);
          setEditAccount(null);
          setPreservedUnknownElements([]);
        }}
        onOk={() => form.submit()}
        confirmLoading={createMut.isPending || updateMut.isPending}
      >
        <Form form={form} layout="vertical" onFinish={onFinish}>
          <Form.Item name="name" label="名称">
            <Input placeholder="给发送账号起个便于识别的名称" />
          </Form.Item>
          <Form.Item
            name="username"
            label="Telegram 用户名"
            rules={[{ max: 120, message: "用户名最多 120 个字符" }]}
            extra="可选，不需要输入 @（保存时自动去除前导 @）；登录或检测状态时会自动同步刷新。"
          >
            <Input
              allowClear
              placeholder="例如：my_telegram_name（留空则自动同步或为空）"
            />
          </Form.Item>
          <Form.Item
            name="phone"
            label="手机号"
            rules={[{ required: true, message: "请输入手机号" }]}
          >
            <Input placeholder="请输入 Telegram 用户手机号，例如 +8613800000000" />
          </Form.Item>
          <Form.Item
            name="tags"
            label="账号标签（回车添加多个）"
            extra="用于多账号日常任务与协同剧本按标签池动态筛选账号"
          >
            <Select mode="tags" placeholder="例如：大号、挂机号、元婴小号" />
          </Form.Item>

          <Form.Item
            name="elements"
            label="五行属性（写入 custom_vars.elements）"
            extra="支持单选或多选（如 金 / 金,火），供支持动态属性匹配的协同剧本使用；未配置留空即可。"
          >
            <Select
              mode="multiple"
              allowClear
              placeholder="请选择五行属性（可多选）"
              options={ELEMENT_OPTIONS.map((el) => ({ label: el, value: el }))}
            />
          </Form.Item>
          {preservedUnknownElements.length > 0 && (
            <Alert
              type="info"
              showIcon
              style={{ marginBottom: 16 }}
              message={`保留原有非标准属性值：${preservedUnknownElements.join("、")}`}
              description="仅修改其他字段保存时将自动无损保留；如需移除请点击右侧清除按钮。"
              action={
                <Button
                  size="small"
                  type="link"
                  danger
                  onClick={() => setPreservedUnknownElements([])}
                >
                  清除保留值
                </Button>
              }
            />
          )}

          <Form.List name="custom_vars_list">
            {(fields, { add, remove }) => (
              <div style={{ marginBottom: 16 }}>
                <div
                  style={{
                    display: "flex",
                    justifyContent: "space-between",
                    alignItems: "center",
                    marginBottom: 8,
                  }}
                >
                  <span style={{ fontWeight: 500 }}>自定义变量（供 {"{{account.*}}"} 引用）</span>
                  <Button size="small" type="dashed" onClick={() => add({ key: "", value: "" })}>
                    + 添加变量
                  </Button>
                </div>
                {fields.map((field) => (
                  <Space
                    key={field.key}
                    style={{ display: "flex", marginBottom: 8 }}
                    align="baseline"
                  >
                    <Form.Item
                      name={[field.name, "key"]}
                      rules={[{ required: true, message: "变量名" }]}
                      style={{ marginBottom: 0, width: 180 }}
                    >
                      <Input placeholder="变量名（如 realm）" />
                    </Form.Item>
                    <Form.Item
                      name={[field.name, "value"]}
                      style={{ marginBottom: 0, width: 260 }}
                    >
                      <Input placeholder="变量值（如 元婴初期）" />
                    </Form.Item>
                    <Button size="small" danger type="link" onClick={() => remove(field.name)}>
                      删除
                    </Button>
                  </Space>
                ))}
              </div>
            )}
          </Form.List>

          {editAccount && (
            <Form.Item
              name="is_active"
              label="启用账号（允许发送消息）"
              valuePropName="checked"
              extra="反挂机命中后会自动关闭此开关；人工处理完验证后可在此重新开启。"
            >
              <Switch />
            </Form.Item>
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
          <Form.Item
            name="code"
            label="验证码"
            rules={[{ required: true, message: "请输入验证码" }]}
          >
            <Input placeholder="12345" />
          </Form.Item>
          <Form.Item name="password" label="两步验证密码（如已开启）">
            <Input.Password placeholder="未开启两步验证留空即可" />
          </Form.Item>
        </Form>
      </Modal>
    </div>
  );
}
