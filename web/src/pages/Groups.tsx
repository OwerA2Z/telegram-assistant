import { type Key, useMemo, useState } from "react";
import { PageHeader } from "../components/PageHeader";
import {
  Alert,
  Button,
  Form,
  Input,
  InputNumber,
  Modal,
  Popconfirm,
  Select,
  Space,
  Switch,
  Table,
  Tag,
  Typography,
  message,
} from "antd";
import { CloudDownloadOutlined, PlusOutlined, SearchOutlined } from "@ant-design/icons";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import {
  batchImportGroups,
  createGroup,
  deleteGroup,
  fetchGroups,
  fetchTelegramDialogs,
  updateGroup,
  validateGroup,
  type Group,
  type TelegramDialogItem,
} from "../api/groups";
import { fetchAccounts, type Account } from "../api/accounts";
import { testSendTask } from "../api/tasks";
import { CHAT_TYPE_LABELS, getDisplayMeta } from "../utils/displayLabels";

export function Groups() {
  const [open, setOpen] = useState(false);
  const [editRecord, setEditRecord] = useState<Group | null>(null);
  const [validateTarget, setValidateTarget] = useState<Group | null>(null);
  const [testTarget, setTestTarget] = useState<Group | null>(null);
  const [page, setPage] = useState(1);
  const [pageSize, setPageSize] = useState(20);
  const [searchInput, setSearchInput] = useState("");
  const [searchQuery, setSearchQuery] = useState("");

  // Telegram 按需拉取导入弹窗状态
  const [tgModalOpen, setTgModalOpen] = useState(false);
  const [tgAccountId, setTgAccountId] = useState<number | undefined>(undefined);
  const [tgSearch, setTgSearch] = useState("");
  const [tgDialogs, setTgDialogs] = useState<TelegramDialogItem[]>([]);
  const [tgTruncated, setTgTruncated] = useState(false);
  const [tgHasFetched, setTgHasFetched] = useState(false);
  const [selectedDialogKeys, setSelectedDialogKeys] = useState<Key[]>([]);

  const [form] = Form.useForm();
  const [validateForm] = Form.useForm();
  const [testForm] = Form.useForm();
  const qc = useQueryClient();

  const { data, isLoading } = useQuery({
    queryKey: ["groups", "list", page, pageSize, searchQuery],
    queryFn: () =>
      fetchGroups((page - 1) * pageSize, pageSize, {
        q: searchQuery || undefined,
      }),
  });
  const { data: accountsData } = useQuery({
    queryKey: ["accounts", "senders"],
    queryFn: () => fetchAccounts(0, 200),
  });

  const loggedInActiveAccounts = useMemo(
    () =>
      (accountsData?.items ?? []).filter(
        (account: Account) => account.status === "active" && account.is_active
      ),
    [accountsData]
  );

  const createMut = useMutation({
    mutationFn: (vals: Record<string, unknown>) => createGroup(vals),
    onSuccess: () => {
      message.success("群组添加成功");
      qc.invalidateQueries({ queryKey: ["groups"] });
      setOpen(false);
      form.resetFields();
    },
    onError: (err: Error) => message.error(err.message || "添加群组失败"),
  });

  const updateMut = useMutation({
    mutationFn: ({ id, ...vals }: { id: number } & Record<string, unknown>) =>
      updateGroup(id, vals),
    onSuccess: () => {
      message.success("群组信息已更新");
      qc.invalidateQueries({ queryKey: ["groups"] });
      setOpen(false);
      setEditRecord(null);
      form.resetFields();
    },
    onError: (err: Error) => message.error(err.message || "更新群组失败"),
  });

  const deleteMut = useMutation({
    mutationFn: (id: number) => deleteGroup(id),
    onSuccess: () => {
      message.success("群组已删除");
      qc.invalidateQueries({ queryKey: ["groups"] });
    },
    onError: (err: Error) => message.error(err.message || "删除群组失败"),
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
    onError: (err: Error) => message.error(err.message || "校验发送目标失败"),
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
    onError: (err: Error) => message.error(err.message || "测试发送失败"),
  });

  const fetchDialogsMut = useMutation({
    mutationFn: (accountId: number) => fetchTelegramDialogs(accountId, 200),
    onSuccess: (res) => {
      setTgDialogs(res.items ?? []);
      setTgTruncated(Boolean(res.truncated));
      setTgHasFetched(true);
      setSelectedDialogKeys([]);
      message.success(`已拉取 ${res.total} 个群组/频道`);
    },
    onError: (err: Error) => message.error(err.message || "拉取 Telegram 群组失败"),
  });

  const batchImportMut = useMutation({
    mutationFn: (items: Array<{ chat_id: number; name: string; username?: string | null }>) =>
      batchImportGroups(items),
    onSuccess: (res) => {
      message.success(
        `批量导入完成：新增 ${res.created_count} 个，跳过已存在 ${res.skipped_count} 个`
      );
      qc.invalidateQueries({ queryKey: ["groups"] });
      const createdIds = new Set(res.created.map((g) => g.chat_id));
      const skippedIds = new Set(res.skipped_chat_ids);
      setTgDialogs((prev) =>
        prev.map((d) =>
          createdIds.has(d.chat_id) || skippedIds.has(d.chat_id)
            ? { ...d, already_imported: true }
            : d
        )
      );
      setSelectedDialogKeys([]);
    },
    onError: (err: Error) => message.error(err.message || "批量导入失败"),
  });

  const filteredTgDialogs = useMemo(() => {
    const kw = tgSearch.trim().toLowerCase();
    if (!kw) return tgDialogs;
    return tgDialogs.filter((d) => {
      const text = `${d.title} ${d.username ?? ""} @${d.username ?? ""} ${d.chat_id}`.toLowerCase();
      return text.includes(kw);
    });
  }, [tgDialogs, tgSearch]);

  const onFinish = (vals: Record<string, unknown>) => {
    if (editRecord) {
      updateMut.mutate({ id: editRecord.id, ...vals });
    } else {
      createMut.mutate(vals);
    }
  };

  const handlePrefillFromDialog = (dialog: TelegramDialogItem) => {
    setTgModalOpen(false);
    setEditRecord(null);
    form.resetFields();
    form.setFieldsValue({
      name: dialog.title,
      chat_id: dialog.chat_id,
      username: dialog.username ? `@${dialog.username.replace(/^@/, "")}` : undefined,
      can_send: dialog.can_send_hint,
      is_active: true,
    });
    setOpen(true);
    message.info("已将群组信息填入表单，可补充论坛主题链接后保存");
  };

  const handleBatchImport = () => {
    const selectedSet = new Set(selectedDialogKeys.map((k) => Number(k)));
    const items = tgDialogs
      .filter((d) => selectedSet.has(d.chat_id) && !d.already_imported)
      .map((d) => ({
        chat_id: d.chat_id,
        name: d.title,
        username: d.username ? `@${d.username.replace(/^@/, "")}` : null,
      }));
    if (items.length === 0) {
      message.warning("请先勾选尚未导入的群组");
      return;
    }
    batchImportMut.mutate(items);
  };

  const columns = [
    { title: "编号", dataIndex: "id", width: 70 },
    { title: "群组名称", dataIndex: "name", width: 180, ellipsis: true },
    {
      title: "群组 ID",
      dataIndex: "chat_id",
      width: 160,
      render: (v?: number) =>
        v != null ? (
          <Typography.Text copyable style={{ fontFamily: "monospace" }}>
            {v}
          </Typography.Text>
        ) : (
          "-"
        ),
    },
    {
      title: "公开用户名",
      dataIndex: "username",
      width: 150,
      render: (v?: string) => (v ? `@${v.replace(/^@/, "")}` : "-"),
    },
    {
      title: "允许发送",
      dataIndex: "can_send",
      width: 96,
      render: (v: boolean) => <Tag color={v ? "success" : "error"}>{v ? "可发送" : "不可发"}</Tag>,
    },
    {
      title: "启用状态",
      dataIndex: "is_active",
      width: 96,
      render: (v: boolean) => <Tag color={v ? "success" : "default"}>{v ? "已启用" : "已停用"}</Tag>,
    },
    {
      title: "操作",
      key: "actions",
      width: 280,
      render: (_: unknown, record: Group) => (
        <Space wrap>
          <Button
            size="small"
            onClick={() => {
              setEditRecord(record);
              form.setFieldsValue(record);
              setOpen(true);
            }}
          >
            编辑
          </Button>
          <Button
            size="small"
            onClick={() => {
              setValidateTarget(record);
              validateForm.resetFields();
            }}
          >
            检测可用
          </Button>
          <Button
            size="small"
            onClick={() => {
              setTestTarget(record);
              testForm.resetFields();
            }}
          >
            发测试消息
          </Button>
          <Popconfirm title="确认删除该群组？" onConfirm={() => deleteMut.mutate(record.id)}>
            <Button size="small" danger>
              删除
            </Button>
          </Popconfirm>
        </Space>
      ),
    },
  ];

  const tgColumns = [
    {
      title: "群组名称",
      dataIndex: "title",
      render: (title: string, row: TelegramDialogItem) => (
        <Space size={6} wrap>
          <span style={{ fontWeight: 500 }}>{title}</span>
          {row.is_forum && <Tag color="cyan">论坛话题群</Tag>}
          {!row.can_send_hint && <Tag color="warning">可能仅只读</Tag>}
        </Space>
      ),
    },
    {
      title: "类型",
      dataIndex: "chat_type",
      width: 100,
      render: (v: string) => {
        const meta = getDisplayMeta(CHAT_TYPE_LABELS, v);
        return <Tag color={meta.color}>{meta.label}</Tag>;
      },
    },
    {
      title: "群组 ID / 用户名",
      width: 220,
      render: (_: unknown, row: TelegramDialogItem) => (
        <div>
          <Typography.Text style={{ fontFamily: "monospace", fontSize: 12 }}>
            {row.chat_id}
          </Typography.Text>
          {row.username && (
            <div>
              <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                @{row.username.replace(/^@/, "")}
              </Typography.Text>
            </div>
          )}
        </div>
      ),
    },
    {
      title: "导入状态",
      width: 160,
      render: (_: unknown, row: TelegramDialogItem) =>
        row.already_imported ? (
          <Tag color="success">
            已导入{row.existing_group_name ? `（${row.existing_group_name}）` : ""}
          </Tag>
        ) : (
          <Tag color="default">未导入</Tag>
        ),
    },
    {
      title: "操作",
      width: 130,
      render: (_: unknown, row: TelegramDialogItem) => (
        <Button size="small" type="link" onClick={() => handlePrefillFromDialog(row)}>
          回填到表单
        </Button>
      ),
    },
  ];

  return (
    <div>
      <PageHeader
        title="群组管理"
        subtitle="集中管理需要发送消息的 Telegram 群组、频道与论坛主题，支持直接从已登录账号拉取导入或手工填写。"
        extra={
          <Space>
            <Button
              icon={<CloudDownloadOutlined />}
              onClick={() => {
                setTgModalOpen(true);
                if (!tgAccountId && loggedInActiveAccounts.length > 0) {
                  setTgAccountId(loggedInActiveAccounts[0].id);
                }
              }}
            >
              从 Telegram 账号导入
            </Button>
            <Button
              type="primary"
              icon={<PlusOutlined />}
              onClick={() => {
                setEditRecord(null);
                form.resetFields();
                form.setFieldsValue({ can_send: true, is_active: true });
                setOpen(true);
              }}
            >
              手动添加群组
            </Button>
          </Space>
        }
      />

      <Space style={{ marginBottom: 14 }} wrap>
        <Input.Search
          allowClear
          placeholder="搜索群名称、群组 ID 或 @用户名"
          style={{ width: 320 }}
          value={searchInput}
          onChange={(e) => {
            setSearchInput(e.target.value);
            if (!e.target.value) {
              setSearchQuery("");
              setPage(1);
            }
          }}
          onSearch={(val) => {
            setSearchQuery(val.trim());
            setPage(1);
          }}
          enterButton={<SearchOutlined />}
        />
        <Typography.Text type="secondary">共 {data?.total ?? 0} 个群组</Typography.Text>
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
          onChange: (nextPage, nextSize) => {
            setPage(nextPage);
            setPageSize(nextSize);
          },
        }}
      />

      {/* 从 Telegram 账号按需拉取与批量导入弹窗 */}
      <Modal
        title="从已登录 Telegram 账号导入群组"
        open={tgModalOpen}
        onCancel={() => setTgModalOpen(false)}
        width={900}
        footer={[
          <Button key="close" onClick={() => setTgModalOpen(false)}>
            关闭
          </Button>,
          <Button
            key="import"
            type="primary"
            disabled={selectedDialogKeys.length === 0}
            loading={batchImportMut.isPending}
            onClick={handleBatchImport}
          >
            批量导入选中群组{selectedDialogKeys.length > 0 ? ` (${selectedDialogKeys.length})` : ""}
          </Button>,
        ]}
      >
        <Alert
          type="info"
          showIcon
          style={{ marginBottom: 12 }}
          message="点击“拉取群组列表”后仅按需连接一次 Telegram 获取已加入的群组和频道。相同群组 ID 批量导入时会自动跳过，不会覆盖已有的本地备注名称或论坛主题链接；若需指定论坛子话题，请点右侧“回填到表单”补充主题消息链接。"
        />
        <Space style={{ marginBottom: 12, width: "100%" }} wrap>
          <Select
            style={{ width: 280 }}
            placeholder="选择已登录且启用的账号"
            value={tgAccountId}
            onChange={(v) => setTgAccountId(v)}
            options={loggedInActiveAccounts.map((acc: Account) => ({
              value: acc.id,
              label: `${acc.name || `账号 ${acc.id}`}${acc.phone ? ` (${acc.phone})` : ""}`,
            }))}
          />
          <Button
            type="primary"
            icon={<CloudDownloadOutlined />}
            disabled={!tgAccountId}
            loading={fetchDialogsMut.isPending}
            onClick={() => tgAccountId && fetchDialogsMut.mutate(tgAccountId)}
          >
            拉取群组列表
          </Button>
          <Input
            allowClear
            style={{ width: 260 }}
            placeholder="在已拉取结果中按群名 / ID / 用户名过滤"
            prefix={<SearchOutlined />}
            value={tgSearch}
            onChange={(e) => setTgSearch(e.target.value)}
          />
        </Space>
        {tgTruncated && (
          <Alert
            type="warning"
            showIcon
            style={{ marginBottom: 12 }}
            message="该账号加入的对话超过 200 个，仅展示最近的 200 条对话中的群组与频道；未找到的群组可直接在目标群发一条消息使其靠前，或点击“手动添加群组”填写。"
          />
        )}
        <Table
          rowKey="chat_id"
          size="small"
          loading={fetchDialogsMut.isPending}
          dataSource={filteredTgDialogs}
          columns={tgColumns}
          locale={{
            emptyText: tgHasFetched ? "未找到匹配的群组或频道" : "请先选择账号并点击“拉取群组列表”",
          }}
          rowSelection={{
            selectedRowKeys: selectedDialogKeys,
            onChange: (keys) => setSelectedDialogKeys(keys),
            getCheckboxProps: (record) => ({
              disabled: record.already_imported,
            }),
          }}
          pagination={{ pageSize: 10, showSizeChanger: false }}
        />
      </Modal>

      <Modal
        title={editRecord ? "编辑群组" : "添加群组"}
        open={open}
        onCancel={() => {
          setOpen(false);
          setEditRecord(null);
        }}
        onOk={() => form.submit()}
        confirmLoading={createMut.isPending || updateMut.isPending}
        okText="保存"
        cancelText="取消"
      >
        <Form form={form} layout="vertical" onFinish={onFinish}>
          <Form.Item
            name="name"
            label="群组名称"
            rules={[{ required: true, message: "请输入群组名称" }]}
          >
            <Input placeholder="给群组起一个便于辨认的名称" />
          </Form.Item>
          <Form.Item
            name="chat_id"
            label="群组数字 ID"
            extra="一般为负整数，如 -1001234567890；也可点击“从 Telegram 账号导入”自动获取"
          >
            <InputNumber style={{ width: "100%" }} placeholder="如 -1001234567890" />
          </Form.Item>
          <Form.Item name="username" label="公开用户名（选填）">
            <Input placeholder="公开群可填 @mygroup，私密群留空即可" />
          </Form.Item>
          <Form.Item
            name="invite_link"
            label="邀请链接或论坛话题链接（选填）"
            extra="普通群可填 https://t.me/...；如需发送到论坛子话题，请粘贴该话题内的任意一条消息链接"
          >
            <Input placeholder="例如 https://t.me/c/1234567890/42" />
          </Form.Item>
          <Space size={24}>
            <Form.Item name="can_send" label="允许发送消息" valuePropName="checked" initialValue={true}>
              <Switch checkedChildren="允许" unCheckedChildren="禁止" />
            </Form.Item>
            {editRecord && (
              <Form.Item name="is_active" label="启用该群组" valuePropName="checked" initialValue={true}>
                <Switch checkedChildren="启用" unCheckedChildren="停用" />
              </Form.Item>
            )}
          </Space>
        </Form>
      </Modal>

      <Modal
        title={validateTarget ? `检测群组可用性 - ${validateTarget.name}` : "检测群组可用性"}
        open={!!validateTarget}
        onCancel={() => setValidateTarget(null)}
        onOk={() => validateForm.submit()}
        confirmLoading={validateMut.isPending}
        okText="开始检测"
        cancelText="取消"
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
            label="选择检测账号"
            rules={[{ required: true, message: "请选择已登录的发送账号" }]}
          >
            <Select
              placeholder="选择已登录的发送账号"
              options={loggedInActiveAccounts.map((account: Account) => ({
                label: `${account.name || `账号 ${account.id}`}${account.phone ? ` (${account.phone})` : ""}`,
                value: account.id,
              }))}
            />
          </Form.Item>
          <div style={{ color: "#666", fontSize: 12 }}>
            检测账号是否能正常找到该群组；如需确认真实发言权限，请使用“发测试消息”。
          </div>
        </Form>
      </Modal>

      <Modal
        title={testTarget ? `发送测试消息 - ${testTarget.name}` : "发送测试消息"}
        open={!!testTarget}
        onCancel={() => setTestTarget(null)}
        onOk={() => testForm.submit()}
        confirmLoading={testSendMut.isPending}
        okText="立即发送"
        cancelText="取消"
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
            label="选择发送账号"
            rules={[{ required: true, message: "请选择发送账号" }]}
          >
            <Select
              placeholder="选择已登录的发送账号"
              options={loggedInActiveAccounts.map((account: Account) => ({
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
            <Input.TextArea rows={4} placeholder="输入要发送到该群组的测试内容" />
          </Form.Item>
        </Form>
      </Modal>
    </div>
  );
}
