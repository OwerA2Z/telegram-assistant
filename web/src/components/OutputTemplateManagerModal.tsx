import { useState } from "react";
import {
  Alert,
  Button,
  Card,
  Form,
  Input,
  InputNumber,
  Modal,
  Popconfirm,
  Segmented,
  Select,
  Space,
  Switch,
  Table,
  Tag,
  Tooltip,
  Typography,
  message,
} from "antd";
import {
  DeleteOutlined,
  EditOutlined,
  PlusOutlined,
  ReloadOutlined,
} from "@ant-design/icons";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import {
  createOutputTemplate,
  deleteOutputTemplate,
  fetchOutputTemplates,
  restorePresetOutputTemplates,
  updateOutputTemplate,
  type OutputTemplate,
  type OutputTemplateMountPoint,
  type OutputTemplateType,
} from "../api/outputTemplates";
import type { PlaybookStep } from "../api/playbooks";
import {
  OUTPUT_TEMPLATE_MOUNT_LABELS,
  OUTPUT_TEMPLATE_TYPE_LABELS,
  getDisplayMeta,
} from "../utils/displayLabels";

interface SnippetStepDraft {
  id: string;
  type: "send_command" | "wait";
  target_role?: string;
  execution_mode?: "single" | "sequential";
  command?: string;
  duration_seconds?: number;
}

const SIMPLE_SEND_KEYS = new Set(["id", "type", "target_role", "execution_mode", "command"]);
const SIMPLE_WAIT_KEYS = new Set(["id", "type", "mode", "duration_seconds"]);

/**
 * CR-C04：判断步骤片段能否在不丢失任何字段的前提下进入简化表单编辑。
 * 凡包含 when / pre_send_command / target_roles / target_scope / wait_reply / 非固定等待 / loop / map_var 等高级字段，
 * 必须锁定无损 JSON 编辑模式，杜绝改名或改说明时覆写或丢失原配置。
 */
function checkSnippetStepsVisualLossless(steps: PlaybookStep[]): { ok: boolean; reason?: string } {
  for (let i = 0; i < steps.length; i++) {
    const raw = steps[i] as unknown as Record<string, unknown>;
    if (!raw || typeof raw !== "object" || Array.isArray(raw)) {
      return { ok: false, reason: `第 ${i + 1} 条步骤结构异常` };
    }
    const stype = String(raw.type || "");
    if (stype === "send_command") {
      for (const k of Object.keys(raw)) {
        if (!SIMPLE_SEND_KEYS.has(k) && raw[k] !== undefined && raw[k] !== null) {
          return {
            ok: false,
            reason: `第 ${i + 1} 条步骤包含高级字段「${k}」，已自动锁定无损 JSON 编辑模式以防止丢失配置`,
          };
        }
      }
      const mode = raw.execution_mode;
      if (mode !== undefined && mode !== "single" && mode !== "sequential") {
        return {
          ok: false,
          reason: `第 ${i + 1} 条步骤使用了高级执行模式「${String(mode)}」，已锁定无损 JSON 模式`,
        };
      }
      if (!String(raw.target_role || "").trim()) {
        return {
          ok: false,
          reason: `第 ${i + 1} 条发送指令未指定单一 target_role，已锁定无损 JSON 模式`,
        };
      }
    } else if (stype === "wait") {
      for (const k of Object.keys(raw)) {
        if (!SIMPLE_WAIT_KEYS.has(k) && raw[k] !== undefined && raw[k] !== null) {
          return {
            ok: false,
            reason: `第 ${i + 1} 条等待步骤包含高级字段「${k}」，已自动锁定无损 JSON 编辑模式`,
          };
        }
      }
      if (raw.mode !== undefined && raw.mode !== "fixed") {
        return {
          ok: false,
          reason: `第 ${i + 1} 条等待步骤为非固定等待（${String(raw.mode)}），已锁定无损 JSON 模式`,
        };
      }
    } else {
      return {
        ok: false,
        reason: `第 ${i + 1} 条步骤类型为高级步骤（${stype}），已锁定无损 JSON 模式`,
      };
    }
  }
  return { ok: true };
}

export interface OutputTemplateManagerModalProps {
  open: boolean;
  onClose: () => void;
}

export function OutputTemplateManagerModal({
  open,
  onClose,
}: OutputTemplateManagerModalProps) {
  const qc = useQueryClient();
  const [editorOpen, setEditorOpen] = useState(false);
  const [editing, setEditing] = useState<OutputTemplate | null>(null);
  const [form] = Form.useForm();
  const [templateType, setTemplateType] = useState<OutputTemplateType>("pre_send_warmup");
  const [snippetSteps, setSnippetSteps] = useState<SnippetStepDraft[]>([
    { id: "snip_1", type: "send_command", target_role: "leader", execution_mode: "single", command: "" },
  ]);
  const [snippetMode, setSnippetMode] = useState<"visual" | "json">("visual");
  const [snippetJsonText, setSnippetJsonText] = useState<string>("[]");
  const [snippetLockedReason, setSnippetLockedReason] = useState<string | null>(null);

  const { data, isLoading } = useQuery({
    queryKey: ["output-templates"],
    queryFn: fetchOutputTemplates,
    enabled: open,
  });

  const invalidate = () => {
    qc.invalidateQueries({ queryKey: ["output-templates"] });
    qc.invalidateQueries({ queryKey: ["playbooks"] });
  };

  const restoreMut = useMutation({
    mutationFn: restorePresetOutputTemplates,
    onSuccess: (res) => {
      if (res.restored_count > 0) {
        message.success(`已恢复 ${res.restored_count} 条内置预设模板`);
      } else {
        message.info("内置预设模板均已存在，无需恢复");
      }
      invalidate();
    },
    onError: (err: Error) => message.error(err.message || "恢复内置预设失败"),
  });

  const saveMut = useMutation({
    mutationFn: async (payload: {
      code: string;
      name: string;
      description: string;
      template_type: OutputTemplateType;
      default_mount_point: OutputTemplateMountPoint;
      config: { pre_send_command?: string; pre_send_delay_seconds?: number; steps?: PlaybookStep[] };
      is_active: boolean;
    }) => {
      if (editing) {
        return updateOutputTemplate(editing.id, payload);
      }
      return createOutputTemplate(payload);
    },
    onSuccess: () => {
      message.success(editing ? "共用输出模板已更新" : "共用输出模板已创建");
      setEditorOpen(false);
      setEditing(null);
      form.resetFields();
      invalidate();
    },
    onError: (err: Error) => message.error(err.message || "保存共用输出模板失败"),
  });

  const toggleActiveMut = useMutation({
    mutationFn: ({ id, is_active }: { id: number; is_active: boolean }) =>
      updateOutputTemplate(id, { is_active }),
    onSuccess: () => {
      message.success("模板启用状态已更新");
      invalidate();
    },
    onError: (err: Error) => message.error(err.message || "切换状态失败"),
  });

  const deleteMut = useMutation({
    mutationFn: deleteOutputTemplate,
    onSuccess: () => {
      message.success("共用输出模板已删除");
      invalidate();
    },
    onError: (err: Error) => message.error(err.message || "删除共用输出模板失败"),
  });

  const openCreate = () => {
    setEditing(null);
    setTemplateType("pre_send_warmup");
    const initSteps: SnippetStepDraft[] = [
      { id: "snip_1", type: "send_command", target_role: "leader", execution_mode: "single", command: "" },
    ];
    setSnippetSteps(initSteps);
    setSnippetMode("visual");
    setSnippetLockedReason(null);
    setSnippetJsonText(JSON.stringify(initSteps, null, 2));
    form.setFieldsValue({
      code: "",
      name: "",
      description: "",
      template_type: "pre_send_warmup",
      default_mount_point: "before_first_send",
      pre_send_command: "1",
      pre_send_delay_seconds: 1.5,
      is_active: true,
    });
    setEditorOpen(true);
  };

  const openEdit = (tpl: OutputTemplate) => {
    setEditing(tpl);
    setTemplateType(tpl.template_type);
    const rawSteps = tpl.config.steps ?? [];
    setSnippetJsonText(JSON.stringify(rawSteps, null, 2));
    const losslessCheck = checkSnippetStepsVisualLossless(rawSteps);
    if (!losslessCheck.ok) {
      setSnippetMode("json");
      setSnippetLockedReason(losslessCheck.reason || "包含高级字段，已锁定无损 JSON 编辑模式");
      setSnippetSteps([
        { id: "snip_1", type: "send_command", target_role: "leader", execution_mode: "single", command: "" },
      ]);
    } else {
      setSnippetMode("visual");
      setSnippetLockedReason(null);
      const steps: SnippetStepDraft[] = rawSteps.map((s, idx) => ({
        id: s.id || `snip_${idx + 1}`,
        type: s.type === "wait" ? "wait" : "send_command",
        target_role: s.target_role ?? "",
        execution_mode: (s.execution_mode as "single" | "sequential") ?? "single",
        command: s.command ?? "",
        duration_seconds: s.duration_seconds ?? 5,
      }));
      setSnippetSteps(
        steps.length > 0
          ? steps
          : [{ id: "snip_1", type: "send_command", target_role: "leader", execution_mode: "single", command: "" }]
      );
    }
    form.setFieldsValue({
      code: tpl.code,
      name: tpl.name,
      description: tpl.description,
      template_type: tpl.template_type,
      default_mount_point: tpl.default_mount_point,
      pre_send_command: tpl.config.pre_send_command ?? "1",
      pre_send_delay_seconds: tpl.config.pre_send_delay_seconds ?? 1.5,
      is_active: tpl.is_active,
    });
    setEditorOpen(true);
  };

  const handleSnippetModeSwitch = (nextMode: "visual" | "json") => {
    if (nextMode === snippetMode) return;
    if (nextMode === "json") {
      const built: PlaybookStep[] = snippetSteps.map((s, idx) =>
        s.type === "wait"
          ? {
              id: (s.id || "").trim() || `snip_${idx + 1}`,
              type: "wait",
              mode: "fixed",
              duration_seconds: Number(s.duration_seconds ?? 5),
            }
          : {
              id: (s.id || "").trim() || `snip_${idx + 1}`,
              type: "send_command",
              target_role: (s.target_role || "").trim(),
              execution_mode: s.execution_mode ?? "single",
              command: (s.command || "").trim(),
            }
      );
      setSnippetJsonText(JSON.stringify(built, null, 2));
      setSnippetMode("json");
      return;
    }
    try {
      const parsed = JSON.parse(snippetJsonText);
      if (!Array.isArray(parsed)) {
        message.error("步骤 JSON 必须为数组格式，无法切换至简化表单");
        return;
      }
      const check = checkSnippetStepsVisualLossless(parsed as PlaybookStep[]);
      if (!check.ok) {
        setSnippetLockedReason(check.reason || "包含高级字段，无法切换简化表单");
        message.warning(check.reason || "包含高级字段，请留在无损 JSON 模式编辑");
        return;
      }
      setSnippetLockedReason(null);
      setSnippetSteps(
        (parsed as PlaybookStep[]).map((s, idx) => ({
          id: s.id || `snip_${idx + 1}`,
          type: s.type === "wait" ? "wait" : "send_command",
          target_role: s.target_role ?? "",
          execution_mode: (s.execution_mode as "single" | "sequential") ?? "single",
          command: s.command ?? "",
          duration_seconds: s.duration_seconds ?? 5,
        }))
      );
      setSnippetMode("visual");
    } catch (err) {
      message.error(`步骤 JSON 语法错误：${(err as Error).message}`);
    }
  };

  const handleTypeChange = (nextType: OutputTemplateType) => {
    setTemplateType(nextType);
    form.setFieldValue(
      "default_mount_point",
      nextType === "pre_send_warmup" ? "before_first_send" : "after_steps"
    );
  };

  const handleSubmit = async () => {
    const vals = await form.validateFields();
    const tType = vals.template_type as OutputTemplateType;
    let config: {
      pre_send_command?: string;
      pre_send_delay_seconds?: number;
      steps?: PlaybookStep[];
    };

    if (tType === "pre_send_warmup") {
      config = {
        pre_send_command: String(vals.pre_send_command || "").trim(),
        pre_send_delay_seconds: Number(vals.pre_send_delay_seconds ?? 1.5),
      };
    } else if (snippetMode === "json") {
      // CR-C04：无损 JSON 模式直接保留原样步骤数组，避免丢弃 when / target_roles / pre_send_command / 非固定等待等高级字段
      let parsed: unknown;
      try {
        parsed = JSON.parse(snippetJsonText);
      } catch (err) {
        message.error(`步骤片段 JSON 语法错误：${(err as Error).message}`);
        return;
      }
      if (!Array.isArray(parsed) || parsed.length === 0 || parsed.length > 10) {
        message.error("通用步骤片段 JSON 必须为包含 1~10 条步骤的数组");
        return;
      }
      config = { steps: parsed as PlaybookStep[] };
    } else {
      if (snippetSteps.length === 0 || snippetSteps.length > 10) {
        message.error("通用步骤片段必须包含 1~10 条步骤");
        return;
      }
      const builtSteps: PlaybookStep[] = [];
      for (let i = 0; i < snippetSteps.length; i++) {
        const s = snippetSteps[i];
        const sid = (s.id || "").trim() || `snip_${i + 1}`;
        if (s.type === "send_command") {
          if (!s.command?.trim()) {
            message.error(`第 ${i + 1} 条发送指令步骤请填写命令内容`);
            return;
          }
          if (!s.target_role?.trim()) {
            message.error(`第 ${i + 1} 条发送指令步骤请填写目标角色名称`);
            return;
          }
          builtSteps.push({
            id: sid,
            type: "send_command",
            target_role: s.target_role.trim(),
            execution_mode: s.execution_mode ?? "single",
            command: s.command.trim(),
          });
        } else {
          builtSteps.push({
            id: sid,
            type: "wait",
            mode: "fixed",
            duration_seconds: Number(s.duration_seconds ?? 5),
          });
        }
      }
      config = { steps: builtSteps };
    }

    saveMut.mutate({
      code: String(vals.code).trim(),
      name: String(vals.name).trim(),
      description: String(vals.description || ""),
      template_type: tType,
      default_mount_point: vals.default_mount_point,
      config,
      is_active: Boolean(vals.is_active),
    });
  };

  const columns = [
    {
      title: "模板名称与说明",
      key: "name",
      width: 340,
      render: (_: unknown, row: OutputTemplate) => (
        <div style={{ minWidth: 260 }}>
          <Space size={6} wrap>
            <Typography.Text strong>{row.name}</Typography.Text>
            {row.is_preset && <Tag color="blue">内置预设</Tag>}
          </Space>
          <div>
            <Typography.Text type="secondary" style={{ fontSize: 12 }}>
              标识：{row.code}
            </Typography.Text>
          </div>
          {row.description && (
            <Typography.Text type="secondary" style={{ fontSize: 12, display: "block", marginTop: 2 }}>
              {row.description}
            </Typography.Text>
          )}
        </div>
      ),
    },
    {
      title: "类型与默认位置",
      key: "type",
      width: 185,
      render: (_: unknown, row: OutputTemplate) => {
        const tMeta = getDisplayMeta(OUTPUT_TEMPLATE_TYPE_LABELS, row.template_type);
        const mMeta = getDisplayMeta(OUTPUT_TEMPLATE_MOUNT_LABELS, row.default_mount_point);
        return (
          <Space direction="vertical" size={4}>
            <Tag color={tMeta.color}>{tMeta.label}</Tag>
            <Typography.Text type="secondary" style={{ fontSize: 12 }}>
              默认挂载：{mMeta.label}
            </Typography.Text>
          </Space>
        );
      },
    },
    {
      title: "内容摘要",
      key: "summary",
      width: 195,
      render: (_: unknown, row: OutputTemplate) => {
        if (row.template_type === "pre_send_warmup") {
          return (
            <Typography.Text style={{ fontSize: 12 }}>
              发送「{row.config.pre_send_command}」后停顿 {row.config.pre_send_delay_seconds ?? 1.5} 秒
            </Typography.Text>
          );
        }
        const steps = row.config.steps ?? [];
        return (
          <Typography.Text style={{ fontSize: 12 }}>
            共 {steps.length} 条步骤（
            {steps
              .slice(0, 2)
              .map((s) => (s.type === "wait" ? `等待${s.duration_seconds ?? 0}秒` : s.command))
              .join(" → ")}
            {steps.length > 2 ? " ..." : ""}）
          </Typography.Text>
        );
      },
    },
    {
      title: "引用剧本",
      dataIndex: "referencing_playbook_count",
      width: 100,
      render: (cnt: number, row: OutputTemplate) =>
        cnt > 0 ? (
          <Tooltip
            title={row.referencing_playbooks.map((p) => `${p.name} (#${p.id})`).join("、")}
          >
            <Tag color="blue">{cnt} 个剧本</Tag>
          </Tooltip>
        ) : (
          <Typography.Text type="secondary">未挂载</Typography.Text>
        ),
    },
    {
      title: "启用",
      dataIndex: "is_active",
      width: 80,
      render: (val: boolean, row: OutputTemplate) => (
        <Switch
          size="small"
          checked={val}
          loading={toggleActiveMut.isPending}
          onChange={(checked) => toggleActiveMut.mutate({ id: row.id, is_active: checked })}
        />
      ),
    },
    {
      title: "操作",
      key: "actions",
      width: 140,
      render: (_: unknown, row: OutputTemplate) => (
        <Space size={4}>
          <Button
            size="small"
            type="link"
            icon={<EditOutlined />}
            onClick={() => openEdit(row)}
          >
            编辑
          </Button>
          <Popconfirm
            title={
              row.referencing_playbook_count > 0
                ? "该模板正被剧本挂载，请先在相关剧本取消挂载后再删除"
                : "确认删除该共用输出模板？删除内置预设后不会自动重新生成，后续可通过“恢复内置预设”找回。"
            }
            onConfirm={() => deleteMut.mutate(row.id)}
            okButtonProps={{ disabled: row.referencing_playbook_count > 0 }}
          >
            <Button
              size="small"
              type="link"
              danger
              icon={<DeleteOutlined />}
            >
              删除
            </Button>
          </Popconfirm>
        </Space>
      ),
    },
  ];

  return (
    <>
      <Modal
        title="共用输出模板管理"
        open={open}
        onCancel={onClose}
        width={1060}
        footer={[
          <Button key="close" onClick={onClose}>
            关闭
          </Button>,
        ]}
      >
        <Alert
          type="info"
          showIcon
          style={{ marginBottom: 12 }}
          message="共用输出模板可跨多个协同剧本复选挂载。修改或停用模板仅影响后续新发起的运行，不影响正在执行中的剧本。"
        />
        <div
          style={{
            display: "flex",
            justifyContent: "space-between",
            marginBottom: 12,
          }}
        >
          <Space>
            <Button type="primary" icon={<PlusOutlined />} onClick={openCreate}>
              新建共用模板
            </Button>
            <Button
              icon={<ReloadOutlined />}
              loading={restoreMut.isPending}
              onClick={() => restoreMut.mutate()}
            >
              恢复内置预设
            </Button>
          </Space>
          <Typography.Text type="secondary">
            共 {data?.total ?? 0} 条模板
          </Typography.Text>
        </div>
        <Table
          rowKey="id"
          size="small"
          loading={isLoading}
          dataSource={data?.items ?? []}
          columns={columns}
          pagination={false}
        />
      </Modal>

      <Modal
        title={editing ? "编辑共用输出模板" : "新建共用输出模板"}
        open={editorOpen}
        onCancel={() => {
          setEditorOpen(false);
          setEditing(null);
        }}
        onOk={handleSubmit}
        confirmLoading={saveMut.isPending}
        width={680}
        okText="保存模板"
        cancelText="取消"
      >
        <Form form={form} layout="vertical">
          <Space style={{ width: "100%" }} size={12} align="start">
            <Form.Item
              name="name"
              label="模板名称"
              rules={[{ required: true, message: "请输入模板名称" }]}
              style={{ flex: 1, minWidth: 260 }}
            >
              <Input placeholder="例如：长修行防吞消息唤醒" />
            </Form.Item>
            <Form.Item
              name="code"
              label="模板唯一标识"
              rules={[{ required: true, message: "请输入英文或数字标识" }]}
              style={{ flex: 1, minWidth: 220 }}
            >
              <Input placeholder="例如：warmup_prevent_swallow" />
            </Form.Item>
          </Space>

          <Form.Item name="description" label="用途说明">
            <Input.TextArea rows={2} placeholder="简要说明该模板的适用场景与效果" />
          </Form.Item>

          <Space style={{ width: "100%" }} size={12} align="start">
            <Form.Item
              name="template_type"
              label="模板类型"
              rules={[{ required: true }]}
              style={{ width: 240 }}
            >
              <Select
                disabled={Boolean(editing && editing.referencing_playbook_count > 0)}
                onChange={handleTypeChange}
                options={[
                  { value: "pre_send_warmup", label: "首条发信前唤醒（防吞消息）" },
                  { value: "step_snippet", label: "通用步骤片段（前后追加）" },
                ]}
              />
            </Form.Item>
            <Form.Item
              name="default_mount_point"
              label="默认挂载位置"
              rules={[{ required: true }]}
              style={{ width: 220 }}
            >
              <Select
                options={
                  templateType === "pre_send_warmup"
                    ? [{ value: "before_first_send", label: "首条发信前" }]
                    : [
                        { value: "before_steps", label: "主流程开始前" },
                        { value: "after_steps", label: "主流程结束后" },
                      ]
                }
              />
            </Form.Item>
            <Form.Item
              name="is_active"
              label="启用状态"
              valuePropName="checked"
            >
              <Switch checkedChildren="启用" unCheckedChildren="停用" />
            </Form.Item>
          </Space>

          {templateType === "pre_send_warmup" ? (
            <Card size="small" title="首条发信前唤醒配置" style={{ marginBottom: 8 }}>
              <Space style={{ width: "100%" }} size={12} align="start">
                <Form.Item
                  name="pre_send_command"
                  label="唤醒消息内容"
                  rules={[{ required: true, message: "请输入唤醒消息内容" }]}
                  extra="每个参与账号在本次运行发出首条正式指令前，会先发送一次该消息"
                  style={{ flex: 1, minWidth: 260 }}
                >
                  <Input placeholder="例如：1" maxLength={200} />
                </Form.Item>
                <Form.Item
                  name="pre_send_delay_seconds"
                  label="唤醒后停顿（秒）"
                  rules={[{ required: true, message: "请输入停顿秒数" }]}
                  extra="支持 0~30 秒，推荐 1.5 秒"
                >
                  <InputNumber min={0} max={30} step={0.5} style={{ width: 140 }} />
                </Form.Item>
              </Space>
            </Card>
          ) : (
            <Card
              size="small"
              title="通用步骤片段（支持 1~10 条步骤）"
              extra={
                <Space size={8}>
                  <Segmented
                    size="small"
                    value={snippetMode}
                    onChange={(v) => handleSnippetModeSwitch(v as "visual" | "json")}
                    options={[
                      {
                        label: "简化表单",
                        value: "visual",
                        disabled: Boolean(snippetLockedReason),
                      },
                      { label: "无损 JSON", value: "json" },
                    ]}
                  />
                  {snippetMode === "visual" && (
                    <Button
                      size="small"
                      icon={<PlusOutlined />}
                      disabled={snippetSteps.length >= 10}
                      onClick={() =>
                        setSnippetSteps((prev) => [
                          ...prev,
                          {
                            id: `snip_${prev.length + 1}`,
                            type: "send_command",
                            target_role: "leader",
                            execution_mode: "single",
                            command: "",
                          },
                        ])
                      }
                    >
                      添加步骤
                    </Button>
                  )}
                </Space>
              }
            >
              {snippetLockedReason && (
                <Alert
                  type="warning"
                  showIcon
                  style={{ marginBottom: 10 }}
                  message="已启用无损 JSON 保护"
                  description={snippetLockedReason}
                />
              )}
              {snippetMode === "json" ? (
                <Input.TextArea
                  rows={10}
                  value={snippetJsonText}
                  onChange={(e) => setSnippetJsonText(e.target.value)}
                  style={{ fontFamily: "monospace", fontSize: 12 }}
                  placeholder='[{"id": "snip_1", "type": "send_command", "target_role": "leader", "command": ".收功"}]'
                />
              ) : (
                <Space direction="vertical" style={{ width: "100%" }} size={8}>
                  {snippetSteps.map((st, idx) => (
                    <Card
                      key={idx}
                      size="small"
                      type="inner"
                      title={`片段步骤 #${idx + 1}`}
                      extra={
                        snippetSteps.length > 1 && (
                          <Button
                            size="small"
                            type="link"
                            danger
                            onClick={() =>
                              setSnippetSteps((prev) => prev.filter((_, i) => i !== idx))
                            }
                          >
                            移除
                          </Button>
                        )
                      }
                    >
                      <Space wrap size={8} style={{ width: "100%" }}>
                        <Select
                          size="small"
                          style={{ width: 120 }}
                          value={st.type}
                          onChange={(val) =>
                            setSnippetSteps((prev) =>
                              prev.map((item, i) =>
                                i === idx ? { ...item, type: val } : item
                              )
                            )
                          }
                          options={[
                            { value: "send_command", label: "发送指令" },
                            { value: "wait", label: "固定等待" },
                          ]}
                        />
                        {st.type === "send_command" ? (
                          <>
                            <Input
                              size="small"
                              style={{ width: 130 }}
                              placeholder="目标角色名"
                              value={st.target_role}
                              onChange={(e) =>
                                setSnippetSteps((prev) =>
                                  prev.map((item, i) =>
                                    i === idx ? { ...item, target_role: e.target.value } : item
                                  )
                                )
                              }
                            />
                            <Select
                              size="small"
                              style={{ width: 120 }}
                              value={st.execution_mode ?? "single"}
                              onChange={(val) =>
                                setSnippetSteps((prev) =>
                                  prev.map((item, i) =>
                                    i === idx ? { ...item, execution_mode: val } : item
                                  )
                                )
                              }
                              options={[
                                { value: "single", label: "单账号发送" },
                                { value: "sequential", label: "依次发送" },
                              ]}
                            />
                            <Input
                              size="small"
                              style={{ width: 220 }}
                              placeholder="发送指令内容，例如：.收功"
                              value={st.command}
                              onChange={(e) =>
                                setSnippetSteps((prev) =>
                                  prev.map((item, i) =>
                                    i === idx ? { ...item, command: e.target.value } : item
                                  )
                                )
                              }
                            />
                          </>
                        ) : (
                          <Space size={4} align="center">
                            <InputNumber
                              size="small"
                              min={0}
                              max={3600}
                              value={st.duration_seconds ?? 5}
                              onChange={(val) =>
                                setSnippetSteps((prev) =>
                                  prev.map((item, i) =>
                                    i === idx ? { ...item, duration_seconds: Number(val ?? 0) } : item
                                  )
                                )
                              }
                            />
                            <Typography.Text type="secondary">秒</Typography.Text>
                          </Space>
                        )}
                      </Space>
                    </Card>
                  ))}
                </Space>
              )}
            </Card>
          )}
        </Form>
      </Modal>
    </>
  );
}
