import { useEffect, useRef, useState } from "react";
import {
  Alert,
  Button,
  Card,
  Divider,
  Form,
  Input,
  InputNumber,
  Popconfirm,
  Space,
  Switch,
  Tag,
  Typography,
  message,
} from "antd";
import {
  ApiOutlined,
  CheckCircleOutlined,
  CloseCircleOutlined,
  RobotOutlined,
} from "@ant-design/icons";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import {
  extractApiErrorMessage,
  fetchAiDiagnosisSettings,
  patchAiDiagnosisSettings,
  testAiDiagnosisConnection,
  type AiDiagnosisSettingsPatchPayload,
  type AiDiagnosisTestPayload,
  type AiDiagnosisTestResult,
} from "../../api/systemSettings";

type AiDiagnosisFormValues = {
  dify_base_url: string;
  dify_api_key?: string;
  dify_timeout_seconds: number;
  dify_max_logs: number;
  dify_max_chars: number;
};

const QUICK_URL_EXAMPLES = [
  { label: "Dify Cloud", url: "https://api.dify.ai/v1" },
  { label: "Docker 宿主机", url: "http://host.docker.internal:18088/v1" },
  { label: "本机服务", url: "http://127.0.0.1:18088/v1" },
];

export function AiDiagnosisTab() {
  const [form] = Form.useForm<AiDiagnosisFormValues>();
  const initializedRef = useRef(false);
  const queryClient = useQueryClient();
  const [messageApi, contextHolder] = message.useMessage();
  const [testResult, setTestResult] = useState<AiDiagnosisTestResult | null>(null);

  const { data, isLoading } = useQuery({
    queryKey: ["system-settings", "ai-diagnosis"],
    queryFn: fetchAiDiagnosisSettings,
  });

  useEffect(() => {
    if (data && !initializedRef.current) {
      form.setFieldsValue({
        dify_base_url: data.dify_base_url,
        dify_api_key: "",
        dify_timeout_seconds: data.dify_timeout_seconds,
        dify_max_logs: data.dify_max_logs,
        dify_max_chars: data.dify_max_chars,
      });
      initializedRef.current = true;
    }
  }, [data, form]);

  const syncCaches = (updated: typeof data) => {
    if (!updated) return;
    queryClient.setQueryData(["system-settings", "ai-diagnosis"], updated);
    queryClient.invalidateQueries({ queryKey: ["ai-status"] });
  };

  // D4 & CR-03：顶部独立即时开关，仅 PATCH dify_enabled，绝不覆写其他页签最新保存的 URL/Key/预算，也不改动本地草稿
  const toggleMutation = useMutation({
    mutationFn: (payload: AiDiagnosisSettingsPatchPayload) =>
      patchAiDiagnosisSettings(payload),
    onSuccess: (updated) => {
      syncCaches(updated);
      messageApi.success(
        updated.dify_enabled
          ? "已开启 AI 日志诊断（零重启即时生效，未改动下方草稿）"
          : "已关闭 AI 日志诊断（零重启即时生效，未改动下方草稿）",
      );
    },
    onError: (err) => {
      messageApi.error(extractApiErrorMessage(err, "切换 AI 诊断开关失败"));
    },
  });

  const saveMutation = useMutation({
    mutationFn: (payload: AiDiagnosisSettingsPatchPayload) =>
      patchAiDiagnosisSettings(payload),
    onSuccess: (updated, vars) => {
      const isIsolatedKeyAction = Boolean(
        vars.clear_api_key || vars.restore_api_key_from_env,
      );
      if (isIsolatedKeyAction) {
        // 密钥独立操作严格隔离：仅清空密码框，绝不覆写用户在 URL/参数中的未保存草稿
        form.setFieldValue("dify_api_key", "");
      } else {
        form.setFieldsValue({
          dify_base_url: updated.dify_base_url,
          dify_api_key: "",
          dify_timeout_seconds: updated.dify_timeout_seconds,
          dify_max_logs: updated.dify_max_logs,
          dify_max_chars: updated.dify_max_chars,
        });
      }
      syncCaches(updated);
      if (vars.clear_api_key) {
        messageApi.success("已清空 Dify API Key（未改动上方未保存表单草稿）");
      } else if (vars.restore_api_key_from_env) {
        messageApi.success("已从环境变量恢复并加密保存 Dify API Key（未改动未保存草稿）");
      } else {
        messageApi.success("AI 诊断接入设置已保存并即时生效");
      }
    },
    onError: (err) => {
      messageApi.error(extractApiErrorMessage(err, "保存 AI 诊断设置失败"));
    },
  });

  const testMutation = useMutation({
    mutationFn: (payload: AiDiagnosisTestPayload) => testAiDiagnosisConnection(payload),
    onSuccess: (res) => {
      setTestResult(res);
      if (res.ok) {
        messageApi.success(`连通性测试通过（${res.elapsed_ms} ms）`);
      } else {
        messageApi.warning(res.message || "连通性测试未通过");
      }
    },
    onError: (err) => {
      const msg = extractApiErrorMessage(err, "连通性测试请求失败");
      setTestResult({
        ok: false,
        http_status: null,
        elapsed_ms: 0,
        normalized_base_url: "",
        message: msg,
        error_code: "request_error",
      });
      messageApi.error(msg);
    },
  });

  const isBusy = toggleMutation.isPending || saveMutation.isPending;

  const handleInstantToggle = (checked: boolean) => {
    if (!data || isBusy) return;
    toggleMutation.mutate({ dify_enabled: checked });
  };

  const handleSave = (values: AiDiagnosisFormValues) => {
    if (!data) return;
    saveMutation.mutate({
      dify_base_url: (values.dify_base_url || "").trim(),
      dify_api_key:
        values.dify_api_key && values.dify_api_key.length > 0
          ? values.dify_api_key
          : null,
      dify_timeout_seconds: Math.trunc(Number(values.dify_timeout_seconds ?? 45)),
      dify_max_logs: Math.trunc(Number(values.dify_max_logs ?? 30)),
      dify_max_chars: Math.trunc(Number(values.dify_max_chars ?? 24000)),
    });
  };

  const handleClearKey = () => {
    if (!data || isBusy) return;
    saveMutation.mutate({ clear_api_key: true });
  };

  const handleRestoreKeyFromEnv = () => {
    if (!data || isBusy) return;
    saveMutation.mutate({ restore_api_key_from_env: true });
  };

  const handleTestConnection = () => {
    const values = form.getFieldsValue();
    const rawTimeout = Number(values.dify_timeout_seconds ?? data?.dify_timeout_seconds ?? 45);
    const boundedTimeout = Number.isFinite(rawTimeout)
      ? Math.min(120, Math.max(5, Math.trunc(rawTimeout)))
      : 45;
    setTestResult(null);
    testMutation.mutate({
      dify_base_url: (values.dify_base_url || "").trim(),
      dify_api_key:
        values.dify_api_key && values.dify_api_key.length > 0
          ? values.dify_api_key
          : null,
      timeout_seconds: boundedTimeout,
    });
  };

  const renderStatusTag = () => {
    if (!data) return null;
    if (!data.dify_enabled) {
      return <Tag color="default">未启用</Tag>;
    }
    if (data.configured) {
      return (
        <Tag icon={<CheckCircleOutlined />} color="green">
          已启用且就绪
        </Tag>
      );
    }
    return (
      <Tag icon={<CloseCircleOutlined />} color="orange">
        已启用但配置不完整
      </Tag>
    );
  };

  return (
    <Space direction="vertical" size="middle" style={{ width: "100%" }}>
      {contextHolder}

      <Card
        loading={isLoading && !data}
        title={
          <Space size={8} wrap>
            <RobotOutlined />
            <span>AI 发送日志失败诊断（Dify Workflow）</span>
            {renderStatusTag()}
            {data && (
              <Tag color={data.source === "db" ? "blue" : "geekblue"}>
                {data.source === "db" ? "系统设置数据库生效" : "环境变量默认兜底"}
              </Tag>
            )}
          </Space>
        }
        extra={
          <Space size={10}>
            <Typography.Text strong>启用 AI 日志诊断</Typography.Text>
            <Switch
              checked={Boolean(data?.dify_enabled)}
              loading={toggleMutation.isPending}
              disabled={!data || saveMutation.isPending}
              checkedChildren="开启"
              unCheckedChildren="关闭"
              onChange={handleInstantToggle}
            />
          </Space>
        }
      >
        <Alert
          type="info"
          showIcon
          message="零重启即时生效与安全说明"
          description="上方总开关拨动即刻生效，仅更新启停状态且绝不提交或覆盖下方未保存草稿。API Key 在服务端使用 Fernet 加密存库、页面仅展示脱敏掩码；未在后台保存过时自动以 .env 作为默认兜底；关闭开关或上游异常时，发送日志与调度主链路 100% 不受影响。"
        />
      </Card>

      <Card
        loading={isLoading && !data}
        title="Dify Workflow 接入与调用预算参数"
        extra={<Tag color="green">保存即生效（无需重启）</Tag>}
      >
        <Form
          form={form}
          layout="vertical"
          onFinish={handleSave}
          style={{ maxWidth: 720 }}
        >
          <Form.Item
            name="dify_base_url"
            label="Dify API Base URL"
            rules={[
              {
                validator: (_, val) => {
                  const trimmed = String(val || "").trim();
                  if (!trimmed) return Promise.resolve();
                  if (/\s/.test(trimmed)) {
                    return Promise.reject(new Error("地址不能包含空白字符"));
                  }
                  if (!/^https?:\/\//i.test(trimmed)) {
                    return Promise.reject(
                      new Error("仅支持 http:// 或 https:// 协议地址"),
                    );
                  }
                  return Promise.resolve();
                },
              },
            ]}
            extra={
              <Space direction="vertical" size={4} style={{ marginTop: 4 }}>
                <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                  保存时自动去除尾斜杠并补齐 <Typography.Text code>/v1</Typography.Text>；已内置防 SSRF 护栏（拦截嵌入式凭据与云元数据地址，放行 Dify Cloud 与本机/Docker 地址）。
                </Typography.Text>
                <Space size={6} wrap>
                  <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                    快捷填入示例：
                  </Typography.Text>
                  {QUICK_URL_EXAMPLES.map((item) => (
                    <Button
                      key={item.label}
                      size="small"
                      type="link"
                      style={{ padding: 0, height: "auto", fontSize: 12 }}
                      onClick={() => form.setFieldValue("dify_base_url", item.url)}
                    >
                      {item.label}（{item.url}）
                    </Button>
                  ))}
                </Space>
              </Space>
            }
          >
            <Input
              placeholder="例如：https://api.dify.ai/v1 或 http://host.docker.internal:18088/v1"
              allowClear
            />
          </Form.Item>

          <Form.Item label="当前 API Key 状态" style={{ marginBottom: 12 }}>
            <Space wrap>
              {data?.api_key_decrypt_error ? (
                <>
                  <Tag color="red">密文无法解密（需重新保存）</Tag>
                  <Typography.Text type="danger" code>
                    {data.api_key_masked}
                  </Typography.Text>
                </>
              ) : data?.has_api_key ? (
                <>
                  <Tag color="green">已配置（加密存储）</Tag>
                  <Typography.Text code>{data.api_key_masked}</Typography.Text>
                </>
              ) : (
                <Tag color="default">未配置 / 已清空</Tag>
              )}

              {data?.has_api_key && (
                <Popconfirm
                  title="确认清空 Dify API Key？"
                  description="仅清空数据库中的 Dify API Key（不会提交或覆盖未保存的表单草稿）。清空后不会自动回退 .env，需重新输入或点击「从环境变量恢复」。"
                  onConfirm={handleClearKey}
                  disabled={isBusy}
                >
                  <Button
                    size="small"
                    danger
                    loading={saveMutation.isPending}
                    disabled={isBusy}
                  >
                    清空密钥
                  </Button>
                </Popconfirm>
              )}

              {data?.env_defaults?.has_api_key && (
                <Popconfirm
                  title="确认从环境变量恢复 Dify API Key？"
                  description="仅由后端内部读取 .env 中的 DIFY_API_KEY 并加密写入数据库（不会提交或覆盖未保存草稿）。"
                  onConfirm={handleRestoreKeyFromEnv}
                  disabled={isBusy}
                >
                  <Button
                    size="small"
                    loading={saveMutation.isPending}
                    disabled={isBusy}
                  >
                    从环境变量恢复
                  </Button>
                </Popconfirm>
              )}
            </Space>
          </Form.Item>

          <Form.Item
            name="dify_api_key"
            label="更新 Dify Workflow App API Key（留空则保持原密钥不变）"
            rules={[
              {
                validator: (_, val) => {
                  if (!val) return Promise.resolve();
                  const str = String(val);
                  if (
                    str.length < 8 ||
                    str.length > 256 ||
                    /[^\x21-\x7E]/.test(str)
                  ) {
                    return Promise.reject(
                      new Error("需为 8 ~ 256 位不含空白字符的可见 ASCII 字符串"),
                    );
                  }
                  return Promise.resolve();
                },
              },
            ]}
            extra="在 Dify Workflow 应用 →「访问 API」中创建并复制以 app- 开头的密钥。"
          >
            <Input.Password
              autoComplete="new-password"
              placeholder="留空保持原密钥不变；输入新 API Key 以覆盖更新"
            />
          </Form.Item>

          <Divider orientation="left" plain>
            诊断请求预算与超时限制
          </Divider>

          <Space size="large" wrap align="start">
            <Form.Item
              name="dify_timeout_seconds"
              label="单次诊断超时（秒）"
              rules={[{ required: true, message: "请输入 5 ~ 120 之间的整数" }]}
              extra="范围：5 ~ 120 秒（默认 45 秒）"
            >
              <InputNumber min={5} max={120} precision={0} style={{ width: 180 }} />
            </Form.Item>

            <Form.Item
              name="dify_max_logs"
              label="最大分析日志条数"
              rules={[{ required: true, message: "请输入 1 ~ 100 之间的整数" }]}
              extra="范围：1 ~ 100 条（默认 30 条）"
            >
              <InputNumber min={1} max={100} precision={0} style={{ width: 180 }} />
            </Form.Item>

            <Form.Item
              name="dify_max_chars"
              label="最大脱敏字符预算"
              rules={[{ required: true, message: "请输入 4000 ~ 60000 之间的整数" }]}
              extra="范围：4000 ~ 60000 字符（默认 24000）"
            >
              <InputNumber
                min={4000}
                max={60000}
                step={1000}
                precision={0}
                style={{ width: 200 }}
              />
            </Form.Item>
          </Space>

          {data?.env_defaults && (
            <div style={{ marginBottom: 14, color: "#888", fontSize: 12 }}>
              .env 默认兜底参考：启用 {data.env_defaults.dify_enabled ? "是" : "否"} / Base URL{" "}
              {data.env_defaults.dify_base_url || "未设置"} / Env API Key{" "}
              {data.env_defaults.has_api_key ? "已提供" : "未设置"} / 超时{" "}
              {data.env_defaults.dify_timeout_seconds}s / 条数 {data.env_defaults.dify_max_logs} /
              字符 {data.env_defaults.dify_max_chars}
            </div>
          )}

          {testResult && (
            <Alert
              style={{ marginBottom: 16 }}
              type={testResult.ok ? "success" : "error"}
              showIcon
              message={
                <Space wrap size={6}>
                  <span>{testResult.ok ? "连通性测试通过" : "连通性测试未通过"}</span>
                  {testResult.http_status !== null && (
                    <Tag color={testResult.ok ? "green" : "red"}>
                      HTTP {testResult.http_status}
                    </Tag>
                  )}
                  <Tag>{testResult.elapsed_ms} ms</Tag>
                </Space>
              }
              description={
                <Space direction="vertical" size={2}>
                  <Typography.Text>{testResult.message}</Typography.Text>
                  {testResult.normalized_base_url && (
                    <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                      探测地址：<Typography.Text code>{testResult.normalized_base_url}/parameters</Typography.Text>
                    </Typography.Text>
                  )}
                </Space>
              }
            />
          )}

          <Space wrap>
            <Button
              type="primary"
              htmlType="submit"
              loading={saveMutation.isPending}
              disabled={toggleMutation.isPending}
            >
              保存 AI 诊断设置
            </Button>
            <Button
              icon={<ApiOutlined />}
              onClick={handleTestConnection}
              loading={testMutation.isPending}
              disabled={!data}
            >
              测试连通性
            </Button>
          </Space>
        </Form>
      </Card>
    </Space>
  );
}
