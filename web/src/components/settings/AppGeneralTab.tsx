import { useEffect, useRef } from "react";
import {
  Alert,
  AutoComplete,
  Button,
  Card,
  Divider,
  Form,
  Input,
  InputNumber,
  Popconfirm,
  Space,
  Tag,
  Typography,
  message,
} from "antd";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useNavigate } from "react-router-dom";
import {
  extractApiErrorMessage,
  fetchAppGeneralSettings,
  updateAppGeneralSettings,
  type AppGeneralSettingsUpdatePayload,
} from "../../api/systemSettings";
import { useAuth } from "../../contexts/AuthContext";

const COMMON_TIMEZONES = [
  "Asia/Shanghai",
  "Asia/Hong_Kong",
  "Asia/Taipei",
  "Asia/Tokyo",
  "Asia/Singapore",
  "UTC",
  "America/New_York",
  "America/Los_Angeles",
  "Europe/London",
];

type AppGeneralFormValues = {
  app_name: string;
  app_timezone: string;
  telegram_api_id: number;
  telegram_api_hash?: string;
};

export function AppGeneralTab() {
  const [form] = Form.useForm<AppGeneralFormValues>();
  const initializedRef = useRef(false);
  const queryClient = useQueryClient();
  const navigate = useNavigate();
  const { isDefaultPassword } = useAuth();
  const [messageApi, contextHolder] = message.useMessage();

  const { data, isLoading } = useQuery({
    queryKey: ["system-settings", "app-general"],
    queryFn: fetchAppGeneralSettings,
  });

  useEffect(() => {
    if (data && !initializedRef.current) {
      form.setFieldsValue({
        app_name: data.app_name,
        app_timezone: data.app_timezone,
        telegram_api_id: data.telegram_api_id,
        telegram_api_hash: "",
      });
      initializedRef.current = true;
    }
  }, [data, form]);

  const saveMutation = useMutation({
    mutationFn: (payload: AppGeneralSettingsUpdatePayload) =>
      updateAppGeneralSettings(payload),
    onSuccess: (updated, vars) => {
      const isIsolatedHashAction = Boolean(
        vars.clear_telegram_api_hash || vars.restore_telegram_api_hash_from_env,
      );
      if (isIsolatedHashAction) {
        // CR-CODE-05：清空/恢复 Hash 严格隔离，仅清空密码框，绝不覆写用户在基础字段中的未保存草稿
        form.setFieldValue("telegram_api_hash", "");
      } else {
        form.setFieldsValue({
          app_name: updated.app_name,
          app_timezone: updated.app_timezone,
          telegram_api_id: updated.telegram_api_id,
          telegram_api_hash: "",
        });
      }
      queryClient.setQueryData(["system-settings", "app-general"], updated);
      // 主动刷新公开品牌缓存，即时更新标题栏、侧边栏与登录页
      queryClient.invalidateQueries({ queryKey: ["system-settings", "public"] });
      if (vars.clear_telegram_api_hash) {
        messageApi.success("已清空并禁用 TELEGRAM_API_HASH（未改动上方未保存的基础表单草稿）");
      } else if (vars.restore_telegram_api_hash_from_env) {
        messageApi.success("已从环境变量恢复并加密保存 TELEGRAM_API_HASH（未改动上方未保存草稿）");
      } else {
        messageApi.success("基础与 Telegram API 设置已保存");
      }
    },
    onError: (err) => {
      messageApi.error(extractApiErrorMessage(err, "保存基础设置失败"));
    },
  });

  const handleSave = (values: AppGeneralFormValues) => {
    const payload: AppGeneralSettingsUpdatePayload = {
      app_name: (values.app_name || "").trim(),
      app_timezone: (values.app_timezone || "").trim(),
      telegram_api_id: Math.trunc(Number(values.telegram_api_id ?? 0)),
      telegram_api_hash:
        values.telegram_api_hash && values.telegram_api_hash.length > 0
          ? values.telegram_api_hash
          : null,
    };
    saveMutation.mutate(payload);
  };

  const handleClearHash = () => {
    if (!data) return;
    // CR-CODE-05：严格按已保存的服务端基线值提交，严禁夹带用户正在编辑的名称/时区/API ID 草稿
    saveMutation.mutate({
      app_name: data.app_name,
      app_timezone: data.app_timezone,
      telegram_api_id: data.telegram_api_id,
      clear_telegram_api_hash: true,
    });
  };

  const handleRestoreHashFromEnv = () => {
    if (!data) return;
    // CR-CODE-05：严格按已保存的服务端基线值提交，严禁夹带用户正在编辑的名称/时区/API ID 草稿
    saveMutation.mutate({
      app_name: data.app_name,
      app_timezone: data.app_timezone,
      telegram_api_id: data.telegram_api_id,
      restore_telegram_api_hash_from_env: true,
    });
  };

  const handleRestoreNonSecretDefaults = () => {
    if (!data?.env_defaults) return;
    saveMutation.mutate({
      app_name: data.env_defaults.app_name,
      app_timezone: data.env_defaults.app_timezone,
      telegram_api_id: data.env_defaults.telegram_api_id,
      telegram_api_hash: null,
    });
  };

  return (
    <Space direction="vertical" size="middle" style={{ width: "100%" }}>
      {contextHolder}

      {isDefaultPassword && (
        <Alert
          type="warning"
          showIcon
          message="当前默认管理员仍在使用初始弱密码（admin123）"
          description="无 .env 首次启动默认创建内置管理员账号。为防止后台被未授权访问，请立即前往「管理员管理」修改密码，改密后该提醒将自动消失。"
          action={
            <Button
              size="small"
              type="primary"
              danger
              onClick={() => navigate("/admin-users")}
            >
              前往改密
            </Button>
          }
        />
      )}

      <Card
        loading={isLoading && !data}
        title="基础展示、时区与 Telegram API"
        extra={
          <Space size={6} wrap>
            <Tag color="green">应用名称 / Telegram API：即时热生效</Tag>
            <Tag color="orange">时区：需重启完全生效</Tag>
          </Space>
        }
      >
        <Form
          form={form}
          layout="vertical"
          onFinish={handleSave}
          style={{ maxWidth: 680 }}
        >
          <Form.Item
            name="app_name"
            label={
              <Space size={6}>
                <span>应用名称（APP_NAME）</span>
                <Tag color="green">即时热生效</Tag>
              </Space>
            }
            rules={[
              { required: true, message: "请输入应用名称（1 ~ 60 字符）" },
              {
                validator: (_, val) => {
                  const trimmed = String(val || "").trim();
                  if (trimmed.length >= 1 && trimmed.length <= 60) {
                    return Promise.resolve();
                  }
                  return Promise.reject(new Error("应用名称去除首尾空格后需为 1 ~ 60 个字符"));
                },
              },
            ]}
            extra="保存后立即同步更新侧边栏、登录页标题与浏览器页签标题。"
          >
            <Input maxLength={60} placeholder="例如：凡人修仙助手" />
          </Form.Item>

          <Form.Item
            name="app_timezone"
            label={
              <Space size={6}>
                <span>应用与调度时区（APP_TIMEZONE）</span>
                <Tag color="orange">需重启完全生效</Tag>
              </Space>
            }
            rules={[{ required: true, message: "请输入合法的 IANA 时区名称" }]}
            extra="保存后会刷新当前进程同步时区镜像；已加载的 APScheduler 定时任务需重启容器后按新时区完全生效。"
          >
            <AutoComplete
              options={COMMON_TIMEZONES.map((tz) => ({ value: tz }))}
              placeholder="例如：Asia/Shanghai 或 UTC"
              filterOption={(inputValue, option) =>
                String(option?.value ?? "")
                  .toLowerCase()
                  .includes(inputValue.toLowerCase())
              }
            />
          </Form.Item>

          <Divider orientation="left" plain>
            Telegram 客户端 API 凭据（新连接即时生效）
          </Divider>

          <Alert
            type="info"
            showIcon
            style={{ marginBottom: 16 }}
            message="安全与清空禁用说明"
            description="TELEGRAM_API_HASH 使用后端持久化加密密钥（Fernet）加密落库，全链路永不回显明文。留空输入框保存将保持当前值不变；点击「清空并禁用」后会持久化为禁用态，重启亦不会自动回退读取环境变量，仅点击「从环境变量恢复」才会重新采纳环境变量值。"
          />

          <Form.Item
            name="telegram_api_id"
            label={
              <Space size={6}>
                <span>Telegram API ID</span>
                <Tag color="green">即时热生效</Tag>
              </Space>
            }
            rules={[{ required: true, message: "请输入非负整数（0 表示未配置/禁用）" }]}
          >
            <InputNumber
              min={0}
              max={2147483647}
              precision={0}
              style={{ width: 260 }}
              placeholder="0"
            />
          </Form.Item>

          <Form.Item
            label="当前 TELEGRAM_API_HASH 状态"
            style={{ marginBottom: 12 }}
          >
            <Space wrap>
              {data?.telegram_api_hash_configured ? (
                <>
                  <Tag color="green">已配置（加密存储）</Tag>
                  <Typography.Text code>{data.telegram_api_hash_masked}</Typography.Text>
                </>
              ) : (
                <Tag color="default">未配置 / 已清空禁用</Tag>
              )}
              <Popconfirm
                title="确认清空并禁用 TELEGRAM_API_HASH？"
                description="仅清空 TELEGRAM_API_HASH（不会提交或覆盖上方未保存的基础表单草稿）。清空后新建 Telegram 连接将被拒绝，重启不会回退环境变量。"
                onConfirm={handleClearHash}
                disabled={!data?.telegram_api_hash_configured || saveMutation.isPending}
              >
                <Button
                  size="small"
                  danger
                  disabled={!data?.telegram_api_hash_configured}
                  loading={saveMutation.isPending}
                >
                  清空并禁用
                </Button>
              </Popconfirm>
              {data?.env_defaults?.telegram_api_hash_configured && (
                <Popconfirm
                  title="确认从环境变量恢复 TELEGRAM_API_HASH？"
                  description="仅由后端内部读取环境变量并加密写入 TELEGRAM_API_HASH（不会提交或覆盖上方未保存的基础表单草稿）。"
                  onConfirm={handleRestoreHashFromEnv}
                  disabled={saveMutation.isPending}
                >
                  <Button size="small" loading={saveMutation.isPending}>
                    从环境变量恢复
                  </Button>
                </Popconfirm>
              )}
            </Space>
          </Form.Item>

          <Form.Item
            name="telegram_api_hash"
            label="更新 TELEGRAM_API_HASH（留空则保持原值）"
            rules={[
              {
                validator: (_, val) => {
                  if (!val) return Promise.resolve();
                  const str = String(val);
                  if (str.length < 16 || str.length > 128 || /\s/.test(str)) {
                    return Promise.reject(
                      new Error("需为 16 ~ 128 位不含空白字符的可见 ASCII 字符串"),
                    );
                  }
                  return Promise.resolve();
                },
              },
            ]}
          >
            <Input.Password
              autoComplete="new-password"
              placeholder="留空保持原值；输入新 API Hash 以覆盖更新"
            />
          </Form.Item>

          {data?.env_defaults && (
            <div style={{ marginBottom: 14, color: "#888", fontSize: 12 }}>
              环境变量基线默认值：名称 {data.env_defaults.app_name} / 时区{" "}
              {data.env_defaults.app_timezone} / API ID {data.env_defaults.telegram_api_id} /
              Env API Hash {data.env_defaults.telegram_api_hash_configured ? "已提供" : "未设置"}
            </div>
          )}

          <Space wrap>
            <Button type="primary" htmlType="submit" loading={saveMutation.isPending}>
              保存基础设置
            </Button>
            <Button
              onClick={handleRestoreNonSecretDefaults}
              disabled={!data?.env_defaults}
              loading={saveMutation.isPending}
            >
              恢复名称/时区/API ID 默认值
            </Button>
          </Space>
        </Form>
      </Card>
    </Space>
  );
}
