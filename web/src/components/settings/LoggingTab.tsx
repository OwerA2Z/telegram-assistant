import { useEffect, useRef } from "react";
import { Alert, Button, Card, Form, InputNumber, Select, Space, Tag, message } from "antd";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import {
  extractApiErrorMessage,
  fetchLoggingSettings,
  updateLoggingSettings,
  type LoggingConfigValues,
} from "../../api/systemSettings";

const LOG_LEVEL_OPTIONS = [
  { label: "详细调试（DEBUG）", value: "DEBUG" },
  { label: "常规记录（INFO，推荐）", value: "INFO" },
  { label: "仅警告与错误（WARNING）", value: "WARNING" },
  { label: "仅错误信息（ERROR）", value: "ERROR" },
];

export function LoggingTab() {
  const [form] = Form.useForm<LoggingConfigValues>();
  const initializedRef = useRef(false);
  const queryClient = useQueryClient();
  const [messageApi, contextHolder] = message.useMessage();

  const { data, isLoading } = useQuery({
    queryKey: ["system-settings", "logging"],
    queryFn: fetchLoggingSettings,
  });

  useEffect(() => {
    if (data && !initializedRef.current) {
      form.setFieldsValue({
        log_level: data.log_level,
        log_retention_days: data.log_retention_days,
      });
      initializedRef.current = true;
    }
  }, [data, form]);

  const mutation = useMutation({
    mutationFn: (payload: LoggingConfigValues) => updateLoggingSettings(payload),
    onSuccess: (updated) => {
      form.setFieldsValue({
        log_level: updated.log_level,
        log_retention_days: updated.log_retention_days,
      });
      queryClient.setQueryData(["system-settings", "logging"], updated);
      messageApi.success("日志策略已保存并即时热生效");
    },
    onError: (err) => messageApi.error(extractApiErrorMessage(err, "保存日志策略失败")),
  });

  return (
    <Space direction="vertical" size="middle" style={{ width: "100%" }}>
      {contextHolder}
      <Card
        loading={isLoading && !data}
        title="运行日志设置"
        extra={<Tag color="green">保存即生效</Tag>}
      >
        <Alert
          type="info"
          showIcon
          style={{ marginBottom: 16 }}
          message="即时生效说明"
          description="保存后立即按新级别和保留天数记录运行日志，无需重启服务；如果容器日志目录没有写入权限，会自动改为仅输出到控制台，不影响正常发送。"
        />

        <Form
          form={form}
          layout="vertical"
          style={{ maxWidth: 460 }}
          onFinish={(values) =>
            mutation.mutate({
              log_level: values.log_level,
              log_retention_days: Math.trunc(Number(values.log_retention_days)),
            })
          }
        >
          <Form.Item
            name="log_level"
            label="日志记录详细程度"
            rules={[{ required: true, message: "请选择日志记录级别" }]}
          >
            <Select options={LOG_LEVEL_OPTIONS} />
          </Form.Item>

          <Form.Item
            name="log_retention_days"
            label="日志文件保留天数（1 ~ 365 天）"
            rules={[{ required: true, message: "请输入 1 ~ 365 之间的整数" }]}
          >
            <InputNumber min={1} max={365} precision={0} style={{ width: 220 }} />
          </Form.Item>

          {data?.env_defaults && (
            <div style={{ marginBottom: 14, color: "#888", fontSize: 12 }}>
              环境变量默认值：级别 {data.env_defaults.log_level} / 保留{" "}
              {data.env_defaults.log_retention_days} 天
            </div>
          )}

          <Space>
            <Button type="primary" htmlType="submit" loading={mutation.isPending}>
              保存日志策略
            </Button>
            <Button
              onClick={() => data?.env_defaults && mutation.mutate(data.env_defaults)}
              disabled={!data?.env_defaults}
              loading={mutation.isPending}
            >
              恢复默认
            </Button>
          </Space>
        </Form>
      </Card>
    </Space>
  );
}
