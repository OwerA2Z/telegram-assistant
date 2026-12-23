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
  { label: "DEBUG（详细调试）", value: "DEBUG" },
  { label: "INFO（常规运行）", value: "INFO" },
  { label: "WARNING（仅告警与错误）", value: "WARNING" },
  { label: "ERROR（仅错误）", value: "ERROR" },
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
        title="应用日志策略"
        extra={<Tag color="green">即时热生效</Tag>}
      >
        <Alert
          type="info"
          showIcon
          style={{ marginBottom: 16 }}
          message="热重配说明"
          description="保存后将精准替换当前进程受控的标准输出与按天滚动文件日志 Sink，不会产生重复日志。若容器日志目录只读或不可写，将自动降级为仅标准输出 stdout，不影响主业务运行。"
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
            label="日志级别（LOG_LEVEL）"
            rules={[{ required: true, message: "请选择日志级别" }]}
          >
            <Select options={LOG_LEVEL_OPTIONS} />
          </Form.Item>

          <Form.Item
            name="log_retention_days"
            label="本地文件日志保留天数（1 ~ 365 天）"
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
