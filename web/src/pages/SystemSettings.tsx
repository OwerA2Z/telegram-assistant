import { useEffect } from "react";
import { Button, Card, Form, InputNumber, message, Space } from "antd";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import {
  fetchTelegramTaskQueueSettings,
  updateTelegramTaskQueueSettings,
  type TelegramTaskQueueSettings,
} from "../api/systemSettings";

export function SystemSettings() {
  const [form] = Form.useForm<TelegramTaskQueueSettings>();
  const qc = useQueryClient();

  const { data, isLoading } = useQuery({
    queryKey: ["system-settings", "telegram-task-queue"],
    queryFn: fetchTelegramTaskQueueSettings,
  });

  useEffect(() => {
    if (data) {
      form.setFieldsValue(data);
    }
  }, [data, form]);

  const updateMut = useMutation({
    mutationFn: updateTelegramTaskQueueSettings,
    onSuccess: (data) => {
      form.setFieldsValue(data);
      qc.invalidateQueries({ queryKey: ["system-settings", "telegram-task-queue"] });
      message.success("队列设置已保存");
    },
  });

  const onFinish = (values: TelegramTaskQueueSettings) => {
    updateMut.mutate(values);
  };

  return (
    <div>
      <h2>系统设置</h2>
      <Card loading={isLoading} title="Telegram 任务队列">
        <div style={{ marginBottom: 16, color: "#666" }}>
          这里配置的是“同一发送账号下，前一个任务完成后，后一个排队任务真正开始前”的随机等待区间。
          该设置只作用于账号排队，不影响任务自身的随机延迟和消息间隔。
        </div>
        <Form form={form} layout="vertical" onFinish={onFinish}>
          <Space style={{ width: "100%" }} size="middle" align="start">
            <Form.Item
              name="queue_delay_min"
              label="排队后最小随机等待(秒)"
              rules={[{ required: true, message: "请输入最小等待秒数" }]}
              style={{ flex: 1 }}
            >
              <InputNumber min={0} max={86400} precision={2} style={{ width: "100%" }} />
            </Form.Item>
            <Form.Item
              name="queue_delay_max"
              label="排队后最大随机等待(秒)"
              rules={[{ required: true, message: "请输入最大等待秒数" }]}
              style={{ flex: 1 }}
            >
              <InputNumber min={0} max={86400} precision={2} style={{ width: "100%" }} />
            </Form.Item>
          </Space>
          <div style={{ marginBottom: 16, color: "#666", fontSize: 12 }}>
            若最大值小于最小值，后端会自动校正为与最小值相同。
          </div>
          <Button type="primary" htmlType="submit" loading={updateMut.isPending}>
            保存设置
          </Button>
        </Form>
      </Card>
    </div>
  );
}
