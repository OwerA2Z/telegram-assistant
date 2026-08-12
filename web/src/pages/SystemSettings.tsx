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
  const queryClient = useQueryClient();
  const { data, isLoading } = useQuery({
    queryKey: ["system-settings", "telegram-task-queue"],
    queryFn: fetchTelegramTaskQueueSettings,
  });

  useEffect(() => {
    if (data) form.setFieldsValue(data);
  }, [data, form]);

  const mutation = useMutation({
    mutationFn: updateTelegramTaskQueueSettings,
    onSuccess: (value) => {
      form.setFieldsValue(value);
      queryClient.invalidateQueries({ queryKey: ["system-settings", "telegram-task-queue"] });
      message.success("队列设置已保存");
    },
  });

  return (
    <div>
      <h2>系统设置</h2>
      <Card loading={isLoading} title="Telegram 任务队列">
        <div style={{ marginBottom: 16, color: "#666" }}>
          前一个任务完成后，后一个同账号任务才会进入这个随机等待区间。等待时间保存在队列记录中，服务重启不会丢失。
        </div>
        <Form form={form} layout="vertical" onFinish={(values) => mutation.mutate(values)}>
          <Space style={{ width: "100%" }} size="middle" align="start">
            <Form.Item name="queue_delay_min" label="最小等待(秒)" rules={[{ required: true }]}>
              <InputNumber min={0} max={86400} precision={2} style={{ width: "100%" }} />
            </Form.Item>
            <Form.Item name="queue_delay_max" label="最大等待(秒)" rules={[{ required: true }]}>
              <InputNumber min={0} max={86400} precision={2} style={{ width: "100%" }} />
            </Form.Item>
          </Space>
          <Button type="primary" htmlType="submit" loading={mutation.isPending}>保存设置</Button>
        </Form>
      </Card>
    </div>
  );
}
