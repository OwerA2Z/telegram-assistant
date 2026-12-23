import { useEffect, useRef } from "react";
import {
  Alert,
  Button,
  Card,
  Divider,
  Form,
  InputNumber,
  Space,
  Tag,
  message,
} from "antd";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import {
  extractApiErrorMessage,
  fetchPlaybookEngineSettings,
  fetchWorkerSettings,
  updatePlaybookEngineSettings,
  updateWorkerSettings,
  type PlaybookEngineConfigValues,
  type WorkerConfigValues,
} from "../../api/systemSettings";

export function WorkerAndPlaybookTab() {
  const [workerForm] = Form.useForm<WorkerConfigValues>();
  const workerInitializedRef = useRef(false);
  const [playbookForm] = Form.useForm<PlaybookEngineConfigValues>();
  const playbookInitializedRef = useRef(false);
  const queryClient = useQueryClient();
  const [messageApi, contextHolder] = message.useMessage();

  const { data: workerData, isLoading: workerLoading } = useQuery({
    queryKey: ["system-settings", "worker"],
    queryFn: fetchWorkerSettings,
  });

  useEffect(() => {
    if (workerData && !workerInitializedRef.current) {
      workerForm.setFieldsValue({
        queue_lock_ttl_seconds: workerData.queue_lock_ttl_seconds,
        queue_running_lease_seconds: workerData.queue_running_lease_seconds,
        queue_heartbeat_interval_seconds: workerData.queue_heartbeat_interval_seconds,
        queue_poll_interval_seconds: workerData.queue_poll_interval_seconds,
        queue_max_concurrency: workerData.queue_max_concurrency,
        queue_shutdown_timeout_seconds: workerData.queue_shutdown_timeout_seconds,
        flood_wait_max_sleep_seconds: workerData.flood_wait_max_sleep_seconds,
        rate_limit_max_deferrals: workerData.rate_limit_max_deferrals,
      });
      workerInitializedRef.current = true;
    }
  }, [workerData, workerForm]);

  const workerMutation = useMutation({
    mutationFn: (payload: WorkerConfigValues) => updateWorkerSettings(payload),
    onSuccess: (updated) => {
      workerForm.setFieldsValue({
        queue_lock_ttl_seconds: updated.queue_lock_ttl_seconds,
        queue_running_lease_seconds: updated.queue_running_lease_seconds,
        queue_heartbeat_interval_seconds: updated.queue_heartbeat_interval_seconds,
        queue_poll_interval_seconds: updated.queue_poll_interval_seconds,
        queue_max_concurrency: updated.queue_max_concurrency,
        queue_shutdown_timeout_seconds: updated.queue_shutdown_timeout_seconds,
        flood_wait_max_sleep_seconds: updated.flood_wait_max_sleep_seconds,
        rate_limit_max_deferrals: updated.rate_limit_max_deferrals,
      });
      queryClient.setQueryData(["system-settings", "worker"], updated);
      messageApi.success("任务执行器设置已保存（新任务立即生效，在途任务按原租期安全完成）");
    },
    onError: (err) => messageApi.error(extractApiErrorMessage(err, "保存执行器设置失败")),
  });

  const { data: playbookData, isLoading: playbookLoading } = useQuery({
    queryKey: ["system-settings", "playbook-engine"],
    queryFn: fetchPlaybookEngineSettings,
  });

  useEffect(() => {
    if (playbookData && !playbookInitializedRef.current) {
      playbookForm.setFieldsValue({
        playbook_poll_interval_seconds: playbookData.playbook_poll_interval_seconds,
        playbook_heartbeat_interval_seconds: playbookData.playbook_heartbeat_interval_seconds,
        playbook_running_lease_seconds: playbookData.playbook_running_lease_seconds,
        playbook_drain_timeout_seconds: playbookData.playbook_drain_timeout_seconds,
        regex_test_timeout_seconds: playbookData.regex_test_timeout_seconds,
      });
      playbookInitializedRef.current = true;
    }
  }, [playbookData, playbookForm]);

  const playbookMutation = useMutation({
    mutationFn: (payload: PlaybookEngineConfigValues) => updatePlaybookEngineSettings(payload),
    onSuccess: (updated) => {
      playbookForm.setFieldsValue({
        playbook_poll_interval_seconds: updated.playbook_poll_interval_seconds,
        playbook_heartbeat_interval_seconds: updated.playbook_heartbeat_interval_seconds,
        playbook_running_lease_seconds: updated.playbook_running_lease_seconds,
        playbook_drain_timeout_seconds: updated.playbook_drain_timeout_seconds,
        regex_test_timeout_seconds: updated.regex_test_timeout_seconds,
      });
      queryClient.setQueryData(["system-settings", "playbook-engine"], updated);
      messageApi.success("剧本引擎设置已保存（新运行立即生效，在途运行按原租期安全完成）");
    },
    onError: (err) => messageApi.error(extractApiErrorMessage(err, "保存剧本引擎设置失败")),
  });

  const handleSubmitWorker = (values: WorkerConfigValues) => {
    workerMutation.mutate({
      queue_lock_ttl_seconds: Math.trunc(Number(values.queue_lock_ttl_seconds)),
      queue_running_lease_seconds: Math.trunc(Number(values.queue_running_lease_seconds)),
      queue_heartbeat_interval_seconds: Math.trunc(Number(values.queue_heartbeat_interval_seconds)),
      queue_poll_interval_seconds: Number(values.queue_poll_interval_seconds),
      queue_max_concurrency: Math.trunc(Number(values.queue_max_concurrency)),
      queue_shutdown_timeout_seconds: Number(values.queue_shutdown_timeout_seconds),
      flood_wait_max_sleep_seconds: Math.trunc(Number(values.flood_wait_max_sleep_seconds)),
      rate_limit_max_deferrals: Math.trunc(Number(values.rate_limit_max_deferrals)),
    });
  };

  const handleSubmitPlaybook = (values: PlaybookEngineConfigValues) => {
    playbookMutation.mutate({
      playbook_poll_interval_seconds: Number(values.playbook_poll_interval_seconds),
      playbook_heartbeat_interval_seconds: Math.trunc(
        Number(values.playbook_heartbeat_interval_seconds),
      ),
      playbook_running_lease_seconds: Math.trunc(Number(values.playbook_running_lease_seconds)),
      playbook_drain_timeout_seconds: Number(values.playbook_drain_timeout_seconds),
      regex_test_timeout_seconds: Number(values.regex_test_timeout_seconds),
    });
  };

  return (
    <Space direction="vertical" size="middle" style={{ width: "100%" }}>
      {contextHolder}

      <Card
        loading={workerLoading && !workerData}
        title="任务队列执行器（Worker）"
        extra={
          <Space size={6} wrap>
            <Tag color="green">调度与重试项：即时热生效</Tag>
            <Tag color="blue">租期/心跳/锁组：新任务立即生效，在途任务按原租期安全完成</Tag>
          </Space>
        }
      >
        <Alert
          type="info"
          showIcon
          style={{ marginBottom: 16 }}
          message="安全约束与在途保护说明"
          description="为避免正常执行被误判僵死或失锁，系统强制要求「账号锁 TTL >= 心跳间隔 × 3」且「运行租期 >= 心跳间隔 × 3」。运行中调整租期或心跳时，在途任务按启动时快照继续执行并受最大租期上限保护，不会被缩租误杀。"
        />

        <Form form={workerForm} layout="vertical" onFinish={handleSubmitWorker}>
          <Divider orientation="left" plain>
            在途敏感租期 / 心跳 / 锁组（新任务立即生效，在途任务按原租期安全完成）
          </Divider>
          <Space size="middle" wrap align="start">
            <Form.Item
              name="queue_heartbeat_interval_seconds"
              label="心跳续租间隔（秒，5~600）"
              rules={[{ required: true, message: "请输入心跳间隔" }]}
            >
              <InputNumber min={5} max={600} precision={0} style={{ width: 210 }} />
            </Form.Item>
            <Form.Item
              name="queue_lock_ttl_seconds"
              label="账号锁 TTL（秒，>= 心跳×3）"
              dependencies={["queue_heartbeat_interval_seconds"]}
              rules={[
                { required: true, message: "请输入账号锁 TTL" },
                ({ getFieldValue }) => ({
                  validator(_, value) {
                    const hb = Number(getFieldValue("queue_heartbeat_interval_seconds") || 0);
                    if (value !== undefined && Number(value) >= hb * 3) {
                      return Promise.resolve();
                    }
                    return Promise.reject(new Error(`必须 >= 心跳间隔的 3 倍（${hb * 3}s）`));
                  },
                }),
              ]}
            >
              <InputNumber min={15} max={3600} precision={0} style={{ width: 210 }} />
            </Form.Item>
            <Form.Item
              name="queue_running_lease_seconds"
              label="任务运行租期（秒，>= 心跳×3）"
              dependencies={["queue_heartbeat_interval_seconds"]}
              rules={[
                { required: true, message: "请输入任务运行租期" },
                ({ getFieldValue }) => ({
                  validator(_, value) {
                    const hb = Number(getFieldValue("queue_heartbeat_interval_seconds") || 0);
                    if (value !== undefined && Number(value) >= hb * 3) {
                      return Promise.resolve();
                    }
                    return Promise.reject(new Error(`必须 >= 心跳间隔的 3 倍（${hb * 3}s）`));
                  },
                }),
              ]}
            >
              <InputNumber min={15} max={3600} precision={0} style={{ width: 210 }} />
            </Form.Item>
          </Space>

          <Divider orientation="left" plain>
            调度并发与重试策略（即时热生效）
          </Divider>
          <Space size="middle" wrap align="start">
            <Form.Item
              name="queue_poll_interval_seconds"
              label="队列轮询间隔（秒，0.2~60）"
              rules={[{ required: true }]}
            >
              <InputNumber min={0.2} max={60} step={0.2} style={{ width: 210 }} />
            </Form.Item>
            <Form.Item
              name="queue_max_concurrency"
              label="最大并发任务数（1~200）"
              rules={[{ required: true }]}
            >
              <InputNumber min={1} max={200} precision={0} style={{ width: 210 }} />
            </Form.Item>
            <Form.Item
              name="queue_shutdown_timeout_seconds"
              label="停机排空超时（秒，1~600）"
              rules={[{ required: true }]}
            >
              <InputNumber min={1} max={600} step={1} style={{ width: 210 }} />
            </Form.Item>
            <Form.Item
              name="flood_wait_max_sleep_seconds"
              label="FloodWait 自动等待上限（秒，0~3600）"
              rules={[{ required: true }]}
            >
              <InputNumber min={0} max={3600} precision={0} style={{ width: 210 }} />
            </Form.Item>
            <Form.Item
              name="rate_limit_max_deferrals"
              label="限流最大顺延次数（0~100）"
              rules={[{ required: true }]}
            >
              <InputNumber min={0} max={100} precision={0} style={{ width: 210 }} />
            </Form.Item>
          </Space>

          {workerData?.env_defaults && (
            <div style={{ marginBottom: 14, color: "#888", fontSize: 12 }}>
              环境变量默认值：心跳 {workerData.env_defaults.queue_heartbeat_interval_seconds}s /
              锁 TTL {workerData.env_defaults.queue_lock_ttl_seconds}s / 租期{" "}
              {workerData.env_defaults.queue_running_lease_seconds}s / 轮询{" "}
              {workerData.env_defaults.queue_poll_interval_seconds}s / 并发{" "}
              {workerData.env_defaults.queue_max_concurrency} / FloodWait{" "}
              {workerData.env_defaults.flood_wait_max_sleep_seconds}s / 顺延{" "}
              {workerData.env_defaults.rate_limit_max_deferrals} 次
            </div>
          )}

          <Space>
            <Button type="primary" htmlType="submit" loading={workerMutation.isPending}>
              保存执行器设置
            </Button>
            <Button
              onClick={() => workerData?.env_defaults && workerMutation.mutate(workerData.env_defaults)}
              disabled={!workerData?.env_defaults}
              loading={workerMutation.isPending}
            >
              恢复默认
            </Button>
          </Space>
        </Form>
      </Card>

      <Card
        loading={playbookLoading && !playbookData}
        title="协同剧本引擎（Playbook Engine）"
        extra={
          <Space size={6} wrap>
            <Tag color="green">巡检 / 排空 / 正则超时：即时热生效</Tag>
            <Tag color="blue">心跳与运行租期：新运行立即生效，在途运行按原租期安全完成</Tag>
          </Space>
        }
      >
        <Form form={playbookForm} layout="vertical" onFinish={handleSubmitPlaybook}>
          <Space size="middle" wrap align="start">
            <Form.Item
              name="playbook_heartbeat_interval_seconds"
              label="剧本心跳间隔（秒，5~600）"
              rules={[{ required: true }]}
            >
              <InputNumber min={5} max={600} precision={0} style={{ width: 210 }} />
            </Form.Item>
            <Form.Item
              name="playbook_running_lease_seconds"
              label="剧本运行租期（秒，>= 心跳×3）"
              dependencies={["playbook_heartbeat_interval_seconds"]}
              rules={[
                { required: true },
                ({ getFieldValue }) => ({
                  validator(_, value) {
                    const hb = Number(getFieldValue("playbook_heartbeat_interval_seconds") || 0);
                    if (value !== undefined && Number(value) >= hb * 3) {
                      return Promise.resolve();
                    }
                    return Promise.reject(new Error(`必须 >= 剧本心跳间隔的 3 倍（${hb * 3}s）`));
                  },
                }),
              ]}
            >
              <InputNumber min={15} max={3600} precision={0} style={{ width: 210 }} />
            </Form.Item>
            <Form.Item
              name="playbook_poll_interval_seconds"
              label="自愈巡检基准间隔（秒，0.2~60）"
              rules={[{ required: true }]}
            >
              <InputNumber min={0.2} max={60} step={0.2} style={{ width: 210 }} />
            </Form.Item>
            <Form.Item
              name="playbook_drain_timeout_seconds"
              label="独占排空等待超时（秒，1~600）"
              rules={[{ required: true }]}
            >
              <InputNumber min={1} max={600} step={1} style={{ width: 210 }} />
            </Form.Item>
            <Form.Item
              name="regex_test_timeout_seconds"
              label="正则测试子进程超时（秒，0.2~30）"
              rules={[{ required: true }]}
            >
              <InputNumber min={0.2} max={30} step={0.1} style={{ width: 210 }} />
            </Form.Item>
          </Space>

          {playbookData?.env_defaults && (
            <div style={{ marginBottom: 14, color: "#888", fontSize: 12 }}>
              环境变量默认值：心跳 {playbookData.env_defaults.playbook_heartbeat_interval_seconds}s
              / 租期 {playbookData.env_defaults.playbook_running_lease_seconds}s / 巡检{" "}
              {playbookData.env_defaults.playbook_poll_interval_seconds}s / 排空{" "}
              {playbookData.env_defaults.playbook_drain_timeout_seconds}s / 正则超时{" "}
              {playbookData.env_defaults.regex_test_timeout_seconds}s
            </div>
          )}

          <Space>
            <Button type="primary" htmlType="submit" loading={playbookMutation.isPending}>
              保存剧本引擎设置
            </Button>
            <Button
              onClick={() =>
                playbookData?.env_defaults && playbookMutation.mutate(playbookData.env_defaults)
              }
              disabled={!playbookData?.env_defaults}
              loading={playbookMutation.isPending}
            >
              恢复默认
            </Button>
          </Space>
        </Form>
      </Card>
    </Space>
  );
}
