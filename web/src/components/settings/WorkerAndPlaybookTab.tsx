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
        queue_max_pending_per_account: workerData.queue_max_pending_per_account,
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
        queue_max_pending_per_account: updated.queue_max_pending_per_account,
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
        playbook_member_delay_scale: playbookData.playbook_member_delay_scale,
        playbook_member_delay_max_seconds: playbookData.playbook_member_delay_max_seconds,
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
        playbook_member_delay_scale: updated.playbook_member_delay_scale,
        playbook_member_delay_max_seconds: updated.playbook_member_delay_max_seconds,
      });
      queryClient.setQueryData(["system-settings", "playbook-engine"], updated);
      messageApi.success("剧本引擎设置已保存（多账号错峰与巡检参数立即生效，在途运行按原租期安全完成）");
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
      queue_max_pending_per_account: Math.trunc(Number(values.queue_max_pending_per_account)),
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
      playbook_member_delay_scale: Number(values.playbook_member_delay_scale),
      playbook_member_delay_max_seconds: Number(values.playbook_member_delay_max_seconds),
    });
  };

  return (
    <Space direction="vertical" size="middle" style={{ width: "100%" }}>
      {contextHolder}

      <Card
        loading={workerLoading && !workerData}
        title="后台发送队列运行保护"
        extra={
          <Space size={6} wrap>
            <Tag color="green">轮询与重试：保存即生效</Tag>
            <Tag color="blue">超时与锁定参数：仅对新任务生效，运行中任务不受影响</Tag>
          </Space>
        }
      >
        <Alert
          type="info"
          showIcon
          style={{ marginBottom: 16 }}
          message="参数保护说明"
          description="为了防止正在运行的任务被误判卡死，系统要求「账号锁定时长」和「单次任务最长运行保护」都不小于「心跳保活间隔 × 3」。修改时正在发送中的任务会按旧参数安全跑完。"
        />

        <Form form={workerForm} layout="vertical" onFinish={handleSubmitWorker}>
          <Divider orientation="left" plain>
            心跳保活与超时保护（新任务立即生效）
          </Divider>
          <Space size="middle" wrap align="start">
            <Form.Item
              name="queue_heartbeat_interval_seconds"
              label="心跳保活间隔（秒，5~600）"
              rules={[{ required: true, message: "请输入心跳间隔" }]}
            >
              <InputNumber min={5} max={600} precision={0} style={{ width: 210 }} />
            </Form.Item>
            <Form.Item
              name="queue_lock_ttl_seconds"
              label="账号锁定时长（秒，>= 心跳×3）"
              dependencies={["queue_heartbeat_interval_seconds"]}
              rules={[
                { required: true, message: "请输入账号锁定时长" },
                ({ getFieldValue }) => ({
                  validator(_, value) {
                    const hb = Number(getFieldValue("queue_heartbeat_interval_seconds") || 0);
                    if (value !== undefined && Number(value) >= hb * 3) {
                      return Promise.resolve();
                    }
                    return Promise.reject(new Error(`必须 >= 心跳间隔的 3 倍（${hb * 3}秒）`));
                  },
                }),
              ]}
            >
              <InputNumber min={15} max={3600} precision={0} style={{ width: 210 }} />
            </Form.Item>
            <Form.Item
              name="queue_running_lease_seconds"
              label="任务异常超时保护（秒，>= 心跳×3）"
              dependencies={["queue_heartbeat_interval_seconds"]}
              rules={[
                { required: true, message: "请输入任务异常超时保护" },
                ({ getFieldValue }) => ({
                  validator(_, value) {
                    const hb = Number(getFieldValue("queue_heartbeat_interval_seconds") || 0);
                    if (value !== undefined && Number(value) >= hb * 3) {
                      return Promise.resolve();
                    }
                    return Promise.reject(new Error(`必须 >= 心跳间隔的 3 倍（${hb * 3}秒）`));
                  },
                }),
              ]}
            >
              <InputNumber min={15} max={3600} precision={0} style={{ width: 210 }} />
            </Form.Item>
          </Space>

          <Divider orientation="left" plain>
            并发与限流等待策略（保存即生效）
          </Divider>
          <Space size="middle" wrap align="start">
            <Form.Item
              name="queue_poll_interval_seconds"
              label="队列检查间隔（秒，0.2~60）"
              rules={[{ required: true }]}
            >
              <InputNumber min={0.2} max={60} step={0.2} style={{ width: 210 }} />
            </Form.Item>
            <Form.Item
              name="queue_max_concurrency"
              label="同时发送最大任务数（1~200）"
              rules={[{ required: true }]}
            >
              <InputNumber min={1} max={200} precision={0} style={{ width: 210 }} />
            </Form.Item>
            <Form.Item
              name="queue_shutdown_timeout_seconds"
              label="关停时等待收尾时间（秒，1~600）"
              rules={[{ required: true }]}
            >
              <InputNumber min={1} max={600} step={1} style={{ width: 210 }} />
            </Form.Item>
            <Form.Item
              name="queue_max_pending_per_account"
              label="单账号待执行队列上限（条，0=不限）"
              tooltip="防止剧本长时间占用账号期间高频任务队列无限积压，0 表示不限制（默认 50 条）"
              rules={[{ required: true }]}
            >
              <InputNumber min={0} max={1000} precision={0} style={{ width: 210 }} />
            </Form.Item>
            <Form.Item
              name="flood_wait_max_sleep_seconds"
              label="遇到官方限流最长等待（秒，0~3600）"
              rules={[{ required: true }]}
            >
              <InputNumber min={0} max={3600} precision={0} style={{ width: 210 }} />
            </Form.Item>
            <Form.Item
              name="rate_limit_max_deferrals"
              label="限流顺延重试上限（次，0~100）"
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
              {workerData.env_defaults.queue_max_concurrency} / 单账号排队上限{" "}
              {workerData.env_defaults.queue_max_pending_per_account} 条 / FloodWait{" "}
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
        title="协同剧本运行保护"
        extra={
          <Space size={6} wrap>
            <Tag color="green">巡检与等待参数：保存即生效</Tag>
            <Tag color="blue">心跳与超时参数：新运行生效</Tag>
          </Space>
        }
      >
        <Form form={playbookForm} layout="vertical" onFinish={handleSubmitPlaybook}>
          <Space size="middle" wrap align="start">
            <Form.Item
              name="playbook_heartbeat_interval_seconds"
              label="剧本心跳保活间隔（秒，5~600）"
              rules={[{ required: true }]}
            >
              <InputNumber min={5} max={600} precision={0} style={{ width: 210 }} />
            </Form.Item>
            <Form.Item
              name="playbook_running_lease_seconds"
              label="剧本异常超时保护（秒，>= 心跳×3）"
              dependencies={["playbook_heartbeat_interval_seconds"]}
              rules={[
                { required: true },
                ({ getFieldValue }) => ({
                  validator(_, value) {
                    const hb = Number(getFieldValue("playbook_heartbeat_interval_seconds") || 0);
                    if (value !== undefined && Number(value) >= hb * 3) {
                      return Promise.resolve();
                    }
                    return Promise.reject(new Error(`必须 >= 剧本心跳间隔的 3 倍（${hb * 3}秒）`));
                  },
                }),
              ]}
            >
              <InputNumber min={15} max={3600} precision={0} style={{ width: 210 }} />
            </Form.Item>
            <Form.Item
              name="playbook_poll_interval_seconds"
              label="卡死自动恢复巡检间隔（秒，0.2~60）"
              rules={[{ required: true }]}
            >
              <InputNumber min={0.2} max={60} step={0.2} style={{ width: 210 }} />
            </Form.Item>
            <Form.Item
              name="playbook_drain_timeout_seconds"
              label="开跑前等待其他任务结束时长（秒，1~600，默认 30s）"
              rules={[{ required: true }]}
            >
              <InputNumber min={1} max={600} step={1} style={{ width: 210 }} />
            </Form.Item>
            <Form.Item
              name="regex_test_timeout_seconds"
              label="回复匹配测试超时（秒，0.2~30）"
              rules={[{ required: true }]}
            >
              <InputNumber min={0.2} max={30} step={0.1} style={{ width: 210 }} />
            </Form.Item>
          </Space>

          <Divider orientation="left" plain>
            多账号发言错峰全局控制（保存即生效）
          </Divider>
          <Space size="middle" wrap align="start">
            <Form.Item
              name="playbook_member_delay_scale"
              label="多账号错峰间隔倍率（0~5，1.0=按模板原值，0=无间隔）"
              tooltip="按比例缩放所有协同剧本步骤中配置的 delay_between_members，保存后对存量剧本实时热生效"
              rules={[{ required: true, message: "请输入多账号错峰间隔倍率" }]}
            >
              <InputNumber min={0} max={5} step={0.1} precision={2} style={{ width: 210 }} />
            </Form.Item>
            <Form.Item
              name="playbook_member_delay_max_seconds"
              label="多账号错峰单次上限（秒，0=不限制）"
              tooltip="对缩放后的单次成员间错峰延迟做硬上限截断（秒），0 表示不设上限"
              rules={[{ required: true, message: "请输入多账号错峰单次上限" }]}
            >
              <InputNumber min={0} max={60} step={0.5} precision={1} style={{ width: 210 }} />
            </Form.Item>
          </Space>

          {playbookData?.env_defaults && (
            <div style={{ marginBottom: 14, color: "#888", fontSize: 12 }}>
              环境变量默认值：心跳 {playbookData.env_defaults.playbook_heartbeat_interval_seconds}s
              / 租期 {playbookData.env_defaults.playbook_running_lease_seconds}s / 巡检{" "}
              {playbookData.env_defaults.playbook_poll_interval_seconds}s / 排空{" "}
              {playbookData.env_defaults.playbook_drain_timeout_seconds}s / 正则超时{" "}
              {playbookData.env_defaults.regex_test_timeout_seconds}s / 多账号错峰倍率{" "}
              {playbookData.env_defaults.playbook_member_delay_scale}x / 错峰上限{" "}
              {playbookData.env_defaults.playbook_member_delay_max_seconds}s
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
