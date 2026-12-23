import { useEffect, useRef, useState } from "react";
import {
  Alert,
  Button,
  Card,
  Form,
  InputNumber,
  Modal,
  Space,
  Switch,
  Tag,
  Typography,
  message,
} from "antd";
import { ExclamationCircleOutlined } from "@ant-design/icons";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import {
  extractApiErrorMessage,
  fetchRateLimitSettings,
  fetchTelegramTaskQueueSettings,
  updateRateLimitSettings,
  updateTelegramTaskQueueSettings,
  type RateLimitConfigValues,
  type TelegramTaskQueueSettings,
} from "../../api/systemSettings";

function isAllRateLimitDisabledConfig(
  v?: Partial<RateLimitConfigValues> | null,
): boolean {
  if (!v) return false;
  if (v.enabled === false) return true;
  return (
    Number(v.global_limit ?? 0) === 0 &&
    Number(v.account_limit ?? 0) === 0 &&
    Number(v.group_limit ?? 0) === 0
  );
}

function isPartialRateLimitUnlimited(
  v?: Partial<RateLimitConfigValues> | null,
): boolean {
  if (!v || v.enabled === false || isAllRateLimitDisabledConfig(v)) return false;
  return (
    Number(v.global_limit ?? 0) === 0 ||
    Number(v.account_limit ?? 0) === 0 ||
    Number(v.group_limit ?? 0) === 0
  );
}

function toRateLimitPayload(v: RateLimitConfigValues): RateLimitConfigValues {
  return {
    enabled: Boolean(v.enabled),
    global_limit: Math.trunc(Number(v.global_limit)),
    account_limit: Math.trunc(Number(v.account_limit)),
    group_limit: Math.trunc(Number(v.group_limit)),
    window_seconds: Math.trunc(Number(v.window_seconds)),
  };
}

export function RateLimitAndQueueTab() {
  const [queueForm] = Form.useForm<TelegramTaskQueueSettings>();
  const queueFormInitializedRef = useRef(false);
  const [rateLimitForm] = Form.useForm<RateLimitConfigValues>();
  const rateLimitFormInitializedRef = useRef(false);
  const [pendingHighRiskRateLimit, setPendingHighRiskRateLimit] = useState<{
    payload: RateLimitConfigValues;
    actionLabel: string;
    reasonText: string;
  } | null>(null);
  const [messageApi, messageContextHolder] = message.useMessage();
  const watchedRateLimit = Form.useWatch([], rateLimitForm) as
    | Partial<RateLimitConfigValues>
    | undefined;
  const queryClient = useQueryClient();

  const { data: queueData, isLoading: queueLoading } = useQuery({
    queryKey: ["system-settings", "telegram-task-queue"],
    queryFn: fetchTelegramTaskQueueSettings,
  });

  useEffect(() => {
    if (queueData && !queueFormInitializedRef.current) {
      queueForm.setFieldsValue(queueData);
      queueFormInitializedRef.current = true;
    }
  }, [queueData, queueForm]);

  const queueMutation = useMutation({
    mutationFn: updateTelegramTaskQueueSettings,
    onSuccess: (value) => {
      queueForm.setFieldsValue(value);
      queryClient.invalidateQueries({ queryKey: ["system-settings", "telegram-task-queue"] });
      messageApi.success("队列等待设置已保存，已即时热生效");
    },
    onError: (err) => messageApi.error(extractApiErrorMessage(err, "保存队列设置失败")),
  });

  const { data: rateLimitData, isLoading: rateLimitLoading } = useQuery({
    queryKey: ["system-settings", "rate-limit"],
    queryFn: fetchRateLimitSettings,
  });

  useEffect(() => {
    if (rateLimitData && !rateLimitFormInitializedRef.current) {
      rateLimitForm.setFieldsValue({
        enabled: rateLimitData.enabled,
        global_limit: rateLimitData.global_limit,
        account_limit: rateLimitData.account_limit,
        group_limit: rateLimitData.group_limit,
        window_seconds: rateLimitData.window_seconds,
      });
      rateLimitFormInitializedRef.current = true;
    }
  }, [rateLimitData, rateLimitForm]);

  const rateLimitMutation = useMutation({
    mutationFn: updateRateLimitSettings,
    onSuccess: (value) => {
      rateLimitForm.setFieldsValue({
        enabled: value.enabled,
        global_limit: value.global_limit,
        account_limit: value.account_limit,
        group_limit: value.group_limit,
        window_seconds: value.window_seconds,
      });
      setPendingHighRiskRateLimit(null);
      queryClient.invalidateQueries({ queryKey: ["system-settings", "rate-limit"] });
      queryClient.invalidateQueries({ queryKey: ["playbooks"] });
      messageApi.success("发送限流设置已保存，已即时热生效");
    },
    onError: (err) => messageApi.error(extractApiErrorMessage(err, "保存发送限流设置失败")),
  });

  const submitRateLimitWithRiskCheck = (
    nextValues: RateLimitConfigValues,
    actionLabel: string,
  ) => {
    const payload = toRateLimitPayload(nextValues);
    if (isAllRateLimitDisabledConfig(payload)) {
      const reasonText = !payload.enabled
        ? "关闭「启用发送限流」总开关"
        : "将全局、单账号、单群组三层限流全部设为 0（不限制）";
      setPendingHighRiskRateLimit({ payload, actionLabel, reasonText });
      return;
    }
    rateLimitMutation.mutate(payload);
  };

  const handleRestoreRateLimitDefaults = () => {
    if (!rateLimitData?.env_defaults) return;
    submitRateLimitWithRiskCheck(rateLimitData.env_defaults, "恢复默认");
  };

  const effectiveWatchedRateLimit = watchedRateLimit ?? rateLimitData;
  const rateLimitAllDisabled = isAllRateLimitDisabledConfig(effectiveWatchedRateLimit);
  const rateLimitPartialUnlimited = isPartialRateLimitUnlimited(effectiveWatchedRateLimit);
  const savedRateLimitAllDisabled = isAllRateLimitDisabledConfig(rateLimitData);
  const savedRateLimitPartialUnlimited = isPartialRateLimitUnlimited(rateLimitData);
  const hasUnsavedRateLimitDraft = Boolean(
    rateLimitData &&
      watchedRateLimit &&
      (Boolean(watchedRateLimit.enabled) !== Boolean(rateLimitData.enabled) ||
        Number(watchedRateLimit.global_limit) !== Number(rateLimitData.global_limit) ||
        Number(watchedRateLimit.account_limit) !== Number(rateLimitData.account_limit) ||
        Number(watchedRateLimit.group_limit) !== Number(rateLimitData.group_limit) ||
        Number(watchedRateLimit.window_seconds) !== Number(rateLimitData.window_seconds)),
  );

  return (
    <Space direction="vertical" size="middle" style={{ width: "100%" }}>
      {messageContextHolder}

      <Card
        loading={rateLimitLoading && !rateLimitData}
        title="发送限流设置"
        extra={
          <Space size={6} wrap>
            <Tag color="green">即时热生效</Tag>
            {rateLimitData ? (
              savedRateLimitAllDisabled ? (
                <Tag color="red">已生效：限流已关闭</Tag>
              ) : savedRateLimitPartialUnlimited ? (
                <Tag color="orange">已生效：部分层级不限制</Tag>
              ) : (
                <Tag color="blue">已生效：三层限流生效中</Tag>
              )
            ) : null}
            {hasUnsavedRateLimitDraft && <Tag color="processing">草稿未保存</Tag>}
          </Space>
        }
      >
        <div style={{ marginBottom: 12, color: "#666" }}>
          统一控制日常定时任务、任务集合与协同剧本的滑动窗口发信限流（含剧本容量预检与运行期复核）。修改保存后
          <Typography.Text strong>立即热生效</Typography.Text>，无需修改 <code>.env</code> 或重启容器。单层填写{" "}
          <Typography.Text strong>0</Typography.Text> 表示该层不限制；多小号协同剧本推荐放开单群限流（填{" "}
          <code>0</code> 或 <code>&gt;= 40</code>），保留单账号（如 <code>10</code>）与全局（如 <code>40~60</code>）防风控保护。
        </div>

        {rateLimitAllDisabled && (
          <Alert
            type="warning"
            showIcon
            style={{ marginBottom: 16 }}
            message="高风险提示：当前配置将关闭全部应用层发送限流"
            description="保存后所有任务与协同剧本将不再受全局/单账号/单群组滑窗限流拦截，高频并发发信可能触发 Telegram FloodWait 限制。底层 Telegram FloodWait 重试与反挂机 .自证 拦截仍保持生效。"
          />
        )}

        {rateLimitPartialUnlimited && (
          <Alert
            type="info"
            showIcon
            style={{ marginBottom: 16 }}
            message="已对部分层级设为 0（不限制）"
            description="设为 0 的层级将跳过滑窗限流检查，其余大于 0 的层级仍继续提供防刷保护。"
          />
        )}

        <Form
          form={rateLimitForm}
          layout="vertical"
          onFinish={(values) => submitRateLimitWithRiskCheck(values, "保存设置")}
        >
          <Form.Item
            name="enabled"
            label="启用发送限流（总开关）"
            valuePropName="checked"
            extra="关闭后跳过全部三层限流检查与剧本容量拦截（仍保留 Telegram FloodWait 与反挂机 .自证 保护）"
          >
            <Switch checkedChildren="开启" unCheckedChildren="关闭" />
          </Form.Item>

          <Space style={{ width: "100%" }} size="middle" align="start" wrap>
            <Form.Item
              name="global_limit"
              label="全局上限（条/窗口，0=不限）"
              rules={[{ required: true, message: "请输入全局上限（0~100000）" }]}
            >
              <InputNumber
                min={0}
                max={100000}
                precision={0}
                disabled={effectiveWatchedRateLimit?.enabled === false}
                style={{ width: 200 }}
              />
            </Form.Item>
            <Form.Item
              name="account_limit"
              label="单账号上限（条/窗口，0=不限）"
              rules={[{ required: true, message: "请输入单账号上限（0~100000）" }]}
            >
              <InputNumber
                min={0}
                max={100000}
                precision={0}
                disabled={effectiveWatchedRateLimit?.enabled === false}
                style={{ width: 200 }}
              />
            </Form.Item>
            <Form.Item
              name="group_limit"
              label="单群组上限（条/窗口，0=不限）"
              rules={[{ required: true, message: "请输入单群组上限（0~100000）" }]}
            >
              <InputNumber
                min={0}
                max={100000}
                precision={0}
                disabled={effectiveWatchedRateLimit?.enabled === false}
                style={{ width: 200 }}
              />
            </Form.Item>
            <Form.Item
              name="window_seconds"
              label="滑动统计窗口（秒，>=1）"
              rules={[{ required: true, message: "请输入统计窗口秒数（1~86400）" }]}
            >
              <InputNumber
                min={1}
                max={86400}
                precision={0}
                disabled={effectiveWatchedRateLimit?.enabled === false}
                style={{ width: 200 }}
              />
            </Form.Item>
          </Space>

          {rateLimitData?.env_defaults && (
            <div style={{ marginBottom: 14, color: "#888", fontSize: 12 }}>
              环境变量初始默认值：总开关 {rateLimitData.env_defaults.enabled ? "开启" : "关闭"} /
              全局 {rateLimitData.env_defaults.global_limit} / 单号{" "}
              {rateLimitData.env_defaults.account_limit} / 单群{" "}
              {rateLimitData.env_defaults.group_limit} / 窗口{" "}
              {rateLimitData.env_defaults.window_seconds}s
            </div>
          )}

          <Space>
            <Button type="primary" htmlType="submit" loading={rateLimitMutation.isPending}>
              保存限流设置
            </Button>
            <Button
              onClick={handleRestoreRateLimitDefaults}
              disabled={!rateLimitData?.env_defaults}
              loading={rateLimitMutation.isPending}
            >
              恢复默认
            </Button>
          </Space>
        </Form>
      </Card>

      <Card
        loading={queueLoading && !queueData}
        title="Telegram 任务队列等待间隔"
        extra={<Tag color="green">即时热生效</Tag>}
      >
        <div style={{ marginBottom: 16, color: "#666" }}>
          前一个任务完成后，后一个同账号任务才会进入这个随机等待区间。等待时间保存在队列记录中，服务重启不会丢失。
        </div>
        <Form
          form={queueForm}
          layout="vertical"
          onFinish={(values) => queueMutation.mutate(values)}
        >
          <Space style={{ width: "100%" }} size="middle" align="start" wrap>
            <Form.Item name="queue_delay_min" label="最小等待(秒)" rules={[{ required: true }]}>
              <InputNumber min={0} max={86400} precision={2} style={{ width: 200 }} />
            </Form.Item>
            <Form.Item name="queue_delay_max" label="最大等待(秒)" rules={[{ required: true }]}>
              <InputNumber min={0} max={86400} precision={2} style={{ width: 200 }} />
            </Form.Item>
          </Space>
          <Button type="primary" htmlType="submit" loading={queueMutation.isPending}>
            保存队列等待设置
          </Button>
        </Form>
      </Card>

      {pendingHighRiskRateLimit && (
        <Modal
          transitionName=""
          maskTransitionName=""
          title={
            <Space>
              <ExclamationCircleOutlined style={{ color: "#faad14" }} />
              <span>确认{pendingHighRiskRateLimit.actionLabel}并关闭平台发送限流？</span>
            </Space>
          }
          open
          okText={`确认${pendingHighRiskRateLimit.actionLabel}`}
          okButtonProps={{ danger: true, loading: rateLimitMutation.isPending }}
          cancelText="取消"
          onCancel={() => setPendingHighRiskRateLimit(null)}
          onOk={() => {
            rateLimitMutation.mutate(pendingHighRiskRateLimit.payload);
          }}
        >
          <Space direction="vertical" size={8}>
            <div>
              您即将{pendingHighRiskRateLimit.reasonText}。保存后将立即热生效，所有日常任务与协同剧本在应用层将不再受滑窗限流拦截。
            </div>
            <div>
              高频并发发信可能触发 Telegram 官方 FloodWait 限制或风控。请确认您了解该风险（底层 Telegram FloodWait 重试与反挂机 .自证 拦截仍保持启用）。
            </div>
          </Space>
        </Modal>
      )}
    </Space>
  );
}
