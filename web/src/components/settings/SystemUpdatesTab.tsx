import { useEffect, useState } from "react";
import {
  Alert,
  Button,
  Card,
  Descriptions,
  List,
  Modal,
  Popconfirm,
  Space,
  Spin,
  Table,
  Tag,
  Typography,
  message,
} from "antd";
import {
  CheckCircleOutlined,
  CloudDownloadOutlined,
  ExclamationCircleOutlined,
  ReloadOutlined,
  StopOutlined,
  SyncOutlined,
} from "@ant-design/icons";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import dayjs from "dayjs";
import {
  applySystemUpdate,
  cancelSystemUpdateDrain,
  checkSystemUpdates,
  fetchSystemUpdateHistory,
  fetchSystemUpdateJob,
  fetchSystemUpdateStatus,
  resetSystemUpdateMaintenance,
  type SystemUpdateCheckResult,
  type SystemUpdateJob,
  type SystemUpdateStatus,
} from "../../api/systemUpdates";

const MAINTENANCE_STATE_META: Record<
  SystemUpdateStatus["maintenance_state"],
  { color: string; text: string }
> = {
  idle: { color: "green", text: "正常运行" },
  draining: { color: "orange", text: "等待在途任务结束" },
  submitting_apply: { color: "processing", text: "正在提交更新请求" },
  updating: { color: "processing", text: "正在更新重启" },
  update_unknown: { color: "red", text: "更新状态待核对（已暂停新发送）" },
};

const JOB_STATUS_META: Record<string, { color: string; text: string }> = {
  succeeded: { color: "green", text: "更新成功" },
  failed: { color: "red", text: "更新失败" },
  cancelled: { color: "default", text: "已取消" },
  preflight: { color: "blue", text: "更新前检查" },
  fetching: { color: "blue", text: "拉取新版本" },
  building: { color: "processing", text: "构建新版本" },
  switching: { color: "orange", text: "切换并重启" },
  health_checking: { color: "cyan", text: "健康核验中" },
  pending: { color: "default", text: "等待开始" },
};

const getJobStatusMeta = (s: string) =>
  JOB_STATUS_META[s] ?? { color: "default", text: s };

const ACTIVE_JOB_STATUSES = new Set([
  "pending",
  "preflight",
  "fetching",
  "building",
  "switching",
  "health_checking",
]);

function sumInFlight(counts?: Record<string, number>): number {
  if (!counts) return 0;
  if (typeof counts.total === "number" && Number.isFinite(counts.total)) {
    return counts.total;
  }
  return Object.entries(counts)
    .filter(([key]) => key !== "total")
    .reduce((acc, [, v]) => acc + Number(v || 0), 0);
}

export function SystemUpdatesTab() {
  const queryClient = useQueryClient();
  const [checkResult, setCheckResult] = useState<SystemUpdateCheckResult | null>(null);
  const [confirmOpen, setConfirmOpen] = useState(false);
  const [drainConfirmInfo, setDrainConfirmInfo] = useState<{
    in_flight_counts: Record<string, number>;
    message: string;
  } | null>(null);
  const [reconnecting, setReconnecting] = useState(false);
  const [trackingUpdate, setTrackingUpdate] = useState<{
    jobId: string | null;
    targetSha: string;
  } | null>(null);
  const [updateOutcome, setUpdateOutcome] = useState<{
    type: "success" | "error" | "info";
    title: string;
    detail?: string;
  } | null>(null);

  const {
    data: updateStatus,
    isLoading: updateStatusLoading,
    isError: updateStatusError,
    refetch: refetchUpdateStatus,
  } = useQuery({
    queryKey: ["system-updates", "status"],
    queryFn: fetchSystemUpdateStatus,
    retry: false,
    refetchInterval: (query) => {
      const st = query.state.data as SystemUpdateStatus | undefined;
      if (reconnecting || query.state.status === "error") {
        return 2000;
      }
      if (!st) return 10000;
      const busy =
        st.maintenance_state !== "idle" ||
        Boolean(st.latest_job && ACTIVE_JOB_STATUSES.has(st.latest_job.status));
      return busy ? 2000 : 15000;
    },
  });

  const trackingDrainId =
    trackingUpdate?.jobId && trackingUpdate.jobId.startsWith("drain_")
      ? trackingUpdate.jobId
      : null;

  const { data: trackedDrainJob } = useQuery({
    queryKey: ["system-updates", "job", trackingDrainId],
    queryFn: () => fetchSystemUpdateJob(trackingDrainId!),
    enabled: Boolean(trackingDrainId && updateStatus?.can_update && updateStatus?.enabled),
    retry: false,
    refetchInterval: trackingDrainId ? 1500 : false,
  });

  useEffect(() => {
    if (!trackingDrainId || !trackingUpdate || !trackedDrainJob) return;
    if (trackedDrainJob.job_id && trackedDrainJob.job_id !== trackingDrainId) {
      setTrackingUpdate({
        jobId: trackedDrainJob.job_id,
        targetSha: trackingUpdate.targetSha,
      });
      return;
    }
    if (trackedDrainJob.status === "failed") {
      const stageLabel = trackedDrainJob.failed_stage
        ? `（失败阶段：${trackedDrainJob.failed_stage}）`
        : "";
      const errDetail = trackedDrainJob.error || "维护排空阶段失败，已恢复正常调度";
      message.error(`在线更新失败${stageLabel}：${errDetail}`);
      setUpdateOutcome({
        type: "error",
        title: `在线更新失败${stageLabel}`,
        detail: errDetail,
      });
      setTrackingUpdate(null);
      queryClient.invalidateQueries({ queryKey: ["system-updates", "history"] });
    } else if (trackedDrainJob.status === "cancelled") {
      setUpdateOutcome({
        type: "info",
        title: "在线更新已取消",
        detail: trackedDrainJob.current_step || "维护排空已取消，已恢复正常调度",
      });
      setTrackingUpdate(null);
      queryClient.invalidateQueries({ queryKey: ["system-updates", "history"] });
    }
  }, [trackingDrainId, trackingUpdate, trackedDrainJob, queryClient]);

  useEffect(() => {
    if (updateStatusError) {
      if (
        trackingUpdate ||
        updateStatus?.maintenance_state === "updating" ||
        updateStatus?.maintenance_state === "submitting_apply" ||
        updateStatus?.latest_job?.status === "switching" ||
        updateStatus?.latest_job?.status === "health_checking"
      ) {
        setReconnecting(true);
      }
      return;
    }

    if (!updateStatus) return;

    if (reconnecting) {
      setReconnecting(false);
      message.info(
        `服务已恢复连接（当前运行版本 ${updateStatus.current_short_sha}），正在核对更新作业终态...`,
      );
      queryClient.invalidateQueries({ queryKey: ["system-updates", "history"] });
    }

    if (!trackingUpdate) return;

    const job = updateStatus.latest_job;
    const isMatchedJob =
      Boolean(job) &&
      ((trackingUpdate.jobId &&
        (job!.job_id === trackingUpdate.jobId || job!.drain_id === trackingUpdate.jobId)) ||
        (!trackingUpdate.jobId &&
          job!.to_sha?.toLowerCase() === trackingUpdate.targetSha.toLowerCase()));

    if (!isMatchedJob || !job) return;

    if (trackingUpdate.jobId !== job.job_id) {
      setTrackingUpdate({ jobId: job.job_id, targetSha: trackingUpdate.targetSha });
    }

    if (job.status === "succeeded") {
      if (updateStatus.current_sha.toLowerCase() === trackingUpdate.targetSha.toLowerCase()) {
        const msg = `网站已成功更新到 ${updateStatus.current_short_sha}，4 项整站健康验收通过`;
        message.success(msg);
        setUpdateOutcome({
          type: "success",
          title: "在线更新成功",
          detail: `${msg}（作业 ${job.job_id}）`,
        });
        setTrackingUpdate(null);
        setCheckResult(null);
        queryClient.invalidateQueries({ queryKey: ["system-updates", "history"] });
      }
      return;
    }

    if (job.status === "failed") {
      const stageLabel = job.failed_stage ? `（失败阶段：${job.failed_stage}）` : "";
      const errDetail = job.error || "请检查宿主机日志与诊断建议";
      message.error(`在线更新失败${stageLabel}：${errDetail}`);
      setUpdateOutcome({
        type: "error",
        title: `在线更新失败${stageLabel}`,
        detail: errDetail,
      });
      setTrackingUpdate(null);
      queryClient.invalidateQueries({ queryKey: ["system-updates", "history"] });
      return;
    }

    if (job.status === "cancelled") {
      setUpdateOutcome({
        type: "info",
        title: "在线更新已取消",
        detail: job.current_step || "维护排空已取消，已恢复正常调度",
      });
      setTrackingUpdate(null);
      queryClient.invalidateQueries({ queryKey: ["system-updates", "history"] });
    }
  }, [updateStatusError, updateStatus, reconnecting, trackingUpdate, queryClient]);

  const {
    data: historyData,
    isLoading: historyLoading,
    refetch: refetchHistory,
  } = useQuery({
    queryKey: ["system-updates", "history"],
    queryFn: fetchSystemUpdateHistory,
    enabled: Boolean(updateStatus?.can_update && updateStatus?.enabled),
    retry: false,
  });

  const checkMut = useMutation({
    mutationFn: checkSystemUpdates,
    onSuccess: (res) => {
      setCheckResult(res);
      if (res.update_available) {
        message.info(`发现新版本：落后 ${res.behind_count} 个提交`);
      } else {
        message.success("当前已是最新版本");
      }
      refetchUpdateStatus();
    },
    onError: (err: Error) => message.error(err.message || "检查更新失败"),
  });

  const applyMut = useMutation({
    mutationFn: ({ targetSha, waitForDrain }: { targetSha: string; waitForDrain: boolean }) =>
      applySystemUpdate(targetSha, waitForDrain),
    onSuccess: (res, vars) => {
      if (res.requires_drain_confirm) {
        setDrainConfirmInfo({
          in_flight_counts: res.in_flight_counts ?? {},
          message: res.message || "当前仍有在途任务执行中，是否排空后自动更新？",
        });
        return;
      }
      setConfirmOpen(false);
      setDrainConfirmInfo(null);
      if (res.unknown_submission) {
        setTrackingUpdate({
          jobId: res.job_id ?? null,
          targetSha: vars.targetSha,
        });
        setUpdateOutcome(null);
        message.warning(res.message || "提交更新时连接中断，已进入未知锁定状态，请核对宿主机状态");
      } else {
        setTrackingUpdate({
          jobId: res.job_id ?? res.drain_id ?? null,
          targetSha: vars.targetSha,
        });
        setUpdateOutcome(null);
        message.success(res.message || "更新任务已受理，正在后台执行");
      }
      refetchUpdateStatus();
      refetchHistory();
    },
    onError: (err: Error) => message.error(err.message || "发起更新失败"),
  });

  const cancelDrainMut = useMutation({
    mutationFn: cancelSystemUpdateDrain,
    onSuccess: (res) => {
      setTrackingUpdate(null);
      setUpdateOutcome({
        type: "info",
        title: "维护排空已取消",
        detail: res.message || "已取消排空并恢复正常调度（原在途任务不受影响）",
      });
      message.success(res.message || "已取消排空并恢复正常调度");
      refetchUpdateStatus();
    },
    onError: (err: Error) => message.error(err.message || "取消排空失败"),
  });

  const resetMaintenanceMut = useMutation({
    mutationFn: resetSystemUpdateMaintenance,
    onSuccess: (res) => {
      message.success(res.message || "已人工复位维护态");
      refetchUpdateStatus();
      refetchHistory();
    },
    onError: (err: Error) => message.error(err.message || "复位维护态失败"),
  });

  const stateMeta = updateStatus
    ? MAINTENANCE_STATE_META[updateStatus.maintenance_state] ?? {
        color: "default",
        text: updateStatus.maintenance_state,
      }
    : null;

  const latestJob = updateStatus?.latest_job;
  const totalInFlight = sumInFlight(updateStatus?.in_flight_counts);

  return (
    <>
      <Card
        title="版本与在线一键更新"
        loading={updateStatusLoading && !updateStatus}
        extra={
          <Space>
            <Button
              icon={<ReloadOutlined />}
              onClick={() => {
                refetchUpdateStatus();
                if (updateStatus?.can_update) refetchHistory();
              }}
            >
              刷新状态
            </Button>
            {updateStatus?.can_update && updateStatus?.enabled && (
              <Button
                type="primary"
                icon={<CloudDownloadOutlined />}
                loading={checkMut.isPending}
                disabled={updateStatus.maintenance_state !== "idle"}
                onClick={() => checkMut.mutate()}
              >
                检查更新
              </Button>
            )}
          </Space>
        }
      >
        {reconnecting && (
          <Alert
            type="info"
            showIcon
            icon={<SyncOutlined spin />}
            style={{ marginBottom: 14 }}
            message="容器正在切换重启中，页面正在自动重连..."
            description="后端或前端容器切换期间短时 502/断连属于正常现象，请勿关闭页面，服务恢复后将自动核对 4 项整站健康验收终态。"
          />
        )}

        {!reconnecting &&
          trackingUpdate &&
          latestJob &&
          ACTIVE_JOB_STATUSES.has(latestJob.status) && (
            <Alert
              type="info"
              showIcon
              icon={<SyncOutlined spin />}
              style={{ marginBottom: 14 }}
              message={`更新进行中（当前阶段：${getJobStatusMeta(latestJob.status).text}），尚未最终验收完成`}
              description={
                latestJob.current_step ||
                "正在等待宿主机更新器完成构建、切换与 4 项整站健康联合验收，验收全部通过后才会确认更新成功。"
              }
            />
          )}

        {updateOutcome && (
          <Alert
            type={updateOutcome.type}
            showIcon
            closable
            onClose={() => setUpdateOutcome(null)}
            style={{ marginBottom: 14 }}
            message={updateOutcome.title}
            description={updateOutcome.detail}
          />
        )}

        {updateStatus && !updateStatus.enabled && (
          <Alert
            type="info"
            showIcon
            style={{ marginBottom: 14 }}
            message="在线一键更新当前未启用（默认安全关闭）"
            description="宿主机在线更新器开关与鉴权 Token 属于高敏宿主机安全边界，仅通过项目根目录最小 .env 配置（绝不入库）。如需启用，请参照 DEPLOYMENT.md 配置 SYSTEM_UPDATE_ENABLED=true 并安装宿主机受限更新服务。"
          />
        )}

        {updateStatus && updateStatus.enabled && !updateStatus.can_update && (
          <Alert
            type="warning"
            showIcon
            style={{ marginBottom: 14 }}
            message="当前管理员账号无在线更新权限"
            description="您的账号不在 SYSTEM_UPDATE_ALLOWED_USERS 白名单中，仅可查看当前版本信息；如需执行更新请使用白名单管理员账号登录。"
          />
        )}

        {updateStatus?.maintenance_state === "update_unknown" && (
          <Alert
            type="error"
            showIcon
            icon={<ExclamationCircleOutlined />}
            style={{ marginBottom: 14 }}
            message="更新状态待核对 — 已自动暂停新发送"
            description={
              <Space direction="vertical" size={8}>
                <div>
                  {updateStatus.maintenance_reason ||
                    "更新提交或切换期间与宿主机更新器通信中断，系统已暂停新调度与发送防止并发污染。"}
                </div>
                {updateStatus.diagnostic_hint && (
                  <Typography.Text code>{updateStatus.diagnostic_hint}</Typography.Text>
                )}
                {updateStatus.can_update && (
                  <Popconfirm
                    title="确认人工复位维护态？"
                    description="请先在宿主机核实 .updater/state.json 与 docker compose ps，确认没有正在进行的构建或切换后再恢复正常调度。"
                    onConfirm={() => resetMaintenanceMut.mutate()}
                  >
                    <Button danger loading={resetMaintenanceMut.isPending}>
                      已核实宿主机状态，人工复位维护态
                    </Button>
                  </Popconfirm>
                )}
              </Space>
            }
          />
        )}

        {updateStatus?.maintenance_state === "draining" && (
          <Alert
            type="warning"
            showIcon
            style={{ marginBottom: 14 }}
            message={`正在排空在途任务（当前在途：${totalInFlight}）`}
            description="已拦截新的定时触发、测试发送与剧本启动，等待在途任务完成后自动触发宿主机更新。维护期跳过的周期任务不会在恢复后批量补发。"
            action={
              updateStatus.can_update ? (
                <Button
                  size="small"
                  danger
                  icon={<StopOutlined />}
                  loading={cancelDrainMut.isPending}
                  onClick={() => cancelDrainMut.mutate()}
                >
                  取消排空
                </Button>
              ) : null
            }
          />
        )}

        {updateStatus && (
          <Descriptions bordered size="small" column={{ xs: 1, sm: 2, md: 3 }}>
            <Descriptions.Item label="当前版本">
              <Space size={6}>
                <Tag color="blue">{updateStatus.current_short_sha}</Tag>
                <Typography.Text
                  type="secondary"
                  copyable={{ text: updateStatus.current_sha }}
                  style={{ fontSize: 12 }}
                >
                  {updateStatus.current_sha.slice(0, 12)}
                </Typography.Text>
              </Space>
            </Descriptions.Item>
            <Descriptions.Item label="构建时间">
              {updateStatus.build_time || "未记录"}
            </Descriptions.Item>
            <Descriptions.Item label="部署分支">
              <Tag>{updateStatus.branch}</Tag>
            </Descriptions.Item>
            <Descriptions.Item label="维护状态">
              {stateMeta && <Tag color={stateMeta.color}>{stateMeta.text}</Tag>}
            </Descriptions.Item>
            <Descriptions.Item label="宿主机更新器">
              {!updateStatus.enabled ? (
                <Tag>未启用</Tag>
              ) : updateStatus.updater_reachable ? (
                <Tag color="green" icon={<CheckCircleOutlined />}>
                  已连接
                </Tag>
              ) : (
                <Tag color="red">不可达</Tag>
              )}
            </Descriptions.Item>
            <Descriptions.Item label="生产源码挂载隔离">
              {updateStatus.mount_isolated === true ? (
                <Tag color="green">已隔离（零源码挂载）</Tag>
              ) : updateStatus.mount_isolated === false ? (
                <Tag color="red">未隔离（拒绝更新）</Tag>
              ) : (
                <Tag>未检测</Tag>
              )}
            </Descriptions.Item>
            <Descriptions.Item label="当前运行中任务" span={{ xs: 1, sm: 2, md: 3 }}>
              <Space size={8} wrap>
                <Tag>手动测试发送：{updateStatus.in_flight_counts?.direct_send ?? 0}</Tag>
                <Tag>排队发送中：{updateStatus.in_flight_counts?.queue ?? 0}</Tag>
                <Tag>协同剧本运行中：{updateStatus.in_flight_counts?.playbook ?? 0}</Tag>
              </Space>
              {updateStatus.mount_check_error && (
                <div style={{ color: "#cf1322", fontSize: 12, marginTop: 4 }}>
                  挂载检查异常：{updateStatus.mount_check_error}
                </div>
              )}
            </Descriptions.Item>
          </Descriptions>
        )}

        {checkResult && updateStatus?.can_update && (
          <Card
            size="small"
            style={{ marginTop: 16 }}
            title={
              checkResult.update_available
                ? `发现新版本：${checkResult.current_short_sha} → ${checkResult.latest_short_sha}（落后 ${checkResult.behind_count} 个提交）`
                : `当前已是最新提交 (${checkResult.current_short_sha})`
            }
            extra={
              checkResult.update_available ? (
                <Button
                  type="primary"
                  danger
                  disabled={
                    !checkResult.mount_isolated ||
                    updateStatus.maintenance_state !== "idle"
                  }
                  onClick={() => {
                    setDrainConfirmInfo(null);
                    setConfirmOpen(true);
                  }}
                >
                  一键更新到 {checkResult.latest_short_sha}
                </Button>
              ) : null
            }
          >
            {!checkResult.mount_isolated && (
              <Alert
                type="error"
                showIcon
                style={{ marginBottom: 10 }}
                message="检测到生产容器挂载了源码目录，已阻断在线更新"
                description="请先在宿主机使用 docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d --build 解除源码挂载后再使用一键更新。"
              />
            )}
            {checkResult.commits.length > 0 ? (
              <List
                size="small"
                dataSource={checkResult.commits}
                renderItem={(item) => (
                  <List.Item>
                    <Space wrap>
                      <Tag color="geekblue">{item.short_sha}</Tag>
                      <Typography.Text strong>{item.subject}</Typography.Text>
                      <Typography.Text type="secondary">
                        {item.author} · {item.date}
                      </Typography.Text>
                    </Space>
                  </List.Item>
                )}
              />
            ) : (
              <Typography.Text type="secondary">无待合入新提交。</Typography.Text>
            )}
          </Card>
        )}

        {latestJob && updateStatus?.can_update && (
          <Card
            size="small"
            style={{ marginTop: 16 }}
            title={
              <Space>
                <span>最新更新任务：{latestJob.job_id}</span>
                <Tag color={getJobStatusMeta(latestJob.status).color}>
                  {getJobStatusMeta(latestJob.status).text}
                </Tag>
                {ACTIVE_JOB_STATUSES.has(latestJob.status) && <Spin size="small" />}
              </Space>
            }
          >
            <Descriptions size="small" column={{ xs: 1, sm: 2 }}>
              <Descriptions.Item label="版本变更">
                {(latestJob.from_sha || "").slice(0, 7) || "-"} →{" "}
                {(latestJob.to_sha || "").slice(0, 7) || "-"}
              </Descriptions.Item>
              <Descriptions.Item label="触发人">
                {latestJob.triggered_by || "-"}
              </Descriptions.Item>
              <Descriptions.Item label="当前步骤">
                {latestJob.current_step || "-"}
              </Descriptions.Item>
              <Descriptions.Item label="失败阶段">
                {latestJob.failed_stage ? (
                  <Tag color="red">{latestJob.failed_stage}</Tag>
                ) : (
                  "-"
                )}
              </Descriptions.Item>
              <Descriptions.Item label="开始时间">
                {latestJob.started_at
                  ? dayjs(latestJob.started_at).format("YYYY-MM-DD HH:mm:ss")
                  : "-"}
              </Descriptions.Item>
              <Descriptions.Item label="结束时间">
                {latestJob.finished_at
                  ? dayjs(latestJob.finished_at).format("YYYY-MM-DD HH:mm:ss")
                  : "-"}
              </Descriptions.Item>
            </Descriptions>
            {latestJob.error && (
              <Alert
                type="error"
                showIcon
                style={{ marginTop: 10 }}
                message={latestJob.error}
                description={latestJob.diagnostic_hint || undefined}
              />
            )}
            {latestJob.log_tail && (
              <pre
                style={{
                  marginTop: 10,
                  padding: 10,
                  background: "#141414",
                  color: "#e6f4ff",
                  borderRadius: 6,
                  fontSize: 12,
                  maxHeight: 220,
                  overflow: "auto",
                  whiteSpace: "pre-wrap",
                }}
              >
                {latestJob.log_tail}
              </pre>
            )}
          </Card>
        )}

        {updateStatus?.can_update && updateStatus?.enabled && (
          <Card size="small" title="最近更新历史" style={{ marginTop: 16 }}>
            <Table
              rowKey="job_id"
              size="small"
              loading={historyLoading}
              dataSource={historyData?.items ?? []}
              pagination={false}
              scroll={{ x: 820 }}
              columns={[
                { title: "更新编号", dataIndex: "job_id", width: 170 },
                {
                  title: "状态",
                  dataIndex: "status",
                  width: 110,
                  render: (s: string) => {
                    const m = getJobStatusMeta(s);
                    return <Tag color={m.color}>{m.text}</Tag>;
                  },
                },
                {
                  title: "版本变更",
                  width: 150,
                  render: (_: unknown, r: SystemUpdateJob) =>
                    `${(r.from_sha || "").slice(0, 7) || "-"} → ${
                      (r.to_sha || "").slice(0, 7) || "-"
                    }`,
                },
                { title: "触发人", dataIndex: "triggered_by", width: 100 },
                {
                  title: "开始时间",
                  dataIndex: "started_at",
                  width: 155,
                  render: (v?: string | null) =>
                    v ? dayjs(v).format("MM-DD HH:mm:ss") : "-",
                },
                {
                  title: "失败阶段 / 摘要",
                  render: (_: unknown, r: SystemUpdateJob) =>
                    r.error ? (
                      <Typography.Text type="danger">
                        {r.failed_stage ? `[${r.failed_stage}] ` : ""}
                        {r.error}
                      </Typography.Text>
                    ) : (
                      r.current_step || "-"
                    ),
                },
              ]}
            />
          </Card>
        )}
      </Card>

      <Modal
        title={drainConfirmInfo ? "确认排空在途任务并更新" : "确认在线一键更新"}
        open={confirmOpen}
        onCancel={() => {
          setConfirmOpen(false);
          setDrainConfirmInfo(null);
        }}
        footer={[
          <Button
            key="cancel"
            onClick={() => {
              setConfirmOpen(false);
              setDrainConfirmInfo(null);
            }}
          >
            取消
          </Button>,
          drainConfirmInfo ? (
            <Button
              key="drain-confirm"
              type="primary"
              danger
              loading={applyMut.isPending}
              onClick={() =>
                checkResult &&
                applyMut.mutate({
                  targetSha: checkResult.latest_sha,
                  waitForDrain: true,
                })
              }
            >
              确认排空并更新
            </Button>
          ) : (
            <Button
              key="apply"
              type="primary"
              danger
              loading={applyMut.isPending}
              onClick={() =>
                checkResult &&
                applyMut.mutate({
                  targetSha: checkResult.latest_sha,
                  waitForDrain: false,
                })
              }
            >
              确认开始更新
            </Button>
          ),
        ]}
      >
        {drainConfirmInfo ? (
          <Space direction="vertical" size="middle" style={{ width: "100%" }}>
            <Alert type="warning" showIcon message={drainConfirmInfo.message} />
            <Descriptions bordered size="small" column={1}>
              <Descriptions.Item label="手动测试发送中">
                {drainConfirmInfo.in_flight_counts?.direct_send ?? 0}
              </Descriptions.Item>
              <Descriptions.Item label="消息队列执行中">
                {drainConfirmInfo.in_flight_counts?.queue ?? 0}
              </Descriptions.Item>
              <Descriptions.Item label="协同剧本执行中">
                {drainConfirmInfo.in_flight_counts?.playbook ?? 0}
              </Descriptions.Item>
            </Descriptions>
            <Typography.Text type="secondary">
              点击「确认排空并更新」后，系统会立即停止新任务入队与发信，待在途任务自然结束（最长等待 120s）后自动执行构建与容器切换；维护期跳过的周期触发不会批量补发。
            </Typography.Text>
          </Space>
        ) : (
          <Space direction="vertical" size="small" style={{ width: "100%" }}>
            <Alert
              type="warning"
              showIcon
              message={`即将从 ${checkResult?.current_short_sha} 更新到 ${checkResult?.latest_short_sha}（${checkResult?.behind_count ?? 0} 个提交）`}
              description="更新过程会在隔离临时 worktree 中构建新镜像，构建失败不会影响当前线上容器；构建成功后会短时重启 app 与 web 容器（不触碰数据库与 Redis）。维护期跳过的定时任务不会批量补发。"
            />
          </Space>
        )}
      </Modal>
    </>
  );
}
