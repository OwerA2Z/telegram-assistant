import { useEffect, useRef, useState } from "react";
import axios from "axios";
import {
  Alert,
  Button,
  Card,
  Collapse,
  Drawer,
  Input,
  Space,
  Spin,
  Switch,
  Tag,
  Typography,
} from "antd";
import {
  BulbOutlined,
  CheckCircleOutlined,
  ClockCircleOutlined,
  ExclamationCircleOutlined,
  RobotOutlined,
  SettingOutlined,
  StopOutlined,
  WarningOutlined,
} from "@ant-design/icons";
import { useQuery } from "@tanstack/react-query";
import { useNavigate } from "react-router-dom";
import {
  diagnoseLogs,
  fetchAiStatus,
  type LogDiagnoseRequest,
  type LogDiagnoseResponseData,
} from "../api/ai";
import { LOG_STATUS_LABELS, getDisplayMeta } from "../utils/displayLabels";

export type AiDrawerScopeMode = "single" | "selected" | "filter";

interface LogAiDiagnosisDrawerProps {
  open: boolean;
  onClose: () => void;
  scopeMode: AiDrawerScopeMode;
  onScopeModeChange: (mode: "selected" | "filter") => void;
  targetLogId: number | null;
  selectedLogIds: number[];
  filters: {
    status?: string;
    taskId?: number;
    accountId?: number;
    playbookRunId?: number;
  };
}

const CONFIDENCE_META: Record<string, { label: string; color: string }> = {
  high: { label: "高置信", color: "red" },
  medium: { label: "中置信", color: "orange" },
  low: { label: "低置信", color: "default" },
};

const PRIORITY_COLOR: Record<string, string> = {
  P0: "red",
  P1: "gold",
  P2: "blue",
};

const DEGRADED_CODE_LABELS: Record<string, string> = {
  ai_disabled: "未启用",
  invalid_config: "配置不完整",
  timeout: "请求超时",
  network_error: "网络不可达",
  upstream_http_error: "Dify 接口异常",
  workflow_failed: "Workflow 执行失败",
  invalid_json_output: "JSON 解析降级",
};

function formatElapsed(ms: number): string {
  if (ms < 1000) return `${ms} ms`;
  return `${(ms / 1000).toFixed(2)} s`;
}

function isAbortError(err: unknown): boolean {
  if (axios.isCancel(err)) return true;
  if (err && typeof err === "object") {
    const maybe = err as { name?: string; code?: string };
    return maybe.name === "CanceledError" || maybe.name === "AbortError" || maybe.code === "ERR_CANCELED";
  }
  return false;
}

export function LogAiDiagnosisDrawer({
  open,
  onClose,
  scopeMode,
  onScopeModeChange,
  targetLogId,
  selectedLogIds,
  filters,
}: LogAiDiagnosisDrawerProps) {
  const navigate = useNavigate();
  const [includeContextLogs, setIncludeContextLogs] = useState(false);
  const [userQuestion, setUserQuestion] = useState("");
  const [submitting, setSubmitting] = useState(false);
  const [requestError, setRequestError] = useState<string | null>(null);
  const [diagnosisData, setDiagnosisData] = useState<LogDiagnoseResponseData | null>(null);

  const requestSeqRef = useRef(0);
  const abortControllerRef = useRef<AbortController | null>(null);

  const {
    data: aiStatus,
    isLoading: statusLoading,
    error: statusError,
  } = useQuery({
    queryKey: ["ai-status"],
    queryFn: ({ signal }) => fetchAiStatus(signal),
    enabled: open,
    refetchOnWindowFocus: false,
    retry: false,
  });

  const cancelInFlight = () => {
    requestSeqRef.current += 1;
    if (abortControllerRef.current) {
      abortControllerRef.current.abort();
      abortControllerRef.current = null;
    }
    setSubmitting(false);
  };

  // 关闭 Drawer 或切换诊断范围模式/目标日志时中止在途请求并清理过期状态，防止迟到回包覆盖
  useEffect(() => {
    if (!open) {
      cancelInFlight();
      return;
    }
    cancelInFlight();
    setRequestError(null);
    setDiagnosisData(null);
  }, [open, scopeMode, targetLogId]);

  useEffect(() => {
    return () => {
      cancelInFlight();
    };
  }, []);

  const isSingleMode = scopeMode === "single" && targetLogId !== null;
  const isSelectedMode = scopeMode === "selected" && selectedLogIds.length > 0;
  const isFilterMode = !isSingleMode && !isSelectedMode;
  const canToggleContextLogs = isFilterMode && !filters.status;

  const maxLogs = aiStatus?.max_logs ?? 30;
  const selectedExceedsLimit = isSelectedMode && selectedLogIds.length > maxLogs;
  const isDisabledByStatus = Boolean(aiStatus && !aiStatus.enabled);

  const handleRunDiagnosis = async () => {
    if (isDisabledByStatus) return;

    cancelInFlight();
    const seq = requestSeqRef.current;
    const controller = new AbortController();
    abortControllerRef.current = controller;

    // 发起瞬间快照参数，严格按当前抽屉显式 scopeMode 组装（避免 filter 模式误带勾选 log_ids）
    const payload: LogDiagnoseRequest = {};
    if (isSingleMode && targetLogId !== null) {
      payload.log_ids = [targetLogId];
    } else if (isSelectedMode) {
      payload.log_ids = [...selectedLogIds];
    } else {
      if (
        filters.status === "success" ||
        filters.status === "failed" ||
        filters.status === "pending"
      ) {
        payload.status = filters.status;
      } else {
        payload.include_context_logs = includeContextLogs;
      }
      if (filters.taskId !== undefined) payload.task_id = filters.taskId;
      if (filters.accountId !== undefined) payload.account_id = filters.accountId;
      if (filters.playbookRunId !== undefined) payload.playbook_run_id = filters.playbookRunId;
    }

    const trimmedQuestion = userQuestion.trim();
    if (trimmedQuestion) {
      payload.user_question = trimmedQuestion;
    }

    setSubmitting(true);
    setRequestError(null);

    try {
      const resp = await diagnoseLogs(payload, controller.signal);
      if (seq !== requestSeqRef.current) return;
      setDiagnosisData(resp);
    } catch (err) {
      if (seq !== requestSeqRef.current || isAbortError(err)) return;
      const msg = err instanceof Error ? err.message : "发起 AI 诊断失败";
      setRequestError(msg);
      setDiagnosisData(null);
    } finally {
      if (seq === requestSeqRef.current) {
        setSubmitting(false);
        abortControllerRef.current = null;
      }
    }
  };

  const renderScopeSummary = () => {
    if (isSingleMode) {
      return (
        <Space wrap align="center">
          <Tag color="red">单条失败日志 #{targetLogId}</Tag>
          <Button
            size="small"
            type="link"
            onClick={() => onScopeModeChange("filter")}
            style={{ padding: 0 }}
          >
            切回当前筛选范围
          </Button>
          {selectedLogIds.length > 0 && (
            <Button
              size="small"
              type="link"
              onClick={() => onScopeModeChange("selected")}
              style={{ padding: 0 }}
            >
              改用已勾选 {selectedLogIds.length} 条
            </Button>
          )}
        </Space>
      );
    }
    if (isSelectedMode) {
      return (
        <Space wrap align="center">
          <Tag color="blue">已勾选 {selectedLogIds.length} 条日志</Tag>
          <Button
            size="small"
            type="link"
            onClick={() => onScopeModeChange("filter")}
            style={{ padding: 0 }}
          >
            切回当前筛选范围
          </Button>
          {selectedExceedsLimit && (
            <Typography.Text type="danger" style={{ fontSize: 12 }}>
              超出单次上限（最多 {maxLogs} 条），请减少勾选数量
            </Typography.Text>
          )}
        </Space>
      );
    }
    const statusMeta = filters.status ? getDisplayMeta(LOG_STATUS_LABELS, filters.status) : null;
    return (
      <Space wrap align="center">
        {statusMeta ? (
          <Tag color={statusMeta.color}>按状态：{statusMeta.label}</Tag>
        ) : (
          <Tag color={includeContextLogs ? "geekblue" : "red"}>
            {includeContextLogs ? "当前筛选（含同期全部状态日志）" : "当前筛选（默认收敛失败日志）"}
          </Tag>
        )}
        {filters.taskId !== undefined && <Tag>任务 #{filters.taskId}</Tag>}
        {filters.accountId !== undefined && <Tag>账号 #{filters.accountId}</Tag>}
        {filters.playbookRunId !== undefined && <Tag color="purple">剧本运行 #{filters.playbookRunId}</Tag>}
        {selectedLogIds.length > 0 && (
          <Button
            size="small"
            type="link"
            onClick={() => onScopeModeChange("selected")}
            style={{ padding: 0 }}
          >
            改用已勾选 {selectedLogIds.length} 条
          </Button>
        )}
      </Space>
    );
  };

  const handleGoToAiSettings = () => {
    onClose();
    navigate("/system-settings?tab=ai-diagnosis");
  };

  const result = diagnosisData?.result;

  return (
    <Drawer
      title={
        <Space>
          <RobotOutlined />
          <span>AI 发送日志失败诊断</span>
        </Space>
      }
      placement="right"
      width={680}
      open={open}
      onClose={onClose}
    >
      <Space direction="vertical" size={16} style={{ width: "100%" }}>
        <Alert
          type="info"
          showIcon
          message="AI 辅助诊断，仅供参考（只读分析，不修改配置）"
          description="系统仅对敏感信息脱敏后的发送日志执行只读排障分析，不会自动重试任务、删除日志或修改任何任务/剧本/账号配置。打开此抽屉期间已暂停列表每 5 秒自动刷新。"
        />

        {statusLoading ? (
          <div style={{ textAlign: "center", padding: "12px 0" }}>
            <Spin size="small" /> <Typography.Text type="secondary">正在检查 AI 诊断能力状态…</Typography.Text>
          </div>
        ) : statusError ? (
          <Alert
            type="error"
            showIcon
            message="无法获取 AI 诊断配置状态"
            description={statusError instanceof Error ? statusError.message : "请稍后重试"}
          />
        ) : null}

        {aiStatus && !aiStatus.enabled && (
          <Alert
            type="warning"
            showIcon
            message="AI 发送日志诊断功能当前未启用"
            description={
              <Space direction="vertical" size={8} style={{ width: "100%" }}>
                <Typography.Text>
                  请前往「系统设置 → AI 诊断接入」一键开启并配置 Dify API 地址与 Workflow App API Key（保存后零重启即时生效，密钥在服务端加密存储）。
                </Typography.Text>
                <div>
                  <Button
                    type="primary"
                    size="small"
                    icon={<SettingOutlined />}
                    onClick={handleGoToAiSettings}
                  >
                    前往系统设置配置
                  </Button>
                </div>
                <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                  未在系统设置中保存过前，后端仍自动读取根目录 <Typography.Text code>.env</Typography.Text> 中的{" "}
                  <Typography.Text code>DIFY_*</Typography.Text> 作为默认兜底；Workflow 编排与 Prompt 模板见{" "}
                  <Typography.Text code>docs/solution/logs-dify-mvp-guide.md</Typography.Text>。
                </Typography.Text>
              </Space>
            }
          />
        )}

        {aiStatus && aiStatus.enabled && !aiStatus.configured && (
          <Alert
            type="warning"
            showIcon
            message="Dify 接入配置不完整或地址未通过安全校验"
            description={
              <Space direction="vertical" size={8} style={{ width: "100%" }}>
                <Typography.Text>
                  已开启 AI 日志诊断，但检测到 Dify Base URL（仅支持 http/https 且须通过防 SSRF 校验）或 API Key 尚未配置完整，发起诊断将返回优雅降级提示。
                </Typography.Text>
                <div>
                  <Button
                    type="primary"
                    size="small"
                    icon={<SettingOutlined />}
                    onClick={handleGoToAiSettings}
                  >
                    前往系统设置配置
                  </Button>
                </div>
              </Space>
            }
          />
        )}

        <Card size="small" title="本次诊断范围与侧重点">
          <Space direction="vertical" size={12} style={{ width: "100%" }}>
            <div>
              <Typography.Text type="secondary" style={{ display: "block", marginBottom: 6 }}>
                目标范围（最多纳入 {maxLogs} 条 / {aiStatus?.max_chars ?? 24000} 字符）
              </Typography.Text>
              {renderScopeSummary()}
            </div>

            {canToggleContextLogs && (
              <Space align="center">
                <Switch
                  size="small"
                  checked={includeContextLogs}
                  onChange={setIncludeContextLogs}
                  disabled={submitting || isDisabledByStatus}
                />
                <Typography.Text>包含同期成功/待发送日志作上下文</Typography.Text>
              </Space>
            )}

            <div>
              <Typography.Text type="secondary" style={{ display: "block", marginBottom: 6 }}>
                关注问题或排障侧重点（可选，最多 300 字）
              </Typography.Text>
              <Input.TextArea
                rows={2}
                maxLength={300}
                showCount
                value={userQuestion}
                onChange={(e) => setUserQuestion(e.target.value)}
                disabled={submitting || isDisabledByStatus}
                placeholder="例如：为什么最近连续出现机器人回复正则提取失败？或是否存在限流顺延？"
              />
            </div>

            <Space>
              <Button
                type="primary"
                icon={<RobotOutlined />}
                loading={submitting}
                disabled={isDisabledByStatus || selectedExceedsLimit || statusLoading}
                onClick={handleRunDiagnosis}
              >
                {diagnosisData ? "重新诊断" : "开始诊断"}
              </Button>
              {submitting && (
                <Button icon={<StopOutlined />} onClick={cancelInFlight}>
                  取消本次诊断
                </Button>
              )}
              {aiStatus && (
                <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                  后端超时上限 {aiStatus.timeout_seconds}s
                </Typography.Text>
              )}
            </Space>
          </Space>
        </Card>

        {requestError && (
          <Alert type="error" showIcon message="无法执行本次诊断" description={requestError} />
        )}

        {submitting && (
          <Card size="small">
            <Space
              direction="vertical"
              align="center"
              style={{ width: "100%", padding: "24px 0" }}
            >
              <Spin />
              <Typography.Text type="secondary">
                正在脱敏聚合日志并调用 Dify Workflow 分析，请稍候…
              </Typography.Text>
            </Space>
          </Card>
        )}

        {!submitting && diagnosisData && (
          <Space direction="vertical" size={12} style={{ width: "100%" }}>
            {/* 统计与耗时栏 */}
            <Space wrap>
              {diagnosisData.input_stats && (
                <>
                  <Tag icon={<CheckCircleOutlined />} color="processing">
                    纳入 {diagnosisData.input_stats.included_count} 条（失败{" "}
                    {diagnosisData.input_stats.failed_count} 条）
                  </Tag>
                  <Tag>
                    脱敏载荷 {diagnosisData.input_stats.char_count} /{" "}
                    {diagnosisData.input_stats.max_chars} 字符
                  </Tag>
                </>
              )}
              <Tag icon={<ClockCircleOutlined />} color="default">
                耗时 {formatElapsed(diagnosisData.elapsed_ms)}
              </Tag>
              {diagnosisData.workflow_run_id && (
                <Tag color="default">Run: {diagnosisData.workflow_run_id.slice(0, 12)}</Tag>
              )}
            </Space>

            {diagnosisData.input_stats?.truncated && (
              <Alert
                type="warning"
                showIcon
                message="输入日志已按条数/字符预算裁剪"
                description={diagnosisData.input_stats.truncation_reason || "已优先保留最新失败日志与核心错误信息。"}
              />
            )}

            {/* 降级或未启用态 */}
            {(diagnosisData.status === "degraded" || diagnosisData.status === "disabled") && (
              <Alert
                type="warning"
                showIcon
                icon={<WarningOutlined />}
                message={
                  <Space>
                    <span>
                      {diagnosisData.status === "disabled"
                        ? "AI 诊断未启用"
                        : "AI 诊断已优雅降级（不影响原有发送日志与调度主链路）"}
                    </span>
                    {diagnosisData.degraded_code && (
                      <Tag color="orange">
                        {DEGRADED_CODE_LABELS[diagnosisData.degraded_code] ||
                          diagnosisData.degraded_code}
                      </Tag>
                    )}
                  </Space>
                }
                description={diagnosisData.degraded_message || "Dify 服务暂不可用，请稍后重试。"}
              />
            )}

            {diagnosisData.raw_output_preview && (
              <Collapse
                size="small"
                items={[
                  {
                    key: "raw_preview",
                    label: "查看脱敏原始输出预览（最多 500 字符）",
                    children: (
                      <pre
                        style={{
                          margin: 0,
                          whiteSpace: "pre-wrap",
                          wordBreak: "break-word",
                          fontSize: 12,
                          maxHeight: 220,
                          overflowY: "auto",
                        }}
                      >
                        {diagnosisData.raw_output_preview}
                      </pre>
                    ),
                  },
                ]}
              />
            )}

            {/* 5 段结构化诊断结果 */}
            {diagnosisData.status === "ok" && result && (
              <>
                <Card
                  size="small"
                  title={
                    <Space>
                      <BulbOutlined />
                      <span>1. 核心异常摘要</span>
                    </Space>
                  }
                >
                  <Typography.Paragraph style={{ marginBottom: 0 }}>
                    {result.summary}
                  </Typography.Paragraph>
                </Card>

                <Card
                  size="small"
                  title={
                    <Space>
                      <ExclamationCircleOutlined />
                      <span>2. 根因归类（{result.root_cause_categories.length}）</span>
                    </Space>
                  }
                >
                  {result.root_cause_categories.length === 0 ? (
                    <Typography.Text type="secondary">未归类出明确根因类别。</Typography.Text>
                  ) : (
                    <Space direction="vertical" size={10} style={{ width: "100%" }}>
                      {result.root_cause_categories.map((item, idx) => {
                        const conf = CONFIDENCE_META[item.confidence] ?? CONFIDENCE_META.medium;
                        return (
                          <div
                            key={`${item.category}-${idx}`}
                            style={{
                              padding: "8px 10px",
                              background: "#fafafa",
                              borderRadius: 6,
                              border: "1px solid #f0f0f0",
                            }}
                          >
                            <Space wrap style={{ marginBottom: 4 }}>
                              <Typography.Text strong>{item.label}</Typography.Text>
                              <Tag color={conf.color}>{conf.label}</Tag>
                              {item.evidence_log_ids.map((id) => (
                                <Tag key={id} color="default">
                                  日志 #{id}
                                </Tag>
                              ))}
                            </Space>
                            {item.explanation && (
                              <Typography.Paragraph
                                type="secondary"
                                style={{ marginBottom: 0, fontSize: 13 }}
                              >
                                {item.explanation}
                              </Typography.Paragraph>
                            )}
                          </div>
                        );
                      })}
                    </Space>
                  )}
                </Card>

                <Card
                  size="small"
                  title={`3. 疑似触发点与配置检查项（${result.suspected_triggers.length}）`}
                >
                  {result.suspected_triggers.length === 0 ? (
                    <Typography.Text type="secondary">暂无特定配置检查项。</Typography.Text>
                  ) : (
                    <Space direction="vertical" size={8} style={{ width: "100%" }}>
                      {result.suspected_triggers.map((item, idx) => (
                        <div
                          key={`${item.target}-${idx}`}
                          style={{
                            padding: "8px 10px",
                            background: "#fafafa",
                            borderRadius: 6,
                            border: "1px solid #f0f0f0",
                          }}
                        >
                          <Space wrap style={{ marginBottom: 4 }}>
                            <Typography.Text strong>{item.target}</Typography.Text>
                            {item.evidence_log_ids.map((id) => (
                              <Tag key={id}>日志 #{id}</Tag>
                            ))}
                          </Space>
                          <Typography.Paragraph style={{ marginBottom: 0, fontSize: 13 }}>
                            {item.check_item}
                          </Typography.Paragraph>
                        </div>
                      ))}
                    </Space>
                  )}
                </Card>

                <Card
                  size="small"
                  title={`4. 可操作排查建议（${result.actionable_suggestions.length}）`}
                >
                  {result.actionable_suggestions.length === 0 ? (
                    <Typography.Text type="secondary">暂无排查建议。</Typography.Text>
                  ) : (
                    <Space direction="vertical" size={8} style={{ width: "100%" }}>
                      {result.actionable_suggestions.map((item, idx) => (
                        <div
                          key={`suggestion-${idx}`}
                          style={{
                            padding: "8px 10px",
                            background: "#fafafa",
                            borderRadius: 6,
                            border: "1px solid #f0f0f0",
                          }}
                        >
                          <Space align="start">
                            <Tag color={PRIORITY_COLOR[item.priority] || "blue"}>
                              {item.priority}
                            </Tag>
                            <div>
                              <Typography.Text strong>{item.action}</Typography.Text>
                              {item.expected_effect && (
                                <Typography.Paragraph
                                  type="secondary"
                                  style={{ marginBottom: 0, marginTop: 4, fontSize: 12 }}
                                >
                                  预期效果：{item.expected_effect}
                                </Typography.Paragraph>
                              )}
                            </div>
                          </Space>
                        </div>
                      ))}
                    </Space>
                  )}
                </Card>

                <Card size="small" title="5. 不确定项与人工复核提示">
                  {result.uncertainties.length === 0 ? (
                    <Typography.Text type="secondary">
                      暂无额外不确定项，仍建议结合实际群内消息与后台任务配置人工复核。
                    </Typography.Text>
                  ) : (
                    <ul style={{ margin: 0, paddingLeft: 18 }}>
                      {result.uncertainties.map((item, idx) => (
                        <li key={`uncertainty-${idx}`} style={{ marginBottom: 4 }}>
                          <Typography.Text>{item}</Typography.Text>
                        </li>
                      ))}
                    </ul>
                  )}
                </Card>
              </>
            )}
          </Space>
        )}
      </Space>
    </Drawer>
  );
}
