import { useEffect, useMemo, useState } from "react";
import {
  Alert,
  AutoComplete,
  Button,
  Card,
  Col,
  Collapse,
  Descriptions,
  Divider,
  Input,
  InputNumber,
  Modal,
  Row,
  Select,
  Space,
  Steps,
  Switch,
  Tag,
  Tooltip,
  Typography,
} from "antd";
import {
  CheckCircleOutlined,
  DeleteOutlined,
  PlusOutlined,
  ReloadOutlined,
  SettingOutlined,
  SwapOutlined,
  WarningOutlined,
} from "@ant-design/icons";
import type { Account } from "../api/accounts";
import type { Playbook, PlaybookStep } from "../api/playbooks";
import type { TaskSetSummary } from "../api/taskSets";
import { GroupSelect } from "./GroupSelect";
import {
  PlaybookScheduleEditor,
  formatPlaybookScheduleSummary,
  validateScheduleQuotaValue,
} from "./PlaybookScheduleEditor";
import {
  PlaybookStepEditor,
  type StepRoleMeta,
} from "./PlaybookStepEditor";
import {
  PLAYBOOK_PRESETS,
  buildPlaybookPayloadFromDraft,
  clonePresetContent,
  collectAvailableAccountTags,
  estimateRoleAccounts,
  generatePlaybookCode,
  inferFrequentGroupAndBot,
  isCodeConflictError,
  validatePlaybookDraft,
  type PlaybookDraft,
  type PlaybookPresetId,
  type RoleRowForm,
} from "../utils/playbookCreateHelpers";

export interface PlaybookCreateWizardProps {
  open: boolean;
  initialDraft: PlaybookDraft | null;
  allPlaybooks: Playbook[];
  allAccounts: Account[];
  accountsTotal: number;
  allTaskSets: TaskSetSummary[];
  taskSetsLoading: boolean;
  taskSetsError: boolean;
  taskSetsLoaded: boolean;
  onRefetchTaskSets: () => void;
  appTimezone: string;
  submitting: boolean;
  submitError: string | null;
  submitErrorSeq?: number;
  onClearSubmitError: () => void;
  onCancel: () => void;
  onSwitchToExpert: (draft: PlaybookDraft) => void;
  onSubmit: (payload: Record<string, unknown>, draft: PlaybookDraft) => void;
}

export function PlaybookCreateWizard({
  open,
  initialDraft,
  allPlaybooks,
  allAccounts,
  accountsTotal,
  allTaskSets,
  taskSetsLoading,
  taskSetsError,
  taskSetsLoaded,
  onRefetchTaskSets,
  appTimezone,
  submitting,
  submitError,
  submitErrorSeq = 0,
  onClearSubmitError,
  onCancel,
  onSwitchToExpert,
  onSubmit,
}: PlaybookCreateWizardProps) {
  const [currentStep, setCurrentStep] = useState<0 | 1 | 2>(0);
  const [draft, setDraft] = useState<PlaybookDraft | null>(null);
  const [hasManualEdits, setHasManualEdits] = useState(false);
  const [advancedBasicOpen, setAdvancedBasicOpen] = useState(false);
  const [localError, setLocalError] = useState<string | null>(null);
  const [highlightField, setHighlightField] = useState<string | null>(null);
  const [highlightStepIndex, setHighlightStepIndex] = useState<number | null>(null);

  useEffect(() => {
    if (open && initialDraft) {
      setDraft(JSON.parse(JSON.stringify(initialDraft)) as PlaybookDraft);
      setCurrentStep(0);
      setHasManualEdits(false);
      setAdvancedBasicOpen(false);
      setLocalError(null);
      setHighlightField(null);
      setHighlightStepIndex(null);
    }
  }, [open, initialDraft]);

  // 后端返回 code 唯一约束冲突时，自动跳回第 1 步并展开高级 Code 输入区
  useEffect(() => {
    if (open && submitError && isCodeConflictError(submitError)) {
      setCurrentStep(0);
      setAdvancedBasicOpen(true);
      setHighlightField("code");
    }
  }, [open, submitError, submitErrorSeq]);

  const existingCodes = useMemo(
    () => allPlaybooks.map((p) => p.code),
    [allPlaybooks]
  );

  const frequentDefaults = useMemo(
    () => inferFrequentGroupAndBot(allPlaybooks),
    [allPlaybooks]
  );

  const availableAccountTags = useMemo(
    () => collectAvailableAccountTags(allAccounts),
    [allAccounts]
  );

  const taskSetMap = useMemo(
    () => new Map<number, TaskSetSummary>(allTaskSets.map((ts) => [ts.id, ts])),
    [allTaskSets]
  );

  const roleNames = useMemo(
    () =>
      (draft?.roles_list ?? [])
        .map((r) => (r.role_name || "").trim())
        .filter(Boolean),
    [draft?.roles_list]
  );

  const roleMetaMap = useMemo(() => {
    const map: Record<string, StepRoleMeta> = {};
    for (const r of draft?.roles_list ?? []) {
      const name = (r.role_name || "").trim();
      if (!name) continue;
      map[name] = {
        limit: r.limit,
        minCount: r.min_count,
        mode: r.mode,
        accountCount: r.account_ids?.length,
      };
    }
    return map;
  }, [draft?.roles_list]);

  const roleEstimates = useMemo(
    () =>
      (draft?.roles_list ?? []).map((r) =>
        estimateRoleAccounts(r, allAccounts, accountsTotal, taskSetMap)
      ),
    [draft?.roles_list, allAccounts, accountsTotal, taskSetMap]
  );

  const liveDraftIssues = useMemo(() => {
    if (!draft) return [];
    return validatePlaybookDraft(draft, {
      taskSetMap,
      taskSetsLoaded,
      scheduleValidator: validateScheduleQuotaValue,
      maxStep: 2,
    });
  }, [draft, taskSetMap, taskSetsLoaded]);

  const varKeys = useMemo(
    () => Object.keys(draft?.vars ?? {}),
    [draft?.vars]
  );

  if (!draft) return null;

  const updateDraft = (
    updater: (prev: PlaybookDraft) => PlaybookDraft,
    markManualEdit = false
  ) => {
    setDraft((prev) => (prev ? updater(prev) : prev));
    if (markManualEdit) setHasManualEdits(true);
    if (localError) setLocalError(null);
    if (submitError) onClearSubmitError();
  };

  const handleNameChange = (nextName: string) => {
    updateDraft((prev) => {
      if (prev.codeManuallyEdited) {
        return { ...prev, name: nextName };
      }
      const asciiSlug = nextName
        .trim()
        .toLowerCase()
        .replace(/[^a-z0-9_-]+/g, "_")
        .replace(/_+/g, "_")
        .replace(/^[_-]+|[_-]+$/g, "");
      if (asciiSlug.length >= 3) {
        return {
          ...prev,
          name: nextName,
          code: generatePlaybookCode(nextName, existingCodes),
        };
      }
      // 纯中文或短名称：若已有合法 pb_ 前缀自动码则保持稳定，不随每次按键抖动
      const keepExistingAuto = prev.code && /^pb_\d{8}_[a-z0-9_]+$/i.test(prev.code);
      return {
        ...prev,
        name: nextName,
        code: keepExistingAuto
          ? prev.code
          : generatePlaybookCode(nextName, existingCodes),
      };
    });
    if (highlightField === "name" && nextName.trim()) {
      setHighlightField(null);
    }
  };

  const applyPreset = (presetId: PlaybookPresetId) => {
    const content = clonePresetContent(presetId);
    updateDraft(
      (prev) => ({
        ...prev,
        presetId,
        roles_list: content.roles,
        steps: content.steps,
        vars: content.vars,
      }),
      false
    );
    setHasManualEdits(false);
    setHighlightStepIndex(null);
  };

  const handleSelectPreset = (presetId: PlaybookPresetId) => {
    if (submitting) return;
    if (draft.presetId === presetId && !draft.clonedFromName) return;
    if (hasManualEdits || draft.clonedFromName) {
      Modal.confirm({
        title: "确认切换场景预设？",
        content:
          "切换预设会替换当前草稿中的参与角色与执行步骤，剧本名称、目标群组与机器人设置会保留。",
        okText: "确认切换",
        cancelText: "保留当前草稿",
        onOk: () => applyPreset(presetId),
      });
      return;
    }
    applyPreset(presetId);
  };

  const updateRole = (idx: number, patch: Partial<RoleRowForm>) => {
    updateDraft(
      (prev) => ({
        ...prev,
        roles_list: prev.roles_list.map((r, i) => (i === idx ? { ...r, ...patch } : r)),
      }),
      true
    );
  };

  const addRole = () => {
    updateDraft(
      (prev) => ({
        ...prev,
        roles_list: [
          ...prev.roles_list,
          {
            role_name: `role_${prev.roles_list.length + 1}`,
            mode: "by_tags",
            account_ids: [],
            required_tags: [],
            exclude_tags: [],
            only_active: true,
            only_idle: true,
            limit: 1,
            min_count: 1,
          },
        ],
      }),
      true
    );
  };

  const removeRole = (idx: number) => {
    updateDraft(
      (prev) => ({
        ...prev,
        roles_list: prev.roles_list.filter((_, i) => i !== idx),
      }),
      true
    );
  };

  const handleStepsChange = (nextSteps: PlaybookStep[]) => {
    updateDraft(
      (prev) => ({
        ...prev,
        steps: nextSteps,
      }),
      true
    );
    setHighlightStepIndex(null);
  };

  const focusIssue = (issue: ReturnType<typeof validatePlaybookDraft>[number]) => {
    setLocalError(issue.message);
    setCurrentStep(issue.step);
    setHighlightField(issue.field);
    setHighlightStepIndex(issue.stepIndex ?? null);
    if (issue.field === "code" || issue.field === "scheduleQuota") {
      setAdvancedBasicOpen(true);
    }
  };

  const handleNextStep = () => {
    const issues = validatePlaybookDraft(draft, {
      taskSetMap,
      taskSetsLoaded,
      scheduleValidator: validateScheduleQuotaValue,
      maxStep: currentStep,
    });
    if (issues.length > 0) {
      focusIssue(issues[0]);
      return;
    }
    setLocalError(null);
    setHighlightField(null);
    setHighlightStepIndex(null);
    setCurrentStep((prev) => (prev < 2 ? ((prev + 1) as 0 | 1 | 2) : prev));
  };

  const handleStepBarChange = (target: number) => {
    if (submitting) return;
    const nextStep = target as 0 | 1 | 2;
    if (nextStep <= currentStep) {
      setCurrentStep(nextStep);
      return;
    }
    const issues = validatePlaybookDraft(draft, {
      taskSetMap,
      taskSetsLoaded,
      scheduleValidator: validateScheduleQuotaValue,
      maxStep: currentStep,
    });
    if (issues.length > 0) {
      focusIssue(issues[0]);
      return;
    }
    setLocalError(null);
    setHighlightField(null);
    setHighlightStepIndex(null);
    setCurrentStep(nextStep);
  };

  const handleFinalSubmit = () => {
    if (submitting) return;
    const issues = validatePlaybookDraft(draft, {
      taskSetMap,
      taskSetsLoaded,
      scheduleValidator: validateScheduleQuotaValue,
      maxStep: 2,
    });
    if (issues.length > 0) {
      focusIssue(issues[0]);
      return;
    }
    setLocalError(null);
    setHighlightField(null);
    setHighlightStepIndex(null);
    const payload = buildPlaybookPayloadFromDraft(draft);
    onSubmit(payload, draft);
  };

  const displayError = localError || submitError;
  const scheduleSummaryText = formatPlaybookScheduleSummary(
    {
      trigger_type: draft.scheduleQuota.trigger_type,
      trigger_config: draft.scheduleQuota.trigger_config,
      daily_window_start: draft.scheduleQuota.daily_window_start,
      daily_window_end: draft.scheduleQuota.daily_window_end,
      schedule_run_count: draft.scheduleQuota.schedule_run_count,
      schedule_run_interval_seconds: draft.scheduleQuota.schedule_run_interval_seconds,
    },
    appTimezone
  );

  return (
    <Modal
      title={
        <div
          style={{
            display: "flex",
            justifyContent: "space-between",
            alignItems: "center",
            gap: 12,
            paddingRight: 28,
            flexWrap: "wrap",
          }}
        >
          <Space size={8} wrap>
            <span>{draft.clonedFromName ? "复制创建协同剧本" : "新建协同剧本"}</span>
            <Tag color="blue" style={{ marginInlineEnd: 0 }}>
              3 步快速向导
            </Tag>
          </Space>
          <Tooltip title="无损保留当前全部已填内容，切换到完整 6-Tab 专业编辑器（含定时配额、静态变量、共用输出模板与清理步骤）">
            <Button
              size="small"
              icon={<SwapOutlined />}
              disabled={submitting}
              onClick={() => {
                if (!submitting) onSwitchToExpert(draft);
              }}
            >
              切换完整专业视图
            </Button>
          </Tooltip>
        </div>
      }
      open={open}
      width={980}
      style={{ maxWidth: "calc(100vw - 24px)", top: 24 }}
      styles={{ body: { maxHeight: "74vh", overflowY: "auto", paddingTop: 12 } }}
      closable={!submitting}
      maskClosable={!submitting}
      keyboard={!submitting}
      onCancel={() => {
        if (!submitting) onCancel();
      }}
      footer={
        <div
          style={{
            display: "flex",
            justifyContent: "space-between",
            alignItems: "center",
            gap: 8,
            flexWrap: "wrap",
          }}
        >
          <Button onClick={onCancel} disabled={submitting}>
            取消
          </Button>
          <Space>
            {currentStep > 0 && (
              <Button
                onClick={() => setCurrentStep((prev) => (prev - 1) as 0 | 1 | 2)}
                disabled={submitting}
              >
                上一步
              </Button>
            )}
            {currentStep < 2 ? (
              <Button key="wizard-next-btn" type="primary" onClick={handleNextStep}>
                下一步
              </Button>
            ) : (
              <Button
                key="wizard-submit-btn"
                type="primary"
                loading={submitting}
                disabled={submitting}
                onClick={handleFinalSubmit}
              >
                立即创建
              </Button>
            )}
          </Space>
        </div>
      }
    >
      <Steps
        size="small"
        current={currentStep}
        onChange={handleStepBarChange}
        style={{ marginBottom: 16 }}
        items={[
          { title: "选起点与基础目标" },
          { title: "配参与角色与账号" },
          { title: "编排步骤与创建摘要" },
        ]}
      />

      {displayError && (
        <Alert
          type="error"
          showIcon
          closable
          style={{ marginBottom: 14 }}
          message={displayError}
          onClose={() => {
            setLocalError(null);
            onClearSubmitError();
          }}
        />
      )}

      {/* ==================== STEP 1: 选起点与基础目标（常驻 DOM 保活） ==================== */}
      <div style={{ display: currentStep === 0 ? "block" : "none" }}>
        <Space direction="vertical" size={14} style={{ width: "100%" }}>
          {draft.clonedFromName ? (
            <Alert
              type="info"
              showIcon
              message={`复制自「${draft.clonedFromName}」（${draft.clonedFromCode}）`}
              description="已自动生成去重后的唯一 Code 与副本名称，原有角色、步骤、变量与定时配额均已无损带入。"
            />
          ) : (
            <div>
              <Typography.Text
                strong
                style={{ display: "block", marginBottom: 8, fontSize: 13 }}
              >
                选择场景起点（可随时修改或切换）
              </Typography.Text>
              <div
                style={{
                  display: "grid",
                  gridTemplateColumns: "repeat(auto-fit, minmax(200px, 1fr))",
                  gap: 10,
                }}
              >
                {PLAYBOOK_PRESETS.map((preset) => {
                  const selected = draft.presetId === preset.id;
                  return (
                    <Card
                      key={preset.id}
                      size="small"
                      hoverable
                      onClick={() => handleSelectPreset(preset.id)}
                      style={{
                        cursor: "pointer",
                        borderColor: selected ? "#1677ff" : "#e2e8f0",
                        background: selected ? "#f0f7ff" : "#ffffff",
                        boxShadow: selected
                          ? "0 0 0 2px rgba(22, 119, 255, 0.14)"
                          : undefined,
                      }}
                      styles={{ body: { padding: "10px 12px" } }}
                    >
                      <div
                        style={{
                          display: "flex",
                          justifyContent: "space-between",
                          alignItems: "center",
                          gap: 6,
                          marginBottom: 4,
                        }}
                      >
                        <Typography.Text strong style={{ fontSize: 13 }}>
                          {preset.title}
                        </Typography.Text>
                        <Tag
                          color={selected ? "blue" : "default"}
                          style={{ marginInlineEnd: 0, fontSize: 11 }}
                        >
                          {preset.badge}
                        </Tag>
                      </div>
                      <Typography.Text
                        type="secondary"
                        style={{ fontSize: 12, display: "block", lineHeight: 1.45 }}
                      >
                        {preset.subtitle}
                      </Typography.Text>
                      <div style={{ marginTop: 6, fontSize: 11, color: "#64748b" }}>
                        {preset.roles.length} 角色 · {preset.steps.length} 步骤
                      </div>
                    </Card>
                  );
                })}
              </div>
            </div>
          )}

          <Card size="small" title="基础信息与目标群/Bot">
            <Row gutter={[12, 12]}>
              <Col xs={24} md={14}>
                <div style={{ marginBottom: 4, fontSize: 13, fontWeight: 500 }}>
                  <span style={{ color: "#ff4d4f", marginRight: 4 }}>*</span>
                  剧本名称
                </div>
                <Input
                  placeholder="如 日常宗门签到 / 组队副本"
                  value={draft.name}
                  status={highlightField === "name" ? "error" : undefined}
                  onChange={(e) => handleNameChange(e.target.value)}
                />
              </Col>
              <Col xs={24} md={10}>
                <div style={{ marginBottom: 4, fontSize: 13, fontWeight: 500 }}>
                  描述（可选）
                </div>
                <Input
                  placeholder="简述该剧本用途或注意事项"
                  value={draft.description}
                  onChange={(e) =>
                    updateDraft((prev) => ({ ...prev, description: e.target.value }))
                  }
                />
              </Col>
              <Col xs={24} md={12}>
                <div style={{ marginBottom: 4, fontSize: 13, fontWeight: 500 }}>
                  目标群组（可选，已自动预填常用群）
                </div>
                <GroupSelect
                  allowClear
                  value={draft.group_id ?? undefined}
                  fallbackGroupName={draft.group_name}
                  onChange={(val, option) => {
                    const singleOpt = Array.isArray(option) ? option[0] : option;
                    const optGroup = (
                      singleOpt as { group?: { name?: string } } | undefined
                    )?.group;
                    const nextGroupName =
                      val == null ? null : optGroup?.name ?? null;
                    updateDraft((prev) => ({
                      ...prev,
                      group_id: val ?? null,
                      group_name: nextGroupName,
                    }));
                  }}
                />
              </Col>
              <Col xs={24} md={12}>
                <div style={{ marginBottom: 4, fontSize: 13, fontWeight: 500 }}>
                  目标机器人（@用户名或数字 ID，可选）
                </div>
                <AutoComplete
                  style={{ width: "100%" }}
                  allowClear
                  value={draft.bot_identifier ?? ""}
                  options={frequentDefaults.botSuggestions.map((b) => ({ value: b }))}
                  placeholder="@your_game_bot"
                  onChange={(val) =>
                    updateDraft((prev) => ({
                      ...prev,
                      bot_identifier: val ? val : null,
                    }))
                  }
                />
              </Col>
            </Row>
          </Card>

          <Collapse
            size="small"
            activeKey={advancedBasicOpen ? ["adv_basic"] : []}
            onChange={(keys) =>
              setAdvancedBasicOpen(
                Array.isArray(keys) ? keys.includes("adv_basic") : keys === "adv_basic"
              )
            }
            items={[
              {
                key: "adv_basic",
                label: (
                  <Space size={8} wrap>
                    <SettingOutlined />
                    <span>高级基础与定时设置（唯一 Code 已自动生成，可按需修改）</span>
                    <Tag color="geekblue" style={{ marginInlineEnd: 0 }}>
                      Code: {draft.code || "(空)"}
                    </Tag>
                    {draft.scheduleQuota.trigger_type !== "manual" && (
                      <Tag color="blue" style={{ marginInlineEnd: 0 }}>
                        {scheduleSummaryText}
                      </Tag>
                    )}
                  </Space>
                ),
                children: (
                  <Space direction="vertical" size={12} style={{ width: "100%" }}>
                    <Row gutter={[12, 12]} align="bottom">
                      <Col xs={24} md={14}>
                        <div style={{ marginBottom: 4, fontSize: 12, color: "#475569" }}>
                          剧本唯一 Code（同账号下唯一，留给命令集 JSON 幂等导入识别）
                        </div>
                        <Space.Compact style={{ width: "100%" }}>
                          <Input
                            value={draft.code}
                            status={highlightField === "code" ? "error" : undefined}
                            placeholder="如 custom_team_checkin"
                            onChange={(e) => {
                              const nextCode = e.target.value;
                              updateDraft((prev) => ({
                                ...prev,
                                code: nextCode,
                                codeManuallyEdited: true,
                              }));
                              if (highlightField === "code" && nextCode.trim()) {
                                setHighlightField(null);
                              }
                            }}
                          />
                          <Tooltip title="重新生成防撞 Code">
                            <Button
                              icon={<ReloadOutlined />}
                              onClick={() =>
                                updateDraft((prev) => ({
                                  ...prev,
                                  code: generatePlaybookCode(prev.name, existingCodes),
                                  codeManuallyEdited: false,
                                }))
                              }
                            >
                              重新生成
                            </Button>
                          </Tooltip>
                        </Space.Compact>
                      </Col>
                      <Col xs={24} md={10}>
                        <div style={{ marginBottom: 4, fontSize: 12, color: "#475569" }}>
                          需要配置静态变量、共用输出模板或失败清理步骤？
                        </div>
                        <Button
                          size="small"
                          icon={<SwapOutlined />}
                          disabled={submitting}
                          onClick={() => {
                            if (!submitting) onSwitchToExpert(draft);
                          }}
                        >
                          切换到完整专业视图配置
                        </Button>
                      </Col>
                    </Row>

                    <Space size="large" wrap>
                      <Space size={6}>
                        <Switch
                          size="small"
                          checked={draft.exclusive_lock}
                          onChange={(checked) =>
                            updateDraft((prev) => ({ ...prev, exclusive_lock: checked }))
                          }
                        />
                        <span style={{ fontSize: 12 }}>执行时锁定账号防冲突</span>
                      </Space>
                      <Space size={6}>
                        <span style={{ fontSize: 12 }}>最长锁定(s):</span>
                        <InputNumber
                          size="small"
                          min={30}
                          max={86400}
                          style={{ width: 92 }}
                          value={draft.max_lock_ttl_seconds}
                          onChange={(v) =>
                            updateDraft((prev) => ({
                              ...prev,
                              max_lock_ttl_seconds: Number(v ?? 600),
                            }))
                          }
                        />
                      </Space>
                      <Space size={6}>
                        <Switch
                          size="small"
                          checked={draft.cancel_queued_conflict_tasks}
                          onChange={(checked) =>
                            updateDraft((prev) => ({
                              ...prev,
                              cancel_queued_conflict_tasks: checked,
                            }))
                          }
                        />
                        <Tooltip title="默认关闭（冲突单任务将在剧本结束后自动继续发送）；开启后仅取消取得剧本锁前已排队的单任务，不取消执行期间新入队的等待项。">
                          <span style={{ fontSize: 12 }}>开跑前取消同账号既有冲突排队任务</span>
                        </Tooltip>
                      </Space>
                      <Space size={6}>
                        <Switch
                          size="small"
                          checked={draft.normalize_dot_prefix}
                          onChange={(checked) =>
                            updateDraft((prev) => ({
                              ...prev,
                              normalize_dot_prefix: checked,
                            }))
                          }
                        />
                        <span style={{ fontSize: 12 }}>开头中文句号转英文点（。→.）</span>
                      </Space>
                      <Space size={6}>
                        <Switch
                          size="small"
                          checked={draft.is_active}
                          onChange={(checked) =>
                            updateDraft((prev) => ({ ...prev, is_active: checked }))
                          }
                        />
                        <span style={{ fontSize: 12 }}>创建后立即启用</span>
                      </Space>
                    </Space>

                    <div>
                      <div style={{ marginBottom: 4, fontSize: 12, color: "#475569" }}>
                        反挂机验证暂停关键词（命中即停号并中止，严禁自动解题）
                      </div>
                      <Select
                        mode="tags"
                        style={{ width: "100%" }}
                        value={draft.human_verify_keywords}
                        onChange={(v) =>
                          updateDraft((prev) => ({ ...prev, human_verify_keywords: v }))
                        }
                      />
                    </div>

                    <Divider style={{ margin: "4px 0" }} />
                    <PlaybookScheduleEditor
                      value={draft.scheduleQuota}
                      onChange={(next) =>
                        updateDraft((prev) => ({
                          ...prev,
                          scheduleQuota: next,
                        }))
                      }
                      appTimezone={appTimezone}
                    />
                  </Space>
                ),
              },
            ]}
          />
        </Space>
      </div>

      {/* ==================== STEP 2: 配参与角色与账号（常驻 DOM 保活） ==================== */}
      <div style={{ display: currentStep === 1 ? "block" : "none" }}>
        <Space direction="vertical" size={12} style={{ width: "100%" }}>
          <div
            style={{
              display: "flex",
              justifyContent: "space-between",
              alignItems: "center",
              flexWrap: "wrap",
              gap: 8,
            }}
          >
            <Typography.Text type="secondary" style={{ fontSize: 12 }}>
              为每个角色选择参与账号来源（标签池、指定账号或复用已有任务集合）；步骤编排将按角色名分派指令。
            </Typography.Text>
            <Button type="dashed" icon={<PlusOutlined />} onClick={addRole}>
              添加角色
            </Button>
          </div>

          {draft.roles_list.length === 0 && (
            <Alert
              type="warning"
              showIcon
              message="尚未配置参与角色，请点击「添加角色」至少配置 1 个角色。"
            />
          )}

          {draft.roles_list.map((role, rIdx) => {
            const est = roleEstimates[rIdx];
            const selectedTs =
              role.mode === "by_task_set" && role.task_set_id != null
                ? taskSetMap.get(role.task_set_id)
                : undefined;

            const tsOptions: Array<{ label: string; value: number; disabled?: boolean }> =
              allTaskSets.map((ts) => ({
                label: `${ts.name} (#${ts.id}) · ${ts.account_count} 账号${
                  ts.is_active ? "" : "（已停用）"
                }`,
                value: ts.id,
                disabled: !ts.is_active,
              }));
            if (
              role.mode === "by_task_set" &&
              role.task_set_id != null &&
              !selectedTs
            ) {
              tsOptions.unshift({
                label: taskSetsError
                  ? `#${role.task_set_id}（待加载）`
                  : taskSetsLoading
                  ? `#${role.task_set_id}（加载中...）`
                  : `#${role.task_set_id}（已删除或无权访问）`,
                value: role.task_set_id,
                disabled: true,
              });
            }

            return (
              <Card
                key={rIdx}
                size="small"
                title={
                  <Space size={8}>
                    <Tag color="blue">角色 #{rIdx + 1}</Tag>
                    <span>{role.role_name || "(未命名)"}</span>
                  </Space>
                }
                extra={
                  <Button
                    size="small"
                    danger
                    type="text"
                    icon={<DeleteOutlined />}
                    onClick={() => removeRole(rIdx)}
                  >
                    删除
                  </Button>
                }
              >
                <Row gutter={[10, 10]} align="bottom">
                  <Col xs={12} md={5}>
                    <div style={{ marginBottom: 4, fontSize: 12 }}>角色名</div>
                    <Input
                      size="small"
                      placeholder="leader / members"
                      value={role.role_name}
                      onChange={(e) => updateRole(rIdx, { role_name: e.target.value })}
                    />
                  </Col>
                  <Col xs={12} md={5}>
                    <div style={{ marginBottom: 4, fontSize: 12 }}>选择模式</div>
                    <Select
                      size="small"
                      style={{ width: "100%" }}
                      value={role.mode}
                      options={[
                        { label: "按标签池", value: "by_tags" },
                        { label: "指定账号", value: "explicit" },
                        { label: "按任务集合", value: "by_task_set" },
                      ]}
                      onChange={(mode) => updateRole(rIdx, { mode })}
                    />
                  </Col>

                  {role.mode === "by_tags" && (
                    <>
                      <Col xs={24} md={7}>
                        <div style={{ marginBottom: 4, fontSize: 12 }}>
                          必须标签（留空匹配全部可用账号）
                        </div>
                        <Select
                          size="small"
                          mode="tags"
                          style={{ width: "100%" }}
                          placeholder="选择已有标签或直接输入"
                          value={role.required_tags ?? []}
                          options={availableAccountTags.map((t) => ({
                            value: t.value,
                            label: t.label,
                          }))}
                          onChange={(v) => updateRole(rIdx, { required_tags: v })}
                        />
                      </Col>
                      <Col xs={24} md={7}>
                        <div style={{ marginBottom: 4, fontSize: 12 }}>排除标签</div>
                        <Select
                          size="small"
                          mode="tags"
                          style={{ width: "100%" }}
                          placeholder="可选，排除含以下标签的账号"
                          value={role.exclude_tags ?? []}
                          options={availableAccountTags.map((t) => ({
                            value: t.value,
                            label: t.label,
                          }))}
                          onChange={(v) => updateRole(rIdx, { exclude_tags: v })}
                        />
                      </Col>
                    </>
                  )}

                  {role.mode === "explicit" && (
                    <Col xs={24} md={14}>
                      <div style={{ marginBottom: 4, fontSize: 12 }}>指定账号列表</div>
                      <Select
                        size="small"
                        mode="multiple"
                        style={{ width: "100%" }}
                        placeholder="按顺序选择参与账号"
                        value={role.account_ids ?? []}
                        options={allAccounts.map((acc) => ({
                          label: `${acc.name || `账号 ${acc.id}`}${
                            acc.is_active ? "" : "（已停用）"
                          }${acc.tags?.length ? ` [${acc.tags.join(",")}]` : ""}`,
                          value: acc.id,
                        }))}
                        onChange={(v) => updateRole(rIdx, { account_ids: v })}
                      />
                    </Col>
                  )}

                  {role.mode === "by_task_set" && (
                    <>
                      <Col xs={24} md={8}>
                        <div style={{ marginBottom: 4, fontSize: 12 }}>任务集合</div>
                        <Select
                          size="small"
                          showSearch
                          optionFilterProp="label"
                          loading={taskSetsLoading}
                          style={{ width: "100%" }}
                          placeholder="选择已有任务集合"
                          value={role.task_set_id}
                          options={tsOptions}
                          onChange={(v) => updateRole(rIdx, { task_set_id: v })}
                        />
                      </Col>
                      <Col xs={24} md={6}>
                        <div style={{ marginBottom: 4, fontSize: 12 }}>排除标签</div>
                        <Select
                          size="small"
                          mode="tags"
                          style={{ width: "100%" }}
                          placeholder="可选排除标签"
                          value={role.exclude_tags ?? []}
                          options={availableAccountTags.map((t) => ({
                            value: t.value,
                            label: t.label,
                          }))}
                          onChange={(v) => updateRole(rIdx, { exclude_tags: v })}
                        />
                      </Col>
                    </>
                  )}

                  <Col xs={12} sm={6} md={4}>
                    <div style={{ marginBottom: 4, fontSize: 12 }}>最少人数</div>
                    <InputNumber
                      size="small"
                      min={1}
                      max={50}
                      style={{ width: "100%" }}
                      value={role.min_count}
                      onChange={(v) => updateRole(rIdx, { min_count: Number(v ?? 1) })}
                    />
                  </Col>
                  <Col xs={12} sm={6} md={4}>
                    <div style={{ marginBottom: 4, fontSize: 12 }}>上限人数</div>
                    <InputNumber
                      size="small"
                      min={1}
                      max={50}
                      style={{ width: "100%" }}
                      placeholder="不限"
                      value={role.limit}
                      onChange={(v) =>
                        updateRole(rIdx, { limit: v ? Number(v) : undefined })
                      }
                    />
                  </Col>
                  <Col xs={12} sm={6} md={6}>
                    <div style={{ marginBottom: 4, fontSize: 12 }}>选取排序</div>
                    <Select
                      size="small"
                      allowClear
                      style={{ width: "100%" }}
                      placeholder={
                        role.mode === "by_task_set" ? "按集合绑定顺序" : "默认"
                      }
                      value={role.selection_order}
                      options={[
                        { label: "ID 升序", value: "id_asc" },
                        { label: "ID 降序", value: "id_desc" },
                        { label: "随机", value: "random" },
                      ]}
                      onChange={(v) => updateRole(rIdx, { selection_order: v })}
                    />
                  </Col>
                  <Col xs={12} sm={6} md={4}>
                    <div style={{ marginBottom: 4, fontSize: 12 }}>仅空闲</div>
                    <Switch
                      size="small"
                      checked={Boolean(role.only_idle)}
                      onChange={(checked) => updateRole(rIdx, { only_idle: checked })}
                    />
                  </Col>
                </Row>

                {/* 静态预计命中账号条 */}
                {est && (
                  <div
                    style={{
                      marginTop: 10,
                      padding: "6px 10px",
                      borderRadius: 6,
                      background: est.isInsufficient ? "#fffbe6" : "#f8fafc",
                      border: `1px solid ${est.isInsufficient ? "#ffe58f" : "#e2e8f0"}`,
                      fontSize: 12,
                      display: "flex",
                      justifyContent: "space-between",
                      alignItems: "center",
                      flexWrap: "wrap",
                      gap: 6,
                    }}
                  >
                    <Space size={6} wrap>
                      {est.isInsufficient ? (
                        <WarningOutlined style={{ color: "#d97706" }} />
                      ) : (
                        <CheckCircleOutlined style={{ color: "#16a34a" }} />
                      )}
                      <span>
                        静态预计命中{" "}
                        <strong>{est.matchedCount}</strong> 个可用账号
                        {role.limit ? `（最多选取 ${est.cappedCount} 个）` : ""}
                      </span>
                      <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                        · {est.modeNote}
                      </Typography.Text>
                    </Space>
                    <Space size={6} wrap>
                      {est.isInsufficient && (
                        <Tag color="warning" style={{ marginInlineEnd: 0 }}>
                          低于最少人数 {est.minCount}
                        </Tag>
                      )}
                      {est.isTruncated && est.truncationNote && (
                        <Tag color="processing" style={{ marginInlineEnd: 0 }}>
                          {est.truncationNote}
                        </Tag>
                      )}
                    </Space>
                  </div>
                )}

                {role.mode === "by_task_set" && taskSetsError && (
                  <Alert
                    type="error"
                    showIcon
                    style={{ marginTop: 8 }}
                    message="任务集合列表加载失败，请点击重试"
                    action={
                      <Button size="small" onClick={onRefetchTaskSets}>
                        重试
                      </Button>
                    }
                  />
                )}
                {role.mode === "by_task_set" &&
                  taskSetsLoaded &&
                  role.task_set_id != null &&
                  !selectedTs && (
                    <Alert
                      type="error"
                      showIcon
                      style={{ marginTop: 8 }}
                      message={`任务集合 #${role.task_set_id} 已删除或无权访问，请重新选择有效集合`}
                    />
                  )}
                {role.mode === "by_task_set" && selectedTs && !selectedTs.is_active && (
                  <Alert
                    type="warning"
                    showIcon
                    style={{ marginTop: 8 }}
                    message={`任务集合 "${selectedTs.name}" 已停用，保存将被拒绝，请先启用或改选其他集合`}
                  />
                )}
              </Card>
            );
          })}
        </Space>
      </div>

      {/* ==================== STEP 3: 编排步骤与创建前摘要（常驻 DOM 保活） ==================== */}
      <div style={{ display: currentStep === 2 ? "block" : "none" }}>
        <Space direction="vertical" size={14} style={{ width: "100%" }}>
          <PlaybookStepEditor
            steps={draft.steps}
            onChange={handleStepsChange}
            roleNames={roleNames}
            isCleanup={false}
            idPrefix="step"
            defaultSimplified={true}
            roleMetaMap={roleMetaMap}
            availableVarHints={varKeys}
            highlightStepIndex={highlightStepIndex}
          />

          <Card
            size="small"
            title="创建前摘要"
            style={{ background: "#f8fafc", borderColor: "#cbd5e1" }}
          >
            <Descriptions size="small" column={{ xs: 1, sm: 2 }} bordered={false}>
              <Descriptions.Item label="剧本名称">
                <strong>{draft.name.trim() || "(待填写)"}</strong>{" "}
                <Tag color="geekblue" style={{ marginLeft: 4 }}>
                  {draft.code || "(待生成)"}
                </Tag>
              </Descriptions.Item>
              <Descriptions.Item label="触发方式">
                <Tag color={draft.scheduleQuota.trigger_type === "manual" ? "default" : "blue"}>
                  {scheduleSummaryText}
                </Tag>
              </Descriptions.Item>
              <Descriptions.Item label="目标群 / 机器人">
                {draft.group_id
                  ? draft.group_name || `群组 #${draft.group_id}`
                  : "未指定群组"}{" "}
                / {draft.bot_identifier || "未指定 Bot"}
              </Descriptions.Item>
              <Descriptions.Item label="步骤数量">
                共 {draft.steps.length} 步
                {draft.on_failure_steps.length > 0
                  ? `（含 ${draft.on_failure_steps.length} 条失败清理步骤）`
                  : ""}
              </Descriptions.Item>
              <Descriptions.Item label="参与角色（静态预计）" span={2}>
                <Space size={6} wrap>
                  {draft.roles_list.map((r, i) => {
                    const est = roleEstimates[i];
                    return (
                      <Tag
                        key={i}
                        color={est?.isInsufficient ? "warning" : "green"}
                      >
                        {r.role_name || `#${i + 1}`}：预计 {est?.matchedCount ?? 0} 号
                        {r.limit ? ` / 上限 ${r.limit}` : ""}（最少 {r.min_count}）
                      </Tag>
                    );
                  })}
                </Space>
              </Descriptions.Item>
            </Descriptions>

            {liveDraftIssues.length > 0 && (
              <Alert
                type="warning"
                showIcon
                style={{ marginTop: 8 }}
                message={`提交前还有 ${liveDraftIssues.length} 项待补全：${liveDraftIssues[0].message}`}
              />
            )}
          </Card>
        </Space>
      </div>
    </Modal>
  );
}
