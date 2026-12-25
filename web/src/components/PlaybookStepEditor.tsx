import {
  Alert,
  Button,
  Card,
  Collapse,
  Dropdown,
  Input,
  InputNumber,
  Select,
  Space,
  Switch,
  Tag,
  Tooltip,
  Typography,
} from "antd";
import type { MenuProps } from "antd";
import {
  ArrowDownOutlined,
  ArrowUpOutlined,
  CodeOutlined,
  CopyOutlined,
  DeleteOutlined,
  PlusOutlined,
} from "@ant-design/icons";
import type {
  ConditionOp,
  MapVarRule,
  PlaybookStep,
  StepCondition,
} from "../api/playbooks";
import {
  checkStepsLossless,
  collectStepVarHints,
  makeUniqueStepId,
} from "../utils/playbookCreateHelpers";

export { checkStepsLossless };

const CONDITION_OP_OPTIONS: { label: string; value: ConditionOp }[] = [
  { label: "存在 (exists)", value: "exists" },
  { label: "不存在 (not_exists)", value: "not_exists" },
  { label: "等于 (eq)", value: "eq" },
  { label: "不等于 (ne)", value: "ne" },
  { label: "包含 (contains)", value: "contains" },
  { label: "不包含 (not_contains)", value: "not_contains" },
  { label: "在列表中 (in)", value: "in" },
  { label: "不在列表中 (not_in)", value: "not_in" },
  { label: "正则匹配 (regex)", value: "regex" },
  { label: "大于 (gt)", value: "gt" },
  { label: "大于等于 (gte)", value: "gte" },
  { label: "小于 (lt)", value: "lt" },
  { label: "小于等于 (lte)", value: "lte" },
];

const STEP_TYPE_COLOR: Record<string, string> = {
  send_command: "blue",
  wait: "cyan",
  map_var: "purple",
  assign_targets: "magenta",
  bind_group: "volcano",
  solve_permutation: "gold",
  loop: "geekblue",
};

const STEP_TYPE_LABEL: Record<string, string> = {
  send_command: "发送指令",
  wait: "等待触发",
  map_var: "变量映射",
  assign_targets: "动态分兵",
  bind_group: "动态路由",
  solve_permutation: "排列推理",
  loop: "步骤循环",
};

function parseConditionValue(raw: string, op?: ConditionOp): unknown {
  const trimmed = raw.trim();
  if (op === "in" || op === "not_in") {
    if (trimmed.startsWith("[")) {
      try {
        const parsed = JSON.parse(trimmed);
        if (Array.isArray(parsed)) return parsed;
      } catch {
        // fallback split
      }
    }
    return trimmed
      .split(/[,，]/)
      .map((s) => s.trim())
      .filter(Boolean);
  }
  if (op === "gt" || op === "gte" || op === "lt" || op === "lte") {
    const n = Number(trimmed);
    return Number.isNaN(n) ? trimmed : n;
  }
  if (op === "eq" || op === "ne") {
    if (trimmed === "true") return true;
    if (trimmed === "false") return false;
    if (trimmed !== "" && /^-?(0|[1-9]\d*)(\.\d+)?$/.test(trimmed)) {
      return Number(trimmed);
    }
  }
  return raw;
}

function formatConditionValue(val: unknown): string {
  if (val === null || val === undefined) return "";
  if (Array.isArray(val)) return val.join(", ");
  return String(val);
}

function ConditionEditor({
  label,
  value,
  onChange,
  depth = 0,
}: {
  label: string;
  value?: StepCondition | null;
  onChange: (next: StepCondition | null) => void;
  depth?: number;
}) {
  const mode: "none" | "leaf" | "all" | "any" = !value
    ? "none"
    : value.all !== undefined
    ? "all"
    : value.any !== undefined
    ? "any"
    : "leaf";

  const handleModeChange = (nextMode: "none" | "leaf" | "all" | "any") => {
    if (nextMode === "none") {
      onChange(null);
    } else if (nextMode === "leaf") {
      onChange({ var: "ctx.", op: "exists" });
    } else if (nextMode === "all") {
      onChange({ all: [{ var: "ctx.", op: "not_exists" }] });
    } else {
      onChange({ any: [{ var: "ctx.", op: "exists" }] });
    }
  };

  const renderGroup = (groupKey: "all" | "any") => {
    const list = value?.[groupKey] ?? [];
    return (
      <div style={{ paddingLeft: 12, borderLeft: "2px solid #d9d9d9", marginTop: 6 }}>
        {list.map((sub, idx) => (
          <div key={idx} style={{ marginBottom: 6 }}>
            <Space align="start" style={{ width: "100%" }}>
              <div style={{ flex: 1 }}>
                <ConditionEditor
                  label={`${groupKey === "all" ? "且" : "或"} #${idx + 1}`}
                  value={sub}
                  depth={depth + 1}
                  onChange={(updated) => {
                    const copy = [...list];
                    if (!updated) {
                      copy.splice(idx, 1);
                    } else {
                      copy[idx] = updated;
                    }
                    onChange(copy.length > 0 ? { [groupKey]: copy } : null);
                  }}
                />
              </div>
              <Button
                size="small"
                danger
                type="text"
                icon={<DeleteOutlined />}
                onClick={() => {
                  const copy = list.filter((_, i) => i !== idx);
                  onChange(copy.length > 0 ? { [groupKey]: copy } : null);
                }}
              />
            </Space>
          </div>
        ))}
        <Button
          size="small"
          type="dashed"
          icon={<PlusOutlined />}
          onClick={() =>
            onChange({
              [groupKey]: [...list, { var: "ctx.", op: "exists" }],
            })
          }
        >
          添加子条件
        </Button>
      </div>
    );
  };

  const modeOptions =
    depth >= 2
      ? [
          { label: "无条件", value: "none" },
          { label: "单条件", value: "leaf" },
        ]
      : [
          { label: "无条件", value: "none" },
          { label: "单条件", value: "leaf" },
          { label: "全部满足 (all)", value: "all" },
          { label: "任一满足 (any)", value: "any" },
        ];

  return (
    <div style={{ marginBottom: 6 }}>
      <Space wrap size="small" align="center">
        <Typography.Text type="secondary" style={{ fontSize: 12 }}>
          {label}:
        </Typography.Text>
        <Select
          size="small"
          value={mode}
          style={{ width: 135 }}
          options={modeOptions}
          onChange={handleModeChange}
        />
        {mode === "leaf" && value && (
          <>
            <Input
              size="small"
              style={{ width: 170 }}
              placeholder="变量，如 ctx.box_opened"
              value={value.var ?? ""}
              onChange={(e) => onChange({ ...value, var: e.target.value })}
            />
            <Select
              size="small"
              style={{ width: 155 }}
              value={value.op ?? "exists"}
              options={CONDITION_OP_OPTIONS}
              onChange={(nextOp) => {
                const next: StepCondition = { var: value.var ?? "", op: nextOp };
                if (nextOp !== "exists" && nextOp !== "not_exists") {
                  next.value = value.value ?? "";
                }
                onChange(next);
              }}
            />
            {value.op !== "exists" && value.op !== "not_exists" && (
              <Input
                size="small"
                style={{ width: 180 }}
                placeholder={
                  value.op === "in" || value.op === "not_in"
                    ? "逗号分隔，如 红, 蓝"
                    : "比较值"
                }
                value={formatConditionValue(value.value)}
                onChange={(e) =>
                  onChange({
                    ...value,
                    value: parseConditionValue(e.target.value, value.op),
                  })
                }
              />
            )}
          </>
        )}
      </Space>
      {mode === "all" && renderGroup("all")}
      {mode === "any" && renderGroup("any")}
    </div>
  );
}

function KeyValueRegexEditor({
  value,
  onChange,
  title = "正则变量提取 (extract_vars)",
}: {
  value?: Record<string, string>;
  onChange: (next: Record<string, string>) => void;
  title?: string;
}) {
  const entries = Object.entries(value ?? {});
  const updatePair = (idx: number, newKey: string, newVal: string) => {
    const next: Record<string, string> = {};
    entries.forEach(([k, v], i) => {
      const targetK = i === idx ? newKey : k;
      const targetV = i === idx ? newVal : v;
      next[targetK] = targetV;
    });
    onChange(next);
  };
  const removePair = (idx: number) => {
    const next: Record<string, string> = {};
    entries.forEach(([k, v], i) => {
      if (i !== idx) next[k] = v;
    });
    onChange(next);
  };
  const addPair = () => {
    let name = `var_${entries.length + 1}`;
    while (name in (value ?? {})) {
      name = `${name}_1`;
    }
    onChange({ ...(value ?? {}), [name]: "" });
  };

  return (
    <div style={{ marginTop: 6, marginBottom: 8 }}>
      <Space style={{ marginBottom: 4 }}>
        <Typography.Text type="secondary" style={{ fontSize: 12 }}>
          {title}
        </Typography.Text>
        <Button size="small" type="dashed" icon={<PlusOutlined />} onClick={addPair}>
          添加提取变量
        </Button>
      </Space>
      {entries.map(([k, v], idx) => (
        <Space key={idx} style={{ display: "flex", marginBottom: 4 }} wrap align="center">
          <Input
            size="small"
            style={{ width: 150 }}
            placeholder="变量名，如 room_id"
            value={k}
            onChange={(e) => updatePair(idx, e.target.value, v)}
          />
          <Input
            size="small"
            style={{ width: 340, maxWidth: "100%", fontFamily: "monospace" }}
            placeholder="正则表达式，如 颜色[：:]\\s*(红|蓝)"
            value={v}
            onChange={(e) => updatePair(idx, k, e.target.value)}
          />
          <Button
            size="small"
            danger
            type="text"
            icon={<DeleteOutlined />}
            onClick={() => removePair(idx)}
          />
        </Space>
      ))}
    </div>
  );
}

function getTargetMode(
  step: PlaybookStep
): "target_role" | "target_roles" | "target_scope" | "target_group" {
  if (step.target_roles && step.target_roles.length > 0) return "target_roles";
  if (step.target_scope === "all_roles") return "target_scope";
  if (step.target_group) return "target_group";
  return "target_role";
}

function countSendAdvancedItems(step: PlaybookStep): number {
  let count = 0;
  if (step.on_error && step.on_error !== "abort") count += 1;
  if (step.when) count += 1;
  if (getTargetMode(step) !== "target_role") count += 1;
  if (
    step.delay_between_members &&
    (step.delay_between_members[0] > 0 || step.delay_between_members[1] > 0)
  ) {
    count += 1;
  }
  if (step.require_all_targets) count += 1;
  if (step.min_success != null) count += 1;
  if (step.pre_send_command) count += 1;
  if (step.save_success_accounts_to) count += 1;
  if (step.append_success_accounts_to) count += 1;
  if (step.deadline_window) count += 1;
  if (step.batch_timeout_seconds != null) count += 1;
  if (step.start_window_name) count += 1;
  return count;
}

function countWaitReplyAdvancedItems(step: PlaybookStep): number {
  const wr = step.wait_reply;
  if (!wr) return 0;
  let count = 0;
  if (wr.poll_interval_seconds != null && wr.poll_interval_seconds !== 1) count += 1;
  if (wr.match_contains) count += 1;
  if (wr.reply_match_mode && wr.reply_match_mode !== "any") count += 1;
  if (wr.ownership_match) count += 1;
  if (wr.keep_reply_for_wait) count += 1;
  if ((wr.allow_broadcast_keywords?.length ?? 0) > 0) count += 1;
  if ((wr.required_vars?.length ?? 0) > 0) count += 1;
  if ((wr.human_verify_keywords?.length ?? 0) > 0) count += 1;
  if ((wr.retry_keywords?.length ?? 0) > 0) count += 1;
  if (
    (wr.quota_exhausted_keywords?.length ?? 0) > 0 ||
    Boolean(wr.quota_exhausted_regex?.trim())
  ) {
    count += 1;
  }
  return count;
}

function countWaitAdvancedItems(step: PlaybookStep): number {
  let count = 0;
  if (step.on_error && step.on_error !== "abort") count += 1;
  if (step.when) count += 1;
  if ((step.mode ?? "fixed") === "bot_keyword_or_timeout") {
    if (step.ownership_match) count += 1;
    if (step.match_contains) count += 1;
    if ((step.required_vars?.length ?? 0) > 0) count += 1;
    if ((step.failure_keywords?.length ?? 0) > 0) count += 1;
    if (step.extract_vars && Object.keys(step.extract_vars).length > 0) count += 1;
    if ((step.early_exit_keywords?.length ?? 0) > 0) count += 1;
    if ((step.early_exit_exclude_keywords?.length ?? 0) > 0) count += 1;
    if (step.early_exit_var) count += 1;
    if (step.start_window_name) count += 1;
  }
  return count;
}

export interface StepRoleMeta {
  limit?: number;
  minCount?: number;
  mode?: string;
  accountCount?: number;
}

export interface PlaybookStepEditorProps {
  steps: PlaybookStep[];
  onChange: (next: PlaybookStep[]) => void;
  roleNames: string[];
  isCleanup?: boolean;
  depth?: number;
  idPrefix?: string;
  defaultSimplified?: boolean;
  roleMetaMap?: Record<string, StepRoleMeta>;
  availableVarHints?: string[];
  highlightStepIndex?: number | null;
}

export function PlaybookStepEditor({
  steps,
  onChange,
  roleNames,
  isCleanup = false,
  depth = 0,
  idPrefix = "step",
  defaultSimplified = true,
  roleMetaMap,
  availableVarHints,
  highlightStepIndex = null,
}: PlaybookStepEditorProps) {
  const roleOptions = roleNames.map((r) => ({ label: r, value: r }));

  const updateStep = (idx: number, patch: Partial<PlaybookStep>) => {
    const next = steps.map((s, i) => (i === idx ? { ...s, ...patch } : s));
    onChange(next);
  };

  const replaceStep = (idx: number, nextStep: PlaybookStep) => {
    const next = steps.map((s, i) => (i === idx ? nextStep : s));
    onChange(next);
  };

  const moveStep = (from: number, to: number) => {
    if (to < 0 || to >= steps.length) return;
    const next = [...steps];
    const [item] = next.splice(from, 1);
    next.splice(to, 0, item);
    onChange(next);
  };

  const duplicateStep = (idx: number) => {
    const source = steps[idx];
    if (!source) return;
    const cloned = JSON.parse(JSON.stringify(source)) as PlaybookStep;
    cloned.id = makeUniqueStepId(source.id || `${idPrefix}_${idx + 1}`, steps);
    const next = [...steps];
    next.splice(idx + 1, 0, cloned);
    onChange(next);
  };

  const removeStep = (idx: number) => {
    onChange(steps.filter((_, i) => i !== idx));
  };

  const addSendStep = () => {
    onChange([
      ...steps,
      {
        id: `${idPrefix}_${steps.length + 1}`,
        type: "send_command",
        target_role: roleNames[0] || "leader",
        execution_mode: "single",
        command: "",
        on_error: "abort",
      },
    ]);
  };

  const addWaitStep = () => {
    // CR-01/D5：新建等待步骤默认显式启用游标续接与忽略他人回复；编辑已有旧剧本严格回显原值不静默切换
    onChange([
      ...steps,
      {
        id: `wait_${steps.length + 1}`,
        type: "wait",
        mode: "bot_keyword_or_timeout",
        observer_role: roleNames[0] || "leader",
        duration_seconds: 60,
        poll_interval_seconds: 1,
        cursor_mode: "continue",
        ignore_replies_to_others: true,
        keywords: [],
        on_timeout: "fail",
        on_error: "abort",
      },
    ]);
  };

  const addMapVarStep = () => {
    onChange([
      ...steps,
      {
        id: `map_${steps.length + 1}`,
        type: "map_var",
        source_var: "ctx.",
        target_var: "action_cmd",
        rules: [{ match_type: "contains", patterns: [""], value: "" }],
        default_value: "",
        on_unmatched: "use_default",
        on_error: "abort",
      },
    ]);
  };

  const addLoopStep = () => {
    onChange([
      ...steps,
      {
        id: `loop_${steps.length + 1}`,
        type: "loop",
        max_iterations: 2,
        index_var: "round",
        start_index: 1,
        reset_vars: [],
        reset_windows: [],
        steps: [
          {
            id: "wait_notice",
            type: "wait",
            mode: "bot_keyword_or_timeout",
            observer_role: roleNames[0] || "leader",
            duration_seconds: 30,
            poll_interval_seconds: 1,
            cursor_mode: "continue",
            ignore_replies_to_others: true,
            keywords: [],
            on_timeout: "fail",
            on_error: "abort",
          },
        ],
        on_error: "abort",
      },
    ]);
  };

  const renderStepSummary = (step: PlaybookStep): string => {
    if (step.type === "send_command") {
      const target = step.target_group
        ? `名单:${step.target_group}`
        : step.target_scope === "all_roles"
        ? "全员(all_roles)"
        : step.target_roles?.length
        ? step.target_roles.join("+")
        : step.target_role || "-";
      return `${target} → ${step.command || "(未填命令)"}`;
    }
    if (step.type === "wait") {
      if (step.mode === "fixed") return `固定等待 ${step.duration_seconds ?? 5}s`;
      const cur = step.cursor_mode ?? "latest";
      return `监听 ${step.observer_role || "-"}（${cur}）`;
    }
    if (step.type === "map_var") {
      return `${step.source_var || "?"} ⇒ ctx.${step.target_var || "?"}（${
        step.rules?.length ?? 0
      } 条规则）`;
    }
    if (step.type === "assign_targets") {
      const target = step.target_group
        ? `名单:${step.target_group}`
        : step.target_scope === "all_roles"
        ? "全员(all_roles)"
        : step.target_roles?.length
        ? step.target_roles.join("+")
        : step.target_role || "-";
      return `${target} ← ${step.source_var || "?"} ⇒ assign.${step.output_var || "?"}`;
    }
    if (step.type === "bind_group") {
      const target = step.target_group
        ? `名单:${step.target_group}`
        : step.target_scope === "all_roles"
        ? "全员(all_roles)"
        : step.target_roles?.length
        ? step.target_roles.join("+")
        : step.target_role || "-";
      return `${target} ← ${step.source_var || "?"} ⇒ 名单:${step.output_group || "?"}`;
    }
    if (step.type === "solve_permutation") {
      return `${step.source_var || "?"} ⇒ ctx.${step.target_var || "?"}（${
        step.constraint_rules?.length ?? 0
      } 条约束）`;
    }
    return `最多 ${step.max_iterations ?? 1} 轮（${step.steps?.length ?? 0} 个子步骤）`;
  };

  const shouldShowMultiAccountHint = (step: PlaybookStep): boolean => {
    if (step.type !== "send_command") return false;
    if ((step.execution_mode ?? "single") !== "single") return false;
    if (step.target_scope === "all_roles") return true;
    if ((step.target_roles?.length ?? 0) > 1) return true;
    const tMode = getTargetMode(step);
    if (tMode === "target_role" && step.target_role && roleMetaMap) {
      const meta = roleMetaMap[step.target_role];
      if (meta) {
        if ((meta.limit ?? 0) > 1 || (meta.minCount ?? 0) > 1) return true;
        if (meta.mode === "explicit" && (meta.accountCount ?? 0) > 1) return true;
      }
    }
    return false;
  };

  const buildVarInsertMenu = (stepIdx: number, currentCommand: string): MenuProps => {
    const rawVarKeys = (availableVarHints ?? [])
      .filter((h) => !h.includes("."))
      .map((h) => h.trim())
      .filter(Boolean);
    const prebuiltHints = (availableVarHints ?? [])
      .filter((h) => h.includes("."))
      .map((h) => h.trim())
      .filter(Boolean);
    const dynamicHints = collectStepVarHints(steps, stepIdx, rawVarKeys);
    const merged = Array.from(new Set([...dynamicHints, ...prebuiltHints]));

    return {
      items: merged.map((token) => ({
        key: token,
        label: (
          <Space size={6}>
            <code style={{ fontSize: 12 }}>{`{{${token}}}`}</code>
            <Typography.Text type="secondary" style={{ fontSize: 11 }}>
              {token.startsWith("ctx.")
                ? "前序提取"
                : token.startsWith("vars.")
                ? "静态变量"
                : "当前账号"}
            </Typography.Text>
          </Space>
        ),
        onClick: () => {
          const snippet = `{{${token}}}`;
          const nextCmd = currentCommand
            ? `${currentCommand}${currentCommand.endsWith(" ") ? "" : " "}${snippet}`
            : snippet;
          updateStep(stepIdx, { command: nextCmd });
        },
      })),
    };
  };

  const renderStepMetaRow = (step: PlaybookStep, idx: number) => (
    <Space style={{ width: "100%", marginBottom: 8 }} wrap align="center">
      <Space size={4}>
        <Typography.Text type="secondary" style={{ fontSize: 12 }}>
          ID:
        </Typography.Text>
        <Input
          size="small"
          style={{ width: 170 }}
          value={step.id}
          placeholder="步骤唯一 ID"
          onChange={(e) => updateStep(idx, { id: e.target.value })}
        />
      </Space>
      <Space size={4}>
        <Typography.Text type="secondary" style={{ fontSize: 12 }}>
          类型:
        </Typography.Text>
        <Select
          size="small"
          style={{ width: 145 }}
          value={step.type}
          options={[
            { label: "发送指令", value: "send_command" },
            { label: "等待触发", value: "wait" },
            { label: "变量映射", value: "map_var" },
            ...(step.type === "assign_targets"
              ? [{ label: "动态分兵", value: "assign_targets", disabled: true }]
              : []),
            ...(step.type === "bind_group"
              ? [{ label: "动态路由", value: "bind_group", disabled: true }]
              : []),
            ...(step.type === "solve_permutation"
              ? [{ label: "排列推理", value: "solve_permutation", disabled: true }]
              : []),
            ...(!isCleanup && depth < 3 ? [{ label: "步骤循环", value: "loop" }] : []),
          ]}
          onChange={(newType) => {
            if (newType === "send_command") {
              replaceStep(idx, {
                id: step.id,
                type: "send_command",
                when: step.when,
                on_error: step.on_error ?? "abort",
                target_role: roleNames[0] || "leader",
                execution_mode: "single",
                command: "",
              });
            } else if (newType === "wait") {
              replaceStep(idx, {
                id: step.id,
                type: "wait",
                when: step.when,
                on_error: step.on_error ?? "abort",
                mode: "bot_keyword_or_timeout",
                observer_role: roleNames[0] || "leader",
                duration_seconds: 60,
                poll_interval_seconds: 1,
                cursor_mode: "continue",
                ignore_replies_to_others: true,
                keywords: [],
                on_timeout: "fail",
              });
            } else if (newType === "map_var") {
              replaceStep(idx, {
                id: step.id,
                type: "map_var",
                when: step.when,
                on_error: step.on_error ?? "abort",
                source_var: "ctx.",
                target_var: "action_cmd",
                rules: [{ match_type: "contains", patterns: [""], value: "" }],
                default_value: "",
                on_unmatched: "use_default",
              });
            } else {
              replaceStep(idx, {
                id: step.id,
                type: "loop",
                when: step.when,
                on_error: step.on_error ?? "abort",
                max_iterations: 2,
                index_var: "round",
                start_index: 1,
                steps: [],
              });
            }
          }}
        />
      </Space>
      <Space size={4}>
        <Typography.Text type="secondary" style={{ fontSize: 12 }}>
          失败策略:
        </Typography.Text>
        <Select
          size="small"
          style={{ width: 120 }}
          value={step.on_error ?? "abort"}
          options={[
            { label: "abort 中止", value: "abort" },
            { label: "continue 继续", value: "continue" },
          ]}
          onChange={(val) => updateStep(idx, { on_error: val })}
        />
      </Space>
    </Space>
  );

  return (
    <div>
      <Space style={{ marginBottom: 10 }} wrap>
        <Button size="small" type="dashed" icon={<PlusOutlined />} onClick={addSendStep}>
          添加命令 (send_command)
        </Button>
        <Button size="small" type="dashed" icon={<PlusOutlined />} onClick={addWaitStep}>
          添加等待 (wait)
        </Button>
        <Button size="small" type="dashed" icon={<PlusOutlined />} onClick={addMapVarStep}>
          添加变量映射 (map_var)
        </Button>
        {!isCleanup && depth < 3 && (
          <Button size="small" type="dashed" icon={<PlusOutlined />} onClick={addLoopStep}>
            添加循环 (loop)
          </Button>
        )}
      </Space>

      {steps.length === 0 && (
        <Alert
          type="info"
          showIcon
          message={
            isCleanup
              ? "暂无失败清理步骤（失败时不做额外清理）"
              : "暂无步骤，点击上方按钮添加"
          }
          style={{ marginBottom: 8 }}
        />
      )}

      {steps.map((step, idx) => {
        const targetMode = getTargetMode(step);
        const isHighlighted = depth === 0 && highlightStepIndex === idx;
        const sendAdvCount = step.type === "send_command" ? countSendAdvancedItems(step) : 0;
        const wrAdvCount = step.type === "send_command" ? countWaitReplyAdvancedItems(step) : 0;
        const waitAdvCount = step.type === "wait" ? countWaitAdvancedItems(step) : 0;
        const showMultiHint = shouldShowMultiAccountHint(step);

        return (
          <Card
            key={`${depth}-${idx}`}
            size="small"
            style={{
              marginBottom: 10,
              borderColor: isHighlighted ? "#ff4d4f" : undefined,
              boxShadow: isHighlighted ? "0 0 0 2px rgba(255, 77, 79, 0.16)" : undefined,
              borderLeft: `3px solid ${
                isHighlighted
                  ? "#ff4d4f"
                  : step.type === "loop"
                  ? "#2f54eb"
                  : step.type === "assign_targets"
                  ? "#eb2f96"
                  : step.type === "bind_group"
                  ? "#fa541c"
                  : step.type === "solve_permutation"
                  ? "#faad14"
                  : step.type === "map_var"
                  ? "#722ed1"
                  : step.type === "wait"
                  ? "#13c2c2"
                  : "#1677ff"
              }`,
            }}
            title={
              <Space size="small" wrap>
                <Tag color={STEP_TYPE_COLOR[step.type] ?? "default"}>
                  {STEP_TYPE_LABEL[step.type] ?? step.type}
                </Tag>
                <strong>
                  #{idx + 1} {step.id || "(未命名)"}
                </strong>
                <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                  {renderStepSummary(step)}
                </Typography.Text>
              </Space>
            }
            extra={
              <Space size={4}>
                <Tooltip title="复制此步骤">
                  <Button
                    size="small"
                    icon={<CopyOutlined />}
                    aria-label="复制步骤"
                    onClick={() => duplicateStep(idx)}
                  />
                </Tooltip>
                {idx > 0 && (
                  <Button
                    size="small"
                    icon={<ArrowUpOutlined />}
                    onClick={() => moveStep(idx, idx - 1)}
                  />
                )}
                {idx < steps.length - 1 && (
                  <Button
                    size="small"
                    icon={<ArrowDownOutlined />}
                    onClick={() => moveStep(idx, idx + 1)}
                  />
                )}
                <Button size="small" danger type="text" onClick={() => removeStep(idx)}>
                  删除
                </Button>
              </Space>
            }
          >
            {/* 非 send_command / wait 或非精简模式时，顶部直接展示元信息与条件 */}
            {(!defaultSimplified ||
              (step.type !== "send_command" && step.type !== "wait")) && (
              <>
                {renderStepMetaRow(step, idx)}
                <ConditionEditor
                  label="执行条件 (when)"
                  value={step.when}
                  onChange={(nextWhen) => updateStep(idx, { when: nextWhen })}
                />
              </>
            )}

            {/* ==================== send_command ==================== */}
            {step.type === "send_command" && (
              <div>
                {/* 主区核心字段：目标角色、执行方式、发送命令（带变量快捷插入）、是否等待回复 */}
                <Space style={{ width: "100%", marginBottom: 8 }} wrap align="center">
                  {targetMode === "target_role" && (
                    <Space size={4}>
                      <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                        目标角色:
                      </Typography.Text>
                      <Select
                        size="small"
                        showSearch
                        style={{ width: 140 }}
                        placeholder="选择角色"
                        value={step.target_role ?? undefined}
                        options={
                          step.target_role && !roleNames.includes(step.target_role)
                            ? [
                                {
                                  label: `${step.target_role}（未定义）`,
                                  value: step.target_role,
                                },
                                ...roleOptions,
                              ]
                            : roleOptions
                        }
                        onChange={(val) => updateStep(idx, { target_role: val })}
                      />
                    </Space>
                  )}
                  {targetMode === "target_roles" && (
                    <Space size={4}>
                      <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                        多角色:
                      </Typography.Text>
                      <Select
                        size="small"
                        mode="tags"
                        style={{ minWidth: 180 }}
                        placeholder="按顺序选择多个角色"
                        value={step.target_roles ?? []}
                        options={roleOptions}
                        onChange={(val) => updateStep(idx, { target_roles: val })}
                      />
                    </Space>
                  )}
                  {targetMode === "target_scope" && (
                    <Tag color="blue">全员角色 (all_roles)</Tag>
                  )}
                  {targetMode === "target_group" && (
                    <Space size={4}>
                      <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                        动态名单:
                      </Typography.Text>
                      <Input
                        size="small"
                        style={{ width: 150 }}
                        placeholder="如 crew_all"
                        value={step.target_group ?? ""}
                        onChange={(e) => updateStep(idx, { target_group: e.target.value })}
                      />
                    </Space>
                  )}

                  <Select
                    size="small"
                    style={{ width: 155 }}
                    value={step.execution_mode ?? "single"}
                    options={[
                      { label: "single（单号）", value: "single" },
                      { label: "sequential（依次）", value: "sequential" },
                    ]}
                    onChange={(val) => updateStep(idx, { execution_mode: val })}
                  />

                  <Space.Compact size="small">
                    <Input
                      size="small"
                      style={{ width: 250 }}
                      placeholder="发送命令，支持 {{ctx.*}} / {{vars.*}}"
                      value={step.command ?? ""}
                      onChange={(e) => updateStep(idx, { command: e.target.value })}
                    />
                    <Dropdown
                      menu={buildVarInsertMenu(idx, step.command ?? "")}
                      trigger={["click"]}
                    >
                      <Tooltip title="快捷插入可用模板变量">
                        <Button size="small" icon={<CodeOutlined />}>
                          插入变量
                        </Button>
                      </Tooltip>
                    </Dropdown>
                  </Space.Compact>

                  <Space size={4}>
                    <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                      等待回复:
                    </Typography.Text>
                    <Switch
                      size="small"
                      checked={Boolean(step.wait_reply)}
                      onChange={(checked) =>
                        updateStep(idx, {
                          wait_reply: checked
                            ? {
                                timeout_seconds: 15,
                                poll_interval_seconds: 1,
                                extract_vars: {},
                                required_vars: [],
                                success_keywords: [],
                                failure_keywords: [],
                              }
                            : null,
                        })
                      }
                    />
                  </Space>
                </Space>

                {/* 多人角色处于 single 时的轻量行内提示（绝不静默篡改存量配置） */}
                {showMultiHint && (
                  <Alert
                    type="info"
                    showIcon
                    style={{ marginBottom: 8, padding: "4px 10px" }}
                    message={
                      <Space size={8} wrap align="center">
                        <span style={{ fontSize: 12 }}>
                          该目标可能包含多个账号，当前为单号模式（仅首个账号发送）。
                        </span>
                        <Button
                          size="small"
                          type="link"
                          style={{ padding: 0, height: "auto", fontSize: 12 }}
                          onClick={() => updateStep(idx, { execution_mode: "sequential" })}
                        >
                          一键改为依次执行 (sequential)
                        </Button>
                      </Space>
                    }
                  />
                )}

                {/* 回复捕获主卡片（核心字段直出，低频项折叠） */}
                {step.wait_reply && (
                  <Card
                    size="small"
                    type="inner"
                    title="回复捕获与变量提取"
                    style={{ marginBottom: 8 }}
                  >
                    <Space wrap style={{ marginBottom: 6 }}>
                      <InputNumber
                        size="small"
                        min={1}
                        max={300}
                        addonBefore="超时(s)"
                        style={{ width: 130 }}
                        value={step.wait_reply.timeout_seconds ?? 15}
                        onChange={(v) =>
                          updateStep(idx, {
                            wait_reply: {
                              ...step.wait_reply,
                              timeout_seconds: Number(v ?? 15),
                            },
                          })
                        }
                      />
                      <Select
                        size="small"
                        mode="tags"
                        style={{ minWidth: 190 }}
                        placeholder="成功关键词（回车添加）"
                        value={step.wait_reply.success_keywords ?? []}
                        onChange={(v) =>
                          updateStep(idx, {
                            wait_reply: { ...step.wait_reply, success_keywords: v },
                          })
                        }
                      />
                      <Select
                        size="small"
                        mode="tags"
                        style={{ minWidth: 190 }}
                        placeholder="失败关键词（回车添加）"
                        value={step.wait_reply.failure_keywords ?? []}
                        onChange={(v) =>
                          updateStep(idx, {
                            wait_reply: { ...step.wait_reply, failure_keywords: v },
                          })
                        }
                      />
                    </Space>

                    <KeyValueRegexEditor
                      value={step.wait_reply.extract_vars}
                      onChange={(nextVars) =>
                        updateStep(idx, {
                          wait_reply: { ...step.wait_reply, extract_vars: nextVars },
                        })
                      }
                    />

                    <Collapse
                      size="small"
                      defaultActiveKey={defaultSimplified ? [] : ["wr_adv"]}
                      items={[
                        {
                          key: "wr_adv",
                          label: (
                            <Space size={6}>
                              <span>回执高级匹配、重试与次数已满</span>
                              {wrAdvCount > 0 && (
                                <Tag color="blue" style={{ marginInlineEnd: 0 }}>
                                  已配置 {wrAdvCount} 项
                                </Tag>
                              )}
                            </Space>
                          ),
                          children: (
                            <Space direction="vertical" style={{ width: "100%" }} size="small">
                              <Space wrap>
                                <InputNumber
                                  size="small"
                                  min={0.1}
                                  max={30}
                                  step={0.5}
                                  addonBefore="轮询(s)"
                                  style={{ width: 130 }}
                                  value={step.wait_reply.poll_interval_seconds ?? 1}
                                  onChange={(v) =>
                                    updateStep(idx, {
                                      wait_reply: {
                                        ...step.wait_reply,
                                        poll_interval_seconds: Number(v ?? 1),
                                      },
                                    })
                                  }
                                />
                                <Input
                                  size="small"
                                  style={{ width: 220 }}
                                  addonBefore="防串房词"
                                  placeholder="支持 {{account.name}}"
                                  value={step.wait_reply.match_contains ?? ""}
                                  onChange={(e) =>
                                    updateStep(idx, {
                                      wait_reply: {
                                        ...step.wait_reply,
                                        match_contains: e.target.value || undefined,
                                      },
                                    })
                                  }
                                />
                                <Select
                                  size="small"
                                  style={{ width: 210 }}
                                  value={step.wait_reply.reply_match_mode ?? "any"}
                                  options={[
                                    { label: "回执: 任意 (any·旧默认)", value: "any" },
                                    {
                                      label: "回执: 直回或@本方 (direct_or_mention)",
                                      value: "direct_or_mention",
                                    },
                                    { label: "回执: 仅直回 (direct_only)", value: "direct_only" },
                                  ]}
                                  onChange={(v) =>
                                    updateStep(idx, {
                                      wait_reply: {
                                        ...step.wait_reply,
                                        reply_match_mode: v as
                                          | "any"
                                          | "direct_only"
                                          | "direct_or_mention",
                                      },
                                    })
                                  }
                                />
                              </Space>

                              <Space wrap>
                                <Input
                                  size="small"
                                  style={{ width: 210 }}
                                  addonBefore="归属标识"
                                  placeholder="支持 {{vars.*}}"
                                  value={step.wait_reply.ownership_match ?? ""}
                                  onChange={(e) =>
                                    updateStep(idx, {
                                      wait_reply: {
                                        ...step.wait_reply,
                                        ownership_match: e.target.value.trim() || undefined,
                                      },
                                    })
                                  }
                                />
                                <Space size={4}>
                                  <Typography.Text style={{ fontSize: 12 }}>
                                    保留给后续等待
                                  </Typography.Text>
                                  <Switch
                                    size="small"
                                    checked={Boolean(step.wait_reply.keep_reply_for_wait)}
                                    onChange={(checked) =>
                                      updateStep(idx, {
                                        wait_reply: {
                                          ...step.wait_reply,
                                          keep_reply_for_wait: checked || undefined,
                                        },
                                      })
                                    }
                                  />
                                </Space>
                              </Space>

                              <Space style={{ width: "100%" }} wrap>
                                <Select
                                  size="small"
                                  mode="tags"
                                  style={{ minWidth: 230 }}
                                  placeholder="允许广播回执词 (allow_broadcast_keywords)"
                                  value={step.wait_reply.allow_broadcast_keywords ?? []}
                                  onChange={(v) =>
                                    updateStep(idx, {
                                      wait_reply: {
                                        ...step.wait_reply,
                                        allow_broadcast_keywords: v.length > 0 ? v : undefined,
                                      },
                                    })
                                  }
                                />
                                <Select
                                  size="small"
                                  mode="tags"
                                  style={{ minWidth: 160 }}
                                  placeholder="必填提取变量名"
                                  value={step.wait_reply.required_vars ?? []}
                                  onChange={(v) =>
                                    updateStep(idx, {
                                      wait_reply: { ...step.wait_reply, required_vars: v },
                                    })
                                  }
                                />
                                <Select
                                  size="small"
                                  mode="tags"
                                  style={{ minWidth: 180 }}
                                  placeholder="额外反挂机词（可选）"
                                  value={step.wait_reply.human_verify_keywords ?? []}
                                  onChange={(v) =>
                                    updateStep(idx, {
                                      wait_reply: {
                                        ...step.wait_reply,
                                        human_verify_keywords: v.length > 0 ? v : undefined,
                                      },
                                    })
                                  }
                                />
                              </Space>

                              <Collapse
                                size="small"
                                defaultActiveKey={[
                                  ...((step.wait_reply.retry_keywords?.length ?? 0) > 0
                                    ? ["busy_retry"]
                                    : []),
                                  ...((step.wait_reply.quota_exhausted_keywords?.length ?? 0) >
                                    0 || Boolean(step.wait_reply.quota_exhausted_regex?.trim())
                                    ? ["quota_exhausted"]
                                    : []),
                                ]}
                                items={[
                                  {
                                    key: "quota_exhausted",
                                    label: "Bot 次数已满识别与次日零点冷却（可选）",
                                    children: (
                                      <Space
                                        direction="vertical"
                                        style={{ width: "100%" }}
                                        size="small"
                                      >
                                        <Space wrap style={{ width: "100%" }}>
                                          <Select
                                            size="small"
                                            mode="tags"
                                            style={{ minWidth: 240 }}
                                            placeholder="次数已满关键词，如 已打满, 今日次数已满"
                                            value={
                                              step.wait_reply.quota_exhausted_keywords ?? []
                                            }
                                            onChange={(v) => {
                                              const cleaned = v
                                                .map((s) => s.trim())
                                                .filter(Boolean);
                                              const nextWr = { ...step.wait_reply };
                                              if (cleaned.length > 0) {
                                                nextWr.quota_exhausted_keywords = cleaned;
                                              } else {
                                                delete nextWr.quota_exhausted_keywords;
                                              }
                                              const hasRegex = Boolean(
                                                nextWr.quota_exhausted_regex &&
                                                  nextWr.quota_exhausted_regex.trim()
                                              );
                                              if (cleaned.length === 0 && !hasRegex) {
                                                delete nextWr.quota_exhausted_scope;
                                              }
                                              updateStep(idx, { wait_reply: nextWr });
                                            }}
                                          />
                                          {((step.wait_reply.quota_exhausted_keywords?.length ??
                                            0) > 0 ||
                                            Boolean(
                                              step.wait_reply.quota_exhausted_regex?.trim()
                                            )) && (
                                            <Select
                                              size="small"
                                              style={{ width: 220 }}
                                              value={
                                                step.wait_reply.quota_exhausted_scope ??
                                                "playbook"
                                              }
                                              options={[
                                                {
                                                  label: "冷却范围：整本冷却（默认）",
                                                  value: "playbook",
                                                },
                                                {
                                                  label: "冷却范围：仅触发账号（多成员补位）",
                                                  value: "account",
                                                },
                                              ]}
                                              onChange={(v) =>
                                                updateStep(idx, {
                                                  wait_reply: {
                                                    ...step.wait_reply,
                                                    quota_exhausted_scope: v as
                                                      | "playbook"
                                                      | "account",
                                                  },
                                                })
                                              }
                                            />
                                          )}
                                        </Space>
                                        <Input
                                          size="small"
                                          style={{
                                            width: "100%",
                                            maxWidth: 500,
                                            fontFamily: "monospace",
                                          }}
                                          addonBefore="次数已满正则"
                                          placeholder="可选，如 今日[^。\\n]{0,40}已打满\\s*[（(]\\s*(\\d+)\\s*/\\s*(\\d+)\\s*局?\\s*[)）]"
                                          value={step.wait_reply.quota_exhausted_regex ?? ""}
                                          onChange={(e) => {
                                            const rawVal = e.target.value;
                                            const nextWr = { ...step.wait_reply };
                                            if (rawVal.trim()) {
                                              nextWr.quota_exhausted_regex = rawVal;
                                            } else {
                                              delete nextWr.quota_exhausted_regex;
                                            }
                                            const hasKws =
                                              (nextWr.quota_exhausted_keywords?.length ?? 0) >
                                              0;
                                            if (!hasKws && !rawVal.trim()) {
                                              delete nextWr.quota_exhausted_scope;
                                            }
                                            updateStep(idx, { wait_reply: nextWr });
                                          }}
                                        />
                                        <Typography.Text
                                          type="secondary"
                                          style={{ fontSize: 12 }}
                                        >
                                          优先级：反挂机验证 &gt; 次数已满 &gt; 占用重试 &gt;
                                          失败 &gt; 成功；命中后写入冷却至系统时区次日 00:00。
                                        </Typography.Text>
                                      </Space>
                                    ),
                                  },
                                  {
                                    key: "busy_retry",
                                    label: "占用/可重试延迟重试（可选，需开启账号独占锁）",
                                    children: (
                                      <Space
                                        direction="vertical"
                                        style={{ width: "100%" }}
                                        size="small"
                                      >
                                        <Space wrap style={{ width: "100%" }}>
                                          <Select
                                            size="small"
                                            mode="tags"
                                            style={{ minWidth: 240 }}
                                            placeholder="占用/重试关键词，如 正在占用, 稍后重试"
                                            value={step.wait_reply.retry_keywords ?? []}
                                            onChange={(v) => {
                                              const cleaned = v
                                                .map((s) => s.trim())
                                                .filter(Boolean);
                                              if (cleaned.length === 0) {
                                                const nextWr = { ...step.wait_reply };
                                                delete nextWr.retry_keywords;
                                                delete nextWr.retry_delay_regex;
                                                delete nextWr.retry_delay_unit;
                                                delete nextWr.retry_delay_buffer_seconds;
                                                delete nextWr.retry_default_delay_seconds;
                                                delete nextWr.retry_max_delay_seconds;
                                                delete nextWr.max_retry_attempts;
                                                updateStep(idx, { wait_reply: nextWr });
                                              } else {
                                                updateStep(idx, {
                                                  wait_reply: {
                                                    ...step.wait_reply,
                                                    retry_keywords: cleaned,
                                                    max_retry_attempts:
                                                      step.wait_reply?.max_retry_attempts ?? 3,
                                                    retry_delay_unit:
                                                      step.wait_reply?.retry_delay_unit ??
                                                      "minutes",
                                                    retry_delay_buffer_seconds:
                                                      step.wait_reply
                                                        ?.retry_delay_buffer_seconds !== null &&
                                                      step.wait_reply
                                                        ?.retry_delay_buffer_seconds !==
                                                        undefined
                                                        ? step.wait_reply
                                                            .retry_delay_buffer_seconds
                                                        : 30,
                                                    retry_default_delay_seconds:
                                                      step.wait_reply
                                                        ?.retry_default_delay_seconds ?? 150,
                                                    retry_max_delay_seconds:
                                                      step.wait_reply
                                                        ?.retry_max_delay_seconds ?? 600,
                                                  },
                                                });
                                              }
                                            }}
                                          />
                                          {(step.wait_reply.retry_keywords?.length ?? 0) > 0 && (
                                            <InputNumber
                                              size="small"
                                              min={1}
                                              max={10}
                                              precision={0}
                                              addonBefore="最多重试"
                                              addonAfter="次"
                                              style={{ width: 155 }}
                                              value={step.wait_reply.max_retry_attempts ?? 3}
                                              onChange={(v) =>
                                                updateStep(idx, {
                                                  wait_reply: {
                                                    ...step.wait_reply,
                                                    max_retry_attempts:
                                                      v !== null && v !== undefined
                                                        ? Math.trunc(Number(v))
                                                        : 3,
                                                  },
                                                })
                                              }
                                            />
                                          )}
                                        </Space>
                                        {(step.wait_reply.retry_keywords?.length ?? 0) > 0 && (
                                          <>
                                            <Space wrap style={{ width: "100%" }}>
                                              <Input
                                                size="small"
                                                style={{ width: 280, fontFamily: "monospace" }}
                                                addonBefore="时长提取正则"
                                                placeholder="如 稍等\\s*(\\d+)\\s*分钟"
                                                value={step.wait_reply.retry_delay_regex ?? ""}
                                                onChange={(e) =>
                                                  updateStep(idx, {
                                                    wait_reply: {
                                                      ...step.wait_reply,
                                                      retry_delay_regex:
                                                        e.target.value || undefined,
                                                    },
                                                  })
                                                }
                                              />
                                              <Select
                                                size="small"
                                                style={{ width: 130 }}
                                                value={
                                                  step.wait_reply.retry_delay_unit ?? "minutes"
                                                }
                                                options={[
                                                  { label: "单位: 分钟", value: "minutes" },
                                                  { label: "单位: 秒", value: "seconds" },
                                                ]}
                                                onChange={(v) =>
                                                  updateStep(idx, {
                                                    wait_reply: {
                                                      ...step.wait_reply,
                                                      retry_delay_unit: v as
                                                        | "minutes"
                                                        | "seconds",
                                                    },
                                                  })
                                                }
                                              />
                                            </Space>
                                            <Space wrap>
                                              <InputNumber
                                                size="small"
                                                min={0}
                                                max={600}
                                                addonBefore="缓冲(s)"
                                                style={{ width: 140 }}
                                                value={
                                                  step.wait_reply
                                                    .retry_delay_buffer_seconds !== null &&
                                                  step.wait_reply
                                                    .retry_delay_buffer_seconds !== undefined
                                                    ? step.wait_reply
                                                        .retry_delay_buffer_seconds
                                                    : 30
                                                }
                                                onChange={(v) =>
                                                  updateStep(idx, {
                                                    wait_reply: {
                                                      ...step.wait_reply,
                                                      retry_delay_buffer_seconds:
                                                        v !== null && v !== undefined
                                                          ? Number(v)
                                                          : 30,
                                                    },
                                                  })
                                                }
                                              />
                                              <InputNumber
                                                size="small"
                                                min={1}
                                                max={3600}
                                                addonBefore="兜底(s)"
                                                style={{ width: 140 }}
                                                value={
                                                  step.wait_reply
                                                    .retry_default_delay_seconds ?? 150
                                                }
                                                onChange={(v) =>
                                                  updateStep(idx, {
                                                    wait_reply: {
                                                      ...step.wait_reply,
                                                      retry_default_delay_seconds:
                                                        v !== null && v !== undefined
                                                          ? Number(v)
                                                          : 150,
                                                    },
                                                  })
                                                }
                                              />
                                              <InputNumber
                                                size="small"
                                                min={1}
                                                max={3600}
                                                addonBefore="上限(s)"
                                                style={{ width: 140 }}
                                                value={
                                                  step.wait_reply.retry_max_delay_seconds ??
                                                  600
                                                }
                                                onChange={(v) =>
                                                  updateStep(idx, {
                                                    wait_reply: {
                                                      ...step.wait_reply,
                                                      retry_max_delay_seconds:
                                                        v !== null && v !== undefined
                                                          ? Number(v)
                                                          : 600,
                                                    },
                                                  })
                                                }
                                              />
                                            </Space>
                                          </>
                                        )}
                                      </Space>
                                    ),
                                  },
                                ]}
                              />
                            </Space>
                          ),
                        },
                      ]}
                    />
                  </Card>
                )}

                {/* send_command 步骤级高级设置折叠面板 */}
                <Collapse
                  size="small"
                  defaultActiveKey={defaultSimplified ? [] : ["step_adv"]}
                  items={[
                    {
                      key: "step_adv",
                      label: (
                        <Space size={6}>
                          <span>高级设置（ID、条件、目标模式、错峰、唤醒与时间窗）</span>
                          {sendAdvCount > 0 && (
                            <Tag color="blue" style={{ marginInlineEnd: 0 }}>
                              已配置 {sendAdvCount} 项
                            </Tag>
                          )}
                        </Space>
                      ),
                      children: (
                        <Space direction="vertical" style={{ width: "100%" }} size="small">
                          {defaultSimplified && (
                            <>
                              {renderStepMetaRow(step, idx)}
                              <ConditionEditor
                                label="执行条件 (when)"
                                value={step.when}
                                onChange={(nextWhen) => updateStep(idx, { when: nextWhen })}
                              />
                            </>
                          )}

                          <Space wrap align="center">
                            <Space size={4}>
                              <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                                目标模式:
                              </Typography.Text>
                              <Select
                                size="small"
                                style={{ width: 160 }}
                                value={targetMode}
                                options={[
                                  { label: "指定单角色", value: "target_role" },
                                  { label: "有序多角色", value: "target_roles" },
                                  { label: "全部角色 (all_roles)", value: "target_scope" },
                                  { label: "动态名单 (target_group)", value: "target_group" },
                                ]}
                                onChange={(modeVal) => {
                                  const cleared: Partial<PlaybookStep> = {
                                    target_role: undefined,
                                    target_roles: undefined,
                                    target_scope: undefined,
                                    target_group: undefined,
                                  };
                                  if (modeVal === "target_role") {
                                    cleared.target_role = roleNames[0] || "leader";
                                  } else if (modeVal === "target_roles") {
                                    cleared.target_roles = roleNames.slice(0, 2);
                                  } else if (modeVal === "target_scope") {
                                    cleared.target_scope = "all_roles";
                                  } else {
                                    cleared.target_group = "active_players";
                                  }
                                  updateStep(idx, cleared);
                                }}
                              />
                            </Space>

                            <Space size={4}>
                              <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                                错峰最小/最大(s):
                              </Typography.Text>
                              <InputNumber
                                size="small"
                                min={0}
                                step={0.5}
                                style={{ width: 70 }}
                                value={step.delay_between_members?.[0] ?? 0}
                                onChange={(v) => {
                                  const lo = Number(v ?? 0);
                                  const hi = Math.max(
                                    lo,
                                    step.delay_between_members?.[1] ?? lo
                                  );
                                  updateStep(idx, {
                                    delay_between_members: hi > 0 || lo > 0 ? [lo, hi] : null,
                                  });
                                }}
                              />
                              <span>~</span>
                              <InputNumber
                                size="small"
                                min={0}
                                step={0.5}
                                style={{ width: 70 }}
                                value={step.delay_between_members?.[1] ?? 0}
                                onChange={(v) => {
                                  const lo = step.delay_between_members?.[0] ?? 0;
                                  const hi = Math.max(lo, Number(v ?? 0));
                                  updateStep(idx, {
                                    delay_between_members: hi > 0 || lo > 0 ? [lo, hi] : null,
                                  });
                                }}
                              />
                            </Space>

                            <Space size={4}>
                              <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                                全员必达:
                              </Typography.Text>
                              <Switch
                                size="small"
                                checked={Boolean(step.require_all_targets)}
                                onChange={(checked) =>
                                  updateStep(idx, {
                                    require_all_targets: checked,
                                    min_success: checked ? null : step.min_success,
                                  })
                                }
                              />
                            </Space>

                            {!step.require_all_targets && (
                              <Space size={4}>
                                <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                                  最少成功数:
                                </Typography.Text>
                                <InputNumber
                                  size="small"
                                  min={1}
                                  style={{ width: 70 }}
                                  value={step.min_success ?? undefined}
                                  onChange={(v) =>
                                    updateStep(idx, { min_success: v ? Number(v) : null })
                                  }
                                />
                              </Space>
                            )}
                          </Space>

                          <Space wrap>
                            <Input
                              size="small"
                              style={{ width: 240 }}
                              addonBefore="前置唤醒命令"
                              placeholder="防闭关吞首条，如 1（仅首轮发一次）"
                              value={step.pre_send_command ?? ""}
                              onChange={(e) => {
                                const trimmed = e.target.value.trim();
                                if (!trimmed) {
                                  updateStep(idx, {
                                    pre_send_command: undefined,
                                    pre_send_delay_seconds: undefined,
                                  });
                                } else {
                                  updateStep(idx, {
                                    pre_send_command: e.target.value,
                                    pre_send_delay_seconds:
                                      step.pre_send_delay_seconds !== null &&
                                      step.pre_send_delay_seconds !== undefined
                                        ? step.pre_send_delay_seconds
                                        : 1.5,
                                  });
                                }
                              }}
                            />
                            {step.pre_send_command && (
                              <InputNumber
                                size="small"
                                min={0}
                                max={30}
                                step={0.5}
                                style={{ width: 175 }}
                                addonBefore="唤醒间隔(s)"
                                value={
                                  step.pre_send_delay_seconds !== null &&
                                  step.pre_send_delay_seconds !== undefined
                                    ? step.pre_send_delay_seconds
                                    : 1.5
                                }
                                onChange={(v) =>
                                  updateStep(idx, {
                                    pre_send_delay_seconds:
                                      v !== null && v !== undefined ? Number(v) : undefined,
                                  })
                                }
                              />
                            )}
                          </Space>

                          <Space wrap>
                            <Input
                              size="small"
                              style={{ width: 220 }}
                              addonBefore="保存成功名单"
                              placeholder="如 active_players"
                              value={step.save_success_accounts_to ?? ""}
                              onChange={(e) =>
                                updateStep(idx, {
                                  save_success_accounts_to: e.target.value.trim() || null,
                                })
                              }
                            />
                            <Input
                              size="small"
                              style={{ width: 220 }}
                              addonBefore="追加成功名单"
                              placeholder="如 crew_all"
                              value={step.append_success_accounts_to ?? ""}
                              onChange={(e) =>
                                updateStep(idx, {
                                  append_success_accounts_to: e.target.value.trim() || null,
                                })
                              }
                            />
                          </Space>

                          <Space wrap>
                            <Input
                              size="small"
                              style={{ width: 200 }}
                              addonBefore="绑定截止窗"
                              placeholder="如 round_window"
                              value={step.deadline_window ?? ""}
                              onChange={(e) =>
                                updateStep(idx, {
                                  deadline_window: e.target.value.trim() || null,
                                })
                              }
                            />
                            <InputNumber
                              size="small"
                              min={1}
                              max={3600}
                              style={{ width: 170 }}
                              addonBefore="批次超时(s)"
                              value={step.batch_timeout_seconds ?? undefined}
                              onChange={(v) =>
                                updateStep(idx, {
                                  batch_timeout_seconds: v ? Number(v) : null,
                                })
                              }
                            />
                            <Select
                              size="small"
                              style={{ width: 165 }}
                              value={step.on_deadline_exceeded ?? "fail"}
                              options={[
                                { label: "超窗失败 (fail)", value: "fail" },
                                {
                                  label: "跳过余下 (skip_remaining)",
                                  value: "skip_remaining",
                                },
                              ]}
                              onChange={(v) => updateStep(idx, { on_deadline_exceeded: v })}
                            />
                          </Space>

                          <Space wrap>
                            <Input
                              size="small"
                              style={{ width: 210 }}
                              addonBefore="起算时间窗名"
                              placeholder="如 share_loot_window"
                              value={step.start_window_name ?? ""}
                              onChange={(e) =>
                                updateStep(idx, {
                                  start_window_name: e.target.value.trim() || null,
                                })
                              }
                            />
                            <InputNumber
                              size="small"
                              min={1}
                              max={3600}
                              style={{ width: 170 }}
                              addonBefore="窗口时长(s)"
                              value={step.start_window_seconds ?? undefined}
                              onChange={(v) =>
                                updateStep(idx, {
                                  start_window_seconds: v ? Number(v) : null,
                                })
                              }
                            />
                          </Space>

                          {step.start_window_name && (
                            <ConditionEditor
                              label="起算窗触发条件 (start_window_when)"
                              value={step.start_window_when}
                              onChange={(v) => updateStep(idx, { start_window_when: v })}
                            />
                          )}
                        </Space>
                      ),
                    },
                  ]}
                />
              </div>
            )}

            {/* ==================== wait ==================== */}
            {step.type === "wait" && (
              <Space direction="vertical" style={{ width: "100%" }} size="small">
                <Space wrap>
                  <Select
                    size="small"
                    style={{ width: 220 }}
                    value={step.mode ?? "fixed"}
                    options={[
                      { label: "fixed（固定时长）", value: "fixed" },
                      {
                        label: "bot_keyword_or_timeout（监听公告）",
                        value: "bot_keyword_or_timeout",
                      },
                    ]}
                    onChange={(v) => updateStep(idx, { mode: v })}
                  />
                  <InputNumber
                    size="small"
                    min={0}
                    max={86400}
                    addonBefore="时长(s)"
                    style={{ width: 145 }}
                    value={step.duration_seconds ?? 5}
                    onChange={(v) => updateStep(idx, { duration_seconds: Number(v ?? 5) })}
                  />
                  {(step.mode ?? "fixed") === "bot_keyword_or_timeout" && (
                    <>
                      <Select
                        size="small"
                        showSearch
                        style={{ width: 140 }}
                        placeholder="观察角色"
                        value={step.observer_role ?? undefined}
                        options={
                          step.observer_role && !roleNames.includes(step.observer_role)
                            ? [
                                {
                                  label: `${step.observer_role}（未定义）`,
                                  value: step.observer_role,
                                },
                                ...roleOptions,
                              ]
                            : roleOptions
                        }
                        onChange={(v) => updateStep(idx, { observer_role: v })}
                      />
                      <Select
                        size="small"
                        mode="tags"
                        style={{ minWidth: 210 }}
                        placeholder="命中关键词 (keywords)"
                        value={step.keywords ?? []}
                        onChange={(v) => updateStep(idx, { keywords: v })}
                      />
                      <Select
                        size="small"
                        style={{ width: 155 }}
                        value={step.on_timeout ?? "continue"}
                        options={[
                          { label: "超时继续 (continue)", value: "continue" },
                          { label: "超时失败 (fail)", value: "fail" },
                        ]}
                        onChange={(v) => updateStep(idx, { on_timeout: v })}
                      />
                    </>
                  )}
                </Space>

                <Collapse
                  size="small"
                  defaultActiveKey={defaultSimplified ? [] : ["wait_adv"]}
                  items={[
                    {
                      key: "wait_adv",
                      label: (
                        <Space size={6}>
                          <span>高级设置（ID、条件、游标、提取变量与早停规则）</span>
                          {waitAdvCount > 0 && (
                            <Tag color="blue" style={{ marginInlineEnd: 0 }}>
                              已配置 {waitAdvCount} 项
                            </Tag>
                          )}
                        </Space>
                      ),
                      children: (
                        <Space direction="vertical" style={{ width: "100%" }} size="small">
                          {defaultSimplified && (
                            <>
                              {renderStepMetaRow(step, idx)}
                              <ConditionEditor
                                label="执行条件 (when)"
                                value={step.when}
                                onChange={(nextWhen) => updateStep(idx, { when: nextWhen })}
                              />
                            </>
                          )}
                          {(step.mode ?? "fixed") === "bot_keyword_or_timeout" && (
                            <>
                              <Space wrap>
                                <InputNumber
                                  size="small"
                                  min={0.1}
                                  max={300}
                                  step={0.5}
                                  addonBefore="轮询(s)"
                                  style={{ width: 135 }}
                                  value={step.poll_interval_seconds ?? 15}
                                  onChange={(v) =>
                                    updateStep(idx, {
                                      poll_interval_seconds: Number(v ?? 15),
                                    })
                                  }
                                />
                                <Select
                                  size="small"
                                  style={{ width: 165 }}
                                  value={step.cursor_mode ?? "latest"}
                                  options={[
                                    { label: "游标: latest (旧默认)", value: "latest" },
                                    { label: "游标: continue (续接防漏)", value: "continue" },
                                  ]}
                                  onChange={(v) => updateStep(idx, { cursor_mode: v })}
                                />
                                <Space size={4}>
                                  <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                                    忽略回复他人:
                                  </Typography.Text>
                                  <Switch
                                    size="small"
                                    checked={Boolean(step.ignore_replies_to_others)}
                                    onChange={(checked) =>
                                      updateStep(idx, { ignore_replies_to_others: checked })
                                    }
                                  />
                                </Space>
                                <Space size={4}>
                                  <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                                    早停需验归属:
                                  </Typography.Text>
                                  <Switch
                                    size="small"
                                    checked={Boolean(step.early_exit_require_ownership)}
                                    onChange={(checked) =>
                                      updateStep(idx, {
                                        early_exit_require_ownership: checked,
                                      })
                                    }
                                  />
                                </Space>
                              </Space>

                              <Space wrap>
                                <Input
                                  size="small"
                                  style={{ width: 210 }}
                                  addonBefore="归属词"
                                  placeholder="如 {{vars.boat_marker}}"
                                  value={step.ownership_match ?? ""}
                                  onChange={(e) =>
                                    updateStep(idx, {
                                      ownership_match: e.target.value || null,
                                    })
                                  }
                                />
                                <Input
                                  size="small"
                                  style={{ width: 210 }}
                                  addonBefore="轮次过滤"
                                  placeholder="如 第{{ctx.day}}日"
                                  value={step.match_contains ?? ""}
                                  onChange={(e) =>
                                    updateStep(idx, {
                                      match_contains: e.target.value || null,
                                    })
                                  }
                                />
                              </Space>

                              <Space wrap style={{ width: "100%" }}>
                                <Select
                                  size="small"
                                  mode="tags"
                                  style={{ minWidth: 160 }}
                                  placeholder="必填提取变量"
                                  value={step.required_vars ?? []}
                                  onChange={(v) => updateStep(idx, { required_vars: v })}
                                />
                                <Select
                                  size="small"
                                  mode="tags"
                                  style={{ minWidth: 180 }}
                                  placeholder="失败关键词"
                                  value={step.failure_keywords ?? []}
                                  onChange={(v) => updateStep(idx, { failure_keywords: v })}
                                />
                              </Space>

                              <KeyValueRegexEditor
                                value={step.extract_vars}
                                onChange={(nextVars) =>
                                  updateStep(idx, { extract_vars: nextVars })
                                }
                              />

                              <Space wrap>
                                <Select
                                  size="small"
                                  mode="tags"
                                  style={{ minWidth: 200 }}
                                  placeholder="提前结束词 (early_exit_keywords)"
                                  value={step.early_exit_keywords ?? []}
                                  onChange={(v) =>
                                    updateStep(idx, { early_exit_keywords: v })
                                  }
                                />
                                <Select
                                  size="small"
                                  mode="tags"
                                  style={{ minWidth: 180 }}
                                  placeholder="早停排除词 (如 非终局事件词)"
                                  value={step.early_exit_exclude_keywords ?? []}
                                  onChange={(v) =>
                                    updateStep(idx, { early_exit_exclude_keywords: v })
                                  }
                                />
                                <Input
                                  size="small"
                                  style={{ width: 210 }}
                                  addonBefore="早停变量名"
                                  placeholder="ended_early_reason"
                                  value={step.early_exit_var ?? ""}
                                  onChange={(e) =>
                                    updateStep(idx, {
                                      early_exit_var: e.target.value.trim() || null,
                                    })
                                  }
                                />
                              </Space>

                              <Space wrap>
                                <Input
                                  size="small"
                                  style={{ width: 210 }}
                                  addonBefore="起算时间窗名"
                                  placeholder="如 round_window"
                                  value={step.start_window_name ?? ""}
                                  onChange={(e) =>
                                    updateStep(idx, {
                                      start_window_name: e.target.value.trim() || null,
                                    })
                                  }
                                />
                                <InputNumber
                                  size="small"
                                  min={1}
                                  max={3600}
                                  style={{ width: 170 }}
                                  addonBefore="窗口时长(s)"
                                  value={step.start_window_seconds ?? undefined}
                                  onChange={(v) =>
                                    updateStep(idx, {
                                      start_window_seconds: v ? Number(v) : null,
                                    })
                                  }
                                />
                              </Space>
                            </>
                          )}
                        </Space>
                      ),
                    },
                  ]}
                />
              </Space>
            )}

            {/* ==================== map_var ==================== */}
            {step.type === "map_var" && (
              <Space direction="vertical" style={{ width: "100%" }} size="small">
                <Space wrap>
                  <Input
                    size="small"
                    style={{ width: 200 }}
                    addonBefore="源变量"
                    placeholder="如 ctx.color"
                    value={step.source_var ?? ""}
                    onChange={(e) => updateStep(idx, { source_var: e.target.value })}
                  />
                  <Input
                    size="small"
                    style={{ width: 200 }}
                    addonBefore="写入目标"
                    placeholder="如 reply_cmd"
                    value={step.target_var ?? ""}
                    onChange={(e) => updateStep(idx, { target_var: e.target.value })}
                  />
                  <Select
                    size="small"
                    style={{ width: 170 }}
                    value={step.on_unmatched ?? "use_default"}
                    options={[
                      { label: "未命中用默认值", value: "use_default" },
                      { label: "未命中跳过 (skip)", value: "skip" },
                      { label: "未命中失败 (fail)", value: "fail" },
                    ]}
                    onChange={(v) => updateStep(idx, { on_unmatched: v })}
                  />
                  <Input
                    size="small"
                    style={{ width: 220 }}
                    addonBefore="默认值"
                    placeholder="仅常量或 {{vars.*}}"
                    value={step.default_value ?? ""}
                    onChange={(e) => updateStep(idx, { default_value: e.target.value })}
                  />
                </Space>

                <div>
                  <Space style={{ marginBottom: 4 }}>
                    <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                      映射规则（输出值仅允许预设常量或 {"{{vars.*}}"}，禁止引用 ctx）
                    </Typography.Text>
                    <Button
                      size="small"
                      type="dashed"
                      icon={<PlusOutlined />}
                      onClick={() =>
                        updateStep(idx, {
                          rules: [
                            ...(step.rules ?? []),
                            { match_type: "contains", patterns: [""], value: "" },
                          ],
                        })
                      }
                    >
                      添加规则
                    </Button>
                  </Space>
                  {(step.rules ?? []).map((rule: MapVarRule, rIdx: number) => (
                    <Space
                      key={rIdx}
                      style={{ display: "flex", marginBottom: 4 }}
                      wrap
                      align="center"
                    >
                      <Select
                        size="small"
                        style={{ width: 110 }}
                        value={rule.match_type ?? "contains"}
                        options={[
                          { label: "包含", value: "contains" },
                          { label: "精确等于", value: "equals" },
                          { label: "正则", value: "regex" },
                        ]}
                        onChange={(v) => {
                          const nextRules = [...(step.rules ?? [])];
                          nextRules[rIdx] = { ...rule, match_type: v };
                          updateStep(idx, { rules: nextRules });
                        }}
                      />
                      <Select
                        size="small"
                        mode="tags"
                        style={{ minWidth: 220 }}
                        placeholder="匹配模式词（回车添加）"
                        value={rule.patterns ?? []}
                        onChange={(v) => {
                          const nextRules = [...(step.rules ?? [])];
                          nextRules[rIdx] = { ...rule, patterns: v };
                          updateStep(idx, { rules: nextRules });
                        }}
                      />
                      <span>⇒</span>
                      <Input
                        size="small"
                        style={{ width: 200 }}
                        placeholder="输出值，如 收到甲 或 {{vars.red_cmd}}"
                        value={rule.value ?? ""}
                        onChange={(e) => {
                          const nextRules = [...(step.rules ?? [])];
                          nextRules[rIdx] = { ...rule, value: e.target.value };
                          updateStep(idx, { rules: nextRules });
                        }}
                      />
                      <Button
                        size="small"
                        danger
                        type="text"
                        icon={<DeleteOutlined />}
                        onClick={() =>
                          updateStep(idx, {
                            rules: (step.rules ?? []).filter((_, i) => i !== rIdx),
                          })
                        }
                      />
                    </Space>
                  ))}
                </div>
              </Space>
            )}

            {/* ==================== assign_targets ==================== */}
            {step.type === "assign_targets" && (
              <Space direction="vertical" style={{ width: "100%" }} size="small">
                <Alert
                  type="info"
                  showIcon
                  message="动态分兵步骤（assign_targets）为高级数据驱动配置，建议使用高级 JSON 模式编辑以保障字段 100% 无损。"
                />
                <Space wrap size={[8, 4]}>
                  <Tag color="magenta">源变量：{step.source_var || "-"}</Tag>
                  <Tag>属性键：{step.account_attr_key || "-"}</Tag>
                  <Tag color="blue">输出槽位：assign.{step.output_var || "-"}</Tag>
                  <Tag>溢出策略：{step.overflow_policy || "weakest_first"}</Tag>
                  <Tag>未配置策略：{step.unconfigured_policy || "fallback_neutral"}</Tag>
                  <Tag>
                    匹配规则数：{Object.keys(step.counter_map ?? {}).length}
                  </Tag>
                </Space>
              </Space>
            )}

            {/* ==================== bind_group ==================== */}
            {step.type === "bind_group" && (
              <Space direction="vertical" style={{ width: "100%" }} size="small">
                <Alert
                  type="info"
                  showIcon
                  message="动态路由步骤（bind_group）为高级数据驱动配置，已锁定高级 JSON 模式以保障字段 100% 无损。"
                />
                <Space wrap size={[8, 4]}>
                  <Tag color="volcano">源变量：{step.source_var || "-"}</Tag>
                  <Tag color="blue">输出名单：{step.output_group || "-"}</Tag>
                  <Tag>匹配模式：{step.match_mode || "username_or_name"}</Tag>
                  <Tag>
                    人数约束：{step.min_matched ?? 1}
                    {step.max_matched != null ? `..${step.max_matched}` : "+"}
                  </Tag>
                  <Tag>兜底策略：{step.fallback_policy || "fail"}</Tag>
                </Space>
              </Space>
            )}

            {/* ==================== solve_permutation ==================== */}
            {step.type === "solve_permutation" && (
              <Space direction="vertical" style={{ width: "100%" }} size="small">
                <Alert
                  type="info"
                  showIcon
                  message="排列推理步骤（solve_permutation）为高级数据驱动配置，已锁定高级 JSON 模式以保障字段 100% 无损。"
                />
                <Space wrap size={[8, 4]}>
                  <Tag color="gold">源变量：{step.source_var || "-"}</Tag>
                  <Tag color="blue">目标变量：ctx.{step.target_var || "-"}</Tag>
                  <Tag>槽位：{(step.slots ?? []).join(" / ") || "-"}</Tag>
                  <Tag>求解实体：{step.query_entity || "-"}</Tag>
                  <Tag>约束规则数：{step.constraint_rules?.length ?? 0}</Tag>
                  <Tag>冲突策略：{step.on_unsatisfiable || "use_default"}</Tag>
                </Space>
              </Space>
            )}

            {/* ==================== loop ==================== */}
            {step.type === "loop" && (
              <Space direction="vertical" style={{ width: "100%" }} size="small">
                <Space wrap>
                  <InputNumber
                    size="small"
                    min={1}
                    max={20}
                    addonBefore="最大轮数"
                    style={{ width: 145 }}
                    value={step.max_iterations ?? 1}
                    onChange={(v) => updateStep(idx, { max_iterations: Number(v ?? 1) })}
                  />
                  <Input
                    size="small"
                    style={{ width: 185 }}
                    addonBefore="轮数变量"
                    placeholder="可选，如 vars.days"
                    value={step.iterations_var ?? ""}
                    onChange={(e) =>
                      updateStep(idx, { iterations_var: e.target.value.trim() || null })
                    }
                  />
                  <Input
                    size="small"
                    style={{ width: 170 }}
                    addonBefore="索引变量"
                    placeholder="loop_index"
                    value={step.index_var ?? "loop_index"}
                    onChange={(e) => updateStep(idx, { index_var: e.target.value })}
                  />
                  <InputNumber
                    size="small"
                    min={0}
                    max={1000}
                    addonBefore="起始索引"
                    style={{ width: 140 }}
                    value={step.start_index ?? 1}
                    onChange={(v) => updateStep(idx, { start_index: Number(v ?? 1) })}
                  />
                </Space>
                <Space wrap style={{ width: "100%" }}>
                  <Select
                    size="small"
                    mode="tags"
                    style={{ minWidth: 230 }}
                    placeholder="每轮清空变量 (reset_vars)"
                    value={step.reset_vars ?? []}
                    onChange={(v) => updateStep(idx, { reset_vars: v })}
                  />
                  <Select
                    size="small"
                    mode="tags"
                    style={{ minWidth: 230 }}
                    placeholder="每轮清空时间窗 (reset_windows)"
                    value={step.reset_windows ?? []}
                    onChange={(v) => updateStep(idx, { reset_windows: v })}
                  />
                </Space>
                <ConditionEditor
                  label="提前跳出循环条件 (break_when)"
                  value={step.break_when}
                  onChange={(v) => updateStep(idx, { break_when: v })}
                />
                <Card
                  size="small"
                  type="inner"
                  title={`循环体子步骤（第 ${depth + 1} 层）`}
                  style={{ background: "#fafafa" }}
                >
                  <PlaybookStepEditor
                    steps={step.steps ?? []}
                    onChange={(nextSub) => updateStep(idx, { steps: nextSub })}
                    roleNames={roleNames}
                    isCleanup={false}
                    depth={depth + 1}
                    idPrefix={`${step.id || "loop"}_sub`}
                    defaultSimplified={defaultSimplified}
                    roleMetaMap={roleMetaMap}
                    availableVarHints={availableVarHints}
                  />
                </Card>
              </Space>
            )}
          </Card>
        );
      })}
    </div>
  );
}
