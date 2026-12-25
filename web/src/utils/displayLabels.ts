export interface LabelMeta {
  label: string;
  color: string;
}

export const ACCOUNT_STATUS_LABELS: Record<string, LabelMeta> = {
  active: { label: "已登录正常", color: "success" },
  logged_out: { label: "未登录", color: "default" },
  banned: { label: "已封禁", color: "error" },
  pending_code: { label: "等待验证码", color: "warning" },
};

export const TASK_STATUS_LABELS: Record<string, LabelMeta> = {
  active: { label: "运行中", color: "success" },
  paused: { label: "已暂停", color: "warning" },
  completed: { label: "已完成", color: "blue" },
  failed: { label: "执行异常", color: "error" },
};

export const TRIGGER_TYPE_LABELS: Record<string, LabelMeta> = {
  manual: { label: "手动触发", color: "default" },
  interval: { label: "固定间隔", color: "blue" },
  cron: { label: "定时计划", color: "purple" },
  date: { label: "单次定时", color: "cyan" },
};

export const SEND_STRATEGY_LABELS: Record<string, LabelMeta> = {
  fixed: { label: "固定发送首条", color: "default" },
  all: { label: "按顺序全部发送", color: "blue" },
  random: { label: "随机选一条发送", color: "purple" },
  round_robin: { label: "轮流依次发送", color: "cyan" },
};

export const CONFLICT_POLICY_LABELS: Record<string, LabelMeta> = {
  block_when_busy: { label: "账号忙碌时自动避让", color: "blue" },
  ignore_busy: { label: "忽略忙碌直接发送", color: "orange" },
};

export const QUEUE_STATUS_LABELS: Record<string, LabelMeta> = {
  pending: { label: "排队等待", color: "processing" },
  running: { label: "正在发送", color: "blue" },
  completed: { label: "发送成功", color: "success" },
  failed: { label: "发送失败", color: "error" },
  cancelled: { label: "已取消", color: "default" },
};

export const LOG_STATUS_LABELS: Record<string, LabelMeta> = {
  pending: { label: "待发送", color: "processing" },
  success: { label: "发送成功", color: "success" },
  failed: { label: "发送失败", color: "error" },
  skipped: { label: "已跳过", color: "default" },
};

export const PLAYBOOK_RUN_STATUS_LABELS: Record<string, LabelMeta> = {
  pending: { label: "排队准备", color: "default" },
  locking: { label: "锁定账号中", color: "gold" },
  running: { label: "执行中", color: "processing" },
  waiting: { label: "等待回复", color: "cyan" },
  cleaning: { label: "异常收尾中", color: "orange" },
  completed: { label: "执行完成", color: "success" },
  failed: { label: "执行失败", color: "error" },
  cancelled: { label: "已中止", color: "default" },
  human_paused: { label: "触发验证已暂停", color: "magenta" },
  quota_exhausted: { label: "次数已满", color: "orange" },
};

export const MANUAL_BATCH_STATUS_LABELS: Record<string, LabelMeta> = {
  running: { label: "循环执行中", color: "processing" },
  waiting_next_round: { label: "等待下一轮", color: "gold" },
  completed: { label: "循环已完成", color: "success" },
  failed: { label: "异常已停止", color: "error" },
  cancelled: { label: "已停止循环", color: "default" },
  human_paused: { label: "触发验证已停", color: "magenta" },
  quota_stopped: { label: "配额用尽已停", color: "orange" },
};

export const PLAYBOOK_STEP_TYPE_LABELS: Record<string, LabelMeta> = {
  send_command: { label: "发送指令", color: "blue" },
  wait: { label: "等待", color: "cyan" },
  map_var: { label: "转换变量", color: "purple" },
  assign_targets: { label: "动态分兵", color: "magenta" },
  bind_group: { label: "动态路由", color: "volcano" },
  solve_permutation: { label: "排列推理", color: "gold" },
  loop: { label: "重复步骤", color: "geekblue" },
};

export const PLAYBOOK_STEP_STATUS_LABELS: Record<string, LabelMeta> = {
  pending: { label: "待执行", color: "default" },
  running: { label: "执行中", color: "processing" },
  success: { label: "成功", color: "success" },
  failed: { label: "失败", color: "error" },
  skipped: { label: "已跳过", color: "default" },
  timeout: { label: "已超时", color: "warning" },
  human_paused: { label: "触发验证已暂停", color: "magenta" },
  quota_exhausted: { label: "次数已满", color: "orange" },
};

export const OUTPUT_TEMPLATE_TYPE_LABELS: Record<string, LabelMeta> = {
  pre_send_warmup: { label: "首条发信前唤醒", color: "gold" },
  step_snippet: { label: "通用步骤片段", color: "blue" },
};

export const OUTPUT_TEMPLATE_MOUNT_LABELS: Record<string, LabelMeta> = {
  before_first_send: { label: "首条发信前", color: "gold" },
  before_steps: { label: "主流程开始前", color: "cyan" },
  after_steps: { label: "主流程结束后", color: "purple" },
};

export const CHAT_TYPE_LABELS: Record<string, LabelMeta> = {
  group: { label: "普通群组", color: "blue" },
  supergroup: { label: "超级群组", color: "geekblue" },
  channel: { label: "频道", color: "purple" },
};

export const MAINTENANCE_STATE_LABELS: Record<string, LabelMeta> = {
  idle: { label: "正常运行", color: "success" },
  draining: { label: "等待在途任务结束", color: "warning" },
  submitting_apply: { label: "正在提交更新", color: "processing" },
  updating: { label: "正在更新重启", color: "processing" },
  update_unknown: { label: "更新状态待核对（已暂停发送）", color: "error" },
};

export const UPDATE_JOB_STATUS_LABELS: Record<string, LabelMeta> = {
  preflight: { label: "更新前检查中", color: "processing" },
  pulling: { label: "正在拉取最新代码", color: "processing" },
  building: { label: "正在构建新版本", color: "processing" },
  migrating: { label: "正在同步数据结构", color: "processing" },
  restarting: { label: "正在切换并重启服务", color: "processing" },
  verifying: { label: "正在检查服务健康状态", color: "processing" },
  succeeded: { label: "更新成功", color: "success" },
  failed: { label: "更新失败", color: "error" },
  rolled_back: { label: "已自动回退旧版本", color: "warning" },
};

export const LOCK_HOLDER_TYPE_LABELS: Record<string, LabelMeta> = {
  playbook_run: { label: "协同剧本运行中", color: "purple" },
  task_queue: { label: "定时任务发送中", color: "blue" },
  direct_send: { label: "手动测试发送中", color: "cyan" },
};

export function getDisplayMeta(
  dict: Record<string, LabelMeta>,
  rawValue?: string | null,
  fallbackColor = "default"
): LabelMeta {
  if (!rawValue) {
    return { label: "-", color: fallbackColor };
  }
  const hit = dict[rawValue] ?? dict[rawValue.toLowerCase()];
  if (hit) {
    return hit;
  }
  return { label: rawValue, color: fallbackColor };
}

export function getDisplayLabel(
  dict: Record<string, LabelMeta>,
  rawValue?: string | null,
  fallback = "-"
): string {
  if (!rawValue) return fallback;
  const hit = dict[rawValue] ?? dict[rawValue.toLowerCase()];
  return hit ? hit.label : rawValue;
}
