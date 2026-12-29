import api from "./client";
import type { PlaybookOutputTemplateMountOut } from "./outputTemplates";

export interface PlaybookAccountSelector {
  mode: "explicit" | "by_tags" | "by_task_set";
  task_set_id?: number | null;
  account_ids?: number[];
  required_tags?: string[];
  exclude_tags?: string[];
  only_active?: boolean;
  only_idle?: boolean;
  limit?: number;
  selection_order?: "id_asc" | "id_desc" | "random";
}

export interface PlaybookRoleConfig {
  selector: PlaybookAccountSelector;
  min_count: number;
}

export type ConditionOp =
  | "eq"
  | "ne"
  | "in"
  | "not_in"
  | "contains"
  | "not_contains"
  | "regex"
  | "exists"
  | "not_exists"
  | "gt"
  | "gte"
  | "lt"
  | "lte";

export interface StepCondition {
  var?: string;
  op?: ConditionOp;
  value?: unknown;
  all?: StepCondition[];
  any?: StepCondition[];
}

export interface MapVarRule {
  match_type: "contains" | "equals" | "regex";
  patterns: string[];
  value: string;
}

export interface WaitReplyConfig {
  timeout_seconds?: number;
  poll_interval_seconds?: number;
  extract_vars?: Record<string, string>;
  required_vars?: string[];
  success_keywords?: string[];
  failure_keywords?: string[];
  human_verify_keywords?: string[];
  match_contains?: string;
  reply_match_mode?: "any" | "direct_only" | "direct_or_mention";
  ownership_match?: string | null;
  allow_broadcast_keywords?: string[];
  keep_reply_for_wait?: boolean;
  retry_keywords?: string[];
  retry_delay_regex?: string | null;
  retry_delay_unit?: "minutes" | "seconds";
  retry_delay_buffer_seconds?: number;
  retry_default_delay_seconds?: number;
  retry_max_delay_seconds?: number;
  max_retry_attempts?: number;
  quota_exhausted_keywords?: string[];
  quota_exhausted_regex?: string | null;
  quota_exhausted_scope?: "playbook" | "account";
}

export interface PermutationConstraintRule {
  match_type?: "contains" | "regex";
  pattern: string;
  op:
    | "at"
    | "not_at"
    | "in_slots"
    | "not_in_slots"
    | "relative_offset"
    | "before"
    | "after"
    | "adjacent"
    | "not_adjacent";
  entity: string;
  slots?: string[] | null;
  ref_entity?: string | null;
  offset?: number | null;
}

export interface PlaybookStep {
  id: string;
  type:
    | "send_command"
    | "wait"
    | "map_var"
    | "loop"
    | "assign_targets"
    | "bind_group"
    | "solve_permutation";
  when?: StepCondition | null;
  on_error?: "abort" | "continue";

  // send_command
  target_role?: string | null;
  target_roles?: string[] | null;
  target_scope?: "all_roles" | null;
  target_group?: string | null;
  execution_mode?: "single" | "sequential";
  pre_send_command?: string | null;
  pre_send_delay_seconds?: number | null;
  command?: string;
  delay_between_members?: [number, number] | null;
  wait_reply?: WaitReplyConfig | null;
  min_success?: number | null;
  require_all_targets?: boolean;
  save_success_accounts_to?: string | null;
  append_success_accounts_to?: string | null;

  // time windows
  start_window_name?: string | null;
  start_window_seconds?: number | null;
  start_window_when?: StepCondition | null;
  deadline_window?: string | null;
  batch_timeout_seconds?: number | null;
  on_deadline_exceeded?: "fail" | "skip_remaining";

  // wait
  mode?: "fixed" | "bot_keyword_or_timeout";
  duration_seconds?: number;
  observer_role?: string | null;
  poll_interval_seconds?: number;
  keywords?: string[];
  cursor_mode?: "latest" | "continue";
  ignore_replies_to_others?: boolean;
  ownership_match?: string | null;
  early_exit_require_ownership?: boolean;
  match_contains?: string | null;
  extract_vars?: Record<string, string>;
  required_vars?: string[];
  failure_keywords?: string[];
  early_exit_keywords?: string[];
  early_exit_exclude_keywords?: string[];
  early_exit_var?: string | null;
  on_timeout?: "continue" | "fail";

  // map_var / assign_targets 共享 source_var
  source_var?: string;
  target_var?: string;
  rules?: MapVarRule[];
  default_value?: string | null;
  on_unmatched?: "use_default" | "fail" | "skip";

  // assign_targets（与 send_command 共享目标池四选一字段，与 map_var 共享 source_var）
  target_extract_regex?: string | null;
  expected_targets_min?: number | null;
  account_attr_key?: string | null;
  allow_multi_attr?: boolean | null;
  unconfigured_policy?: "fallback_neutral" | "fail" | null;
  counter_map?: Record<string, string[]> | null;
  overflow_policy?: "weakest_first" | "round_robin" | "fixed_first" | null;
  output_var?: string | null;

  // bind_group（与 send_command 共享目标池四选一字段，与 map_var 共享 source_var）
  extract_regex?: string | null;
  match_mode?: "username_or_name" | "username_only" | null;
  output_group?: string | null;
  min_matched?: number | null;
  max_matched?: number | null;
  fallback_policy?: "fail" | "keep_first" | null;

  // solve_permutation（与 map_var 共享 source_var / target_var / default_value）
  slots?: string[] | null;
  entities?: string[] | null;
  query_entity?: string | null;
  constraint_rules?: PermutationConstraintRule[] | null;
  tie_breaker?: "highest_frequency" | "first_slot" | null;
  on_unsatisfiable?: "use_default" | "fail" | null;
  entity_costs?: Record<string, number> | null;
  exclude_slots_var?: string | null;

  // loop
  max_iterations?: number;
  iterations_var?: string | null;
  index_var?: string;
  start_index?: number;
  reset_vars?: string[];
  reset_windows?: string[];
  break_when?: StepCondition | null;
  steps?: PlaybookStep[];
}

export interface PlaybookCapacityCheck {
  estimated_peak_group_messages?: number | null;
  estimated_peak_account_messages?: number | null;
  rate_limit_enabled?: boolean;
  group_rate_limit: number;
  global_rate_limit: number;
  account_rate_limit: number;
  rate_window_seconds: number;
  count_unknown_roles: string[];
  is_sufficient: boolean;
  suggested_min_group_limit?: number | null;
  suggested_min_global_limit?: number | null;
  suggested_min_account_limit?: number | null;
  warning?: string | null;
}

export interface PlaybookQuotaStatus {
  quota_period: "none" | "daily" | "weekly";
  quota_max_runs?: number | null;
  quota_reset_time: string;
  quota_week_start_day: number;
  used_count: number;
  completed_count: number;
  active_count: number;
  remaining_count?: number | null;
  is_exhausted: boolean;
  window_start?: string | null;
  window_end?: string | null;
  next_reset_at?: string | null;
  timezone: string;
  external_cooldown_active?: boolean;
  cooldown_until?: string | null;
  cooldown_reason?: string | null;
  cooldown_triggered_account_id?: number | null;
  cooled_account_count?: number;
  cooled_account_ids?: number[];
}

export interface PlaybookManualBatchSummary {
  id: number;
  status: string;
  trigger_source?: "manual" | "scheduled" | string;
  total_rounds: number;
  executed_rounds: number;
  completed_rounds: number;
  failed_rounds: number;
  current_round: number;
  interval_seconds: number;
  continue_on_error: boolean;
  current_run_id?: number | null;
  next_round_at?: string | null;
  stop_reason?: string | null;
  started_at?: string | null;
  completed_at?: string | null;
}

export interface PlaybookManualBatch extends PlaybookManualBatchSummary {
  playbook_id?: number | null;
  playbook_name?: string | null;
  playbook_code?: string | null;
  ignore_rate_limit_check: boolean;
  ignore_quota_check: boolean;
  heartbeat_at?: string | null;
  created_at?: string | null;
}

export interface PlaybookManualBatchDetail extends PlaybookManualBatch {
  runs: PlaybookRun[];
}

export interface Playbook {
  id: number;
  code: string;
  name: string;
  description: string;
  group_id?: number | null;
  group_name?: string | null;
  bot_identifier?: string | null;
  trigger_type: "manual" | "interval" | "cron" | "date";
  trigger_config: string;
  daily_window_start?: string | null;
  daily_window_end?: string | null;
  schedule_run_count?: number;
  schedule_run_interval_seconds?: number;
  schedule_continue_on_error?: boolean;
  quota_period: "none" | "daily" | "weekly";
  quota_max_runs?: number | null;
  quota_reset_time: string;
  quota_week_start_day: number;
  quota_status?: PlaybookQuotaStatus | null;
  next_run_at?: string | null;
  active_run_id?: number | null;
  active_manual_batch?: PlaybookManualBatchSummary | null;
  last_run_status?: string | null;
  last_schedule_status?: string | null;
  last_schedule_message?: string | null;
  last_schedule_checked_at?: string | null;
  app_timezone?: string | null;
  is_active: boolean;
  exclusive_lock: boolean;
  max_lock_ttl_seconds: number;
  cancel_queued_conflict_tasks: boolean;
  normalize_dot_prefix: boolean;
  human_verify_keywords: string[];
  vars: Record<string, unknown>;
  roles: Record<string, PlaybookRoleConfig>;
  steps: PlaybookStep[];
  on_failure_steps: PlaybookStep[];
  output_template_mounts?: PlaybookOutputTemplateMountOut[];
  capacity_check?: PlaybookCapacityCheck | null;
  last_run_at?: string | null;
  created_at?: string | null;
  updated_at?: string | null;
}

export interface PlaybookRunStep {
  id: number;
  run_id: number;
  step_index: number;
  step_id: string;
  step_type: string;
  phase: string;
  role_name?: string | null;
  account_id?: number | null;
  account_name?: string | null;
  rendered_command?: string | null;
  telegram_message_id?: number | null;
  bot_reply_text?: string | null;
  bot_reply_msg_id?: number | null;
  extracted_vars: Record<string, unknown>;
  status: string;
  error_message?: string | null;
  duration_ms?: number | null;
  started_at?: string | null;
  completed_at?: string | null;
}

export interface PlaybookRun {
  id: number;
  playbook_id?: number | null;
  playbook_name?: string | null;
  playbook_code?: string | null;
  status: string;
  trigger_source: "manual" | "scheduled" | string;
  ignore_quota_check: boolean;
  manual_batch_id?: number | null;
  batch_round_index?: number | null;
  batch_total_rounds?: number | null;
  current_step_index: number;
  resolved_roles: Record<string, number[]>;
  context_vars: Record<string, unknown>;
  error_message?: string | null;
  started_at?: string | null;
  completed_at?: string | null;
  heartbeat_at?: string | null;
  created_at?: string | null;
}

export interface PlaybookStats {
  total_playbooks: number;
  active_playbooks: number;
  scheduled_playbooks: number;
  active_scheduled_playbooks: number;
  quota_enabled_playbooks: number;
  quota_exhausted_playbooks: number;
  running_runs: number;
  today_completed_runs: number;
  today_failed_runs: number;
  today_total_runs: number;
  recent_runs: PlaybookRun[];
  app_timezone: string;
}

export interface PlaybookRunDetail extends PlaybookRun {
  steps: PlaybookRunStep[];
}

export interface TestRegexPayload {
  sample_text: string;
  extract_vars: Record<string, string>;
  required_vars?: string[];
  success_keywords?: string[];
  failure_keywords?: string[];
  human_verify_keywords?: string[];
  quota_exhausted_keywords?: string[];
  quota_exhausted_regex?: string | null;
  retry_keywords?: string[];
  retry_delay_regex?: string | null;
  retry_delay_unit?: "minutes" | "seconds";
  retry_delay_buffer_seconds?: number;
  retry_default_delay_seconds?: number;
  retry_max_delay_seconds?: number;
}

export interface TestRegexResult {
  matched_status: string;
  extracted_vars: Record<string, string>;
  missing_required_vars: string[];
  matched_keywords: string[];
  matched_quota_regex?: string | null;
  errors: string[];
  retry_delay_seconds?: number | null;
  parsed_retry_delay_value?: number | null;
}

export async function fetchPlaybooks(skip = 0, limit = 50) {
  const res = await api.get("/api/playbooks", { params: { skip, limit } });
  return res.data.data as { items: Playbook[]; total: number; app_timezone?: string };
}

export async function createPlaybook(data: Record<string, unknown>) {
  const res = await api.post("/api/playbooks", data);
  return res.data.data as Playbook;
}

export async function updatePlaybook(id: number, data: Record<string, unknown>) {
  const res = await api.put(`/api/playbooks/${id}`, data);
  return res.data.data as Playbook;
}

export async function deletePlaybook(id: number) {
  const res = await api.delete(`/api/playbooks/${id}`);
  return res.data;
}

export async function fetchPlaybookStats() {
  const res = await api.get("/api/playbooks/stats");
  return res.data.data as PlaybookStats;
}

export interface RunPlaybookNowOptions {
  loop_count?: number;
  interval_seconds?: number;
  continue_on_error?: boolean;
}

export interface RunPlaybookNowResult {
  run_id: number;
  status: string;
  batch_id?: number;
  batch_status?: string;
  total_rounds?: number;
  current_round?: number;
  interval_seconds?: number;
}

export async function runPlaybookNow(
  id: number,
  vars?: Record<string, unknown>,
  ignoreRateLimitCheck?: boolean,
  ignoreQuotaCheck?: boolean,
  loopOptions?: RunPlaybookNowOptions
) {
  const payload: Record<string, unknown> = {};
  if (vars && Object.keys(vars).length > 0) {
    payload.vars = vars;
  }
  if (ignoreRateLimitCheck) {
    payload.ignore_rate_limit_check = true;
  }
  if (ignoreQuotaCheck) {
    payload.ignore_quota_check = true;
  }
  if (loopOptions?.loop_count && loopOptions.loop_count > 1) {
    payload.loop_count = loopOptions.loop_count;
    payload.interval_seconds = loopOptions.interval_seconds ?? 60;
    payload.continue_on_error = Boolean(loopOptions.continue_on_error);
  }
  const res = await api.post(`/api/playbooks/${id}/run-now`, payload);
  return res.data.data as RunPlaybookNowResult;
}

export async function fetchManualBatches(params: {
  playbook_id?: number;
  status?: string;
  skip?: number;
  limit?: number;
} = {}) {
  const res = await api.get("/api/playbooks/manual-batches", { params });
  return res.data.data as { items: PlaybookManualBatch[]; total: number };
}

export async function fetchManualBatchDetail(batchId: number) {
  const res = await api.get(`/api/playbooks/manual-batches/${batchId}`);
  return res.data.data as PlaybookManualBatchDetail;
}

export async function cancelManualBatch(batchId: number) {
  const res = await api.post(`/api/playbooks/manual-batches/${batchId}/cancel`);
  return res.data as { success: boolean; message: string; data: PlaybookManualBatch };
}

export async function pausePlaybook(id: number) {
  const res = await api.post(`/api/playbooks/${id}/pause`);
  return res.data.data as Playbook;
}

export async function resumePlaybook(id: number) {
  const res = await api.post(`/api/playbooks/${id}/resume`);
  return res.data.data as Playbook;
}

export async function clearPlaybookQuotaCooldown(id: number, accountId?: number) {
  const payload = accountId !== undefined ? { account_id: accountId } : {};
  const res = await api.post(`/api/playbooks/${id}/clear-quota-cooldown`, payload);
  return res.data as {
    success: boolean;
    message: string;
    data: { cleared_count: number; playbook: Playbook };
  };
}

export async function testPlaybookRegex(payload: TestRegexPayload) {
  const res = await api.post("/api/playbooks/test-regex", payload);
  return res.data.data as TestRegexResult;
}

export async function fetchPlaybookRuns(params: {
  playbook_id?: number;
  status?: string;
  skip?: number;
  limit?: number;
} = {}) {
  const res = await api.get("/api/playbooks/runs", { params });
  return res.data.data as { items: PlaybookRun[]; total: number };
}

export async function fetchPlaybookRunDetail(runId: number) {
  const res = await api.get(`/api/playbooks/runs/${runId}`);
  return res.data.data as PlaybookRunDetail;
}

export async function cancelPlaybookRun(runId: number) {
  const res = await api.post(`/api/playbooks/runs/${runId}/cancel`);
  return res.data as { success: boolean; message: string; data: PlaybookRun };
}
