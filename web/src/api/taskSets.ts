import api from "./client";

export interface TaskSetItemMessage {
  content: string;
  delay_after_min: number;
  delay_after_max: number;
}

export interface TaskSetItem {
  id: number;
  task_set_id: number;
  sort_order: number;
  name: string;
  default_trigger_type: "interval" | "cron" | "date";
  default_trigger_config: Record<string, unknown>;
  default_daily_window_start?: string | null;
  default_daily_window_end?: string | null;
  message_content: string;
  messages: TaskSetItemMessage[];
  send_strategy: "fixed" | "all" | "random" | "round_robin";
  random_delay_min: number;
  random_delay_max: number;
  conflict_policy: "block_when_busy" | "ignore_busy";
  skip_duplicate_enqueue: boolean;
  capture_reply: boolean;
  bot_identifier?: string | null;
  pause_keywords?: string | null;
  normalize_dot_prefix: boolean;
  max_retries: number;
  is_active: boolean;
}

export interface TaskSetBinding {
  id?: number | null;
  task_set_id?: number | null;
  account_id: number;
  account_name: string;
  account_phone?: string | null;
  account_status: string;
  account_is_active: boolean;
  account_logged_in: boolean;
  account_tags: string[];
  account_risk_paused: boolean;
  account_risk_paused_reason?: string | null;
  is_active: boolean;
  offset_minutes: number;
  risk_paused: boolean;
  risk_paused_reason?: string | null;
  risk_paused_at?: string | null;
}

export interface TaskSetOverride {
  id: number;
  task_set_id: number;
  task_set_item_id: number;
  account_id: number;
  enabled?: boolean | null;
  trigger_type?: "interval" | "cron" | "date" | null;
  trigger_config?: Record<string, unknown> | null;
  daily_window_start?: string | null;
  daily_window_end?: string | null;
}

export interface TaskSetMatrixCell {
  account_id: number;
  account_name: string;
  task_set_item_id?: number | null;
  item_index: number;
  item_name: string;
  derived_task_id?: number | null;
  derived_task_status?: string | null;
  derived_retry_count: number;
  derived_max_retries: number;
  managed_version: number;
  desired_enabled: boolean;
  effective_enabled: boolean;
  source_mode: "inherited" | "offset" | "custom" | "disabled";
  is_time_overridden: boolean;
  is_window_overridden: boolean;
  is_enabled_overridden: boolean;
  applied_offset_minutes: number;
  effective_trigger_type: "interval" | "cron" | "date";
  effective_trigger_config: Record<string, unknown>;
  effective_daily_window_start?: string | null;
  effective_daily_window_end?: string | null;
  cross_day_shift: number;
  is_expired_date: boolean;
  next_run_at?: string | null;
  next_send_window_start?: string | null;
  next_send_window_end?: string | null;
  block_reason?: string | null;
  warnings: string[];
}

export interface TaskSetSummary {
  id: number;
  code?: string | null;
  name: string;
  description: string;
  group_id: number;
  group_name: string;
  is_active: boolean;
  item_count: number;
  account_count: number;
  active_derived_count: number;
  unlogged_account_count: number;
  risk_paused_account_count: number;
  circuit_broken_task_count: number;
  created_at?: string | null;
  updated_at?: string | null;
}

export interface TaskSetDetail extends TaskSetSummary {
  items: TaskSetItem[];
  bindings: TaskSetBinding[];
  overrides: TaskSetOverride[];
  matrix: TaskSetMatrixCell[];
}

export async function fetchTaskSets(skip = 0, limit = 50, isActive?: boolean) {
  const res = await api.get("/api/task-sets", {
    params: { skip, limit, is_active: isActive },
  });
  return res.data.data as { items: TaskSetSummary[]; total: number };
}

export async function fetchTaskSetDetail(setId: number) {
  const res = await api.get(`/api/task-sets/${setId}`);
  return res.data.data as TaskSetDetail;
}

export async function createTaskSet(payload: Record<string, unknown>) {
  const res = await api.post("/api/task-sets", payload);
  return res.data.data as TaskSetDetail;
}

export async function updateTaskSet(setId: number, payload: Record<string, unknown>) {
  const res = await api.put(`/api/task-sets/${setId}`, payload);
  return res.data.data as TaskSetDetail;
}

export async function setTaskSetStatus(setId: number, isActive: boolean) {
  const res = await api.post(`/api/task-sets/${setId}/status`, { is_active: isActive });
  return res.data.data as TaskSetDetail;
}

export async function deleteTaskSet(setId: number) {
  const res = await api.delete(`/api/task-sets/${setId}`);
  return res.data;
}

export async function addTaskSetItem(setId: number, payload: Record<string, unknown>) {
  const res = await api.post(`/api/task-sets/${setId}/items`, payload);
  return res.data.data as TaskSetDetail;
}

export async function updateTaskSetItem(
  setId: number,
  itemId: number,
  payload: Record<string, unknown>
) {
  const res = await api.put(`/api/task-sets/${setId}/items/${itemId}`, payload);
  return res.data.data as TaskSetDetail;
}

export async function deleteTaskSetItem(setId: number, itemId: number) {
  const res = await api.delete(`/api/task-sets/${setId}/items/${itemId}`);
  return res.data.data as TaskSetDetail;
}

export async function replaceTaskSetAccounts(
  setId: number,
  accounts: Array<{ account_id: number; is_active: boolean; offset_minutes: number }>
) {
  const res = await api.put(`/api/task-sets/${setId}/accounts`, { accounts });
  return res.data.data as TaskSetDetail;
}

export async function updateTaskSetAccountBinding(
  setId: number,
  accountId: number,
  payload: { is_active?: boolean; offset_minutes?: number }
) {
  const res = await api.put(`/api/task-sets/${setId}/accounts/${accountId}`, payload);
  return res.data.data as TaskSetDetail;
}

export async function removeTaskSetAccountBinding(setId: number, accountId: number) {
  const res = await api.delete(`/api/task-sets/${setId}/accounts/${accountId}`);
  return res.data.data as TaskSetDetail;
}

export async function upsertTaskSetOverrides(
  setId: number,
  overrides: Array<Record<string, unknown>>
) {
  const res = await api.put(`/api/task-sets/${setId}/overrides`, { overrides });
  return res.data.data as TaskSetDetail;
}

export async function deleteTaskSetOverride(
  setId: number,
  accountId: number,
  itemId: number
) {
  const res = await api.delete(`/api/task-sets/${setId}/overrides/${accountId}/${itemId}`);
  return res.data.data as TaskSetDetail;
}

export async function resumeTaskSetAccountRisk(setId: number, accountId: number) {
  const res = await api.post(`/api/task-sets/${setId}/accounts/${accountId}/resume-risk`);
  return res.data.data as TaskSetDetail;
}

export async function resetTaskSetItemFailure(
  setId: number,
  accountId: number,
  itemId: number
) {
  const res = await api.post(
    `/api/task-sets/${setId}/accounts/${accountId}/items/${itemId}/reset-failure`
  );
  return res.data.data as TaskSetDetail;
}

export async function syncTaskSet(setId: number) {
  const res = await api.post(`/api/task-sets/${setId}/sync`);
  return res.data.data as TaskSetDetail;
}

export async function previewTaskSet(payload: Record<string, unknown>) {
  const res = await api.post("/api/task-sets/preview", payload);
  return res.data.data as { bindings: TaskSetBinding[]; matrix: TaskSetMatrixCell[] };
}
