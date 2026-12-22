import api from "./client";

export interface AccountSelector {
  mode: "explicit" | "by_tags";
  account_ids?: number[];
  required_tags?: string[];
  exclude_tags?: string[];
  only_active?: boolean;
  only_idle?: boolean;
  limit?: number;
  selection_order?: "id_asc" | "id_desc" | "random";
}

export interface TaskMessageItem {
  id?: number;
  sort_order?: number;
  content: string;
  delay_after_min: number;
  delay_after_max: number;
}

export interface Task {
  id: number;
  code?: string | null;
  task_set_id?: number | null;
  task_set_name?: string | null;
  task_set_item_id?: number | null;
  task_set_item_name?: string | null;
  is_managed?: boolean;
  name: string;
  trigger_type: string;
  trigger_config: string;
  message_content: string;
  messages: TaskMessageItem[];
  message_count: number;
  account_id?: number | null;
  account_selector?: AccountSelector | null;
  group_id?: number;
  send_strategy: string;
  random_delay_min: number;
  random_delay_max: number;
  stagger_min_seconds: number;
  stagger_max_seconds: number;
  conflict_policy: "block_when_busy" | "ignore_busy";
  skip_duplicate_enqueue: boolean;
  daily_window_start?: string | null;
  daily_window_end?: string | null;
  capture_reply: boolean;
  bot_identifier?: string | null;
  pause_keywords?: string | null;
  normalize_dot_prefix: boolean;
  status: string;
  is_active: boolean;
  last_run_at?: string;
  next_run_at?: string;
  next_send_window_start?: string;
  next_send_window_end?: string;
  start_time?: string;
  end_time?: string;
  max_retries: number;
  retry_count: number;
  created_at?: string;
}

export interface TaskExecuteResult {
  success: boolean;
  message: string;
  task_id?: number;
  log_id?: number;
  queue_id?: number;
  queue_ids?: number[];
  enqueued_count?: number;
  skipped_count?: number;
}

export interface TaskStats {
  total: number;
  active_total: number;
  manual_total: number;
  manual_active: number;
  managed_total: number;
  managed_active: number;
  task_sets_total: number;
  task_sets_active: number;
}

export async function fetchTasks(
  skip = 0,
  limit = 20,
  status?: string,
  source: "manual" | "task_set" | "all" = "all",
  taskSetId?: number
) {
  const res = await api.get("/api/tasks", {
    params: { skip, limit, status, source, task_set_id: taskSetId },
  });
  return res.data.data as { items: Task[]; total: number };
}

export async function fetchTaskStats() {
  const res = await api.get("/api/tasks/stats");
  return res.data.data as TaskStats;
}

export async function createTask(data: Record<string, unknown>) {
  const res = await api.post("/api/tasks", data);
  return res.data.data;
}

export async function updateTask(id: number, data: Record<string, unknown>) {
  const res = await api.put(`/api/tasks/${id}`, data);
  return res.data.data;
}

export async function deleteTask(id: number) {
  const res = await api.delete(`/api/tasks/${id}`);
  return res.data;
}

export async function batchDeleteTasks(ids: number[]) {
  const res = await api.post("/api/tasks/batch-delete", { ids });
  return {
    deleted_count: (res.data.data?.deleted_count as number) ?? 0,
    message: (res.data.message as string) || "批量删除完成",
  };
}

export async function pauseTask(id: number) {
  const res = await api.post(`/api/tasks/${id}/pause`);
  return res.data.data;
}

export async function resumeTask(id: number) {
  const res = await api.post(`/api/tasks/${id}/resume`);
  return res.data.data;
}

export async function testSendTask(data: {
  account_id: number;
  group_id: number;
  message_content?: string;
  messages?: TaskMessageItem[];
  max_retries?: number;
  normalize_dot_prefix?: boolean;
}) {
  const res = await api.post("/api/tasks/test-send", data);
  return res.data.data as TaskExecuteResult;
}

export async function runTaskNow(id: number) {
  const res = await api.post(`/api/tasks/${id}/run-now`);
  return res.data.data as TaskExecuteResult;
}
