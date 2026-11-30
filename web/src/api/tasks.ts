import api from "./client";

export interface TaskMessageItem {
  id?: number;
  sort_order?: number;
  content: string;
  delay_after_min: number;
  delay_after_max: number;
}

export interface Task {
  id: number;
  name: string;
  trigger_type: string;
  trigger_config: string;
  message_content: string;
  messages: TaskMessageItem[];
  message_count: number;
  account_id?: number;
  group_id?: number;
  send_strategy: string;
  random_delay_min: number;
  random_delay_max: number;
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
}

export async function fetchTasks(skip = 0, limit = 20, status?: string) {
  const res = await api.get("/api/tasks", { params: { skip, limit, status } });
  return res.data.data;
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
}) {
  const res = await api.post("/api/tasks/test-send", data);
  return res.data.data as TaskExecuteResult;
}

export async function runTaskNow(id: number) {
  const res = await api.post(`/api/tasks/${id}/run-now`);
  return res.data.data as TaskExecuteResult;
}
