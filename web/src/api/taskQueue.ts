import api from "./client";

export interface TaskQueueItem {
  id: number;
  task_id: number;
  task_name: string;
  account_id?: number;
  group_id?: number;
  status: string;
  available_at: string;
  attempts: number;
  max_attempts: number;
  last_error?: string;
  started_at?: string;
  completed_at?: string;
  created_at?: string;
}

export async function fetchTaskQueue(status?: string) {
  const res = await api.get("/api/tasks/queue", { params: { status, limit: 200 } });
  return res.data.data as { items: TaskQueueItem[]; total: number };
}
