import api from "./client";

export interface TaskQueueItem {
  id: number;
  task_id?: number | null;
  task_name: string;
  managed_task_set_id?: number | null;
  task_set_name?: string | null;
  is_managed?: boolean;
  account_id?: number | null;
  account_name?: string | null;
  group_id?: number | null;
  group_name?: string | null;
  status: string;
  conflict_policy?: string;
  rate_limit_deferrals?: number;
  waiting_for_playbook?: boolean;
  lock_holder_id?: number | null;
  lock_playbook_name?: string | null;
  waiting_reason?: string | null;
  available_at: string;
  attempts: number;
  max_attempts: number;
  last_error?: string | null;
  started_at?: string | null;
  completed_at?: string | null;
  created_at?: string | null;
}

export interface TaskQueueQueryParams {
  skip?: number;
  limit?: number;
  status?: string;
  account_id?: number;
  task_id?: number;
}

export async function fetchTaskQueue(params: TaskQueueQueryParams = {}) {
  const res = await api.get("/api/tasks/queue", {
    params: {
      skip: params.skip ?? 0,
      limit: params.limit ?? 20,
      status: params.status || undefined,
      account_id: params.account_id,
      task_id: params.task_id,
    },
  });
  return res.data.data as { items: TaskQueueItem[]; total: number };
}

export async function cancelTaskQueueItem(id: number) {
  const res = await api.post(`/api/tasks/queue/${id}/cancel`);
  return {
    data: res.data.data as TaskQueueItem,
    message: (res.data.message as string) || "队列任务已取消",
  };
}

export async function retryTaskQueueItem(id: number) {
  const res = await api.post(`/api/tasks/queue/${id}/retry`);
  return {
    data: res.data.data as TaskQueueItem,
    message: (res.data.message as string) || "已重新加入任务队列",
  };
}
