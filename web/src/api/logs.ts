import api from "./client";

export interface MessageLog {
  id: number;
  task_id?: number;
  task_name?: string;
  account_id?: number;
  account_name?: string;
  group_id?: number;
  group_name?: string;
  message_content?: string;
  status: string;
  error_message?: string;
  execution_time_ms?: number;
  executed_at?: string;
  created_at?: string;
}

export async function fetchLogs(
  skip = 0,
  limit = 20,
  task_id?: number,
  status?: string,
  account_id?: number
) {
  const res = await api.get("/api/logs", {
    params: { skip, limit, task_id, status, account_id },
  });
  return res.data.data;
}
