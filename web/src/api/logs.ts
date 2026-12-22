import api from "./client";

export interface MessageLog {
  id: number;
  task_id?: number;
  task_name?: string;
  account_id?: number;
  account_name?: string;
  group_id?: number;
  group_name?: string;
  playbook_run_id?: number | null;
  message_content?: string;
  telegram_message_id?: number | null;
  bot_reply_text?: string | null;
  bot_reply_msg_id?: number | null;
  extracted_vars?: Record<string, unknown> | null;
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
  account_id?: number,
  playbook_run_id?: number
) {
  const res = await api.get("/api/logs", {
    params: { skip, limit, task_id, status, account_id, playbook_run_id },
  });
  return res.data.data as { items: MessageLog[]; total: number };
}

export async function deleteLog(id: number) {
  const res = await api.delete(`/api/logs/${id}`);
  return {
    message: (res.data.message as string) || "日志已删除",
  };
}

export async function batchDeleteLogs(ids: number[]) {
  const res = await api.post("/api/logs/batch-delete", { ids });
  return {
    deleted_count: (res.data.data?.deleted_count as number) ?? 0,
    message: (res.data.message as string) || "批量删除完成",
  };
}

export async function clearLogs(
  params: {
    task_id?: number;
    status?: string;
    account_id?: number;
    playbook_run_id?: number;
  } = {}
) {
  const res = await api.delete("/api/logs", { params });
  return {
    deleted_count: (res.data.data?.deleted_count as number) ?? 0,
    message: (res.data.message as string) || "日志已清空",
  };
}
