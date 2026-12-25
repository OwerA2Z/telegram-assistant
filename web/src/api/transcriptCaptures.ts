import api from "./client";

export interface TranscriptCaptureRule {
  id: number;
  name: string;
  account_id: number | null;
  account_name?: string | null;
  account_is_active?: boolean | null;
  account_risk_paused?: boolean | null;
  group_id: number | null;
  group_name?: string | null;
  group_name_snapshot?: string | null;
  group_is_active?: boolean | null;
  bot_identifier?: string | null;
  keywords_text?: string | null;
  context_before_count: number;
  context_after_seconds: number;
  interval_seconds: number;
  retention_days: number;
  is_active: boolean;
  last_message_id?: number | null;
  window_active_until?: string | null;
  cooldown_until?: string | null;
  last_run_at?: string | null;
  last_success_at?: string | null;
  last_status: string;
  last_error?: string | null;
  total_captured: number;
  message_count: number;
  created_at?: string | null;
  updated_at?: string | null;
}

export interface TranscriptCaptureRuleListData {
  items: TranscriptCaptureRule[];
  total: number;
  app_timezone: string;
}

export interface TranscriptCaptureRulePayload {
  name: string;
  account_id: number;
  group_id: number;
  bot_identifier?: string | null;
  keywords_text?: string | null;
  context_before_count: number;
  context_after_seconds: number;
  interval_seconds: number;
  retention_days: number;
  is_active: boolean;
}

export interface TranscriptCaptureRuleUpdatePayload {
  name?: string;
  account_id?: number;
  group_id?: number;
  bot_identifier?: string | null;
  keywords_text?: string | null;
  context_before_count?: number;
  context_after_seconds?: number;
  interval_seconds?: number;
  retention_days?: number;
  is_active?: boolean;
}

export interface TranscriptMessage {
  id: number;
  rule_id: number;
  rule_name?: string | null;
  group_id?: number | null;
  chat_id?: number | null;
  telegram_message_id: number;
  topic_id?: number | null;
  reply_to_msg_id?: number | null;
  reply_to_top_id?: number | null;
  reply_preview?: string | null;
  reply_sender_name?: string | null;
  sender_id?: number | null;
  sender_username?: string | null;
  sender_name?: string | null;
  is_bot_message: boolean;
  text_content: string;
  media_type?: string | null;
  match_reason: string;
  message_date: string;
  edit_date?: string | null;
  created_at?: string | null;
}

export interface TranscriptMessageListData {
  items: TranscriptMessage[];
  total: number;
  app_timezone: string;
}

export interface TranscriptCaptureRunResult {
  rule_id: number;
  mode: string;
  status: string;
  message: string;
  fetched_count: number;
  matched_count: number;
  inserted_count: number;
  updated_count: number;
  last_message_id?: number | null;
  partial: boolean;
  truncated: boolean;
  flood_wait_seconds?: number | null;
  cooldown_until?: string | null;
}

export interface TranscriptBackfillPayload {
  mode: "hours" | "count";
  hours?: number;
  limit?: number;
}

export interface TranscriptMessageQuery {
  rule_id?: number;
  keyword?: string;
  bot_only?: boolean;
  start_time?: string;
  end_time?: string;
  order?: "asc" | "desc";
  skip?: number;
  limit?: number;
}

export interface TranscriptClearPayload {
  rule_id?: number;
  keyword?: string;
  bot_only?: boolean;
  start_time?: string;
  end_time?: string;
  confirm_all?: boolean;
}

export async function fetchCaptureRules(skip = 0, limit = 100) {
  const res = await api.get("/api/transcript-captures/rules", {
    params: { skip, limit },
  });
  return res.data.data as TranscriptCaptureRuleListData;
}

export async function createCaptureRule(payload: TranscriptCaptureRulePayload) {
  const res = await api.post("/api/transcript-captures/rules", payload);
  return res.data.data as TranscriptCaptureRule;
}

export async function updateCaptureRule(
  ruleId: number,
  payload: TranscriptCaptureRuleUpdatePayload
) {
  const res = await api.put(`/api/transcript-captures/rules/${ruleId}`, payload);
  return res.data.data as TranscriptCaptureRule;
}

export async function deleteCaptureRule(ruleId: number) {
  const res = await api.delete(`/api/transcript-captures/rules/${ruleId}`);
  return res.data as { success: boolean; message: string };
}

export async function runCaptureRuleNow(ruleId: number) {
  const res = await api.post(
    `/api/transcript-captures/rules/${ruleId}/run-now`,
    {},
    { timeout: 120000 }
  );
  return res.data as {
    success: boolean;
    message: string;
    data: TranscriptCaptureRunResult;
  };
}

export async function backfillCaptureRule(
  ruleId: number,
  payload: TranscriptBackfillPayload
) {
  const res = await api.post(
    `/api/transcript-captures/rules/${ruleId}/backfill`,
    payload,
    { timeout: 120000 }
  );
  return res.data as {
    success: boolean;
    message: string;
    data: TranscriptCaptureRunResult;
  };
}

export async function fetchCaptureMessages(params: TranscriptMessageQuery) {
  const res = await api.get("/api/transcript-captures/messages", { params });
  return res.data.data as TranscriptMessageListData;
}

export async function clearCaptureMessages(payload: TranscriptClearPayload) {
  const res = await api.post("/api/transcript-captures/messages/clear", payload);
  return res.data as {
    success: boolean;
    message: string;
    data: { deleted_count: number };
  };
}

export async function exportCaptureMessages(
  params: Omit<TranscriptMessageQuery, "skip" | "limit" | "order"> & {
    format: "markdown" | "json";
    anonymize_players: boolean;
  }
) {
  const res = await api.get("/api/transcript-captures/messages/export", {
    params,
    responseType: "blob",
    timeout: 120000,
  });

  const contentType = String(res.headers?.["content-type"] || "").toLowerCase();
  const contentDisposition = String(res.headers?.["content-disposition"] || "");
  const blob: Blob = res.data;

  // 若服务端返回业务错误 JSON（例如超 5000 条上限），不下载错误文件，直接抛出可读提示
  if (contentType.includes("application/json") && !contentDisposition.includes("attachment")) {
    const text = await blob.text();
    try {
      const parsed = JSON.parse(text);
      if (parsed?.success === false) {
        throw new Error(parsed.message || "导出失败");
      }
    } catch (err) {
      if (err instanceof Error && err.message) {
        throw err;
      }
    }
  }

  let filename =
    params.format === "json" ? "transcript_export.json" : "transcript_export.md";
  const match = /filename="?([^";]+)"?/i.exec(contentDisposition);
  if (match && match[1]) {
    filename = match[1];
  }

  const url = URL.createObjectURL(blob);
  try {
    const a = document.createElement("a");
    a.href = url;
    a.download = filename;
    document.body.appendChild(a);
    a.click();
    document.body.removeChild(a);
  } finally {
    URL.revokeObjectURL(url);
  }
  return filename;
}
