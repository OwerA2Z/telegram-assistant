import api from "./client";

export interface AiStatus {
  enabled: boolean;
  configured: boolean;
  provider: "dify";
  timeout_seconds: number;
  max_logs: number;
  max_chars: number;
}

export interface LogDiagnoseRequest {
  log_ids?: number[];
  status?: "success" | "failed" | "pending";
  task_id?: number;
  account_id?: number;
  playbook_run_id?: number;
  include_context_logs?: boolean;
  user_question?: string;
}

export interface LogDiagnoseInputStats {
  mode: "selected_ids" | "filter_failed" | "filter_all" | "filter_status";
  requested_count: number;
  included_count: number;
  failed_count: number;
  char_count: number;
  max_logs: number;
  max_chars: number;
  truncated: boolean;
  truncation_reason?: string | null;
}

export interface RootCauseCategory {
  category: string;
  label: string;
  confidence: "high" | "medium" | "low";
  evidence_log_ids: number[];
  explanation: string;
}

export interface SuspectedTrigger {
  target: string;
  check_item: string;
  evidence_log_ids: number[];
}

export interface ActionableSuggestion {
  priority: "P0" | "P1" | "P2";
  action: string;
  expected_effect: string;
}

export interface LogDiagnosisResult {
  summary: string;
  root_cause_categories: RootCauseCategory[];
  suspected_triggers: SuspectedTrigger[];
  actionable_suggestions: ActionableSuggestion[];
  uncertainties: string[];
}

export type DegradedCode =
  | "ai_disabled"
  | "invalid_config"
  | "timeout"
  | "network_error"
  | "upstream_http_error"
  | "workflow_failed"
  | "invalid_json_output";

export interface LogDiagnoseResponseData {
  status: "ok" | "disabled" | "degraded";
  degraded_code?: DegradedCode | null;
  degraded_message?: string | null;
  elapsed_ms: number;
  workflow_run_id?: string | null;
  input_stats?: LogDiagnoseInputStats | null;
  result?: LogDiagnosisResult | null;
  raw_output_preview?: string | null;
}

export async function fetchAiStatus(signal?: AbortSignal): Promise<AiStatus> {
  const res = await api.get("/api/ai/status", { signal });
  return res.data.data as AiStatus;
}

export async function diagnoseLogs(
  payload: LogDiagnoseRequest,
  signal?: AbortSignal
): Promise<LogDiagnoseResponseData> {
  const res = await api.post("/api/ai/logs/diagnose", payload, {
    timeout: 130000,
    signal,
  });
  return res.data.data as LogDiagnoseResponseData;
}
