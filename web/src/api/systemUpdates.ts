import api from "./client";

export interface SystemUpdateCommit {
  sha: string;
  short_sha: string;
  subject: string;
  author: string;
  date: string;
}

export interface SystemUpdateReleaseNote {
  tag: string;
  sha: string;
  short_sha: string;
  notes: string;
}

export interface SystemUpdateJob {
  job_id: string;
  drain_id?: string;
  status: string;
  failed_stage?: string | null;
  channel?: string;
  branch?: string;
  from_sha?: string;
  to_sha?: string;
  from_version?: string;
  to_version?: string;
  target_tag?: string | null;
  triggered_by?: string;
  started_at?: string | null;
  finished_at?: string | null;
  current_step?: string;
  error?: string | null;
  diagnostic_hint?: string | null;
  log_tail?: string;
  in_flight_counts?: Record<string, number>;
}

export interface SystemUpdateStatus {
  enabled: boolean;
  configured: boolean;
  can_update: boolean;
  current_version: string;
  current_sha: string;
  current_short_sha: string;
  build_time: string;
  channel: "tag" | "branch" | "legacy_branch" | string;
  container_channel: "tag" | "branch" | string;
  updater_channel?: "tag" | "branch" | null;
  updater_legacy_protocol: boolean;
  channel_mismatch: boolean;
  channel_mismatch_warning?: string | null;
  branch: string;
  drain_timeout_seconds: number;
  maintenance_state: "idle" | "draining" | "submitting_apply" | "updating" | "update_unknown";
  maintenance_reason?: string | null;
  active_job_id?: string | null;
  in_flight_counts: Record<string, number>;
  updater_reachable: boolean;
  mount_isolated?: boolean | null;
  mount_check_error?: string | null;
  latest_job?: SystemUpdateJob | null;
  diagnostic_hint?: string | null;
}

export interface SystemUpdateCheckResult {
  channel: "tag" | "branch" | "legacy_branch" | string;
  branch: string;
  current_sha: string;
  current_short_sha: string;
  current_version: string;
  latest_sha: string;
  latest_short_sha: string;
  latest_version: string;
  target_tag?: string | null;
  update_available: boolean;
  behind_count: number;
  commits: SystemUpdateCommit[];
  release_notes: SystemUpdateReleaseNote[];
  release_notes_truncated?: boolean;
  warning?: string | null;
  blocked_reason?: string | null;
  mount_isolated: boolean;
  updater_legacy_protocol?: boolean;
}

export interface SystemUpdateApplyResult {
  requires_drain_confirm?: boolean;
  accepted?: boolean;
  unknown_submission?: boolean;
  status?: string;
  job_id?: string;
  drain_id?: string;
  in_flight_counts?: Record<string, number>;
  message?: string;
  job?: SystemUpdateJob;
}

export async function fetchSystemUpdateStatus() {
  const res = await api.get("/api/system-updates/status");
  return res.data.data as SystemUpdateStatus;
}

export async function checkSystemUpdates() {
  // 后端 /check 超时预算为 45s（宿主机两次 fetch 各 20s），此处局部覆盖默认 30s 超时不改共享 client.ts
  const res = await api.post("/api/system-updates/check", undefined, { timeout: 50000 });
  return res.data.data as SystemUpdateCheckResult;
}

export async function applySystemUpdate(
  expectedTargetSha: string,
  waitForDrain: boolean,
  expectedTargetTag?: string | null,
) {
  const payload: Record<string, unknown> = {
    expected_target_sha: expectedTargetSha,
    wait_for_drain: waitForDrain,
  };
  if (expectedTargetTag) {
    payload.expected_target_tag = expectedTargetTag;
  }
  const res = await api.post("/api/system-updates/apply", payload);
  return res.data.data as SystemUpdateApplyResult;
}

export async function cancelSystemUpdateDrain() {
  const res = await api.post("/api/system-updates/cancel-drain");
  return res.data as { success: boolean; message: string };
}

export async function resetSystemUpdateMaintenance() {
  const res = await api.post("/api/system-updates/reset-maintenance", { confirm: true });
  return res.data as { success: boolean; message: string };
}

export async function fetchSystemUpdateHistory() {
  const res = await api.get("/api/system-updates/history");
  return res.data.data as { items: SystemUpdateJob[]; total: number };
}

export async function fetchSystemUpdateJob(jobId: string) {
  const res = await api.get(`/api/system-updates/jobs/${encodeURIComponent(jobId)}`);
  return res.data.data as SystemUpdateJob;
}
