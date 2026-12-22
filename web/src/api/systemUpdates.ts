import api from "./client";

export interface SystemUpdateCommit {
  sha: string;
  short_sha: string;
  subject: string;
  author: string;
  date: string;
}

export interface SystemUpdateJob {
  job_id: string;
  drain_id?: string;
  status: string;
  failed_stage?: string | null;
  branch?: string;
  from_sha?: string;
  to_sha?: string;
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
  current_sha: string;
  current_short_sha: string;
  build_time: string;
  branch: string;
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
  branch: string;
  current_sha: string;
  current_short_sha: string;
  latest_sha: string;
  latest_short_sha: string;
  update_available: boolean;
  behind_count: number;
  commits: SystemUpdateCommit[];
  mount_isolated: boolean;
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
  const res = await api.post("/api/system-updates/check");
  return res.data.data as SystemUpdateCheckResult;
}

export async function applySystemUpdate(expectedTargetSha: string, waitForDrain: boolean) {
  const res = await api.post("/api/system-updates/apply", {
    expected_target_sha: expectedTargetSha,
    wait_for_drain: waitForDrain,
  });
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
