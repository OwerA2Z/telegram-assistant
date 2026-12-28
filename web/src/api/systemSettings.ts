import api from "./client";

export interface PublicSystemSettings {
  app_name: string;
}

export interface AppGeneralEnvDefaults {
  app_name: string;
  app_timezone: string;
  telegram_api_id: number;
  telegram_api_hash_configured: boolean;
}

export interface AppGeneralSettings {
  app_name: string;
  app_timezone: string;
  telegram_api_id: number;
  telegram_api_hash_configured: boolean;
  telegram_api_hash_masked: string;
  env_defaults: AppGeneralEnvDefaults;
  restart_required_fields: string[];
}

export interface AppGeneralSettingsUpdatePayload {
  app_name: string;
  app_timezone: string;
  telegram_api_id: number;
  telegram_api_hash?: string | null;
  clear_telegram_api_hash?: boolean;
  restore_telegram_api_hash_from_env?: boolean;
}

export interface TelegramTaskQueueSettings {
  queue_delay_min: number;
  queue_delay_max: number;
}

export interface RateLimitConfigValues {
  enabled: boolean;
  global_limit: number;
  account_limit: number;
  group_limit: number;
  window_seconds: number;
}

export interface RateLimitSettings extends RateLimitConfigValues {
  env_defaults: RateLimitConfigValues;
}

export interface WorkerConfigValues {
  queue_lock_ttl_seconds: number;
  queue_running_lease_seconds: number;
  queue_heartbeat_interval_seconds: number;
  queue_poll_interval_seconds: number;
  queue_max_concurrency: number;
  queue_shutdown_timeout_seconds: number;
  queue_max_pending_per_account: number;
  flood_wait_max_sleep_seconds: number;
  rate_limit_max_deferrals: number;
}

export interface WorkerSettings extends WorkerConfigValues {
  env_defaults: WorkerConfigValues;
}

export interface PlaybookEngineConfigValues {
  playbook_poll_interval_seconds: number;
  playbook_heartbeat_interval_seconds: number;
  playbook_running_lease_seconds: number;
  playbook_drain_timeout_seconds: number;
  regex_test_timeout_seconds: number;
}

export interface PlaybookEngineSettings extends PlaybookEngineConfigValues {
  env_defaults: PlaybookEngineConfigValues;
}

export interface LoggingConfigValues {
  log_level: "DEBUG" | "INFO" | "WARNING" | "ERROR";
  log_retention_days: number;
}

export interface LoggingSettings extends LoggingConfigValues {
  env_defaults: LoggingConfigValues;
}

export async function fetchPublicSystemSettings() {
  const res = await api.get("/api/system-settings/public");
  return res.data.data as PublicSystemSettings;
}

export async function fetchAppGeneralSettings() {
  const res = await api.get("/api/system-settings/app-general");
  return res.data.data as AppGeneralSettings;
}

export async function updateAppGeneralSettings(
  data: AppGeneralSettingsUpdatePayload,
) {
  const res = await api.put("/api/system-settings/app-general", data);
  return res.data.data as AppGeneralSettings;
}

export async function fetchTelegramTaskQueueSettings() {
  const res = await api.get("/api/system-settings/telegram-task-queue");
  return res.data.data as TelegramTaskQueueSettings;
}

export async function updateTelegramTaskQueueSettings(
  data: TelegramTaskQueueSettings,
) {
  const res = await api.put("/api/system-settings/telegram-task-queue", data);
  return res.data.data as TelegramTaskQueueSettings;
}

export async function fetchRateLimitSettings() {
  const res = await api.get("/api/system-settings/rate-limit");
  return res.data.data as RateLimitSettings;
}

export async function updateRateLimitSettings(data: RateLimitConfigValues) {
  const res = await api.put("/api/system-settings/rate-limit", data);
  return res.data.data as RateLimitSettings;
}

export async function fetchWorkerSettings() {
  const res = await api.get("/api/system-settings/worker");
  return res.data.data as WorkerSettings;
}

export async function updateWorkerSettings(data: WorkerConfigValues) {
  const res = await api.put("/api/system-settings/worker", data);
  return res.data.data as WorkerSettings;
}

export async function fetchPlaybookEngineSettings() {
  const res = await api.get("/api/system-settings/playbook-engine");
  return res.data.data as PlaybookEngineSettings;
}

export async function updatePlaybookEngineSettings(
  data: PlaybookEngineConfigValues,
) {
  const res = await api.put("/api/system-settings/playbook-engine", data);
  return res.data.data as PlaybookEngineSettings;
}

export async function fetchLoggingSettings() {
  const res = await api.get("/api/system-settings/logging");
  return res.data.data as LoggingSettings;
}

export async function updateLoggingSettings(data: LoggingConfigValues) {
  const res = await api.put("/api/system-settings/logging", data);
  return res.data.data as LoggingSettings;
}

export function extractApiErrorMessage(err: unknown, fallback: string): string {
  const maybeAxios = err as {
    response?: {
      data?: {
        detail?: string | Array<{ msg?: string }>;
        message?: string;
      };
    };
    message?: string;
  };
  const detail = maybeAxios?.response?.data?.detail;
  if (Array.isArray(detail) && detail.length > 0) {
    const msgs = detail
      .map((item) => (item?.msg || "").replace(/^Value error,\s*/i, "").trim())
      .filter(Boolean);
    if (msgs.length > 0) return msgs.join("；");
  }
  if (typeof detail === "string" && detail.trim()) {
    return detail.trim();
  }
  if (maybeAxios?.response?.data?.message) {
    return maybeAxios.response.data.message;
  }
  return maybeAxios?.message || fallback;
}
