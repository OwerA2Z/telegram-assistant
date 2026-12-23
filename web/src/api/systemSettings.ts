import api from "./client";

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
