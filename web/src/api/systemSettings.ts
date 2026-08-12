import api from "./client";

export interface TelegramTaskQueueSettings {
  queue_delay_min: number;
  queue_delay_max: number;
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
