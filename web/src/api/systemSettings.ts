import api from "./client";

export type TelegramTaskQueueSettings = {
  queue_delay_min: number;
  queue_delay_max: number;
};

export async function fetchTelegramTaskQueueSettings(): Promise<TelegramTaskQueueSettings> {
  const res = await api.get("/api/system-settings/telegram-task-queue");
  return res.data.data;
}

export async function updateTelegramTaskQueueSettings(
  payload: TelegramTaskQueueSettings
): Promise<TelegramTaskQueueSettings> {
  const res = await api.put("/api/system-settings/telegram-task-queue", payload);
  return res.data.data;
}
