import api from "./client";

export interface BotReplyRule {
  id: number;
  name: string;
  keyword: string;
  match_type: string;
  reply_text: string;
  chat_type: string;
  priority: number;
  is_active: boolean;
  created_at?: string;
}

export async function fetchBotReplies(skip = 0, limit = 20) {
  const res = await api.get("/api/bot-replies", { params: { skip, limit } });
  return res.data.data;
}

export async function createBotReply(data: Record<string, unknown>) {
  const res = await api.post("/api/bot-replies", data);
  return res.data.data;
}

export async function updateBotReply(id: number, data: Record<string, unknown>) {
  const res = await api.put(`/api/bot-replies/${id}`, data);
  return res.data.data;
}

export async function deleteBotReply(id: number) {
  const res = await api.delete(`/api/bot-replies/${id}`);
  return res.data;
}
