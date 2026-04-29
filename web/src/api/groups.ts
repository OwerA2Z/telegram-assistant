import api from "./client";

export interface Group {
  id: number;
  name: string;
  chat_id?: number;
  username?: string;
  invite_link?: string;
  can_send: boolean;
  is_active: boolean;
  last_sent_at?: string;
  created_at?: string;
}

export interface GroupValidateResult {
  account_id: number;
  group_id: number;
  can_send: boolean;
  message: string;
}

export async function fetchGroups(skip = 0, limit = 20) {
  const res = await api.get("/api/groups", { params: { skip, limit } });
  return res.data.data;
}

export async function createGroup(data: Record<string, unknown>) {
  const res = await api.post("/api/groups", data);
  return res.data.data;
}

export async function updateGroup(id: number, data: Record<string, unknown>) {
  const res = await api.put(`/api/groups/${id}`, data);
  return res.data.data;
}

export async function deleteGroup(id: number) {
  const res = await api.delete(`/api/groups/${id}`);
  return res.data;
}

export async function validateGroup(id: number, account_id: number) {
  const res = await api.post(`/api/groups/${id}/validate`, { account_id });
  return res.data.data as GroupValidateResult;
}
