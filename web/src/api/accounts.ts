import api from "./client";

export interface AccountLock {
  id: number;
  account_id: number;
  account_name?: string;
  lock_mode: string;
  holder_type: string;
  holder_id: number;
  lock_token: string;
  acquired_at: string;
  expires_at: string;
}

export interface Account {
  id: number;
  account_type: string;
  name: string;
  username?: string | null;
  phone?: string;
  status: string;
  is_active: boolean;
  risk_paused?: boolean;
  risk_paused_reason?: string | null;
  risk_paused_at?: string | null;
  tags: string[];
  custom_vars: Record<string, string>;
  active_lock?: AccountLock | null;
  created_at?: string;
  updated_at?: string;
}

export async function fetchAccounts(skip = 0, limit = 20) {
  const res = await api.get("/api/accounts", { params: { skip, limit } });
  return res.data.data;
}

export async function createAccount(data: Record<string, unknown>) {
  const res = await api.post("/api/accounts", data);
  return res.data.data;
}

export async function updateAccount(id: number, data: Record<string, unknown>) {
  const res = await api.put(`/api/accounts/${id}`, data);
  return res.data.data;
}

export async function deleteAccount(id: number) {
  const res = await api.delete(`/api/accounts/${id}`);
  return res.data;
}

export async function fetchAccountLocks() {
  const res = await api.get("/api/accounts/locks");
  return res.data.data as { items: AccountLock[]; total: number };
}

export async function forceReleaseAccountLock(accountId: number) {
  const res = await api.delete(`/api/accounts/${accountId}/lock`);
  return res.data as { success: boolean; message: string; data: { account_id: number } };
}

export async function sendCode(id: number) {
  const res = await api.post(`/api/accounts/${id}/send-code`);
  return res.data.data;
}

export async function verifyCode(id: number, code: string, password?: string) {
  const res = await api.post(`/api/accounts/${id}/verify-code`, { code, password });
  return res.data.data;
}

export async function checkStatus(id: number) {
  const res = await api.post(`/api/accounts/${id}/check-status`);
  return res.data.data;
}

export async function logoutAccount(id: number) {
  const res = await api.post(`/api/accounts/${id}/logout`);
  return res.data.data;
}

export async function clearAccountRisk(id: number) {
  const res = await api.post(`/api/accounts/${id}/clear-risk`);
  return res.data;
}
