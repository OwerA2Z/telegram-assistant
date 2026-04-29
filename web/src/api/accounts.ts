import api from "./client";

export interface Account {
  id: number;
  account_type: string;
  name: string;
  phone?: string;
  api_id: number;
  api_hash_configured: boolean;
  bot_token_configured: boolean;
  status: string;
  is_active: boolean;
  created_at?: string;
  updated_at?: string;
}

export interface AccountSecretAuditLog {
  id: number;
  account_id: number;
  account_name: string;
  account_type: string;
  secret_type: string;
  updated_fields: string[];
  created_at?: string;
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

export async function updateAccountProfile(id: number, data: Record<string, unknown>) {
  const res = await api.put(`/api/accounts/${id}/profile`, data);
  return res.data.data;
}

export async function updateAccountSecrets(id: number, data: Record<string, unknown>) {
  const res = await api.put(`/api/accounts/${id}/secrets`, data);
  return res.data.data;
}

export async function deleteAccount(id: number) {
  const res = await api.delete(`/api/accounts/${id}`);
  return res.data;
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

export async function fetchAccountSecretAuditLogs(skip = 0, limit = 20, accountId?: number) {
  const res = await api.get("/api/accounts/secret-audit-logs", {
    params: {
      skip,
      limit,
      account_id: accountId,
    },
  });
  return res.data.data;
}
