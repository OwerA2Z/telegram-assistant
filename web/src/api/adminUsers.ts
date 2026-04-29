import api from "./client";

export interface AdminUser {
  id: number;
  username: string;
  is_active: boolean;
  last_login_at?: string;
  created_at?: string;
  updated_at?: string;
}

export async function fetchAdminUsers(skip = 0, limit = 20) {
  const res = await api.get("/api/admin-users", { params: { skip, limit } });
  return res.data.data;
}

export async function createAdminUser(data: { username: string; password: string }) {
  const res = await api.post("/api/admin-users", data);
  return res.data.data as AdminUser;
}

export async function updateAdminUserPassword(id: number, password: string) {
  const res = await api.put(`/api/admin-users/${id}/password`, { password });
  return res.data.data as AdminUser;
}

export async function updateAdminUserStatus(id: number, is_active: boolean) {
  const res = await api.put(`/api/admin-users/${id}/status`, { is_active });
  return res.data.data as AdminUser;
}
