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

export interface TelegramDialogItem {
  chat_id: number;
  title: string;
  username?: string | null;
  chat_type: "group" | "supergroup" | "channel" | string;
  is_forum: boolean;
  can_send_hint: boolean;
  already_imported: boolean;
  existing_group_id?: number | null;
  existing_group_name?: string | null;
}

export interface TelegramDialogsResponse {
  account_id: number;
  items: TelegramDialogItem[];
  total: number;
  truncated: boolean;
}

export interface GroupImportItem {
  chat_id: number;
  name: string;
  username?: string | null;
  invite_link?: string | null;
}

export interface GroupBatchImportResponse {
  created: Group[];
  created_count: number;
  skipped_count: number;
  skipped_chat_ids: number[];
}

export async function fetchGroups(
  skip = 0,
  limit = 20,
  extra?: { q?: string; is_active?: boolean }
): Promise<{ items: Group[]; total: number }> {
  const params: Record<string, unknown> = { skip, limit };
  if (extra?.q && extra.q.trim()) {
    params.q = extra.q.trim();
  }
  if (typeof extra?.is_active === "boolean") {
    params.is_active = extra.is_active;
  }
  const res = await api.get("/api/groups", { params });
  return res.data.data;
}

/**
 * R05 / R-06：Fail-Closed 全量分页加载全部群组，突破单页 100/200 截断，
 * 并在分页期间检测到总数漂移、重复 ID 或不完整响应时立即抛错提示重试。
 */
export async function fetchAllGroups(): Promise<Group[]> {
  const pageSize = 200;
  const maxPages = 100;
  const seen = new Map<number, Group>();
  let skip = 0;
  let expectedTotal: number | null = null;

  for (let page = 0; page < maxPages; page++) {
    const res = await fetchGroups(skip, pageSize);
    const items = res.items ?? [];
    const total = Number(res.total ?? 0);

    if (!Number.isInteger(total) || total < 0) {
      throw new Error("群组列表总数异常，请点击重试");
    }
    if (expectedTotal === null) {
      expectedTotal = total;
    } else if (total !== expectedTotal) {
      throw new Error(
        `群组列表在加载期间发生变更（总数由 ${expectedTotal} 变为 ${total}），请点击重试`
      );
    }

    for (const grp of items) {
      if (seen.has(grp.id)) {
        throw new Error(
          `群组列表分页加载出现重复项 (#${grp.id})，列表可能刚发生变动，请点击重试`
        );
      }
      seen.set(grp.id, grp);
    }

    if (seen.size === expectedTotal) {
      return Array.from(seen.values());
    }
    if (seen.size > expectedTotal) {
      throw new Error(
        `群组列表已加载条数与总数不一致（${seen.size} / ${expectedTotal}），请点击重试`
      );
    }
    if (items.length === 0) {
      throw new Error(
        `群组列表加载不完整（已加载 ${seen.size} / ${expectedTotal} 条），请点击重试`
      );
    }
    skip += items.length;
  }

  throw new Error(
    `群组数量超过单次加载上限（已加载 ${seen.size} / ${expectedTotal ?? "?"} 条），请重试`
  );
}

export async function createGroup(data: Record<string, unknown>) {
  const res = await api.post("/api/groups", data);
  return res.data.data as Group;
}

export async function updateGroup(id: number, data: Record<string, unknown>) {
  const res = await api.put(`/api/groups/${id}`, data);
  return res.data.data as Group;
}

export async function deleteGroup(id: number) {
  const res = await api.delete(`/api/groups/${id}`);
  return res.data;
}

export async function validateGroup(id: number, account_id: number) {
  const res = await api.post(`/api/groups/${id}/validate`, { account_id });
  return res.data.data as GroupValidateResult;
}

export async function fetchTelegramDialogs(account_id: number, limit = 200) {
  const res = await api.post("/api/groups/telegram-dialogs", { account_id, limit });
  return res.data.data as TelegramDialogsResponse;
}

export async function batchImportGroups(items: GroupImportItem[]) {
  const res = await api.post("/api/groups/batch-import", { items });
  return res.data.data as GroupBatchImportResponse;
}
