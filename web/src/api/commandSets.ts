import api from "./client";

export interface CommandSetDiffItem {
  resource_type: "task" | "playbook";
  code: string;
  name: string;
  action: "create" | "update";
  id?: number | null;
}

export interface CommandSetImportResult {
  dry_run: boolean;
  pack_name: string;
  tasks_created: number;
  tasks_updated: number;
  playbooks_created: number;
  playbooks_updated: number;
  items: CommandSetDiffItem[];
  warnings: string[];
}

export async function importCommandSet(bundle: Record<string, unknown>, dryRun = false) {
  // CR-05：dry_run 固定在 Query，Body 直接透传原始 CommandSetBundleV1 JSON
  const res = await api.post("/api/command-sets/import", bundle, {
    params: { dry_run: dryRun },
  });
  return res.data.data as CommandSetImportResult;
}

export async function exportCommandSet(packName = "exported-command-set") {
  const res = await api.get("/api/command-sets/export", {
    params: { pack_name: packName },
  });
  return res.data.data as Record<string, unknown>;
}
