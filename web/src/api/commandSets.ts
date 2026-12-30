import api from "./client";

export type CommandSetConflictMode = "preserve" | "skip" | "overwrite";

export interface CommandSetDiffItem {
  resource_type: "task" | "playbook";
  code: string;
  name: string;
  action: "create" | "update" | "skip";
  id?: number | null;
  preserved_fields?: string[];
}

export interface CommandSetImportResult {
  dry_run: boolean;
  conflict_mode: CommandSetConflictMode;
  pack_name: string;
  tasks_created: number;
  tasks_updated: number;
  tasks_skipped: number;
  playbooks_created: number;
  playbooks_updated: number;
  playbooks_skipped: number;
  items: CommandSetDiffItem[];
  warnings: string[];
}

export async function importCommandSet(
  bundle: Record<string, unknown>,
  dryRun = false,
  conflictMode: CommandSetConflictMode = "preserve",
) {
  // CR-05：dry_run 与 conflict_mode 固定在 Query，Body 直接透传原始 CommandSetBundleV1 JSON
  const res = await api.post("/api/command-sets/import", bundle, {
    params: { dry_run: dryRun, conflict_mode: conflictMode },
  });
  return res.data.data as CommandSetImportResult;
}

export async function exportCommandSet(packName = "exported-command-set") {
  const res = await api.get("/api/command-sets/export", {
    params: { pack_name: packName },
  });
  return res.data.data as Record<string, unknown>;
}
