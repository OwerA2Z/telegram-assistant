import api from "./client";
import type { PlaybookStep } from "./playbooks";

export type OutputTemplateType = "pre_send_warmup" | "step_snippet";
export type OutputTemplateMountPoint =
  | "before_first_send"
  | "before_steps"
  | "after_steps";

export interface OutputTemplateReferenceItem {
  id: number;
  code: string;
  name: string;
}

export interface OutputTemplateConfig {
  pre_send_command?: string;
  pre_send_delay_seconds?: number;
  steps?: PlaybookStep[];
}

export interface OutputTemplate {
  id: number;
  code: string;
  name: string;
  description: string;
  template_type: OutputTemplateType;
  default_mount_point: OutputTemplateMountPoint;
  config: OutputTemplateConfig;
  is_preset: boolean;
  is_active: boolean;
  referencing_playbook_count: number;
  referencing_playbooks: OutputTemplateReferenceItem[];
  created_at?: string | null;
  updated_at?: string | null;
}

export interface PlaybookOutputTemplateMount {
  template_id: number;
  mount_point: OutputTemplateMountPoint;
  enabled: boolean;
}

export interface PlaybookOutputTemplateMountOut extends PlaybookOutputTemplateMount {
  template_code?: string | null;
  template_name?: string | null;
  template_type?: OutputTemplateType | null;
  template_active?: boolean | null;
}

export async function fetchOutputTemplates() {
  const res = await api.get("/api/output-templates");
  return res.data.data as { items: OutputTemplate[]; total: number };
}

export async function createOutputTemplate(payload: {
  code: string;
  name: string;
  description?: string;
  template_type: OutputTemplateType;
  default_mount_point: OutputTemplateMountPoint;
  config: OutputTemplateConfig;
  is_active?: boolean;
}) {
  const res = await api.post("/api/output-templates", payload);
  return res.data.data as OutputTemplate;
}

export async function updateOutputTemplate(
  id: number,
  payload: Partial<{
    code: string;
    name: string;
    description: string;
    template_type: OutputTemplateType;
    default_mount_point: OutputTemplateMountPoint;
    config: OutputTemplateConfig;
    is_active: boolean;
  }>
) {
  const res = await api.put(`/api/output-templates/${id}`, payload);
  return res.data.data as OutputTemplate;
}

export async function deleteOutputTemplate(id: number) {
  const res = await api.delete(`/api/output-templates/${id}`);
  return res.data;
}

export async function restorePresetOutputTemplates() {
  const res = await api.post("/api/output-templates/restore-presets");
  return res.data.data as {
    restored: OutputTemplate[];
    restored_count: number;
    skipped_codes: string[];
  };
}
