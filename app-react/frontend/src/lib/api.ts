export interface Source {
  source_name: string;
  file_format: string;
  target_table_prefix: string;
  primary_keys: string;
  is_active: boolean;
  owner_team: string;
  sla_hours: number;
}

export interface SourceInput {
  source_name: string;
  source_path: string;
  file_format: string;
  target_table_prefix?: string;
  primary_keys?: string;
  partition_columns?: string;
  quality_rules_json?: string;
  silver_transforms_json?: string;
  owner_team?: string;
  sla_hours?: number;
}

export interface SourceUpdateInput {
  is_active?: boolean;
  owner_team?: string;
  sla_hours?: number;
  quality_rules_json?: string;
  silver_transforms_json?: string;
}

export interface CreateResult {
  success: boolean;
  message: string;
  sql: string;
}

export interface TableStats {
  layer: string;
  table_name: string;
  row_count: number;
  exists: boolean;
}

export interface PipelineStatus {
  state: string;
  last_run_time: string;
  message: string;
  job_name: string;
  job_url: string;
  run_url: string;
}

export interface PreviewData {
  columns: string[];
  rows: string[][];
  table_name: string;
  layer: string;
}

export interface AppConfig {
  catalog: string;
  schema: string;
  config_table: string;
  job_id: string;
  host: string;
  config_table_url: string;
}

const BASE = "/api";

async function request<T>(url: string, init?: RequestInit): Promise<T> {
  const res = await fetch(`${BASE}${url}`, {
    ...init,
    headers: { "Content-Type": "application/json", ...init?.headers },
  });
  if (!res.ok) {
    const body = await res.json().catch(() => ({ detail: res.statusText }));
    throw new Error(body.detail || res.statusText);
  }
  return res.json();
}

export const api = {
  listSources: () => request<Source[]>("/sources"),
  previewSource: (data: SourceInput) =>
    request<CreateResult>("/sources/preview", {
      method: "POST",
      body: JSON.stringify(data),
    }),
  createSource: (data: SourceInput) =>
    request<CreateResult>("/sources", {
      method: "POST",
      body: JSON.stringify(data),
    }),
  updateSource: (name: string, data: SourceUpdateInput) =>
    request<{ success: boolean; message: string }>(`/sources/${name}`, {
      method: "PUT",
      body: JSON.stringify(data),
    }),
  deactivateSource: (name: string) =>
    request<{ success: boolean; message: string }>(`/sources/${name}`, {
      method: "DELETE",
    }),
  deletePipeline: (name: string) =>
    request<{ success: boolean; message: string }>(`/sources/${name}/delete`, {
      method: "POST",
    }),
  getTableStats: (name: string) => request<TableStats[]>(`/sources/${name}/tables`),
  getPreview: (name: string, layer: string) =>
    request<PreviewData>(`/sources/${name}/preview/${layer}`),
  getPipelineStatus: () => request<PipelineStatus>("/pipeline/status"),
  triggerPipeline: () =>
    request<{ success: boolean; message: string; run_id: number }>("/pipeline/trigger", {
      method: "POST",
    }),
  getConfig: () => request<AppConfig>("/config"),
};
