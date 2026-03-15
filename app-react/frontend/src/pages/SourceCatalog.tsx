import { useCallback, useEffect, useState } from "react";
import { api } from "../lib/api";
import type { Source, TableStats, PipelineStatus, PreviewData, AppConfig } from "../lib/api";

const FORMAT_COLORS: Record<string, string> = {
  csv: "bg-blue-100 text-blue-800",
  json: "bg-amber-100 text-amber-800",
  parquet: "bg-purple-100 text-purple-800",
};

function PipelineBar() {
  const [status, setStatus] = useState<PipelineStatus | null>(null);
  const [triggering, setTriggering] = useState(false);
  const [msg, setMsg] = useState<string | null>(null);

  const loadStatus = useCallback(async () => {
    try {
      setStatus(await api.getPipelineStatus());
    } catch {
      /* ignore */
    }
  }, []);

  useEffect(() => {
    loadStatus();
  }, [loadStatus]);

  const trigger = async () => {
    setTriggering(true);
    setMsg(null);
    try {
      const r = await api.triggerPipeline();
      setMsg(r.message);
      setTimeout(loadStatus, 3000);
    } catch (e: any) {
      setMsg(`Error: ${e.message}`);
    } finally {
      setTriggering(false);
    }
  };

  const stateColor: Record<string, string> = {
    SUCCESS: "bg-green-100 text-green-800",
    TERMINATED: "bg-green-100 text-green-800",
    RUNNING: "bg-blue-100 text-blue-800",
    PENDING: "bg-amber-100 text-amber-800",
    INTERNAL_ERROR: "bg-red-100 text-red-800",
    FAILED: "bg-red-100 text-red-800",
    ERROR: "bg-red-100 text-red-800",
  };

  return (
    <div className="rounded-xl border border-gray-200 bg-white p-4 mb-6 flex items-center justify-between shadow-sm">
      <div className="flex items-center gap-4">
        <div className="flex items-center gap-2">
          {status?.job_url ? (
            <a
              href={status.job_url}
              target="_blank"
              rel="noopener noreferrer"
              className="text-sm font-semibold text-blue-600 hover:underline"
            >
              {status.job_name || "SDP Pipeline"}
            </a>
          ) : (
            <span className="text-sm font-semibold text-gray-700">SDP Pipeline</span>
          )}
          {status && (
            <span
              className={`inline-flex items-center rounded-full px-2.5 py-0.5 text-xs font-medium ${stateColor[status.state] || "bg-gray-100 text-gray-700"}`}
            >
              {status.state}
            </span>
          )}
        </div>
        <div className="flex items-center gap-2">
          {status?.last_run_time && (
            <span className="text-xs text-gray-400">
              Last run: {new Date(status.last_run_time).toLocaleString()}
            </span>
          )}
          {status?.run_url && (
            <a
              href={status.run_url}
              target="_blank"
              rel="noopener noreferrer"
              className="text-xs text-blue-500 hover:underline"
            >
              View run
            </a>
          )}
        </div>
      </div>
      <div className="flex items-center gap-3">
        {msg && <span className="text-xs text-green-700">{msg}</span>}
        <button
          onClick={trigger}
          disabled={triggering}
          className="inline-flex items-center gap-2 rounded-lg bg-green-600 px-4 py-2 text-sm font-medium text-white hover:bg-green-500 disabled:opacity-50 transition-colors"
        >
          {triggering ? (
            <svg className="animate-spin h-4 w-4" viewBox="0 0 24 24">
              <circle className="opacity-25" cx="12" cy="12" r="10" stroke="currentColor" strokeWidth="4" fill="none" />
              <path className="opacity-75" fill="currentColor" d="M4 12a8 8 0 018-8V0C5.373 0 0 5.373 0 12h4z" />
            </svg>
          ) : (
            <svg className="h-4 w-4" fill="none" viewBox="0 0 24 24" strokeWidth="2" stroke="currentColor">
              <path strokeLinecap="round" strokeLinejoin="round" d="M5.25 5.653c0-.856.917-1.398 1.667-.986l11.54 6.347a1.125 1.125 0 0 1 0 1.972l-11.54 6.347a1.125 1.125 0 0 1-1.667-.986V5.653Z" />
            </svg>
          )}
          Trigger Pipeline
        </button>
        <button
          onClick={loadStatus}
          className="rounded-lg border border-gray-300 px-3 py-2 text-sm text-gray-600 hover:bg-gray-50 transition-colors"
        >
          Refresh Status
        </button>
      </div>
    </div>
  );
}

function SourceDetail({ source, onUpdate }: { source: Source; onUpdate: () => void }) {
  const [tables, setTables] = useState<TableStats[] | null>(null);
  const [preview, setPreview] = useState<PreviewData | null>(null);
  const [previewLayer, setPreviewLayer] = useState<string | null>(null);
  const [loading, setLoading] = useState(false);
  const [actionMsg, setActionMsg] = useState<string | null>(null);

  useEffect(() => {
    setLoading(true);
    api
      .getTableStats(source.source_name)
      .then(setTables)
      .catch(() => setTables([]))
      .finally(() => setLoading(false));
  }, [source.source_name]);

  const loadPreview = async (layer: string) => {
    if (previewLayer === layer) {
      setPreview(null);
      setPreviewLayer(null);
      return;
    }
    try {
      const d = await api.getPreview(source.source_name, layer);
      setPreview(d);
      setPreviewLayer(layer);
    } catch (e: any) {
      setPreview(null);
      setPreviewLayer(null);
      setActionMsg(`Preview error: ${e.message}`);
    }
  };

  const toggleActive = async () => {
    try {
      await api.updateSource(source.source_name, { is_active: !source.is_active });
      onUpdate();
    } catch (e: any) {
      setActionMsg(`Error: ${e.message}`);
    }
  };

  const [confirmDelete, setConfirmDelete] = useState(false);
  const deletePipeline = async () => {
    try {
      const res = await api.deletePipeline(source.source_name);
      setActionMsg(res.message);
      onUpdate();
    } catch (e: any) {
      setActionMsg(`Error: ${e.message}`);
    }
    setConfirmDelete(false);
  };

  const layerColor: Record<string, string> = {
    bronze: "bg-amber-600",
    silver: "bg-gray-400",
    gold: "bg-yellow-500",
  };

  return (
    <tr>
      <td colSpan={7} className="px-4 py-4 bg-gray-50">
        <div className="space-y-4">
          {/* Table stats */}
          <div>
            <h4 className="text-xs font-semibold text-gray-500 uppercase tracking-wider mb-2">
              Tables
            </h4>
            {loading ? (
              <p className="text-sm text-gray-400">Loading…</p>
            ) : (
              <div className="grid grid-cols-3 gap-3">
                {(tables || []).map((t) => (
                  <button
                    key={t.layer}
                    onClick={() => t.exists && loadPreview(t.layer)}
                    className={`rounded-lg border p-3 text-left transition-colors ${
                      previewLayer === t.layer
                        ? "border-blue-400 bg-blue-50"
                        : t.exists
                          ? "border-gray-200 bg-white hover:border-gray-300 cursor-pointer"
                          : "border-gray-100 bg-gray-50 opacity-50 cursor-default"
                    }`}
                  >
                    <div className="flex items-center gap-2 mb-1">
                      <span className={`h-2 w-2 rounded-full ${layerColor[t.layer]}`} />
                      <span className="text-sm font-medium text-gray-900 capitalize">
                        {t.layer}
                      </span>
                    </div>
                    <p className="text-lg font-bold text-gray-900">
                      {t.exists ? t.row_count.toLocaleString() : "—"}
                    </p>
                    <p className="text-xs text-gray-400 truncate">{t.table_name.split(".").pop()}</p>
                    {t.exists && (
                      <p className="text-xs text-blue-500 mt-1">
                        {previewLayer === t.layer ? "Hide preview" : "Click for preview"}
                      </p>
                    )}
                  </button>
                ))}
              </div>
            )}
          </div>

          {/* Data preview */}
          {preview && (
            <div className="rounded-lg border border-gray-200 overflow-hidden">
              <div className="bg-gray-800 px-4 py-2 flex items-center justify-between">
                <span className="text-xs font-medium text-gray-300">
                  {preview.table_name} · {preview.rows.length} rows
                </span>
                <button
                  onClick={() => {
                    setPreview(null);
                    setPreviewLayer(null);
                  }}
                  className="text-xs text-gray-400 hover:text-white"
                >
                  Close
                </button>
              </div>
              <div className="overflow-x-auto max-h-64">
                <table className="min-w-full text-xs">
                  <thead className="bg-gray-100 sticky top-0">
                    <tr>
                      {preview.columns.map((c) => (
                        <th key={c} className="px-3 py-2 text-left font-medium text-gray-600">
                          {c}
                        </th>
                      ))}
                    </tr>
                  </thead>
                  <tbody className="bg-white divide-y divide-gray-100">
                    {preview.rows.map((row, i) => (
                      <tr key={i} className="hover:bg-gray-50">
                        {row.map((cell, j) => (
                          <td key={j} className="px-3 py-1.5 text-gray-700 whitespace-nowrap max-w-48 truncate">
                            {cell ?? "NULL"}
                          </td>
                        ))}
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </div>
          )}

          {/* Actions */}
          <div className="flex items-center gap-3 pt-2 border-t border-gray-200">
            <div className="relative group">
              <button
                onClick={toggleActive}
                className={`rounded-lg px-3 py-1.5 text-xs font-medium transition-colors ${
                  source.is_active
                    ? "bg-amber-50 text-amber-700 hover:bg-amber-100 border border-amber-200"
                    : "bg-green-50 text-green-700 hover:bg-green-100 border border-green-200"
                }`}
              >
                {source.is_active ? "Pause Source" : "Reactivate Source"}
              </button>
              <div className="absolute bottom-full left-0 mb-2 hidden group-hover:block w-56 z-10">
                <div className="rounded-lg bg-gray-900 text-white text-xs p-2.5 shadow-lg">
                  {source.is_active
                    ? "Temporarily stops ingestion. Tables and config are preserved — reactivate anytime."
                    : "Resumes ingestion. The pipeline will include this source again on the next run."}
                  <div className="absolute top-full left-4 border-4 border-transparent border-t-gray-900" />
                </div>
              </div>
            </div>
            {!confirmDelete ? (
              <div className="relative group">
                <button
                  onClick={() => setConfirmDelete(true)}
                  className="rounded-lg px-3 py-1.5 text-xs font-medium text-red-700 hover:bg-red-100 border border-red-300 bg-red-50 transition-colors"
                >
                  Delete Pipeline
                </button>
                <div className="absolute bottom-full left-0 mb-2 hidden group-hover:block w-56 z-10">
                  <div className="rounded-lg bg-gray-900 text-white text-xs p-2.5 shadow-lg">
                    Permanently removes this source: drops the bronze, silver, and gold tables from Unity Catalog and deletes the config row. This cannot be undone.
                    <div className="absolute top-full left-4 border-4 border-transparent border-t-gray-900" />
                  </div>
                </div>
              </div>
            ) : (
              <span className="flex items-center gap-2">
                <span className="text-xs text-red-600 font-medium">Drop all tables and remove config?</span>
                <button
                  onClick={deletePipeline}
                  className="rounded-lg px-3 py-1.5 text-xs font-bold text-white bg-red-600 hover:bg-red-700 transition-colors"
                >
                  Yes, Delete
                </button>
                <button
                  onClick={() => setConfirmDelete(false)}
                  className="rounded-lg px-3 py-1.5 text-xs font-medium text-gray-600 hover:bg-gray-100 border border-gray-200 transition-colors"
                >
                  Cancel
                </button>
              </span>
            )}
            {actionMsg && <span className="text-xs text-gray-500">{actionMsg}</span>}
          </div>
        </div>
      </td>
    </tr>
  );
}

export default function SourceCatalog() {
  const [sources, setSources] = useState<Source[]>([]);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [expanded, setExpanded] = useState<string | null>(null);
  const [appConfig, setAppConfig] = useState<AppConfig | null>(null);

  const load = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      setSources(await api.listSources());
    } catch (e: any) {
      setError(e.message);
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    load();
    api.getConfig().then(setAppConfig).catch(() => {});
  }, [load]);

  return (
    <div>
      <div className="flex items-center justify-between mb-6">
        <div>
          <h1 className="text-2xl font-bold text-gray-900">Source Catalog</h1>
          <div className="flex items-center gap-3 mt-1">
            <p className="text-sm text-gray-500">
              All configured data sources — click a row to see tables, preview data, and manage
            </p>
            {appConfig?.config_table_url && (
              <a
                href={appConfig.config_table_url}
                target="_blank"
                rel="noopener noreferrer"
                className="inline-flex items-center gap-1 rounded-md bg-gray-100 px-2.5 py-1 text-xs font-medium text-gray-700 hover:bg-gray-200 transition-colors shrink-0"
              >
                <svg className="h-3.5 w-3.5" fill="none" viewBox="0 0 24 24" strokeWidth="2" stroke="currentColor">
                  <path strokeLinecap="round" strokeLinejoin="round" d="M13.5 6H5.25A2.25 2.25 0 0 0 3 8.25v10.5A2.25 2.25 0 0 0 5.25 21h10.5A2.25 2.25 0 0 0 18 18.75V10.5m-10.5 6L21 3m0 0h-5.25M21 3v5.25" />
                </svg>
                View Config Table
              </a>
            )}
          </div>
        </div>
        <button
          onClick={load}
          disabled={loading}
          className="inline-flex items-center gap-2 rounded-lg bg-gray-900 px-4 py-2 text-sm font-medium text-white hover:bg-gray-700 disabled:opacity-50 transition-colors"
        >
          {loading ? (
            <svg className="animate-spin h-4 w-4" viewBox="0 0 24 24">
              <circle className="opacity-25" cx="12" cy="12" r="10" stroke="currentColor" strokeWidth="4" fill="none" />
              <path className="opacity-75" fill="currentColor" d="M4 12a8 8 0 018-8V0C5.373 0 0 5.373 0 12h4z" />
            </svg>
          ) : (
            <svg className="h-4 w-4" fill="none" viewBox="0 0 24 24" strokeWidth="2" stroke="currentColor">
              <path strokeLinecap="round" strokeLinejoin="round" d="M16.023 9.348h4.992v-.001M2.985 19.644v-4.992m0 0h4.992m-4.993 0 3.181 3.183a8.25 8.25 0 0 0 13.803-3.7M4.031 9.865a8.25 8.25 0 0 1 13.803-3.7l3.181 3.182" />
            </svg>
          )}
          Refresh
        </button>
      </div>

      <PipelineBar />

      <div className="rounded-lg bg-blue-50 border border-blue-200 px-4 py-3 mb-4 flex items-start gap-2">
        <svg className="h-4 w-4 text-blue-500 mt-0.5 shrink-0" fill="none" viewBox="0 0 24 24" strokeWidth="2" stroke="currentColor">
          <path strokeLinecap="round" strokeLinejoin="round" d="M12 6v6h4.5m4.5 0a9 9 0 1 1-18 0 9 9 0 0 1 18 0Z" />
        </svg>
        <p className="text-xs text-blue-700">
          <span className="font-semibold">SLA = refresh frequency.</span>{" "}
          Each source declares a freshness SLA in hours. When the pipeline runs, it checks
          each source's last ingestion time — if the data is still within the SLA window, that
          source is <span className="font-medium">skipped</span>. Only stale sources are re-ingested,
          saving compute and respecting each team's declared data freshness requirement.
        </p>
      </div>

      {error && (
        <div className="rounded-lg bg-red-50 border border-red-200 p-4 mb-4">
          <p className="text-sm text-red-700">{error}</p>
        </div>
      )}

      <div className="overflow-hidden rounded-xl border border-gray-200 bg-white shadow-sm">
        <table className="min-w-full divide-y divide-gray-200">
          <thead className="bg-gray-50">
            <tr>
              {["Source Name", "Format", "Table Prefix", "Primary Keys", "Status", "Owner", "SLA"].map(
                (h) => (
                  <th
                    key={h}
                    className="px-4 py-3 text-left text-xs font-semibold text-gray-600 uppercase tracking-wider"
                  >
                    {h}
                  </th>
                )
              )}
            </tr>
          </thead>
          <tbody className="divide-y divide-gray-100">
            {loading && sources.length === 0 ? (
              <tr>
                <td colSpan={7} className="px-4 py-12 text-center text-sm text-gray-400">
                  Loading sources…
                </td>
              </tr>
            ) : sources.length === 0 ? (
              <tr>
                <td colSpan={7} className="px-4 py-12 text-center text-sm text-gray-400">
                  No sources configured yet.
                </td>
              </tr>
            ) : (
              sources.map((s) => (
                <>
                  <tr
                    key={s.source_name}
                    onClick={() => setExpanded(expanded === s.source_name ? null : s.source_name)}
                    className={`cursor-pointer transition-colors ${
                      expanded === s.source_name ? "bg-blue-50" : "hover:bg-gray-50"
                    }`}
                  >
                    <td className="px-4 py-3 text-sm font-medium text-gray-900">
                      <div className="flex items-center gap-2">
                        <svg
                          className={`h-3 w-3 text-gray-400 transition-transform ${expanded === s.source_name ? "rotate-90" : ""}`}
                          fill="currentColor"
                          viewBox="0 0 20 20"
                        >
                          <path
                            fillRule="evenodd"
                            d="M7.21 14.77a.75.75 0 01.02-1.06L11.168 10 7.23 6.29a.75.75 0 111.04-1.08l4.5 4.25a.75.75 0 010 1.08l-4.5 4.25a.75.75 0 01-1.06-.02z"
                            clipRule="evenodd"
                          />
                        </svg>
                        {s.source_name}
                      </div>
                    </td>
                    <td className="px-4 py-3 text-sm">
                      <span
                        className={`inline-flex items-center rounded-full px-2.5 py-0.5 text-xs font-medium ${FORMAT_COLORS[s.file_format] || "bg-gray-100 text-gray-800"}`}
                      >
                        {s.file_format}
                      </span>
                    </td>
                    <td className="px-4 py-3 text-sm text-gray-700">{s.target_table_prefix}</td>
                    <td className="px-4 py-3 text-sm text-gray-500 font-mono">{s.primary_keys || "—"}</td>
                    <td className="px-4 py-3 text-sm">
                      {s.is_active ? (
                        <span className="inline-flex items-center gap-1 rounded-full bg-green-100 px-2.5 py-0.5 text-xs font-medium text-green-800">
                          <span className="h-1.5 w-1.5 rounded-full bg-green-500" />
                          Active
                        </span>
                      ) : (
                        <span className="inline-flex items-center gap-1 rounded-full bg-gray-100 px-2.5 py-0.5 text-xs font-medium text-gray-600">
                          <span className="h-1.5 w-1.5 rounded-full bg-gray-400" />
                          Inactive
                        </span>
                      )}
                    </td>
                    <td className="px-4 py-3 text-sm text-gray-700">{s.owner_team}</td>
                    <td className="px-4 py-3 text-sm text-gray-700">{s.sla_hours}h</td>
                  </tr>
                  {expanded === s.source_name && (
                    <SourceDetail key={`${s.source_name}-detail`} source={s} onUpdate={load} />
                  )}
                </>
              ))
            )}
          </tbody>
        </table>
      </div>

      <p className="mt-4 text-xs text-gray-400">
        {sources.length} source{sources.length !== 1 && "s"} configured ·
        Click a row to see bronze/silver/gold tables and preview data
      </p>
    </div>
  );
}
