import { useEffect, useState } from "react";
import { api } from "../lib/api";
import type { AppConfig, SourceInput } from "../lib/api";

const EMPTY_FORM: SourceInput = {
  source_name: "",
  source_path: "",
  file_format: "csv",
  target_table_prefix: "",
  primary_keys: "",
  partition_columns: "",
  quality_rules_json: "{}",
  silver_transforms_json:
    '{"trim_columns":[],"uppercase_columns":[],"add_columns":{}}',
  owner_team: "Data Engineering",
  sla_hours: 24,
};

const EXAMPLES: { label: string; data: SourceInput }[] = [
  {
    label: "Supply Chain Shipments (CSV)",
    data: {
      source_name: "supply_chain_shipments",
      source_path:
        "/Volumes/sean_zhang_catalog/sdp_ingestion/landing_zone/supply_chain_shipments",
      file_format: "csv",
      target_table_prefix: "sc_shipments",
      primary_keys: "shipment_id",
      partition_columns: "destination_region",
      quality_rules_json: JSON.stringify(
        {
          valid_shipment_id: "shipment_id IS NOT NULL",
          valid_product: "product_name IS NOT NULL",
          valid_quantity: "quantity_units > 0",
        },
        null,
        2
      ),
      silver_transforms_json: JSON.stringify(
        {
          trim_columns: ["product_name", "origin_site", "carrier", "status"],
          uppercase_columns: ["status", "destination_region"],
          add_columns: {
            is_delayed:
              "CASE WHEN status = 'Delayed' OR (actual_delivery_days IS NOT NULL AND actual_delivery_days > expected_delivery_days) THEN true ELSE false END",
            is_cold_chain:
              "CASE WHEN temperature_condition LIKE '%2-8C%' THEN true ELSE false END",
          },
        },
        null,
        2
      ),
      owner_team: "Supply Chain Analytics",
      sla_hours: 8,
    },
  },
  {
    label: "Equipment Sensors (Parquet)",
    data: {
      source_name: "equipment_sensors",
      source_path:
        "/Volumes/sean_zhang_catalog/sdp_ingestion/landing_zone/equipment_sensors",
      file_format: "parquet",
      target_table_prefix: "equip_sensors",
      primary_keys: "sensor_reading_id",
      partition_columns: "reading_date",
      quality_rules_json: JSON.stringify(
        {
          valid_sensor_id: "sensor_id IS NOT NULL",
          valid_temperature: "temperature BETWEEN -50 AND 200",
          valid_pressure: "pressure > 0",
        },
        null,
        2
      ),
      silver_transforms_json: JSON.stringify(
        {
          trim_columns: ["equipment_name", "facility_name"],
          uppercase_columns: ["facility_code"],
          add_columns: {
            is_anomaly:
              "CASE WHEN temperature > 150 OR pressure > 500 THEN true ELSE false END",
            maintenance_flag:
              "CASE WHEN vibration_level > 8.0 THEN 'URGENT' WHEN vibration_level > 5.0 THEN 'SCHEDULED' ELSE 'OK' END",
          },
        },
        null,
        2
      ),
      owner_team: "Manufacturing Engineering",
      sla_hours: 4,
    },
  },
];

export default function OnboardSource() {
  const [form, setForm] = useState<SourceInput>({ ...EMPTY_FORM });
  const [sql, setSql] = useState("");
  const [message, setMessage] = useState<{
    text: string;
    type: "success" | "error" | "info";
  } | null>(null);
  const [loading, setLoading] = useState(false);
  const [config, setConfig] = useState<AppConfig | null>(null);
  const [showTemplate, setShowTemplate] = useState(false);

  useEffect(() => {
    api.getConfig().then(setConfig).catch(() => {});
  }, []);

  const set =
    (field: keyof SourceInput) =>
    (
      e: React.ChangeEvent<
        HTMLInputElement | HTMLTextAreaElement | HTMLSelectElement
      >
    ) =>
      setForm((f) => ({ ...f, [field]: e.target.value }));

  const loadExample = (ex: (typeof EXAMPLES)[0]) => {
    setForm({ ...ex.data });
    setSql("");
    setMessage({
      text: `Loaded example: ${ex.label}. Review the fields, then Preview SQL or Execute.`,
      type: "info",
    });
  };

  const handlePreview = async () => {
    setLoading(true);
    setMessage(null);
    try {
      const result = await api.previewSource(form);
      setSql(result.sql);
      setMessage({ text: "SQL preview generated.", type: "info" });
    } catch (e: any) {
      setMessage({ text: e.message, type: "error" });
    } finally {
      setLoading(false);
    }
  };

  const handleExecute = async () => {
    setLoading(true);
    setMessage(null);
    try {
      const result = await api.createSource(form);
      setSql(result.sql);
      setMessage({ text: result.message, type: "success" });
    } catch (e: any) {
      setMessage({ text: e.message, type: "error" });
    } finally {
      setLoading(false);
    }
  };

  const handleReset = () => {
    setForm({ ...EMPTY_FORM });
    setSql("");
    setMessage(null);
  };

  const inputCls =
    "block w-full rounded-lg border border-gray-300 bg-white px-3 py-2 text-sm text-gray-900 placeholder-gray-400 focus:border-blue-500 focus:ring-2 focus:ring-blue-500/20 focus:outline-none transition-colors";
  const labelCls = "block text-sm font-medium text-gray-700 mb-1";

  return (
    <div className="max-w-5xl">
      <div className="flex items-start justify-between mb-6">
        <div>
          <h1 className="text-2xl font-bold text-gray-900">
            Onboard New Source
          </h1>
          <p className="text-sm text-gray-500 mt-1">
            Fill in the form below to register a new data source. The SDP
            pipeline picks it up automatically — no code changes required.
          </p>
        </div>
      </div>

      {/* Example buttons */}
      <div className="mb-6 rounded-xl border border-blue-100 bg-blue-50 p-4">
        <p className="text-sm font-medium text-blue-900 mb-3">
          Not sure what to fill in? Load an example:
        </p>
        <div className="flex flex-wrap gap-2">
          {EXAMPLES.map((ex) => (
            <button
              key={ex.label}
              onClick={() => loadExample(ex)}
              className="inline-flex items-center gap-1.5 rounded-lg bg-white border border-blue-200 px-3 py-2 text-sm font-medium text-blue-700 hover:bg-blue-100 transition-colors shadow-sm"
            >
              <svg
                className="h-4 w-4"
                fill="none"
                viewBox="0 0 24 24"
                strokeWidth="2"
                stroke="currentColor"
              >
                <path
                  strokeLinecap="round"
                  strokeLinejoin="round"
                  d="M19.5 14.25v-2.625a3.375 3.375 0 0 0-3.375-3.375h-1.5A1.125 1.125 0 0 1 13.5 7.125v-1.5a3.375 3.375 0 0 0-3.375-3.375H8.25m2.25 0H5.625c-.621 0-1.125.504-1.125 1.125v17.25c0 .621.504 1.125 1.125 1.125h12.75c.621 0 1.125-.504 1.125-1.125V11.25a9 9 0 0 0-9-9Z"
                />
              </svg>
              {ex.label}
            </button>
          ))}
        </div>
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
        {/* Left column — basic fields */}
        <div className="rounded-xl border border-gray-200 bg-white p-6 shadow-sm space-y-4">
          <h2 className="text-sm font-semibold text-gray-900 uppercase tracking-wide">
            Basic Configuration
          </h2>

          <div>
            <label className={labelCls}>
              Source Name <span className="text-red-500">*</span>
            </label>
            <input
              className={inputCls}
              placeholder="e.g. supply_chain_shipments"
              value={form.source_name}
              onChange={set("source_name")}
            />
            <p className="mt-1 text-xs text-gray-400">
              Unique identifier for this data source. Use snake_case (e.g. <span className="font-mono">equipment_sensors</span>). Must match across config and landing zone.
            </p>
          </div>

          <div>
            <label className={labelCls}>
              Source Path <span className="text-red-500">*</span>
            </label>
            <input
              className={inputCls}
              placeholder="e.g. /Volumes/sean_zhang_catalog/sdp_ingestion/landing_zone/my_source"
              value={form.source_path}
              onChange={set("source_path")}
            />
            <p className="mt-1 text-xs text-gray-400">
              Unity Catalog Volume path where raw files are dropped. Auto Loader watches this directory for new files.
            </p>
          </div>

          <div>
            <label className={labelCls}>File Format</label>
            <select
              className={inputCls}
              value={form.file_format}
              onChange={set("file_format")}
            >
              <option value="csv">CSV</option>
              <option value="json">JSON</option>
              <option value="parquet">Parquet</option>
            </select>
            <p className="mt-1 text-xs text-gray-400">
              Auto Loader uses this to parse files. CSV/JSON are schema-inferred; Parquet preserves native types.
            </p>
          </div>

          <div>
            <label className={labelCls}>Table Prefix</label>
            <input
              className={inputCls}
              placeholder="e.g. sc_shipments (defaults to source name)"
              value={form.target_table_prefix || ""}
              onChange={set("target_table_prefix")}
            />
            <p className="mt-1 text-xs text-gray-400">
              Names the output tables: <span className="font-medium">bronze_&lt;prefix&gt;</span>, <span className="font-medium">silver_&lt;prefix&gt;</span>, <span className="font-medium">gold_&lt;prefix&gt;_summary</span>. Keep it short.
            </p>
          </div>

          <div className="grid grid-cols-2 gap-4">
            <div>
              <label className={labelCls}>Primary Keys</label>
              <input
                className={inputCls}
                placeholder="e.g. shipment_id"
                value={form.primary_keys || ""}
                onChange={set("primary_keys")}
              />
              <p className="mt-1 text-xs text-gray-400">
                Metadata only — documents the natural key for this dataset. Used for lineage & future merge logic.
              </p>
            </div>
            <div>
              <label className={labelCls}>Partition Columns</label>
              <input
                className={inputCls}
                placeholder="e.g. reading_date"
                value={form.partition_columns || ""}
                onChange={set("partition_columns")}
              />
              <p className="mt-1 text-xs text-gray-400">
                Metadata only — documents the recommended partition column. Used for future optimization.
              </p>
            </div>
          </div>

          <div className="grid grid-cols-2 gap-4">
            <div>
              <label className={labelCls}>Owner Team</label>
              <input
                className={inputCls}
                placeholder="e.g. Supply Chain Analytics"
                value={form.owner_team || ""}
                onChange={set("owner_team")}
              />
              <p className="mt-1 text-xs text-gray-400">
                Team responsible for this data source. Shows up in the source catalog for accountability.
              </p>
            </div>
            <div>
              <label className={labelCls}>SLA (hours)</label>
              <input
                className={inputCls}
                type="number"
                min="1"
                max="720"
                value={form.sla_hours || 24}
                onChange={(e) =>
                  setForm((f) => ({
                    ...f,
                    sla_hours: parseInt(e.target.value) || 24,
                  }))
                }
              />
              <p className="mt-1 text-xs text-gray-400">
                Max freshness tolerance. The pipeline skips this source if data is already fresher than this threshold.
              </p>
            </div>
          </div>
        </div>

        {/* Right column — JSON config */}
        <div className="rounded-xl border border-gray-200 bg-white p-6 shadow-sm space-y-4">
          <h2 className="text-sm font-semibold text-gray-900 uppercase tracking-wide">
            Transformation Config
          </h2>

          <div className="rounded-lg bg-gray-50 border border-gray-200 p-3 text-xs text-gray-600 space-y-2">
            <button
              onClick={() => setShowTemplate(!showTemplate)}
              className="flex items-center gap-1.5 font-medium text-gray-700 hover:text-blue-600 transition-colors w-full text-left"
            >
              <svg className={`h-3.5 w-3.5 transition-transform ${showTemplate ? "rotate-90" : ""}`} fill="none" viewBox="0 0 24 24" strokeWidth="2.5" stroke="currentColor">
                <path strokeLinecap="round" strokeLinejoin="round" d="m8.25 4.5 7.5 7.5-7.5 7.5" />
              </svg>
              How the pipeline template works
            </button>
            <div className="space-y-1.5">
              <p><span className="font-semibold text-amber-700">Bronze</span> — Raw ingestion via Auto Loader + quality rules below</p>
              <p><span className="font-semibold text-gray-500">Silver</span> — Cleaned data with transforms below (trim, uppercase, computed cols)</p>
              <p><span className="font-semibold text-yellow-600">Gold</span> — Summary aggregation table created automatically</p>
            </div>
            {showTemplate && (
              <div className="mt-3 pt-3 border-t border-gray-200 space-y-3">
                <p className="text-gray-700 font-medium">One template handles all sources. Your config drives the behavior:</p>
                <div className="bg-gray-900 text-gray-100 rounded-lg p-3 font-mono text-[11px] leading-relaxed overflow-x-auto whitespace-pre">{
`┌──────────────────────────────────────────────────┐
│           SDP Pipeline Template (one file)        │
│                                                    │
│  1. Read config row for this source_name           │
│     → source_path, file_format, quality_rules,     │
│       silver_transforms, target_table_prefix       │
│                                                    │
│  2. BRONZE: Auto Loader                            │
│     spark.readStream.format("cloudFiles")          │
│       .option("cloudFiles.format", file_format)    │
│       .load(source_path)                           │
│     + _bronze_ingestion_time, _source_file         │
│                                                    │
│  3. SILVER: Config-driven transforms               │
│     for col in trim_columns: TRIM(col)             │
│     for col in uppercase_columns: UPPER(col)       │
│     for col, expr in add_columns: F.expr(expr)     │
│     + DLT expect_or_drop(quality_rules)            │
│                                                    │
│  4. GOLD: Materialized view (auto-summary)         │
│     Known sources → custom aggregations            │
│     Unknown sources → generic row count            │
└──────────────────────────────────────────────────┘`
                }</div>

                <div className="space-y-2">
                  <p className="text-gray-700 font-medium">How quality rules become DLT Expectations:</p>
                  <div className="bg-gray-900 text-gray-100 rounded-lg p-3 font-mono text-[11px] leading-relaxed overflow-x-auto whitespace-pre">{
`# Your config JSON:                    # Generated pipeline code:
# {                                     @expect_or_drop("valid_id",
#   "valid_id": "id IS NOT NULL",  →       "id IS NOT NULL")
#   "valid_qty": "qty > 0"              @expect_or_drop("valid_qty",
# }                                         "qty > 0")

# Loop in the template that makes this happen:
for rule_name, rule_expr in quality_rules.items():
    silver_fn = dlt.expect_or_drop(rule_name, rule_expr)(silver_fn)`
                  }</div>
                  <p className="text-gray-500">Each rule in your JSON is dynamically wrapped as a DLT <span className="font-mono font-medium">expect_or_drop</span> decorator. Failing rows are silently dropped and tracked in the DLT event log — zero code changes needed.</p>
                </div>

                <div className="space-y-2">
                  <p className="text-gray-700 font-medium">How silver transforms are applied:</p>
                  <div className="bg-gray-900 text-gray-100 rounded-lg p-3 font-mono text-[11px] leading-relaxed overflow-x-auto whitespace-pre">{
`# Your config JSON:                     # Generated Spark code:
# "trim_columns": ["name"]         →    df = df.withColumn("name", trim(col("name")))
# "uppercase_columns": ["country"]  →    df = df.withColumn("country", upper(col("country")))
# "add_columns": {                  →    df = df.withColumn("is_flagged",
#   "is_flagged": "score > 90"               expr("score > 90"))`
                  }</div>
                  <p className="text-gray-500">Transforms run in order: trim → uppercase → add_columns. The <span className="font-mono font-medium">add_columns</span> values are raw SQL expressions passed to <span className="font-mono">F.expr()</span>, so any valid Spark SQL works.</p>
                </div>

                <div className="flex items-center gap-3">
                  {config?.host && (
                    <a
                      href={`${config.host}/#workspace/Workspace/Users/sean.zhang@databricks.com/.bundle/metadata-driven-pipelines/dev/files/src/02b_sdp_pipeline_template`}
                      target="_blank"
                      rel="noopener noreferrer"
                      className="inline-flex items-center gap-1 text-blue-600 hover:underline font-medium"
                    >
                      <svg className="h-3.5 w-3.5" fill="none" viewBox="0 0 24 24" strokeWidth="2" stroke="currentColor">
                        <path strokeLinecap="round" strokeLinejoin="round" d="M13.5 6H5.25A2.25 2.25 0 0 0 3 8.25v10.5A2.25 2.25 0 0 0 5.25 21h10.5A2.25 2.25 0 0 0 18 18.75V10.5m-10.5 6L21 3m0 0h-5.25M21 3v5.25" />
                      </svg>
                      View pipeline template notebook
                    </a>
                  )}
                  <span className="text-gray-400">·</span>
                  <span className="text-gray-500">Bronze + Silver are 100% config-driven. Gold has source-specific aggregations with a generic fallback.</span>
                </div>
              </div>
            )}
          </div>

          <div>
            <label className={labelCls}>Quality Rules (JSON)</label>
            <textarea
              className={inputCls + " font-mono text-xs"}
              rows={7}
              placeholder={`e.g.\n{\n  "valid_id": "id IS NOT NULL",\n  "valid_amount": "amount > 0"\n}`}
              value={form.quality_rules_json || ""}
              onChange={set("quality_rules_json")}
            />
            <p className="mt-1 text-xs text-gray-400">
              Each key is a rule name, each value is a SQL boolean expression. Rows failing <em>any</em> rule are automatically dropped via DLT Expectations at the silver layer. Example: <span className="font-mono">"valid_id": "id IS NOT NULL"</span>
            </p>
          </div>

          <div>
            <label className={labelCls}>Silver Transforms (JSON)</label>
            <textarea
              className={inputCls + " font-mono text-xs"}
              rows={9}
              placeholder={`e.g.\n{\n  "trim_columns": ["name", "address"],\n  "uppercase_columns": ["country"],\n  "add_columns": {\n    "is_flagged": "CASE WHEN score > 90 THEN true ELSE false END"\n  }\n}`}
              value={form.silver_transforms_json || ""}
              onChange={set("silver_transforms_json")}
            />
            <p className="mt-1 text-xs text-gray-400">
              Three transform types applied at the silver layer: <strong>trim_columns</strong> removes leading/trailing whitespace &middot;{" "}
              <strong>uppercase_columns</strong> standardizes string values to UPPER case &middot;{" "}
              <strong>add_columns</strong> creates new computed columns using SQL expressions (e.g. CASE WHEN logic)
            </p>
          </div>
        </div>
      </div>

      {/* Action buttons */}
      <div className="mt-6 flex items-center gap-3">
        <button
          onClick={handlePreview}
          disabled={loading}
          className="inline-flex items-center gap-2 rounded-lg border border-gray-300 bg-white px-4 py-2 text-sm font-medium text-gray-700 hover:bg-gray-50 disabled:opacity-50 transition-colors"
        >
          <svg
            className="h-4 w-4"
            fill="none"
            viewBox="0 0 24 24"
            strokeWidth="2"
            stroke="currentColor"
          >
            <path
              strokeLinecap="round"
              strokeLinejoin="round"
              d="M17.25 6.75 22.5 12l-5.25 5.25m-10.5 0L1.5 12l5.25-5.25m7.5-3-4.5 16.5"
            />
          </svg>
          Preview SQL
        </button>
        <button
          onClick={handleExecute}
          disabled={loading}
          className="inline-flex items-center gap-2 rounded-lg bg-blue-600 px-4 py-2 text-sm font-medium text-white hover:bg-blue-500 disabled:opacity-50 transition-colors"
        >
          {loading ? (
            <svg className="animate-spin h-4 w-4" viewBox="0 0 24 24">
              <circle
                className="opacity-25"
                cx="12"
                cy="12"
                r="10"
                stroke="currentColor"
                strokeWidth="4"
                fill="none"
              />
              <path
                className="opacity-75"
                fill="currentColor"
                d="M4 12a8 8 0 018-8V0C5.373 0 0 5.373 0 12h4z"
              />
            </svg>
          ) : (
            <svg
              className="h-4 w-4"
              fill="none"
              viewBox="0 0 24 24"
              strokeWidth="2"
              stroke="currentColor"
            >
              <path
                strokeLinecap="round"
                strokeLinejoin="round"
                d="M5.25 5.653c0-.856.917-1.398 1.667-.986l11.54 6.347a1.125 1.125 0 0 1 0 1.972l-11.54 6.347a1.125 1.125 0 0 1-1.667-.986V5.653Z"
              />
            </svg>
          )}
          Execute
        </button>
        <button
          onClick={handleReset}
          className="rounded-lg px-4 py-2 text-sm font-medium text-gray-500 hover:text-gray-700 hover:bg-gray-100 transition-colors"
        >
          Reset
        </button>
      </div>

      {/* Feedback */}
      {message && (
        <div
          className={`mt-4 rounded-lg border p-4 text-sm ${
            message.type === "success"
              ? "bg-green-50 border-green-200 text-green-800"
              : message.type === "error"
                ? "bg-red-50 border-red-200 text-red-800"
                : "bg-blue-50 border-blue-200 text-blue-800"
          }`}
        >
          {message.text}
        </div>
      )}

      {/* SQL Preview */}
      {sql && (
        <div className="mt-4 rounded-xl border border-gray-200 bg-gray-900 shadow-sm overflow-hidden">
          <div className="flex items-center justify-between px-4 py-2 bg-gray-800">
            <span className="text-xs font-medium text-gray-400 uppercase tracking-wide">
              Generated SQL
            </span>
            <button
              onClick={() => navigator.clipboard.writeText(sql)}
              className="text-xs text-gray-400 hover:text-white transition-colors"
            >
              Copy
            </button>
          </div>
          <pre className="p-4 text-sm text-green-400 font-mono overflow-x-auto whitespace-pre-wrap">
            {sql}
          </pre>
        </div>
      )}
    </div>
  );
}
