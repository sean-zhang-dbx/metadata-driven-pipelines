import { useState } from "react";
import { api } from "../lib/api";
import type { SourceInput } from "../lib/api";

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
      target_table_prefix: "supply_shipments",
      primary_keys: "shipment_id",
      partition_columns: "ship_date",
      quality_rules_json: JSON.stringify(
        {
          valid_shipment_id: "shipment_id IS NOT NULL",
          valid_product: "product_name IS NOT NULL",
          valid_quantity: "quantity > 0",
        },
        null,
        2
      ),
      silver_transforms_json: JSON.stringify(
        {
          trim_columns: ["product_name", "destination_warehouse"],
          uppercase_columns: ["origin_country", "destination_country"],
          add_columns: {
            is_delayed:
              "CASE WHEN actual_delivery_date > expected_delivery_date THEN true ELSE false END",
            is_cold_chain:
              "CASE WHEN storage_temp_required < 8 THEN true ELSE false END",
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
    label: "Patient Demographics (JSON)",
    data: {
      source_name: "patient_demographics",
      source_path:
        "/Volumes/sean_zhang_catalog/sdp_ingestion/landing_zone/patient_demographics",
      file_format: "json",
      target_table_prefix: "patient_demo",
      primary_keys: "patient_id",
      partition_columns: "enrollment_date",
      quality_rules_json: JSON.stringify(
        {
          valid_patient_id: "patient_id IS NOT NULL",
          valid_age: "age BETWEEN 0 AND 120",
          valid_consent: "consent_given = true",
        },
        null,
        2
      ),
      silver_transforms_json: JSON.stringify(
        {
          trim_columns: ["first_name", "last_name", "site_name"],
          uppercase_columns: ["country", "region"],
          add_columns: {
            age_group:
              "CASE WHEN age < 18 THEN 'pediatric' WHEN age < 65 THEN 'adult' ELSE 'geriatric' END",
            is_high_risk: "CASE WHEN comorbidity_count >= 3 THEN true ELSE false END",
          },
        },
        null,
        2
      ),
      owner_team: "Clinical Data Management",
      sla_hours: 12,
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
              Unique identifier — use snake_case (letters, numbers, underscores)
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
              Unity Catalog Volume path where raw files land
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
          </div>

          <div>
            <label className={labelCls}>Table Prefix</label>
            <input
              className={inputCls}
              placeholder="e.g. supply_shipments (defaults to source name)"
              value={form.target_table_prefix || ""}
              onChange={set("target_table_prefix")}
            />
            <p className="mt-1 text-xs text-gray-400">
              Creates tables like bronze_&lt;prefix&gt;, silver_&lt;prefix&gt;,
              gold_&lt;prefix&gt;_summary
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
            </div>
            <div>
              <label className={labelCls}>Partition Columns</label>
              <input
                className={inputCls}
                placeholder="e.g. ship_date"
                value={form.partition_columns || ""}
                onChange={set("partition_columns")}
              />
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
                Max allowed latency for this source
              </p>
            </div>
          </div>
        </div>

        {/* Right column — JSON config */}
        <div className="rounded-xl border border-gray-200 bg-white p-6 shadow-sm space-y-4">
          <h2 className="text-sm font-semibold text-gray-900 uppercase tracking-wide">
            Transformation Config
          </h2>

          <div className="rounded-lg bg-gray-50 border border-gray-200 p-3 text-xs text-gray-600 space-y-1">
            <p className="font-medium text-gray-700">What happens when you onboard:</p>
            <p><span className="font-semibold text-amber-700">Bronze</span> — Raw ingestion via Auto Loader + quality rules below</p>
            <p><span className="font-semibold text-gray-500">Silver</span> — Cleaned data with transforms below (trim, uppercase, computed cols)</p>
            <p><span className="font-semibold text-yellow-600">Gold</span> — Summary aggregation table created automatically</p>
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
              Each rule is a SQL expression. Rows failing any rule are dropped at
              the Bronze layer (DLT Expectations).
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
              <strong>trim_columns</strong>: whitespace trimming &middot;{" "}
              <strong>uppercase_columns</strong>: standardize to UPPER &middot;{" "}
              <strong>add_columns</strong>: computed columns as SQL expressions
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
