# Metadata-Driven Pipelines — GSK Demo

Self-service data ingestion framework: onboard new data sources by adding a config row, not writing code.

Uses **Spark Declarative Pipelines (SDP)** with Auto Loader, DLT Expectations, and the **For Each workflow** to process multiple sources through a bronze/silver/gold medallion architecture. The pipeline enforces per-source **SLA-based refresh** — only stale sources are re-ingested each cycle.

**Workspace:** https://fevm-sean-zhang.cloud.databricks.com  
**Slides:** [Google Slides](https://docs.google.com/presentation/d/1Yvpk8z7qxUEBnxCCWbqIk7jN3YfVnq0v9yC7t_j59ug/edit)  
**PRD:** [Google Doc](https://docs.google.com/document/d/1QkMlrGip2HXDllKHln_nb1cnkMmPN60wYyPT1WWF9LI/edit)

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                        Unity Catalog                                │
│                                                                     │
│  Landing Zone (Volume)              Config Table                    │
│  ┌─────────────────────┐           ┌──────────────────────────┐    │
│  │ clinical_adverse_    │           │ source_name              │    │
│  │   events/ (CSV)     │           │ source_path              │    │
│  │ lab_results/ (JSON) │──────────►│ file_format              │    │
│  │ manufacturing_      │           │ quality_rules  (JSON)    │    │
│  │   quality/ (Parquet)│           │ silver_transforms (JSON) │    │
│  └─────────────────────┘           │ is_active, owner_team    │    │
│                                    └────────────┬─────────────┘    │
│                                                 │                   │
│                                                 ▼                   │
│                          ┌──────────────────────────────┐          │
│                          │  Databricks Job (For Each)   │          │
│                          │  1. get_active_sources (SLA)  │          │
│                          │  2. for_each → SDP pipeline   │          │
│                          └──────────────┬───────────────┘          │
│                                         │                           │
│            ┌────────────────────────────┼────────────────────────┐  │
│            ▼                            ▼                        ▼  │
│   ┌──────────────┐           ┌──────────────┐          ┌──────────┐│
│   │ Bronze       │           │ Silver       │          │ Gold     ││
│   │ Auto Loader  │──────────►│ DQ Rules     │─────────►│ Agg MVs ││
│   │ + audit cols │           │ + Transforms │          │          ││
│   └──────────────┘           └──────────────┘          └──────────┘│
└─────────────────────────────────────────────────────────────────────┘
```

---

## Presenter Guide (30 min demo)

### Before You Start

Open these tabs:

1. **SQL Editor** — https://fevm-sean-zhang.cloud.databricks.com/sql/editor
2. **Workflow** — https://fevm-sean-zhang.cloud.databricks.com/jobs/1028816277216340
3. **SDP Pipeline** — https://fevm-sean-zhang.cloud.databricks.com/pipelines/284d061c-977d-4132-970c-8e40ba48dc1e
4. **Pipeline template notebook** — navigate to `src/02b_sdp_pipeline_template` in the workspace files
5. **Self-service onboarding notebook** — navigate to `src/02c_demo_self_service_onboarding`
6. **Self-Service App** — https://mdp-onboard-react-7474654216647582.aws.databricksapps.com

The pipeline has already been run — bronze/silver/gold tables exist for 3 sources.

### Opening (2 min) — The Problem

> "How many of you have teams that need to onboard new data sources regularly?
> At GSK scale — 200+ sources across clinical, manufacturing, supply chain, and commercial —
> every new source traditionally means writing new pipeline code, testing it, deploying it,
> and hoping it doesn't break existing pipelines.
>
> What if adding a new data source was as simple as writing one SQL INSERT?"

### Act 1: The Config Table (5 min) — "The Metadata"

Run in the SQL editor:

```sql
SELECT source_name, file_format, target_table_prefix,
       is_active, owner_team, sla_hours
FROM sean_zhang_catalog.sdp_ingestion.ingestion_config;
```

**Talk track:** "This is the entire control plane. Each row fully defines a data source — where the files land, what format they are, who owns them, and their SLA."

Then show the quality rules and transforms for one source:

```sql
SELECT source_name, quality_rules, silver_transforms
FROM sean_zhang_catalog.sdp_ingestion.ingestion_config
WHERE source_name = 'clinical_adverse_events';
```

**Talk track:** "Quality rules are SQL expressions — DLT enforces them automatically. Transforms define column cleaning, standardization, and computed columns. All config, no code."

**Key columns to highlight:**
| Column | What it controls |
|---|---|
| `source_path` + `file_format` | Where to read and how (CSV/JSON/Parquet) |
| `quality_rules` | DLT Expectations — rows failing are dropped |
| `silver_transforms` | trim, uppercase, add computed columns |
| `target_table_prefix` | Names the bronze/silver/gold tables |
| `is_active` | Toggle source on/off without deleting |
| `sla_hours` | Refresh frequency — pipeline skips sources whose data is fresher than their SLA |
| `owner_team` | Governance — team responsible for the source |

### Act 2: The Pipeline Code (5 min) — "One Template, All Sources"

Open `02b_sdp_pipeline_template` notebook. Walk through section-by-section:

1. **Config load** — reads the `source_name` parameter, queries the config table, parses quality_rules and silver_transforms JSON. Note the summary print showing what's configured.
2. **Bronze** — Auto Loader with `cloudFiles`, automatically handles CSV/JSON/Parquet, adds audit columns (`_bronze_ingestion_time`, `_source_file`, `_source_name`)
3. **Silver** — dynamically applies trim/uppercase/add_columns from config, then wraps with DLT `expect_or_drop` for each quality rule
4. **Gold** — source-specific materialized views for business aggregations

**Talk track:** "This is the only pipeline code. One file. It handles every source type. When I add a new source, this code doesn't change — it reads the config and adapts."

### Act 3: The Workflow (3 min) — "For Each at Scale + SLA-Aware Skipping"

Navigate to **Workflows** in the sidebar. Open `[dev] GSK Metadata-Driven Ingestion`.

Show the DAG:
- `get_active_sources` → queries config for active sources, **checks each source's bronze table freshness against its `sla_hours`**, and only emits sources that are stale
- `ingest_all_sources` → **For Each** over the stale sources, runs the SDP pipeline per source

**Talk track:** "The For Each pattern means this scales linearly. 3 sources or 200 — same job, same code. But it's also smart: each source declares an SLA — lab results need 12-hour freshness, manufacturing QA can tolerate 48 hours. The pipeline checks each source's last ingestion time and only runs the ones that are actually stale. If you trigger it twice in a row, the second run skips everything because the data is already fresh."

Show the **last successful run** — click into it, show the `get_active_sources` output log with SKIP/RUN decisions:
```
SOURCE                              SLA      AGE  DECISION
----------------------------------------------------------------------
clinical_adverse_events              24     4.2h  SKIP  (fresh: 4.2h < 24h SLA)
lab_results                          12    13.1h  RUN   (stale: 13.1h >= 12h SLA)
manufacturing_quality                48     4.2h  SKIP  (fresh: 4.2h < 48h SLA)
```

### Act 4: Show the Results (5 min) — "Bronze → Silver → Gold"

```sql
-- Bronze: raw data with audit columns
SELECT *, _bronze_ingestion_time, _source_file
FROM sean_zhang_catalog.sdp_ingestion.bronze_clinical_ae
LIMIT 5;

-- Silver: cleaned + enriched (note severity_score computed column)
SELECT event_id, adverse_event, severity, severity_score,
       site_country, _silver_processing_time
FROM sean_zhang_catalog.sdp_ingestion.silver_clinical_ae
LIMIT 10;

-- Gold: business-ready aggregation
SELECT trial_id, severity, site_country, event_count, patient_count
FROM sean_zhang_catalog.sdp_ingestion.gold_clinical_ae_summary
ORDER BY event_count DESC
LIMIT 10;
```

**Talk track for silver:** "Notice `severity_score` — that's a computed column defined entirely in the config table. `site_country` is uppercased. All driven by metadata."

Then show lineage: navigate to the silver table in **Catalog Explorer** → **Lineage** tab.

**Talk track:** "SDP gives us automatic lineage in Unity Catalog. You can trace data from the landing zone file through bronze, silver, gold — zero extra work."

Quick row counts to show scale:

```sql
SELECT 'bronze_clinical_ae' AS layer, count(*) AS rows FROM sean_zhang_catalog.sdp_ingestion.bronze_clinical_ae
UNION ALL SELECT 'bronze_lab_results', count(*) FROM sean_zhang_catalog.sdp_ingestion.bronze_lab_results
UNION ALL SELECT 'bronze_mfg_quality', count(*) FROM sean_zhang_catalog.sdp_ingestion.bronze_mfg_quality;
```

### Act 5: Self-Service Onboarding (8 min) — "The Money Shot"

This is the climax. Open `02c_demo_self_service_onboarding` notebook.

**Step 1:** Run the first cell — show the config table has 3 sources.

**Step 2:** "Imagine a new supply chain system just started sending shipment data." Run the data generation cells (skip through quickly — this is just setup).

**Step 3:** **Pause here. This is the moment.**

> "To onboard this entirely new data source — different schema, different domain, different quality rules — I write... one SQL INSERT."

Run the INSERT cell. Let it sink in.

**Step 4:** Show the config table again — now 4 sources.

**Step 5:** Trigger the workflow again (from the Workflows UI or CLI). While it runs:

> "The same pipeline code, same workflow, same infrastructure. The new source gets its own bronze/silver/gold tables, its own quality rules, its own transforms. No code changes. No deployment. No tickets."

### Act 6: Self-Service App (5 min) — "The Full Control Plane"

Open the app: https://mdp-onboard-react-7474654216647582.aws.databricksapps.com

> "For teams that prefer a UI over writing SQL, we built this control plane. Same config table, same pipeline — complete visibility and self-service."

**Step 1 — Source Catalog:** You land on the catalog page. It shows all sources with format badges, active/inactive status, owners, and SLAs. Note the **SLA info banner** explaining that SLA = refresh frequency, enforced by the pipeline. Click **View Config Table** (top-right) to open the raw metadata table directly in Databricks Catalog Explorer.

> "Every data source in the platform, at a glance. Anyone can see what's being ingested and who owns it. And the SLA isn't just a label — the pipeline actually respects it."

**Step 2 — Pipeline Status:** The pipeline bar shows the **job name** (clickable link to the Databricks job), last run status, timestamp, and a **View run** link to inspect the specific run. Click **Trigger Pipeline** to kick off a new run right from the app.

> "No switching to Workflows. Operations teams can trigger and monitor the pipeline directly."

**Step 3 — Click a source row** (e.g., `clinical_adverse_events`). An expandable detail panel shows:
- **Bronze / Silver / Gold** cards with live row counts (50K / 50K / 1K)
- Click a card to **preview actual data** — 20 rows from that table
- **Pause Source** — temporarily stops ingestion, preserves all tables and config (hover for tooltip)
- **Delete Pipeline** — permanently drops bronze/silver/gold tables and removes config (hover for tooltip, requires confirmation)

> "50,000 adverse events flowing through bronze, silver, and gold. Click silver — there's your cleaned data with computed severity scores. All driven by that single config row."

**Step 4 — Onboard New Source:** Click sidebar → **Onboard Source**. Note the info panel showing what each layer does (Bronze → Silver → Gold). Use the **Load Example** buttons to pre-fill the form, or fill manually:

| Field | Value |
|---|---|
| Source Name | `supply_chain_shipments` |
| Source Path | `/Volumes/sean_zhang_catalog/sdp_ingestion/landing_zone/supply_chain_shipments` |
| Format | csv |
| Table Prefix | `supply_shipments` |
| Primary Keys | `shipment_id` |
| Partition Columns | `ship_date` |
| Owner Team | `Supply Chain Analytics` |
| SLA (hours) | `8` |
| Quality Rules | `{"valid_shipment_id": "shipment_id IS NOT NULL", "valid_product": "product_name IS NOT NULL", "valid_quantity": "quantity > 0"}` |
| Silver Transforms | `{"trim_columns": ["product_name", "destination_warehouse"], "uppercase_columns": ["origin_country", "destination_country"], "add_columns": {"is_delayed": "CASE WHEN actual_delivery_date > expected_delivery_date THEN true ELSE false END", "is_cold_chain": "CASE WHEN storage_temp_required < 8 THEN true ELSE false END"}}` |

Click **Preview SQL** → review → **Execute**. Go back to Source Catalog → Refresh → 4 sources.

> "30 seconds. No code. No tickets. The pipeline picks it up on the next run — and its 8-hour SLA means it'll run more frequently than the manufacturing source at 48 hours."

### Closing (2 min) — "At Scale"

> "We showed 4 sources today. At GSK scale, think 200+ sources across:
> - **Clinical** — adverse events, lab results, patient data
> - **Manufacturing** — batch quality, equipment sensors
> - **Supply Chain** — shipments, inventory, cold chain
> - **Commercial** — prescriptions, HCP interactions
>
> Same framework. Same one-line onboarding. Every source gets automatic data quality, lineage, and governance through Unity Catalog."

### If Asked About...

| Question | Answer |
|---|---|
| "What about schema evolution?" | Auto Loader's `schemaEvolutionMode: addNewColumns` handles it automatically |
| "What if quality rules fail?" | `expect_or_drop` — bad rows are quarantined, visible in the SDP event log |
| "Can we do incremental loads?" | Auto Loader is incremental by default — only processes new files |
| "What about different update patterns?" | Config could be extended with a `load_type` column (full/incremental/merge) |
| "How do we handle secrets/credentials?" | For external sources, use Databricks Secrets + a `connection_config` column |
| "Can non-engineers add sources?" | Yes — use the self-service app (React + FastAPI on Databricks Apps). No SQL needed. |
| "What does the SLA actually do?" | It controls refresh frequency. The pipeline checks `MAX(_bronze_ingestion_time)` vs `sla_hours` — fresh sources are skipped, only stale sources run. |
| "Can I pause a source without deleting?" | Yes — Pause Source sets `is_active = false`. Tables and config are preserved. Reactivate anytime. |
| "Can I fully remove a source?" | Yes — Delete Pipeline drops all bronze/silver/gold tables and removes the config row permanently. |
| "What about the notebook fallback?" | Same config table, same For Each, but uses plain Spark notebooks instead of SDP. Run `metadata_driven_ingestion_notebook` |

---

## Quick Start (for re-deploying)

### 1. Configure

Edit `databricks.yml` — set the `catalog` variable to your target catalog and `workspace.profile` to your Databricks CLI profile.

### 2. Deploy

```bash
databricks bundle validate
databricks bundle deploy
```

### 3. Run Setup (once)

Run `src/02a_setup_sample_data.py` interactively. Set the `catalog` widget to your target catalog. Creates:
- Config table with 3 initial sources
- 155K synthetic pharma records (CSV + JSON + Parquet)

Then run `src/02d_generate_additional_sources.py` to add 2 more sources:
- Supply Chain Shipments — 40K CSV records
- Equipment Sensors — 25K Parquet records

### 4. Run the Pipeline

```bash
databricks bundle run metadata_driven_ingestion
```

### 5. Deploy the Self-Service App (optional)

```bash
# Build the React frontend and bake it into a Python module
cd app-react/frontend && bun install && bun run build && cd ..
python build_static.py

# Stage deployment files
rm -rf /tmp/mdp-deploy && mkdir -p /tmp/mdp-deploy/backend
cp app.py app.yaml requirements.txt /tmp/mdp-deploy/
cp backend/*.py /tmp/mdp-deploy/backend/
cd ..

# Create the app (once)
databricks apps create mdp-onboard-react

# Upload and deploy
databricks workspace mkdirs /Workspace/Users/<user>/apps/mdp-onboard-react
databricks workspace import-dir /tmp/mdp-deploy \
  /Workspace/Users/<user>/apps/mdp-onboard-react --overwrite
databricks apps deploy mdp-onboard-react \
  --source-code-path /Workspace/Users/<user>/apps/mdp-onboard-react

# Grant the app's service principal access
# (get the SP client ID from: databricks apps get mdp-onboard-react)
GRANT USE CATALOG ON CATALOG <catalog> TO `<sp-client-id>`;
GRANT USE SCHEMA ON SCHEMA <catalog>.<schema> TO `<sp-client-id>`;
GRANT SELECT, MODIFY ON SCHEMA <catalog>.<schema> TO `<sp-client-id>`;
# Grant CAN_MANAGE_RUN on the job so the app can trigger pipelines
```

Update `app-react/app.yaml` env vars (`CATALOG`, `SCHEMA`, `DATABRICKS_WAREHOUSE_ID`, `JOB_ID`) to match your target.

---

## Project Structure

```
metadata-driven-pipelines/
├── databricks.yml                          # DAB config (catalog/schema variables)
├── resources/
│   ├── sdp_pipeline.yml                    # SDP pipeline definition
│   └── jobs.yml                            # For Each workflow + notebook fallback
├── src/
│   ├── 02a_setup_sample_data.py            # Setup: config table + 3 initial sources (155K records)
│   ├── 02b_sdp_pipeline_template.py        # SDP pipeline: bronze/silver/gold from config
│   ├── 02c_demo_self_service_onboarding.py # Demo: add supply_chain_shipments live
│   ├── 02d_generate_additional_sources.py  # Generate 2 extra sources (supply chain + sensors)
│   ├── get_active_sources.py               # For Each: SLA-aware source filtering
│   ├── run_sdp_for_source.py               # Bridge: updates SDP params + triggers
│   │
│   ├── # -- Notebook fallback (no SDP) --
│   ├── 00_setup.py                         # Setup: commercial data variant
│   ├── 01_get_sources.py                   # For Each: emit + validate sources
│   └── 02_ingest_source.py                 # Notebook-based ingestion engine
├── app/                                       # Gradio fallback (legacy)
│   ├── app.py
│   ├── app.yaml
│   └── requirements.txt
├── app-react/                                 # React + FastAPI self-service app
│   ├── app.py                                 # Entry point (imports backend.main)
│   ├── app.yaml                               # Databricks App config (env vars, command)
│   ├── requirements.txt                       # Backend dependencies
│   ├── build_static.py                        # Bakes React SPA into backend/_static.py
│   ├── backend/
│   │   ├── main.py                            # FastAPI app, serves API + inline React SPA
│   │   ├── router.py                          # API routes: CRUD sources, table stats, preview,
│   │   │                                      #   pipeline status/trigger, delete pipeline
│   │   ├── models.py                          # Pydantic models (Source*, TableStats, Pipeline*)
│   │   ├── db.py                              # Databricks SDK Statement Execution wrapper
│   │   ├── config.py                          # Env-var config (CATALOG, SCHEMA, WAREHOUSE_ID, JOB_ID)
│   │   └── _static.py                         # Auto-generated: gzipped React SPA served from memory
│   └── frontend/                              # Vite + React + Tailwind
│       ├── src/
│       │   ├── App.tsx                        # Shell with sidebar navigation
│       │   ├── pages/SourceCatalog.tsx        # Source catalog, pipeline bar, table stats,
│       │   │                                  #   data preview, pause/delete with tooltips
│       │   ├── pages/OnboardSource.tsx        # Form + examples + SQL preview + execute
│       │   └── lib/api.ts                     # Typed API client
│       └── dist/                              # Production build (baked into _static.py)
└── README.md
```

## Key Design Decisions

| Decision | Rationale |
|----------|-----------|
| SDP over plain Spark | Auto Loader, DLT Expectations, automatic lineage, managed infrastructure |
| Config table over YAML/JSON files | Self-service: users INSERT via SQL — no git, no deploys |
| For Each workflow | Scales linearly; same job handles 3 or 200+ sources |
| SLA-aware skipping | `sla_hours` drives refresh frequency — stale sources run, fresh sources skip |
| Quality rules in config | Pharma compliance: DQ is enforced consistently, per-source |
| JSON for rules/transforms | Flexible schema without needing separate tables |
| Sequential pipeline execution | Avoids race conditions on shared SDP pipeline config |
| Inline React SPA | Frontend baked into `_static.py` — avoids Databricks Apps static file issues |
| Notebook fallback | If audience is unfamiliar with SDP, demo the same pattern with plain notebooks |
| Parameterized notebooks | Catalog/schema flow from `databricks.yml` — change once, applies everywhere |

## Data Sources

### Initial Sources (from `02a_setup_sample_data.py`)

| Source | Format | Records | SLA | Quality Rules | Computed Columns |
|--------|--------|---------|-----|---------------|-----------------|
| Clinical Adverse Events | CSV | 50,000 | 24h | valid_event_id, valid_patient, valid_severity | severity_score |
| Laboratory Results | JSON | 75,000 | 12h | valid_lab_id, valid_patient, valid_result | is_abnormal, is_critical |
| Manufacturing Quality | Parquet | 30,000 | 48h | valid_batch_id, valid_purity, valid_ph, valid_endotoxin | meets_spec |

### Additional Sources (from `02d_generate_additional_sources.py`)

| Source | Format | Records | SLA | Quality Rules | Computed Columns |
|--------|--------|---------|-----|---------------|-----------------|
| Supply Chain Shipments | CSV | 40,000 | 8h | valid_shipment_id, valid_product, valid_quantity | is_delayed, is_cold_chain |
| Equipment Sensors | Parquet | 25,000 | 4h | valid_sensor_id, valid_temperature, valid_pressure | is_anomaly, maintenance_flag |

Supply Chain Shipments can also be added live during the demo via `02c` or the self-service app.
