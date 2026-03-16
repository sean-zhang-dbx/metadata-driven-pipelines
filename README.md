# Metadata-Driven Pipelines

One config table. One pipeline template. Any data source.

Add a new data source to your lakehouse by inserting a single row — no code changes, no pipeline modifications, no deployments. The SDP (Spark Declarative Pipeline) template reads your config and automatically builds bronze, silver, and gold tables with quality checks, transforms, and aggregations.

## Architecture

```
ingestion_config table                    SDP Pipeline Template
┌────────────────────────────┐           ┌──────────────────────────────┐
│ source_name                │           │                              │
│ source_path                │──────────▶│  Bronze: Auto Loader         │
│ file_format                │           │  Silver: DQ + Transforms     │
│ quality_rules     (JSON)   │           │  Gold:   Aggregations        │
│ silver_transforms (JSON)   │           │                              │
│ sla_hours                  │           └──────────────────────────────┘
│ is_active                  │                      │
└────────────────────────────┘                      ▼
         │                              Unity Catalog Tables
         │                              ├── bronze_<prefix>
         │                              ├── silver_<prefix>
         ▼                              └── gold_<prefix>_summary
   Databricks Job
   ├── get_active_sources (SLA filter)
   └── for_each → run pipeline per source
```

**What the config controls:**

| Config Field | What It Does |
|---|---|
| `source_path` + `file_format` | Auto Loader knows where to read and how to parse (CSV, JSON, Parquet) |
| `quality_rules` | JSON map of DLT Expectations — failing rows are dropped automatically |
| `silver_transforms` | JSON with `trim_columns`, `uppercase_columns`, `add_columns` (SQL expressions) |
| `sla_hours` | Pipeline skips sources whose data is already fresher than this threshold |
| `target_table_prefix` | Names the output tables: `bronze_X`, `silver_X`, `gold_X_summary` |

## Demo Data Sources

The setup notebook generates 220,000 synthetic pharma records across 5 sources:

| Source | Format | Records | SLA | Domain |
|---|---|---|---|---|
| Clinical Adverse Events | CSV | 50,000 | 24h | Trial safety events by severity and country |
| Laboratory Results | JSON | 75,000 | 12h | Lab test results with abnormal/critical flags |
| Manufacturing Quality | Parquet | 30,000 | 48h | Batch QC metrics (purity, pH, endotoxin) |
| Supply Chain Shipments | CSV | 40,000 | 8h | Product shipments with cold chain tracking |
| Equipment Sensors | Parquet | 25,000 | 4h | IoT readings (temp, pressure, vibration) |

All data is generated with [Faker](https://faker.readthedocs.io/) using realistic distributions (not uniform random).

## Pipeline Template

A single notebook (`src/02b_sdp_pipeline_template.py`) handles all sources:

- **Bronze** — Streaming table via Auto Loader. Adds `_bronze_ingestion_time`, `_source_file`, `_source_name` audit columns.
- **Silver** — Streaming table. Applies `quality_rules` as `expect_or_drop` DLT expectations, then `silver_transforms` (trim, uppercase, computed columns via `F.expr()`).
- **Gold** — Materialized view. Known sources get domain-specific aggregations; unknown sources get a generic row count.

Bronze and silver are **100% config-driven** — zero code changes needed for new sources. Gold has source-specific aggregations with a generic fallback.

## Job Orchestration

The Databricks Job uses a For Each pattern:

1. **`get_active_sources`** — Queries `ingestion_config` for active sources, checks each source's bronze table freshness against its `sla_hours`. Only stale or never-ingested sources are emitted.
2. **`ingest_all_sources`** (for_each, concurrency=1) — For each source, updates the shared SDP pipeline's `source_name` config and triggers an update.

## Self-Service App

A React + FastAPI app deployed as a Databricks App provides a control plane:

- **Source Catalog** — View all sources, row counts per layer, data preview, pipeline status
- **Onboard Source** — Fill a form, preview the SQL, execute to add a new source
- **Pipeline Controls** — Trigger the job, pause/reactivate sources, delete pipelines
- **Config Link** — Direct link to the config table in Catalog Explorer

The frontend is built with Vite/React and inlined into the FastAPI backend as a gzipped static asset (no separate file serving needed on Databricks Apps).

## Project Structure

```
metadata-driven-pipelines/
├── databricks.yml                     # DAB config: variables, targets
├── resources/
│   ├── sdp_pipeline.yml               # Pipeline resource (serverless)
│   └── jobs.yml                       # Job resource (for_each pattern)
├── src/
│   ├── 02a_setup_sample_data.py       # Setup: schema, config table, 220K records
│   ├── 02b_sdp_pipeline_template.py   # THE pipeline template (bronze/silver/gold)
│   ├── 02c_demo_self_service_onboarding.py  # Demo notebook: onboard via SQL INSERT
│   ├── get_active_sources.py          # SLA-aware source filtering
│   └── run_sdp_for_source.py          # For-each bridge: triggers pipeline per source
├── scripts/
│   ├── deploy.sh                      # Full deploy: DAB + data + app + permissions
│   └── destroy.sh                     # Full teardown: app + tables + DAB
├── app-react/
│   ├── app.yaml.template              # App config template (JOB_ID filled at deploy)
│   ├── app.py                         # Entry point
│   ├── requirements.txt               # fastapi, uvicorn
│   ├── build_static.py                # Inlines React build into _static.py
│   ├── backend/
│   │   ├── main.py                    # FastAPI app + SPA serving
│   │   ├── config.py                  # Env vars (catalog, schema, job_id, warehouse)
│   │   ├── db.py                      # SQL execution wrapper
│   │   ├── models.py                  # Pydantic models
│   │   └── router.py                  # API routes (/api/sources, /api/pipeline, etc.)
│   └── frontend/
│       └── src/
│           ├── App.tsx                # Root layout + navigation
│           ├── lib/api.ts             # TypeScript API client
│           └── pages/
│               ├── SourceCatalog.tsx   # Source list + details + pipeline bar
│               └── OnboardSource.tsx   # Onboarding form + template explanation
└── README.md
```

## Quick Start

### Prerequisites

- Databricks CLI configured with a profile (default: `fe-vm-sean-zhang`)
- Python 3.10+ with `databricks-sdk` and `pyyaml`
- Node.js/Bun (for frontend builds)

### Deploy Everything

```bash
./scripts/deploy.sh [profile]
```

This runs 5 steps:
1. `databricks bundle deploy` — creates pipeline + job
2. Extracts resource IDs from the deployed bundle
3. Runs `02a_setup_sample_data` — creates config table + 220K synthetic records
4. Builds React frontend, generates `app.yaml` with real JOB_ID, deploys app
5. Grants `CAN_MANAGE_RUN` to the app's service principal

### Destroy Everything

```bash
./scripts/destroy.sh [profile]
```

Deletes: app, pipeline, job, all tables, bundle state.

### Manual Steps (if not using scripts)

```bash
# 1. Deploy DAB
databricks bundle deploy --profile fe-vm-sean-zhang

# 2. Run setup notebook (in Databricks UI)
#    Open src/02a_setup_sample_data, set catalog widget, Run All

# 3. Build and deploy app
cd app-react/frontend && bun run build && cd ..
python build_static.py
# Copy files to workspace and deploy via CLI

# 4. Grant job permissions to app SP
#    Use Databricks UI: Jobs → Permissions → Add service principal
```

## Configuration

All configuration lives in `databricks.yml`:

| Variable | Default | Description |
|---|---|---|
| `catalog` | `sean_zhang_catalog` | Unity Catalog catalog |
| `schema` | `sdp_ingestion` | Schema for config and data tables |
| `warehouse_id` | `16ad82bead3f55b5` | SQL warehouse for the app |
| `app_name` | `mdp-onboard-react` | Databricks App name |

To deploy to a different environment, update the variables in `databricks.yml` under the appropriate target.

## Key Design Decisions

| Decision | Rationale |
|---|---|
| **One pipeline, re-parameterized per source** | Avoids pipeline proliferation; for_each job handles orchestration |
| **Serverless SDP** | 30-50s per source vs 5-10 min with classic compute |
| **DataFrame writes for config** | Avoids SQL string-escaping bugs with single quotes in `add_columns` expressions |
| **SLA-aware skipping** | `get_active_sources` checks bronze freshness — saves compute by not re-ingesting fresh data |
| **Inlined React SPA** | No static file serving needed on Databricks Apps; single Python module contains the entire frontend |
| **`app.yaml` template** | JOB_ID is set at deploy time, not hardcoded — supports destroy/redeploy cycles |
| **`run_sdp_for_source` preserves serverless flag** | Passes `serverless=True` when updating pipeline config to prevent flag from being reset |

## Onboarding a New Source

### Option 1: Self-Service App

1. Open the app → "Onboard Source"
2. Fill in source name, path, format, quality rules, transforms
3. Click "Preview SQL" to review, then "Execute"
4. Trigger the pipeline from "Source Catalog"

### Option 2: SQL INSERT

```sql
INSERT INTO <catalog>.<schema>.ingestion_config VALUES (
    'my_new_source',
    '/Volumes/<catalog>/<schema>/landing_zone/my_new_source',
    'csv',
    '<catalog>', '<schema>', 'my_source',
    'id', '',
    '{"valid_id": "id IS NOT NULL"}',
    '{"trim_columns": ["name"], "uppercase_columns": ["country"], "add_columns": {}}',
    true, 'My Team', 24,
    current_date(), current_date()
)
```

### Option 3: Demo Notebook

Run `src/02c_demo_self_service_onboarding.py` — it generates sample data and inserts a config row in one step.

## FAQ

**Q: What happens when I add a new source?**
Bronze and silver tables are created automatically by the pipeline template based on your config. Gold gets a generic row-count summary unless you add a source-specific aggregation to the template.

**Q: How does SLA enforcement work?**
`get_active_sources` checks `MAX(_bronze_ingestion_time)` for each source. If the data is fresher than `sla_hours`, the source is skipped. This means a source with `sla_hours=4` will only be re-ingested if its last bronze data is more than 4 hours old.

**Q: What's the difference between Pause and Delete?**
- **Pause Source** — Sets `is_active=false`. The pipeline skips this source. Tables remain intact. Reversible.
- **Delete Pipeline** — Removes the config row AND drops the bronze/silver/gold tables. Permanent.

**Q: Can I change quality rules or transforms after onboarding?**
Yes — update the `quality_rules` or `silver_transforms` columns in `ingestion_config`. The pipeline will apply the new rules on the next run.

**Q: Why does silver use `spark.readStream.table()` instead of `spark.read.table()`?**
`readStream` makes silver a streaming table that incrementally processes only new rows from bronze. `read.table` would make it a materialized view that re-reads the entire bronze table every refresh — much less efficient.
