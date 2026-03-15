# Databricks notebook source
# MAGIC %md
# MAGIC # Get Active Sources (SLA-Aware)
# MAGIC
# MAGIC Queries `ingestion_config` for active sources and checks each source's
# MAGIC bronze table freshness against its `sla_hours`. Only sources whose data
# MAGIC is **stale** (or has never been ingested) are emitted to the For Each task.

# COMMAND ----------

from datetime import datetime, timezone

dbutils.widgets.text("catalog", "", "Catalog")
dbutils.widgets.text("schema", "sdp_ingestion", "Schema")

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
CONFIG_TABLE = f"{CATALOG}.{SCHEMA}.ingestion_config"

# COMMAND ----------

# MAGIC %md
# MAGIC ## SLA-Aware Filtering
# MAGIC
# MAGIC For each active source we check `MAX(_bronze_ingestion_time)` in the
# MAGIC bronze table. If the data was refreshed less than `sla_hours` ago the
# MAGIC source is **skipped** — saving compute and respecting the declared SLA.

# COMMAND ----------

active_df = spark.sql(f"""
    SELECT source_name, file_format, owner_team, sla_hours, target_table_prefix
    FROM {CONFIG_TABLE}
    WHERE is_active = true
    ORDER BY source_name
""")
display(active_df)

rows = active_df.collect()
assert rows, f"No active sources found in {CONFIG_TABLE}"

now = datetime.now(timezone.utc)
sources_to_run = []
print(f"{'SOURCE':<35s} {'SLA':>5s} {'AGE':>8s}  DECISION")
print("-" * 70)

for row in rows:
    name = row.source_name
    sla = row.sla_hours or 24
    prefix = row.target_table_prefix
    bronze_table = f"{CATALOG}.{SCHEMA}.bronze_{prefix}"

    try:
        ts_row = spark.sql(f"SELECT MAX(_bronze_ingestion_time) AS last_ts FROM {bronze_table}").first()
        last_ts = ts_row.last_ts if ts_row else None
    except Exception:
        last_ts = None

    if last_ts is None:
        hours_since = float("inf")
        age_str = "never"
    else:
        if last_ts.tzinfo is None:
            from datetime import timezone as _tz
            last_ts = last_ts.replace(tzinfo=_tz.utc)
        hours_since = (now - last_ts).total_seconds() / 3600
        age_str = f"{hours_since:.1f}h"

    if hours_since >= sla:
        sources_to_run.append(name)
        decision = f"RUN   (stale: {age_str} >= {sla}h SLA)"
    else:
        decision = f"SKIP  (fresh: {age_str} < {sla}h SLA)"

    print(f"{name:<35s} {sla:>5d} {age_str:>8s}  {decision}")

print(f"\n{len(sources_to_run)} of {len(rows)} source(s) need refresh.")

# COMMAND ----------

if not sources_to_run:
    print("All sources are within SLA — nothing to ingest this cycle.")
    dbutils.jobs.taskValues.set(key="source_names", value=sources_to_run)
    dbutils.notebook.exit("ALL_FRESH")
else:
    print(f"Emitting {len(sources_to_run)} source(s) to For Each: {sources_to_run}")
    dbutils.jobs.taskValues.set(key="source_names", value=sources_to_run)
