# Databricks notebook source
# MAGIC %md
# MAGIC # Get Enabled Sources
# MAGIC
# MAGIC Reads the `ingestion_config` table, validates each enabled source,
# MAGIC and emits the list as a task value for the downstream For Each task.

# COMMAND ----------

import json

dbutils.widgets.text("catalog", "", "Catalog")
dbutils.widgets.text("config_schema", "pipeline_config", "Config Schema")

CATALOG = dbutils.widgets.get("catalog")
CONFIG_SCHEMA = dbutils.widgets.get("config_schema")

CONFIG_TABLE = f"{CATALOG}.{CONFIG_SCHEMA}.ingestion_config"
TRANSFORM_TABLE = f"{CATALOG}.{CONFIG_SCHEMA}.transformation_catalog"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Query enabled sources

# COMMAND ----------

config_df = spark.sql(f"""
    SELECT source_name, source_type, source_path, file_format,
           target_table, primary_keys, load_type, transformations, enabled
    FROM {CONFIG_TABLE}
    WHERE enabled = true
""")

sources = config_df.collect()
print(f"Found {len(sources)} enabled source(s).")
display(config_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validate configurations

# COMMAND ----------

available_transforms = set(
    row.transform_name
    for row in spark.sql(f"SELECT transform_name FROM {TRANSFORM_TABLE}").collect()
)

REQUIRED_FIELDS = ["source_name", "source_type", "source_path", "file_format", "target_table", "primary_keys", "load_type"]
valid_sources = []
validation_errors = []

for source in sources:
    source_dict = source.asDict()
    source_name = source_dict.get("source_name", "UNKNOWN")

    missing = [f for f in REQUIRED_FIELDS if not source_dict.get(f)]
    if missing:
        validation_errors.append(f"[{source_name}] Missing required fields: {missing}")
        continue

    transform_names = json.loads(source_dict.get("transformations", "[]"))
    unknown = [t for t in transform_names if t not in available_transforms]
    if unknown:
        validation_errors.append(f"[{source_name}] Unknown transforms: {unknown}. Available: {sorted(available_transforms)}")
        continue

    valid_sources.append(source_name)

if validation_errors:
    print("VALIDATION WARNINGS:")
    for err in validation_errors:
        print(f"  ⚠ {err}")

print(f"\n{len(valid_sources)} source(s) passed validation: {valid_sources}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Emit task values for For Each

# COMMAND ----------

source_configs = [
    source.asDict()["source_name"]
    for source in sources
    if source.asDict()["source_name"] in valid_sources
]

dbutils.jobs.taskValues.set(key="sources", value=source_configs)
print(f"Emitted {len(source_configs)} source(s) to task values: {source_configs}")
