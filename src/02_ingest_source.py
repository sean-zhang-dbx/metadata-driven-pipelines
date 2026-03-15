# Databricks notebook source
# MAGIC %md
# MAGIC # Ingest Source
# MAGIC
# MAGIC Parameterized notebook that ingests a single data source based on its config.
# MAGIC Called by the For Each task — receives the source name as `{{input}}`.
# MAGIC
# MAGIC **Flow:**
# MAGIC 1. Look up full config from `ingestion_config`
# MAGIC 2. Read source data → write to bronze
# MAGIC 3. Apply transformation chain from `transformation_catalog` → write to silver
# MAGIC 4. Log results to `ingestion_log`, update config status

# COMMAND ----------

import json
import uuid
import traceback
from datetime import datetime

dbutils.widgets.text("source_config", "", "Source Name")
dbutils.widgets.text("catalog", "", "Catalog")
dbutils.widgets.text("config_schema", "pipeline_config", "Config Schema")
dbutils.widgets.text("bronze_schema", "bronze", "Bronze Schema")
dbutils.widgets.text("silver_schema", "silver", "Silver Schema")

SOURCE_NAME = dbutils.widgets.get("source_config")
CATALOG = dbutils.widgets.get("catalog")
CONFIG_SCHEMA = dbutils.widgets.get("config_schema")
BRONZE_SCHEMA = dbutils.widgets.get("bronze_schema")
SILVER_SCHEMA = dbutils.widgets.get("silver_schema")

CONFIG_TABLE = f"{CATALOG}.{CONFIG_SCHEMA}.ingestion_config"
TRANSFORM_TABLE = f"{CATALOG}.{CONFIG_SCHEMA}.transformation_catalog"
LOG_TABLE = f"{CATALOG}.{CONFIG_SCHEMA}.ingestion_log"

RUN_ID = str(uuid.uuid4())
STARTED_AT = datetime.now()

print(f"Processing source: {SOURCE_NAME}")
print(f"Run ID: {RUN_ID}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Load source configuration

# COMMAND ----------

config_row = spark.sql(f"""
    SELECT * FROM {CONFIG_TABLE}
    WHERE source_name = '{SOURCE_NAME}'
""").first()

if not config_row:
    raise ValueError(f"Source '{SOURCE_NAME}' not found in {CONFIG_TABLE}")

config = config_row.asDict()
SOURCE_PATH = config["source_path"]
FILE_FORMAT = config["file_format"]
TARGET_TABLE = config["target_table"]
PRIMARY_KEYS = config["primary_keys"]
LOAD_TYPE = config["load_type"]
TRANSFORM_NAMES = json.loads(config.get("transformations", "[]"))

BRONZE_TABLE = f"{CATALOG}.{BRONZE_SCHEMA}.bronze_{TARGET_TABLE}"
SILVER_TABLE = f"{CATALOG}.{SILVER_SCHEMA}.silver_{TARGET_TABLE}"

print(f"Source path:     {SOURCE_PATH}")
print(f"File format:     {FILE_FORMAT}")
print(f"Primary keys:    {PRIMARY_KEYS}")
print(f"Load type:       {LOAD_TYPE}")
print(f"Transforms:      {TRANSFORM_NAMES}")
print(f"Bronze target:   {BRONZE_TABLE}")
print(f"Silver target:   {SILVER_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Mark run as started

# COMMAND ----------

spark.sql(f"""
    UPDATE {CONFIG_TABLE}
    SET last_run_status = 'running', last_run_at = current_timestamp()
    WHERE source_name = '{SOURCE_NAME}'
""")

spark.sql(f"""
    INSERT INTO {LOG_TABLE} VALUES (
        '{RUN_ID}', '{SOURCE_NAME}', current_timestamp(), NULL,
        'running', 0, 0, 0, NULL
    )
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Read source data

# COMMAND ----------

try:
    read_options = {}
    if FILE_FORMAT == "csv":
        read_options["header"] = "true"
        read_options["inferSchema"] = "true"

    if FILE_FORMAT == "json":
        read_options["multiLine"] = "false"

    source_df = (
        spark.read
        .format(FILE_FORMAT)
        .options(**read_options)
        .load(SOURCE_PATH)
    )

    rows_read = source_df.count()
    print(f"Read {rows_read} rows from {SOURCE_PATH}")
    source_df.printSchema()

except Exception as e:
    error_msg = str(e).replace("'", "''")[:1000]
    spark.sql(f"""
        UPDATE {LOG_TABLE}
        SET status = 'failed', completed_at = current_timestamp(),
            error_message = '{error_msg}'
        WHERE run_id = '{RUN_ID}'
    """)
    spark.sql(f"""
        UPDATE {CONFIG_TABLE}
        SET last_run_status = 'failed'
        WHERE source_name = '{SOURCE_NAME}'
    """)
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Write to bronze (raw data)

# COMMAND ----------

if LOAD_TYPE == "full":
    source_df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(BRONZE_TABLE)
elif LOAD_TYPE == "incremental":
    source_df.write.mode("append").saveAsTable(BRONZE_TABLE)
else:
    raise ValueError(f"Unknown load_type: {LOAD_TYPE}")

bronze_count = spark.table(BRONZE_TABLE).count()
print(f"Bronze: wrote {bronze_count} rows to {BRONZE_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Apply transformation chain → write to silver

# COMMAND ----------

try:
    current_view = f"bronze_{TARGET_TABLE}_raw"
    spark.table(BRONZE_TABLE).createOrReplaceTempView(current_view)

    for i, transform_name in enumerate(TRANSFORM_NAMES):
        transform_row = spark.sql(f"""
            SELECT transform_sql FROM {TRANSFORM_TABLE}
            WHERE transform_name = '{transform_name}'
        """).first()

        if not transform_row:
            raise ValueError(f"Transform '{transform_name}' not found in {TRANSFORM_TABLE}")

        template = transform_row.transform_sql

        pk_columns = [pk.strip() for pk in PRIMARY_KEYS.split(",")]
        pk_not_null = " AND ".join(f"{pk} IS NOT NULL" for pk in pk_columns)

        sql = (
            template
            .replace("{input_table}", current_view)
            .replace("{primary_keys}", PRIMARY_KEYS)
            .replace("{pk_not_null_clause}", pk_not_null)
            .replace("{source_name}", SOURCE_NAME)
        )

        next_view = f"transform_{i}_{transform_name}"
        print(f"  [{i+1}/{len(TRANSFORM_NAMES)}] Applying '{transform_name}'")
        spark.sql(sql).createOrReplaceTempView(next_view)
        current_view = next_view

    silver_df = spark.table(current_view)

    drop_cols = [c for c in silver_df.columns if c.startswith("_rn")]
    if drop_cols:
        silver_df = silver_df.drop(*drop_cols)

    if LOAD_TYPE == "full":
        silver_df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(SILVER_TABLE)
    else:
        silver_df.write.mode("append").saveAsTable(SILVER_TABLE)

    silver_count = spark.table(SILVER_TABLE).count()
    print(f"Silver: wrote {silver_count} rows to {SILVER_TABLE}")

except Exception as e:
    error_msg = str(e).replace("'", "''")[:1000]
    spark.sql(f"""
        UPDATE {LOG_TABLE}
        SET status = 'failed', completed_at = current_timestamp(),
            error_message = '{error_msg}'
        WHERE run_id = '{RUN_ID}'
    """)
    spark.sql(f"""
        UPDATE {CONFIG_TABLE}
        SET last_run_status = 'failed'
        WHERE source_name = '{SOURCE_NAME}'
    """)
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Log completion

# COMMAND ----------

spark.sql(f"""
    UPDATE {LOG_TABLE}
    SET status = 'success',
        completed_at = current_timestamp(),
        rows_read = {rows_read},
        bronze_rows_written = {bronze_count},
        silver_rows_written = {silver_count}
    WHERE run_id = '{RUN_ID}'
""")

spark.sql(f"""
    UPDATE {CONFIG_TABLE}
    SET last_run_status = 'success', last_run_at = current_timestamp()
    WHERE source_name = '{SOURCE_NAME}'
""")

print(f"\n{'=' * 60}")
print(f"SOURCE:  {SOURCE_NAME}")
print(f"STATUS:  SUCCESS")
print(f"ROWS:    {rows_read} read → {bronze_count} bronze → {silver_count} silver")
print(f"BRONZE:  {BRONZE_TABLE}")
print(f"SILVER:  {SILVER_TABLE}")
print(f"RUN ID:  {RUN_ID}")
print(f"{'=' * 60}")
