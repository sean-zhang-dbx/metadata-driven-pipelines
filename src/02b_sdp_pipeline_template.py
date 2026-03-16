# Databricks notebook source
# MAGIC %md
# MAGIC # SDP Pipeline Template — Metadata-Driven Ingestion
# MAGIC
# MAGIC **One pipeline. Every source.** This single template dynamically creates
# MAGIC bronze → silver → gold tables based on the config table.
# MAGIC
# MAGIC | What it reads from config | What it does |
# MAGIC |---|---|
# MAGIC | `source_path` + `file_format` | Auto Loader ingestion (CSV, JSON, Parquet) |
# MAGIC | `quality_rules` | DLT Expectations — bad rows dropped automatically |
# MAGIC | `silver_transforms` | Column trimming, standardization, computed columns |
# MAGIC | `target_table_prefix` | Names the output tables (`bronze_X`, `silver_X`, `gold_X`) |

# COMMAND ----------

import json
from pyspark.sql import functions as F

try:
    from pyspark import pipelines as dp
except ImportError:
    import dlt as dp

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load Configuration

# COMMAND ----------

source_name = spark.conf.get("source_name", "clinical_adverse_events")
config_table = spark.conf.get("config_table")

config_row = spark.sql(f"""
    SELECT * FROM {config_table}
    WHERE source_name = '{source_name}' AND is_active = true
""").first()

if not config_row:
    raise ValueError(f"No active config found for source '{source_name}' in {config_table}")

cfg = config_row.asDict()
SOURCE_PATH = cfg["source_path"]
FILE_FORMAT = cfg["file_format"]
TARGET_CATALOG = cfg["target_catalog"]
TARGET_SCHEMA = cfg["target_schema"]
TABLE_PREFIX = cfg["target_table_prefix"]
PRIMARY_KEYS = cfg["primary_keys"]
PARTITION_COL = cfg.get("partition_columns", "")
QUALITY_RULES = json.loads(cfg.get("quality_rules", "{}"))
SILVER_TRANSFORMS = json.loads(cfg.get("silver_transforms", "{}"))

print(f"Source:       {source_name}")
print(f"Format:       {FILE_FORMAT}")
print(f"Path:         {SOURCE_PATH}")
print(f"Tables:       bronze_{TABLE_PREFIX} → silver_{TABLE_PREFIX} → gold_{TABLE_PREFIX}_summary")
print(f"DQ rules:     {list(QUALITY_RULES.keys())}")
print(f"Transforms:   trim={SILVER_TRANSFORMS.get('trim_columns', [])}, "
      f"upper={SILVER_TRANSFORMS.get('uppercase_columns', [])}, "
      f"add={list(SILVER_TRANSFORMS.get('add_columns', {}).keys())}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze Layer — Auto Loader Ingestion
# MAGIC
# MAGIC Reads raw files from the landing zone using `cloudFiles` (Auto Loader).
# MAGIC Handles **CSV, JSON, and Parquet** — determined by config. Adds audit columns for traceability.

# COMMAND ----------

@dp.table(
    name=f"bronze_{TABLE_PREFIX}",
    comment=f"Raw ingestion of {source_name} via Auto Loader"
)
def bronze_table():
    reader = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", FILE_FORMAT)
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
    )

    if FILE_FORMAT == "csv":
        reader = (
            reader
            .option("header", "true")
            .option("inferSchema", "true")
        )

    return (
        reader
        .load(SOURCE_PATH)
        .withColumn("_bronze_ingestion_time", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_source_name", F.lit(source_name))
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver Layer — Quality Checks + Transforms
# MAGIC
# MAGIC Two things happen here, **both driven entirely by the config table:**
# MAGIC 1. **DLT Expectations** from `quality_rules` — rows failing validation are dropped
# MAGIC 2. **Column transforms** from `silver_transforms` — trim, uppercase, computed columns

# COMMAND ----------

def _silver_logic():
    """Silver transform logic: clean, validate, enrich from config."""
    df = spark.readStream.table(f"bronze_{TABLE_PREFIX}")

    trim_cols = SILVER_TRANSFORMS.get("trim_columns", [])
    for col_name in trim_cols:
        if col_name in df.columns:
            df = df.withColumn(col_name, F.trim(F.col(col_name)))

    upper_cols = SILVER_TRANSFORMS.get("uppercase_columns", [])
    for col_name in upper_cols:
        if col_name in df.columns:
            df = df.withColumn(col_name, F.upper(F.col(col_name)))

    add_cols = SILVER_TRANSFORMS.get("add_columns", {})
    for col_name, col_expr in add_cols.items():
        df = df.withColumn(col_name, F.expr(col_expr))

    df = df.withColumn("_silver_processing_time", F.current_timestamp())

    return df

# Apply DQ expectations dynamically from config, then register as table
for rule_name, rule_expr in QUALITY_RULES.items():
    _silver_logic = dp.expect_or_drop(rule_name, rule_expr)(_silver_logic)

dp.table(
    name=f"silver_{TABLE_PREFIX}",
    comment=f"Cleaned and validated {source_name} with DQ expectations applied"
)(_silver_logic)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold Layer — Business Aggregations
# MAGIC
# MAGIC Source-specific materialized views for business consumption.
# MAGIC New sources get a generic summary; add custom aggregations as business needs grow.

# COMMAND ----------

if source_name == "clinical_adverse_events":
    @dp.materialized_view(
        name=f"gold_{TABLE_PREFIX}_summary",
        comment="Adverse event summary by trial, severity, and country"
    )
    def gold_clinical_ae():
        return (
            spark.read.table(f"silver_{TABLE_PREFIX}")
            .groupBy("trial_id", "severity", "site_country")
            .agg(
                F.count("event_id").alias("event_count"),
                F.countDistinct("patient_id").alias("patient_count"),
                F.max("event_date").alias("latest_event_date"),
            )
            .withColumn("_gold_refresh_time", F.current_timestamp())
        )

elif source_name == "lab_results":
    @dp.materialized_view(
        name=f"gold_{TABLE_PREFIX}_summary",
        comment="Lab results summary with abnormal rates by test and trial"
    )
    def gold_lab_results():
        return (
            spark.read.table(f"silver_{TABLE_PREFIX}")
            .groupBy("trial_id", "test_name")
            .agg(
                F.count("lab_result_id").alias("total_results"),
                F.avg("result_value").alias("avg_result"),
                F.stddev("result_value").alias("stddev_result"),
                F.sum(F.when(F.col("is_abnormal") == True, 1).otherwise(0)).alias("abnormal_count"),
                F.sum(F.when(F.col("is_critical") == True, 1).otherwise(0)).alias("critical_count"),
            )
            .withColumn("abnormal_rate", F.round(F.col("abnormal_count") / F.col("total_results"), 4))
            .withColumn("_gold_refresh_time", F.current_timestamp())
        )

elif source_name == "manufacturing_quality":
    @dp.materialized_view(
        name=f"gold_{TABLE_PREFIX}_summary",
        comment="Manufacturing quality metrics by product and site"
    )
    def gold_mfg_quality():
        return (
            spark.read.table(f"silver_{TABLE_PREFIX}")
            .groupBy("product_name", "manufacturing_site")
            .agg(
                F.count("batch_id").alias("total_batches"),
                F.avg("purity_pct").alias("avg_purity"),
                F.avg("yield_pct").alias("avg_yield"),
                F.avg("endotoxin_level_eu_ml").alias("avg_endotoxin"),
                F.sum(F.when(F.col("meets_spec") == True, 1).otherwise(0)).alias("in_spec_count"),
                F.sum(F.when(F.col("qa_status") == "REJECTED", 1).otherwise(0)).alias("rejected_count"),
            )
            .withColumn("in_spec_rate", F.round(F.col("in_spec_count") / F.col("total_batches"), 4))
            .withColumn("_gold_refresh_time", F.current_timestamp())
        )

elif source_name == "supply_chain_shipments":
    @dp.materialized_view(
        name=f"gold_{TABLE_PREFIX}_summary",
        comment="Shipment metrics by product, destination, and carrier"
    )
    def gold_supply_chain():
        return (
            spark.read.table(f"silver_{TABLE_PREFIX}")
            .groupBy("product_name", "destination_region", "carrier")
            .agg(
                F.count("shipment_id").alias("total_shipments"),
                F.sum("quantity_units").alias("total_units"),
                F.sum(F.when(F.col("is_delayed") == True, 1).otherwise(0)).alias("delayed_count"),
                F.sum(F.when(F.col("is_cold_chain") == True, 1).otherwise(0)).alias("cold_chain_count"),
                F.avg("expected_delivery_days").alias("avg_expected_days"),
            )
            .withColumn("delay_rate", F.round(F.col("delayed_count") / F.col("total_shipments"), 4))
            .withColumn("_gold_refresh_time", F.current_timestamp())
        )

elif source_name == "equipment_sensors":
    @dp.materialized_view(
        name=f"gold_{TABLE_PREFIX}_summary",
        comment="Equipment sensor metrics by facility and equipment type"
    )
    def gold_equip_sensors():
        return (
            spark.read.table(f"silver_{TABLE_PREFIX}")
            .groupBy("facility_code", "equipment_name")
            .agg(
                F.count("sensor_reading_id").alias("total_readings"),
                F.avg("temperature").alias("avg_temperature"),
                F.avg("pressure").alias("avg_pressure"),
                F.avg("vibration_level").alias("avg_vibration"),
                F.sum(F.when(F.col("is_anomaly") == True, 1).otherwise(0)).alias("anomaly_count"),
                F.sum(F.when(F.col("maintenance_flag") == "URGENT", 1).otherwise(0)).alias("urgent_maintenance_count"),
            )
            .withColumn("anomaly_rate", F.round(F.col("anomaly_count") / F.col("total_readings"), 4))
            .withColumn("_gold_refresh_time", F.current_timestamp())
        )

else:
    @dp.materialized_view(
        name=f"gold_{TABLE_PREFIX}_summary",
        comment=f"Generic summary for {source_name}"
    )
    def gold_generic():
        return (
            spark.read.table(f"silver_{TABLE_PREFIX}")
            .agg(F.count("*").alias("row_count"))
            .withColumn("source_name", F.lit(source_name))
            .withColumn("_gold_refresh_time", F.current_timestamp())
        )
