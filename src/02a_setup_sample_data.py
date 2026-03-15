# Databricks notebook source
# MAGIC %md
# MAGIC # Setup: Metadata-Driven Pipeline Demo
# MAGIC
# MAGIC **Run once before the demo.** Re-running is safe (idempotent).
# MAGIC
# MAGIC Creates:
# MAGIC 1. Schema and landing zone volume in Unity Catalog
# MAGIC 2. `ingestion_config` table — the metadata control plane (3 initial sources)
# MAGIC 3. 155K synthetic pharma records across 3 formats:
# MAGIC    - Clinical Adverse Events — **50K CSV** records
# MAGIC    - Laboratory Results — **75K JSON** records
# MAGIC    - Manufacturing Quality — **30K Parquet** records

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

dbutils.widgets.text("catalog", "", "Catalog")
dbutils.widgets.text("schema", "sdp_ingestion", "Schema")

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
VOLUME = "landing_zone"
LANDING_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"

assert CATALOG, "catalog widget must be set"

print(f"Catalog:      {CATALOG}")
print(f"Schema:       {SCHEMA}")
print(f"Landing Path: {LANDING_PATH}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Create Schema and Volume

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.{VOLUME}")

print(f"Schema {CATALOG}.{SCHEMA} and volume {VOLUME} ready.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Create Metadata Config Table

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {CATALOG}.{SCHEMA}.ingestion_config (
    source_name         STRING      COMMENT 'Unique source identifier',
    source_path         STRING      COMMENT 'Landing zone path',
    file_format         STRING      COMMENT 'csv, json, or parquet',
    target_catalog      STRING      COMMENT 'Target catalog for output tables',
    target_schema       STRING      COMMENT 'Target schema for output tables',
    target_table_prefix STRING      COMMENT 'Prefix for bronze/silver/gold table names',
    primary_keys        STRING      COMMENT 'Primary key column(s)',
    partition_columns   STRING      COMMENT 'Columns to partition/cluster by',
    quality_rules       STRING      COMMENT 'JSON map of DQ rule name to SQL expression',
    silver_transforms   STRING      COMMENT 'JSON with trim_columns, uppercase_columns, add_columns',
    is_active           BOOLEAN     COMMENT 'Whether this source should be processed',
    owner_team          STRING      COMMENT 'Team responsible for this source',
    sla_hours           INT         COMMENT 'Data freshness SLA in hours',
    created_date        STRING      COMMENT 'When this config was created',
    last_modified_date  STRING      COMMENT 'When this config was last modified'
)
USING DELTA
COMMENT 'Metadata-driven ingestion: each row fully defines a data source and how to process it through bronze/silver/gold'
""")

print("Config table created.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Generate Synthetic Data

# COMMAND ----------

# MAGIC %pip install faker
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
VOLUME = "landing_zone"
LANDING_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"

# COMMAND ----------

import json
import random
from datetime import date, datetime, timedelta
from faker import Faker
from pyspark.sql import Row
from pyspark.sql.types import *

fake = Faker()
Faker.seed(42)
random.seed(42)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3a. Clinical Trial Adverse Events (CSV) — 50,000 records

# COMMAND ----------

SEVERITIES = ["Mild", "Moderate", "Severe", "Life-threatening"]
CAUSALITIES = ["Definite", "Probable", "Possible", "Unlikely", "Unrelated"]
OUTCOMES = ["Recovered", "Recovering", "Not Recovered", "Fatal", "Unknown"]
ADVERSE_EVENTS = [
    "Headache", "Nausea", "Fatigue", "Dizziness", "Rash", "Diarrhea",
    "Insomnia", "Arthralgia", "Pyrexia", "Cough", "Injection site reaction",
    "Elevated ALT", "Neutropenia", "Thrombocytopenia", "Anaphylaxis",
    "Myalgia", "Vomiting", "Abdominal pain", "Back pain", "Hypertension"
]
COUNTRIES = ["US", "UK", "Germany", "France", "Japan", "India", "Brazil", "Australia", "Canada", "Italy"]

ae_rows = []
for i in range(1, 50001):
    event_date = fake.date_between(start_date=date(2023, 1, 1), end_date=date(2025, 12, 31))
    ae_rows.append(Row(
        event_id=f"AE-{i:07d}",
        trial_id=f"TRIAL-{random.randint(1, 25):03d}",
        patient_id=f"PAT-{random.randint(1, 8000):06d}",
        event_date=str(event_date),
        adverse_event=random.choice(ADVERSE_EVENTS),
        severity=random.choices(SEVERITIES, weights=[40, 30, 20, 10])[0],
        causality=random.choice(CAUSALITIES),
        outcome=random.choices(OUTCOMES, weights=[40, 25, 15, 5, 15])[0],
        site_country=random.choice(COUNTRIES),
        ingestion_timestamp=str(datetime.now()),
    ))

ae_schema = StructType([
    StructField("event_id", StringType()),
    StructField("trial_id", StringType()),
    StructField("patient_id", StringType()),
    StructField("event_date", StringType()),
    StructField("adverse_event", StringType()),
    StructField("severity", StringType()),
    StructField("causality", StringType()),
    StructField("outcome", StringType()),
    StructField("site_country", StringType()),
    StructField("ingestion_timestamp", StringType()),
])

ae_df = spark.createDataFrame(ae_rows, schema=ae_schema)
ae_path = f"{LANDING_PATH}/clinical_adverse_events"
ae_df.repartition(4).write.mode("overwrite").option("header", "true").csv(ae_path)
print(f"Clinical adverse events: {len(ae_rows)} records → {ae_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3b. Laboratory Results (JSON) — 75,000 records

# COMMAND ----------

TEST_NAMES = [
    ("HbA1c", "%", 4.0, 5.6),
    ("Total Cholesterol", "mg/dL", 125, 200),
    ("LDL Cholesterol", "mg/dL", 0, 100),
    ("HDL Cholesterol", "mg/dL", 40, 60),
    ("ALT", "U/L", 7, 56),
    ("AST", "U/L", 10, 40),
    ("Creatinine", "mg/dL", 0.7, 1.3),
    ("WBC", "x10^9/L", 4.5, 11.0),
    ("Hemoglobin", "g/dL", 12.0, 17.5),
    ("Platelet Count", "x10^9/L", 150, 400),
    ("CRP", "mg/L", 0, 10),
    ("TSH", "mIU/L", 0.4, 4.0),
]
LAB_VENDORS = ["LabCorp", "Quest Diagnostics", "Eurofins", "Covance", "ICON"]

lab_records = []
for i in range(1, 75001):
    test_name, unit, ref_low, ref_high = random.choice(TEST_NAMES)
    spread = ref_high - ref_low
    result_value = round(random.gauss((ref_low + ref_high) / 2, spread * 0.3), 2)
    result_value = max(0, result_value)

    if result_value < ref_low:
        flag = "LOW"
    elif result_value > ref_high:
        flag = "HIGH" if result_value <= ref_high * 1.5 else "CRITICAL"
    else:
        flag = "NORMAL"

    collection_date = fake.date_between(start_date=date(2023, 1, 1), end_date=date(2025, 12, 31))
    lab_records.append({
        "lab_result_id": f"LAB-{i:08d}",
        "patient_id": f"PAT-{random.randint(1, 8000):06d}",
        "trial_id": f"TRIAL-{random.randint(1, 25):03d}",
        "collection_date": str(collection_date),
        "test_name": test_name,
        "result_value": result_value,
        "unit": unit,
        "reference_low": ref_low,
        "reference_high": ref_high,
        "flag": flag,
        "lab_vendor": random.choice(LAB_VENDORS),
        "ingestion_timestamp": str(datetime.now()),
    })

lab_path = f"{LANDING_PATH}/lab_results"
dbutils.fs.mkdirs(lab_path)

chunk_size = 25000
for chunk_idx in range(0, len(lab_records), chunk_size):
    chunk = lab_records[chunk_idx:chunk_idx + chunk_size]
    json_lines = "\n".join(json.dumps(r) for r in chunk)
    dbutils.fs.put(f"{lab_path}/lab_results_part{chunk_idx // chunk_size}.json", json_lines, overwrite=True)

print(f"Laboratory results: {len(lab_records)} records → {lab_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3c. Manufacturing Quality Data (Parquet) — 30,000 records

# COMMAND ----------

PRODUCTS = ["Nucala", "Benlysta", "Trelegy Ellipta", "Dovato", "Shingrix", "Arexvy"]
MFG_SITES = ["Philadelphia", "Ware (UK)", "Singapore", "Cork (Ireland)", "Barnard Castle (UK)"]
STEPS = ["Fermentation", "Purification", "Formulation", "Fill-Finish", "Packaging", "QC Release"]
QA_STATUSES = ["Released", "Under Review", "Rejected", "On Hold"]

mfg_rows = []
for i in range(1, 30001):
    prod_date = fake.date_between(start_date=date(2023, 1, 1), end_date=date(2025, 12, 31))
    purity = round(random.gauss(98.5, 1.2), 2)
    ph = round(random.gauss(7.0, 0.3), 2)
    endotoxin = round(random.expovariate(1 / 0.5), 3)
    batch_size = random.choice([50, 100, 200, 500, 1000, 2000])
    yield_pct = round(random.gauss(85, 8), 1)

    if purity >= 97 and ph >= 6.5 and ph <= 7.5 and endotoxin < 5.0:
        qa_status = random.choices(["Released", "Under Review"], weights=[85, 15])[0]
    else:
        qa_status = random.choices(["Rejected", "On Hold", "Under Review"], weights=[40, 30, 30])[0]

    mfg_rows.append(Row(
        batch_id=f"BATCH-{i:07d}",
        product_name=random.choice(PRODUCTS),
        manufacturing_site=random.choice(MFG_SITES),
        production_date=str(prod_date),
        production_step=random.choice(STEPS),
        purity_pct=min(100.0, max(0.0, purity)),
        ph_level=max(0.0, ph),
        endotoxin_level_eu_ml=max(0.0, endotoxin),
        batch_size_liters=batch_size,
        yield_pct=min(100.0, max(0.0, yield_pct)),
        qa_status=qa_status,
        deviation_notes="" if qa_status == "Released" else fake.sentence(nb_words=8),
        ingestion_timestamp=str(datetime.now()),
    ))

mfg_schema = StructType([
    StructField("batch_id", StringType()),
    StructField("product_name", StringType()),
    StructField("manufacturing_site", StringType()),
    StructField("production_date", StringType()),
    StructField("production_step", StringType()),
    StructField("purity_pct", DoubleType()),
    StructField("ph_level", DoubleType()),
    StructField("endotoxin_level_eu_ml", DoubleType()),
    StructField("batch_size_liters", IntegerType()),
    StructField("yield_pct", DoubleType()),
    StructField("qa_status", StringType()),
    StructField("deviation_notes", StringType()),
    StructField("ingestion_timestamp", StringType()),
])

mfg_df = spark.createDataFrame(mfg_rows, schema=mfg_schema)
mfg_path = f"{LANDING_PATH}/manufacturing_quality"
mfg_df.repartition(4).write.mode("overwrite").parquet(mfg_path)
print(f"Manufacturing quality: {len(mfg_rows)} records → {mfg_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Populate Config Table (3 initial sources)

# COMMAND ----------

spark.sql(f"DELETE FROM {CATALOG}.{SCHEMA}.ingestion_config")

spark.sql(f"""
INSERT INTO {CATALOG}.{SCHEMA}.ingestion_config VALUES
(
    'clinical_adverse_events',
    '{LANDING_PATH}/clinical_adverse_events',
    'csv',
    '{CATALOG}',
    '{SCHEMA}',
    'clinical_ae',
    'event_id',
    'event_date',
    '{{"valid_event_id": "event_id IS NOT NULL", "valid_patient": "patient_id IS NOT NULL", "valid_severity": "severity IN (\\'Mild\\', \\'Moderate\\', \\'Severe\\', \\'Life-threatening\\')"}}',
    '{{"trim_columns": ["adverse_event", "outcome", "causality"], "uppercase_columns": ["site_country"], "add_columns": {{"severity_score": "CASE severity WHEN \\'Life-threatening\\' THEN 4 WHEN \\'Severe\\' THEN 3 WHEN \\'Moderate\\' THEN 2 WHEN \\'Mild\\' THEN 1 ELSE 0 END"}}}}',
    true,
    'Clinical Data Management',
    24,
    '2026-03-15',
    '2026-03-15'
),
(
    'lab_results',
    '{LANDING_PATH}/lab_results',
    'json',
    '{CATALOG}',
    '{SCHEMA}',
    'lab_results',
    'lab_result_id',
    'collection_date',
    '{{"valid_lab_id": "lab_result_id IS NOT NULL", "valid_patient": "patient_id IS NOT NULL", "valid_result": "result_value IS NOT NULL AND result_value >= 0"}}',
    '{{"trim_columns": ["test_name", "lab_vendor"], "uppercase_columns": ["flag"], "add_columns": {{"is_abnormal": "CASE WHEN flag IN (\\'HIGH\\', \\'LOW\\', \\'CRITICAL\\') THEN true ELSE false END", "is_critical": "CASE WHEN flag = \\'CRITICAL\\' THEN true ELSE false END"}}}}',
    true,
    'Lab Data Management',
    12,
    '2026-03-15',
    '2026-03-15'
),
(
    'manufacturing_quality',
    '{LANDING_PATH}/manufacturing_quality',
    'parquet',
    '{CATALOG}',
    '{SCHEMA}',
    'mfg_quality',
    'batch_id',
    'production_date',
    '{{"valid_batch_id": "batch_id IS NOT NULL", "valid_purity": "purity_pct >= 0 AND purity_pct <= 100", "valid_ph": "ph_level >= 0 AND ph_level <= 14", "valid_endotoxin": "endotoxin_level_eu_ml >= 0"}}',
    '{{"trim_columns": ["product_name", "manufacturing_site", "qa_status"], "uppercase_columns": ["qa_status"], "add_columns": {{"meets_spec": "CASE WHEN purity_pct >= 97 AND ph_level BETWEEN 6.5 AND 7.5 AND endotoxin_level_eu_ml < 5.0 THEN true ELSE false END"}}}}',
    true,
    'Manufacturing QA',
    48,
    '2026-03-15',
    '2026-03-15'
)
""")

print("Config table populated with 3 sources.")
display(spark.sql(f"""
    SELECT source_name, file_format, target_table_prefix, primary_keys, is_active, owner_team, sla_hours
    FROM {CATALOG}.{SCHEMA}.ingestion_config
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Setup Complete
# MAGIC
# MAGIC | Component | Details |
# MAGIC |-----------|---------|
# MAGIC | Config table | `<catalog>.<schema>.ingestion_config` — 3 sources |
# MAGIC | Clinical AEs | 50,000 CSV records |
# MAGIC | Lab Results | 75,000 JSON records |
# MAGIC | Mfg Quality | 30,000 Parquet records |
# MAGIC | Landing zone | `/Volumes/<catalog>/<schema>/landing_zone/` |

# COMMAND ----------

print("=" * 60)
print("SETUP COMPLETE")
print("=" * 60)
print(f"\nConfig table: {CATALOG}.{SCHEMA}.ingestion_config")
print(f"Landing zone: {LANDING_PATH}/")
print()

sources = spark.sql(f"SELECT source_name, file_format, owner_team, sla_hours FROM {CATALOG}.{SCHEMA}.ingestion_config ORDER BY source_name").collect()
for s in sources:
    print(f"  ✓ {s.source_name:30s} ({s.file_format:8s})  owner={s.owner_team}, SLA={s.sla_hours}h")

for subdir in ["clinical_adverse_events", "lab_results", "manufacturing_quality"]:
    files = dbutils.fs.ls(f"{LANDING_PATH}/{subdir}")
    print(f"  ✓ {subdir}: {len(files)} file(s) in landing zone")
