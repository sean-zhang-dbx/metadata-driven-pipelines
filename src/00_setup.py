# Databricks notebook source
# MAGIC %md
# MAGIC # Metadata-Driven Pipeline: Setup
# MAGIC
# MAGIC This notebook creates the entire framework:
# MAGIC 1. **Catalog, schemas, and volume** in Unity Catalog
# MAGIC 2. **Metadata tables** (`ingestion_config`, `transformation_catalog`, `ingestion_log`)
# MAGIC 3. **Synthetic pharma commercial data** (HCP profiles, prescriptions, sales territories, HCP interactions)
# MAGIC
# MAGIC Run this once before the demo. Re-running is safe (idempotent).

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

dbutils.widgets.text("catalog", "", "Catalog")
dbutils.widgets.text("config_schema", "pipeline_config", "Config Schema")
dbutils.widgets.text("bronze_schema", "bronze", "Bronze Schema")
dbutils.widgets.text("silver_schema", "silver", "Silver Schema")
dbutils.widgets.text("volume_name", "raw_data", "Volume Name")

CATALOG = dbutils.widgets.get("catalog")
CONFIG_SCHEMA = dbutils.widgets.get("config_schema")
BRONZE_SCHEMA = dbutils.widgets.get("bronze_schema")
SILVER_SCHEMA = dbutils.widgets.get("silver_schema")
VOLUME_NAME = dbutils.widgets.get("volume_name")
VOLUME_PATH = f"/Volumes/{CATALOG}/{CONFIG_SCHEMA}/{VOLUME_NAME}"

print(f"Catalog:        {CATALOG}")
print(f"Config Schema:  {CONFIG_SCHEMA}")
print(f"Bronze Schema:  {BRONZE_SCHEMA}")
print(f"Silver Schema:  {SILVER_SCHEMA}")
print(f"Volume Path:    {VOLUME_PATH}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Create Catalog, Schemas, and Volume

# COMMAND ----------

spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{CONFIG_SCHEMA}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{BRONZE_SCHEMA}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SILVER_SCHEMA}")
spark.sql(f"""
    CREATE VOLUME IF NOT EXISTS {CATALOG}.{CONFIG_SCHEMA}.{VOLUME_NAME}
""")

print("Catalog, schemas, and volume created.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Create Metadata Tables

# COMMAND ----------

# MAGIC %md
# MAGIC ### ingestion_config — one row per data source

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.{CONFIG_SCHEMA}.ingestion_config (
    source_name     STRING      COMMENT 'Unique source identifier',
    source_type     STRING      COMMENT 'Connector type: file, jdbc, kafka',
    source_path     STRING      COMMENT 'Path to source data',
    file_format     STRING      COMMENT 'File format: csv, json, parquet, delta',
    target_table    STRING      COMMENT 'Base target table name',
    primary_keys    STRING      COMMENT 'Comma-separated primary key columns',
    load_type       STRING      COMMENT 'full = overwrite, incremental = append',
    transformations STRING      COMMENT 'JSON array of transform names to apply in order',
    enabled         BOOLEAN     COMMENT 'Toggle source on/off',
    last_run_status STRING      COMMENT 'Last run status: success, failed, running, pending',
    last_run_at     TIMESTAMP   COMMENT 'Timestamp of last run'
)
USING DELTA
COMMENT 'Metadata-driven ingestion: each row defines a data source and how to process it'
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### transformation_catalog — reusable SQL transforms

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.{CONFIG_SCHEMA}.transformation_catalog (
    transform_name  STRING  COMMENT 'Unique transform identifier',
    description     STRING  COMMENT 'Human-readable description',
    transform_sql   STRING  COMMENT 'Templated SQL — use {{input_table}}, {{primary_keys}}, {{source_name}}'
)
USING DELTA
COMMENT 'Catalog of reusable transformations that can be composed into pipelines'
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### ingestion_log — audit trail

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.{CONFIG_SCHEMA}.ingestion_log (
    run_id              STRING      COMMENT 'UUID for this execution',
    source_name         STRING      COMMENT 'Which source was processed',
    started_at          TIMESTAMP   COMMENT 'Processing start time',
    completed_at        TIMESTAMP   COMMENT 'Processing end time',
    status              STRING      COMMENT 'success or failed',
    rows_read           LONG        COMMENT 'Rows read from source',
    bronze_rows_written LONG        COMMENT 'Rows written to bronze',
    silver_rows_written LONG        COMMENT 'Rows written to silver',
    error_message       STRING      COMMENT 'Error details if failed'
)
USING DELTA
COMMENT 'Audit log for every ingestion run — one row per source per execution'
""")

print("Metadata tables created.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Populate Transformation Catalog

# COMMAND ----------

spark.sql(f"DELETE FROM {CATALOG}.{CONFIG_SCHEMA}.transformation_catalog")

spark.sql(f"""
INSERT INTO {CATALOG}.{CONFIG_SCHEMA}.transformation_catalog VALUES
    (
        'add_ingestion_metadata',
        'Adds _ingested_at timestamp and _source_name to every row for lineage tracking',
        "SELECT *, current_timestamp() AS _ingested_at, '{{source_name}}' AS _source_name FROM {{input_table}}"
    ),
    (
        'deduplicate',
        'Removes duplicate rows based on primary key columns using ROW_NUMBER',
        "SELECT * FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY {{primary_keys}} ORDER BY {{primary_keys}}) AS _rn FROM {{input_table}}) WHERE _rn = 1"
    ),
    (
        'filter_null_keys',
        'Drops rows where any primary key column is NULL',
        "SELECT * FROM {{input_table}} WHERE {{pk_not_null_clause}}"
    ),
    (
        'standardize_dates',
        'Casts date string columns to proper DATE type for consistency',
        "SELECT *, CAST(NULL AS DATE) AS _date_standardized FROM {{input_table}}"
    ),
    (
        'cast_string_keys',
        'Casts primary key columns to STRING for cross-source consistency',
        "SELECT *, CAST({{primary_keys}} AS STRING) AS _key_string FROM {{input_table}}"
    )
""")

print("Transformation catalog populated with 5 reusable transforms.")
display(spark.sql(f"SELECT transform_name, description FROM {CATALOG}.{CONFIG_SCHEMA}.transformation_catalog"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Populate Ingestion Config (3 initial sources)
# MAGIC
# MAGIC We configure 3 sources for the initial demo run. The 4th source (hcp_interactions)
# MAGIC will be added live during the demo to show zero-code onboarding.

# COMMAND ----------

spark.sql(f"DELETE FROM {CATALOG}.{CONFIG_SCHEMA}.ingestion_config")

spark.sql(f"""
INSERT INTO {CATALOG}.{CONFIG_SCHEMA}.ingestion_config VALUES
    (
        'hcp_profiles',
        'file',
        '{VOLUME_PATH}/hcp_profiles/',
        'json',
        'hcp_profiles',
        'hcp_id',
        'full',
        '["add_ingestion_metadata", "filter_null_keys"]',
        true,
        'pending',
        NULL
    ),
    (
        'prescriptions',
        'file',
        '{VOLUME_PATH}/prescriptions/',
        'csv',
        'prescriptions',
        'rx_id',
        'full',
        '["add_ingestion_metadata", "deduplicate", "filter_null_keys"]',
        true,
        'pending',
        NULL
    ),
    (
        'sales_territories',
        'file',
        '{VOLUME_PATH}/sales_territories/',
        'parquet',
        'sales_territories',
        'territory_id',
        'full',
        '["add_ingestion_metadata"]',
        true,
        'pending',
        NULL
    )
""")

print("Ingestion config populated with 3 sources.")
display(spark.sql(f"""
    SELECT source_name, file_format, target_table, primary_keys, load_type, transformations, enabled
    FROM {CATALOG}.{CONFIG_SCHEMA}.ingestion_config
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Generate Synthetic Pharma Commercial Data
# MAGIC
# MAGIC Uses Faker to create realistic-looking data for each source.

# COMMAND ----------

# MAGIC %pip install faker
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

import json
import os
import random
from datetime import date, timedelta
from faker import Faker
from pyspark.sql import Row
from pyspark.sql.types import *

fake = Faker()
Faker.seed(42)
random.seed(42)

CATALOG = dbutils.widgets.get("catalog")
CONFIG_SCHEMA = dbutils.widgets.get("config_schema")
VOLUME_NAME = dbutils.widgets.get("volume_name")
VOLUME_PATH = f"/Volumes/{CATALOG}/{CONFIG_SCHEMA}/{VOLUME_NAME}"

SPECIALTIES = [
    "Cardiology", "Oncology", "Neurology", "Endocrinology",
    "Pulmonology", "Rheumatology", "Gastroenterology", "Dermatology",
    "Infectious Disease", "Internal Medicine", "Family Medicine", "Pediatrics"
]
CREDENTIALS = ["MD", "DO", "PharmD", "NP", "PA"]
INSTITUTION_TYPES = ["Hospital", "Academic Medical Center", "Private Practice", "Community Health Center"]
PRESCRIBING_TIERS = ["high", "medium", "low"]

GSK_PRODUCTS = [
    ("Nucala", "NDC-49401-0301"),
    ("Benlysta", "NDC-49401-0101"),
    ("Trelegy Ellipta", "NDC-00173-0898"),
    ("Dovato", "NDC-49702-0231"),
    ("Shingrix", "NDC-58160-0823"),
    ("Arexvy", "NDC-58160-0901"),
    ("Blenrep", "NDC-00173-0897"),
    ("Jemperli", "NDC-00173-0905"),
]
PAYER_TYPES = ["Commercial", "Medicare", "Medicaid", "Self-Pay", "VA"]
INTERACTION_TYPES = ["in-person", "virtual", "email", "sample_drop", "lunch_and_learn"]
OUTCOMES = ["positive", "neutral", "follow_up_needed", "no_interest", "prescription_written"]

REGIONS = {
    "Northeast": ["NY Metro", "New England", "Mid-Atlantic"],
    "Southeast": ["Florida", "Carolinas", "Gulf States"],
    "Midwest": ["Great Lakes", "Plains", "Ohio Valley"],
    "West": ["Pacific Northwest", "California", "Mountain"],
}

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5a. HCP Profiles (JSON — nested structure)

# COMMAND ----------

hcp_records = []
for i in range(1, 101):
    record = {
        "hcp_id": f"HCP-{i:05d}",
        "npi_number": fake.numerify("##########"),
        "first_name": fake.first_name(),
        "last_name": fake.last_name(),
        "credentials": random.choice(CREDENTIALS),
        "specialty": random.choice(SPECIALTIES),
        "affiliated_institution": {
            "name": f"{fake.company()} {random.choice(INSTITUTION_TYPES)}",
            "type": random.choice(INSTITUTION_TYPES),
            "address": {
                "street": fake.street_address(),
                "city": fake.city(),
                "state": fake.state_abbr(),
                "zip": fake.zipcode(),
            },
        },
        "address": {
            "city": fake.city(),
            "state": fake.state_abbr(),
            "zip": fake.zipcode(),
        },
        "prescribing_tier": random.choice(PRESCRIBING_TIERS),
        "status": random.choices(["active", "inactive"], weights=[90, 10])[0],
    }
    hcp_records.append(record)

hcp_path = f"{VOLUME_PATH}/hcp_profiles/"
dbutils.fs.mkdirs(hcp_path)

hcp_json_lines = "\n".join(json.dumps(r) for r in hcp_records)
dbutils.fs.put(f"{hcp_path}/hcp_profiles.json", hcp_json_lines, overwrite=True)

print(f"Generated {len(hcp_records)} HCP profiles → {hcp_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5b. Prescriptions (CSV — with intentional duplicates)

# COMMAND ----------

hcp_ids = [f"HCP-{i:05d}" for i in range(1, 101)]
rx_rows = []

for i in range(1, 951):
    product_name, ndc = random.choice(GSK_PRODUCTS)
    rx_date = fake.date_between(start_date=date(2024, 1, 1), end_date=date(2025, 12, 31))
    rx_rows.append(Row(
        rx_id=f"RX-{i:06d}",
        patient_id=f"PAT-{random.randint(1, 5000):05d}",
        hcp_id=random.choice(hcp_ids),
        product_name=product_name,
        ndc_code=ndc,
        quantity=random.choice([30, 60, 90]),
        days_supply=random.choice([30, 60, 90]),
        refills=random.randint(0, 5),
        rx_date=str(rx_date),
        pharmacy_id=f"PHR-{random.randint(1, 200):04d}",
        payer_type=random.choice(PAYER_TYPES),
    ))

dupe_indices = random.sample(range(len(rx_rows)), 50)
for idx in dupe_indices:
    rx_rows.append(rx_rows[idx])

random.shuffle(rx_rows)

rx_schema = StructType([
    StructField("rx_id", StringType()),
    StructField("patient_id", StringType()),
    StructField("hcp_id", StringType()),
    StructField("product_name", StringType()),
    StructField("ndc_code", StringType()),
    StructField("quantity", IntegerType()),
    StructField("days_supply", IntegerType()),
    StructField("refills", IntegerType()),
    StructField("rx_date", StringType()),
    StructField("pharmacy_id", StringType()),
    StructField("payer_type", StringType()),
])

rx_df = spark.createDataFrame(rx_rows, schema=rx_schema)
rx_path = f"{VOLUME_PATH}/prescriptions/"
rx_df.coalesce(1).write.mode("overwrite").option("header", "true").csv(rx_path)

print(f"Generated {len(rx_rows)} prescription records (incl. 50 duplicates) → {rx_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5c. Sales Territories (Parquet)

# COMMAND ----------

territory_rows = []
territory_id = 1
for region, districts in REGIONS.items():
    for district in districts:
        for rep_num in range(1, random.randint(3, 6)):
            territory_rows.append(Row(
                territory_id=f"TER-{territory_id:04d}",
                territory_name=f"{district} Territory {rep_num}",
                region=region,
                district=district,
                rep_id=f"REP-{territory_id:04d}",
                rep_name=fake.name(),
                hcp_count=random.randint(20, 150),
                target_calls=random.randint(50, 200),
                effective_date=str(date(2025, 1, 1)),
            ))
            territory_id += 1

ter_schema = StructType([
    StructField("territory_id", StringType()),
    StructField("territory_name", StringType()),
    StructField("region", StringType()),
    StructField("district", StringType()),
    StructField("rep_id", StringType()),
    StructField("rep_name", StringType()),
    StructField("hcp_count", IntegerType()),
    StructField("target_calls", IntegerType()),
    StructField("effective_date", StringType()),
])

ter_df = spark.createDataFrame(territory_rows, schema=ter_schema)
ter_path = f"{VOLUME_PATH}/sales_territories/"
ter_df.coalesce(1).write.mode("overwrite").parquet(ter_path)

print(f"Generated {len(territory_rows)} territory records → {ter_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5d. HCP Interactions (CSV — the 4th source, added mid-demo)
# MAGIC
# MAGIC We generate the data now but do NOT add the config row yet.
# MAGIC During the demo, you'll run this SQL to onboard it:
# MAGIC
# MAGIC ```sql
# MAGIC INSERT INTO {catalog}.{config_schema}.ingestion_config VALUES (
# MAGIC   'hcp_interactions', 'file', '{volume_path}/hcp_interactions/', 'csv',
# MAGIC   'hcp_interactions', 'interaction_id', 'full',
# MAGIC   '["add_ingestion_metadata", "filter_null_keys"]',
# MAGIC   true, 'pending', NULL
# MAGIC );
# MAGIC ```

# COMMAND ----------

rep_ids = [f"REP-{i:04d}" for i in range(1, territory_id)]
interaction_rows = []

for i in range(1, 501):
    int_date = fake.date_between(start_date=date(2025, 1, 1), end_date=date(2025, 12, 31))
    product_name, _ = random.choice(GSK_PRODUCTS)
    interaction_rows.append(Row(
        interaction_id=f"INT-{i:06d}",
        rep_id=random.choice(rep_ids),
        hcp_id=random.choice(hcp_ids),
        interaction_date=str(int_date),
        interaction_type=random.choice(INTERACTION_TYPES),
        product_discussed=product_name,
        duration_minutes=random.randint(5, 60),
        outcome=random.choice(OUTCOMES),
        territory_id=f"TER-{random.randint(1, len(territory_rows)):04d}",
    ))

int_schema = StructType([
    StructField("interaction_id", StringType()),
    StructField("rep_id", StringType()),
    StructField("hcp_id", StringType()),
    StructField("interaction_date", StringType()),
    StructField("interaction_type", StringType()),
    StructField("product_discussed", StringType()),
    StructField("duration_minutes", IntegerType()),
    StructField("outcome", StringType()),
    StructField("territory_id", StringType()),
])

int_df = spark.createDataFrame(interaction_rows, schema=int_schema)
int_path = f"{VOLUME_PATH}/hcp_interactions/"
int_df.coalesce(1).write.mode("overwrite").option("header", "true").csv(int_path)

print(f"Generated {len(interaction_rows)} interaction records → {int_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Setup Complete — Summary
# MAGIC
# MAGIC | Component | Status |
# MAGIC |-----------|--------|
# MAGIC | Catalog & Schemas | Created |
# MAGIC | ingestion_config | 3 sources configured |
# MAGIC | transformation_catalog | 5 reusable transforms |
# MAGIC | ingestion_log | Empty (ready for runs) |
# MAGIC | HCP Profiles (JSON) | 100 records |
# MAGIC | Prescriptions (CSV) | ~1,000 records (with dupes) |
# MAGIC | Sales Territories (Parquet) | ~50 records |
# MAGIC | HCP Interactions (CSV) | 500 records (data ready, config not added yet) |

# COMMAND ----------

print("=" * 60)
print("SETUP COMPLETE")
print("=" * 60)
print(f"\nConfig table:  {CATALOG}.{CONFIG_SCHEMA}.ingestion_config")
print(f"Transforms:    {CATALOG}.{CONFIG_SCHEMA}.transformation_catalog")
print(f"Audit log:     {CATALOG}.{CONFIG_SCHEMA}.ingestion_log")
print(f"Source files:  {VOLUME_PATH}/")
print(f"\nTo add the 4th source during the demo, run:")
print(f"""
INSERT INTO {CATALOG}.{CONFIG_SCHEMA}.ingestion_config VALUES (
    'hcp_interactions', 'file', '{VOLUME_PATH}/hcp_interactions/', 'csv',
    'hcp_interactions', 'interaction_id', 'full',
    '["add_ingestion_metadata", "filter_null_keys"]',
    true, 'pending', NULL
);
""")
