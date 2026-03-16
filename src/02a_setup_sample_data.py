# Databricks notebook source
# MAGIC %md
# MAGIC # Setup: Metadata-Driven Pipeline Demo
# MAGIC
# MAGIC **Run once before the demo.** Re-running is safe (idempotent).
# MAGIC
# MAGIC Creates:
# MAGIC 1. Schema and landing zone volume in Unity Catalog
# MAGIC 2. `ingestion_config` table — the metadata control plane
# MAGIC 3. **220K synthetic pharma records** across 5 sources:
# MAGIC
# MAGIC | Source | Format | Records | SLA | Domain |
# MAGIC |--------|--------|---------|-----|--------|
# MAGIC | Clinical Adverse Events | CSV | 50,000 | 24h | Trial safety events |
# MAGIC | Laboratory Results | JSON | 75,000 | 12h | Lab test results with flags |
# MAGIC | Manufacturing Quality | Parquet | 30,000 | 48h | Batch QC metrics |
# MAGIC | Supply Chain Shipments | CSV | 40,000 | 8h | Product shipment tracking |
# MAGIC | Equipment Sensors | Parquet | 25,000 | 4h | IoT sensor readings |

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
# MAGIC ## 1. Create Schema, Volume, and Config Table

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.{VOLUME}")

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

print(f"Schema {CATALOG}.{SCHEMA}, volume {VOLUME}, and config table ready.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Install Dependencies

# COMMAND ----------

# MAGIC %pip install faker
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

import json
import random
from datetime import date, datetime, timedelta
from faker import Faker
from pyspark.sql import Row
from pyspark.sql.types import *

dbutils.widgets.text("catalog", "", "Catalog")
dbutils.widgets.text("schema", "sdp_ingestion", "Schema")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
VOLUME = "landing_zone"
LANDING_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"

fake = Faker()
Faker.seed(42)
random.seed(42)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Generate Synthetic Data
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
    StructField("event_id", StringType()), StructField("trial_id", StringType()),
    StructField("patient_id", StringType()), StructField("event_date", StringType()),
    StructField("adverse_event", StringType()), StructField("severity", StringType()),
    StructField("causality", StringType()), StructField("outcome", StringType()),
    StructField("site_country", StringType()), StructField("ingestion_timestamp", StringType()),
])

ae_df = spark.createDataFrame(ae_rows, schema=ae_schema)
ae_df.repartition(4).write.mode("overwrite").option("header", "true").csv(f"{LANDING_PATH}/clinical_adverse_events")
print(f"✓ Clinical adverse events: {len(ae_rows):,} records")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3b. Laboratory Results (JSON) — 75,000 records

# COMMAND ----------

TEST_NAMES = [
    ("HbA1c", "%", 4.0, 5.6), ("Total Cholesterol", "mg/dL", 125, 200),
    ("LDL Cholesterol", "mg/dL", 0, 100), ("HDL Cholesterol", "mg/dL", 40, 60),
    ("ALT", "U/L", 7, 56), ("AST", "U/L", 10, 40),
    ("Creatinine", "mg/dL", 0.7, 1.3), ("WBC", "x10^9/L", 4.5, 11.0),
    ("Hemoglobin", "g/dL", 12.0, 17.5), ("Platelet Count", "x10^9/L", 150, 400),
    ("CRP", "mg/L", 0, 10), ("TSH", "mIU/L", 0.4, 4.0),
]
LAB_VENDORS = ["LabCorp", "Quest Diagnostics", "Eurofins", "Covance", "ICON"]

lab_records = []
for i in range(1, 75001):
    test_name, unit, ref_low, ref_high = random.choice(TEST_NAMES)
    spread = ref_high - ref_low
    result_value = round(max(0, random.gauss((ref_low + ref_high) / 2, spread * 0.3)), 2)
    if result_value < ref_low:
        flag = "LOW"
    elif result_value > ref_high:
        flag = "HIGH" if result_value <= ref_high * 1.5 else "CRITICAL"
    else:
        flag = "NORMAL"
    collection_date = fake.date_between(start_date=date(2023, 1, 1), end_date=date(2025, 12, 31))
    lab_records.append({
        "lab_result_id": f"LAB-{i:08d}", "patient_id": f"PAT-{random.randint(1, 8000):06d}",
        "trial_id": f"TRIAL-{random.randint(1, 25):03d}", "collection_date": str(collection_date),
        "test_name": test_name, "result_value": result_value, "unit": unit,
        "reference_low": ref_low, "reference_high": ref_high, "flag": flag,
        "lab_vendor": random.choice(LAB_VENDORS), "ingestion_timestamp": str(datetime.now()),
    })

lab_path = f"{LANDING_PATH}/lab_results"
dbutils.fs.mkdirs(lab_path)
chunk_size = 25000
for chunk_idx in range(0, len(lab_records), chunk_size):
    chunk = lab_records[chunk_idx:chunk_idx + chunk_size]
    json_lines = "\n".join(json.dumps(r) for r in chunk)
    dbutils.fs.put(f"{lab_path}/lab_results_part{chunk_idx // chunk_size}.json", json_lines, overwrite=True)
print(f"✓ Laboratory results: {len(lab_records):,} records")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3c. Manufacturing Quality Data (Parquet) — 30,000 records

# COMMAND ----------

PRODUCTS = ["Nucala", "Benlysta", "Trelegy Ellipta", "Dovato", "Shingrix", "Arexvy"]
MFG_SITES = ["Philadelphia", "Ware (UK)", "Singapore", "Cork (Ireland)", "Barnard Castle (UK)"]
STEPS = ["Fermentation", "Purification", "Formulation", "Fill-Finish", "Packaging", "QC Release"]

mfg_rows = []
for i in range(1, 30001):
    prod_date = fake.date_between(start_date=date(2023, 1, 1), end_date=date(2025, 12, 31))
    purity = round(random.gauss(98.5, 1.2), 2)
    ph = round(random.gauss(7.0, 0.3), 2)
    endotoxin = round(random.expovariate(1 / 0.5), 3)
    yield_pct = round(random.gauss(85, 8), 1)
    if purity >= 97 and 6.5 <= ph <= 7.5 and endotoxin < 5.0:
        qa_status = random.choices(["Released", "Under Review"], weights=[85, 15])[0]
    else:
        qa_status = random.choices(["Rejected", "On Hold", "Under Review"], weights=[40, 30, 30])[0]
    mfg_rows.append(Row(
        batch_id=f"BATCH-{i:07d}", product_name=random.choice(PRODUCTS),
        manufacturing_site=random.choice(MFG_SITES), production_date=str(prod_date),
        production_step=random.choice(STEPS), purity_pct=min(100.0, max(0.0, purity)),
        ph_level=max(0.0, ph), endotoxin_level_eu_ml=max(0.0, endotoxin),
        batch_size_liters=random.choice([50, 100, 200, 500, 1000, 2000]),
        yield_pct=min(100.0, max(0.0, yield_pct)), qa_status=qa_status,
        deviation_notes="" if qa_status == "Released" else fake.sentence(nb_words=8),
        ingestion_timestamp=str(datetime.now()),
    ))

mfg_schema = StructType([
    StructField("batch_id", StringType()), StructField("product_name", StringType()),
    StructField("manufacturing_site", StringType()), StructField("production_date", StringType()),
    StructField("production_step", StringType()), StructField("purity_pct", DoubleType()),
    StructField("ph_level", DoubleType()), StructField("endotoxin_level_eu_ml", DoubleType()),
    StructField("batch_size_liters", IntegerType()), StructField("yield_pct", DoubleType()),
    StructField("qa_status", StringType()), StructField("deviation_notes", StringType()),
    StructField("ingestion_timestamp", StringType()),
])

mfg_df = spark.createDataFrame(mfg_rows, schema=mfg_schema)
mfg_df.repartition(4).write.mode("overwrite").parquet(f"{LANDING_PATH}/manufacturing_quality")
print(f"✓ Manufacturing quality: {len(mfg_rows):,} records")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3d. Supply Chain Shipments (CSV) — 40,000 records

# COMMAND ----------

Faker.seed(99)
random.seed(99)

ORIGINS = ["Philadelphia", "Ware (UK)", "Singapore", "Cork (Ireland)", "Barnard Castle (UK)"]
DESTINATIONS = ["US East", "US West", "Europe", "Asia Pacific", "Latin America", "Middle East"]
CARRIERS = ["FedEx", "DHL", "UPS", "Maersk", "DB Schenker"]
STATUSES = ["In Transit", "Delivered", "Delayed", "Customs Hold", "Returned"]
TEMP_CONDITIONS = ["2-8C (Cold Chain)", "15-25C (Ambient)", "-20C (Frozen)"]

ship_rows = []
for i in range(1, 40001):
    ship_date = fake.date_between(start_date=date(2024, 1, 1), end_date=date(2025, 12, 31))
    delivery_days = random.randint(1, 21)
    status = random.choices(STATUSES, weights=[25, 50, 10, 10, 5])[0]
    ship_rows.append(Row(
        shipment_id=f"SHIP-{i:07d}", product_name=random.choice(PRODUCTS),
        origin_site=random.choice(ORIGINS), destination_region=random.choice(DESTINATIONS),
        carrier=random.choice(CARRIERS), ship_date=str(ship_date),
        expected_delivery_days=delivery_days,
        actual_delivery_days=delivery_days + random.randint(-2, 5) if status == "Delivered" else None,
        quantity_units=random.choice([100, 500, 1000, 2500, 5000, 10000]),
        temperature_condition=random.choice(TEMP_CONDITIONS),
        status=status, customs_cleared=status not in ("Customs Hold", "Returned"),
    ))

ship_schema = StructType([
    StructField("shipment_id", StringType()), StructField("product_name", StringType()),
    StructField("origin_site", StringType()), StructField("destination_region", StringType()),
    StructField("carrier", StringType()), StructField("ship_date", StringType()),
    StructField("expected_delivery_days", IntegerType()), StructField("actual_delivery_days", IntegerType()),
    StructField("quantity_units", IntegerType()), StructField("temperature_condition", StringType()),
    StructField("status", StringType()), StructField("customs_cleared", BooleanType()),
])

ship_df = spark.createDataFrame(ship_rows, schema=ship_schema)
ship_df.repartition(4).write.mode("overwrite").option("header", "true").csv(f"{LANDING_PATH}/supply_chain_shipments")
print(f"✓ Supply chain shipments: {len(ship_rows):,} records")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3e. Equipment Sensors (Parquet) — 25,000 records

# COMMAND ----------

Faker.seed(42)
random.seed(42)

EQUIPMENT = ["Bioreactor A1", "Bioreactor A2", "Centrifuge B1", "Lyophilizer C1",
             "Mixer D1", "Filler E1", "Autoclave F1"]
FACILITIES = ["Philadelphia Plant", "Singapore Hub", "Cork Facility", "Barnard Castle Site"]
FACILITY_CODES = ["PHL-01", "SGP-01", "CRK-01", "BCS-01"]
SENSOR_IDS = [f"SENS-{i:04d}" for i in range(1, 51)]

sensor_rows = []
for i in range(1, 25001):
    reading_date = fake.date_between(start_date=date(2024, 6, 1), end_date=date(2025, 12, 31))
    fac_idx = random.randint(0, len(FACILITIES) - 1)
    sensor_rows.append(Row(
        sensor_reading_id=f"READ-{i:07d}", sensor_id=random.choice(SENSOR_IDS),
        equipment_name=random.choice(EQUIPMENT), facility_name=FACILITIES[fac_idx],
        facility_code=FACILITY_CODES[fac_idx], reading_date=str(reading_date),
        temperature=round(random.gauss(75, 30), 2),
        pressure=round(max(0.1, random.gauss(200, 80)), 2),
        vibration_level=round(max(0, random.gauss(3.5, 2.5)), 2),
        rpm=random.randint(500, 5000), humidity_pct=round(random.uniform(20, 90), 1),
    ))

sensor_schema = StructType([
    StructField("sensor_reading_id", StringType()), StructField("sensor_id", StringType()),
    StructField("equipment_name", StringType()), StructField("facility_name", StringType()),
    StructField("facility_code", StringType()), StructField("reading_date", StringType()),
    StructField("temperature", DoubleType()), StructField("pressure", DoubleType()),
    StructField("vibration_level", DoubleType()), StructField("rpm", IntegerType()),
    StructField("humidity_pct", DoubleType()),
])

sensor_df = spark.createDataFrame(sensor_rows, schema=sensor_schema)
sensor_df.repartition(3).write.mode("overwrite").parquet(f"{LANDING_PATH}/equipment_sensors")
print(f"✓ Equipment sensors: {len(sensor_rows):,} records")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Populate Config Table
# MAGIC
# MAGIC Uses DataFrame writes to avoid SQL string-escaping issues with single quotes
# MAGIC in `add_columns` expressions (e.g. `status = 'Delayed'`).

# COMMAND ----------

today = datetime.now().strftime("%Y-%m-%d")

configs = [
    Row(
        source_name="clinical_adverse_events", source_path=f"{LANDING_PATH}/clinical_adverse_events",
        file_format="csv", target_catalog=CATALOG, target_schema=SCHEMA,
        target_table_prefix="clinical_ae", primary_keys="event_id", partition_columns="event_date",
        quality_rules=json.dumps({"valid_event_id": "event_id IS NOT NULL", "valid_patient": "patient_id IS NOT NULL", "valid_severity": "severity IN ('Mild', 'Moderate', 'Severe', 'Life-threatening')"}),
        silver_transforms=json.dumps({"trim_columns": ["adverse_event", "outcome", "causality"], "uppercase_columns": ["site_country"], "add_columns": {"severity_score": "CASE severity WHEN 'Life-threatening' THEN 4 WHEN 'Severe' THEN 3 WHEN 'Moderate' THEN 2 WHEN 'Mild' THEN 1 ELSE 0 END"}}),
        is_active=True, owner_team="Clinical Data Management", sla_hours=24, created_date=today, last_modified_date=today,
    ),
    Row(
        source_name="lab_results", source_path=f"{LANDING_PATH}/lab_results",
        file_format="json", target_catalog=CATALOG, target_schema=SCHEMA,
        target_table_prefix="lab_results", primary_keys="lab_result_id", partition_columns="collection_date",
        quality_rules=json.dumps({"valid_lab_id": "lab_result_id IS NOT NULL", "valid_patient": "patient_id IS NOT NULL", "valid_result": "result_value IS NOT NULL AND result_value >= 0"}),
        silver_transforms=json.dumps({"trim_columns": ["test_name", "lab_vendor"], "uppercase_columns": ["flag"], "add_columns": {"is_abnormal": "CASE WHEN flag IN ('HIGH', 'LOW', 'CRITICAL') THEN true ELSE false END", "is_critical": "CASE WHEN flag = 'CRITICAL' THEN true ELSE false END"}}),
        is_active=True, owner_team="Lab Data Management", sla_hours=12, created_date=today, last_modified_date=today,
    ),
    Row(
        source_name="manufacturing_quality", source_path=f"{LANDING_PATH}/manufacturing_quality",
        file_format="parquet", target_catalog=CATALOG, target_schema=SCHEMA,
        target_table_prefix="mfg_quality", primary_keys="batch_id", partition_columns="production_date",
        quality_rules=json.dumps({"valid_batch_id": "batch_id IS NOT NULL", "valid_purity": "purity_pct >= 0 AND purity_pct <= 100", "valid_ph": "ph_level >= 0 AND ph_level <= 14", "valid_endotoxin": "endotoxin_level_eu_ml >= 0"}),
        silver_transforms=json.dumps({"trim_columns": ["product_name", "manufacturing_site", "qa_status"], "uppercase_columns": ["qa_status"], "add_columns": {"meets_spec": "CASE WHEN purity_pct >= 97 AND ph_level BETWEEN 6.5 AND 7.5 AND endotoxin_level_eu_ml < 5.0 THEN true ELSE false END"}}),
        is_active=True, owner_team="Manufacturing QA", sla_hours=48, created_date=today, last_modified_date=today,
    ),
    Row(
        source_name="supply_chain_shipments", source_path=f"{LANDING_PATH}/supply_chain_shipments",
        file_format="csv", target_catalog=CATALOG, target_schema=SCHEMA,
        target_table_prefix="sc_shipments", primary_keys="shipment_id", partition_columns="destination_region",
        quality_rules=json.dumps({"valid_shipment_id": "shipment_id IS NOT NULL", "valid_product": "product_name IS NOT NULL", "valid_quantity": "quantity_units > 0"}),
        silver_transforms=json.dumps({"trim_columns": ["product_name", "origin_site", "carrier", "status"], "uppercase_columns": ["status", "destination_region"], "add_columns": {"is_delayed": "CASE WHEN status = 'Delayed' OR (actual_delivery_days IS NOT NULL AND actual_delivery_days > expected_delivery_days) THEN true ELSE false END", "is_cold_chain": "CASE WHEN temperature_condition LIKE '%2-8C%' THEN true ELSE false END"}}),
        is_active=True, owner_team="Supply Chain Analytics", sla_hours=8, created_date=today, last_modified_date=today,
    ),
    Row(
        source_name="equipment_sensors", source_path=f"{LANDING_PATH}/equipment_sensors",
        file_format="parquet", target_catalog=CATALOG, target_schema=SCHEMA,
        target_table_prefix="equip_sensors", primary_keys="sensor_reading_id", partition_columns="reading_date",
        quality_rules=json.dumps({"valid_sensor_id": "sensor_id IS NOT NULL", "valid_temperature": "temperature BETWEEN -50 AND 200", "valid_pressure": "pressure > 0"}),
        silver_transforms=json.dumps({"trim_columns": ["equipment_name", "facility_name"], "uppercase_columns": ["facility_code"], "add_columns": {"is_anomaly": "CASE WHEN temperature > 150 OR pressure > 500 THEN true ELSE false END", "maintenance_flag": "CASE WHEN vibration_level > 8.0 THEN 'URGENT' WHEN vibration_level > 5.0 THEN 'SCHEDULED' ELSE 'OK' END"}}),
        is_active=True, owner_team="Manufacturing IoT", sla_hours=4, created_date=today, last_modified_date=today,
    ),
]

config_schema = StructType([
    StructField("source_name", StringType()), StructField("source_path", StringType()),
    StructField("file_format", StringType()), StructField("target_catalog", StringType()),
    StructField("target_schema", StringType()), StructField("target_table_prefix", StringType()),
    StructField("primary_keys", StringType()), StructField("partition_columns", StringType()),
    StructField("quality_rules", StringType()), StructField("silver_transforms", StringType()),
    StructField("is_active", BooleanType()), StructField("owner_team", StringType()),
    StructField("sla_hours", IntegerType()), StructField("created_date", StringType()),
    StructField("last_modified_date", StringType()),
])

config_tuples = [
    (c.source_name, c.source_path, c.file_format, c.target_catalog, c.target_schema,
     c.target_table_prefix, c.primary_keys, c.partition_columns, c.quality_rules,
     c.silver_transforms, c.is_active, c.owner_team, c.sla_hours, c.created_date, c.last_modified_date)
    for c in configs
]

spark.sql(f"DELETE FROM {CATALOG}.{SCHEMA}.ingestion_config")
spark.createDataFrame(config_tuples, schema=config_schema).write.mode("append").saveAsTable(f"{CATALOG}.{SCHEMA}.ingestion_config")

print("Config table populated with 5 sources.")
display(spark.sql(f"SELECT source_name, file_format, target_table_prefix, owner_team, sla_hours, is_active FROM {CATALOG}.{SCHEMA}.ingestion_config ORDER BY source_name"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Setup Complete
# MAGIC
# MAGIC | Component | Details |
# MAGIC |-----------|---------|
# MAGIC | Config table | `<catalog>.<schema>.ingestion_config` — 5 sources |
# MAGIC | Clinical AEs | 50,000 CSV records |
# MAGIC | Lab Results | 75,000 JSON records |
# MAGIC | Mfg Quality | 30,000 Parquet records |
# MAGIC | Supply Chain | 40,000 CSV records |
# MAGIC | Equipment Sensors | 25,000 Parquet records |
# MAGIC | Landing zone | `/Volumes/<catalog>/<schema>/landing_zone/` |

# COMMAND ----------

print("=" * 60)
print("SETUP COMPLETE — 220,000 records across 5 sources")
print("=" * 60)
print(f"\nConfig table: {CATALOG}.{SCHEMA}.ingestion_config")
print(f"Landing zone: {LANDING_PATH}/\n")

sources = spark.sql(f"SELECT source_name, file_format, owner_team, sla_hours FROM {CATALOG}.{SCHEMA}.ingestion_config ORDER BY source_name").collect()
for s in sources:
    print(f"  ✓ {s.source_name:30s} ({s.file_format:8s})  owner={s.owner_team}, SLA={s.sla_hours}h")

for subdir in ["clinical_adverse_events", "lab_results", "manufacturing_quality", "supply_chain_shipments", "equipment_sensors"]:
    files = dbutils.fs.ls(f"{LANDING_PATH}/{subdir}")
    print(f"  ✓ {subdir}: {len(files)} file(s) in landing zone")
