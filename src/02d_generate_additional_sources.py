# Databricks notebook source
# MAGIC %md
# MAGIC # Generate Additional Data Sources
# MAGIC
# MAGIC Generates synthetic data for **two additional sources** that can be onboarded
# MAGIC via the self-service app or the `02c` demo notebook. Run this after `02a_setup_sample_data`.
# MAGIC
# MAGIC | Source | Format | Records | Domain |
# MAGIC |--------|--------|---------|--------|
# MAGIC | Supply Chain Shipments | CSV | 40,000 | Product shipments, carriers, cold chain tracking |
# MAGIC | Equipment Sensors | Parquet | 25,000 | Manufacturing sensor readings (temp, pressure, vibration) |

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
print(f"Landing zone: {LANDING_PATH}/")

# COMMAND ----------

# MAGIC %pip install faker
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

dbutils.widgets.text("catalog", "", "Catalog")
dbutils.widgets.text("schema", "sdp_ingestion", "Schema")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
VOLUME = "landing_zone"
LANDING_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"

# COMMAND ----------

import random
from datetime import date, datetime, timedelta
from faker import Faker
from pyspark.sql import Row
from pyspark.sql.types import *

fake = Faker()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Supply Chain Shipments (40,000 CSV records)
# MAGIC
# MAGIC Pharma shipment tracking data: products, carriers, cold chain conditions,
# MAGIC delivery timelines, and customs status.

# COMMAND ----------

Faker.seed(99)
random.seed(99)

PRODUCTS = ["Nucala", "Benlysta", "Trelegy Ellipta", "Dovato", "Shingrix", "Arexvy"]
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
        shipment_id=f"SHIP-{i:07d}",
        product_name=random.choice(PRODUCTS),
        origin_site=random.choice(ORIGINS),
        destination_region=random.choice(DESTINATIONS),
        carrier=random.choice(CARRIERS),
        ship_date=str(ship_date),
        expected_delivery_days=delivery_days,
        actual_delivery_days=delivery_days + random.randint(-2, 5) if status == "Delivered" else None,
        quantity_units=random.choice([100, 500, 1000, 2500, 5000, 10000]),
        temperature_condition=random.choice(TEMP_CONDITIONS),
        status=status,
        customs_cleared=status not in ("Customs Hold", "Returned"),
    ))

ship_schema = StructType([
    StructField("shipment_id", StringType()),
    StructField("product_name", StringType()),
    StructField("origin_site", StringType()),
    StructField("destination_region", StringType()),
    StructField("carrier", StringType()),
    StructField("ship_date", StringType()),
    StructField("expected_delivery_days", IntegerType()),
    StructField("actual_delivery_days", IntegerType()),
    StructField("quantity_units", IntegerType()),
    StructField("temperature_condition", StringType()),
    StructField("status", StringType()),
    StructField("customs_cleared", BooleanType()),
])

ship_df = spark.createDataFrame(ship_rows, schema=ship_schema)
ship_path = f"{LANDING_PATH}/supply_chain_shipments"
ship_df.repartition(4).write.mode("overwrite").option("header", "true").csv(ship_path)
print(f"Supply chain shipments: {len(ship_rows)} records → {ship_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Equipment Sensors (25,000 Parquet records)
# MAGIC
# MAGIC Manufacturing equipment IoT sensor data: temperature, pressure, vibration,
# MAGIC RPM, humidity across multiple facilities and equipment types.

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
        sensor_reading_id=f"READ-{i:07d}",
        sensor_id=random.choice(SENSOR_IDS),
        equipment_name=random.choice(EQUIPMENT),
        facility_name=FACILITIES[fac_idx],
        facility_code=FACILITY_CODES[fac_idx],
        reading_date=str(reading_date),
        temperature=round(random.gauss(75, 30), 2),
        pressure=round(max(0.1, random.gauss(200, 80)), 2),
        vibration_level=round(max(0, random.gauss(3.5, 2.5)), 2),
        rpm=random.randint(500, 5000),
        humidity_pct=round(random.uniform(20, 90), 1),
    ))

sensor_schema = StructType([
    StructField("sensor_reading_id", StringType()),
    StructField("sensor_id", StringType()),
    StructField("equipment_name", StringType()),
    StructField("facility_name", StringType()),
    StructField("facility_code", StringType()),
    StructField("reading_date", StringType()),
    StructField("temperature", DoubleType()),
    StructField("pressure", DoubleType()),
    StructField("vibration_level", DoubleType()),
    StructField("rpm", IntegerType()),
    StructField("humidity_pct", DoubleType()),
])

sensor_df = spark.createDataFrame(sensor_rows, schema=sensor_schema)
sensor_path = f"{LANDING_PATH}/equipment_sensors"
sensor_df.repartition(3).write.mode("overwrite").parquet(sensor_path)
print(f"Equipment sensors: {len(sensor_rows)} records → {sensor_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Add Config Entries (optional)
# MAGIC
# MAGIC Run these cells to add the sources to the config table.
# MAGIC Alternatively, onboard them via the self-service app.

# COMMAND ----------

spark.sql(f"DELETE FROM {CATALOG}.{SCHEMA}.ingestion_config WHERE source_name = 'supply_chain_shipments'")

spark.sql(f"""
INSERT INTO {CATALOG}.{SCHEMA}.ingestion_config VALUES (
    'supply_chain_shipments',
    '{LANDING_PATH}/supply_chain_shipments',
    'csv',
    '{CATALOG}',
    '{SCHEMA}',
    'sc_shipments',
    'shipment_id',
    'destination_region',
    '{{"valid_shipment_id": "shipment_id IS NOT NULL", "valid_product": "product_name IS NOT NULL", "valid_quantity": "quantity_units > 0"}}',
    '{{"trim_columns": ["product_name", "origin_site", "carrier", "status"], "uppercase_columns": ["status", "destination_region"], "add_columns": {{"is_delayed": "CASE WHEN status = ''Delayed'' OR (actual_delivery_days IS NOT NULL AND actual_delivery_days > expected_delivery_days) THEN true ELSE false END", "is_cold_chain": "CASE WHEN temperature_condition LIKE ''%Cold Chain%'' THEN true ELSE false END"}}}}',
    true,
    'Supply Chain Analytics',
    8,
    '{datetime.now().strftime("%Y-%m-%d")}',
    '{datetime.now().strftime("%Y-%m-%d")}'
)
""")

print("Added supply_chain_shipments to config table.")

# COMMAND ----------

spark.sql(f"DELETE FROM {CATALOG}.{SCHEMA}.ingestion_config WHERE source_name = 'equipment_sensors'")

spark.sql(f"""
INSERT INTO {CATALOG}.{SCHEMA}.ingestion_config VALUES (
    'equipment_sensors',
    '{LANDING_PATH}/equipment_sensors',
    'parquet',
    '{CATALOG}',
    '{SCHEMA}',
    'equip_sensors',
    'sensor_reading_id',
    'reading_date',
    '{{"valid_sensor_id": "sensor_id IS NOT NULL", "valid_temperature": "temperature BETWEEN -50 AND 200", "valid_pressure": "pressure > 0"}}',
    '{{"trim_columns": ["equipment_name", "facility_name"], "uppercase_columns": ["facility_code"], "add_columns": {{"is_anomaly": "CASE WHEN temperature > 150 OR pressure > 500 THEN true ELSE false END", "maintenance_flag": "CASE WHEN vibration_level > 8.0 THEN ''URGENT'' WHEN vibration_level > 5.0 THEN ''SCHEDULED'' ELSE ''OK'' END"}}}}',
    true,
    'Manufacturing IoT',
    4,
    '{datetime.now().strftime("%Y-%m-%d")}',
    '{datetime.now().strftime("%Y-%m-%d")}'
)
""")

print("Added equipment_sensors to config table.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary

# COMMAND ----------

print("=" * 60)
print("ADDITIONAL DATA GENERATED")
print("=" * 60)
print()

sources = spark.sql(f"""
    SELECT source_name, file_format, owner_team, sla_hours
    FROM {CATALOG}.{SCHEMA}.ingestion_config
    ORDER BY source_name
""").collect()

for s in sources:
    print(f"  ✓ {s.source_name:30s} ({s.file_format:8s})  owner={s.owner_team}, SLA={s.sla_hours}h")

for subdir in ["supply_chain_shipments", "equipment_sensors"]:
    files = dbutils.fs.ls(f"{LANDING_PATH}/{subdir}")
    print(f"  ✓ {subdir}: {len(files)} file(s) in landing zone")
