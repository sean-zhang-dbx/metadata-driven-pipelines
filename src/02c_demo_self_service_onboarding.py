# Databricks notebook source
# MAGIC %md
# MAGIC # Self-Service Onboarding: Add a New Source Live
# MAGIC
# MAGIC ### The promise: onboard a completely new data source with **one SQL INSERT**.
# MAGIC
# MAGIC - No code changes
# MAGIC - No pipeline redeployment
# MAGIC - No JIRA tickets
# MAGIC - No waiting on the platform team
# MAGIC
# MAGIC **New source:** Supply Chain Shipments (CSV) — 40,000 records

# COMMAND ----------

dbutils.widgets.text("catalog", "", "Catalog")
dbutils.widgets.text("schema", "sdp_ingestion", "Schema")

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
VOLUME = "landing_zone"
LANDING_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"

assert CATALOG, "catalog widget must be set"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: Current state — 3 sources configured
# MAGIC
# MAGIC Let's see what we have today. Three clinical/manufacturing sources, all active.

# COMMAND ----------

display(spark.sql(f"""
    SELECT source_name, file_format, target_table_prefix, is_active, owner_team, sla_hours
    FROM {CATALOG}.{SCHEMA}.ingestion_config
    ORDER BY source_name
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: New data arrives
# MAGIC
# MAGIC A new supply chain system has just started sending shipment data.
# MAGIC 40,000 CSV records land in the volume — product shipments, carriers, cold chain tracking.

# COMMAND ----------

# MAGIC %pip install faker
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
VOLUME = "landing_zone"
LANDING_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"

# COMMAND ----------

import random
from datetime import date, datetime
from faker import Faker
from pyspark.sql import Row
from pyspark.sql.types import *

fake = Faker()
Faker.seed(99)
random.seed(99)

PRODUCTS = ["Nucala", "Benlysta", "Trelegy Ellipta", "Dovato", "Shingrix", "Arexvy"]
ORIGINS = ["Philadelphia", "Ware (UK)", "Singapore", "Cork (Ireland)", "Barnard Castle (UK)"]
DESTINATIONS = ["US East", "US West", "Europe", "Asia Pacific", "Latin America", "Middle East"]
CARRIERS = ["FedEx", "DHL", "UPS", "Maersk", "DB Schenker"]
STATUSES = ["In Transit", "Delivered", "Delayed", "Customs Hold", "Returned"]
TEMP_CONDITIONS = ["2-8°C (Cold Chain)", "15-25°C (Ambient)", "-20°C (Frozen)"]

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
        ingestion_timestamp=str(datetime.now()),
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
    StructField("ingestion_timestamp", StringType()),
])

ship_df = spark.createDataFrame(ship_rows, schema=ship_schema)
ship_path = f"{LANDING_PATH}/supply_chain_shipments"
ship_df.repartition(4).write.mode("overwrite").option("header", "true").csv(ship_path)
print(f"Supply chain shipments: {len(ship_rows)} records → {ship_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3: Onboard the new source — ONE SQL INSERT
# MAGIC
# MAGIC **This is it.** One INSERT statement defines everything:
# MAGIC - Where the data lives and what format it is
# MAGIC - Quality rules (valid shipment ID, valid product, positive quantity)
# MAGIC - Transforms (trim names, uppercase statuses, compute `is_delayed` and `is_cold_chain`)
# MAGIC - Who owns it and the SLA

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
    '{{"trim_columns": ["product_name", "origin_site", "carrier", "status"], "uppercase_columns": ["status", "destination_region"], "add_columns": {{"is_delayed": "CASE WHEN status = \\'Delayed\\' OR (actual_delivery_days IS NOT NULL AND actual_delivery_days > expected_delivery_days) THEN true ELSE false END", "is_cold_chain": "CASE WHEN temperature_condition LIKE \\'%Cold Chain%\\' THEN true ELSE false END"}}}}',
    true,
    'Supply Chain Operations',
    24,
    current_date(),
    current_date()
)
""")

print("New source onboarded!")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4: Verify — config now has 4 sources
# MAGIC
# MAGIC The new source appears alongside the existing three. No code touched.

# COMMAND ----------

display(spark.sql(f"""
    SELECT source_name, file_format, target_table_prefix, is_active, owner_team, sla_hours
    FROM {CATALOG}.{SCHEMA}.ingestion_config
    ORDER BY source_name
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5: Re-run the workflow
# MAGIC
# MAGIC Trigger the same workflow again. The For Each task picks up the new source automatically.
# MAGIC
# MAGIC The **same pipeline code** creates `bronze_sc_shipments`, `silver_sc_shipments`, and `gold_sc_shipments_summary` — with quality rules, transforms, and lineage.
# MAGIC
# MAGIC **No code changes. No pipeline redeployment. No tickets.**
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC > *"Now imagine this at GSK scale — 200+ sources across Supply Chain,
# MAGIC > Manufacturing, Clinical, and Commercial. Same framework. Same one-line onboarding.
# MAGIC > Zero code changes."*
