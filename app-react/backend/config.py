import os


CATALOG = os.getenv("CATALOG", "sean_zhang_catalog")
SCHEMA = os.getenv("SCHEMA", "sdp_ingestion")
WAREHOUSE_ID = os.getenv("DATABRICKS_WAREHOUSE_ID", "")
JOB_ID = os.getenv("JOB_ID", "1028816277216340")
CONFIG_TABLE = f"{CATALOG}.{SCHEMA}.ingestion_config"
