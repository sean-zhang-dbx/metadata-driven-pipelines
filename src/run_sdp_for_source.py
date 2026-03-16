# Databricks notebook source
# MAGIC %md
# MAGIC # Run SDP Pipeline for a Single Source
# MAGIC
# MAGIC Called by the For Each task. Updates the SDP pipeline's `source_name` parameter
# MAGIC and triggers a run. This bridges the For Each workflow pattern with SDP pipelines.

# COMMAND ----------

dbutils.widgets.text("source_name", "", "Source Name")
dbutils.widgets.text("pipeline_id", "", "Pipeline ID")
dbutils.widgets.text("config_table", "", "Config Table")

source_name = dbutils.widgets.get("source_name")
pipeline_id = dbutils.widgets.get("pipeline_id")
config_table = dbutils.widgets.get("config_table")

assert source_name, "source_name is required"
assert pipeline_id, "pipeline_id is required"
assert config_table, "config_table is required"

print(f"Source:       {source_name}")
print(f"Pipeline ID:  {pipeline_id}")
print(f"Config table: {config_table}")

# COMMAND ----------

from databricks.sdk import WorkspaceClient

w = WorkspaceClient()

pipeline = w.pipelines.get(pipeline_id)
current_config = dict(pipeline.spec.configuration or {})
current_config["source_name"] = source_name
current_config["config_table"] = config_table

w.pipelines.update(
    pipeline_id=pipeline_id,
    name=pipeline.spec.name,
    configuration=current_config,
    libraries=pipeline.spec.libraries,
    catalog=pipeline.spec.catalog,
    target=pipeline.spec.target,
    serverless=pipeline.spec.serverless if pipeline.spec.serverless is not None else True,
    development=pipeline.spec.development,
    continuous=pipeline.spec.continuous,
)

print(f"Updated pipeline config: source_name = {source_name}")

# COMMAND ----------

update = w.pipelines.start_update(pipeline_id=pipeline_id, full_refresh=False)
print(f"Triggered pipeline update: {update.update_id}")

# COMMAND ----------

import time

start = time.time()
while True:
    update_info = w.pipelines.get_update(pipeline_id=pipeline_id, update_id=update.update_id)
    state = update_info.update.state.value
    elapsed = int(time.time() - start)
    print(f"  [{elapsed:>4d}s] {state}")

    if state in ("COMPLETED", "FAILED", "CANCELED"):
        break
    time.sleep(15)

elapsed = int(time.time() - start)
if state != "COMPLETED":
    raise RuntimeError(f"Pipeline failed for '{source_name}' after {elapsed}s — state: {state}, update_id: {update.update_id}")

print(f"\n{'='*60}")
print(f"  {source_name}: COMPLETED in {elapsed}s")
print(f"{'='*60}")
