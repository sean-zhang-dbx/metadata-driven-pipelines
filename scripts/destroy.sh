#!/usr/bin/env bash
set -euo pipefail

# Metadata-Driven Pipelines — Full Destroy
# Destroys: app → tables → DAB (pipeline + job) → workspace state
#
# Usage:  ./scripts/destroy.sh [profile]
# Example: ./scripts/destroy.sh fe-vm-sean-zhang

PROFILE="${1:-fe-vm-sean-zhang}"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"

echo "=========================================="
echo "  Metadata-Driven Pipelines — Destroy"
echo "=========================================="
echo "Profile: $PROFILE"
echo ""

CATALOG=$(python3 -c "import yaml; d=yaml.safe_load(open('$PROJECT_DIR/databricks.yml')); print(d['variables']['catalog']['default'])")
SCHEMA=$(python3 -c "import yaml; d=yaml.safe_load(open('$PROJECT_DIR/databricks.yml')); print(d['variables']['schema']['default'])")
APP_NAME=$(python3 -c "import yaml; d=yaml.safe_load(open('$PROJECT_DIR/databricks.yml')); print(d['variables']['app_name']['default'])")

# --- Step 1: Delete App ---
echo "--- Step 1/4: Deleting app ---"
databricks apps delete "$APP_NAME" --profile "$PROFILE" 2>/dev/null && echo "  Deleted app $APP_NAME" || echo "  App not found (skipping)"
databricks workspace delete "/Workspace/Users/sean.zhang@databricks.com/apps/$APP_NAME" --recursive --profile "$PROFILE" 2>/dev/null || true
echo ""

# --- Step 2: Stop + delete pipeline, delete jobs ---
echo "--- Step 2/4: Deleting pipeline + jobs ---"
python3 << PYEOF
from databricks.sdk import WorkspaceClient
import time
w = WorkspaceClient(profile='$PROFILE')

for p in w.pipelines.list_pipelines(filter="name LIKE '%Metadata-Driven SDP%'"):
    try: w.pipelines.stop(p.pipeline_id)
    except: pass
    time.sleep(3)
    w.pipelines.delete(p.pipeline_id)
    print(f"  Deleted pipeline {p.pipeline_id}")

for j in w.jobs.list(name="[dev sean_zhang]"):
    if "Metadata-Driven" in j.settings.name or "GSK" in j.settings.name:
        w.jobs.delete(j.job_id)
        print(f"  Deleted job {j.job_id}")
PYEOF
echo ""

# --- Step 3: Drop tables ---
echo "--- Step 3/4: Dropping tables ---"
python3 << PYEOF
from databricks.sdk import WorkspaceClient
w = WorkspaceClient(profile='$PROFILE')
whs = list(w.warehouses.list())
wh_id = whs[0].id

result = w.statement_execution.execute_statement(
    warehouse_id=wh_id, statement="SHOW TABLES IN $CATALOG.$SCHEMA"
)
if result.result and result.result.data_array:
    for row in result.result.data_array:
        fqn = f"$CATALOG.$SCHEMA.{row[1]}"
        for cmd in [f"DROP MATERIALIZED VIEW IF EXISTS {fqn}", f"DROP TABLE IF EXISTS {fqn}"]:
            try:
                r = w.statement_execution.execute_statement(warehouse_id=wh_id, statement=cmd)
                if r.status.state.value == "SUCCEEDED":
                    print(f"  Dropped {fqn}")
                    break
            except: continue
else:
    print("  No tables to drop")
PYEOF
echo ""

# --- Step 4: Clean bundle state ---
echo "--- Step 4/4: Cleaning bundle state ---"
databricks workspace delete "/Workspace/Users/sean.zhang@databricks.com/.bundle/metadata-driven-pipelines" --recursive --profile "$PROFILE" 2>/dev/null || true
rm -rf "$PROJECT_DIR/.databricks"
echo "  Bundle state cleaned"
echo ""

echo "=========================================="
echo "  Destroy Complete!"
echo "=========================================="
