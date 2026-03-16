#!/usr/bin/env bash
set -euo pipefail

# Metadata-Driven Pipelines — Full Deploy
# Deploys: DAB (pipeline + job) → setup data → app → permissions
#
# Usage:  ./scripts/deploy.sh [profile]
# Example: ./scripts/deploy.sh fe-vm-sean-zhang

PROFILE="${1:-fe-vm-sean-zhang}"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
APP_DIR="$PROJECT_DIR/app-react"

echo "=========================================="
echo "  Metadata-Driven Pipelines — Deploy"
echo "=========================================="
echo "Profile: $PROFILE"
echo ""

# --- Step 1: Deploy DAB ---
echo "--- Step 1/5: Deploying DAB ---"
cd "$PROJECT_DIR"
databricks bundle deploy --profile "$PROFILE"
echo ""

# --- Step 2: Extract resource IDs ---
echo "--- Step 2/5: Extracting resource IDs ---"
JOB_ID=$(python3 -c "
from databricks.sdk import WorkspaceClient
w = WorkspaceClient(profile='$PROFILE')
jobs = list(w.jobs.list(name='[dev sean_zhang] [dev] GSK Metadata-Driven Ingestion'))
print(jobs[0].job_id)
")

PIPELINE_ID=$(python3 -c "
from databricks.sdk import WorkspaceClient
w = WorkspaceClient(profile='$PROFILE')
pipes = list(w.pipelines.list_pipelines(filter=\"name LIKE '%Metadata-Driven SDP%'\"))
print(pipes[0].pipeline_id)
")

CATALOG=$(python3 -c "import yaml; d=yaml.safe_load(open('$PROJECT_DIR/databricks.yml')); print(d['variables']['catalog']['default'])")
SCHEMA=$(python3 -c "import yaml; d=yaml.safe_load(open('$PROJECT_DIR/databricks.yml')); print(d['variables']['schema']['default'])")
WAREHOUSE_ID=$(python3 -c "import yaml; d=yaml.safe_load(open('$PROJECT_DIR/databricks.yml')); print(d['variables']['warehouse_id']['default'])")
APP_NAME=$(python3 -c "import yaml; d=yaml.safe_load(open('$PROJECT_DIR/databricks.yml')); print(d['variables']['app_name']['default'])")

echo "  Job ID:      $JOB_ID"
echo "  Pipeline ID: $PIPELINE_ID"
echo "  Catalog:     $CATALOG"
echo "  Schema:      $SCHEMA"
echo "  Warehouse:   $WAREHOUSE_ID"
echo "  App name:    $APP_NAME"
echo ""

# --- Step 3: Run setup data notebook ---
echo "--- Step 3/5: Running setup notebook (generates 220K records) ---"
python3 << PYEOF
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.jobs import SubmitTask, NotebookTask
import time
w = WorkspaceClient(profile='$PROFILE')
run = w.jobs.submit(
    run_name="Setup All Sources",
    tasks=[SubmitTask(
        task_key="setup",
        notebook_task=NotebookTask(
            notebook_path="/Workspace/Users/sean.zhang@databricks.com/.bundle/metadata-driven-pipelines/dev/files/src/02a_setup_sample_data",
            base_parameters={"catalog": "$CATALOG", "schema": "$SCHEMA"}
        )
    )]
)
print(f"  Run ID: {run.run_id}")
for i in range(60):
    time.sleep(10)
    r = w.jobs.get_run(run_id=run.run_id)
    state = str(r.state.life_cycle_state)
    result = str(r.state.result_state) if r.state.result_state else ""
    if "TERMINATED" in state:
        if "SUCCESS" in result:
            print(f"  Setup complete ({(i+1)*10}s)")
        else:
            output = w.jobs.get_run_output(run_id=r.tasks[0].run_id)
            print(f"  FAILED: {output.error[:300] if output.error else 'unknown'}")
            exit(1)
        break
    elif i % 6 == 0:
        print(f"  {(i+1)*10}s: running...")
PYEOF
echo ""

# --- Step 4: Deploy App ---
echo "--- Step 4/5: Deploying app ---"

# Generate app.yaml from template
sed -e "s|__WAREHOUSE_ID__|$WAREHOUSE_ID|g" \
    -e "s|__CATALOG__|$CATALOG|g" \
    -e "s|__SCHEMA__|$SCHEMA|g" \
    -e "s|__JOB_ID__|$JOB_ID|g" \
    "$APP_DIR/app.yaml.template" > "$APP_DIR/app.yaml"
echo "  Generated app.yaml (JOB_ID=$JOB_ID)"

# Build frontend if needed
if [ -f "$APP_DIR/frontend/package.json" ]; then
    echo "  Building frontend..."
    cd "$APP_DIR/frontend" && bun run build 2>&1 | tail -1
    cd "$APP_DIR" && python3 build_static.py 2>&1 | tail -1
fi

# Stage and deploy
STAGE_DIR=$(mktemp -d)
mkdir -p "$STAGE_DIR/backend"
cp "$APP_DIR/app.py" "$STAGE_DIR/"
cp "$APP_DIR/app.yaml" "$STAGE_DIR/"
cp "$APP_DIR/requirements.txt" "$STAGE_DIR/"
cp "$APP_DIR/backend/"*.py "$STAGE_DIR/backend/"

APP_WS_PATH="/Workspace/Users/sean.zhang@databricks.com/apps/$APP_NAME"
databricks workspace delete "$APP_WS_PATH" --recursive --profile "$PROFILE" 2>/dev/null || true
databricks workspace mkdirs "$APP_WS_PATH" --profile "$PROFILE"
databricks workspace import-dir "$STAGE_DIR" "$APP_WS_PATH" --overwrite --profile "$PROFILE" 2>&1 | tail -1

# Create or deploy app
databricks apps get "$APP_NAME" --profile "$PROFILE" > /dev/null 2>&1 || \
    databricks apps create "$APP_NAME" --profile "$PROFILE" 2>&1 | tail -1
databricks apps deploy "$APP_NAME" --source-code-path "$APP_WS_PATH" --profile "$PROFILE" 2>&1 | grep -E '"state"|"message"'

rm -rf "$STAGE_DIR"
echo ""

# --- Step 5: Grant permissions ---
echo "--- Step 5/5: Granting app permissions ---"
python3 << PYEOF
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.iam import AccessControlRequest, PermissionLevel
import time
w = WorkspaceClient(profile='$PROFILE')

# Wait for app SP to be ready (newly created apps need a moment)
for attempt in range(10):
    try:
        app = w.apps.get("$APP_NAME")
        sp_client_id = app.service_principal_client_id
        if sp_client_id:
            break
    except: pass
    time.sleep(5)

w.jobs.update_permissions(
    job_id="$JOB_ID",
    access_control_list=[
        AccessControlRequest(service_principal_name=sp_client_id, permission_level=PermissionLevel.CAN_MANAGE_RUN)
    ]
)
print(f"  Granted CAN_MANAGE_RUN to SP {sp_client_id} on job $JOB_ID")
PYEOF
echo ""

echo "=========================================="
echo "  Deploy Complete!"
echo "=========================================="
echo "  Pipeline: $PIPELINE_ID"
echo "  Job:      $JOB_ID"
echo "  App:      https://fevm-sean-zhang.cloud.databricks.com/apps/$APP_NAME"
echo "=========================================="
