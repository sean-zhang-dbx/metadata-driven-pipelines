import json
from datetime import date

from fastapi import APIRouter, HTTPException

from .config import CATALOG, CONFIG_TABLE, JOB_ID, SCHEMA
from .db import run_sql, get_client
from .models import (
    PipelineStatus,
    PreviewData,
    SourceCreateResult,
    SourceIn,
    SourceOut,
    SourceUpdate,
    TableStats,
)

router = APIRouter(prefix="/api")


# --------------- Sources CRUD ---------------


@router.get("/sources", response_model=list[SourceOut])
def list_sources():
    try:
        _, rows = run_sql(
            f"SELECT source_name, file_format, target_table_prefix, "
            f"primary_keys, is_active, owner_team, sla_hours "
            f"FROM {CONFIG_TABLE} ORDER BY source_name"
        )
        return [
            SourceOut(
                source_name=r[0],
                file_format=r[1],
                target_table_prefix=r[2],
                primary_keys=r[3] or "",
                is_active=str(r[4]).lower() in ("true", "1"),
                owner_team=r[5] or "",
                sla_hours=int(r[6]) if r[6] else 24,
            )
            for r in rows
        ]
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


def _build_insert_sql(src: SourceIn) -> str:
    sn = src.source_name.strip().lower().replace(" ", "_")
    tp = (src.target_table_prefix or sn).strip().lower().replace(" ", "_")
    pk = (src.primary_keys or "").strip()
    pc = (src.partition_columns or "").strip()
    owner = (src.owner_team or "Data Engineering").strip()
    sla = src.sla_hours or 24
    today = date.today().isoformat()

    qr = (src.quality_rules_json or "{}").strip()
    st = (
        src.silver_transforms_json
        or '{"trim_columns":[],"uppercase_columns":[],"add_columns":{}}'
    ).strip()

    for label, val in [("quality_rules_json", qr), ("silver_transforms_json", st)]:
        try:
            json.loads(val)
        except json.JSONDecodeError as e:
            raise HTTPException(status_code=422, detail=f"{label}: invalid JSON — {e}")

    eq = qr.replace("'", "\\'")
    es = st.replace("'", "\\'")

    return (
        f"INSERT INTO {CONFIG_TABLE} VALUES (\n"
        f"  '{sn}', '{src.source_path.strip()}', '{src.file_format}',\n"
        f"  '{CATALOG}', '{SCHEMA}', '{tp}',\n"
        f"  '{pk}', '{pc}',\n"
        f"  '{eq}',\n"
        f"  '{es}',\n"
        f"  true, '{owner}', {sla}, '{today}', '{today}'\n"
        f")"
    )


@router.post("/sources/preview", response_model=SourceCreateResult)
def preview_source(src: SourceIn):
    try:
        sql = _build_insert_sql(src)
        return SourceCreateResult(success=True, message="SQL preview generated.", sql=sql)
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/sources", response_model=SourceCreateResult)
def create_source(src: SourceIn):
    try:
        sql = _build_insert_sql(src)
        run_sql(sql)
        sn = src.source_name.strip().lower().replace(" ", "_")
        return SourceCreateResult(
            success=True, message=f"Source '{sn}' onboarded successfully!", sql=sql
        )
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@router.put("/sources/{source_name}")
def update_source(source_name: str, update: SourceUpdate):
    sets = []
    if update.is_active is not None:
        sets.append(f"is_active = {str(update.is_active).lower()}")
    if update.owner_team is not None:
        sets.append(f"owner_team = '{update.owner_team}'")
    if update.sla_hours is not None:
        sets.append(f"sla_hours = {update.sla_hours}")
    if update.quality_rules_json is not None:
        try:
            json.loads(update.quality_rules_json)
        except json.JSONDecodeError as e:
            raise HTTPException(status_code=422, detail=f"Invalid quality_rules JSON: {e}")
        sets.append(f"quality_rules = '{update.quality_rules_json}'")
    if update.silver_transforms_json is not None:
        try:
            json.loads(update.silver_transforms_json)
        except json.JSONDecodeError as e:
            raise HTTPException(status_code=422, detail=f"Invalid silver_transforms JSON: {e}")
        sets.append(f"silver_transforms = '{update.silver_transforms_json}'")

    if not sets:
        raise HTTPException(status_code=400, detail="No fields to update")

    today = date.today().isoformat()
    sets.append(f"last_modified_date = '{today}'")
    sql = f"UPDATE {CONFIG_TABLE} SET {', '.join(sets)} WHERE source_name = '{source_name}'"
    try:
        run_sql(sql)
        return {"success": True, "message": f"Source '{source_name}' updated."}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@router.delete("/sources/{source_name}")
def deactivate_source(source_name: str):
    today = date.today().isoformat()
    sql = f"UPDATE {CONFIG_TABLE} SET is_active = false, last_modified_date = '{today}' WHERE source_name = '{source_name}'"
    try:
        run_sql(sql)
        return {"success": True, "message": f"Source '{source_name}' deactivated."}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/sources/{source_name}/delete")
def delete_pipeline(source_name: str):
    _, rows = run_sql(
        f"SELECT target_table_prefix FROM {CONFIG_TABLE} WHERE source_name = '{source_name}'"
    )
    if not rows:
        raise HTTPException(status_code=404, detail="Source not found")
    prefix = rows[0][0]
    dropped: list[str] = []
    errors: list[str] = []
    for layer in ["bronze", "silver"]:
        tbl = f"{CATALOG}.{SCHEMA}.{layer}_{prefix}"
        try:
            run_sql(f"DROP TABLE IF EXISTS {tbl}")
            dropped.append(tbl)
        except Exception as e:
            errors.append(f"{tbl}: {e}")
    gold_tbl = f"{CATALOG}.{SCHEMA}.gold_{prefix}_summary"
    try:
        run_sql(f"DROP TABLE IF EXISTS {gold_tbl}")
        dropped.append(gold_tbl)
    except Exception as e:
        errors.append(f"{gold_tbl}: {e}")
    try:
        run_sql(f"DELETE FROM {CONFIG_TABLE} WHERE source_name = '{source_name}'")
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Tables dropped but config delete failed: {e}")
    msg = f"Pipeline '{source_name}' deleted. Dropped: {', '.join(dropped)}."
    if errors:
        msg += f" Warnings: {'; '.join(errors)}"
    return {"success": True, "message": msg}


# --------------- Table stats & preview ---------------


@router.get("/sources/{source_name}/tables", response_model=list[TableStats])
def get_table_stats(source_name: str):
    _, rows = run_sql(
        f"SELECT target_table_prefix FROM {CONFIG_TABLE} WHERE source_name = '{source_name}'"
    )
    if not rows:
        raise HTTPException(status_code=404, detail="Source not found")
    prefix = rows[0][0]
    results = []
    for layer in ["bronze", "silver", "gold"]:
        suffix = "_summary" if layer == "gold" else ""
        table = f"{CATALOG}.{SCHEMA}.{layer}_{prefix}{suffix}"
        try:
            _, cnt = run_sql(f"SELECT count(*) FROM {table}")
            results.append(
                TableStats(layer=layer, table_name=table, row_count=int(cnt[0][0]), exists=True)
            )
        except Exception:
            results.append(
                TableStats(layer=layer, table_name=table, row_count=0, exists=False)
            )
    return results


@router.get("/sources/{source_name}/preview/{layer}", response_model=PreviewData)
def preview_table(source_name: str, layer: str):
    if layer not in ("bronze", "silver", "gold"):
        raise HTTPException(status_code=400, detail="Layer must be bronze, silver, or gold")
    _, rows = run_sql(
        f"SELECT target_table_prefix FROM {CONFIG_TABLE} WHERE source_name = '{source_name}'"
    )
    if not rows:
        raise HTTPException(status_code=404, detail="Source not found")
    prefix = rows[0][0]
    suffix = "_summary" if layer == "gold" else ""
    table = f"{CATALOG}.{SCHEMA}.{layer}_{prefix}{suffix}"
    try:
        cols, data = run_sql(f"SELECT * FROM {table} LIMIT 20")
        clean_rows = [[str(v) if v is not None else "" for v in row] for row in data]
        return PreviewData(columns=cols, rows=clean_rows, table_name=table, layer=layer)
    except Exception as e:
        raise HTTPException(status_code=404, detail=f"Table {table} not found: {e}")


# --------------- Pipeline ---------------


@router.get("/pipeline/status", response_model=PipelineStatus)
def pipeline_status():
    try:
        w = get_client()
        host = w.config.host.rstrip("/")
        job = w.jobs.get(int(JOB_ID))
        job_name = job.settings.name if job.settings else f"Job {JOB_ID}"
        job_url = f"{host}/jobs/{JOB_ID}"
        runs = list(w.jobs.list_runs(job_id=int(JOB_ID), limit=1))
        if not runs:
            return PipelineStatus(
                state="NEVER_RUN", message="No runs found",
                job_name=job_name, job_url=job_url,
            )
        r = runs[0]
        state = str(r.state.life_cycle_state) if r.state else "UNKNOWN"
        result = str(r.state.result_state) if r.state and r.state.result_state else ""
        display_state = result if result else state
        start = r.start_time or 0
        from datetime import datetime, timezone
        ts = datetime.fromtimestamp(start / 1000, tz=timezone.utc).isoformat() if start else ""
        run_url = f"{host}/jobs/{JOB_ID}/runs/{r.run_id}" if r.run_id else ""
        return PipelineStatus(
            state=display_state.replace("RunLifeCycleState.", "").replace("RunResultState.", ""),
            last_run_time=ts,
            message=f"Run {r.run_id}",
            job_name=job_name,
            job_url=job_url,
            run_url=run_url,
        )
    except Exception as e:
        return PipelineStatus(state="ERROR", message=str(e))


@router.post("/pipeline/trigger")
def trigger_pipeline():
    try:
        w = get_client()
        run = w.jobs.run_now(job_id=int(JOB_ID))
        return {
            "success": True,
            "message": f"Pipeline triggered! Run ID: {run.run_id}",
            "run_id": run.run_id,
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/config")
def get_config():
    try:
        host = get_client().config.host.rstrip("/")
    except Exception:
        host = ""
    config_table_url = f"{host}/explore/data/{CATALOG}/{SCHEMA}/ingestion_config" if host else ""
    return {
        "catalog": CATALOG,
        "schema": SCHEMA,
        "config_table": CONFIG_TABLE,
        "job_id": JOB_ID,
        "host": host,
        "config_table_url": config_table_url,
    }
