"""
Self-Service Source Onboarding App
==================================
Gradio 4.44 compatible (Databricks Apps pre-installed version).
"""

import json
import os
import sys
import traceback
from datetime import date

print("[APP] Starting...", flush=True)

CATALOG = os.getenv("CATALOG", "")
SCHEMA = os.getenv("SCHEMA", "")
WAREHOUSE_ID = os.getenv("DATABRICKS_WAREHOUSE_ID", "")
print(f"[APP] CATALOG={CATALOG} SCHEMA={SCHEMA} WH={WAREHOUSE_ID}", flush=True)

if not CATALOG or not SCHEMA or not WAREHOUSE_ID:
    print("[APP] FATAL: missing env vars", flush=True)
    sys.exit(1)

CONFIG_TABLE = f"{CATALOG}.{SCHEMA}.ingestion_config"

import gradio as gr
print(f"[APP] gradio {gr.__version__}", flush=True)

from databricks.sdk import WorkspaceClient

try:
    w = WorkspaceClient()
    print("[APP] SDK ready", flush=True)
except Exception as e:
    print(f"[APP] SDK init failed: {e}", flush=True)
    traceback.print_exc()
    w = None


def run_sql(sql):
    resp = w.statement_execution.execute_statement(
        warehouse_id=WAREHOUSE_ID, statement=sql, wait_timeout="30s",
    )
    state = str(resp.status.state)
    if "SUCCEEDED" in state:
        cols = [c.name for c in resp.manifest.schema.columns]
        rows = resp.result.data_array if resp.result and resp.result.data_array else []
        return cols, rows
    err = resp.status.error.message if resp.status.error else state
    raise RuntimeError(err)


def load_sources():
    if not w:
        return [["SDK not ready", "", "", "", "", "", ""]]
    try:
        _, rows = run_sql(
            f"SELECT source_name, file_format, target_table_prefix, "
            f"primary_keys, is_active, owner_team, sla_hours "
            f"FROM {CONFIG_TABLE} ORDER BY source_name"
        )
        print(f"[APP] loaded {len(rows)} sources", flush=True)
        return rows if rows else [["(no sources found)", "", "", "", "", "", ""]]
    except Exception as e:
        print(f"[APP] load err: {e}", flush=True)
        return [[f"Error: {e}", "", "", "", "", "", ""]]


def make_sql(name, path, fmt, prefix, pkeys, pcols, qr, st, owner, sla):
    if not name or not name.strip():
        return "Source name required.", ""
    if not path or not path.strip():
        return "Source path required.", ""
    sn = name.strip().lower().replace(" ", "_")
    tp = (prefix or sn).strip().lower().replace(" ", "_")
    pk = (pkeys or "").strip()
    pc = (pcols or "").strip()
    ow = (owner or "Data Engineering").strip()
    sl = int(sla or 24)
    qrv = qr.strip() if qr and qr.strip() else "{}"
    stv = st.strip() if st and st.strip() else '{"trim_columns":[],"uppercase_columns":[],"add_columns":{}}'
    for label, val in [("Quality rules", qrv), ("Silver transforms", stv)]:
        try:
            json.loads(val)
        except Exception as e:
            return f"{label} invalid JSON: {e}", ""
    today = date.today().isoformat()
    eq = qrv.replace("'", "\\'")
    es = stv.replace("'", "\\'")
    sql = (
        f"INSERT INTO {CONFIG_TABLE} VALUES (\n"
        f"  '{sn}', '{path.strip()}', '{fmt}',\n"
        f"  '{CATALOG}', '{SCHEMA}', '{tp}',\n"
        f"  '{pk}', '{pc}',\n"
        f"  '{eq}',\n"
        f"  '{es}',\n"
        f"  true, '{ow}', {sl}, '{today}', '{today}'\n"
        f")"
    )
    return "", sql


def do_preview(name, path, fmt, prefix, pk, pc, qr, st, owner, sla):
    return make_sql(name, path, fmt, prefix, pk, pc, qr, st, owner, sla)


def do_execute(name, path, fmt, prefix, pk, pc, qr, st, owner, sla):
    err, sql = make_sql(name, path, fmt, prefix, pk, pc, qr, st, owner, sla)
    if err:
        return err, sql
    if not w:
        return "SDK not ready", sql
    try:
        run_sql(sql)
        return f"Source **{name.strip().lower().replace(' ', '_')}** onboarded!", sql
    except Exception as e:
        return f"Error: {e}", sql


print("[APP] building UI...", flush=True)

HINT = f"/Volumes/{CATALOG}/{SCHEMA}/landing_zone/<folder>"

with gr.Blocks(
    title="Source Onboarding",
    theme=gr.themes.Soft(),
) as demo:

    gr.Markdown(
        "# Self-Service Source Onboarding\n"
        "Same config table powers the SDP pipeline — no code changes needed."
    )

    with gr.Tab("Source Catalog"):
        gr.Markdown("Click **Load** to see all configured sources.")
        tbl = gr.Dataframe(
            headers=["source_name", "file_format", "target_table_prefix",
                     "primary_keys", "is_active", "owner_team", "sla_hours"],
            interactive=False,
            wrap=True,
        )
        load_btn = gr.Button("Load Sources", variant="primary")
        load_btn.click(fn=load_sources, inputs=[], outputs=[tbl])

    with gr.Tab("Onboard New Source"):
        gr.Markdown("### New Source Configuration")
        with gr.Row():
            with gr.Column():
                i_name = gr.Textbox(label="Source Name", placeholder="supply_chain_shipments")
                i_path = gr.Textbox(label="Source Path", placeholder=HINT)
                i_fmt = gr.Dropdown(["csv", "json", "parquet"], value="csv", label="Format")
                i_prefix = gr.Textbox(label="Table Prefix", placeholder="(defaults to name)")
                i_pk = gr.Textbox(label="Primary Keys", placeholder="shipment_id")
                i_part = gr.Textbox(label="Partition Cols", placeholder="ship_date")
            with gr.Column():
                i_qr = gr.Textbox(
                    label="Quality Rules JSON", lines=4,
                    placeholder='{"valid_id":"id IS NOT NULL"}',
                )
                i_st = gr.Textbox(
                    label="Silver Transforms JSON", lines=5,
                    placeholder='{"trim_columns":[],"uppercase_columns":[],"add_columns":{}}',
                )
                i_owner = gr.Textbox(label="Owner Team", placeholder="Supply Chain Analytics")
                i_sla = gr.Number(label="SLA hours", value=24, minimum=1, maximum=720)

        msg_out = gr.Markdown(value="")
        sql_out = gr.Code(label="Generated SQL", language="sql", interactive=False)

        with gr.Row():
            prev_btn = gr.Button("Preview SQL", variant="secondary")
            exec_btn = gr.Button("Execute", variant="primary")

        form_inputs = [i_name, i_path, i_fmt, i_prefix, i_pk, i_part, i_qr, i_st, i_owner, i_sla]
        prev_btn.click(fn=do_preview, inputs=form_inputs, outputs=[msg_out, sql_out])
        exec_btn.click(fn=do_execute, inputs=form_inputs, outputs=[msg_out, sql_out])

    gr.Markdown(f"---\n`{CONFIG_TABLE}` · warehouse `{WAREHOUSE_ID}`")

print("[APP] launching on 0.0.0.0:8080", flush=True)

if __name__ == "__main__":
    demo.launch(server_name="0.0.0.0", server_port=8080)
