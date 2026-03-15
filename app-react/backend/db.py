"""Thin wrapper around the Databricks Statement Execution API."""

from databricks.sdk import WorkspaceClient

from .config import WAREHOUSE_ID

_client: WorkspaceClient | None = None


def get_client() -> WorkspaceClient:
    global _client
    if _client is None:
        _client = WorkspaceClient()
    return _client


def run_sql(sql: str) -> tuple[list[str], list[list[str]]]:
    resp = get_client().statement_execution.execute_statement(
        warehouse_id=WAREHOUSE_ID,
        statement=sql,
        wait_timeout="30s",
    )
    state = str(resp.status.state)
    if "SUCCEEDED" in state:
        cols = [c.name for c in resp.manifest.schema.columns]
        rows = (
            resp.result.data_array
            if resp.result and resp.result.data_array
            else []
        )
        return cols, rows
    err = resp.status.error.message if resp.status.error else state
    raise RuntimeError(err)
