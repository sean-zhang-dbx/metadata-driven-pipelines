from pydantic import BaseModel, Field
from typing import Optional


class SourceOut(BaseModel):
    source_name: str
    file_format: str
    target_table_prefix: str
    primary_keys: str = ""
    is_active: bool = True
    owner_team: str = ""
    sla_hours: int = 24


class SourceIn(BaseModel):
    source_name: str = Field(..., min_length=1)
    source_path: str = Field(..., min_length=1)
    file_format: str = Field(default="csv")
    target_table_prefix: Optional[str] = None
    primary_keys: Optional[str] = ""
    partition_columns: Optional[str] = ""
    quality_rules_json: Optional[str] = "{}"
    silver_transforms_json: Optional[str] = (
        '{"trim_columns":[],"uppercase_columns":[],"add_columns":{}}'
    )
    owner_team: Optional[str] = "Data Engineering"
    sla_hours: Optional[int] = 24


class SourceUpdate(BaseModel):
    is_active: Optional[bool] = None
    owner_team: Optional[str] = None
    sla_hours: Optional[int] = None
    quality_rules_json: Optional[str] = None
    silver_transforms_json: Optional[str] = None


class SourceCreateResult(BaseModel):
    success: bool
    message: str
    sql: str


class TableStats(BaseModel):
    layer: str
    table_name: str
    row_count: int
    exists: bool


class PipelineStatus(BaseModel):
    state: str
    last_run_time: str = ""
    message: str = ""
    job_name: str = ""
    job_url: str = ""
    run_url: str = ""


class PreviewData(BaseModel):
    columns: list[str]
    rows: list[list[str]]
    table_name: str
    layer: str
