"""Entry point for Databricks Apps runtime.

Databricks Apps expects: uvicorn app:app
"""

from backend.main import app  # noqa: F401
