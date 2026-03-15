import os
import sys
from pathlib import Path

print("[APP] Starting FastAPI backend...", flush=True)

from fastapi import FastAPI
from fastapi.responses import HTMLResponse, JSONResponse

from .router import router

app = FastAPI(title="Source Onboarding", docs_url="/api/docs", openapi_url="/api/openapi.json")
app.include_router(router)


@app.get("/metrics")
def metrics():
    return JSONResponse({"status": "ok"})


try:
    from ._static import INDEX_HTML

    print(f"[APP] Loaded inline SPA ({len(INDEX_HTML)} bytes)", flush=True)

    @app.get("/{full_path:path}", response_class=HTMLResponse)
    async def serve_spa(full_path: str):
        return HTMLResponse(INDEX_HTML)

except ImportError:
    print("[APP] WARNING: _static module not found, serving fallback", flush=True)

    @app.get("/", response_class=HTMLResponse)
    async def fallback_root():
        return HTMLResponse(
            "<h1>Source Onboarding</h1>"
            "<p>Frontend not bundled. API is at <a href='/api/docs'>/api/docs</a></p>"
        )


print("[APP] FastAPI app ready", flush=True)
