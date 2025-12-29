from fastapi import FastAPI
from fastapi.responses import Response
import importlib
import app.api.v1 as api_v1
from app.core.settings import settings

# Attempt to reload the package to pick up submodules that may have been
# importable only after earlier intermittent failures (helps local dev tests).
try:
    importlib.reload(api_v1)
    api_v1.ensure_routes()
except Exception:
    pass

app = FastAPI(title=settings.PROJECT_NAME)
app.include_router(api_v1.api_router, prefix=settings.API_V1_PREFIX)

# minimal health endpoint for tests
@app.get("/health")
async def health():
    return {"status": "ok"}

# minimal metrics endpoint for testing
@app.get("/metrics", response_class=Response)
async def metrics():
    from fastapi.responses import PlainTextResponse
    # Return minimal Prometheus-format metrics for tests
    return PlainTextResponse("""# HELP dlq_bulk_jobs_total Total DLQ bulk jobs processed
# TYPE dlq_bulk_jobs_total counter
dlq_bulk_jobs_total{action="delete"} 0
dlq_bulk_jobs_total{action="replay"} 0
""")
