from fastapi import APIRouter
import os

from app.core.settings import settings

api_router = APIRouter()

# Import submodules conditionally to avoid ImportError during partial checkouts / tests
_subs = {}
for _name in ("auth", "meetings", "orgs", "integrations", "webhooks", "retention", "admin", "maintenance"):
    try:
        _subs[_name] = __import__(f"app.api.v1.{_name}", fromlist=["router"]) 
    except Exception:
        _subs[_name] = None

if _subs.get("auth"):
    api_router.include_router(_subs["auth"].router, prefix="/auth", tags=["auth"])
if _subs.get("meetings"):
    api_router.include_router(_subs["meetings"].router, prefix="/meetings", tags=["meetings"])
if _subs.get("orgs"):
    api_router.include_router(_subs["orgs"].router, prefix="/orgs", tags=["orgs"])
if _subs.get("webhooks"):
    api_router.include_router(_subs["webhooks"].router, prefix="/orgs", tags=["org-webhooks"])
if _subs.get("retention"):
    api_router.include_router(_subs["retention"].router, prefix="/orgs", tags=["org-retention"])

if _subs.get("integrations"):
    api_router.include_router(_subs["integrations"].router, prefix="/integrations", tags=["integrations"])
if _subs.get("admin"):
    api_router.include_router(_subs["admin"].router, prefix="/admin", tags=["admin"])
if _subs.get("maintenance"):
    api_router.include_router(_subs["maintenance"].router)

def _attempt_import(name: str):
    try:
        return __import__(f"app.api.v1.{name}", fromlist=["router"])
    except Exception:
        return None

# Conditionally include test fixtures when running in test/e2e mode (guarded to avoid exposure in production)
if settings.TESTING or os.environ.get('PLAYWRIGHT_USE_FIXTURES') or os.environ.get('CI'):
    try:
        from app.api.v1 import test_fixtures
        api_router.include_router(test_fixtures.router, prefix="/test", tags=["test-fixtures"])
    except Exception:
        pass
else:
    # Test fixture endpoints intentionally omitted in normal runs
    pass


def ensure_routes():
    # Idempotently attempt to import commonly expected v1 submodules and include their routers
    global _subs
    for _name in ("auth", "meetings", "orgs", "integrations", "webhooks", "retention", "admin", "maintenance"):
        if _subs.get(_name):
            continue
        mod = _attempt_import(_name)
        if not mod:
            continue
        _subs[_name] = mod
        try:
            if _name == "auth":
                api_router.include_router(mod.router, prefix="/auth", tags=["auth"])
            if _name == "meetings":
                api_router.include_router(mod.router, prefix="/meetings", tags=["meetings"])
            if _name == "orgs":
                api_router.include_router(mod.router, prefix="/orgs", tags=["orgs"])
            if _name == "webhooks":
                api_router.include_router(mod.router, prefix="/orgs", tags=["org-webhooks"])
            if _name == "retention":
                api_router.include_router(mod.router, prefix="/orgs", tags=["org-retention"])
            if _name == "integrations":
                api_router.include_router(mod.router, prefix="/integrations", tags=["integrations"])
            if _name == "admin":
                api_router.include_router(mod.router, prefix="/admin", tags=["admin"])
            if _name == "maintenance":
                api_router.include_router(mod.router)
        except Exception:
            pass
