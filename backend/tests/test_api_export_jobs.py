import time
from fastapi.testclient import TestClient
from sqlmodel import Session

# Resilient imports: try to import the app and helpers from the usual top-level package, but
# fall back to package-relative imports when running tests locally without PYTHONPATH set.
try:
    from app.main import app
    from app.db.sync_engine import engine
    from app.core.security import create_access_token
except Exception:
    import os, sys, importlib
    BACKEND_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
    if BACKEND_ROOT not in sys.path:
        sys.path.insert(0, BACKEND_ROOT)
    try:
        from app.main import app
        from app.db.sync_engine import engine
        from app.core.security import create_access_token
    except Exception:
        # Last resort: try importing modules via package path 'backend.app.*'
        try:
            mod = importlib.import_module('backend.app.main')
            app = getattr(mod, 'app')
            engine = importlib.import_module('backend.app.db.sync_engine').engine
            create_access_token = importlib.import_module('backend.app.core.security').create_access_token
        except Exception as e:
            raise

client = TestClient(app)


def auth_headers_for_email(email: str):
    token = create_access_token(email)
    return {"Authorization": f"Bearer {token}"}


def test_create_and_process_export_job_for_dlq():
    # create DB
    from app.db.base import Base
    Base.metadata.create_all(engine)

    from app.db.models import User, Organization, OrganizationMember, OrganizationRole, BulkDLQJob, BulkDLQJobItem

    # create user/org
    email = f'exportflow+{int(time.time())}@example.invalid'
    headers = auth_headers_for_email(email)
    with Session(engine) as s:
        u = User(email=email, hashed_password='x')
        s.add(u)
        s.commit()
        s.refresh(u)
        org = Organization(name='exportflow-org')
        s.add(org)
        s.commit()
        s.refresh(org)
        m = OrganizationMember(user_id=u.id, org_id=org.id, role=OrganizationRole.OWNER)
        s.add(m)
        s.commit()
        org_id = org.id

    # create DLQ bulk job and items
    with Session(engine) as s:
        job = BulkDLQJob(org_id=org_id, action='delete', total_items=2, status='pending')
        s.add(job)
        s.commit()
        s.refresh(job)
        job_id = job.id
        it1 = BulkDLQJobItem(job_id=job_id, dead_letter_id=1, status='failed', attempts=1, last_error='boom')
        it2 = BulkDLQJobItem(job_id=job_id, dead_letter_id=2, status='succeeded', attempts=1)
        s.add(it1)
        s.add(it2)
        s.commit()

    # create export job async
    res = client.post(f'/api/v1/orgs/{org_id}/webhook-deadletters/bulk/{job_id}/export_async', json={'format': 'csv'}, headers=headers)
    assert res.status_code == 202
    data = res.json()
    export_id = data.get('export_id')
    assert export_id is not None

    # process export synchronously via service call
    from app.services.export_jobs import process_export_job
    process_export_job(export_id)

    # poll status
    status_res = client.get(f'/api/v1/orgs/{org_id}/webhook-deadletters/bulk/exports/{export_id}', headers=headers)
    assert status_res.status_code == 200
    sdata = status_res.json()
    assert sdata.get('status') == 'completed'
    assert sdata.get('file_ready') is True

    # download
    dl = client.get(f'/api/v1/orgs/{org_id}/webhook-deadletters/bulk/exports/{export_id}/download', headers=headers)
    assert dl.status_code == 200
    text = dl.text
    assert 'id,dead_letter_id,status' in text
