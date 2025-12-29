import pytest
import asyncio
import time
from fastapi.testclient import TestClient
from sqlmodel import Session, select
from app.main import app
from app.db.sync_engine import engine
from app.core.security import create_access_token
from app.db.models import User, Organization, OrganizationMember, OrganizationRole, BulkDLQJob, BulkDLQJobItem, ExportJob

client = TestClient(app)


def auth_headers_for_email(email: str):
    token = create_access_token(email)
    return {"Authorization": f"Bearer {token}"}


def test_export_async_full_lifecycle():
    """Test complete async export flow: create job → create export → poll status → download artifact."""
    from app.db.base import Base
    Base.metadata.create_all(engine)

    # Setup: create org, user, membership, DLQ job with items
    email = f'e2e_export+{int(time.time())}@example.invalid'
    headers = auth_headers_for_email(email)
    
    with Session(engine) as s:
        u = User(email=email, hashed_password='x')
        s.add(u)
        s.commit()
        s.refresh(u)
        
        org = Organization(name='e2e-export-org')
        s.add(org)
        s.commit()
        s.refresh(org)
        
        m = OrganizationMember(user_id=u.id, org_id=org.id, role=OrganizationRole.OWNER)
        s.add(m)
        s.commit()
        org_id = org.id

    # Create a bulk DLQ job with 3 items
    with Session(engine) as s:
        job = BulkDLQJob(org_id=org_id, action='delete', total_items=3, status='pending')
        s.add(job)
        s.commit()
        s.refresh(job)
        job_id = job.id
        
        for i in range(3):
            item = BulkDLQJobItem(
                job_id=job_id, 
                dead_letter_id=100 + i,
                status='failed',
                attempts=1,
                last_error=f'error_{i}'
            )
            s.add(item)
        s.commit()

    # Step 1: Create async export job (202 Accepted)
    res = client.post(
        f'/api/v1/orgs/{org_id}/webhook-deadletters/bulk/{job_id}/export_async',
        json={'format': 'csv'},
        headers=headers
    )
    assert res.status_code == 202, f"Expected 202, got {res.status_code}: {res.text}"
    data = res.json()
    export_id = data['export_id']
    assert export_id is not None
    assert data['status'] == 'pending'

    # Step 2: Verify export job exists in DB
    with Session(engine) as s:
        export_job = s.get(ExportJob, export_id)
        assert export_job is not None
        assert export_job.org_id == org_id
        assert export_job.format == 'csv'
        assert export_job.status in ('pending', 'completed', 'failed')

    # Step 3: Process export job (simulate background worker)
    from app.services.export_jobs import process_export_job
    process_export_job(export_id)

    # Step 4: Poll status endpoint (should show completed)
    max_retries = 5
    for attempt in range(max_retries):
        status_res = client.get(
            f'/api/v1/orgs/{org_id}/webhook-deadletters/bulk/exports/{export_id}',
            headers=headers
        )
        assert status_res.status_code == 200, f"Status poll failed: {status_res.text}"
        status_data = status_res.json()
        if status_data['status'] == 'completed':
            break
        time.sleep(0.1)
    
    assert status_data['status'] == 'completed', f"Export should be completed, got {status_data['status']}"
    assert status_data['file_ready'] is True
    assert status_data['file_name'] is not None

    # Step 5: Download the artifact
    download_res = client.get(
        f'/api/v1/orgs/{org_id}/webhook-deadletters/bulk/exports/{export_id}/download',
        headers=headers
    )
    assert download_res.status_code == 200
    assert 'text/csv' in download_res.headers.get('content-type', '')
    
    # Verify CSV content
    csv_content = download_res.text
    assert 'id' in csv_content
    assert 'dead_letter_id' in csv_content
    assert 'status' in csv_content
    # Should have 4 rows: header + 3 data rows
    rows = csv_content.strip().split('\n')
    assert len(rows) == 4, f"Expected 4 rows (header + 3 items), got {len(rows)}"

    # Step 6: Verify sync export endpoint also works with wait
    sync_res = client.get(
        f'/api/v1/orgs/{org_id}/webhook-deadletters/bulk/{job_id}/export?format=json&wait=true&wait_seconds=5',
        headers=headers
    )
    assert sync_res.status_code == 200
    items = sync_res.json()
    assert isinstance(items, list)
    assert len(items) == 3
    for item in items:
        assert item['status'] == 'failed'
        assert 'dead_letter_id' in item
        assert 'last_error' in item


def test_export_async_validation():
    """Test export async endpoint validation."""
    from app.db.base import Base
    Base.metadata.create_all(engine)

    email = f'e2e_validation+{int(time.time())}@example.invalid'
    headers = auth_headers_for_email(email)
    
    with Session(engine) as s:
        u = User(email=email, hashed_password='x')
        s.add(u)
        s.commit()
        s.refresh(u)
        
        org = Organization(name='e2e-validation-org')
        s.add(org)
        s.commit()
        s.refresh(org)
        
        m = OrganizationMember(user_id=u.id, org_id=org.id, role=OrganizationRole.OWNER)
        s.add(m)
        s.commit()
        org_id = org.id

    with Session(engine) as s:
        job = BulkDLQJob(org_id=org_id, action='delete', total_items=0, status='pending')
        s.add(job)
        s.commit()
        s.refresh(job)
        job_id = job.id

    # Invalid format should return 400
    res = client.post(
        f'/api/v1/orgs/{org_id}/webhook-deadletters/bulk/{job_id}/export_async',
        json={'format': 'xml'},
        headers=headers
    )
    assert res.status_code == 400

    # Valid format should succeed
    res = client.post(
        f'/api/v1/orgs/{org_id}/webhook-deadletters/bulk/{job_id}/export_async',
        json={'format': 'json'},
        headers=headers
    )
    assert res.status_code == 202


def test_export_sync_wait_validation():
    """Test sync export endpoint wait_seconds validation."""
    from app.db.base import Base
    Base.metadata.create_all(engine)

    email = f'e2e_wait_val+{int(time.time())}@example.invalid'
    headers = auth_headers_for_email(email)
    
    with Session(engine) as s:
        u = User(email=email, hashed_password='x')
        s.add(u)
        s.commit()
        s.refresh(u)
        
        org = Organization(name='e2e-wait-validation-org')
        s.add(org)
        s.commit()
        s.refresh(org)
        
        m = OrganizationMember(user_id=u.id, org_id=org.id, role=OrganizationRole.OWNER)
        s.add(m)
        s.commit()
        org_id = org.id

    with Session(engine) as s:
        job = BulkDLQJob(org_id=org_id, action='delete', total_items=0, status='pending')
        s.add(job)
        s.commit()
        s.refresh(job)
        job_id = job.id

    # wait_seconds too low
    res = client.get(
        f'/api/v1/orgs/{org_id}/webhook-deadletters/bulk/{job_id}/export?format=json&wait=true&wait_seconds=0',
        headers=headers
    )
    assert res.status_code == 400

    # wait_seconds too high
    res = client.get(
        f'/api/v1/orgs/{org_id}/webhook-deadletters/bulk/{job_id}/export?format=json&wait=true&wait_seconds=31',
        headers=headers
    )
    assert res.status_code == 400

    # Valid wait_seconds
    res = client.get(
        f'/api/v1/orgs/{org_id}/webhook-deadletters/bulk/{job_id}/export?format=json&wait=true&wait_seconds=5',
        headers=headers
    )
    assert res.status_code == 200
