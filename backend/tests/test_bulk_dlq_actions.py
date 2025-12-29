"""
Tests for bulk DLQ action endpoints.
"""
import pytest
from datetime import datetime, timezone
from sqlalchemy import create_engine
from sqlalchemy.orm import Session
from tempfile import NamedTemporaryFile

from app.db.base import Base
from app.db.models import Organization, User, WebhookDeadLetter, BulkDLQJob, BulkDLQJobItem, OrganizationMember, OrganizationRole


def test_bulk_dlq_job_creation():
    """Test creating a bulk DLQ job with items."""
    with NamedTemporaryFile(delete=False, suffix=".db") as f:
        test_db_path = f.name

    engine = create_engine(f"sqlite:///{test_db_path}")
    Base.metadata.create_all(bind=engine)

    with Session(bind=engine) as session:
        # Setup org
        org = Organization(name="Test Org")
        session.add(org)
        session.flush()

        # Create dead letters
        dls = []
        for i in range(5):
            dl = WebhookDeadLetter(
                org_id=org.id,
                url=f"https://example.com/webhook{i}",
                payload={"test": f"data{i}"},
                failure_reason="Timeout",
            )
            session.add(dl)
            dls.append(dl)

        session.flush()

        # Create bulk job
        job = BulkDLQJob(
            org_id=org.id,
            action="replay",
            status="pending",
            total_items=len(dls),
        )
        session.add(job)
        session.flush()

        # Create job items
        for dl in dls:
            item = BulkDLQJobItem(
                job_id=job.id,
                dead_letter_id=dl.id,
                status="pending"
            )
            session.add(item)

        session.commit()
        session.refresh(job)

        # Verify
        assert job.id is not None
        assert job.org_id == org.id
        assert job.action == "replay"
        assert job.status == "pending"
        assert job.total_items == 5
        assert job.processed_items == 0

        # Verify items
        items = session.query(BulkDLQJobItem).filter(BulkDLQJobItem.job_id == job.id).all()
        assert len(items) == 5
        assert all(item.status == "pending" for item in items)


def test_bulk_dlq_job_progress_tracking():
    """Test tracking progress of bulk DLQ job."""
    with NamedTemporaryFile(delete=False, suffix=".db") as f:
        test_db_path = f.name

    engine = create_engine(f"sqlite:///{test_db_path}")
    Base.metadata.create_all(bind=engine)

    with Session(bind=engine) as session:
        org = Organization(name="Test Org")
        session.add(org)
        session.flush()

        # Create bulk job
        job = BulkDLQJob(
            org_id=org.id,
            action="delete",
            status="running",
            total_items=100,
            processed_items=25,
            succeeded_items=20,
            failed_items=5,
        )
        session.add(job)
        session.commit()
        session.refresh(job)

        # Verify progress calculation
        progress = (job.processed_items / job.total_items) * 100
        assert progress == 25.0
        assert job.succeeded_items == 20
        assert job.failed_items == 5


def test_bulk_dlq_job_cancellation():
    """Test cancelling a bulk DLQ job."""
    with NamedTemporaryFile(delete=False, suffix=".db") as f:
        test_db_path = f.name

    engine = create_engine(f"sqlite:///{test_db_path}")
    Base.metadata.create_all(bind=engine)

    with Session(bind=engine) as session:
        org = Organization(name="Test Org")
        session.add(org)
        session.flush()

        job = BulkDLQJob(
            org_id=org.id,
            action="replay",
            status="running",
            total_items=100,
            cancel_requested=False,
        )
        session.add(job)
        session.commit()

        job_id = job.id

    # Cancel the job
    with Session(bind=engine) as session:
        job = session.query(BulkDLQJob).filter(BulkDLQJob.id == job_id).first()
        assert not job.cancel_requested

        job.cancel_requested = True
        session.add(job)
        session.commit()
        session.refresh(job)

        # Verify
        assert job.cancel_requested


def test_bulk_dlq_job_pause():
    """Test pausing a bulk DLQ job."""
    with NamedTemporaryFile(delete=False, suffix=".db") as f:
        test_db_path = f.name

    engine = create_engine(f"sqlite:///{test_db_path}")
    Base.metadata.create_all(bind=engine)

    with Session(bind=engine) as session:
        org = Organization(name="Test Org")
        session.add(org)
        session.flush()

        job = BulkDLQJob(
            org_id=org.id,
            action="export",
            status="running",
            total_items=100,
            pause_requested=False,
        )
        session.add(job)
        session.commit()

        job_id = job.id

    # Pause the job
    with Session(bind=engine) as session:
        job = session.query(BulkDLQJob).filter(BulkDLQJob.id == job_id).first()
        assert not job.pause_requested

        job.pause_requested = True
        session.add(job)
        session.commit()
        session.refresh(job)

        # Verify
        assert job.pause_requested


def test_bulk_dlq_job_filtering():
    """Test querying bulk jobs with filters."""
    with NamedTemporaryFile(delete=False, suffix=".db") as f:
        test_db_path = f.name

    engine = create_engine(f"sqlite:///{test_db_path}")
    Base.metadata.create_all(bind=engine)

    with Session(bind=engine) as session:
        org = Organization(name="Test Org")
        session.add(org)
        session.flush()

        # Create multiple jobs with different actions and statuses
        jobs = [
            BulkDLQJob(org_id=org.id, action="replay", status="completed", total_items=50),
            BulkDLQJob(org_id=org.id, action="replay", status="running", total_items=100),
            BulkDLQJob(org_id=org.id, action="delete", status="pending", total_items=25),
            BulkDLQJob(org_id=org.id, action="export", status="failed", total_items=75),
        ]

        for job in jobs:
            session.add(job)

        session.commit()
        org_id = org.id

    # Test filtering by action
    with Session(bind=engine) as session:
        replay_jobs = session.query(BulkDLQJob).filter(
            BulkDLQJob.org_id == org_id,
            BulkDLQJob.action == "replay"
        ).all()
        assert len(replay_jobs) == 2
        assert all(j.action == "replay" for j in replay_jobs)

    # Test filtering by status
    with Session(bind=engine) as session:
        pending_jobs = session.query(BulkDLQJob).filter(
            BulkDLQJob.org_id == org_id,
            BulkDLQJob.status == "pending"
        ).all()
        assert len(pending_jobs) == 1
        assert pending_jobs[0].action == "delete"

    # Test filtering by both
    with Session(bind=engine) as session:
        replay_completed = session.query(BulkDLQJob).filter(
            BulkDLQJob.org_id == org_id,
            BulkDLQJob.action == "replay",
            BulkDLQJob.status == "completed"
        ).all()
        assert len(replay_completed) == 1
        assert replay_completed[0].total_items == 50


def test_bulk_dlq_job_item_status_tracking():
    """Test tracking status of individual job items."""
    with NamedTemporaryFile(delete=False, suffix=".db") as f:
        test_db_path = f.name

    engine = create_engine(f"sqlite:///{test_db_path}")
    Base.metadata.create_all(bind=engine)

    with Session(bind=engine) as session:
        org = Organization(name="Test Org")
        session.add(org)
        session.flush()

        dl = WebhookDeadLetter(
            org_id=org.id,
            url="https://example.com/webhook",
            payload={"test": "data"},
        )
        session.add(dl)
        session.flush()

        job = BulkDLQJob(
            org_id=org.id,
            action="replay",
            status="running",
            total_items=1,
        )
        session.add(job)
        session.flush()

        item = BulkDLQJobItem(
            job_id=job.id,
            dead_letter_id=dl.id,
            status="pending"
        )
        session.add(item)
        session.commit()

        item_id = item.id

    # Update item status to processing
    with Session(bind=engine) as session:
        item = session.query(BulkDLQJobItem).filter(BulkDLQJobItem.id == item_id).first()
        assert item.status == "pending"
        assert item.attempts == 0

        item.status = "processing"
        item.attempts = 1
        session.add(item)
        session.commit()
        session.refresh(item)

        assert item.status == "processing"
        assert item.attempts == 1

    # Update item to succeeded
    with Session(bind=engine) as session:
        item = session.query(BulkDLQJobItem).filter(BulkDLQJobItem.id == item_id).first()
        item.status = "succeeded"
        item.processed_at = datetime.now(timezone.utc)
        session.add(item)
        session.commit()
        session.refresh(item)

        assert item.status == "succeeded"
        assert item.processed_at is not None
