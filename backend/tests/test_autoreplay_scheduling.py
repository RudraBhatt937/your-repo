"""
Tests for auto-replay scheduling of webhook dead letters.
"""
import pytest
from datetime import datetime, timedelta, timezone
from sqlalchemy import create_engine
from sqlalchemy.orm import Session
from tempfile import NamedTemporaryFile

from app.db.base import Base
from app.db.models import Organization, WebhookDeadLetter


def test_autoreplay_scheduling_fields():
    """Test that auto-replay scheduling fields work correctly."""
    with NamedTemporaryFile(delete=False, suffix=".db") as f:
        test_db_path = f.name

    engine = create_engine(f"sqlite:///{test_db_path}")
    Base.metadata.create_all(bind=engine)

    with Session(bind=engine) as session:
        # Create organization
        org = Organization(name="Test Org")
        session.add(org)
        session.flush()

        # Create dead letter with auto-replay config
        now = datetime.now(timezone.utc)
        scheduled_at = now + timedelta(seconds=600)

        dl = WebhookDeadLetter(
            org_id=org.id,
            url="https://example.com/webhook",
            payload={"test": "data"},
            failure_reason="Connection timeout",
            auto_replay_enabled=True,
            auto_replay_scheduled_at=scheduled_at,
            auto_replay_max_attempts=5,
            auto_replay_delay_seconds=600,
            replay_count=0,
        )
        session.add(dl)
        session.commit()
        session.refresh(dl)

        # Verify all fields
        assert dl.auto_replay_enabled is True
        assert dl.auto_replay_scheduled_at is not None
        assert dl.auto_replay_max_attempts == 5
        assert dl.auto_replay_delay_seconds == 600
        assert dl.replay_count == 0


def test_schedule_autoreplay():
    """Test scheduling automatic replay for a dead letter."""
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
            failure_reason="Connection timeout",
            replay_count=0,
        )
        session.add(dl)
        session.commit()

        org_id = org.id
        dl_id = dl.id

    # Test scheduling
    with Session(bind=engine) as session:
        dl = session.query(WebhookDeadLetter).filter(WebhookDeadLetter.id == dl_id).first()
        assert dl is not None
        assert not dl.auto_replay_enabled

        # Schedule auto-replay
        delay_seconds = 600
        max_attempts = 5

        now = datetime.now(timezone.utc)
        scheduled_at = now + timedelta(seconds=delay_seconds)

        dl.auto_replay_enabled = True
        dl.auto_replay_scheduled_at = scheduled_at
        dl.auto_replay_max_attempts = max_attempts
        dl.auto_replay_delay_seconds = delay_seconds

        session.add(dl)
        session.commit()
        session.refresh(dl)

        # Verify
        assert dl.auto_replay_enabled
        assert dl.auto_replay_scheduled_at is not None
        assert dl.auto_replay_max_attempts == 5
        assert dl.auto_replay_delay_seconds == 600


def test_cancel_autoreplay():
    """Test cancelling scheduled automatic replay."""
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
            failure_reason="Connection timeout",
            replay_count=0,
            auto_replay_enabled=True,
            auto_replay_scheduled_at=datetime.now(timezone.utc) + timedelta(seconds=300),
            auto_replay_max_attempts=3,
            auto_replay_delay_seconds=300,
        )
        session.add(dl)
        session.commit()

        org_id = org.id
        dl_id = dl.id

    # Test cancelling
    with Session(bind=engine) as session:
        dl = session.query(WebhookDeadLetter).filter(WebhookDeadLetter.id == dl_id).first()
        assert dl.auto_replay_enabled

        # Cancel
        dl.auto_replay_enabled = False
        dl.auto_replay_scheduled_at = None

        session.add(dl)
        session.commit()
        session.refresh(dl)

        # Verify
        assert not dl.auto_replay_enabled
        assert dl.auto_replay_scheduled_at is None


def test_query_pending_replays():
    """Test querying for dead letters ready for replay."""
    with NamedTemporaryFile(delete=False, suffix=".db") as f:
        test_db_path = f.name

    engine = create_engine(f"sqlite:///{test_db_path}")
    Base.metadata.create_all(bind=engine)

    with Session(bind=engine) as session:
        org = Organization(name="Test Org")
        session.add(org)
        session.flush()

        now = datetime.now(timezone.utc)

        # Create DL with past scheduled time (ready for replay)
        dl_past = WebhookDeadLetter(
            org_id=org.id,
            url="https://example.com/webhook1",
            payload={"test": "data"},
            auto_replay_enabled=True,
            auto_replay_scheduled_at=now - timedelta(seconds=60),  # 1 minute in past
            auto_replay_max_attempts=3,
            replay_count=0,
        )

        # Create DL with future scheduled time (not ready)
        dl_future = WebhookDeadLetter(
            org_id=org.id,
            url="https://example.com/webhook2",
            payload={"test": "data"},
            auto_replay_enabled=True,
            auto_replay_scheduled_at=now + timedelta(seconds=600),  # 10 minutes in future
            auto_replay_max_attempts=3,
            replay_count=0,
        )

        # Create DL that's already maxed out attempts
        dl_maxed = WebhookDeadLetter(
            org_id=org.id,
            url="https://example.com/webhook3",
            payload={"test": "data"},
            auto_replay_enabled=True,
            auto_replay_scheduled_at=now - timedelta(seconds=60),
            auto_replay_max_attempts=3,
            replay_count=3,  # Already at max
        )

        session.add_all([dl_past, dl_future, dl_maxed])
        session.commit()

        # Query for pending replays
        from sqlalchemy import and_
        pending = session.query(WebhookDeadLetter).filter(
            and_(
                WebhookDeadLetter.auto_replay_enabled == True,
                WebhookDeadLetter.auto_replay_scheduled_at <= now,
                WebhookDeadLetter.replay_count < WebhookDeadLetter.auto_replay_max_attempts,
            )
        ).all()

        # Should only get dl_past
        assert len(pending) == 1
        assert pending[0].url == "https://example.com/webhook1"
