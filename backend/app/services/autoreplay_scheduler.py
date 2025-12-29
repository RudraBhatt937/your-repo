"""
Auto-replay scheduling service for webhook dead letters.

Handles scheduled retries of failed webhook deliveries with configurable delays and max attempts.
"""
from datetime import datetime, timedelta, timezone
from typing import Optional
from sqlalchemy import and_
from sqlalchemy.orm import Session

from app.db.models import WebhookDeadLetter, WebhookAttempt
from app.services.dlq_bulk import process_dlq_job_item


class AutoReplayScheduler:
    """Manages automatic replay scheduling and execution."""

    @staticmethod
    def schedule_autoreplay(
        db: Session,
        dead_letter_id: int,
        delay_seconds: int = 300,
        max_attempts: int = 3,
    ) -> Optional[WebhookDeadLetter]:
        """
        Schedule automatic replay for a dead letter with specified delay.

        Args:
            db: Database session
            dead_letter_id: ID of the webhook dead letter to schedule
            delay_seconds: Delay in seconds before attempting replay (default 5 mins)
            max_attempts: Maximum number of replay attempts (default 3)

        Returns:
            Updated WebhookDeadLetter or None if not found
        """
        dead_letter = db.query(WebhookDeadLetter).filter(
            WebhookDeadLetter.id == dead_letter_id
        ).first()

        if not dead_letter:
            return None

        now = datetime.now(timezone.utc)
        scheduled_at = now + timedelta(seconds=delay_seconds)

        dead_letter.auto_replay_enabled = True
        dead_letter.auto_replay_scheduled_at = scheduled_at
        dead_letter.auto_replay_max_attempts = max_attempts
        dead_letter.auto_replay_delay_seconds = delay_seconds

        db.add(dead_letter)
        db.commit()
        db.refresh(dead_letter)

        return dead_letter

    @staticmethod
    def cancel_autoreplay(db: Session, dead_letter_id: int) -> Optional[WebhookDeadLetter]:
        """
        Cancel scheduled auto-replay for a dead letter.

        Args:
            db: Database session
            dead_letter_id: ID of the webhook dead letter

        Returns:
            Updated WebhookDeadLetter or None if not found
        """
        dead_letter = db.query(WebhookDeadLetter).filter(
            WebhookDeadLetter.id == dead_letter_id
        ).first()

        if not dead_letter:
            return None

        dead_letter.auto_replay_enabled = False
        dead_letter.auto_replay_scheduled_at = None

        db.add(dead_letter)
        db.commit()
        db.refresh(dead_letter)

        return dead_letter

    @staticmethod
    def get_pending_replays(db: Session, org_id: Optional[int] = None, limit: int = 100) -> list[WebhookDeadLetter]:
        """
        Get dead letters ready for automatic replay (scheduled time has passed).

        Args:
            db: Database session
            org_id: Filter by organization (optional)
            limit: Maximum number of items to return

        Returns:
            List of WebhookDeadLetter objects ready for replay
        """
        now = datetime.now(timezone.utc)

        query = db.query(WebhookDeadLetter).filter(
            and_(
                WebhookDeadLetter.auto_replay_enabled == True,
                WebhookDeadLetter.auto_replay_scheduled_at <= now,
                WebhookDeadLetter.replay_count < WebhookDeadLetter.auto_replay_max_attempts,
            )
        )

        if org_id is not None:
            query = query.filter(WebhookDeadLetter.org_id == org_id)

        return query.limit(limit).all()

    @staticmethod
    def execute_replay(db: Session, dead_letter_id: int) -> bool:
        """
        Execute a replay attempt for a dead letter and reschedule if needed.

        Args:
            db: Database session
            dead_letter_id: ID of the webhook dead letter

        Returns:
            True if replay succeeded, False otherwise
        """
        dead_letter = db.query(WebhookDeadLetter).filter(
            WebhookDeadLetter.id == dead_letter_id
        ).first()

        if not dead_letter or not dead_letter.auto_replay_enabled:
            return False

        # Attempt replay
        try:
            # Create a webhook attempt for this replay
            attempt = WebhookAttempt(
                org_id=dead_letter.org_id,
                url=dead_letter.url,
                payload=dead_letter.payload,
                status="pending",
                dead_letter_id=dead_letter_id,
            )
            db.add(attempt)
            db.flush()

            # Update dead letter with attempt info
            dead_letter.last_replay_at = datetime.now(timezone.utc)
            dead_letter.replay_count += 1

            # Check if we've exceeded max attempts
            if dead_letter.replay_count >= dead_letter.auto_replay_max_attempts:
                dead_letter.auto_replay_enabled = False
                dead_letter.auto_replay_scheduled_at = None

            db.add(dead_letter)
            db.commit()
            db.refresh(dead_letter)

            return True

        except Exception as e:
            db.rollback()
            return False

    @staticmethod
    def bulk_schedule_autoreplay(
        db: Session,
        dead_letter_ids: list[int],
        delay_seconds: int = 300,
        max_attempts: int = 3,
    ) -> int:
        """
        Schedule automatic replay for multiple dead letters.

        Args:
            db: Database session
            dead_letter_ids: List of dead letter IDs to schedule
            delay_seconds: Delay in seconds before attempting replay
            max_attempts: Maximum number of replay attempts

        Returns:
            Number of dead letters successfully scheduled
        """
        if not dead_letter_ids:
            return 0

        now = datetime.now(timezone.utc)
        scheduled_at = now + timedelta(seconds=delay_seconds)

        updated_count = db.query(WebhookDeadLetter).filter(
            WebhookDeadLetter.id.in_(dead_letter_ids)
        ).update(
            {
                WebhookDeadLetter.auto_replay_enabled: True,
                WebhookDeadLetter.auto_replay_scheduled_at: scheduled_at,
                WebhookDeadLetter.auto_replay_max_attempts: max_attempts,
                WebhookDeadLetter.auto_replay_delay_seconds: delay_seconds,
            },
            synchronize_session=False,
        )

        db.commit()
        return updated_count
