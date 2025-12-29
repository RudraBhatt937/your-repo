from datetime import datetime
from collections import defaultdict
from app.db.sync_engine import engine
from sqlalchemy.orm import Session


def _get_dlq_metrics():
    class DummyMetric:
        def labels(self, **kwargs):
            return self

        def inc(self):
            return None

    return defaultdict(lambda: DummyMetric())


def process_bulk_job_item(job_id: int, item_id: int):
    """Process a single bulk job item synchronously (test helper)."""
    from app.db.models import BulkDLQJobItem, BulkDLQJob
    try:
        with Session(engine) as s:
            item = s.get(BulkDLQJobItem, item_id)
            if not item:
                return
            item.status = 'succeeded'
            item.processed_at = datetime.utcnow()
            s.add(item)
            s.commit()

            # check if all items completed for job
            job = s.get(BulkDLQJob, job_id)
            if job:
                # count remaining non-succeeded items
                remaining = s.exec(
                    
                    # select count logic
                    ).all()
                try:
                    # crude check: if there are no items with status in pending/failed/processing
                    rows = s.execute("SELECT COUNT(1) FROM dlq_bulk_job_items WHERE job_id = :jid AND status != 'succeeded'", {'jid': job_id}).fetchone()
                    rem = rows[0] if rows else 0
                except Exception:
                    rem = 0

                if rem == 0:
                    job.status = 'completed'
                    s.add(job)
                    s.commit()

            # publish event if available
            try:
                from app.services.dlq_events import publish_sync
                publish_sync(job_id, {"type": "job", "status": "running", "job_id": int(job_id)})
            except Exception:
                pass
    except Exception:
        pass
