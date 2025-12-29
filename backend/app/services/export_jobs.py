from datetime import datetime, timezone
import os
import tempfile
import csv
import json
import logging
from sqlmodel import Session, select
from app.db.sync_engine import engine
from app.db.models import ExportJob, BulkDLQJobItem

log = logging.getLogger(__name__)

ARTIFACT_DIR = os.environ.get('EXPORT_ARTIFACT_DIR') or os.path.join(tempfile.gettempdir(), 'mom_exports')

os.makedirs(ARTIFACT_DIR, exist_ok=True)


def process_export_job(export_id: int) -> None:
    """Sync worker that generates export artifacts for a given ExportJob."""
    try:
        with Session(engine) as s:
            job = s.get(ExportJob, export_id)
            if not job:
                log.warning('process_export_job: export job %s not found', export_id)
                return
            # mark running
            job.status = 'running'
            job.error = None
            s.add(job)
            s.commit()
            s.refresh(job)

            # currently support dlq_job exports when params contain 'dlq_job_id'
            params = job.params or {}
            if params and isinstance(params, dict) and params.get('dlq_job_id'):
                dlq_job_id = int(params.get('dlq_job_id'))
                stmt = select(BulkDLQJobItem).where(BulkDLQJobItem.job_id == dlq_job_id).order_by(BulkDLQJobItem.id)
                res = s.exec(stmt)
                items = res.all()
            else:
                items = []

            # generate file
            fname = f'export_{export_id}_{int(datetime.now(timezone.utc).timestamp())}.{job.format or "csv"}'
            fpath = os.path.join(ARTIFACT_DIR, fname)

            if (job.format or 'csv') == 'json':
                data = []
                for i in items:
                    data.append({
                        'id': i.id,
                        'dead_letter_id': i.dead_letter_id,
                        'status': i.status,
                        'attempts': i.attempts,
                        'last_error': i.last_error,
                        'last_attempted_at': i.last_attempted_at.isoformat() if getattr(i, 'last_attempted_at', None) else None,
                        'processed_at': i.processed_at.isoformat() if getattr(i, 'processed_at', None) else None,
                    })
                with open(fpath, 'w', encoding='utf-8') as fh:
                    json.dump(data, fh, default=str)
                content_type = 'application/json'
            else:
                # csv
                with open(fpath, 'w', newline='', encoding='utf-8') as fh:
                    writer = csv.writer(fh)
                    writer.writerow(['id', 'dead_letter_id', 'status', 'attempts', 'last_error', 'last_attempted_at', 'processed_at'])
                    for i in items:
                        writer.writerow([
                            i.id,
                            i.dead_letter_id,
                            i.status,
                            i.attempts,
                            (i.last_error or '').replace('"', '""'),
                            i.last_attempted_at.isoformat() if getattr(i, 'last_attempted_at', None) else '',
                            i.processed_at.isoformat() if getattr(i, 'processed_at', None) else '',
                        ])
                content_type = 'text/csv'

            # update job
            job.file_path = fpath
            job.file_name = fname
            job.content_type = content_type
            job.status = 'completed'
            job.finished_at = datetime.now(timezone.utc)
            s.add(job)
            s.commit()
    except Exception as exc:
        try:
            with Session(engine) as s:
                job = s.get(ExportJob, export_id)
                if job:
                    job.status = 'failed'
                    job.error = str(exc)
                    job.finished_at = datetime.now(timezone.utc)
                    s.add(job)
                    s.commit()
        except Exception:
            log.exception('process_export_job: failed to persist error for export %s', export_id)
        log.exception('process_export_job: unexpected error for export %s', export_id)
        return