import asyncio
from collections import defaultdict

# Simple in-memory pub/sub used by tests
_subs = defaultdict(list)


def subscribe(job_id: int):
    q = asyncio.Queue()
    _subs[job_id].append(q)
    return q


def unsubscribe(job_id: int, q):
    try:
        _subs[job_id].remove(q)
    except Exception:
        pass


def publish_sync(job_id: int, event: dict):
    # put event into all subscriber queues; use put_nowait so this is sync-friendly
    for q in list(_subs.get(job_id, [])):
        try:
            q.put_nowait(event)
        except Exception:
            pass
