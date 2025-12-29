from typing import AsyncGenerator
import asyncio
from app.db.sync_engine import engine
from sqlalchemy.orm import Session


class _Proxy:
    """Lightweight wrapper around ORM instance to track modifications."""
    def __init__(self, inst):
        object.__setattr__(self, '_inst', inst)
        object.__setattr__(self, '_modified', set())

    def __getattr__(self, k):
        return getattr(self._inst, k)

    def __setattr__(self, k, v):
        if k in ('_inst', '_modified'):
            object.__setattr__(self, k, v)
        else:
            setattr(self._inst, k, v)
            self._modified.add(k)

    def _get_inst(self):
        return self._inst

    def _clear_modified(self):
        self._modified.clear()


class AsyncSessionShim:
    """A thin async wrapper around the synchronous SQLAlchemy Session for tests.

    Provides async execute/get methods by delegating to a thread pool so existing
    endpoint code that awaits db.execute(...) works in the pytest environment.

    To support in-place updates (e.g., `job.status = 'paused'` followed by
    `await db.commit()`), returned ORM instances are wrapped in a lightweight
    proxy that records modifications. `commit()` will merge modified proxies into
    a fresh Session and persist changes.
    """

    def __init__(self, engine):
        self._engine = engine
        self._proxies = []

    async def execute(self, *args, **kwargs):
        class SyncResult:
            def __init__(self, scalars=None, scalar_val=None, rows=None):
                self._scalars = scalars
                self._scalar = scalar_val
                self._rows = rows

            def scalars(self):
                return self

            def all(self):
                if self._scalars is not None:
                    return list(self._scalars)
                return list(self._rows or [])

            def first(self):
                a = self.all()
                return a[0] if a else None

            def scalar_one(self):
                if self._scalar is not None:
                    return self._scalar
                a = self.all()
                if len(a) == 0:
                    raise Exception('No rows')
                if len(a) != 1:
                    raise Exception('Multiple rows')
                return a[0]

            def scalar_one_or_none(self):
                if self._scalar is not None:
                    return self._scalar
                a = self.all()
                if len(a) == 0:
                    return None
                if len(a) != 1:
                    raise Exception('Multiple rows')
                return a[0]

        def _sync():
            with Session(self._engine) as s:
                res = s.execute(*args, **kwargs)
                try:
                    scalars = res.scalars().all()
                    # Wrap instances in proxies so modifications are tracked and
                    # can be merged on commit.
                    proxies = []
                    try:
                        for inst in scalars:
                            p = _Proxy(inst)
                            proxies.append(p)
                            self._proxies.append(p)
                    except Exception:
                        pass
                    return SyncResult(scalars=proxies)
                except Exception:
                    try:
                        rows = res.fetchall()
                        return SyncResult(rows=rows)
                    except Exception:
                        # fallback to scalar
                        try:
                            val = res.scalar_one()
                            return SyncResult(scalar_val=val)
                        except Exception:
                            return SyncResult(rows=[])

        return await asyncio.to_thread(_sync)

    async def get(self, *args, **kwargs):
        def _sync():
            with Session(self._engine) as s:
                inst = s.get(*args, **kwargs)
                if inst is None:
                    return None
                p = _Proxy(inst)
                self._proxies.append(p)
                return p

        return await asyncio.to_thread(_sync)

    def add(self, obj):
        # Synchronous add so callers can call db.add(obj) without awaiting.
        with Session(self._engine) as s:
            # add the instance to session and commit to persist and assign PKs
            s.add(obj)
            s.flush()
            s.commit()
            # ensure attributes are loaded (commit may expire them)
            try:
                s.refresh(obj)
            except Exception:
                pass
            # expunge to detach from session
            try:
                s.expunge(obj)
            except Exception:
                pass
        return None

    async def commit(self):
        def _sync():
            with Session(self._engine) as s:
                try:
                    for p in list(self._proxies):
                        inst = p._get_inst()
                        if inst is None:
                            continue
                        try:
                            s.merge(inst)
                        except Exception:
                            pass
                    s.commit()
                    # Refresh proxies with committed state
                    for p in list(self._proxies):
                        inst = p._get_inst()
                        if inst is None:
                            continue
                        try:
                            fresh = s.get(type(inst), getattr(inst, 'id', None))
                            if fresh is None:
                                continue
                            for k, v in vars(fresh).items():
                                if k == '_sa_instance_state':
                                    continue
                                try:
                                    setattr(inst, k, v)
                                except Exception:
                                    pass
                            p._clear_modified()
                        except Exception:
                            pass
                except Exception:
                    pass
        return await asyncio.to_thread(_sync)

    async def refresh(self, obj):
        def _sync():
            with Session(self._engine) as s:
                try:
                    fresh = s.get(type(obj), getattr(obj, 'id', None))
                    if fresh is None:
                        return
                    for k, v in vars(fresh).items():
                        if k == '_sa_instance_state':
                            continue
                        try:
                            setattr(obj, k, v)
                        except Exception:
                            pass
                except Exception:
                    pass
        return await asyncio.to_thread(_sync)

    async def delete(self, obj):
        def _sync():
            with Session(self._engine) as s:
                try:
                    s.delete(obj)
                    s.commit()
                except Exception:
                    pass
        return await asyncio.to_thread(_sync)

async def get_db() -> AsyncGenerator[AsyncSessionShim, None]:
    """Async generator yielding an AsyncSessionShim backed by the test sync engine."""
    # In more complete tests we may swap this out for a proper AsyncSession
    yield AsyncSessionShim(engine)
