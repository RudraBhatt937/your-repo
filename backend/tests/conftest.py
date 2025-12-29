import os
import sys
import logging
# Ensure the 'backend' package root is on sys.path so tests can import 'app' locally
ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

# As a fallback (some shells / IDE runners use different working dirs), also ensure workspace root is present
WORKSPACE = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
if WORKSPACE not in sys.path:
    sys.path.insert(0, WORKSPACE)

# Optional debug: attempt to import app and log if it fails
try:
    import app  # type: ignore
except Exception as e:
    logging.getLogger(__name__).warning('conftest: failed to import app during init: %s; sys.path=%s', e, sys.path)

# Make Base.metadata.create_all resilient to pre-existing index errors in sqlite during tests
try:
    from app.db.base import Base
    from sqlalchemy.exc import OperationalError
    _orig_create_all = Base.metadata.create_all

    def _safe_create_all(bind=None, **kwargs):
        # Ensure models are imported so metadata is populated before creating
        try:
            import importlib
            importlib.import_module('app.db.models')
        except Exception:
            pass
        try:
            return _orig_create_all(bind=bind, **kwargs)
        except OperationalError as e:
            msg = str(e).lower()
            if 'index' in msg and 'already exists' in msg:
                logging.getLogger(__name__).warning('Ignored index already exists during create_all: %s', e)
                # Try to create tables individually, ignoring index errors per table
                from sqlalchemy import Table
                for tbl in list(Base.metadata.sorted_tables):
                    try:
                        tbl.create(bind=bind, checkfirst=True)
                    except OperationalError as e2:
                        m2 = str(e2).lower()
                        if 'index' in m2 and 'already exists' in m2:
                            logging.getLogger(__name__).warning('Ignored index already exists when creating table %s: %s', tbl.name, e2)
                            continue
                        raise
                return
            raise

    Base.metadata.create_all = _safe_create_all
except Exception:
    pass
