from sqlalchemy import create_engine
from app.core.settings import settings
import os
import tempfile

# Build a test DB path to avoid colliding with existing dev DBs
# Use a unique temporary file to avoid collisions between runs
tmp = tempfile.NamedTemporaryFile(prefix="mom_test_", suffix=".db", delete=False)
db_file = tmp.name
try:
    tmp.close()
except Exception:
    pass

sync_url = f"sqlite:///{db_file}"

engine = create_engine(sync_url, connect_args={"check_same_thread": False})
