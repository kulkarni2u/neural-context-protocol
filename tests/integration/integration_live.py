"""Whether the live PostgreSQL and Redis cases can run, and where the servers are.

Import it from here and not from ``conftest``: other test folders have a module
of that name, and which one Python finds depends on the order they are collected in.
"""

from __future__ import annotations

import importlib.util
import os

DSN = os.getenv("NCP_PGVECTOR_DSN")
REDIS_URL = os.getenv("NCP_REDIS_URL")
LIVE_REASON = "set NCP_RUN_PGVECTOR_INTEGRATION=1, NCP_PGVECTOR_DSN and NCP_REDIS_URL to run live pgvector tests"
LIVE = (
    os.getenv("NCP_RUN_PGVECTOR_INTEGRATION") == "1" and bool(DSN) and bool(REDIS_URL)
    and importlib.util.find_spec("psycopg") is not None and importlib.util.find_spec("redis") is not None
)
