from contextlib import contextmanager
import os
import logging

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.engine import make_url

from app.core.config import settings
from app.models.tables import Base


def _ensure_sqlite_path(url: str) -> None:
    if url.startswith("sqlite:///"):
        # Convert sqlite:///./data/dev.db -> ./data/dev.db
        path = url[len("sqlite:///") :]
        # Only create directory if path points to a file
        directory = os.path.dirname(path)
        if directory and not os.path.exists(directory):
            os.makedirs(directory, exist_ok=True)


_ensure_sqlite_path(settings.database_url)

# Removed verbose DB URL logging for production cleanliness

# Two separate connection pools, by purpose:
#   * engine    (foreground) — user-facing HTTP requests (workspace, run pages,
#                Approve). Always has reserved capacity.
#   * bg_engine (background) — the catalogue dispatcher + extraction status
#                writes draw ONLY from here.
# Why split: on a SHARED staging RDS (and over the VPN at ~350ms/round-trip) a
# big catalogue drain used to grab the whole single pool and starve clicks of
# connections — slow Approve, failing run-page loads, and "Too many connections"
# when our 30-connection burst piled on top of every other tool. Two capped
# pools keep our total footprint bounded (~16) and guarantee foreground work
# never waits behind background cataloguing.
#
# SQLite (dev) uses a single-file connection and ignores pool sizing — passing
# pool_size to its default SingletonThreadPool/StaticPool raises — and there's
# no benefit to a second engine, so dev reuses one engine for both.
_is_sqlite = (settings.database_url or "").startswith("sqlite")
_base_kwargs = {"pool_pre_ping": True, "pool_recycle": 1800}

if _is_sqlite:
    engine = create_engine(settings.database_url, **_base_kwargs)
    bg_engine = engine
else:
    # Socket-level timeouts (PyMySQL). pool_pre_ping only detects dead
    # connections at CHECKOUT; if the VPN drops MID-QUERY the socket blocks
    # until the kernel TCP timeout (~15 min) with no error raised. These make
    # a dead socket fail fast as OperationalError so callers' retry logic
    # (e.g. the backfill/scrub scripts) can reconnect and resume. 120s read
    # leaves ample headroom — the slowest observed query (facets over VPN)
    # is ~25s.
    _mysql_connect_args = {"connect_timeout": 10, "read_timeout": 120, "write_timeout": 120}
    engine = create_engine(
        settings.database_url,
        **_base_kwargs,
        pool_size=settings.db_pool_size,
        max_overflow=settings.db_max_overflow,
        pool_timeout=settings.db_pool_timeout,
        connect_args=_mysql_connect_args,
    )
    bg_engine = create_engine(
        settings.database_url,
        **_base_kwargs,
        pool_size=settings.db_bg_pool_size,
        max_overflow=settings.db_bg_max_overflow,
        pool_timeout=settings.db_pool_timeout,
        connect_args=_mysql_connect_args,
    )

SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
BgSessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=bg_engine)

# Developer convenience: for SQLite dev DBs, ensure tables exist
if engine.dialect.name == "sqlite":
    try:
        Base.metadata.create_all(bind=engine)
    except Exception:
        # Non-fatal in case of race or permission issues; migrations can still run
        pass


@contextmanager
def get_session():
    """Foreground session — use for user-facing request handlers."""
    session = SessionLocal()
    try:
        yield session
    finally:
        session.close()


@contextmanager
def get_bg_session():
    """Background session — use ONLY for the catalogue dispatcher and extraction
    status writes. Draws from the small dedicated bg pool so background work can
    never exhaust the connections reserved for foreground requests."""
    session = BgSessionLocal()
    try:
        yield session
    finally:
        session.close()



