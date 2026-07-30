#!/usr/bin/env python3
"""Mirror staging's content_pages URL inventory into the LOCAL mentions DB.

The mentions batch reads its URL corpus from content_pages (build_todo:
`SELECT url FROM content_pages WHERE url LIKE %filter%`), but that table only
exists on staging. When you run the batch against the local container
(bin/mentions-batch) there's no corpus, so it errors:

    Table 'sem_catalogue.content_pages' doesn't exist

This copies content_pages down from staging → local ONCE (a quick VPN read — it's
just the page inventory, no HTML), so the normal, RESUMABLE build_todo path works
locally: reruns skip URLs that already have a COMPLETE local MentionRun.

This is a read-only MIRROR of staging's inventory. It only writes to LOCAL. The
reverse trip (mentions back to staging) is scripts/migrate_mentions_to_staging.py,
which never touches content_pages.

Usage (from backend/, repo-root venv, VPN connected):

    # mirror the whole inventory (default) — works for any vertical later
    ../.venv/bin/python scripts/seed_local_corpus.py

    # only the rows you'll actually run (faster copy)
    ../.venv/bin/python scripts/seed_local_corpus.py --filter forbes.com/advisor/credit-cards/
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from dotenv import dotenv_values  # noqa: E402
from sqlalchemy import create_engine, func, inspect, select, text  # noqa: E402
from sqlalchemy.orm import sessionmaker  # noqa: E402

from app.models.tables import Base, ContentPage  # noqa: E402

_DEFAULT_TO = "mysql+pymysql://mentions:mentions@127.0.0.1:3308/sem_catalogue"
_MYSQL_CONNECT_ARGS = {"connect_timeout": 10, "read_timeout": 120, "write_timeout": 120}


def _staging_url_from_dotenv() -> str:
    """Staging DB URL from backend/.env's MYSQL_* on DISK (not os.environ), so an
    exported local MYSQL_* in this shell can't retarget the SOURCE at local."""
    env_path = Path(__file__).resolve().parents[1] / ".env"
    vals = dotenv_values(env_path)
    host, user, pw = vals.get("MYSQL_HOST"), vals.get("MYSQL_USER"), vals.get("MYSQL_PASSWORD")
    db = vals.get("MYSQL_DATABASE") or "sem_catalogue"
    port = vals.get("MYSQL_PORT")
    if not (host and user and pw):
        raise SystemExit(
            f"Could not read staging MYSQL_HOST/USER/PASSWORD from {env_path}. "
            "Pass --from-url explicitly."
        )
    port_part = f":{port}" if port else ""
    return f"mysql+pymysql://{user}:{pw}@{host}{port_part}/{db}"


def _probe(engine, label: str, hint: str) -> None:
    try:
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
    except Exception as e:  # noqa: BLE001
        raise SystemExit(
            f"Cannot reach {label} DB "
            f"({engine.url.render_as_string(hide_password=True)}): "
            f"{type(e).__name__}: {e}\n{hint}"
        ) from e


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--from-url", default=None,
                    help="source (staging) DB URL (default: from backend/.env MYSQL_*)")
    ap.add_argument("--to-url", default=_DEFAULT_TO,
                    help=f"target (local) DB URL (default: {_DEFAULT_TO})")
    ap.add_argument("--filter", default=None,
                    help="only mirror URLs containing this substring "
                         "(default: mirror ALL content_pages)")
    ap.add_argument("--batch", type=int, default=1000, help="insert chunk size (default: 1000)")
    args = ap.parse_args()

    from_url = args.from_url or _staging_url_from_dotenv()
    if from_url == args.to_url:
        raise SystemExit("--from-url and --to-url are identical — refusing to mirror onto itself.")

    from_engine = create_engine(from_url, connect_args=_MYSQL_CONNECT_ARGS, pool_pre_ping=True)
    to_engine = create_engine(args.to_url, connect_args=_MYSQL_CONNECT_ARGS, pool_pre_ping=True)

    to_host = (to_engine.url.host or "").lower()
    if to_host not in ("127.0.0.1", "localhost", "::1"):
        raise SystemExit(
            f"Target host is {to_host!r} — this script only mirrors INTO a local DB. "
            "Refusing to write content_pages to a remote target."
        )

    _probe(from_engine, "staging", "Is the VPN connected?")
    _probe(to_engine, "local", "Is the container up (bin/mentions-local-db up)?")

    # Ensure the target table exists (only content_pages).
    Base.metadata.create_all(bind=to_engine, tables=[ContentPage.__table__])

    cols = [c.key for c in inspect(ContentPage).columns]
    SrcSession = sessionmaker(bind=from_engine, autoflush=False)
    DstSession = sessionmaker(bind=to_engine, autoflush=False)

    print("── content_pages mirror (staging -> local) ──")
    print(f"  from : {from_engine.url.render_as_string(hide_password=True)}")
    print(f"  to   : {to_engine.url.render_as_string(hide_password=True)}")
    print(f"  filter: {args.filter or '(all)'}")

    with SrcSession() as src, DstSession() as dst:
        q = select(ContentPage)
        if args.filter:
            q = q.where(ContentPage.url.ilike(f"%{args.filter}%"))
        src_rows = src.execute(q).scalars().all()
        print(f"  staging rows matched: {len(src_rows)}")

        # Fresh mirror: clear the local table, then bulk-copy.
        dst.execute(text("DELETE FROM content_pages"))
        dst.commit()

        payload = [{c: getattr(r, c) for c in cols} for r in src_rows]
        for i in range(0, len(payload), args.batch):
            dst.execute(ContentPage.__table__.insert(), payload[i:i + args.batch])
            dst.commit()

        local_n = dst.execute(select(func.count()).select_from(ContentPage)).scalar_one()

    print(f"\nDONE — local content_pages now holds {local_n} rows.")
    print("You can disconnect the VPN and run: bin/mentions-batch --concurrency 40")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
