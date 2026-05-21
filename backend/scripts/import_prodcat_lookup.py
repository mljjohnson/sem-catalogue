"""
Import data/exports/prodcat_affiliate_lookup.csv into the prodcat_lookup table.

Truncates the table and reloads from scratch — the CSV is the canonical source
and downstream code reads exclusively from the table. Run after dropping a
fresh prodcat export into backend/data/exports/.

Usage:
    cd backend && ../.venv/bin/python -m scripts.import_prodcat_lookup
    cd backend && ../.venv/bin/python -m scripts.import_prodcat_lookup --csv /path/to/file.csv
"""
from __future__ import annotations

import argparse
import csv
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from sqlalchemy import text  # noqa: E402

from app.models.db import get_session  # noqa: E402


def _p(msg: str) -> None:
    print(f"[import_prodcat] {msg}", flush=True)


DEFAULT_CSV = (
    Path(__file__).resolve().parents[1] / "data" / "exports" / "prodcat_affiliate_lookup.csv"
)
BATCH = 500


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument(
        "--csv",
        type=Path,
        default=DEFAULT_CSV,
        help=f"CSV path (default: {DEFAULT_CSV})",
    )
    args = p.parse_args()

    if not args.csv.exists():
        _p(f"CSV not found: {args.csv}")
        return 1
    _p(f"reading {args.csv} ({args.csv.stat().st_size} bytes)")

    insert_sql = text("""
        INSERT INTO prodcat_lookup
            (product_id, brand_name, publisher, affiliate_network, url_type, url, tid_prefix)
        VALUES
            (:product_id, :brand_name, :publisher, :affiliate_network, :url_type, :url, :tid_prefix)
        ON DUPLICATE KEY UPDATE
            brand_name = VALUES(brand_name),
            publisher = VALUES(publisher),
            affiliate_network = VALUES(affiliate_network),
            url_type = VALUES(url_type),
            url = VALUES(url),
            tid_prefix = VALUES(tid_prefix)
    """)

    seen_ids: set = set()
    written = 0
    skipped = 0
    with get_session() as session:
        _p("truncating prodcat_lookup ...")
        session.execute(text("TRUNCATE TABLE prodcat_lookup"))
        session.commit()

        batch: list = []
        with open(args.csv, "r", encoding="utf-8", newline="") as f:
            reader = csv.DictReader(f)
            for row in reader:
                pid = (row.get("product_id") or "").strip()
                if not pid:
                    skipped += 1
                    continue
                # CSV occasionally has dup product_ids — keep the first.
                if pid in seen_ids:
                    skipped += 1
                    continue
                seen_ids.add(pid)
                batch.append({
                    "product_id": pid[:64],
                    "brand_name": (row.get("brand_name") or "").strip()[:255],
                    "publisher": (row.get("publisher") or "").strip()[:128],
                    "affiliate_network": (row.get("affiliate_network") or "").strip()[:128],
                    "url_type": (row.get("url_type") or "").strip()[:64],
                    "url": (row.get("url") or "").strip(),
                    "tid_prefix": (row.get("tid_prefix") or "").strip()[:128],
                })
                if len(batch) >= BATCH:
                    session.execute(insert_sql, batch)
                    written += len(batch)
                    _p(f"  inserted {written} rows ...")
                    batch = []
            if batch:
                session.execute(insert_sql, batch)
                written += len(batch)

        session.commit()
        total = session.execute(text("SELECT COUNT(*) FROM prodcat_lookup")).scalar() or 0
    _p(f"done. inserted={written} skipped={skipped} table_total={total}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
