#!/usr/bin/env python3
"""
Cross-check a coverage CSV (from report_airtable_sessions_coverage.py) against live Airtable.

For each row:
  - in_airtable_by_url: normalized DB url matches landing_page or new_cms_url (when variant), same rules as scheduled_airtable_sync_optimized.
  - airtable_id_in_api: the CSV airtable_id still appears as a record id in the fetched Airtable payload.

Requires AIRTABLE_PAT and Airtable base/table settings (same as sync).

Usage (from backend/):
  python scripts/check_coverage_urls_in_airtable.py -i data/exports/airtable_sessions_coverage_run.csv
  python scripts/check_coverage_urls_in_airtable.py -i data/exports/airtable_sessions_coverage_run.csv -o data/exports/airtable_sessions_coverage_with_at_check.csv
"""
from __future__ import annotations

import argparse
import csv
import sys
from pathlib import Path

from dotenv import load_dotenv

backend_dir = Path(__file__).resolve().parent.parent
load_dotenv(backend_dir / ".env")
sys.path.insert(0, str(backend_dir))


def normalize_url_airtable(url: str) -> str:
    """Same as scheduled_airtable_sync_optimized.normalize_url."""
    from app.utils.canonical import normalize_url as canonical_normalize

    if not url:
        return ""
    u = url.strip()
    if not u.startswith(("http://", "https://")):
        u = "https://" + u
    out = canonical_normalize(u)
    for prefix in ("https://forbes.com", "http://forbes.com"):
        if out == prefix or out.startswith(prefix + "/"):
            out = out.replace(prefix, prefix.replace("forbes.com", "www.forbes.com"), 1)
            break
    return out


def build_airtable_sets():
    """Returns (set of normalized URLs in Airtable, set of record ids)."""
    from app.core.config import settings
    from app.services.airtable import airtable_service

    if not settings.airtable_pat or airtable_service is None:
        raise RuntimeError("Airtable not configured (AIRTABLE_PAT missing or airtable_service unavailable)")

    records = airtable_service.fetch_all_records()
    norm_urls: set[str] = set()
    record_ids: set[str] = set()

    for record in records:
        rid = record.get("airtable_record_id")
        if rid:
            record_ids.add(str(rid))

        lp = record.get("landing_page")
        if lp:
            norm_urls.add(normalize_url_airtable(lp))

        new_cms_variant = record.get("new_cms_variant", False)
        if new_cms_variant:
            cms_url = record.get("new_cms_url")
            if cms_url:
                norm_urls.add(normalize_url_airtable(cms_url))

    return norm_urls, record_ids, len(records)


def main() -> int:
    parser = argparse.ArgumentParser(description="Check coverage CSV URLs against live Airtable")
    parser.add_argument(
        "-i",
        "--input",
        type=Path,
        required=True,
        help="Coverage CSV from report_airtable_sessions_coverage.py",
    )
    parser.add_argument(
        "-o",
        "--output",
        type=Path,
        default=None,
        help="Output CSV with extra columns (default: <input>_airtable_check.csv)",
    )
    args = parser.parse_args()
    load_dotenv(backend_dir / ".env", override=True)

    in_path = args.input
    if not in_path.is_absolute():
        in_path = backend_dir / in_path
    if not in_path.exists():
        print(f"Input not found: {in_path}", file=sys.stderr)
        return 1

    norm_urls, record_ids, n_records = build_airtable_sets()
    print(f"Airtable: {n_records} records, {len(norm_urls)} normalized URL keys, {len(record_ids)} record ids")

    out_path = args.output
    if out_path is None:
        out_path = in_path.with_name(in_path.stem + "_airtable_check.csv")
    elif not out_path.is_absolute():
        out_path = backend_dir / out_path

    with in_path.open(newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        fieldnames = list(reader.fieldnames or [])
        extra = ["in_airtable_by_url", "airtable_id_in_api"]
        for c in extra:
            if c not in fieldnames:
                fieldnames.append(c)

        rows_out = []
        stats = {
            "rows": 0,
            "url_yes": 0,
            "url_no": 0,
            "id_yes": 0,
            "id_no": 0,
            "na_bq_and_url_no": 0,
        }

        for row in reader:
            stats["rows"] += 1
            url = (row.get("url") or "").strip()
            aid = (row.get("airtable_id") or "").strip()

            nurl = normalize_url_airtable(url)
            in_by_url = "yes" if nurl and nurl in norm_urls else "no"
            in_by_id = "yes" if aid and aid in record_ids else "no"

            if in_by_url == "yes":
                stats["url_yes"] += 1
            else:
                stats["url_no"] += 1
            if in_by_id == "yes":
                stats["id_yes"] += 1
            else:
                stats["id_no"] += 1

            hs = (row.get("has_sessions") or "").strip()
            if hs == "NA" and in_by_url == "no":
                stats["na_bq_and_url_no"] += 1

            row["in_airtable_by_url"] = in_by_url
            row["airtable_id_in_api"] = in_by_id
            rows_out.append(row)

    out_path.parent.mkdir(parents=True, exist_ok=True)
    with out_path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows_out)

    print(f"Wrote {out_path.resolve()}")
    print(
        f"Summary: in_airtable_by_url yes={stats['url_yes']} no={stats['url_no']}; "
        f"airtable_id_in_api yes={stats['id_yes']} no={stats['id_no']}"
    )
    print(
        f"Rows with has_sessions=NA and not in Airtable by URL: {stats['na_bq_and_url_no']} "
        f"(investigate URL normalization / stale DB vs Airtable)"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
