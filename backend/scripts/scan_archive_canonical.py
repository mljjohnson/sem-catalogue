"""Scan the S3 HTML archive for POISONED entries: objects whose stored HTML
belongs to a DIFFERENT page than the key URL.

Why (hurricane-erin bug, 2026-07-15):
    The archive crawler follows redirects and stores whatever HTML it lands on
    under the ORIGINAL URL's key. A URL that redirected at crawl time therefore
    has the redirect TARGET's page archived under its own key — e.g.
    /d/hurricane-erin-emergency-hysa-2025/ holds the best-HYSA hub's HTML.
    fetch_html now refuses to serve an archive hit for a currently-redirecting
    URL, but this scan finds the poison DIRECTLY by comparing each archived
    object's <link rel="canonical"> against the key URL — which also catches
    URLs that redirected in the past but resolve 200 again today.

Method: for each content_pages row that looks alive, ranged-GET the first
256KB of its archive object (canonical lives in <head>), extract the
canonical, and compare host+path (trailing-slash/case-insensitive) with the
key URL. Report-only — nothing is written to the DB; mismatches need a human
eye (some pages legitimately canonicalise elsewhere) and the fix for real
poison is a force_live re-catalogue.

Usage (from backend/):
    ../.venv/bin/python scripts/scan_archive_canonical.py
    ../.venv/bin/python scripts/scan_archive_canonical.py --limit 200
"""

from __future__ import annotations

import argparse
import csv
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path
from urllib.parse import urlparse

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import sqlalchemy as sa  # noqa: E402
from botocore.exceptions import ClientError  # noqa: E402
from loguru import logger as _loguru  # noqa: E402

# Progress lines only — the S3 utils log INFO per object otherwise.
_loguru.remove()
_loguru.add(sys.stderr, level="WARNING")

from app.core.config import settings  # noqa: E402
from app.models.db import get_session  # noqa: E402
from app.models.tables import ContentPage  # noqa: E402
from app.services.exclusions import AUTO_EXCLUDED_STATUS_CODES  # noqa: E402
from app.utils.s3_utils import _create_s3_client, possible_s3_keys_for_url  # noqa: E402

RANGE = "bytes=0-262143"  # first 256KB — <head> (and canonical) is always inside
WORKERS = 3  # was 8 — sustained ranged-GETs at 8 tripped S3 read timeouts

_CANON_RES = (
    re.compile(r'<link[^>]+rel=["\']canonical["\'][^>]+href=["\']([^"\']+)["\']', re.I),
    re.compile(r'<link[^>]+href=["\']([^"\']+)["\'][^>]+rel=["\']canonical["\']', re.I),
)


def _norm(url: str) -> str:
    """host+path, www-normalised, trailing-slash- and case-insensitive."""
    p = urlparse(url or "")
    host = (p.netloc or "").lower()
    if host.startswith("www."):
        host = host[4:]
    return f"{host}{(p.path or '/').rstrip('/').lower()}"


def load_candidates(limit: int | None) -> list[tuple[int, str]]:
    with get_session() as session:
        q = (
            sa.select(ContentPage.id, ContentPage.url)
            .where(
                ContentPage.status_code.not_in(tuple(AUTO_EXCLUDED_STATUS_CODES)),
                ContentPage.url.not_like("%check=b%"),
            )
            .order_by(ContentPage.id)
        )
        if limit:
            q = q.limit(limit)
        return [(r[0], r[1]) for r in session.execute(q).all()]


def check_one(s3, bucket: str, page_id: int, url: str) -> dict:
    row = {"id": page_id, "url": url, "verdict": "", "canonical": "", "last_modified": ""}
    for key in possible_s3_keys_for_url(url):
        head = None
        # Transient network errors (VPN blips → ReadTimeoutError etc.) must not
        # kill the whole scan: retry once, then record the failure and move on.
        for attempt in (1, 2):
            try:
                obj = s3.get_object(Bucket=bucket, Key=key, Range=RANGE)
                head = obj["Body"].read().decode("utf-8", errors="ignore")
                break
            except ClientError as ce:
                code = (ce.response.get("Error") or {}).get("Code")
                if code in ("404", "NoSuchKey", "NotFound"):
                    head = ""  # genuine miss for this key candidate
                    break
                row["verdict"] = f"s3_error:{code}"
                return row
            except Exception as e:  # noqa: BLE001 — timeouts, resets, SSL blips
                if attempt == 2:
                    row["verdict"] = f"s3_transient:{type(e).__name__}"
                    return row
                time.sleep(2.0)
        if head == "":
            continue  # 404 on this key — try next candidate
        lm = obj.get("LastModified")
        row["last_modified"] = lm.isoformat() if lm else ""
        canonical = ""
        for cre in _CANON_RES:
            m = cre.search(head)
            if m:
                canonical = m.group(1).strip()
                break
        row["canonical"] = canonical
        if not canonical:
            row["verdict"] = "no_canonical_in_head"
        elif _norm(canonical) == _norm(url):
            row["verdict"] = "ok"
        else:
            row["verdict"] = "MISMATCH"
        return row
    row["verdict"] = "archive_miss"
    return row


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--limit", type=int, default=None)
    ap.add_argument("--csv", default=None, help="findings CSV path")
    args = ap.parse_args()

    bucket = settings.s3_archive_bucket
    if not bucket:
        sys.exit("S3_ARCHIVE_BUCKET not configured")

    rows = load_candidates(args.limit)
    print(f"Scanning archive canonicals for {len(rows)} pages...", flush=True)

    # Findings CSV is opened UP FRONT and appended as mismatches are found, so
    # a crash partway (VPN blip, kill) preserves everything scanned so far.
    csv_path = Path(
        args.csv
        or Path(__file__).parent
        / "data"
        / f"archive_canonical_{datetime.utcnow():%Y%m%d_%H%M%S}.csv"
    )
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    csv_file = open(csv_path, "w", newline="")
    writer = csv.DictWriter(
        csv_file, fieldnames=["id", "url", "verdict", "canonical", "last_modified"]
    )
    writer.writeheader()
    print(f"(findings stream to {csv_path} as they're found)", flush=True)

    s3 = _create_s3_client()
    results: list[dict] = []
    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        futures = [ex.submit(check_one, s3, bucket, pid, url) for pid, url in rows]
        for i, fut in enumerate(futures, 1):
            r = fut.result()
            results.append(r)
            if r["verdict"] == "MISMATCH":
                writer.writerow(r)
                csv_file.flush()
            if i % 500 == 0 or i == len(rows):
                bad = sum(1 for r2 in results if r2["verdict"] == "MISMATCH")
                print(f"  ... {i}/{len(rows)} scanned ({bad} mismatches)", flush=True)
    csv_file.close()

    by = {}
    for r in results:
        v = r["verdict"] if not r["verdict"].startswith("s3_error") else "s3_error"
        by[v] = by.get(v, 0) + 1
    print("\n=== SUMMARY ===")
    for k in sorted(by):
        print(f"{k:24s} {by[k]}")

    findings = [r for r in results if r["verdict"] == "MISMATCH"]
    if findings:
        print(f"\n{len(findings)} POISON SUSPECTS written to {csv_path}")
        for r in findings[:20]:
            print(f"  {r['url']}\n    -> canonical: {r['canonical']} (archived {r['last_modified']})")
        if len(findings) > 20:
            print(f"  ... and {len(findings) - 20} more")


if __name__ == "__main__":
    main()
