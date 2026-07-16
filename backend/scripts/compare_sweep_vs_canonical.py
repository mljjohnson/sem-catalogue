"""Cross-reference the live-status sweep findings with the archive canonical
scan (hurricane-erin follow-up, 2026-07-16). READ-ONLY: no DB writes.

Inputs:
  --sweep-csv      recheck_page_status.py output (dead URLs: old/new status)
  --canonical-csv  scan_archive_canonical.py output (archive canonical mismatches)

The canonical scan only covers pages that still look alive, so the sweep's
dead pages are canonical-checked here ad hoc (ranged S3 GETs, read-only).

Buckets reported:
  A. LIVE page + archive canonical mismatch  → poisoned archive on a live URL;
     any run built from that archive has another page's cards. Needs
     force_live re-catalogue (worst class — still visible in the catalogue).
  B. DEAD page + archive holds TARGET's page → hurricane-erin twins; their
     historical runs may be fiction, but the pages are now auto-excluded.
  C. DEAD page + archive matches the URL     → crawled before the redirect;
     catalogued data was genuine, URL just moved/died since.
  D. DEAD page + no archive / no canonical   → indeterminate.
"""

from __future__ import annotations

import argparse
import csv
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from loguru import logger as _loguru  # noqa: E402

_loguru.remove()
_loguru.add(sys.stderr, level="WARNING")

from app.core.config import settings  # noqa: E402
from app.utils.s3_utils import _create_s3_client  # noqa: E402

# Reuse the scan's mechanics (ranged GET + canonical extraction + URL norm).
from scan_archive_canonical import _norm, check_one  # noqa: E402


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--sweep-csv", required=True)
    ap.add_argument("--canonical-csv", required=True)
    args = ap.parse_args()

    with open(args.sweep_csv, newline="") as f:
        dead = [r for r in csv.DictReader(f)]
    with open(args.canonical_csv, newline="") as f:
        live_mismatch = [r for r in csv.DictReader(f)]

    print(f"Sweep (dead URLs): {len(dead)}   Canonical mismatches (live URLs): {len(live_mismatch)}\n")

    # Canonical-check the dead pages' archives (the scan skipped them).
    s3 = _create_s3_client()
    bucket = settings.s3_archive_bucket
    print(f"Canonical-checking archives of {len(dead)} dead URLs (read-only)...")
    with ThreadPoolExecutor(max_workers=3) as ex:
        checks = list(
            ex.map(lambda r: check_one(s3, bucket, int(r["id"]), r["url"]), dead)
        )
    by_url = {c["url"]: c for c in checks}

    bucket_b, bucket_c, bucket_d = [], [], []
    for r in dead:
        c = by_url.get(r["url"], {})
        verdict = c.get("verdict", "")
        if verdict == "MISMATCH":
            # Is the archive canonical the redirect target from the sweep?
            same_target = ""
            if r.get("location") and _norm(c.get("canonical", "")) == _norm(r["location"]):
                same_target = " (archive IS the redirect target)"
            bucket_b.append((r, c, same_target))
        elif verdict == "ok":
            bucket_c.append((r, c))
        else:
            bucket_d.append((r, c))

    print("\n" + "=" * 72)
    print(f"A. LIVE + poisoned archive (needs force_live re-catalogue): {len(live_mismatch)}")
    for r in live_mismatch:
        print(f"   {r['url']}\n      archive canonical -> {r['canonical']} (archived {r['last_modified']})")

    print("\n" + "=" * 72)
    print(f"B. DEAD + poisoned archive (hurricane-erin twins, now excluded): {len(bucket_b)}")
    for r, c, tag in bucket_b:
        print(f"   {r['new_status']} {r['url']}{tag}\n      archive canonical -> {c.get('canonical','')}")

    print("\n" + "=" * 72)
    print(f"C. DEAD + clean archive (data was genuine, URL moved/died): {len(bucket_c)}")
    for r, _c in bucket_c:
        print(f"   {r['new_status']} {r['url']}")

    print("\n" + "=" * 72)
    print(f"D. DEAD + indeterminate archive (miss/no canonical/error): {len(bucket_d)}")
    for r, c in bucket_d:
        print(f"   {r['new_status']} {r['url']} [{c.get('verdict','?')}]")


if __name__ == "__main__":
    main()
