"""Read-only: prove the staging mentions migration landed intact.

Counts alone are weak evidence — they cannot tell a faithful copy from one that
silently truncated a text column or dropped a field. This compares a CONTENT
FINGERPRINT (MD5 over the joined field values) of staging against the local
latest-per-URL set, which is exactly what the migration claims to have copied.

Identical fingerprints => every mention matches on url, kind, brand, product,
surface text, offsets, snippet, link and match method. Plus the mention_runs
fingerprint covers the `debug` JSON the UI reads instead of the mention rows.

Usage (from backend/, VPN up):
    ../.venv/bin/python scripts/database/verify_staging_migration.py
    ../.venv/bin/python scripts/database/verify_staging_migration.py \
        --to-env-file .env.staging-backup-20260730-1620

Writes nothing. Exits non-zero if anything fails, so it is safe in a pipeline.
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

backend = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(backend))

from dotenv import dotenv_values  # noqa: E402
from sqlalchemy import create_engine, text  # noqa: E402

_LOCAL = "mysql+pymysql://mentions:mentions@127.0.0.1:3308/sem_catalogue"

# Local: restrict to the newest run per URL — the set the migration copied.
_KEEP = """
    JOIN (SELECT SUBSTRING_INDEX(
                   GROUP_CONCAT(id ORDER BY created_at DESC, id DESC), ',', 1) keep_id
          FROM mention_runs GROUP BY TRIM(TRAILING '/' FROM url)) k ON r.id = k.keep_id
"""

_MENTION_FP = """
    SELECT COUNT(*) n, MD5(GROUP_CONCAT(f ORDER BY f SEPARATOR '|')) fp FROM (
      SELECT MD5(CONCAT_WS(0x1f, r.url, m.kind, IFNULL(m.brand_name,''),
                 IFNULL(m.product_name,''), IFNULL(m.surface_text,''),
                 IFNULL(m.char_start,''), IFNULL(m.char_end,''),
                 IFNULL(m.snippet,''), IFNULL(m.link_url,''),
                 IFNULL(m.match_method,''), IFNULL(m.block_type,''))) f
      FROM mentions m JOIN mention_runs r ON m.run_id = r.id {keep}) t
"""

_RUN_FP = """
    SELECT COUNT(*) n, MD5(GROUP_CONCAT(f ORDER BY f SEPARATOR '|')) fp FROM (
      SELECT MD5(CONCAT_WS(0x1f, r.url, IFNULL(r.status,''),
                 IFNULL(r.created_at,''), IFNULL(CAST(r.debug AS CHAR),''))) f
      FROM mention_runs r {keep}) t
"""

# {keep} matters here as much as in the fingerprints. Without it the local side
# counts ALL runs including superseded retries (2,988) while staging only ever
# holds the latest-per-URL set (2,239) — so "run count matches" reports FAIL on a
# perfectly good migration. The complete/urls columns happen to agree either way
# (no superseded run was complete, and urls are deduped anyway), which makes the
# omission look like a real data problem rather than a query bug.
_SHAPE = """
    SELECT COUNT(*) runs,
           SUM(r.status = 'complete') complete,
           COUNT(DISTINCT TRIM(TRAILING '/' FROM r.url)) urls
    FROM mention_runs r {keep}
"""


def fingerprints(url: str, keep: str) -> dict:
    eng = create_engine(url, connect_args={"connect_timeout": 15, "read_timeout": 600})
    with eng.connect() as c:
        # GROUP_CONCAT silently truncates at group_concat_max_len (1KB default),
        # which would make two DIFFERENT datasets produce the same fingerprint.
        c.execute(text("SET SESSION group_concat_max_len = 1073741824"))
        m_n, m_fp = c.execute(text(_MENTION_FP.format(keep=keep))).one()
        r_n, r_fp = c.execute(text(_RUN_FP.format(keep=keep))).one()
        runs, complete, urls = c.execute(text(_SHAPE.format(keep=keep))).one()
        orphans = c.execute(text(
            "SELECT COUNT(*) FROM mentions m "
            "LEFT JOIN mention_runs r ON m.run_id = r.id WHERE r.id IS NULL"
        )).scalar_one()
    return {"mentions": m_n, "mention_fp": m_fp, "runs_fp_n": r_n, "run_fp": r_fp,
            "runs": runs, "complete": complete, "urls": urls, "orphans": orphans}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--to-env-file", default=".env",
                    help="env file (relative to backend/) with the staging MYSQL_*")
    ap.add_argument("--from-url", default=_LOCAL)
    args = ap.parse_args()

    p = Path(args.to_env_file)
    if not p.is_absolute():
        p = backend / p
    v = dotenv_values(p)
    if not (v.get("MYSQL_HOST") and v.get("MYSQL_USER") and v.get("MYSQL_PASSWORD")):
        raise SystemExit(f"No MYSQL_* credentials in {p}")
    staging_url = (f"mysql+pymysql://{v['MYSQL_USER']}:{v['MYSQL_PASSWORD']}"
                   f"@{v['MYSQL_HOST']}:{v.get('MYSQL_PORT') or 3306}"
                   f"/{v.get('MYSQL_DATABASE') or 'sem_catalogue'}")

    print("computing fingerprints (local latest-per-URL vs staging)…", flush=True)
    loc = fingerprints(args.from_url, _KEEP)
    stg = fingerprints(staging_url, "")

    print(f"\n{'':10} {'runs':>7} {'complete':>9} {'urls':>7} {'mentions':>9} {'orphans':>8}")
    for label, d in (("local", loc), ("staging", stg)):
        print(f"{label:10} {d['runs']:7} {d['complete']:9} {d['urls']:7} "
              f"{d['mentions']:9} {d['orphans']:8}")

    checks = [
        # Self-check first: the shape query and the run fingerprint must be
        # looking at the same population on each side. If they disagree, the
        # scripts's own filtering is inconsistent and every downstream count is
        # untrustworthy — that is a bug HERE, not evidence about the migration.
        ("local shape/fingerprint populations agree", loc["runs"] == loc["runs_fp_n"]),
        ("staging shape/fingerprint populations agree", stg["runs"] == stg["runs_fp_n"]),
        ("run count matches", loc["runs"] == stg["runs"]),
        ("complete count matches", loc["complete"] == stg["complete"]),
        ("distinct URL count matches", loc["urls"] == stg["urls"]),
        ("one run per URL on staging", stg["runs"] == stg["urls"]),
        ("mention count matches", loc["mentions"] == stg["mentions"]),
        ("no orphaned mentions", stg["orphans"] == 0),
        ("mention CONTENT fingerprint matches", loc["mention_fp"] == stg["mention_fp"]),
        ("mention_runs + debug fingerprint matches", loc["run_fp"] == stg["run_fp"]),
    ]
    print()
    for name, ok in checks:
        print(f"  [{'PASS' if ok else 'FAIL'}] {name}")

    if all(ok for _, ok in checks):
        print("\nVERIFIED — staging is an exact mirror of the local latest-per-URL set.")
        return 0
    print("\nMISMATCH — staging does NOT match local. Do not treat the migration "
          "as complete; re-run it or investigate before relying on staging.")
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
