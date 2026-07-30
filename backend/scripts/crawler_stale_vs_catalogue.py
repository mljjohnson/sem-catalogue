#!/usr/bin/env python3
"""Compare crawler "updated" pages (last N days) vs SEM catalogue freshness.

For each unique crawler URL that exists in pages_sem_inventory:
  needs_recatalogue if our last successful catalogue (last_seen where catalogued=1)
  is before the crawler's lastModified date, OR we have no successful catalogue.

Usage:
  cd backend
  python scripts/crawler_stale_vs_catalogue.py --days 14
"""
from __future__ import annotations

import argparse
import csv
import sys
from datetime import date, datetime, timedelta
from pathlib import Path

import sqlalchemy as sa
from dotenv import load_dotenv

backend_dir = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(backend_dir))

for p in [backend_dir / ".env", backend_dir.parent / ".env", Path(".env")]:
    if p.exists():
        load_dotenv(p)
        break

from app.models.db import get_session  # noqa: E402
from app.services.crawler_graphql import crawler_graphql_service  # noqa: E402
from app.utils.canonical import normalize_url  # noqa: E402

SITE_NAMES = [
    "health",
    "advisor",
    "home",
    "usat",
    "ca",
    "au",
    "it",
    "india",
    "de",
    "uk",
    "betting",
    "expertise",
    "casino",
    "rba",
    "dream-advisor",
]


def _parse_day(raw: str | None) -> date | None:
    if not raw:
        return None
    s = str(raw).strip()
    try:
        return datetime.fromisoformat(s.replace("Z", "+00:00")).date()
    except ValueError:
        pass
    try:
        return datetime.strptime(s[:10], "%Y-%m-%d").date()
    except ValueError:
        return None


def fetch_crawler(days: int) -> dict[str, dict]:
    """norm -> {url, last_modified, post_type, sites} keeping latest last_modified."""
    by_norm: dict[str, dict] = {}
    today = date.today()
    for i in range(days):
        day = (today - timedelta(days=i + 1)).strftime("%Y-%m-%d")
        print(f"[crawler] day {day} …", flush=True)
        for site in SITE_NAMES:
            try:
                pages = crawler_graphql_service.get_updated_pages(date=day, site_name=site)
            except Exception as e:
                print(f"  ! {site} {day}: {e}", flush=True)
                continue
            for page in pages:
                url = (page.get("url") or "").strip()
                n = normalize_url(url)
                if not n:
                    continue
                mod = _parse_day(page.get("last_modified_date")) or _parse_day(day)
                prev = by_norm.get(n)
                if prev is None or (mod and prev["last_modified"] and mod > prev["last_modified"]) or (
                    mod and not prev["last_modified"]
                ):
                    sites = set(prev["sites"]) if prev else set()
                    sites.add(site)
                    by_norm[n] = {
                        "url": url,
                        "norm": n,
                        "last_modified": mod,
                        "post_type": page.get("post_type"),
                        "sites": sites,
                    }
                else:
                    by_norm[n]["sites"].add(site)
        print(f"  unique so far: {len(by_norm)}", flush=True)
    return by_norm


def load_sem_rows(norms: list[str]) -> dict[str, dict]:
    """norm -> best inventory row (prefer catalogued=1, then newest last_seen)."""
    out: dict[str, dict] = {}
    if not norms:
        return out
    with get_session() as session:
        # Pull eligible SEM rows (Airtable-linked or catalogued direct-add), then match in Python
        rows = session.execute(
            sa.text(
                """
                SELECT page_id, url, catalogued, last_seen, airtable_id, page_status
                FROM pages_sem_inventory
                WHERE (airtable_id IS NOT NULL OR catalogued = 1)
                  AND url IS NOT NULL AND url != ''
                """
            )
        ).fetchall()
    want = set(norms)
    for page_id, url, catalogued, last_seen, airtable_id, page_status in rows:
        n = normalize_url(url or "")
        if not n or n not in want:
            continue
        ls = last_seen
        if hasattr(ls, "isoformat") and not isinstance(ls, date):
            try:
                ls = ls.date() if hasattr(ls, "date") else ls
            except Exception:
                pass
        if isinstance(ls, datetime):
            ls = ls.date()
        cand = {
            "page_id": page_id,
            "url": url,
            "catalogued": int(catalogued or 0),
            "last_seen": ls,
            "airtable_id": airtable_id,
            "page_status": page_status,
        }
        prev = out.get(n)
        if prev is None:
            out[n] = cand
            continue
        # Prefer successfully catalogued, then newer last_seen
        prev_ok = prev["catalogued"] == 1
        cand_ok = cand["catalogued"] == 1
        if cand_ok and not prev_ok:
            out[n] = cand
        elif cand_ok == prev_ok:
            prev_ls = prev["last_seen"] or date.min
            cand_ls = cand["last_seen"] or date.min
            if cand_ls > prev_ls:
                out[n] = cand
    return out


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--days", type=int, default=14)
    p.add_argument(
        "--out",
        type=Path,
        default=backend_dir / "data" / "exports" / f"crawler_stale_recatalogue_{date.today().isoformat()}.csv",
    )
    args = p.parse_args()

    print(f"Fetching crawler updates for last {args.days} day(s) (excluding today)…", flush=True)
    crawler = fetch_crawler(args.days)
    print(f"Crawler unique URLs: {len(crawler)}", flush=True)

    norms = sorted(crawler.keys())
    print("Loading SEM inventory matches…", flush=True)
    sem = load_sem_rows(norms)
    print(f"In SEM inventory: {len(sem)}", flush=True)

    needs: list[dict] = []
    ok_fresh: list[dict] = []
    not_in_sem: list[dict] = []

    for n, c in crawler.items():
        row = sem.get(n)
        if not row:
            not_in_sem.append(c)
            continue
        crawler_mod = c["last_modified"]
        last_seen = row["last_seen"]
        catalogued = row["catalogued"]
        if catalogued == 1 and last_seen and crawler_mod and last_seen >= crawler_mod:
            ok_fresh.append({**c, **row})
            continue
        reason = []
        if catalogued != 1:
            reason.append(f"catalogued={catalogued}")
        if not last_seen:
            reason.append("no last_seen")
        elif crawler_mod and last_seen < crawler_mod:
            reason.append(f"last_seen {last_seen} < crawler_mod {crawler_mod}")
        elif not crawler_mod:
            reason.append("no crawler_mod; not confirmed fresh")
        needs.append(
            {
                "url": row["url"] or c["url"],
                "norm": n,
                "crawler_last_modified": crawler_mod.isoformat() if crawler_mod else "",
                "sem_last_seen": last_seen.isoformat() if last_seen else "",
                "catalogued": catalogued,
                "page_id": row["page_id"],
                "airtable_id": row["airtable_id"] or "",
                "page_status": row["page_status"] or "",
                "post_type": c.get("post_type") or "",
                "sites": ",".join(sorted(c["sites"])),
                "reason": "; ".join(reason) or "stale",
            }
        )

    needs.sort(key=lambda r: (r["crawler_last_modified"], r["url"]), reverse=True)

    args.out.parent.mkdir(parents=True, exist_ok=True)
    with args.out.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(
            f,
            fieldnames=[
                "url",
                "crawler_last_modified",
                "sem_last_seen",
                "catalogued",
                "page_id",
                "airtable_id",
                "page_status",
                "post_type",
                "sites",
                "reason",
            ],
        )
        w.writeheader()
        for r in needs:
            w.writerow({k: r[k] for k in w.fieldnames})

    not_in_sem_path = args.out.with_name(args.out.stem + "_not_in_sem.csv")
    with not_in_sem_path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(
            f,
            fieldnames=["url", "crawler_last_modified", "post_type", "sites"],
        )
        w.writeheader()
        for c in sorted(not_in_sem, key=lambda x: (x["last_modified"] or date.min, x["url"]), reverse=True):
            w.writerow(
                {
                    "url": c["url"],
                    "crawler_last_modified": c["last_modified"].isoformat() if c["last_modified"] else "",
                    "post_type": c.get("post_type") or "",
                    "sites": ",".join(sorted(c["sites"])),
                }
            )

    print("\n" + "=" * 72)
    print(f"Days: {args.days}")
    print(f"Crawler unique updated URLs: {len(crawler)}")
    print(f"In SEM inventory:            {len(sem)}")
    print(f"Fresh (catalogued since mod):{len(ok_fresh)}")
    print(f"NEED RECATALOGUE:            {len(needs)}")
    print(f"Not in SEM:                  {len(not_in_sem)}")
    print(f"Wrote: {args.out}")
    print(f"Wrote: {not_in_sem_path}")
    print("=" * 72)
    print("\nSample needs (first 30):")
    for r in needs[:30]:
        print(
            f"  {r['crawler_last_modified']} | last_seen={r['sem_last_seen'] or '-'} | "
            f"cat={r['catalogued']} | {r['url']}"
        )
        print(f"    reason: {r['reason']}")
    if len(needs) > 30:
        print(f"  … and {len(needs) - 30} more (see CSV)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
