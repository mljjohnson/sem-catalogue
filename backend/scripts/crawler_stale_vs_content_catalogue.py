#!/usr/bin/env python3
"""Catch-up: crawler/PH "updated" URLs (last N days) vs Content catalogue freshness.

Mirrors daily-tasks A3 content fan-out:
  crawler + Partner Hubs updates ∩ content_pages
  → needs recatalogue if no complete content_beta_runs on/after crawler lastModified
    (or content_pages.catalogued != 1).

Usage (from backend/, after refreshing AWS_*_STAGING / secrets):

  # List only (CSV)
  python scripts/crawler_stale_vs_content_catalogue.py --days 14

  # Also enqueue pending source=crawler runs (same as A3) so C1 picks them up
  python scripts/crawler_stale_vs_content_catalogue.py --days 14 --enqueue

  # Or reset content_pages.catalogued=0 (C1 "new/uncatalogued" path)
  python scripts/crawler_stale_vs_content_catalogue.py --days 14 --mark-uncatalogued
"""
from __future__ import annotations

import argparse
import csv
import sys
import uuid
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

from app.core.config import settings  # noqa: E402
from app.models.db import get_session  # noqa: E402
from app.models.tables import ContentBetaRun  # noqa: E402
from app.services.crawler_graphql import crawler_graphql_service  # noqa: E402
from app.services.partner_hubs_fetch import (  # noqa: E402
    fetch_partner_hub_updates_for_window,
    filter_partner_pages_last_modified_on_crawler_days,
)
from app.utils.canonical import normalize_url  # noqa: E402
from app.utils.safe_log import redact_partner_hub_access_in_text  # noqa: E402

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

_ENGINE = "deterministic"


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


def fetch_updated_norms(days: int) -> dict[str, dict]:
    """norm -> {url, last_modified, sources, post_type}."""
    by_norm: dict[str, dict] = {}
    today = date.today()

    print(f"[crawler] last {days} day(s)…", flush=True)
    for i in range(days):
        day = (today - timedelta(days=i + 1)).strftime("%Y-%m-%d")
        print(f"  day {day}", flush=True)
        for site in SITE_NAMES:
            try:
                pages = crawler_graphql_service.get_updated_pages(date=day, site_name=site)
            except Exception as e:  # noqa: BLE001
                print(f"  ! crawler {site} {day}: {e}", flush=True)
                continue
            for page in pages:
                url = (page.get("url") or "").strip()
                n = normalize_url(url)
                if not n:
                    continue
                mod = _parse_day(page.get("last_modified_date")) or _parse_day(day)
                prev = by_norm.get(n)
                if prev is None or (mod and (not prev["last_modified"] or mod > prev["last_modified"])):
                    srcs = set(prev["sources"]) if prev else set()
                    srcs.add("crawler")
                    by_norm[n] = {
                        "url": url,
                        "last_modified": mod,
                        "sources": srcs,
                        "post_type": page.get("post_type") or "",
                    }
                else:
                    by_norm[n]["sources"].add("crawler")

    # Partner Hubs (same window as A3)
    ph_token = settings.partners_hub_access_token
    if not ph_token:
        print("[partner_hubs] skipped — PARTNERS_HUB_ACCESS_TOKEN not set", flush=True)
    else:
        oldest = (today - timedelta(days=days)).strftime("%Y-%m-%d")
        print(f"[partner_hubs] since {oldest}…", flush=True)
        try:
            raw = fetch_partner_hub_updates_for_window(
                ph_token, since_yyyy_mm_dd=oldest, date_field="lastModifiedDate"
            )
            partner_pages = filter_partner_pages_last_modified_on_crawler_days(
                raw, days=days, date_field="lastModifiedDate"
            )
            print(f"  {len(partner_pages)} PH rows in window", flush=True)
            for page in partner_pages:
                url = (page.get("production_url") or page.get("url") or "").strip()
                n = normalize_url(url)
                if not n:
                    continue
                mod = _parse_day(page.get("lastModifiedDate") or page.get("last_modified_date"))
                prev = by_norm.get(n)
                if prev is None or (mod and (not prev["last_modified"] or mod > prev["last_modified"])):
                    srcs = set(prev["sources"]) if prev else set()
                    srcs.add("partner_hub")
                    by_norm[n] = {
                        "url": url,
                        "last_modified": mod,
                        "sources": srcs,
                        "post_type": prev.get("post_type", "") if prev else "",
                    }
                else:
                    by_norm[n]["sources"].add("partner_hub")
        except Exception as e:  # noqa: BLE001
            print(
                f"[partner_hubs] failed: {redact_partner_hub_access_in_text(str(e))}",
                flush=True,
            )

    print(f"unique updated norms: {len(by_norm)}", flush=True)
    return by_norm


def load_content_state(norms: set[str]) -> dict[str, dict]:
    """norm -> content_pages + latest complete run info."""
    out: dict[str, dict] = {}
    with get_session() as session:
        rows = session.execute(
            sa.text(
                """
                SELECT url, catalogued, last_seen, page_id, vertical, primary_category
                FROM content_pages
                WHERE url IS NOT NULL AND url != ''
                """
            )
        ).fetchall()
        for url, catalogued, last_seen, page_id, vertical, primary_category in rows:
            n = normalize_url(url or "")
            if not n or n not in norms:
                continue
            ls = last_seen
            if isinstance(ls, datetime):
                ls = ls.date()
            out[n] = {
                "url": url,
                "catalogued": int(catalogued or 0),
                "last_seen": ls,
                "page_id": page_id,
                "vertical": vertical or "",
                "primary_category": primary_category or "",
                "last_complete_run_at": None,
                "last_complete_run_id": None,
            }

        if not out:
            return out

        # Latest complete deterministic/llm run per URL (debug.status = complete)
        dialect = session.bind.dialect.name
        st = (
            "JSON_UNQUOTE(JSON_EXTRACT(content_beta_runs.debug, '$.status'))"
            if dialect == "mysql"
            else "json_extract(content_beta_runs.debug, '$.status')"
        )
        # Pull recent completes for matched URLs only (chunked)
        urls = [v["url"] for v in out.values()]
        for i in range(0, len(urls), 400):
            chunk = urls[i : i + 400]
            run_rows = session.execute(
                sa.text(
                    f"""
                    SELECT id, url, run_at
                    FROM content_beta_runs
                    WHERE url IN :urls AND {st} = 'complete'
                    ORDER BY run_at DESC
                    """
                ).bindparams(sa.bindparam("urls", expanding=True)),
                {"urls": chunk},
            ).fetchall()
            seen_norm: set[str] = set()
            for rid, url, run_at in run_rows:
                n = normalize_url(url or "")
                if not n or n not in out or n in seen_norm:
                    continue
                seen_norm.add(n)
                ra = run_at
                if isinstance(ra, datetime):
                    ra_d = ra.date()
                elif isinstance(ra, date):
                    ra_d = ra
                else:
                    ra_d = None
                out[n]["last_complete_run_at"] = ra_d
                out[n]["last_complete_run_id"] = rid
    return out


def enqueue_crawler_runs(urls: list[str]) -> dict:
    """Same shape as A3 content fan-out (pending source=crawler)."""
    if not urls:
        return {"enqueued": 0, "skipped_already_pending": 0}
    with get_session() as session:
        dialect = session.bind.dialect.name
        st = (
            "JSON_UNQUOTE(JSON_EXTRACT(content_beta_runs.debug, '$.status'))"
            if dialect == "mysql"
            else "json_extract(content_beta_runs.debug, '$.status')"
        )
        already: set[str] = set()
        for i in range(0, len(urls), 500):
            chunk = urls[i : i + 500]
            rows = session.execute(
                sa.text(
                    f"SELECT DISTINCT url FROM content_beta_runs "
                    f"WHERE engine = :e AND {st} IN ('pending', 'running') AND url IN :urls"
                ).bindparams(sa.bindparam("urls", expanding=True)),
                {"e": _ENGINE, "urls": chunk},
            ).all()
            already.update(r.url for r in rows)
        to_insert = [u for u in urls if u not in already]
        if not to_insert:
            return {"enqueued": 0, "skipped_already_pending": len(already)}
        now = datetime.utcnow()
        batch_token = uuid.uuid4().hex
        payload = [
            {
                "url": url,
                "run_at": now,
                "engine": _ENGINE,
                "model_name": "deterministic-v1",
                "contexts_sent": 0,
                "cards_returned": 0,
                "cards": [],
                "debug": {
                    "status": "pending",
                    "engine": _ENGINE,
                    "queued_at": now.isoformat(),
                    "source": "crawler",
                    "batch_token": batch_token,
                    "catchup": "14d_crawler_stale",
                },
            }
            for url in to_insert
        ]
        session.execute(sa.insert(ContentBetaRun), payload)
        session.commit()
    return {"enqueued": len(to_insert), "skipped_already_pending": len(already)}


def mark_uncatalogued(urls: list[str]) -> int:
    if not urls:
        return 0
    n = 0
    with get_session() as session:
        for i in range(0, len(urls), 500):
            chunk = urls[i : i + 500]
            res = session.execute(
                sa.text(
                    "UPDATE content_pages SET catalogued = 0 WHERE url IN :urls"
                ).bindparams(sa.bindparam("urls", expanding=True)),
                {"urls": chunk},
            )
            n += res.rowcount or 0
        session.commit()
    return n


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--days", type=int, default=14)
    p.add_argument(
        "--out",
        type=Path,
        default=backend_dir
        / "data"
        / "exports"
        / f"content_catchup_stale_{date.today().isoformat()}.csv",
    )
    p.add_argument(
        "--enqueue",
        action="store_true",
        help="Enqueue pending source=crawler content_beta_runs (A3-style).",
    )
    p.add_argument(
        "--mark-uncatalogued",
        action="store_true",
        help="Set content_pages.catalogued=0 for stale URLs (C1 backlog path).",
    )
    args = p.parse_args()

    updated = fetch_updated_norms(args.days)
    content = load_content_state(set(updated.keys()))
    print(f"in content_pages: {len(content)}", flush=True)

    needs: list[dict] = []
    fresh = 0
    for n, c in updated.items():
        row = content.get(n)
        if not row:
            continue
        mod = c["last_modified"]
        last_run = row["last_complete_run_at"]
        catalogued = row["catalogued"]
        is_fresh = (
            catalogued == 1
            and last_run is not None
            and mod is not None
            and last_run >= mod
        )
        if is_fresh:
            fresh += 1
            continue
        reasons = []
        if catalogued != 1:
            reasons.append(f"catalogued={catalogued}")
        if last_run is None:
            reasons.append("no complete content_beta_run")
        elif mod and last_run < mod:
            reasons.append(f"last_run {last_run} < crawler_mod {mod}")
        needs.append(
            {
                "url": row["url"],
                "crawler_last_modified": mod.isoformat() if mod else "",
                "last_complete_run_at": last_run.isoformat() if last_run else "",
                "last_complete_run_id": row["last_complete_run_id"] or "",
                "catalogued": catalogued,
                "content_last_seen": row["last_seen"].isoformat() if row["last_seen"] else "",
                "vertical": row["vertical"],
                "primary_category": row["primary_category"],
                "sources": ",".join(sorted(c["sources"])),
                "post_type": c.get("post_type") or "",
                "reason": "; ".join(reasons) or "stale",
            }
        )

    needs.sort(key=lambda r: (r["crawler_last_modified"], r["url"]), reverse=True)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    fields = [
        "url",
        "crawler_last_modified",
        "last_complete_run_at",
        "last_complete_run_id",
        "catalogued",
        "content_last_seen",
        "vertical",
        "primary_category",
        "sources",
        "post_type",
        "reason",
    ]
    with args.out.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        for r in needs:
            w.writerow(r)

    print("\n" + "=" * 72)
    print(f"Days:                         {args.days}")
    print(f"Crawler/PH unique updated:    {len(updated)}")
    print(f"Also in content_pages:        {len(content)}")
    print(f"Fresh (catalogued since mod): {fresh}")
    print(f"NEED CONTENT RECATALOGUE:     {len(needs)}")
    print(f"Wrote: {args.out}")
    print("=" * 72)

    if args.enqueue:
        urls = [r["url"] for r in needs]
        stats = enqueue_crawler_runs(urls)
        print(f"Enqueued pending crawler runs: {stats}")
    if args.mark_uncatalogued:
        urls = [r["url"] for r in needs]
        n = mark_uncatalogued(urls)
        print(f"Marked catalogued=0 rows touched: {n}")

    print("\nSample (first 25):")
    for r in needs[:25]:
        print(
            f"  {r['crawler_last_modified']} | run={r['last_complete_run_at'] or '-'} | "
            f"cat={r['catalogued']} | {r['url']}"
        )
        print(f"    {r['reason']}")
    if len(needs) > 25:
        print(f"  … and {len(needs) - 25} more")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
