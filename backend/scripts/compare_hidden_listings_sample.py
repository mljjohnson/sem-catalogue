#!/usr/bin/env python3
"""Compare DB hidden-listings extracts vs S3 archive vs live ScrapingBee.

Samples N random SEM pages whose latest page_ai_extracts has at least one
listing with hidden:true (same idea as query_pages hidden_listings="yes").
For each page, reports:

  * DB: listing totals / active / inactive + extract created_at
  * S3: unique productLookup products + hideProduct counts + archive last_modified
  * ScrapingBee: same product counts from live HTML + HTTP status / resolved URL

Usage (from repo root, VPN up for S3 + DB):

    $env:PYTHONPATH = "backend"
    backend\\venv\\Scripts\\python.exe backend\\scripts\\compare_hidden_listings_sample.py

    # smaller / faster probe
    ... --limit 5 --concurrency 2

Outputs (default):
    tmp/hidden_listings_compare_50.json
    tmp/hidden_listings_compare_50.csv
"""
from __future__ import annotations

import argparse
import asyncio
import csv
import json
import os
import random
import re
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

# Make `app...` importable when run from anywhere.
BACKEND_DIR = Path(__file__).resolve().parent.parent
REPO_ROOT = BACKEND_DIR.parent
sys.path.insert(0, str(BACKEND_DIR))

# Ensure Settings / secrets bootstrap see backend/.env even if cwd != backend.
os.chdir(BACKEND_DIR)

from sqlalchemy import and_, func, or_, select  # noqa: E402

from app.crawler.scrape import _fetch_html_scrapingbee  # noqa: E402
from app.models.db import get_session  # noqa: E402
from app.models.tables import PageAIExtract, PageSEMInventory  # noqa: E402
from app.utils.item_id_extract import extract_hidden_item_ids  # noqa: E402
from app.utils.s3_utils import (  # noqa: E402
    ARCHIVE_ERROR,
    ARCHIVE_HIT,
    ARCHIVE_MISS,
    fetch_html_from_s3_ex,
)

DEFAULT_SEED = 20260731
DEFAULT_LIMIT = 50

_PRODUCT_ID_RE = re.compile(r'"productIdentifier"\s*:\s*"([^"]+)"')
_HIDE_TRUE_RE = re.compile(r'"hideProduct"\s*:\s*true')
_META_MODIFIED_RE = re.compile(
    r'<meta[^>]+(?:property|name|itemprop)\s*=\s*["\']'
    r'(?:article:modified_time|og:updated_time|dateModified|last-modified)["\']'
    r'[^>]+content\s*=\s*["\']([^"\']+)["\']',
    re.I,
)
_META_MODIFIED_RE_REV = re.compile(
    r'<meta[^>]+content\s*=\s*["\']([^"\']+)["\'][^>]+'
    r'(?:property|name|itemprop)\s*=\s*["\']'
    r'(?:article:modified_time|og:updated_time|dateModified|last-modified)["\']',
    re.I,
)
_JSONLD_DATE_RE = re.compile(
    r'"dateModified"\s*:\s*"([^"]+)"',
    re.I,
)


def _db_listing_counts(data: Any) -> dict[str, Any]:
    listings = []
    if isinstance(data, dict):
        raw = data.get("listings") or []
        if isinstance(raw, list):
            listings = [x for x in raw if isinstance(x, dict)]
    total = len(listings)
    inactive = sum(1 for x in listings if x.get("hidden") is True)
    # Treat missing/false as active (matches UI filter semantics).
    active = total - inactive
    has_hidden_field = any("hidden" in x for x in listings)
    return {
        "total": total,
        "active": active,
        "inactive": inactive,
        "has_hidden_field": has_hidden_field,
        "hidden_item_ids": sorted(
            {
                str(x.get("item_id") or "").strip()
                for x in listings
                if x.get("hidden") is True and (x.get("item_id") or "").strip()
            }
        ),
    }


def count_product_lookup(html: str) -> dict[str, Any]:
    """Unique productIdentifier counts from embedded productLookup payload.

    If the same productIdentifier appears more than once, hideProduct:true on
    any occurrence wins (matches how extract_hidden_item_ids unions ids).
    """
    if not html:
        return {
            "total": 0,
            "hide_true": 0,
            "visible": 0,
            "hidden_ids": [],
            "all_ids": [],
        }
    work = html.replace('\\"', '"')
    chunks = re.split(r'"productLookup"\s*:', work)
    by_id: dict[str, bool] = {}
    for chunk in chunks[1:]:
        m = _PRODUCT_ID_RE.search(chunk)
        if not m:
            continue
        pid = m.group(1).strip()
        if not pid:
            continue
        hide = bool(_HIDE_TRUE_RE.search(chunk))
        by_id[pid] = by_id.get(pid, False) or hide
    hidden_ids = sorted(pid for pid, hide in by_id.items() if hide)
    all_ids = sorted(by_id.keys())
    total = len(by_id)
    hide_true = len(hidden_ids)
    return {
        "total": total,
        "hide_true": hide_true,
        "visible": total - hide_true,
        "hidden_ids": hidden_ids,
        "all_ids": all_ids,
        # Cross-check vs the production helper (should match hide_true set).
        "extract_hidden_item_ids_count": len(extract_hidden_item_ids(html)),
    }


def _page_modified_signals(html: str) -> dict[str, Any]:
    """Best-effort page-modified hints from HTML. Often absent on Forbes SEM pages."""
    if not html:
        return {"found": False, "signals": []}
    signals: list[str] = []
    for rx in (_META_MODIFIED_RE, _META_MODIFIED_RE_REV):
        for m in rx.finditer(html):
            val = (m.group(1) or "").strip()
            if val and val not in signals:
                signals.append(val)
    for m in _JSONLD_DATE_RE.finditer(html):
        val = (m.group(1) or "").strip()
        if val and val not in signals:
            signals.append(f"jsonld:{val}")
    return {"found": bool(signals), "signals": signals[:5]}


def sample_pages(*, limit: int, seed: int, status_code: int, active_only: bool) -> list[dict[str, Any]]:
    """Latest inventory rows with latest extract containing hidden:true listings."""
    with get_session() as session:
        dialect = session.bind.dialect.name  # type: ignore[attr-defined]

        # Latest catalogued inventory row per page_id.
        latest_inv = (
            select(
                PageSEMInventory.page_id,
                func.max(PageSEMInventory.id).label("max_id"),
            )
            .where(PageSEMInventory.catalogued == 1)
            .group_by(PageSEMInventory.page_id)
            .subquery()
        )
        inv_q = (
            select(PageSEMInventory)
            .join(
                latest_inv,
                and_(
                    PageSEMInventory.page_id == latest_inv.c.page_id,
                    PageSEMInventory.id == latest_inv.c.max_id,
                ),
            )
            .where(PageSEMInventory.status_code == status_code)
        )
        if active_only:
            inv_q = inv_q.where(
                or_(
                    PageSEMInventory.page_status.is_(None),
                    PageSEMInventory.page_status == "Active",
                )
            )

        # Latest extract per page_id with at least one hidden:true listing.
        latest_extract = (
            select(
                PageAIExtract.page_id,
                func.max(PageAIExtract.id).label("max_id"),
            )
            .group_by(PageAIExtract.page_id)
            .subquery()
        )
        extract_base = (
            select(PageAIExtract)
            .join(
                latest_extract,
                and_(
                    PageAIExtract.page_id == latest_extract.c.page_id,
                    PageAIExtract.id == latest_extract.c.max_id,
                ),
            )
        )
        if dialect == "sqlite":
            # SQLite LIKE fallback (dev) — mirrors query_pages.
            from sqlalchemy import String as SAString  # noqa: PLC0415
            from sqlalchemy import cast as sa_cast  # noqa: PLC0415

            txt = sa_cast(PageAIExtract.data, SAString)
            extract_q = extract_base.where(
                or_(txt.like('%"hidden": true%'), txt.like('%"hidden":true%'))
            )
        else:
            listings_json = func.json_extract(PageAIExtract.data, "$.listings")
            has_true_n = func.coalesce(
                func.json_contains(listings_json, '{"hidden": true}'), 0
            )
            extract_q = extract_base.where(has_true_n == 1)

        extracts = {e.page_id: e for e in session.execute(extract_q).scalars().all()}
        if not extracts:
            return []

        inv_rows = [
            r
            for r in session.execute(inv_q).scalars().all()
            if r.page_id in extracts
        ]

        rng = random.Random(seed)
        rng.shuffle(inv_rows)
        picked = inv_rows[:limit]

        out: list[dict[str, Any]] = []
        for inv in picked:
            ext = extracts[inv.page_id]
            counts = _db_listing_counts(ext.data)
            out.append(
                {
                    "page_id": inv.page_id,
                    "url": inv.url,
                    "status_code": inv.status_code,
                    "page_status": inv.page_status,
                    "vertical": inv.vertical,
                    "primary_category": inv.primary_category,
                    "db": {
                        **counts,
                        "extract_id": ext.id,
                        "created_at": ext.created_at,
                        "html_bytes": ext.html_bytes,
                    },
                }
            )
        return out


def _delta_notes(row: dict[str, Any]) -> str:
    notes: list[str] = []
    db_in = row["db"]["inactive"]
    s3 = row.get("s3") or {}
    live = row.get("scrapingbee") or {}

    if s3.get("status") != ARCHIVE_HIT:
        notes.append(f"S3 {s3.get('status')}" + (f" ({s3.get('detail')})" if s3.get("detail") else ""))
    if live.get("error"):
        notes.append(f"SB error: {live['error']}")
    elif live.get("http_status") and live["http_status"] != 200:
        notes.append(f"SB HTTP {live['http_status']}")

    s3_hide = s3.get("hide_true")
    live_hide = live.get("hide_true")
    if isinstance(s3_hide, int) and s3_hide != db_in:
        notes.append(f"DB inactive ({db_in}) != S3 hide ({s3_hide})")
    if isinstance(live_hide, int) and live_hide != db_in:
        notes.append(f"DB inactive ({db_in}) != live hide ({live_hide})")
    if isinstance(s3_hide, int) and isinstance(live_hide, int) and s3_hide != live_hide:
        notes.append(f"S3 hide ({s3_hide}) != live hide ({live_hide})")

    db_total = row["db"]["total"]
    if isinstance(s3.get("total"), int) and s3["total"] and s3["total"] != db_total:
        notes.append(f"DB total ({db_total}) != S3 productLookup ({s3['total']})")
    if isinstance(live.get("total"), int) and live["total"] and live["total"] != db_total:
        notes.append(f"DB total ({db_total}) != live productLookup ({live['total']})")

    if s3.get("last_modified") and row["db"].get("created_at"):
        notes.append(
            f"S3 last_modified={s3['last_modified']} (archive age); "
            f"DB created_at={row['db']['created_at']} (catalogue time)"
        )
    if live.get("page_modified_found"):
        notes.append(f"live page-modified signals: {live.get('page_modified_signals')}")
    else:
        if live.get("http_status") == 200:
            notes.append("live: no clean page-updated timestamp in HTML")

    return "; ".join(notes) if notes else "aligned"


def fetch_s3_row(url: str) -> dict[str, Any]:
    html, last_modified, status, detail = fetch_html_from_s3_ex(url)
    base: dict[str, Any] = {
        "status": status,
        "detail": detail,
        "last_modified": last_modified.isoformat() if last_modified else None,
        "html_bytes": len(html) if html else 0,
    }
    if status != ARCHIVE_HIT or not html:
        base.update({"total": None, "hide_true": None, "visible": None, "hidden_ids": []})
        return base
    counts = count_product_lookup(html)
    base.update(
        {
            "total": counts["total"],
            "hide_true": counts["hide_true"],
            "visible": counts["visible"],
            "hidden_ids": counts["hidden_ids"],
            "extract_hidden_item_ids_count": counts["extract_hidden_item_ids_count"],
            "page_modified": _page_modified_signals(html),
        }
    )
    return base


async def fetch_sb_row(url: str, sem: asyncio.Semaphore) -> dict[str, Any]:
    async with sem:
        try:
            status_code, html, resolved_url = await _fetch_html_scrapingbee(
                url, render_js=True
            )
        except Exception as e:  # noqa: BLE001 — probe script; record and continue
            return {
                "http_status": None,
                "resolved_url": None,
                "error": f"{type(e).__name__}: {e}",
                "total": None,
                "hide_true": None,
                "visible": None,
                "hidden_ids": [],
                "html_bytes": 0,
                "page_modified_found": False,
                "page_modified_signals": [],
            }
        # Small pause inside the slot to avoid hammering ScrapingBee.
        await asyncio.sleep(0.4)
        counts = count_product_lookup(html or "")
        mod = _page_modified_signals(html or "")
        return {
            "http_status": status_code,
            "resolved_url": resolved_url,
            "error": None,
            "total": counts["total"],
            "hide_true": counts["hide_true"],
            "visible": counts["visible"],
            "hidden_ids": counts["hidden_ids"],
            "extract_hidden_item_ids_count": counts["extract_hidden_item_ids_count"],
            "html_bytes": len(html) if html else 0,
            "page_modified_found": mod["found"],
            "page_modified_signals": mod["signals"],
        }


async def enrich_rows(
    rows: list[dict[str, Any]], *, concurrency: int
) -> list[dict[str, Any]]:
    # S3 is sync/blocking — run in a thread pool so SB can overlap.
    loop = asyncio.get_running_loop()
    sem = asyncio.Semaphore(concurrency)

    async def one(row: dict[str, Any]) -> dict[str, Any]:
        url = row["url"]
        s3_task = loop.run_in_executor(None, fetch_s3_row, url)
        sb_task = fetch_sb_row(url, sem)
        s3, sb = await asyncio.gather(s3_task, sb_task)
        out = dict(row)
        out["s3"] = s3
        out["scrapingbee"] = sb
        out["delta_notes"] = _delta_notes(out)
        return out

    # Process in waves so we don't open 50 S3+SB at once even with the semaphore
    # (S3 also uses threads).
    results: list[dict[str, Any]] = []
    wave = max(concurrency, 1)
    for i in range(0, len(rows), wave):
        chunk = rows[i : i + wave]
        print(f"[progress] {i + 1}-{i + len(chunk)} / {len(rows)}", flush=True)
        done = await asyncio.gather(*(one(r) for r in chunk))
        results.extend(done)
    return results


def _flatten_for_csv(row: dict[str, Any]) -> dict[str, Any]:
    db = row.get("db") or {}
    s3 = row.get("s3") or {}
    sb = row.get("scrapingbee") or {}
    return {
        "page_id": row.get("page_id"),
        "url": row.get("url"),
        "page_status": row.get("page_status"),
        "inventory_status_code": row.get("status_code"),
        "vertical": row.get("vertical"),
        "db_total": db.get("total"),
        "db_active": db.get("active"),
        "db_inactive": db.get("inactive"),
        "db_created_at": db.get("created_at"),
        "db_extract_id": db.get("extract_id"),
        "s3_status": s3.get("status"),
        "s3_detail": s3.get("detail"),
        "s3_total": s3.get("total"),
        "s3_hide_true": s3.get("hide_true"),
        "s3_visible": s3.get("visible"),
        "s3_last_modified": s3.get("last_modified"),
        "s3_html_bytes": s3.get("html_bytes"),
        "sb_http_status": sb.get("http_status"),
        "sb_resolved_url": sb.get("resolved_url"),
        "sb_error": sb.get("error"),
        "sb_total": sb.get("total"),
        "sb_hide_true": sb.get("hide_true"),
        "sb_visible": sb.get("visible"),
        "sb_html_bytes": sb.get("html_bytes"),
        "sb_page_modified_found": sb.get("page_modified_found"),
        "sb_page_modified_signals": "|".join(sb.get("page_modified_signals") or []),
        "delta_notes": row.get("delta_notes"),
    }


def summarize(rows: list[dict[str, Any]]) -> dict[str, Any]:
    n = len(rows)
    s3_hits = sum(1 for r in rows if (r.get("s3") or {}).get("status") == ARCHIVE_HIT)
    s3_miss = sum(1 for r in rows if (r.get("s3") or {}).get("status") == ARCHIVE_MISS)
    s3_err = sum(1 for r in rows if (r.get("s3") or {}).get("status") == ARCHIVE_ERROR)
    sb_ok = sum(1 for r in rows if (r.get("scrapingbee") or {}).get("http_status") == 200)
    sb_err = sum(1 for r in rows if (r.get("scrapingbee") or {}).get("error"))

    def _mismatch(pred) -> int:
        return sum(1 for r in rows if pred(r))

    db_vs_s3 = _mismatch(
        lambda r: isinstance((r.get("s3") or {}).get("hide_true"), int)
        and (r.get("s3") or {}).get("hide_true") != r["db"]["inactive"]
    )
    db_vs_live = _mismatch(
        lambda r: isinstance((r.get("scrapingbee") or {}).get("hide_true"), int)
        and (r.get("scrapingbee") or {}).get("http_status") == 200
        and (r.get("scrapingbee") or {}).get("hide_true") != r["db"]["inactive"]
    )
    s3_vs_live = _mismatch(
        lambda r: isinstance((r.get("s3") or {}).get("hide_true"), int)
        and isinstance((r.get("scrapingbee") or {}).get("hide_true"), int)
        and (r.get("scrapingbee") or {}).get("http_status") == 200
        and (r.get("s3") or {}).get("hide_true") != (r.get("scrapingbee") or {}).get("hide_true")
    )
    live_more_hidden = _mismatch(
        lambda r: isinstance((r.get("scrapingbee") or {}).get("hide_true"), int)
        and (r.get("scrapingbee") or {}).get("http_status") == 200
        and (r.get("scrapingbee") or {})["hide_true"] > r["db"]["inactive"]
    )
    live_fewer_hidden = _mismatch(
        lambda r: isinstance((r.get("scrapingbee") or {}).get("hide_true"), int)
        and (r.get("scrapingbee") or {}).get("http_status") == 200
        and (r.get("scrapingbee") or {})["hide_true"] < r["db"]["inactive"]
    )
    live_has_mod = sum(
        1 for r in rows if (r.get("scrapingbee") or {}).get("page_modified_found")
    )
    s3_zero_products = sum(
        1
        for r in rows
        if (r.get("s3") or {}).get("status") == ARCHIVE_HIT
        and (r.get("s3") or {}).get("total") == 0
    )
    live_zero_products = sum(
        1
        for r in rows
        if (r.get("scrapingbee") or {}).get("http_status") == 200
        and (r.get("scrapingbee") or {}).get("total") == 0
    )

    return {
        "n": n,
        "s3_hits": s3_hits,
        "s3_miss": s3_miss,
        "s3_error": s3_err,
        "sb_http_200": sb_ok,
        "sb_errors": sb_err,
        "mismatch_db_inactive_vs_s3_hide": db_vs_s3,
        "mismatch_db_inactive_vs_live_hide": db_vs_live,
        "mismatch_s3_hide_vs_live_hide": s3_vs_live,
        "live_more_hidden_than_db": live_more_hidden,
        "live_fewer_hidden_than_db": live_fewer_hidden,
        "live_has_page_modified_signal": live_has_mod,
        "s3_hit_but_zero_productLookup": s3_zero_products,
        "live_200_but_zero_productLookup": live_zero_products,
    }


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--limit", type=int, default=DEFAULT_LIMIT)
    ap.add_argument("--seed", type=int, default=DEFAULT_SEED)
    ap.add_argument("--concurrency", type=int, default=4)
    ap.add_argument("--status-code", type=int, default=200)
    ap.add_argument(
        "--include-non-active",
        action="store_true",
        help="Do not restrict to Active page_status (default: Active/NULL only).",
    )
    ap.add_argument(
        "--out-json",
        type=Path,
        default=REPO_ROOT / "tmp" / "hidden_listings_compare_50.json",
    )
    ap.add_argument(
        "--out-csv",
        type=Path,
        default=REPO_ROOT / "tmp" / "hidden_listings_compare_50.csv",
    )
    args = ap.parse_args()

    print(
        f"[sample] limit={args.limit} seed={args.seed} status={args.status_code} "
        f"active_only={not args.include_non_active}",
        flush=True,
    )
    pages = sample_pages(
        limit=args.limit,
        seed=args.seed,
        status_code=args.status_code,
        active_only=not args.include_non_active,
    )
    print(f"[sample] picked {len(pages)} pages", flush=True)
    if not pages:
        print("No matching pages found.", file=sys.stderr)
        return 1

    rows = asyncio.run(enrich_rows(pages, concurrency=args.concurrency))
    summary = summarize(rows)
    payload = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "seed": args.seed,
        "limit": args.limit,
        "filters": {
            "status_code": args.status_code,
            "active_only": not args.include_non_active,
            "hidden_listings": "yes",
        },
        "notes": {
            "s3_last_modified": "S3 object LastModified = archive time, not live page update",
            "db_created_at": "page_ai_extracts.created_at = catalogue time",
            "scrapingbee_page_updated": (
                "ScrapingBee responses usually have no clean page-updated timestamp; "
                "we scan meta/JSON-LD and report when found"
            ),
        },
        "summary": summary,
        "rows": rows,
    }

    args.out_json.parent.mkdir(parents=True, exist_ok=True)
    args.out_csv.parent.mkdir(parents=True, exist_ok=True)
    args.out_json.write_text(json.dumps(payload, indent=2, default=str), encoding="utf-8")

    flat = [_flatten_for_csv(r) for r in rows]
    with args.out_csv.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(flat[0].keys()))
        w.writeheader()
        w.writerows(flat)

    print(json.dumps(summary, indent=2), flush=True)
    print(f"[wrote] {args.out_json}", flush=True)
    print(f"[wrote] {args.out_csv}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
