"""Apply live productLookup state onto SEM extracts (`listings[].hidden`).

Consumes the JSON produced by ``scripts/scan_product_lookup_live.py``, which
carries only what the page's own HTML says — products and their `hideProduct`
flags. Nothing in that file is database-specific, so the same file can be
applied to staging and production; the comparison against stored extracts
happens here, per environment.

Each URL lands in exactly one verdict:

    clean            HTML and DB item_ids match -> `hidden` is (re)written
    missing_in_db    HTML has products the extract doesn't -> skipped
    extra_in_db      extract has products the HTML doesn't -> skipped
    variant_redirect fetch landed on a different URL (A/B variant) -> skipped
    no_payload       no productLookup in the HTML -> skipped, extract untouched
    fetch_error      non-200 / empty body during the scan -> skipped
    no_extract       URL has no page_ai_extracts row -> skipped

Only `clean` URLs are written. Everything else is reported back so the caller
can re-catalogue those pages separately.
"""
from __future__ import annotations

import json
import logging
from datetime import datetime
from pathlib import Path
from typing import Any

from sqlalchemy import text

from app.models.db import get_session
from app.utils.canonical import normalize_url

logger = logging.getLogger(__name__)

# Batch size for the UPDATE loop, matching backfill_item_ids_from_excel.py.
_UPDATE_CHUNK = 400
_SELECT_CHUNK = 200

# Verdicts that mean "the page drifted from what we catalogued".
_RECATALOGUE_VERDICTS = ("missing_in_db", "extra_in_db")


def _safe_key(url: str) -> str:
    try:
        return normalize_url(url)
    except Exception:  # noqa: BLE001
        return (url or "").strip()


def _extract_item_ids(data: dict) -> set[str]:
    """item_ids present on an extract, across listings and other_promotions."""
    ids: set[str] = set()
    for key in ("listings", "other_promotions"):
        for row in data.get(key) or []:
            if not isinstance(row, dict):
                continue
            iid = (row.get("item_id") or "").strip()
            if iid:
                ids.add(iid)
    return ids


def _load_latest_extract_index() -> dict[str, dict[str, Any]]:
    """normalized url -> latest extract metadata (id, page_id, url, created_at).

    Deliberately does NOT select `data`: pulling every extract blob would move
    tens of MB over the VPN when a scan file may only cover a hundred URLs. The
    blobs are fetched afterwards for matched ids only.

    One row per page_id (the newest), then keyed by URL. If two page_ids share a
    URL the newer extract wins, which mirrors how the SEM list resolves a page.
    """
    sql = text(
        """
        SELECT id, page_id, url, created_at
        FROM (
            SELECT id, page_id, url, created_at,
                   ROW_NUMBER() OVER (
                       PARTITION BY page_id ORDER BY created_at DESC, id DESC
                   ) AS rn
            FROM page_ai_extracts
        ) t
        WHERE rn = 1
        """
    )
    index: dict[str, dict[str, Any]] = {}
    with get_session() as session:
        for row in session.execute(sql).mappings():
            key = _safe_key(row["url"] or "")
            if not key:
                continue
            current = index.get(key)
            if current is not None and (current["created_at"] or "") >= (row["created_at"] or ""):
                continue
            index[key] = {
                "id": row["id"],
                "page_id": row["page_id"],
                "url": row["url"],
                "created_at": row["created_at"],
            }
    return index


def _load_extract_data(extract_ids: list[int]) -> dict[int, dict]:
    """Fetch `data` blobs for the given extract ids, chunked."""
    out: dict[int, dict] = {}
    if not extract_ids:
        return out
    with get_session() as session:
        for i in range(0, len(extract_ids), _SELECT_CHUNK):
            batch = extract_ids[i : i + _SELECT_CHUNK]
            placeholders = ", ".join(f":id{j}" for j in range(len(batch)))
            params = {f"id{j}": v for j, v in enumerate(batch)}
            rows = session.execute(
                text(f"SELECT id, data FROM page_ai_extracts WHERE id IN ({placeholders})"),
                params,
            ).mappings()
            for row in rows:
                data = row["data"]
                if isinstance(data, str):
                    try:
                        data = json.loads(data)
                    except Exception:  # noqa: BLE001
                        continue
                if isinstance(data, dict):
                    out[row["id"]] = data
    return out


def _precheck(page: dict[str, Any], has_extract: bool) -> tuple[str, dict[str, Any]] | None:
    """Verdicts decidable without loading the extract blob. None = keep going."""
    detail: dict[str, Any] = {}

    if page.get("error") or (page.get("http_status") not in (200, None)):
        detail["reason"] = page.get("error") or f"HTTP {page.get('http_status')}"
        return "fetch_error", detail

    # A live fetch can land on an A/B variant (e.g. ...-v1/?ecom_experiment=...)
    # whose product set differs from the canonical page. Treating that as drift
    # would queue re-catalogues for pages that never changed.
    resolved = (page.get("resolved_url") or "").strip()
    if resolved and _safe_key(resolved) != _safe_key(page.get("url") or ""):
        detail["resolved_url"] = resolved
        return "variant_redirect", detail

    if not page.get("payload_found"):
        return "no_payload", detail

    if not has_extract:
        return "no_extract", detail

    return None


def _compare_ids(page: dict[str, Any], data: dict) -> tuple[str, dict[str, Any]]:
    """Compare HTML product ids against the extract's item_ids."""
    html_ids = {
        (p.get("item_id") or "").strip()
        for p in page.get("products") or []
        if (p.get("item_id") or "").strip()
    }
    db_ids = _extract_item_ids(data)

    missing_in_db = sorted(html_ids - db_ids)
    extra_in_db = sorted(db_ids - html_ids)
    if not missing_in_db and not extra_in_db:
        return "clean", {}

    detail = {
        "missing_in_db": missing_in_db,
        "extra_in_db": extra_in_db,
        "html_products": len(html_ids),
        "db_products": len(db_ids),
    }
    return ("missing_in_db" if missing_in_db else "extra_in_db"), detail


def _apply_hidden(data: dict, hidden_ids: set[str]) -> tuple[dict, int]:
    """Return (new_data, changed_row_count) with `hidden` rewritten from HTML."""
    new_data = dict(data)
    changed = 0
    for key in ("listings", "other_promotions"):
        rows = new_data.get(key)
        if not isinstance(rows, list):
            continue
        new_rows = []
        for row in rows:
            if not isinstance(row, dict):
                new_rows.append(row)
                continue
            new_row = dict(row)
            iid = (new_row.get("item_id") or "").strip()
            want = bool(iid and iid in hidden_ids)
            if new_row.get("hidden") != want:
                changed += 1
            new_row["hidden"] = want
            new_rows.append(new_row)
        new_data[key] = new_rows
    return new_data, changed


def apply_hidden_status(
    pages: list[dict[str, Any]],
    *,
    dry_run: bool = True,
    source: str = "live_scan",
) -> dict[str, Any]:
    """Compare scanned pages against stored extracts and optionally write.

    Only `clean` URLs are written; everything else is reported for manual
    re-cataloguing. Set ``dry_run=False`` to persist.
    """
    now = datetime.utcnow()
    index = _load_latest_extract_index()

    verdicts: dict[str, int] = {}
    needs_recatalogue: list[dict[str, Any]] = []
    variant_redirects: list[str] = []
    no_extract: list[str] = []
    fetch_errors: list[dict[str, Any]] = []
    candidates: list[tuple[dict[str, Any], dict[str, Any]]] = []  # (page, extract meta)

    for page in pages:
        url = (page.get("url") or "").strip()
        if not url:
            continue
        extract = index.get(_safe_key(url))
        early = _precheck(page, extract is not None)
        if early is not None:
            verdict, detail = early
            verdicts[verdict] = verdicts.get(verdict, 0) + 1
            if verdict == "variant_redirect":
                variant_redirects.append(url)
            elif verdict == "no_extract":
                no_extract.append(url)
            elif verdict == "fetch_error":
                fetch_errors.append({"url": url, "reason": detail.get("reason")})
            continue
        candidates.append((page, extract))  # type: ignore[arg-type]

    blobs = _load_extract_data([e["id"] for _p, e in candidates])

    pending: list[tuple[int, dict]] = []  # (extract_id, new_data)
    listings_changed = 0
    extracts_changed = 0

    for page, extract in candidates:
        data = blobs.get(extract["id"])
        if data is None:
            verdicts["no_extract"] = verdicts.get("no_extract", 0) + 1
            no_extract.append(page.get("url") or "")
            continue

        verdict, detail = _compare_ids(page, data)
        verdicts[verdict] = verdicts.get(verdict, 0) + 1
        if verdict in _RECATALOGUE_VERDICTS:
            needs_recatalogue.append({"url": page.get("url"), "verdict": verdict, **detail})
            continue

        hidden_ids = {
            (p.get("item_id") or "").strip()
            for p in page.get("products") or []
            if p.get("hidden") and (p.get("item_id") or "").strip()
        }
        new_data, changed = _apply_hidden(data, hidden_ids)
        if changed:
            extracts_changed += 1
            listings_changed += changed
            pending.append((extract["id"], new_data))

    result: dict[str, Any] = {
        "dry_run": dry_run,
        "source": source,
        "checked_at": now.isoformat() + "Z",
        "pages_in_file": len(pages),
        "verdicts": verdicts,
        "extracts_to_update": extracts_changed,
        "extracts_updated": 0,
        "listings_flag_changes": listings_changed,
        "needs_recatalogue_count": len(needs_recatalogue),
        "needs_recatalogue_urls": [r["url"] for r in needs_recatalogue],
        "needs_recatalogue_detail": needs_recatalogue[:50],
        "variant_redirect_urls": variant_redirects,
        "fetch_error_urls": fetch_errors,
        "no_extract_sample": no_extract[:50],
    }

    if dry_run or not pending:
        return result

    written = 0
    with get_session() as session:
        for i in range(0, len(pending), _UPDATE_CHUNK):
            batch = pending[i : i + _UPDATE_CHUNK]
            for extract_id, new_data in batch:
                session.execute(
                    text("UPDATE page_ai_extracts SET data = :data WHERE id = :id"),
                    {"data": json.dumps(new_data), "id": extract_id},
                )
            session.commit()
            written += len(batch)
            logger.info("[hidden-status] updated %s/%s extracts", written, len(pending))

    result["extracts_updated"] = written
    return result


def apply_hidden_status_file(
    path: str | Path,
    *,
    dry_run: bool = True,
) -> dict[str, Any]:
    """Load a scan JSON produced by scan_product_lookup_live.py and apply it."""
    p = Path(path)
    blob = json.loads(p.read_text(encoding="utf-8"))
    if isinstance(blob, list):
        pages = blob
        source = "live_scan"
    else:
        pages = blob.get("pages") or []
        source = blob.get("source") or "live_scan"
    if not isinstance(pages, list):
        raise ValueError("Expected a list of pages (or {'pages': [...]}) in the JSON file.")
    result = apply_hidden_status(pages, dry_run=dry_run, source=source)
    result["file"] = p.name
    return result
