from datetime import date, datetime
from typing import Optional, Any
import csv
import io
import json
import threading
import time

from fastapi import APIRouter, BackgroundTasks, Query
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel
from sqlalchemy import func, select, and_, or_
import sqlalchemy as sa

from app.models.db import get_session
from app.models.tables import ContentPage, ContentPageExtract, ContentListing
from app.utils.canonical import normalize_url, page_id_from_canonical

router = APIRouter(prefix="/content-v1-api")


# ───────────────────────────────────────────────────────────────────────────
# Airtable sync (one-off ingest into content_pages)
# ───────────────────────────────────────────────────────────────────────────

_AT_SYNC_STATE: dict = {"running": False, "result": None, "progress": None}
_AT_SYNC_LOCK = threading.Lock()


def _set_progress(stage: str, processed: int = 0, total: int = 0, **extra) -> None:
    """Update the live progress field that /admin/sync-airtable/status reads."""
    pct = (processed / total * 100) if total else 0
    _AT_SYNC_STATE["progress"] = {
        "stage": stage,
        "processed": processed,
        "total": total,
        "percent": round(pct, 1),
        "updated_at": time.time(),
        **extra,
    }


@router.get("/admin/airtable-field-sample")
def content_airtable_field_sample():
    """Diagnostic: dump field names present in the Content/SEO Airtable table."""
    from app.services.content_airtable import content_airtable_service  # noqa: PLC0415
    if content_airtable_service is None:
        return JSONResponse(status_code=500, content={"error": "Content Airtable service not configured (AIRTABLE_PAT + AIRTABLE_SEO_TABLE_ID required)"})
    try:
        return content_airtable_service.sample_field_names(max_records=5)
    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e)})


def _airtable_cache_path():
    from pathlib import Path  # noqa: PLC0415
    p = Path(__file__).resolve().parents[2] / "data" / "cache"
    p.mkdir(parents=True, exist_ok=True)
    return p / "content_airtable_records.json"


def _load_airtable_cache(max_age_seconds: int):
    """Return cached records if fresh, else None."""
    import os  # noqa: PLC0415
    path = _airtable_cache_path()
    if not path.exists():
        return None
    age = time.time() - os.path.getmtime(path)
    if age > max_age_seconds:
        return None
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return None


def _save_airtable_cache(records: list) -> None:
    path = _airtable_cache_path()
    try:
        with open(path, "w", encoding="utf-8") as f:
            json.dump(records, f, ensure_ascii=False)
        print(f"[content_airtable_sync] cached {len(records)} records to {path}")
    except Exception as e:
        print(f"[content_airtable_sync] cache write failed: {e}")


def _run_content_airtable_sync(fix: bool, force_refetch: bool = False, cache_max_age_seconds: int = 24 * 3600) -> dict:
    """Background job — pull records from the Content Airtable and upsert into
    `content_pages`. dry_run when fix=False (counts only, no DB writes).

    Re-uses the previous Airtable fetch from disk cache if it's <24h old. Pass
    force_refetch=True to bypass the cache.

    Returns the result dict (also stored in ``_AT_SYNC_STATE`` for the HTTP
    status endpoint). Importable by the daily-task orchestrator.
    """
    from app.services.content_airtable import content_airtable_service  # noqa: PLC0415
    _AT_SYNC_STATE["running"] = True
    _AT_SYNC_STATE["result"] = None
    _set_progress("starting")
    print(f"[content_airtable_sync] start fix={fix} force_refetch={force_refetch}")
    started_at = time.time()
    try:
        records = None if force_refetch else _load_airtable_cache(cache_max_age_seconds)
        if records is not None:
            print(f"[content_airtable_sync] using cached fetch ({len(records)} records)")
            _set_progress("using_cache", processed=len(records), total=len(records))
        else:
            if content_airtable_service is None:
                raise RuntimeError("ContentAirtableService not configured")
            _set_progress("fetching_airtable")
            records = content_airtable_service.fetch_all_records()
            print(f"[content_airtable_sync] fetched {len(records)} Airtable records")
            _set_progress("fetched_airtable", processed=len(records), total=len(records))
            _save_airtable_cache(records)

        considered = 0
        inserted = 0
        updated = 0
        skipped_unchanged = 0
        update_errors = 0
        skipped_no_url = 0
        skipped_excluded = 0
        BATCH_INSERT = 500
        # Rows per CASE WHEN UPDATE statement. Each chunk = 1 wire round-trip.
        UPDATE_CHUNK = 500
        TRACKED_COLS = ("airtable_id", "vertical", "primary_category", "channel", "team", "page_type")

        with get_session() as session:
            from app.services.exclusions import fields_match_exclusion, load_rules  # noqa: PLC0415

            exclusion_rules = load_rules(session)
            # 1) Pre-load existing rows WITH their current field values so we
            #    can skip rows whose metadata already matches Airtable. Earlier
            #    syncs already wrote most of these, so almost everything will
            #    be skipped on re-runs.
            print("[content_airtable_sync] preloading content_pages snapshot…")
            _set_progress("preloading_url_index")
            # catalogued + status_code are read alongside the tracked metadata
            # cols (but handled separately from the metadata diff): we use them
            # to decide whether Airtable's crawl status may seed status_code.
            select_cols = "id, url, catalogued, status_code, " + ", ".join(TRACKED_COLS)
            existing_rows = session.execute(sa.text(f"SELECT {select_cols} FROM content_pages")).fetchall()
            url_to_row: dict[str, dict] = {}
            for row in existing_rows:
                u = row[1]
                if not u:
                    continue
                snapshot = {
                    "id": row[0],
                    "_catalogued": row[2],
                    "_status_code": row[3],
                    **{col: row[i + 4] for i, col in enumerate(TRACKED_COLS)},
                }
                url_to_row[u] = snapshot
                if u.endswith("/"):
                    url_to_row[u.rstrip("/")] = snapshot
                else:
                    url_to_row[u + "/"] = snapshot
            print(f"[content_airtable_sync] loaded {len(existing_rows)} existing rows")
            print(
                f"[content_airtable_sync] exclusion rules loaded: {len(exclusion_rules)} "
                "(new matching URLs will not be inserted)"
            )

            insert_buffer: list[dict] = []
            # Per (column-set) bucket: each entry = {"id": int, "<col>": value, ...}
            update_buckets: dict[tuple, list[dict]] = {}

            def _flush_inserts():
                nonlocal inserted
                if not insert_buffer:
                    return
                if fix:
                    try:
                        session.execute(sa.insert(ContentPage), insert_buffer)
                        session.commit()
                    except Exception as e:
                        print(f"[content_airtable_sync] insert batch failed ({len(insert_buffer)} rows): {e}")
                        session.rollback()
                        insert_buffer.clear()
                        return
                inserted += len(insert_buffer)
                insert_buffer.clear()

            def _flush_updates():
                """One CASE WHEN UPDATE per chunk = N rows in a single statement."""
                nonlocal updated, update_errors
                for change_cols, rows in list(update_buckets.items()):
                    if not rows:
                        continue
                    for i in range(0, len(rows), UPDATE_CHUNK):
                        chunk = rows[i:i + UPDATE_CHUNK]
                        if not fix:
                            updated += len(chunk)
                            continue
                        # Build the CASE WHEN statement
                        set_clauses = []
                        params: dict[str, Any] = {}
                        for col in change_cols:
                            cases = []
                            for j, r in enumerate(chunk):
                                cases.append(f"WHEN :id_{j} THEN :{col}_{j}")
                                params[f"{col}_{j}"] = r[col]
                            set_clauses.append(f"{col} = CASE id " + " ".join(cases) + f" ELSE {col} END")
                        in_placeholders: list[str] = []
                        for j, r in enumerate(chunk):
                            params[f"id_{j}"] = r["id"]
                            in_placeholders.append(f":id_{j}")
                        sql = (
                            "UPDATE content_pages SET "
                            + ", ".join(set_clauses)
                            + f" WHERE id IN ({','.join(in_placeholders)})"
                        )
                        try:
                            session.execute(sa.text(sql), params)
                            session.commit()
                            updated += len(chunk)
                        except Exception as e:
                            update_errors += len(chunk)
                            print(f"[content_airtable_sync] update batch failed ({len(chunk)} rows, cols={change_cols}): {type(e).__name__}: {str(e)[:200]}")
                            session.rollback()
                update_buckets.clear()

            total_records = len(records)
            _set_progress("upserting", processed=0, total=total_records)
            for rec_idx, rec in enumerate(records):
                if rec_idx % 200 == 0:
                    _set_progress(
                        "upserting",
                        processed=rec_idx, total=total_records,
                        inserts_committed=inserted,
                        updates_committed=updated,
                        skipped_unchanged=skipped_unchanged,
                        update_errors=update_errors,
                    )
                raw_url = rec.get("landing_page")
                if not raw_url or not isinstance(raw_url, str) or not raw_url.strip():
                    skipped_no_url += 1
                    continue
                considered += 1
                norm = normalize_url(raw_url.strip())
                if not norm:
                    skipped_no_url += 1
                    continue

                metadata = {
                    "airtable_id": rec.get("airtable_record_id"),
                    "vertical": rec.get("vertical"),
                    "primary_category": rec.get("primary_category"),
                    "channel": rec.get("channel"),
                    "team": rec.get("team"),
                    "page_type": rec.get("page_type"),
                }

                existing = (
                    url_to_row.get(norm)
                    or url_to_row.get(norm.rstrip("/"))
                    or url_to_row.get(norm.rstrip("/") + "/")
                )

                if existing is not None:
                    # Compute the diff vs current DB values — only update fields
                    # whose value differs. Skip the row entirely if nothing changed.
                    diff: dict[str, Any] = {}
                    for k, new_v in metadata.items():
                        if new_v is None:
                            continue
                        if existing.get(k) != new_v:
                            diff[k] = new_v
                    # Seed status_code from Airtable's crawl column ONLY while we
                    # haven't catalogued the page ourselves. Once catalogued,
                    # the live runtime status (set by _persist_page_http_status
                    # during extraction) is authoritative and must not be
                    # clobbered by Airtable's potentially-staler crawl.
                    # Never revive a dead/redirect status (e.g. retired ?check=b → 410).
                    from app.services.exclusions import is_dead_status  # noqa: PLC0415

                    at_status = rec.get("status_code")
                    if (
                        at_status
                        and (existing.get("_catalogued") or 0) == 0
                        and existing.get("_status_code") != at_status
                        and not is_dead_status(existing.get("_status_code"))
                    ):
                        diff["status_code"] = at_status
                    if not diff:
                        skipped_unchanged += 1
                        continue
                    key = tuple(sorted(diff.keys()))
                    update_buckets.setdefault(key, []).append({"id": existing["id"], **diff})
                    # Flush when any bucket is full or total pending hits a big threshold
                    if sum(len(v) for v in update_buckets.values()) >= UPDATE_CHUNK * 4:
                        _flush_updates()
                else:
                    # Do not add Inventory Exclusion-rule matches (or auto
                    # dead/redirect status) as new content_pages rows — daily
                    # C1 would otherwise pick them up as catalogued=0.
                    at_status = rec.get("status_code")
                    if fields_match_exclusion(
                        url=norm,
                        page_type=metadata.get("page_type"),
                        vertical=metadata.get("vertical"),
                        primary_category=metadata.get("primary_category"),
                        status_code=at_status if isinstance(at_status, int) else None,
                        rules=exclusion_rules,
                    ):
                        skipped_excluded += 1
                        continue
                    new_id = page_id_from_canonical(norm)
                    insert_buffer.append({
                        "page_id": new_id,
                        "url": norm,
                        "canonical_url": norm,
                        "status_code": (rec.get("status_code") or 0),
                        "catalogued": 0,
                        "first_seen": date.today(),
                        "last_seen": date.today(),
                        "fpo_count": 0,
                        "product_card_count": 0,
                        "carousel_card_count": 0,
                        "has_promotions": False,
                        **{k: v for k, v in metadata.items() if v is not None},
                    })
                    # Add a placeholder snapshot so a duplicate Airtable record
                    # in this batch doesn't try to insert again.
                    url_to_row[norm] = {"id": -1, **{c: None for c in TRACKED_COLS}}
                    if len(insert_buffer) >= BATCH_INSERT:
                        _flush_inserts()

            _set_progress("flushing", processed=total_records, total=total_records,
                          inserts_committed=inserted, updates_committed=updated,
                          skipped_unchanged=skipped_unchanged, update_errors=update_errors)
            _flush_inserts()
            _flush_updates()
            _set_progress("done", processed=total_records, total=total_records,
                          inserts_committed=inserted, updates_committed=updated,
                          skipped_unchanged=skipped_unchanged, update_errors=update_errors)

        duration = round(time.time() - started_at, 1)
        result = {
            "status": "applied" if fix else "dry_run",
            "airtable_records": len(records),
            "considered": considered,
            "skipped_no_url": skipped_no_url,
            "skipped_excluded": skipped_excluded,
            "skipped_unchanged": skipped_unchanged,
            "rows_inserted": inserted,
            "rows_updated": updated,
            "rows_failed": update_errors,
            "duration_seconds": duration,
        }
        print(f"[content_airtable_sync] done: {result}")
        _AT_SYNC_STATE["result"] = result
        return result
    except Exception as e:
        print(f"[content_airtable_sync] ERROR: {e}")
        result = {"status": "error", "error": str(e)}
        _AT_SYNC_STATE["result"] = result
        return result
    finally:
        _AT_SYNC_STATE["running"] = False


@router.post("/admin/sync-airtable")
def content_airtable_sync(
    background_tasks: BackgroundTasks,
    fix: bool = Query(False, description="False=dry-run (no DB writes). True=apply."),
    force_refetch: bool = Query(False, description="Bypass on-disk Airtable cache and re-fetch from the API"),
):
    """
    One-off ingest: pull all rows from the Content/SEO Airtable table and
    upsert into `content_pages`. Returns immediately; poll /admin/sync-airtable/status.

    Re-uses the previous Airtable fetch (cached to data/cache/) if it is less
    than 24 hours old. Pass force_refetch=true to force a fresh fetch.
    """
    if _AT_SYNC_STATE.get("running"):
        return {"status": "already_running"}
    background_tasks.add_task(_run_content_airtable_sync, fix, force_refetch)
    return {
        "status": "triggered",
        "mode": "fix" if fix else "dry_run",
        "using_cache": (not force_refetch) and _airtable_cache_path().exists(),
    }


@router.delete("/admin/sync-airtable/cache")
def clear_airtable_cache():
    """Manually clear the on-disk Airtable fetch cache."""
    path = _airtable_cache_path()
    if path.exists():
        path.unlink()
        return {"status": "cleared", "path": str(path)}
    return {"status": "no_cache"}


@router.get("/admin/sync-airtable/status")
def content_airtable_sync_status():
    return {
        "running": _AT_SYNC_STATE.get("running", False),
        "result": _AT_SYNC_STATE.get("result"),
        "progress": _AT_SYNC_STATE.get("progress"),
    }


def _parse_extract_json_blob(raw) -> dict:
    """content_page_extracts.data may be dict or JSON string."""
    if raw is None:
        return {}
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, str):
        try:
            return json.loads(raw)
        except Exception:
            return {}
    return {}


def _normalize_search_filter(search: Optional[str]) -> Optional[str]:
    """Normalize pasted URLs so search matches canonical `content_pages.url` values."""
    if not search:
        return None
    s = search.strip()
    if not s:
        return None
    low = s.lower()
    if low.startswith("http://") or low.startswith("https://"):
        return normalize_url(s)
    if low.startswith("www."):
        return normalize_url(f"https://{s}")
    return s


def _parse_csv_values(raw: Optional[str]) -> list[str]:
    """Parse comma-separated query values into non-empty trimmed tokens."""
    if not raw:
        return []
    return [v.strip() for v in raw.split(",") if v and v.strip()]


def _apply_region_filter(base_query, region: str):
    """
    Region filter based on URL path segments.
    - us: pages with no recognised locale prefix (the default — everything else is US)
    - uk/ca/au: pages whose URL contains /uk/ /ca/ /au/ respectively
    - all: no region filter
    """
    region_norm = (region or "us").strip().lower()
    if region_norm == "all":
        return base_query
    if region_norm in ("uk", "ca", "au"):
        return base_query.where(ContentPage.url.ilike(f"%/{region_norm}/%"))
    # Default US view: exclude any URL with a recognised locale prefix.
    return base_query.where(
        ~ContentPage.url.ilike("%/uk/%"),
        ~ContentPage.url.ilike("%/ca/%"),
        ~ContentPage.url.ilike("%/au/%"),
    )


def _latest_extract_sq():
    """Latest content_page_extracts.id per page (canonical snapshot for listings + filters).

    We intentionally key off the raw extract row, not max(listing.extract_id):
    a newer extract can legitimately persist zero `content_listings` rows (e.g. empty
    model output). In that case max(listing.extract_id) would incorrectly point at an
    older extract and make the dashboard disagree with `/pages/{page_id}`.
    """
    return (
        select(
            ContentPageExtract.page_id.label("page_id"),
            func.max(ContentPageExtract.id).label("latest_extract_id"),
        )
        .group_by(ContentPageExtract.page_id)
        .subquery()
    )


def _latest_extract_has_promoted_listing_exists():
    """True if the latest extract for this page has at least one card with has_promotion."""
    latest_extract_sq = _latest_extract_sq()
    q = (
        select(sa.literal(1))
        .select_from(ContentListing)
        .join(
            latest_extract_sq,
            and_(
                ContentListing.page_id == latest_extract_sq.c.page_id,
                ContentListing.extract_id == latest_extract_sq.c.latest_extract_id,
            ),
        )
        .where(ContentListing.page_id == ContentPage.page_id)
        .where(ContentListing.has_promotion == True)  # noqa: E712
    )
    return q.exists()


def _latest_extract_has_lto_listing_exists():
    """True if the latest extract for this page has at least one card with is_lto."""
    latest_extract_sq = _latest_extract_sq()
    q = (
        select(sa.literal(1))
        .select_from(ContentListing)
        .join(
            latest_extract_sq,
            and_(
                ContentListing.page_id == latest_extract_sq.c.page_id,
                ContentListing.extract_id == latest_extract_sq.c.latest_extract_id,
            ),
        )
        .where(ContentListing.page_id == ContentPage.page_id)
        .where(ContentListing.is_lto == True)  # noqa: E712
    )
    return q.exists()


def _latest_extract_has_card_type_exists(card_type: str):
    """True if latest extract for page has at least one listing row with card_type."""
    latest_extract_sq = _latest_extract_sq()
    q = (
        select(sa.literal(1))
        .select_from(ContentListing)
        .join(
            latest_extract_sq,
            and_(
                ContentListing.page_id == latest_extract_sq.c.page_id,
                ContentListing.extract_id == latest_extract_sq.c.latest_extract_id,
            ),
        )
        .where(ContentListing.page_id == ContentPage.page_id)
        .where(ContentListing.card_type == card_type)
    )
    return q.exists()


def _apply_component_filters(base_query, raw_filters: Optional[str]):
    """
    Apply checkbox component filter tokens.

    The frontend renders four checkboxes (all ticked by default) and sends the
    list of CHECKED tokens — meaning "include pages that have this component".
    Any KNOWN component not present in the sent list is treated as "excluded":
    pages where the latest extract has that component are filtered out.

    Recognised tokens (and their corresponding card_types):
      - has_fpo             → fpo
      - has_credit_card_fpo → credit_card_fpo
      - has_product_card    → product_card
      - has_cta_builder     → cta_builder

    Special tokens:
      - no_fpo (legacy)     → always exclude pages with fpo
    """
    KNOWN_COMPONENTS = {
        "has_fpo": "fpo",
        "has_credit_card_fpo": "credit_card_fpo",
        "has_product_card": "product_card",
        "has_cta_builder": "cta_builder",
    }

    tokens = {t.strip().lower() for t in _parse_csv_values(raw_filters)}
    if raw_filters is None:
        # Caller didn't send the param at all — preserve existing behaviour (no filter).
        return base_query

    # Legacy explicit exclusion
    if "no_fpo" in tokens:
        base_query = base_query.where(~_latest_extract_has_card_type_exists("fpo"))

    # New semantic: anything KNOWN but NOT in the checked-set is excluded.
    for token, card_type in KNOWN_COMPONENTS.items():
        if token not in tokens:
            base_query = base_query.where(~_latest_extract_has_card_type_exists(card_type))
    return base_query


def _latest_listing_match_exists_condition(
    *,
    brand_name: Optional[str],
    card_type: Optional[str],
    is_monetised: Optional[bool],
    item_id: Optional[str] = None,
    require_listing_has_promotion: bool = False,
    require_listing_is_lto: bool = False,
):
    """
    Build an EXISTS condition that checks listing filters against the latest
    extract snapshot for each page_id.

    When require_listing_has_promotion is True, only rows with has_promotion=True match
    (so brand + “Promos: Yes” means a matching brand card that actually has a promo).
    When require_listing_is_lto is True, only rows with is_lto=True match.
    """
    latest_extract_sq = _latest_extract_sq()

    listing_exists_q = (
        select(sa.literal(1))
        .select_from(ContentListing)
        .join(
            latest_extract_sq,
            and_(
                ContentListing.page_id == latest_extract_sq.c.page_id,
                ContentListing.extract_id == latest_extract_sq.c.latest_extract_id,
            ),
        )
        .where(ContentListing.page_id == ContentPage.page_id)
    )

    if brand_name:
        listing_exists_q = listing_exists_q.where(ContentListing.brand_name.ilike(f"%{brand_name}%"))
    if item_id:
        listing_exists_q = listing_exists_q.where(ContentListing.item_id.ilike(f"%{item_id}%"))
    if card_type:
        listing_exists_q = listing_exists_q.where(ContentListing.card_type == card_type)
    if is_monetised is not None:
        listing_exists_q = listing_exists_q.where(ContentListing.is_monetised == is_monetised)
    if require_listing_has_promotion:
        listing_exists_q = listing_exists_q.where(ContentListing.has_promotion == True)  # noqa: E712
    if require_listing_is_lto:
        listing_exists_q = listing_exists_q.where(ContentListing.is_lto == True)  # noqa: E712

    return listing_exists_q.exists()


def _latest_extract_is_llm_template_exists(want: bool):
    """True when the latest raw extract for this page has is_llm_template == want."""
    latest_sq = (
        select(
            ContentPageExtract.page_id.label("page_id"),
            func.max(ContentPageExtract.id).label("latest_id"),
        )
        .group_by(ContentPageExtract.page_id)
        .subquery()
    )
    q = (
        select(sa.literal(1))
        .select_from(ContentPageExtract)
        .join(
            latest_sq,
            and_(
                ContentPageExtract.page_id == latest_sq.c.page_id,
                ContentPageExtract.id == latest_sq.c.latest_id,
            ),
        )
        .where(ContentPageExtract.page_id == ContentPage.page_id)
    )
    flag = ContentPageExtract.data["is_llm_template"]
    if want:
        return q.where(flag == True).exists()  # noqa: E712
    # Treat missing JSON key as non–LLM-template (legacy extracts).
    return q.where(or_(flag == False, flag.is_(None))).exists()  # noqa: E712


def _content_listing_row_nofollow_issue():
    """True when any link slot matches NofollowStatusTag on the content detail page:
    - internal + nofollow
    - external + nofollow is not strictly true (false or unknown / NULL)
    """
    def slot(type_col, nf_col):
        return or_(
            and_(type_col == "internal", nf_col == True),  # noqa: E712
            and_(
                type_col == "external",
                or_(nf_col == False, nf_col.is_(None)),  # noqa: E712
            ),
        )

    return or_(
        slot(ContentListing.image_link_type, ContentListing.image_link_nofollow),
        slot(ContentListing.button_link_type, ContentListing.button_link_nofollow),
        slot(ContentListing.name_link_type, ContentListing.name_link_nofollow),
    )


# ---------------------------------------------------------------------------
# On-demand cataloguing
# ---------------------------------------------------------------------------

class ContentCatalogueRequest(BaseModel):
    urls: list[str] = []
    force: bool = False
    airtable_id: Optional[str] = None
    page_status: Optional[str] = None
    vertical: Optional[str] = None
    primary_category: Optional[str] = None
    channel: Optional[str] = None
    team: Optional[str] = None
    brand: Optional[str] = None


@router.post("/catalogue/on-demand")
async def catalogue_on_demand(body: ContentCatalogueRequest):
    """
    Trigger content catalogue extraction for the given URLs.

    Processes each URL through the full pipeline: fetch HTML, screenshot,
    LLM extraction, save to content_pages / content_page_extracts / content_listings.

    - force=true re-catalogues even if the URL already exists.
    - Metadata fields (airtable_id, vertical, etc.) are written to content_pages
      without a live Airtable lookup.
    """
    from app.ai.process_content import process_content_url

    urls = [u.strip() for u in (body.urls or []) if isinstance(u, str) and u.strip()]
    if not urls:
        return {"error": "Provide at least one URL", "results": []}

    metadata = {
        k: v for k, v in {
            "airtable_id": body.airtable_id,
            "page_status": body.page_status,
            "vertical": body.vertical,
            "primary_category": body.primary_category,
            "channel": body.channel,
            "team": body.team,
            "brand": body.brand,
        }.items() if v is not None
    }

    results = []
    for u in urls:
        try:
            res = await process_content_url(u, skip_if_exists=not body.force, **metadata)
            results.append({"url": u, "ok": True, "result": res})
        except Exception as e:
            results.append({"url": u, "ok": False, "error": str(e)})

    return {
        "total": len(results),
        "success": sum(1 for r in results if r["ok"]),
        "failed": sum(1 for r in results if not r["ok"]),
        "results": results,
    }


# ---------------------------------------------------------------------------
# Pages
# ---------------------------------------------------------------------------

@router.get("/healthz")
def health():
    return {"status": "ok"}


def _nofollow_issue_counts_subqueries():
    """Latest `content_pages` row per page + per-page count of listing rows with a nofollow issue (latest extract)."""
    latest_pages_sq = (
        select(func.max(ContentPage.id).label("max_id"))
        .group_by(ContentPage.page_id)
        .subquery()
    )
    latest_extract_sq = _latest_extract_sq()
    issue_rows = (
        select(ContentListing.page_id, ContentListing.id)
        .join(
            latest_extract_sq,
            and_(
                ContentListing.page_id == latest_extract_sq.c.page_id,
                ContentListing.extract_id == latest_extract_sq.c.latest_extract_id,
            ),
        )
        .where(_content_listing_row_nofollow_issue())
        .subquery("issue_rows")
    )
    counts_sq = (
        select(
            issue_rows.c.page_id,
            func.count(issue_rows.c.id).label("affected_listing_count"),
        )
        .group_by(issue_rows.c.page_id)
        .subquery("counts")
    )
    return latest_pages_sq, counts_sq


def _nofollow_issue_pages_stmt(latest_pages_sq, counts_sq, *, limit: Optional[int], offset: int = 0):
    q = (
        select(ContentPage, counts_sq.c.affected_listing_count)
        .join(counts_sq, ContentPage.page_id == counts_sq.c.page_id)
        .where(ContentPage.id.in_(select(latest_pages_sq.c.max_id)))
        .order_by(ContentPage.last_seen.desc(), ContentPage.id.desc())
    )
    if limit is not None:
        q = q.limit(limit).offset(offset)
    return q


def _nofollow_issue_text(link_type: Optional[str], nofollow: Optional[bool]) -> str:
    if link_type == "internal" and nofollow:
        return "internal_has_nofollow"
    if link_type == "external" and nofollow is not True:
        return "external_missing_nofollow"
    return ""


def _humanize_nofollow_issue(issue_code: str) -> str:
    if issue_code == "internal_has_nofollow":
        return "Internal link has nofollow"
    if issue_code == "external_missing_nofollow":
        return "External link missing nofollow"
    return ""


@router.get("/utils/nofollow-issues")
def get_nofollow_issue_pages(
    limit: int = Query(200, ge=1, le=2000),
    offset: int = Query(0, ge=0),
):
    """
    List distinct catalogued pages whose *latest* extract has at least one listing row
    with a nofollow issue — same rules as the content detail NofollowStatusTag.
    """
    with get_session() as session:
        latest_pages_sq, counts_sq = _nofollow_issue_counts_subqueries()
        total = session.execute(select(func.count()).select_from(counts_sq)).scalar() or 0
        result_rows = session.execute(
            _nofollow_issue_pages_stmt(latest_pages_sq, counts_sq, limit=limit, offset=offset)
        ).all()

        return {
            "total": total,
            "limit": limit,
            "offset": offset,
            "pages": [
                {
                    "page_id": p.page_id,
                    "url": p.url,
                    "vertical": p.vertical,
                    "primary_category": p.primary_category,
                    "last_seen": p.last_seen.isoformat() if p.last_seen else None,
                    "affected_listing_count": int(cnt or 0),
                }
                for p, cnt in result_rows
            ],
        }


@router.get("/utils/nofollow-issues/export.csv")
def export_nofollow_issue_pages():
    """
    CSV of listing-level nofollow issues from latest extract per page.
    Removes page_id from export and includes product/card details plus issue slots.
    """
    with get_session() as session:
        latest_pages_sq = (
            select(func.max(ContentPage.id).label("max_id"))
            .group_by(ContentPage.page_id)
            .subquery()
        )
        latest_extract_sq = _latest_extract_sq()

        result_rows = session.execute(
            select(ContentPage, ContentListing)
            .join(latest_extract_sq, ContentPage.page_id == latest_extract_sq.c.page_id)
            .join(
                ContentListing,
                and_(
                    ContentListing.page_id == latest_extract_sq.c.page_id,
                    ContentListing.extract_id == latest_extract_sq.c.latest_extract_id,
                ),
            )
            .where(ContentPage.id.in_(select(latest_pages_sq.c.max_id)))
            .where(_content_listing_row_nofollow_issue())
            .order_by(ContentPage.last_seen.desc(), ContentPage.id.desc(), ContentListing.position.asc())
            .limit(200_000)
        ).all()

        output = io.StringIO()
        writer = csv.writer(output)
        writer.writerow(
            [
                "Page URL",
                "Category",
                "Vertical",
                "Last Seen",
                "Listing Section",
                "Carousel Rail",
                "Listing Position",
                "Card Type",
                "Brand",
                "Product",
                "Product ID",
                "Issue Summary",
                "Image Link Issue",
                "Button Link Issue",
                "Name Link Issue",
                "Image Link URL",
                "Button Link URL",
                "Name Link URL",
            ]
        )
        for p, listing in result_rows:
            image_issue_code = _nofollow_issue_text(listing.image_link_type, listing.image_link_nofollow)
            button_issue_code = _nofollow_issue_text(listing.button_link_type, listing.button_link_nofollow)
            name_issue_code = _nofollow_issue_text(listing.name_link_type, listing.name_link_nofollow)
            image_issue = _humanize_nofollow_issue(image_issue_code)
            button_issue = _humanize_nofollow_issue(button_issue_code)
            name_issue = _humanize_nofollow_issue(name_issue_code)
            issue_summary_parts = []
            if image_issue:
                issue_summary_parts.append(f"Image: {image_issue}")
            if button_issue:
                issue_summary_parts.append(f"Button: {button_issue}")
            if name_issue:
                issue_summary_parts.append(f"Name: {name_issue}")
            issue_slots = "; ".join(issue_summary_parts)
            writer.writerow(
                [
                    p.url,
                    p.primary_category or "",
                    p.vertical or "",
                    p.last_seen.isoformat() if p.last_seen else "",
                    (getattr(listing, "listing_section", None) or "main"),
                    listing.carousel_rail_index if getattr(listing, "carousel_rail_index", None) is not None else "",
                    listing.position if listing.position is not None else "",
                    listing.card_type or "",
                    listing.brand_name or "",
                    listing.product_name or "",
                    listing.item_id or "",
                    issue_slots,
                    image_issue,
                    button_issue,
                    name_issue,
                    listing.image_link_url or "",
                    listing.button_link_url or "",
                    listing.name_link_url or "",
                ]
            )

        csv_text = output.getvalue()
        csv_bytes = b"\xef\xbb\xbf" + csv_text.encode("utf-8")
        filename = f"nofollow_issues_{date.today().isoformat()}.csv"
        return StreamingResponse(
            iter([csv_bytes]),
            media_type="text/csv; charset=utf-8",
            headers={"Content-Disposition": f"attachment; filename={filename}"},
        )


@router.get("/facets")
def get_content_facets():
    """Return global filter options for content dashboard dropdowns."""
    with get_session() as session:
        latest_pages_sq = (
            select(func.max(ContentPage.id).label("max_id"))
            .group_by(ContentPage.page_id)
            .subquery()
        )
        latest_extract_sq = _latest_extract_sq()

        brand_rows = session.execute(
            select(ContentListing.brand_name)
            .join(
                latest_extract_sq,
                and_(
                    ContentListing.page_id == latest_extract_sq.c.page_id,
                    ContentListing.extract_id == latest_extract_sq.c.latest_extract_id,
                ),
            )
            .where(ContentListing.brand_name.is_not(None))
            .where(func.trim(ContentListing.brand_name) != "")
            .distinct()
            .order_by(ContentListing.brand_name.asc())
        ).all()

        category_rows = session.execute(
            select(ContentPage.primary_category)
            .where(ContentPage.id.in_(select(latest_pages_sq.c.max_id)))
            .where(ContentPage.primary_category.is_not(None))
            .where(func.trim(ContentPage.primary_category) != "")
            .distinct()
            .order_by(ContentPage.primary_category.asc())
        ).all()

        vertical_rows = session.execute(
            select(ContentPage.vertical)
            .where(ContentPage.id.in_(select(latest_pages_sq.c.max_id)))
            .where(ContentPage.vertical.is_not(None))
            .where(func.trim(ContentPage.vertical) != "")
            .distinct()
            .order_by(ContentPage.vertical.asc())
        ).all()

        return {
            "brands": [row[0] for row in brand_rows],
            "primary_categories": [row[0] for row in category_rows],
            "verticals": [row[0] for row in vertical_rows],
        }


@router.get("/pages")
def get_pages(
    region: str = Query(
        "us",
        description="Country/region scope by URL path: us=no locale prefix (default), uk/ca/au=only /uk//ca//au/ pages, all=no region filter",
    ),
    search: Optional[str] = Query(
        None,
        description="Filter by URL substring. Full URLs are normalized (trailing slash, etc.) to match stored canonical URLs.",
    ),
    brand_name: Optional[str] = Query(None, description="Filter pages where any listing matches this brand (partial match)"),
    vertical: Optional[str] = Query(None),
    primary_category: Optional[str] = Query(None, description="Single category or comma-separated categories"),
    card_type: Optional[str] = Query(None, description="Legacy single component filter"),
    component_filters: Optional[str] = Query(
        None,
        description="Comma-separated component filters: has_fpo,has_credit_card_fpo,has_product_card,has_cta_builder,no_fpo",
    ),
    product_id: Optional[str] = Query(
        None,
        description="Filter pages where any listing (latest extract) has item_id containing this substring",
    ),
    has_promotions: Optional[bool] = Query(None),
    has_lto: Optional[bool] = Query(
        None,
        description="Filter by Limited Time Offer cards on latest extract: yes = at least one is_lto, no = none",
    ),
    is_monetised: Optional[bool] = Query(None, description="Filter pages that have at least one monetised (FPO) card"),
    is_llm_template: Optional[bool] = Query(
        None,
        description="Page type: true = Best Listing V2 (from extract), false = not LLM template page",
    ),
    catalogued: Optional[int] = Query(None, description="0=pending, 1=done, 2=error"),
    limit: int = Query(50, ge=1, le=500),
    offset: int = Query(0, ge=0),
):
    """
    List content pages with optional filters.

    When `brand_name` is provided, only pages where at least one listing matches
    that brand are returned. The response includes matched listing summaries so
    the frontend can show which cards on each page matched.
    """
    with get_session() as session:
        product_id_norm = (product_id or "").strip() or None

        # Subquery: latest row id per page_id (prevents duplicates from re-runs)
        latest_sq = (
            select(func.max(ContentPage.id).label("max_id"))
            .group_by(ContentPage.page_id)
            .subquery()
        )

        base = select(ContentPage).where(ContentPage.id.in_(select(latest_sq.c.max_id)))

        search_norm = _normalize_search_filter(search)
        base = _apply_region_filter(base, region)
        base = _apply_component_filters(base, component_filters)
        if search_norm:
            base = base.where(ContentPage.url.ilike(f"%{search_norm}%"))
        if vertical:
            base = base.where(ContentPage.vertical == vertical)
        categories = _parse_csv_values(primary_category)
        if len(categories) == 1:
            base = base.where(ContentPage.primary_category == categories[0])
        elif len(categories) > 1:
            base = base.where(ContentPage.primary_category.in_(categories))
        if catalogued is not None:
            base = base.where(ContentPage.catalogued == catalogued)
        if is_llm_template is not None:
            base = base.where(_latest_extract_is_llm_template_exists(is_llm_template))

        # Promos: use latest-extract listing rows, not ContentPage.has_promotions alone.
        # Otherwise brand + "Promos: Yes" could return pages where another brand's card has the promo.
        if has_promotions is False:
            base = base.where(~_latest_extract_has_promoted_listing_exists())
        if has_lto is False:
            base = base.where(~_latest_extract_has_lto_listing_exists())

        # Listing filters should match only the latest extract per page and
        # must not duplicate pages in the result set.
        needs_listing_join = (
            bool(brand_name)
            or bool(card_type)
            or bool(product_id_norm)
            or is_monetised is not None
            or has_promotions is True
            or has_lto is True
        )
        if needs_listing_join:
            base = base.where(
                _latest_listing_match_exists_condition(
                    brand_name=brand_name,
                    card_type=card_type,
                    is_monetised=is_monetised,
                    item_id=product_id_norm,
                    require_listing_has_promotion=(has_promotions is True),
                    require_listing_is_lto=(has_lto is True),
                )
            )

        # Total count
        count_q = select(func.count()).select_from(base.subquery())
        total = session.execute(count_q).scalar() or 0

        # Paginated results
        pages = (
            session.execute(
                base.order_by(ContentPage.last_seen.desc(), ContentPage.id.desc())
                .limit(limit)
                .offset(offset)
            )
            .scalars()
            .all()
        )

        # For each page, fetch the latest extract's listings (for display)
        page_ids = [p.page_id for p in pages]
        listings_by_page: dict[str, list] = {pid: [] for pid in page_ids}
        is_llm_template_by_page: dict[str, bool] = {pid: False for pid in page_ids}

        if page_ids:
            latest_extract_sq = (
                select(
                    ContentPageExtract.page_id,
                    func.max(ContentPageExtract.id).label("latest_extract_id"),
                )
                .where(ContentPageExtract.page_id.in_(page_ids))
                .group_by(ContentPageExtract.page_id)
                .subquery()
            )
            listings_query = select(ContentListing).join(
                latest_extract_sq,
                and_(
                    ContentListing.page_id == latest_extract_sq.c.page_id,
                    ContentListing.extract_id == latest_extract_sq.c.latest_extract_id,
                ),
            )
            # When listing-level filters are active, return only matched listings
            # so the payload mirrors filter semantics (e.g. fpo vs credit_card_fpo).
            if brand_name:
                listings_query = listings_query.where(ContentListing.brand_name.ilike(f"%{brand_name}%"))
            if product_id_norm:
                listings_query = listings_query.where(ContentListing.item_id.ilike(f"%{product_id_norm}%"))
            if card_type:
                listings_query = listings_query.where(ContentListing.card_type == card_type)
            if is_monetised is not None:
                listings_query = listings_query.where(ContentListing.is_monetised == is_monetised)
            if has_promotions is True:
                listings_query = listings_query.where(ContentListing.has_promotion == True)  # noqa: E712
            if has_lto is True:
                listings_query = listings_query.where(ContentListing.is_lto == True)  # noqa: E712
            listings_rows = session.execute(
                listings_query.order_by(ContentListing.page_id, ContentListing.position)
            ).scalars().all()

            for listing in listings_rows:
                listings_by_page[listing.page_id].append(_listing_summary(listing))

            # Pull is_llm_template from the latest raw extract payload.
            latest_extracts_sq = (
                select(
                    ContentPageExtract.page_id.label("page_id"),
                    func.max(ContentPageExtract.id).label("latest_extract_id"),
                )
                .where(ContentPageExtract.page_id.in_(page_ids))
                .group_by(ContentPageExtract.page_id)
                .subquery()
            )
            latest_extract_rows = session.execute(
                select(ContentPageExtract).join(
                    latest_extracts_sq,
                    and_(
                        ContentPageExtract.page_id == latest_extracts_sq.c.page_id,
                        ContentPageExtract.id == latest_extracts_sq.c.latest_extract_id,
                    ),
                )
            ).scalars().all()
            for extract in latest_extract_rows:
                payload = extract.data
                if isinstance(payload, str):
                    try:
                        payload = json.loads(payload)
                    except Exception:
                        payload = {}
                if isinstance(payload, dict):
                    is_llm_template_by_page[extract.page_id] = bool(payload.get("is_llm_template", False))

        return {
            "total": total,
            "limit": limit,
            "offset": offset,
            "pages": [
                _page_row(
                    p,
                    listings_by_page.get(p.page_id, []),
                    is_llm_template=is_llm_template_by_page.get(p.page_id, False),
                )
                for p in pages
            ],
        }


@router.get("/pages/export.csv")
def export_pages(
    region: str = Query(
        "us",
        description="Country/region scope by URL path: us=no locale prefix (default), uk/ca/au=only /uk//ca//au/ pages, all=no region filter",
    ),
    search: Optional[str] = Query(None),
    brand_name: Optional[str] = Query(None),
    vertical: Optional[str] = Query(None),
    primary_category: Optional[str] = Query(None, description="Single category or comma-separated categories"),
    card_type: Optional[str] = Query(None),
    component_filters: Optional[str] = Query(
        None,
        description="Comma-separated component filters: has_fpo,has_credit_card_fpo,has_product_card,has_cta_builder,no_fpo",
    ),
    product_id: Optional[str] = Query(None),
    has_promotions: Optional[bool] = Query(None),
    has_lto: Optional[bool] = Query(None),
    is_monetised: Optional[bool] = Query(None),
    is_llm_template: Optional[bool] = Query(None),
    catalogued: Optional[int] = Query(None),
):
    """Export filtered content pages + their latest listings as CSV."""
    with get_session() as session:
        product_id_norm = (product_id or "").strip() or None

        base = select(ContentPage).distinct()

        search_norm = _normalize_search_filter(search)
        base = _apply_region_filter(base, region)
        base = _apply_component_filters(base, component_filters)
        if search_norm:
            base = base.where(ContentPage.url.ilike(f"%{search_norm}%"))
        if vertical:
            base = base.where(ContentPage.vertical == vertical)
        categories = _parse_csv_values(primary_category)
        if len(categories) == 1:
            base = base.where(ContentPage.primary_category == categories[0])
        elif len(categories) > 1:
            base = base.where(ContentPage.primary_category.in_(categories))
        if catalogued is not None:
            base = base.where(ContentPage.catalogued == catalogued)
        if is_llm_template is not None:
            base = base.where(_latest_extract_is_llm_template_exists(is_llm_template))

        if has_promotions is False:
            base = base.where(~_latest_extract_has_promoted_listing_exists())
        if has_lto is False:
            base = base.where(~_latest_extract_has_lto_listing_exists())

        export_needs_listing = (
            bool(brand_name)
            or bool(card_type)
            or bool(product_id_norm)
            or is_monetised is not None
            or has_promotions is True
            or has_lto is True
        )
        if export_needs_listing:
            base = base.where(
                _latest_listing_match_exists_condition(
                    brand_name=brand_name,
                    card_type=card_type,
                    is_monetised=is_monetised,
                    item_id=product_id_norm,
                    require_listing_has_promotion=(has_promotions is True),
                    require_listing_is_lto=(has_lto is True),
                )
            )

        pages = session.execute(base.order_by(ContentPage.last_seen.desc())).scalars().all()

        # Fetch latest listings for all pages
        page_ids = [p.page_id for p in pages]
        listings_by_page: dict[str, list] = {pid: [] for pid in page_ids}
        if page_ids:
            latest_extract_sq = (
                select(
                    ContentPageExtract.page_id,
                    func.max(ContentPageExtract.id).label("latest_extract_id"),
                )
                .where(ContentPageExtract.page_id.in_(page_ids))
                .group_by(ContentPageExtract.page_id)
                .subquery()
            )
            listings_query = select(ContentListing).join(
                latest_extract_sq,
                and_(
                    ContentListing.page_id == latest_extract_sq.c.page_id,
                    ContentListing.extract_id == latest_extract_sq.c.latest_extract_id,
                ),
            )
            if brand_name:
                listings_query = listings_query.where(ContentListing.brand_name.ilike(f"%{brand_name}%"))
            if product_id_norm:
                listings_query = listings_query.where(ContentListing.item_id.ilike(f"%{product_id_norm}%"))
            if card_type:
                listings_query = listings_query.where(ContentListing.card_type == card_type)
            if is_monetised is not None:
                listings_query = listings_query.where(ContentListing.is_monetised == is_monetised)
            if has_promotions is True:
                listings_query = listings_query.where(ContentListing.has_promotion == True)  # noqa: E712
            if has_lto is True:
                listings_query = listings_query.where(ContentListing.is_lto == True)  # noqa: E712
            listings_rows = session.execute(
                listings_query.order_by(ContentListing.page_id, ContentListing.position)
            ).scalars().all()
            for listing in listings_rows:
                listings_by_page[listing.page_id].append(listing)

        # Pull template flag from latest raw extract so export mirrors dashboard filter semantics.
        is_llm_template_by_page: dict[str, bool] = {pid: False for pid in page_ids}
        if page_ids:
            latest_extracts_sq = (
                select(
                    ContentPageExtract.page_id.label("page_id"),
                    func.max(ContentPageExtract.id).label("latest_extract_id"),
                )
                .where(ContentPageExtract.page_id.in_(page_ids))
                .group_by(ContentPageExtract.page_id)
                .subquery()
            )
            latest_extract_rows = session.execute(
                select(ContentPageExtract).join(
                    latest_extracts_sq,
                    and_(
                        ContentPageExtract.page_id == latest_extracts_sq.c.page_id,
                        ContentPageExtract.id == latest_extracts_sq.c.latest_extract_id,
                    ),
                )
            ).scalars().all()
            for extract in latest_extract_rows:
                payload = _parse_extract_json_blob(extract.data)
                is_llm_template_by_page[extract.page_id] = bool(payload.get("is_llm_template", False))

        def _na(v):
            """Render blanks/None as 'N/A' for CSV cells; keep booleans/numbers as-is."""
            if v is None:
                return "N/A"
            if isinstance(v, bool) or isinstance(v, (int, float)):
                return v
            if isinstance(v, str) and v.strip() == "":
                return "N/A"
            return v

        class _NaWriter:
            def __init__(self, inner):
                self.inner = inner
            def writerow(self, row):
                self.inner.writerow([_na(c) for c in row])

        output = io.StringIO()
        writer = _NaWriter(csv.writer(output))
        writer.writerow([
            "Page URL",
            "Canonical URL",
            "Vertical",
            "Category",
            "LLM Template",
            "FPO Count",
            "Product Card Count",
            "Has Promotions",
            "Has LTO",
            "Sessions",
            "Last Seen",
            "Audited & Verified At",
            "Catalogued Status",
            "Listing Section",
            "Carousel Rail",
            "Listing Position",
            "Card Type",
            "Monetised",
            "Network",
            "Brand",
            "Product",
            "Product ID",
            "Superlative",
            "Star Rating",
            "CTA Text",
            "Image Link URL",
            "Image Link Type",
            "Image Link Nofollow",
            "Image Link Follow",
            "Button Link URL",
            "Button Link Type",
            "Button Link Nofollow",
            "Button Link Follow",
            "Name Link URL",
            "Name Link Type",
            "Name Link Nofollow",
            "Name Link Follow",
            "Has Promotion",
            "Is LTO",
            "Promotion Text",
        ])

        for page in pages:
            listings = listings_by_page.get(page.page_id, [])
            has_lto_any = any(bool(getattr(l, "is_lto", False)) for l in listings)
            page_prefix = [
                page.url,
                page.canonical_url or "",
                page.vertical or "",
                page.primary_category or "",
                is_llm_template_by_page.get(page.page_id, False),
                page.fpo_count or 0,
                page.product_card_count or 0,
                bool(page.has_promotions),
                has_lto_any,
                page.sessions if page.sessions is not None else "",
                page.last_seen.isoformat() if page.last_seen else "",
                page.audited_verified_at.isoformat() if getattr(page, "audited_verified_at", None) else "",
                page.catalogued,
            ]

            if listings:
                for listing in listings:
                    writer.writerow(page_prefix + [
                        getattr(listing, "listing_section", "main"),
                        listing.carousel_rail_index,
                        listing.position,
                        listing.card_type,
                        listing.is_monetised,
                        listing.network,
                        listing.brand_name,
                        listing.product_name,
                        listing.item_id,
                        listing.superlative,
                        listing.star_rating,
                        listing.cta_text,
                        listing.image_link_url,
                        listing.image_link_type,
                        listing.image_link_nofollow,
                        listing.image_link_follow,
                        listing.button_link_url,
                        listing.button_link_type,
                        listing.button_link_nofollow,
                        listing.button_link_follow,
                        listing.name_link_url,
                        listing.name_link_type,
                        listing.name_link_nofollow,
                        listing.name_link_follow,
                        listing.has_promotion,
                        getattr(listing, "is_lto", False),
                        listing.promotion_text,
                    ])
            else:
                writer.writerow(page_prefix + [""] * 27)

        csv_text = output.getvalue()
        csv_bytes = b"\xef\xbb\xbf" + csv_text.encode("utf-8")
        filename = f"content_catalogue_{date.today().isoformat()}.csv"
        return StreamingResponse(
            iter([csv_bytes]),
            media_type="text/csv; charset=utf-8",
            headers={"Content-Disposition": f"attachment; filename={filename}"},
        )


@router.get("/pages/{page_id}")
def get_page(page_id: str):
    """Get a single content page with its full listing history."""
    with get_session() as session:
        page = session.execute(
            select(ContentPage)
            .where(ContentPage.page_id == page_id)
            .order_by(ContentPage.last_seen.desc())
            .limit(1)
        ).scalars().first()

        if not page:
            return {"error": "Page not found"}

        # All extracts for this page (newest first)
        extracts = session.execute(
            select(ContentPageExtract)
            .where(ContentPageExtract.page_id == page_id)
            .order_by(ContentPageExtract.id.desc())
        ).scalars().all()

        extract_ids = [e.id for e in extracts]

        # All listings across all extracts, grouped by extract_id
        all_listings = session.execute(
            select(ContentListing)
            .where(ContentListing.extract_id.in_(extract_ids))
            .order_by(ContentListing.extract_id.desc(), ContentListing.position)
        ).scalars().all() if extract_ids else []

        listings_by_extract: dict[int, list] = {}
        for listing in all_listings:
            listings_by_extract.setdefault(listing.extract_id, []).append(_listing_detail(listing))

        page_is_llm_template = False
        standalone_promotions: list = []
        if extracts:
            latest_payload = _parse_extract_json_blob(extracts[0].data)
            page_is_llm_template = bool(latest_payload.get("is_llm_template", False))
            raw_other = latest_payload.get("other_promotions")
            if isinstance(raw_other, list):
                standalone_promotions = [x for x in raw_other if isinstance(x, dict)]

        return {
            "page": _page_row(
                page,
                listings_by_extract.get(extract_ids[0], []) if extract_ids else [],
                is_llm_template=page_is_llm_template,
            ),
            "extracts": [
                {
                    "id": e.id,
                    "created_at": e.created_at,
                    "html_bytes": e.html_bytes,
                    "screenshot_bytes": e.screenshot_bytes,
                    "listings": listings_by_extract.get(e.id, []),
                }
                for e in extracts
            ],
            "standalone_promotions": standalone_promotions,
        }


# ---------------------------------------------------------------------------
# Listings — cross-page search
# ---------------------------------------------------------------------------

@router.get("/listings")
def get_listings(
    brand_name: Optional[str] = Query(None, description="Partial brand name match"),
    product_name: Optional[str] = Query(None, description="Partial product name match"),
    card_type: Optional[str] = Query(None),
    is_monetised: Optional[bool] = Query(None),
    has_promotion: Optional[bool] = Query(None),
    nofollow_missing: Optional[bool] = Query(None, description="True = show listings where an external link is missing nofollow"),
    vertical: Optional[str] = Query(None, description="Filter by page vertical"),
    limit: int = Query(100, ge=1, le=1000),
    offset: int = Query(0, ge=0),
):
    """
    Cross-page listing search.

    The primary use case is brand_name search: find every page and card position
    where a given brand appears.
    """
    with get_session() as session:
        q = (
            select(ContentListing, ContentPage.url, ContentPage.vertical, ContentPage.primary_category)
            .join(ContentPage, ContentPage.page_id == ContentListing.page_id)
        )

        if brand_name:
            q = q.where(ContentListing.brand_name.ilike(f"%{brand_name}%"))
        if product_name:
            q = q.where(ContentListing.product_name.ilike(f"%{product_name}%"))
        if card_type:
            q = q.where(ContentListing.card_type == card_type)
        if is_monetised is not None:
            q = q.where(ContentListing.is_monetised == is_monetised)
        if has_promotion is not None:
            q = q.where(ContentListing.has_promotion == has_promotion)
        if vertical:
            q = q.where(ContentPage.vertical == vertical)

        # Compliance check: external links without nofollow
        if nofollow_missing:
            q = q.where(
                or_(
                    and_(ContentListing.image_link_type == "external", ContentListing.image_link_nofollow == False),
                    and_(ContentListing.button_link_type == "external", ContentListing.button_link_nofollow == False),
                    and_(ContentListing.name_link_type == "external", ContentListing.name_link_nofollow == False),
                )
            )

        total = session.execute(select(func.count()).select_from(q.subquery())).scalar() or 0

        rows = session.execute(
            q.order_by(ContentListing.created_at.desc(), ContentListing.page_id, ContentListing.position)
            .limit(limit)
            .offset(offset)
        ).all()

        return {
            "total": total,
            "limit": limit,
            "offset": offset,
            "listings": [
                {
                    **_listing_detail(row[0]),
                    "url": row[1],
                    "vertical": row[2],
                    "primary_category": row[3],
                }
                for row in rows
            ],
        }


# ---------------------------------------------------------------------------
# Serialisation helpers
# ---------------------------------------------------------------------------

def _page_row(page: ContentPage, listings: list, *, is_llm_template: bool = False) -> dict:
    return {
        "page_id": page.page_id,
        "url": page.url,
        "canonical_url": page.canonical_url,
        "status_code": page.status_code,
        "vertical": page.vertical,
        "primary_category": page.primary_category,
        "first_seen": page.first_seen.isoformat() if page.first_seen else None,
        "last_seen": page.last_seen.isoformat() if page.last_seen else None,
        "sessions": page.sessions,
        "catalogued": page.catalogued,
        "fpo_count": page.fpo_count,
        "product_card_count": page.product_card_count,
        "carousel_card_count": getattr(page, "carousel_card_count", 0),
        "has_promotions": page.has_promotions,
        "airtable_id": page.airtable_id,
        "channel": page.channel,
        "team": page.team,
        "brand": page.brand,
        "page_status": page.page_status,
        "is_llm_template": is_llm_template,
        "audited_verified_at": page.audited_verified_at.isoformat()
        if getattr(page, "audited_verified_at", None)
        else None,
        "listings": listings,
    }


def _listing_summary(listing: ContentListing) -> dict:
    """Listing shape returned in the pages list — includes links for modal display."""
    return {
        "id": listing.id,
        "card_type": listing.card_type,
        "listing_section": getattr(listing, "listing_section", None) or "main",
        "carousel_rail_index": getattr(listing, "carousel_rail_index", None),
        "position": listing.position,
        "is_monetised": listing.is_monetised,
        "network": listing.network,
        "brand_name": listing.brand_name,
        "product_name": listing.product_name,
        "superlative": listing.superlative,
        "star_rating": listing.star_rating,
        "item_id": listing.item_id,
        "has_cta": listing.has_cta,
        "cta_text": listing.cta_text,
        "image_link_url": listing.image_link_url,
        "image_link_type": listing.image_link_type,
        "image_link_nofollow": listing.image_link_nofollow,
        "image_link_follow": listing.image_link_follow,
        "button_link_url": listing.button_link_url,
        "button_link_type": listing.button_link_type,
        "button_link_nofollow": listing.button_link_nofollow,
        "button_link_follow": listing.button_link_follow,
        "name_link_url": listing.name_link_url,
        "name_link_type": listing.name_link_type,
        "name_link_nofollow": listing.name_link_nofollow,
        "name_link_follow": listing.name_link_follow,
        "has_promotion": listing.has_promotion,
        "is_lto": listing.is_lto,
        "promotion_text": listing.promotion_text,
    }


def _listing_detail(listing: ContentListing) -> dict:
    """Full listing shape including all link fields."""
    return {
        **_listing_summary(listing),
        "extract_id": listing.extract_id,
        "item_id": listing.item_id,
        "image_link_url": listing.image_link_url,
        "image_link_type": listing.image_link_type,
        "image_link_nofollow": listing.image_link_nofollow,
        "image_link_follow": listing.image_link_follow,
        "button_link_url": listing.button_link_url,
        "button_link_type": listing.button_link_type,
        "button_link_nofollow": listing.button_link_nofollow,
        "button_link_follow": listing.button_link_follow,
        "name_link_url": listing.name_link_url,
        "name_link_type": listing.name_link_type,
        "name_link_nofollow": listing.name_link_nofollow,
        "name_link_follow": listing.name_link_follow,
        "created_at": listing.created_at.isoformat() if listing.created_at else None,
    }
