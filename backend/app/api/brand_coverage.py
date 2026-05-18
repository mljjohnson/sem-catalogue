"""
Brand coverage report - aggregates brand appearances across the historical
pages_sem_inventory table, broken down by (brand, vertical, category, publisher).
"""
from typing import Optional, List
import io
import csv
import os
import time
import threading
from datetime import date
import calendar
from pathlib import Path

from fastapi import APIRouter, Query
from fastapi.responses import StreamingResponse
from sqlalchemy import text

from app.models.db import get_session, engine

_CACHE: dict = {}
_CACHE_LOCK = threading.Lock()
_CACHE_TTL_SECONDS = 600  # 10 minutes

router = APIRouter(prefix="/reports", tags=["reports"])


PUBLISHER_CASE_SQL = """
CASE
    WHEN url LIKE '%%expertise.com%%' THEN 'Expertise'
    WHEN url LIKE '%%dollargeek.com%%' THEN 'DollarGeek'
    WHEN url LIKE '%%forbeshealth.com%%' OR url LIKE '%%/health/%%' THEN 'Forbes Health'
    WHEN url LIKE '%%forbes.com%%' THEN 'Forbes'
    WHEN url LIKE '%%usatoday.com%%' THEN 'USAT'
    ELSE 'Other'
END
"""


def _norm_sql_mysql(col: str) -> str:
    return f"LOWER(TRIM({col}))"


def _norm_sql_sqlite(col: str) -> str:
    return f"LOWER(TRIM({col}))"


def _build_mysql_query(sample_limit: Optional[int] = None, publisher_filter_sql: str = "") -> str:
    sample_clause = f"ORDER BY p.id DESC LIMIT {int(sample_limit)}" if sample_limit else ""
    return f"""
    WITH sampled AS (
        SELECT p.id, p.page_id, p.url, p.first_seen, p.last_seen, p.vertical, p.primary_category, p.brand_list
        FROM pages_sem_inventory p
        WHERE p.catalogued = 1
        {publisher_filter_sql}
        {sample_clause}
    ),
    all_appearances AS (
        SELECT
            p.id,
            p.page_id,
            p.url,
            p.first_seen,
            p.last_seen,
            p.vertical,
            p.primary_category AS category,
            {PUBLISHER_CASE_SQL} AS publisher,
            jt.brand
        FROM sampled p
        CROSS JOIN JSON_TABLE(
            COALESCE(p.brand_list, JSON_ARRAY()),
            '$[*]' COLUMNS (brand VARCHAR(255) PATH '$')
        ) AS jt
        WHERE jt.brand IS NOT NULL AND jt.brand <> ''
    ),
    latest_per_page AS (
        SELECT page_id, MAX(id) AS max_id
        FROM pages_sem_inventory
        WHERE catalogued = 1
        GROUP BY page_id
    ),
    latest_brand_pub AS (
        SELECT DISTINCT
            {PUBLISHER_CASE_SQL} AS publisher,
            p.vertical AS vertical,
            p.primary_category AS category,
            jt.brand
        FROM pages_sem_inventory p
        INNER JOIN latest_per_page lp ON p.id = lp.max_id
        CROSS JOIN JSON_TABLE(
            COALESCE(p.brand_list, JSON_ARRAY()),
            '$[*]' COLUMNS (brand VARCHAR(255) PATH '$')
        ) AS jt
        WHERE jt.brand IS NOT NULL AND jt.brand <> ''
    )
    SELECT
        a.brand,
        a.vertical,
        a.category,
        a.publisher,
        MIN(a.first_seen) AS start_date,
        MAX(a.last_seen) AS last_seen_date,
        MAX(a.last_seen) AS end_date,
        COUNT(DISTINCT a.url) AS pages
    FROM all_appearances a
    GROUP BY a.brand, a.vertical, a.category, a.publisher
    ORDER BY pages DESC, a.brand ASC
    """


def _build_sqlite_query(sample_limit: Optional[int] = None, publisher_filter_sql: str = "") -> str:
    pub_case = PUBLISHER_CASE_SQL.replace("%%", "%")
    sample_clause = f"ORDER BY p.id DESC LIMIT {int(sample_limit)}" if sample_limit else ""
    return f"""
    WITH sampled AS (
        SELECT p.id, p.page_id, p.url, p.first_seen, p.last_seen, p.vertical, p.primary_category, p.brand_list
        FROM pages_sem_inventory p
        WHERE p.catalogued = 1
        {publisher_filter_sql}
        {sample_clause}
    ),
    all_appearances AS (
        SELECT
            p.id,
            p.page_id,
            p.url,
            p.first_seen,
            p.last_seen,
            p.vertical,
            p.primary_category AS category,
            {pub_case} AS publisher,
            je.value AS brand
        FROM sampled p,
             json_each(COALESCE(p.brand_list, '[]')) je
        WHERE je.value IS NOT NULL AND je.value <> ''
    ),
    latest_per_page AS (
        SELECT page_id, MAX(id) AS max_id
        FROM pages_sem_inventory
        WHERE catalogued = 1
        GROUP BY page_id
    ),
    latest_brand_pub AS (
        SELECT DISTINCT
            {pub_case} AS publisher,
            p.vertical AS vertical,
            p.primary_category AS category,
            je.value AS brand
        FROM pages_sem_inventory p
        INNER JOIN latest_per_page lp ON p.id = lp.max_id,
             json_each(COALESCE(p.brand_list, '[]')) je
        WHERE je.value IS NOT NULL AND je.value <> ''
    )
    SELECT
        a.brand,
        a.vertical,
        a.category,
        a.publisher,
        MIN(a.first_seen) AS start_date,
        MAX(a.last_seen) AS last_seen_date,
        MAX(a.last_seen) AS end_date,
        COUNT(DISTINCT a.url) AS pages
    FROM all_appearances a
    GROUP BY a.brand, a.vertical, a.category, a.publisher
    ORDER BY pages DESC, a.brand ASC
    """


PRODCAT_PUBLISHER_TO_REPORT = {
    "forbes-advisor": "Forbes",
    "mnet-forbes-advisor": "Forbes",
    "forbes-health": "Forbes Health",
    "mnet-forbes-health": "Forbes Health",
    "expertise": "Expertise",
    "dream-advisor": "DollarGeek",
}


def _affiliate_lookup_path() -> Path:
    return Path(__file__).resolve().parents[2] / "data" / "exports" / "prodcat_affiliate_lookup.csv"


def _load_affiliate_networks() -> dict:
    """
    Load the prodcat affiliate CSV once and return:
      {(normalized_brand, publisher_or_None): set(network_names)}
    Includes a (brand, None) bucket holding ALL networks across publishers as a fallback.
    """
    cache_key = ("__affiliate_lookup__",)
    now = time.time()
    with _CACHE_LOCK:
        cached = _CACHE.get(cache_key)
        if cached and (now - cached["timestamp"] < _CACHE_TTL_SECONDS):
            return cached["rows"]

    path = _affiliate_lookup_path()
    if not path.exists():
        with _CACHE_LOCK:
            _CACHE[cache_key] = {"timestamp": now, "rows": {}}
        return {}

    lookup: dict = {}
    with open(path, "r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            brand = (row.get("brand_name") or "").strip().lower()
            network = (row.get("affiliate_network") or "").strip()
            pub_raw = (row.get("publisher") or "").strip().lower()
            if not brand or not network:
                continue
            pub = PRODCAT_PUBLISHER_TO_REPORT.get(pub_raw)
            for key in ((brand, pub), (brand, None)):
                lookup.setdefault(key, set()).add(network)

    with _CACHE_LOCK:
        _CACHE[cache_key] = {"timestamp": now, "rows": lookup}
    return lookup


PUBLISHER_URL_FILTER = {
    "Forbes": "AND p.url LIKE '%forbes.com%' AND p.url NOT LIKE '%expertise.com%' AND p.url NOT LIKE '%dollargeek.com%' AND p.url NOT LIKE '%/health/%' AND p.url NOT LIKE '%forbeshealth.com%'",
    "Forbes Health": "AND (p.url LIKE '%forbeshealth.com%' OR p.url LIKE '%/health/%')",
    "Expertise": "AND p.url LIKE '%expertise.com%'",
    "DollarGeek": "AND p.url LIKE '%dollargeek.com%'",
    "USAT": "AND p.url LIKE '%usatoday.com%'",
}


def _parse_month(month_str: Optional[str]) -> Optional[tuple]:
    """Parse 'YYYY-MM' into (start_date, end_date) for that month."""
    if not month_str:
        return None
    try:
        y, m = month_str.split("-")
        year, mon = int(y), int(m)
        last_day = calendar.monthrange(year, mon)[1]
        return date(year, mon, 1), date(year, mon, last_day)
    except (ValueError, IndexError):
        return None


def _row_active_in_month(row: dict, month_range: tuple) -> bool:
    """Return True if the brand interval overlaps the given month."""
    start, end = month_range
    row_start_str = row.get("start_date")
    row_end_str = row.get("end_date")
    if not row_start_str:
        return False
    try:
        row_start = date.fromisoformat(row_start_str)
    except ValueError:
        return False
    row_end = None
    if row_end_str:
        try:
            row_end = date.fromisoformat(row_end_str)
        except ValueError:
            row_end = None
    # Overlap test: start <= month_end AND (end IS NULL OR end >= month_start)
    if row_start > end:
        return False
    if row_end is not None and row_end < start:
        return False
    return True


def _fetch_all_rows(sample_limit: Optional[int], publisher_for_sql: Optional[str], force_refresh: bool = False) -> List[dict]:
    """Run the heavy SQL once and return all aggregated rows. Cached by (sample_limit, publisher_for_sql)."""
    cache_key = (sample_limit, publisher_for_sql)
    now = time.time()
    if force_refresh:
        with _CACHE_LOCK:
            _CACHE.pop(cache_key, None)
            _CACHE.pop(("__active_brands__",), None)
    with _CACHE_LOCK:
        cached = _CACHE.get(cache_key)
        if cached and (now - cached["timestamp"] < _CACHE_TTL_SECONDS):
            return cached["rows"]

    dialect = engine.dialect.name
    pub_filter = PUBLISHER_URL_FILTER.get(publisher_for_sql or "", "")
    if dialect == "sqlite":
        sql = _build_sqlite_query(sample_limit=sample_limit, publisher_filter_sql=pub_filter)
    else:
        sql = _build_mysql_query(sample_limit=sample_limit, publisher_filter_sql=pub_filter)

    def _to_iso(v):
        if v is None:
            return None
        if hasattr(v, "isoformat"):
            s = v.isoformat()
        else:
            s = str(v)
        # MySQL "zero date" sentinels — treat as missing
        if s.startswith("0000-00-00") or s.startswith("0001-01-01"):
            return None
        return s

    rows: List[dict] = []
    with get_session() as session:
        result = session.execute(text(sql))
        for r in result.mappings():
            rows.append({
                "brand": r["brand"],
                "vertical": r["vertical"],
                "category": r["category"],
                "publisher": r["publisher"],
                "start_date": _to_iso(r["start_date"]),
                "end_date": _to_iso(r["end_date"]),
                "last_seen_date": _to_iso(r["last_seen_date"]),
                "pages": int(r["pages"] or 0),
            })

    with _CACHE_LOCK:
        _CACHE[cache_key] = {"timestamp": now, "rows": rows}
    return rows


def _publisher_from_url(url: str) -> str:
    if not url:
        return "Other"
    u = url.lower()
    if "expertise.com" in u:
        return "Expertise"
    if "dollargeek.com" in u:
        return "DollarGeek"
    if "forbeshealth.com" in u or "/health/" in u:
        return "Forbes Health"
    if "forbes.com" in u:
        return "Forbes"
    if "usatoday.com" in u:
        return "USAT"
    return "Other"


def _fetch_currently_active_brands_by_publisher() -> dict:
    """
    Return {publisher: set(normalized_brand)} based on the latest AI extract per page_id.
    This is the same source that drives the page report UI, so it stays consistent with
    what users see when they spot-check.
    """
    cache_key = ("__active_brands__",)
    now = time.time()
    with _CACHE_LOCK:
        cached = _CACHE.get(cache_key)
        if cached and (now - cached["timestamp"] < _CACHE_TTL_SECONDS):
            return cached["rows"]

    sql = """
    WITH latest_extracts AS (
        SELECT page_id, MAX(id) AS max_id
        FROM page_ai_extracts
        GROUP BY page_id
    )
    SELECT e.url, e.data
    FROM page_ai_extracts e
    INNER JOIN latest_extracts le ON e.id = le.max_id
    """
    active: dict = {}
    with get_session() as session:
        result = session.execute(text(sql))
        for r in result.mappings():
            url = r["url"] or ""
            data = r["data"]
            if isinstance(data, str):
                try:
                    import json as _json
                    data = _json.loads(data)
                except Exception:
                    data = {}
            if not isinstance(data, dict):
                continue
            pub = _publisher_from_url(url)
            brands_set = active.setdefault(pub, set())
            def _add(val):
                if isinstance(val, str):
                    nb = val.strip().lower()
                    if nb:
                        brands_set.add(nb)

            # Page report (frontend) reads listings[].brand_name — that's the source of truth.
            for li in (data.get("listings") or []):
                if isinstance(li, dict):
                    _add(li.get("brand_name"))
                    _add(li.get("brand"))
            for li in (data.get("other_promotions") or []):
                if isinstance(li, dict):
                    _add(li.get("brand_name"))
                    _add(li.get("brand"))
            for b in (data.get("brands") or []):
                _add(b)
            for b in (data.get("brand_list") or []):
                _add(b)

    with _CACHE_LOCK:
        _CACHE[cache_key] = {"timestamp": now, "rows": active}
    return active


def _run_brand_coverage(
    publisher: Optional[str] = None,
    vertical: Optional[str] = None,
    brand_search: Optional[str] = None,
    sample_limit: Optional[int] = None,
    month: Optional[str] = None,
    force_refresh: bool = False,
) -> List[dict]:
    # Fetch the full result set (cached). Push publisher into SQL only if it narrows scan;
    # cache key includes publisher so different scopes are cached separately.
    rows = _fetch_all_rows(sample_limit, publisher, force_refresh=force_refresh)

    # Note: previously we cross-checked end dates against the latest AI extracts and
    # nullified end_date when the brand was still active anywhere on the publisher.
    # That was too coarse (it didn't respect vertical/category), so it's now disabled.
    # The SQL above already restricts the "still active" check to the same
    # (brand, publisher, vertical, category) grouping the rows are aggregated by.

    # Enrich with affiliate networks from prodcat lookup CSV.
    # If a (brand, publisher) row has multiple networks, split it into one row per network.
    network_lookup = _load_affiliate_networks()
    expanded: List[dict] = []
    for r in rows:
        brand_norm = (r.get("brand") or "").strip().lower()
        publisher = r.get("publisher") or None
        nets = sorted(
            network_lookup.get((brand_norm, publisher))
            or network_lookup.get((brand_norm, None))
            or set()
        )
        if not nets:
            expanded.append({**r, "network": None})
        else:
            for n in nets:
                expanded.append({**r, "network": n})
    rows = expanded

    filtered: List[dict] = []
    for row in rows:
        if publisher and row["publisher"] != publisher:
            continue
        if vertical and (row["vertical"] or "") != vertical:
            continue
        if brand_search and brand_search.lower() not in (row["brand"] or "").lower():
            continue
        filtered.append(row)

    month_range = _parse_month(month)
    if month_range:
        filtered = [r for r in filtered if _row_active_in_month(r, month_range)]
    return filtered


@router.get("/brand-coverage/debug-removal-events")
def brand_coverage_debug_removal_events():
    """
    Find concrete examples of brands that appear in historical inventory rows for a page
    but NOT in the latest catalogued row for that same page (a true removal event).
    """
    sql = """
    WITH latest AS (
        SELECT page_id, MAX(id) AS max_id
        FROM pages_sem_inventory
        WHERE catalogued = 1
        GROUP BY page_id
    ),
    historical_brands AS (
        SELECT DISTINCT
            p.page_id,
            p.url,
            LOWER(TRIM(jt.brand)) AS brand_norm,
            jt.brand AS brand
        FROM pages_sem_inventory p
        CROSS JOIN JSON_TABLE(
            COALESCE(p.brand_list, JSON_ARRAY()),
            '$[*]' COLUMNS (brand VARCHAR(255) PATH '$')
        ) AS jt
        WHERE p.catalogued = 1 AND jt.brand IS NOT NULL AND jt.brand <> ''
    ),
    latest_brands AS (
        SELECT DISTINCT
            p.page_id,
            LOWER(TRIM(jt.brand)) AS brand_norm
        FROM pages_sem_inventory p
        INNER JOIN latest lp ON p.id = lp.max_id
        CROSS JOIN JSON_TABLE(
            COALESCE(p.brand_list, JSON_ARRAY()),
            '$[*]' COLUMNS (brand VARCHAR(255) PATH '$')
        ) AS jt
        WHERE jt.brand IS NOT NULL AND jt.brand <> ''
    )
    SELECT h.page_id, h.url, h.brand
    FROM historical_brands h
    LEFT JOIN latest_brands l
      ON l.page_id = h.page_id AND l.brand_norm = h.brand_norm
    WHERE l.page_id IS NULL
    LIMIT 50
    """
    count_sql = """
    WITH latest AS (
        SELECT page_id, MAX(id) AS max_id
        FROM pages_sem_inventory
        WHERE catalogued = 1
        GROUP BY page_id
    ),
    historical_brands AS (
        SELECT DISTINCT
            p.page_id,
            LOWER(TRIM(jt.brand)) AS brand_norm
        FROM pages_sem_inventory p
        CROSS JOIN JSON_TABLE(
            COALESCE(p.brand_list, JSON_ARRAY()),
            '$[*]' COLUMNS (brand VARCHAR(255) PATH '$')
        ) AS jt
        WHERE p.catalogued = 1 AND jt.brand IS NOT NULL AND jt.brand <> ''
    ),
    latest_brands AS (
        SELECT DISTINCT
            p.page_id,
            LOWER(TRIM(jt.brand)) AS brand_norm
        FROM pages_sem_inventory p
        INNER JOIN latest lp ON p.id = lp.max_id
        CROSS JOIN JSON_TABLE(
            COALESCE(p.brand_list, JSON_ARRAY()),
            '$[*]' COLUMNS (brand VARCHAR(255) PATH '$')
        ) AS jt
        WHERE jt.brand IS NOT NULL AND jt.brand <> ''
    )
    SELECT COUNT(*) AS n
    FROM historical_brands h
    LEFT JOIN latest_brands l
      ON l.page_id = h.page_id AND l.brand_norm = h.brand_norm
    WHERE l.page_id IS NULL
    """
    examples = []
    with get_session() as session:
        result = session.execute(text(sql))
        for r in result.mappings():
            examples.append({"page_id": r["page_id"], "url": r["url"], "brand_removed": r["brand"]})
        total = session.execute(text(count_sql)).scalar() or 0
    return {
        "total_removal_events": int(total),
        "examples_shown": len(examples),
        "examples": examples,
    }


@router.get("/brand-coverage/debug-end-dates")
def brand_coverage_debug_end_dates():
    """
    Compare raw SQL end_date results to what the active-extracts override flips.
    Returns counts and a sample of rows that the override is flipping.
    """
    # Always bust cache so we see the latest SQL results
    raw = _fetch_all_rows(None, None, force_refresh=True)
    raw_with_end = [r for r in raw if r.get("end_date")]
    active = _fetch_currently_active_brands_by_publisher()

    flipped_to_null: List[dict] = []
    kept: List[dict] = []
    for r in raw_with_end:
        pub_set = active.get(r.get("publisher") or "", set())
        if (r.get("brand") or "").strip().lower() in pub_set:
            flipped_to_null.append(r)
        else:
            kept.append(r)

    return {
        "total_rows": len(raw),
        "rows_with_end_date_from_sql": len(raw_with_end),
        "active_brands_per_publisher": {p: len(b) for p, b in active.items()},
        "flipped_to_null_by_override": len(flipped_to_null),
        "kept_with_end_date": len(kept),
        "sample_flipped": flipped_to_null[:10],
        "sample_kept": kept[:10],
    }


@router.get("/brand-coverage")
def brand_coverage(
    publisher: Optional[str] = Query(default=None),
    vertical: Optional[str] = Query(default=None),
    brand_search: Optional[str] = Query(default=None),
    sample_limit: Optional[int] = Query(default=None, description="Limit inventory rows scanned (newest first) — for fast testing on a subset"),
    month: Optional[str] = Query(default=None, description="Filter to brands active during this month (YYYY-MM)"),
    force_refresh: bool = Query(default=False, description="Bypass server-side cache and re-run the aggregation"),
):
    rows = _run_brand_coverage(publisher, vertical, brand_search, sample_limit, month, force_refresh=force_refresh)
    return {"items": rows, "total": len(rows)}


@router.get("/brand-coverage/pages")
def brand_coverage_pages(
    brand: str = Query(...),
    publisher: str = Query(...),
    vertical: Optional[str] = Query(default=None),
    category: Optional[str] = Query(default=None),
    sample_limit: Optional[int] = Query(default=None),
    month: Optional[str] = Query(default=None),
):
    """Return the distinct URLs for a given (brand, publisher, vertical, category) cell."""
    dialect = engine.dialect.name
    pub_filter = PUBLISHER_URL_FILTER.get(publisher or "", "")
    sample_clause = f"ORDER BY p.id DESC LIMIT {int(sample_limit)}" if sample_limit else ""

    vertical_clause = ""
    category_clause = ""
    if vertical is not None and vertical != "":
        vertical_clause = "AND COALESCE(p.vertical, '') = :vertical"
    elif vertical == "":
        vertical_clause = "AND (p.vertical IS NULL OR p.vertical = '')"
    if category is not None and category != "":
        category_clause = "AND COALESCE(p.primary_category, '') = :category"
    elif category == "":
        category_clause = "AND (p.primary_category IS NULL OR p.primary_category = '')"

    if dialect == "sqlite":
        unnest = "json_each(COALESCE(p.brand_list, '[]')) je"
        brand_col = "je.value"
        sql = f"""
        WITH sampled AS (
            SELECT p.id, p.page_id, p.url, p.first_seen, p.last_seen, p.vertical, p.primary_category, p.brand_list
            FROM pages_sem_inventory p
            WHERE p.catalogued = 1 {pub_filter} {sample_clause}
        )
        SELECT p.url, MAX(p.page_id) AS page_id, MIN(p.first_seen) AS first_seen, MAX(p.last_seen) AS last_seen
        FROM sampled p, {unnest}
        WHERE {brand_col} = :brand
          {vertical_clause}
          {category_clause}
        GROUP BY p.url
        ORDER BY MAX(p.last_seen) DESC, p.url ASC
        LIMIT 5000
        """
    else:
        sql = f"""
        WITH sampled AS (
            SELECT p.id, p.page_id, p.url, p.first_seen, p.last_seen, p.vertical, p.primary_category, p.brand_list
            FROM pages_sem_inventory p
            WHERE p.catalogued = 1 {pub_filter} {sample_clause}
        )
        SELECT p.url, MAX(p.page_id) AS page_id, MIN(p.first_seen) AS first_seen, MAX(p.last_seen) AS last_seen
        FROM sampled p
        CROSS JOIN JSON_TABLE(
            COALESCE(p.brand_list, JSON_ARRAY()),
            '$[*]' COLUMNS (brand VARCHAR(255) PATH '$')
        ) AS jt
        WHERE jt.brand = :brand
          {vertical_clause}
          {category_clause}
        GROUP BY p.url
        ORDER BY MAX(p.last_seen) DESC, p.url ASC
        LIMIT 5000
        """

    params = {"brand": brand}
    if vertical is not None and vertical != "":
        params["vertical"] = vertical
    if category is not None and category != "":
        params["category"] = category

    def _to_iso(v):
        if v is None:
            return None
        if hasattr(v, "isoformat"):
            return v.isoformat()
        return str(v)

    month_range = _parse_month(month)
    urls = []
    seen = set()
    with get_session() as session:
        result = session.execute(text(sql), params)
        for r in result.mappings():
            url = r["url"]
            if url in seen:
                continue
            seen.add(url)
            entry = {
                "url": url,
                "page_id": r["page_id"],
                "first_seen": _to_iso(r["first_seen"]),
                "last_seen": _to_iso(r["last_seen"]),
            }
            if month_range:
                # Apply same overlap test
                if not _row_active_in_month(
                    {"start_date": entry["first_seen"], "end_date": entry["last_seen"]},
                    month_range,
                ):
                    continue
            urls.append(entry)
    return {"items": urls, "total": len(urls)}


@router.get("/brand-coverage.csv")
def brand_coverage_csv(
    publisher: Optional[str] = Query(default=None),
    vertical: Optional[str] = Query(default=None),
    brand_search: Optional[str] = Query(default=None),
    sample_limit: Optional[int] = Query(default=None),
    month: Optional[str] = Query(default=None),
):
    rows = _run_brand_coverage(publisher, vertical, brand_search, sample_limit, month)

    buf = io.BytesIO()
    buf.write(b"\xef\xbb\xbf")
    text_buf = io.StringIO()
    writer = csv.DictWriter(
        text_buf,
        fieldnames=["brand", "vertical", "category", "publisher", "network", "start_date", "end_date", "last_seen_date", "pages"],
    )
    writer.writeheader()
    for row in rows:
        out = {k: row.get(k) for k in ["brand", "vertical", "category", "publisher", "start_date", "end_date", "last_seen_date", "pages"]}
        out["network"] = row.get("network") or ""
        writer.writerow(out)
    buf.write(text_buf.getvalue().encode("utf-8"))
    buf.seek(0)
    return StreamingResponse(
        iter([buf.getvalue()]),
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": "attachment; filename=brand-coverage.csv"},
    )
