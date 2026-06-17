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
from collections import Counter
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
    # SEM-driven model WITH brand-history awareness:
    #
    # "Active" is defined by SEM ad traffic, NOT by crawl recency. Cataloguing
    # only tells us which brands are present on a page (its contents); the
    # catalogue crawl typically lags the ads, so it must not shorten the active
    # window. For each (brand, page):
    #
    #   - If the brand is still present at the page's MOST RECENT crawl, the
    #     active interval is the full Google Ads interval:
    #         effective_start = ads_first_traffic_date
    #         effective_end   = ads_last_traffic_date
    #   - If a LATER crawl shows the brand was removed from the page, the
    #     interval is capped at the removal date (intersection with ads), so a
    #     brand that vanished doesn't keep showing active off the page's ongoing
    #     ad traffic:
    #         effective_start = MAX(brand_first_on_page, ads_first_traffic_date)
    #         effective_end   = MIN(brand_last_on_page,  ads_last_traffic_date)
    #
    # This keeps ghost-brand protection (removed brands cut off) while letting
    # still-present brands reflect their true last ad-traffic date.
    return f"""
    WITH sampled AS (
        SELECT p.id, p.page_id, p.url, p.url_normalized,
               p.first_seen, p.last_seen,
               p.vertical, p.primary_category, p.brand_list
        FROM pages_sem_inventory p
        WHERE p.catalogued = 1
        {publisher_filter_sql}
        {sample_clause}
    ),
    brand_appearances AS (
        -- One row per (crawl, brand) — the brand was in brand_list at this crawl.
        SELECT
            p.url,
            p.url_normalized,
            p.vertical,
            p.primary_category AS category,
            {PUBLISHER_CASE_SQL} AS publisher,
            jt.brand,
            p.first_seen AS crawl_start,
            p.last_seen  AS crawl_end
        FROM sampled p
        CROSS JOIN JSON_TABLE(
            COALESCE(p.brand_list, JSON_ARRAY()),
            '$[*]' COLUMNS (brand VARCHAR(255) PATH '$')
        ) AS jt
        WHERE jt.brand IS NOT NULL AND jt.brand <> ''
    ),
    brand_per_page AS (
        -- Aggregate crawl dates per (brand, page). brand_last_on_page is the
        -- most recent crawl that still had the brand in brand_list — once a
        -- brand is removed in a later crawl, brand_last_on_page is frozen.
        SELECT
            url, url_normalized, vertical, category, publisher, brand,
            MIN(crawl_start) AS brand_first_on_page,
            MAX(crawl_end)   AS brand_last_on_page
        FROM brand_appearances
        GROUP BY url, url_normalized, vertical, category, publisher, brand
    ),
    page_last_crawl AS (
        -- The page's most recent crawl date, regardless of which brands it had.
        -- Used to tell "brand still on page" from "brand removed in a later crawl".
        SELECT url, MAX(last_seen) AS page_last_crawl
        FROM sampled
        GROUP BY url
    ),
    brand_page_effective AS (
        -- "Active" is driven by SEM ad traffic. Cataloguing only tells us which
        -- brands are ON the page (page contents); it must NOT shorten the active
        -- window just because we crawled less recently than ads ran.
        --
        -- If the brand is still present at the page's MOST RECENT crawl
        -- (brand_last_on_page = page_last_crawl), the active window is the full
        -- ads interval. Only when a LATER crawl shows the brand was removed do we
        -- cap the window at the removal date (preserves ghost-brand protection).
        SELECT
            bp.brand,
            bp.vertical,
            bp.category,
            bp.publisher,
            bp.url,
            bp.brand_first_on_page,
            bp.brand_last_on_page,
            ps.first_traffic_date,
            ps.last_traffic_date,
            CASE WHEN bp.brand_last_on_page = plc.page_last_crawl
                 THEN ps.first_traffic_date
                 ELSE GREATEST(bp.brand_first_on_page, ps.first_traffic_date) END AS effective_start,
            CASE WHEN bp.brand_last_on_page = plc.page_last_crawl
                 THEN ps.last_traffic_date
                 ELSE LEAST(bp.brand_last_on_page, ps.last_traffic_date) END AS effective_end
        FROM brand_per_page bp
        JOIN page_last_crawl plc ON plc.url = bp.url
        LEFT JOIN page_publish_status ps
            ON ps.url_normalized = bp.url_normalized COLLATE utf8mb4_unicode_ci
    )
    SELECT
        brand,
        vertical,
        category,
        publisher,
        MIN(CASE WHEN last_traffic_date IS NOT NULL AND effective_end >= effective_start
                 THEN effective_start END) AS start_date,
        MAX(CASE WHEN last_traffic_date IS NOT NULL AND effective_end >= effective_start
                 THEN effective_end   END) AS end_date,
        MAX(CASE WHEN last_traffic_date IS NOT NULL AND effective_end >= effective_start
                 THEN effective_end   END) AS last_seen_date,
        COUNT(DISTINCT url) AS pages,
        COUNT(DISTINCT CASE WHEN last_traffic_date IS NOT NULL AND effective_end >= effective_start
                            THEN url END) AS pages_with_ads
    FROM brand_page_effective
    GROUP BY brand, vertical, category, publisher
    ORDER BY pages DESC, brand ASC
    """


def _build_sqlite_query(sample_limit: Optional[int] = None, publisher_filter_sql: str = "") -> str:
    pub_case = PUBLISHER_CASE_SQL.replace("%%", "%")
    sample_clause = f"ORDER BY p.id DESC LIMIT {int(sample_limit)}" if sample_limit else ""
    # SQLite mirror of the MySQL query. Uses MIN/MAX(a, b) for the GREATEST/LEAST
    # equivalents — SQLite supports MIN/MAX with multiple arguments as the
    # scalar variants (distinct from the aggregates of the same name).
    return f"""
    WITH sampled AS (
        SELECT p.id, p.page_id, p.url, p.url_normalized,
               p.first_seen, p.last_seen,
               p.vertical, p.primary_category, p.brand_list
        FROM pages_sem_inventory p
        WHERE p.catalogued = 1
        {publisher_filter_sql}
        {sample_clause}
    ),
    brand_appearances AS (
        SELECT
            p.url,
            p.url_normalized,
            p.vertical,
            p.primary_category AS category,
            {pub_case} AS publisher,
            je.value AS brand,
            p.first_seen AS crawl_start,
            p.last_seen  AS crawl_end
        FROM sampled p,
             json_each(COALESCE(p.brand_list, '[]')) je
        WHERE je.value IS NOT NULL AND je.value <> ''
    ),
    brand_per_page AS (
        SELECT
            url, url_normalized, vertical, category, publisher, brand,
            MIN(crawl_start) AS brand_first_on_page,
            MAX(crawl_end)   AS brand_last_on_page
        FROM brand_appearances
        GROUP BY url, url_normalized, vertical, category, publisher, brand
    ),
    page_last_crawl AS (
        SELECT url, MAX(last_seen) AS page_last_crawl
        FROM sampled
        GROUP BY url
    ),
    brand_page_effective AS (
        -- See the MySQL builder for the rationale: SEM activity defines the
        -- active window; cataloguing only confirms which brands are on the page.
        -- Brand still present at the latest crawl -> full ads interval; brand
        -- removed in a later crawl -> capped at the removal date.
        SELECT
            bp.brand, bp.vertical, bp.category, bp.publisher, bp.url,
            bp.brand_first_on_page, bp.brand_last_on_page,
            ps.first_traffic_date, ps.last_traffic_date,
            CASE WHEN bp.brand_last_on_page = plc.page_last_crawl
                 THEN ps.first_traffic_date
                 ELSE MAX(bp.brand_first_on_page, ps.first_traffic_date) END AS effective_start,
            CASE WHEN bp.brand_last_on_page = plc.page_last_crawl
                 THEN ps.last_traffic_date
                 ELSE MIN(bp.brand_last_on_page,  ps.last_traffic_date) END AS effective_end
        FROM brand_per_page bp
        JOIN page_last_crawl plc ON plc.url = bp.url
        LEFT JOIN page_publish_status ps
            ON ps.url_normalized = bp.url_normalized
    )
    SELECT
        brand,
        vertical,
        category,
        publisher,
        MIN(CASE WHEN last_traffic_date IS NOT NULL AND effective_end >= effective_start
                 THEN effective_start END) AS start_date,
        MAX(CASE WHEN last_traffic_date IS NOT NULL AND effective_end >= effective_start
                 THEN effective_end   END) AS end_date,
        MAX(CASE WHEN last_traffic_date IS NOT NULL AND effective_end >= effective_start
                 THEN effective_end   END) AS last_seen_date,
        COUNT(DISTINCT url) AS pages,
        COUNT(DISTINCT CASE WHEN last_traffic_date IS NOT NULL AND effective_end >= effective_start
                            THEN url END) AS pages_with_ads
    FROM brand_page_effective
    GROUP BY brand, vertical, category, publisher
    ORDER BY pages DESC, brand ASC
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
    Load affiliate-network attribution from the prodcat_lookup DB table and
    return two lookups:
      {
        "by_brand": {(normalized_brand, publisher_or_None): set(network_names)},
        "by_product": {product_id: network_name},
      }

    The by_brand map is the legacy lookup (one row per network in the report
    output). The by_product map is the precise lookup — for each product_id
    seen in the AI extract listings on a page, we look up the network directly.

    Historical note: this used to read from
    backend/data/exports/prodcat_affiliate_lookup.csv, but that CSV was
    gitignored and missing in the deployed container, so the report blanked
    networks. Replaced with the prodcat_lookup table (loaded via
    scripts/import_prodcat_lookup.py). Falls back to the CSV if the table
    is empty, so dev environments without a fresh import still work.
    """
    cache_key = ("__affiliate_lookup__",)
    now = time.time()
    with _CACHE_LOCK:
        cached = _CACHE.get(cache_key)
        if cached and (now - cached["timestamp"] < _CACHE_TTL_SECONDS):
            return cached["rows"]

    by_brand: dict = {}
    by_product: dict = {}
    by_product_brand: dict = {}  # product_id -> canonical PCat brand_id
    brand_id_to_name: dict = {}  # brand_id -> canonical PCat brand name

    def _ingest(brand_raw: str, network: str, pub_raw: str, product_id: str, brand_id: str = "") -> None:
        brand = (brand_raw or "").strip().lower()
        network = (network or "").strip()
        pub_raw = (pub_raw or "").strip().lower()
        product_id = (product_id or "").strip()
        brand_id = (brand_id or "").strip()
        if product_id and brand_id:
            by_product_brand[product_id] = brand_id
        if brand_id and (brand_raw or "").strip():
            brand_id_to_name.setdefault(brand_id, (brand_raw or "").strip())
        if not network:
            return
        if product_id:
            by_product[product_id] = network
        if brand:
            pub = PRODCAT_PUBLISHER_TO_REPORT.get(pub_raw)
            for key in ((brand, pub), (brand, None)):
                by_brand.setdefault(key, set()).add(network)

    # Primary: DB table. brand_id is newer (migration 0025) so tolerate its
    # absence on a DB that hasn't migrated yet.
    try:
        with get_session() as session:
            try:
                rows = session.execute(text("""
                    SELECT product_id, brand_name, publisher, affiliate_network, brand_id
                    FROM prodcat_lookup
                """)).all()
                has_brand_id = True
            except Exception:
                rows = session.execute(text("""
                    SELECT product_id, brand_name, publisher, affiliate_network
                    FROM prodcat_lookup
                """)).all()
                has_brand_id = False
        for r in rows:
            _ingest(
                r.brand_name,
                r.affiliate_network,
                r.publisher,
                r.product_id,
                getattr(r, "brand_id", "") if has_brand_id else "",
            )
    except Exception:
        # Table might not exist yet on a brand-new DB. Fall through to CSV.
        rows = []

    # Fallback: CSV (dev environments that haven't run a refresh)
    if not by_product and not by_brand and not by_product_brand:
        path = _affiliate_lookup_path()
        if path.exists():
            with open(path, "r", encoding="utf-8", newline="") as f:
                reader = csv.DictReader(f)
                for row in reader:
                    _ingest(
                        row.get("brand_name", ""),
                        row.get("affiliate_network", ""),
                        row.get("publisher", ""),
                        row.get("product_id", ""),
                        row.get("brand_id", ""),
                    )

    lookups = {
        "by_brand": by_brand,
        "by_product": by_product,
        "by_product_brand": by_product_brand,
        "brand_id_to_name": brand_id_to_name,
    }
    with _CACHE_LOCK:
        _CACHE[cache_key] = {"timestamp": now, "rows": lookups}
    return lookups


def _fetch_brand_to_urls(publisher_for_sql: Optional[str] = None) -> dict:
    """
    Build a {(brand_lower, vertical, category, publisher): set(url_normalized_lower)}
    mapping. Used alongside the brand-coverage main query so we can know which
    URLs each brand row covers (for product-id network attribution).

    Cached per publisher_for_sql (same scoping as _fetch_all_rows).
    """
    cache_key = ("__brand_to_urls__", publisher_for_sql)
    now = time.time()
    with _CACHE_LOCK:
        cached = _CACHE.get(cache_key)
        if cached and (now - cached["timestamp"] < _CACHE_TTL_SECONDS):
            return cached["rows"]

    dialect = engine.dialect.name
    pub_filter = PUBLISHER_URL_FILTER.get(publisher_for_sql or "", "")
    if dialect == "sqlite":
        pub_case = PUBLISHER_CASE_SQL.replace("%%", "%")
        sql = f"""
            SELECT
                LOWER(je.value) AS brand,
                p.vertical AS vertical,
                p.primary_category AS category,
                {pub_case} AS publisher,
                p.url_normalized AS url_normalized
            FROM pages_sem_inventory p,
                 json_each(COALESCE(p.brand_list, '[]')) je
            WHERE p.catalogued = 1
              {pub_filter}
              AND je.value IS NOT NULL AND je.value <> ''
              AND p.url_normalized IS NOT NULL
        """
    else:
        sql = f"""
            SELECT
                LOWER(jt.brand) AS brand,
                p.vertical AS vertical,
                p.primary_category AS category,
                {PUBLISHER_CASE_SQL} AS publisher,
                p.url_normalized AS url_normalized
            FROM pages_sem_inventory p
            CROSS JOIN JSON_TABLE(
                COALESCE(p.brand_list, JSON_ARRAY()),
                '$[*]' COLUMNS (brand VARCHAR(255) PATH '$')
            ) AS jt
            WHERE p.catalogued = 1
              {pub_filter}
              AND jt.brand IS NOT NULL AND jt.brand <> ''
              AND p.url_normalized IS NOT NULL
        """

    mapping: dict = {}
    with get_session() as session:
        for r in session.execute(text(sql)).mappings():
            key = (r["brand"], r["vertical"], r["category"], r["publisher"])
            mapping.setdefault(key, set()).add(r["url_normalized"])

    with _CACHE_LOCK:
        _CACHE[cache_key] = {"timestamp": now, "rows": mapping}
    return mapping


def _fetch_brand_page_item_ids() -> dict:
    """
    Build a {(url_normalized_lowercased, brand_lowercased): set(item_id)} map
    from the LATEST AI extract per page_id.

    Used to attribute affiliate networks at the product level: for each brand
    row in the coverage report, we look up which item_ids the brand has on
    each of its pages, then resolve each item_id to a network via the
    by_product lookup.

    Cached for the same TTL as the rest of the report.
    """
    cache_key = ("__brand_page_item_ids__",)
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
    SELECT e.id, e.url, e.data, e.created_at
    FROM page_ai_extracts e
    INNER JOIN latest_extracts le ON e.id = le.max_id
    """

    import json as _json
    from app.utils.canonical import normalize_url as _canonical_normalize

    # A single (normalized) URL can have MULTIPLE page_ids in page_ai_extracts:
    # an old hash-style page_id from an earlier crawl scheme AND a newer
    # `unified_*` page_id. The old rows are stale (some carry a since-fixed
    # extraction bug where every listing got the same item_id). "Latest per
    # page_id" therefore drags those stale extracts back in alongside the good
    # ones. Collapse to the single NEWEST extract (max id) per normalized URL
    # first, then build the brand->item_id map from that winner only.
    best_by_url: dict = {}  # url_norm -> (id, data_dict)
    with get_session() as session:
        rows = session.execute(text(sql))
        for r in rows.mappings():
            raw_url = r["url"] or ""
            if not raw_url:
                continue
            data = r["data"]
            if isinstance(data, str):
                try:
                    data = _json.loads(data)
                except Exception:
                    continue
            if not isinstance(data, dict):
                continue
            url_norm = _canonical_normalize(raw_url) or raw_url
            cur = best_by_url.get(url_norm)
            if cur is None or r["id"] > cur[0]:
                best_by_url[url_norm] = (r["id"], data)

    result: dict = {}
    for url_norm, (_id, data) in best_by_url.items():
        listings = data.get("listings") or []
        if not isinstance(listings, list):
            continue

        # Collect (brand, item_id) pairs for this single extract, then drop any
        # item_id that maps to MORE THAN ONE distinct brand. A real PCat product
        # belongs to exactly one brand, so an item_id shared across brands within
        # one page is a corrupt extract. The dominant case is full "collapse":
        # some older extracts stamped the SAME item_id onto every listing on a
        # comparison page (e.g. all 11 pet-insurance brands -> one AKC product),
        # which otherwise drags a foreign brand_id onto every brand. This also
        # catches partial collapses, while leaving clean pages untouched.
        brands_per_item: dict = {}
        pairs: list = []
        for li in listings:
            if not isinstance(li, dict):
                continue
            # Skip products the page configured as hidden (hideProduct:true).
            # They're tagged at catalogue time (enrich_extract_data) and kept in
            # the extract, but they aren't actually shown on the page, so they
            # must not contribute brand_id / network attribution to the report.
            if li.get("hidden"):
                continue
            brand_raw = li.get("brand_name") or li.get("brand")
            item_id = li.get("item_id")
            if not brand_raw or not item_id:
                continue
            brand_norm = str(brand_raw).strip().lower()
            item_norm = str(item_id).strip()
            pairs.append((brand_norm, item_norm))
            brands_per_item.setdefault(item_norm, set()).add(brand_norm)

        for brand_norm, item_norm in pairs:
            if len(brands_per_item.get(item_norm, ())) > 1:
                continue  # corrupt: same item_id under multiple brands
            key = (url_norm, brand_norm)
            result.setdefault(key, set()).add(item_norm)

    with _CACHE_LOCK:
        _CACHE[cache_key] = {"timestamp": now, "rows": result}
    return result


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
            pages_with_ads = int(r["pages_with_ads"] or 0)
            rows.append({
                "brand": r["brand"],
                "vertical": r["vertical"],
                "category": r["category"],
                "publisher": r["publisher"],
                "start_date": _to_iso(r["start_date"]),
                "end_date": _to_iso(r["end_date"]),
                "last_seen_date": _to_iso(r["last_seen_date"]),
                "pages": int(r["pages"] or 0),
                "pages_with_ads": pages_with_ads,
                "sem_active": pages_with_ads > 0,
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
    include_inactive: bool = False,
) -> List[dict]:
    # Fetch the full result set (cached). Push publisher into SQL only if it narrows scan;
    # cache key includes publisher so different scopes are cached separately.
    rows = _fetch_all_rows(sample_limit, publisher, force_refresh=force_refresh)

    # SEM-purist filter: brands whose pages have NO ads data are hidden by
    # default. The frontend toggles `include_inactive=true` to re-add them.
    if not include_inactive:
        rows = [r for r in rows if r.get("sem_active")]

    # Enrich with affiliate networks. Two strategies, in priority order:
    #
    # 1. PRODUCT-LEVEL (preferred): for each brand row, find the product IDs
    #    actually listed under that brand on the brand's pages (from the
    #    latest AI extract per page). Each product_id maps to exactly one
    #    network. Show only the networks of products that are really there —
    #    not the brand's full list of networks across all publishers.
    #
    # 2. BRAND-LEVEL FALLBACK: if no product IDs are found for a brand (e.g.
    #    listings without item_id, or no AI extract for the page), fall back
    #    to the old behaviour of using the brand+publisher lookup. Keeps us
    #    from blanking out brands we can't resolve at the product level yet.
    network_lookup = _load_affiliate_networks()
    by_brand_lookup = network_lookup["by_brand"]
    by_product_lookup = network_lookup["by_product"]
    by_product_brand_lookup = network_lookup["by_product_brand"]
    brand_id_to_name_lookup = network_lookup["brand_id_to_name"]
    brand_to_urls = _fetch_brand_to_urls(publisher_for_sql=publisher)
    brand_page_items = _fetch_brand_page_item_ids()

    expanded: List[dict] = []
    for r in rows:
        brand_norm = (r.get("brand") or "").strip().lower()
        row_publisher = r.get("publisher") or None
        row_vertical = r.get("vertical")
        row_category = r.get("category")

        # Step 1: try product-level resolution. Collect the product IDs the
        # brand actually lists on its pages, then resolve both the affiliate
        # network and the canonical PCat brand_id from those product IDs.
        urls_for_brand = brand_to_urls.get((brand_norm, row_vertical, row_category, row_publisher), set())
        product_networks: set = set()
        brand_id_counts: Counter = Counter()
        for u in urls_for_brand:
            for item_id in brand_page_items.get((u, brand_norm), set()):
                net = by_product_lookup.get(item_id)
                if net:
                    product_networks.add(net)
                bid = by_product_brand_lookup.get(item_id)
                if bid:
                    brand_id_counts[bid] += 1

        # A brand row should map to one PCat brand_id, but a single stray /
        # mis-attributed product (page extract labelling a competitor's product
        # under this brand) used to be enough to blank the whole row when we
        # demanded unanimity. Pick the MAJORITY brand_id instead: the dominant
        # brand_id wins over outliers (e.g. Surfshark 78 vs a stray PIA 1).
        brand_id = brand_id_counts.most_common(1)[0][0] if brand_id_counts else None

        # Canonical PCat brand name resolved from brand_id (independent of the
        # page-extracted brand). Falls back to None when unresolved; the UI
        # shows the page brand as the visible fallback.
        canonical_brand = brand_id_to_name_lookup.get(brand_id) if brand_id else None

        if product_networks:
            nets = sorted(product_networks)
        else:
            # Step 2: brand-level fallback
            nets = sorted(
                by_brand_lookup.get((brand_norm, row_publisher))
                or by_brand_lookup.get((brand_norm, None))
                or set()
            )

        if not nets:
            expanded.append({**r, "network": None, "brand_id": brand_id, "canonical_brand": canonical_brand})
        else:
            for n in nets:
                expanded.append({**r, "network": n, "brand_id": brand_id, "canonical_brand": canonical_brand})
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
        # Brands without ads data have None for both dates and would otherwise
        # always be filtered out by month overlap. When include_inactive=True
        # we keep them visible even when the month filter is active — the UI
        # will denote them as "not active in period".
        if include_inactive:
            filtered = [
                r for r in filtered
                if not r.get("sem_active") or _row_active_in_month(r, month_range)
            ]
        else:
            filtered = [r for r in filtered if _row_active_in_month(r, month_range)]
    return filtered


@router.get("/brand-coverage/debug-sem-dates")
def brand_coverage_debug_sem_dates(
    publisher: Optional[str] = Query(default=None),
    limit: int = Query(default=100, description="Max rows to return"),
):
    """
    For each (brand, vertical, category, publisher) group, compare:
      - current_start / current_end:  derived from pages_sem_inventory crawl data
                                       (MIN(first_seen) / MAX(last_seen)).
      - proposed_start / proposed_end: derived from Google Ads traffic
                                       (MIN(first_traffic_date) / MAX(last_traffic_date))
                                       across the brand's pages that have ads data.
      - sem_active: false if NO page where the brand appears has any ads data
                    (brand would disappear from default report; togglable in UI).

    The point is to spot-check the move from crawl-based to SEM-based dates
    before flipping the main report.
    """
    dialect = engine.dialect.name
    pub_filter = PUBLISHER_URL_FILTER.get(publisher or "", "")

    if dialect == "sqlite":
        unnest_clause = ", json_each(COALESCE(p.brand_list, '[]')) je"
        brand_col = "je.value"
        join_ps = "LEFT JOIN page_publish_status ps ON ps.url_normalized = p.url_normalized"
        pub_case = PUBLISHER_CASE_SQL.replace("%%", "%")
    else:
        unnest_clause = """
            CROSS JOIN JSON_TABLE(
                COALESCE(p.brand_list, JSON_ARRAY()),
                '$[*]' COLUMNS (brand VARCHAR(255) PATH '$')
            ) AS jt
        """
        brand_col = "jt.brand"
        # Both sides normalized now via pages_sem_inventory.url_normalized.
        # page_publish_status.url_normalized still uses MySQL 8 default
        # (utf8mb4_0900_ai_ci); pages_sem_inventory.url_normalized is
        # utf8mb4_unicode_ci. Coerce here — a separate migration can align
        # them properly later.
        join_ps = (
            "LEFT JOIN page_publish_status ps "
            "ON ps.url_normalized = p.url_normalized COLLATE utf8mb4_0900_ai_ci"
        )
        pub_case = PUBLISHER_CASE_SQL

    sql = f"""
        WITH sampled AS (
            SELECT p.id, p.url, p.url_normalized, p.first_seen, p.last_seen, p.vertical, p.primary_category, p.brand_list
            FROM pages_sem_inventory p
            WHERE p.catalogued = 1
            {pub_filter}
        ),
        appearances AS (
            SELECT
                p.url,
                p.first_seen,
                p.last_seen,
                p.vertical,
                p.primary_category AS category,
                {pub_case} AS publisher,
                {brand_col} AS brand,
                ps.first_traffic_date,
                ps.last_traffic_date
            FROM sampled p
            {unnest_clause}
            {join_ps}
            WHERE {brand_col} IS NOT NULL AND {brand_col} <> ''
        )
        SELECT
            brand,
            vertical,
            category,
            publisher,
            MIN(first_seen)                       AS current_start_date,
            MAX(last_seen)                        AS current_end_date,
            MIN(first_traffic_date)               AS proposed_start_date,
            MAX(last_traffic_date)                AS proposed_end_date,
            COUNT(DISTINCT url)                   AS total_pages,
            COUNT(DISTINCT CASE WHEN last_traffic_date IS NOT NULL THEN url END)
                                                  AS pages_with_ads,
            SUM(CASE WHEN last_traffic_date IS NOT NULL THEN 1 ELSE 0 END)
                                                  AS appearances_with_ads
        FROM appearances
        GROUP BY brand, vertical, category, publisher
        ORDER BY total_pages DESC, brand ASC
        LIMIT :limit
    """

    summary_sql = f"""
        WITH sampled AS (
            SELECT p.id, p.url, p.url_normalized, p.brand_list
            FROM pages_sem_inventory p
            WHERE p.catalogued = 1
            {pub_filter}
        ),
        appearances AS (
            SELECT
                p.url,
                {brand_col} AS brand,
                ps.last_traffic_date
            FROM sampled p
            {unnest_clause}
            {join_ps}
            WHERE {brand_col} IS NOT NULL AND {brand_col} <> ''
        ),
        per_brand AS (
            SELECT
                brand,
                COUNT(DISTINCT url) AS total_pages,
                COUNT(DISTINCT CASE WHEN last_traffic_date IS NOT NULL THEN url END) AS pages_with_ads
            FROM appearances
            GROUP BY brand
        )
        SELECT
            COUNT(*) AS total_brands,
            SUM(CASE WHEN pages_with_ads > 0 THEN 1 ELSE 0 END) AS brands_with_ads,
            SUM(CASE WHEN pages_with_ads = 0 THEN 1 ELSE 0 END) AS brands_without_ads
        FROM per_brand
    """

    def _to_iso(v):
        if v is None:
            return None
        if hasattr(v, "isoformat"):
            return v.isoformat()
        return str(v)

    summary = {
        "total_brands": 0,
        "brands_with_ads": 0,
        "brands_without_ads": 0,
    }
    rows = []

    with get_session() as session:
        try:
            srow = session.execute(text(summary_sql)).mappings().first()
            if srow:
                summary["total_brands"] = int(srow["total_brands"] or 0)
                summary["brands_with_ads"] = int(srow["brands_with_ads"] or 0)
                summary["brands_without_ads"] = int(srow["brands_without_ads"] or 0)
        except Exception as ex:  # noqa: BLE001
            summary["error"] = str(ex)

        result = session.execute(text(sql), {"limit": int(limit)})
        for r in result.mappings():
            sem_active = (r["pages_with_ads"] or 0) > 0
            rows.append({
                "brand": r["brand"],
                "vertical": r["vertical"],
                "category": r["category"],
                "publisher": r["publisher"],
                "current_start_date": _to_iso(r["current_start_date"]),
                "current_end_date": _to_iso(r["current_end_date"]),
                "proposed_start_date": _to_iso(r["proposed_start_date"]),
                "proposed_end_date": _to_iso(r["proposed_end_date"]),
                "total_pages": int(r["total_pages"] or 0),
                "pages_with_ads": int(r["pages_with_ads"] or 0),
                "sem_active": sem_active,
            })

    return {
        "summary": summary,
        "shown": len(rows),
        "rows": rows,
    }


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
    include_inactive: bool = Query(default=False, description="Include brands with no Google Ads activity (hidden by default)"),
):
    rows = _run_brand_coverage(
        publisher, vertical, brand_search, sample_limit, month,
        force_refresh=force_refresh,
        include_inactive=include_inactive,
    )
    return {"items": rows, "total": len(rows)}


@router.get("/brand-coverage/pages")
def brand_coverage_pages(
    brand: str = Query(...),
    publisher: str = Query(...),
    vertical: Optional[str] = Query(default=None),
    category: Optional[str] = Query(default=None),
    sample_limit: Optional[int] = Query(default=None),
    month: Optional[str] = Query(default=None),  # kept for backwards compat; ignored
):
    """Return all distinct URLs for a given (brand, publisher, vertical, category) cell.

    Each row includes BOTH the crawl-based dates (from pages_sem_inventory) AND
    the SEM ads-based dates (from page_publish_status, joined on url_normalized).
    The two answer different questions:
      - crawl first_seen/last_seen: when did our crawler see this brand on this page
      - ads first_traffic_date/last_traffic_date: when did Google Ads send paid
        traffic to this page (regardless of which brands were listed at the time)

    No month filter is applied — the modal should show every page so the count
    matches the report's Pages column. Sort puts ads-active pages first.
    """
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
        join_ps = "LEFT JOIN page_publish_status ps ON ps.url_normalized = p.url_normalized"
        sql = f"""
        WITH sampled AS (
            SELECT p.id, p.page_id, p.url, p.url_normalized, p.first_seen, p.last_seen, p.vertical, p.primary_category, p.brand_list
            FROM pages_sem_inventory p
            WHERE p.catalogued = 1 {pub_filter} {sample_clause}
        )
        SELECT
            p.url,
            MAX(p.page_id) AS page_id,
            MIN(p.first_seen) AS first_seen,
            MAX(p.last_seen) AS last_seen,
            MIN(ps.first_traffic_date) AS first_traffic_date,
            MAX(ps.last_traffic_date) AS last_traffic_date,
            MAX(ps.total_clicks) AS total_clicks
        FROM sampled p, {unnest}
        {join_ps}
        WHERE {brand_col} = :brand
          {vertical_clause}
          {category_clause}
        GROUP BY p.url
        ORDER BY last_traffic_date IS NULL, last_traffic_date DESC, last_seen DESC, p.url ASC
        LIMIT 5000
        """
    else:
        # Collation: page_publish_status uses utf8mb4_0900_ai_ci (MySQL 8 default).
        join_ps = (
            "LEFT JOIN page_publish_status ps "
            "ON ps.url_normalized = p.url_normalized COLLATE utf8mb4_0900_ai_ci"
        )
        sql = f"""
        WITH sampled AS (
            SELECT p.id, p.page_id, p.url, p.url_normalized, p.first_seen, p.last_seen, p.vertical, p.primary_category, p.brand_list
            FROM pages_sem_inventory p
            WHERE p.catalogued = 1 {pub_filter} {sample_clause}
        )
        SELECT
            p.url,
            MAX(p.page_id) AS page_id,
            MIN(p.first_seen) AS first_seen,
            MAX(p.last_seen) AS last_seen,
            MIN(ps.first_traffic_date) AS first_traffic_date,
            MAX(ps.last_traffic_date) AS last_traffic_date,
            MAX(ps.total_clicks) AS total_clicks
        FROM sampled p
        CROSS JOIN JSON_TABLE(
            COALESCE(p.brand_list, JSON_ARRAY()),
            '$[*]' COLUMNS (brand VARCHAR(255) PATH '$')
        ) AS jt
        {join_ps}
        WHERE jt.brand = :brand
          {vertical_clause}
          {category_clause}
        GROUP BY p.url
        ORDER BY (MAX(ps.last_traffic_date) IS NULL), MAX(ps.last_traffic_date) DESC, MAX(p.last_seen) DESC, p.url ASC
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

    urls = []
    seen = set()
    with get_session() as session:
        result = session.execute(text(sql), params)
        for r in result.mappings():
            url = r["url"]
            if url in seen:
                continue
            seen.add(url)
            urls.append({
                "url": url,
                "page_id": r["page_id"],
                "first_seen": _to_iso(r["first_seen"]),
                "last_seen": _to_iso(r["last_seen"]),
                "first_traffic_date": _to_iso(r["first_traffic_date"]),
                "last_traffic_date": _to_iso(r["last_traffic_date"]),
                "total_clicks": int(r["total_clicks"] or 0) if r["total_clicks"] is not None else 0,
                "sem_active": r["last_traffic_date"] is not None,
            })
    return {"items": urls, "total": len(urls)}


@router.get("/brand-coverage.csv")
def brand_coverage_csv(
    publisher: Optional[str] = Query(default=None),
    vertical: Optional[str] = Query(default=None),
    brand_search: Optional[str] = Query(default=None),
    sample_limit: Optional[int] = Query(default=None),
    month: Optional[str] = Query(default=None),
    include_inactive: bool = Query(default=False),
):
    rows = _run_brand_coverage(
        publisher, vertical, brand_search, sample_limit, month,
        include_inactive=include_inactive,
    )

    buf = io.BytesIO()
    buf.write(b"\xef\xbb\xbf")
    text_buf = io.StringIO()
    writer = csv.DictWriter(
        text_buf,
        fieldnames=[
            "brand", "brand_id", "canonical_brand", "vertical", "category", "publisher", "network",
            "start_date", "end_date", "last_seen_date",
            "pages", "pages_with_ads", "sem_active",
        ],
    )
    writer.writeheader()
    for row in rows:
        out = {
            "brand": row.get("brand"),
            "brand_id": row.get("brand_id") or "",
            "canonical_brand": row.get("canonical_brand") or "",
            "vertical": row.get("vertical"),
            "category": row.get("category"),
            "publisher": row.get("publisher"),
            "network": row.get("network") or "",
            "start_date": row.get("start_date"),
            "end_date": row.get("end_date"),
            "last_seen_date": row.get("last_seen_date"),
            "pages": row.get("pages") or 0,
            "pages_with_ads": row.get("pages_with_ads") or 0,
            "sem_active": "yes" if row.get("sem_active") else "no",
        }
        writer.writerow(out)
    buf.write(text_buf.getvalue().encode("utf-8"))
    buf.seek(0)
    return StreamingResponse(
        iter([buf.getvalue()]),
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": "attachment; filename=brand-coverage.csv"},
    )
