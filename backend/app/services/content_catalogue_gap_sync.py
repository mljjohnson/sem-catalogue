"""File-based Content Catalogue gap sync (staging → prod without DB peering).

Prod cannot open the staging RDS. Ops flow:

1. **Local (can reach staging)** — export usable det URL list::

     python scripts/database/sync_catalogue_gap_from_staging.py export-urls --region us -o staging_us_urls.json

2. **Prod** — compare that list to this DB (no staging connection)::

     POST /admin/migration/content-catalogue-gap/compare  {urls:[...]} / upload file

3. **Local** — export a package for the missing URLs from staging::

     python scripts/database/sync_catalogue_gap_from_staging.py export-package \\
         --urls-file missing.json -o catalogue_gap_package.json.gz

4. **Prod** — apply the package (new det run ids, looks like local extraction)::

     POST /admin/migration/content-catalogue-gap/apply-package  (multipart file)

Package rows omit staging PKs and ``contexts``. Applied runs use
``engine=deterministic`` + ``cards_returned > 0`` so Content Catalogue / workspace
membership matches a normal det run.
"""
from __future__ import annotations

import gzip
import json
from collections import Counter
from datetime import date, datetime
from pathlib import Path
from typing import Any, Iterable, Optional, Union

from sqlalchemy import select, text
from sqlalchemy.engine import Engine

from app.models.db import get_session
from app.models.tables import ContentPage
from app.services.db_migration import staging_configured, staging_engine, target_engine
from app.services.exclusions import AUTO_EXCLUDED_STATUS_CODES, _rule_matches_page, load_rules

_ENGINE = "deterministic"
_VALID_REGIONS = frozenset({"all", "us", "uk", "ca", "au"})
_PACKAGE_VERSION = 1

_PAGE_INSERT_COLS = (
    "page_id",
    "url",
    "canonical_url",
    "status_code",
    "primary_category",
    "vertical",
    "first_seen",
    "last_seen",
    "sessions",
    "audited_verified_at",
    "catalogued",
    "fpo_count",
    "product_card_count",
    "carousel_card_count",
    "has_promotions",
    "airtable_id",
    "channel",
    "team",
    "brand",
    "page_type",
    "page_status",
    "excluded",
    "excluded_reason",
    "excluded_at",
)

_PAGE_FILL_COLS = (
    "page_id",
    "canonical_url",
    "primary_category",
    "vertical",
    "sessions",
    "audited_verified_at",
    "fpo_count",
    "product_card_count",
    "carousel_card_count",
    "has_promotions",
    "airtable_id",
    "channel",
    "team",
    "brand",
    "page_type",
    "page_status",
)

_RUN_INSERT_COLS = (
    "url",
    "run_at",
    "model_name",
    "engine",
    "contexts_sent",
    "cards_returned",
    "cards",
    "debug",
    "validation",
    "human_review_status",
    "human_reviewed_by",
    "human_reviewed_at",
    "human_review_notes",
)


def _norm_region(region: str | None) -> str:
    r = (region or "us").strip().lower()
    return r if r in _VALID_REGIONS else "us"


def _region_of(url: str | None) -> str:
    u = (url or "").lower()
    for code in ("uk", "ca", "au"):
        if f"/{code}/" in u:
            return code
    return "us"


def _url_in_region(url: str | None, region: str) -> bool:
    if not url:
        return False
    r = _norm_region(region)
    if r == "all":
        return True
    u = url.lower()
    if r in ("uk", "ca", "au"):
        return f"/{r}/" in u
    return "/uk/" not in u and "/ca/" not in u and "/au/" not in u


def _usable_det_urls(engine: Engine) -> set[str]:
    sql = text(
        """
        SELECT DISTINCT url
        FROM content_beta_runs
        WHERE engine = :engine
          AND cards_returned > 0
          AND url IS NOT NULL
          AND url != ''
        """
    )
    with engine.connect() as conn:
        return {str(u) for (u,) in conn.execute(sql, {"engine": _ENGINE}) if u}


def _page_urls(engine: Engine, urls: list[str]) -> set[str]:
    if not urls:
        return set()
    found: set[str] = set()
    chunk = 500
    with engine.connect() as conn:
        for i in range(0, len(urls), chunk):
            batch = urls[i : i + chunk]
            placeholders = ", ".join(f":u{j}" for j in range(len(batch)))
            params = {f"u{j}": u for j, u in enumerate(batch)}
            rows = conn.execute(
                text(f"SELECT url FROM content_pages WHERE url IN ({placeholders})"),
                params,
            ).fetchall()
            found.update(str(r[0]) for r in rows if r[0])
    return found


def _excluded_urls(urls: list[str]) -> set[str]:
    if not urls:
        return set()
    url_set = set(urls)
    excluded: set[str] = set()
    with get_session() as session:
        rules = load_rules(session)
        pages = session.execute(
            select(
                ContentPage.url,
                ContentPage.excluded,
                ContentPage.status_code,
                ContentPage.page_type,
                ContentPage.vertical,
                ContentPage.primary_category,
            ).where(ContentPage.url.in_(list(url_set)))
        ).all()
        for p in pages:
            if p.excluded or p.status_code in AUTO_EXCLUDED_STATUS_CODES:
                excluded.add(p.url)
                continue
            if any(_rule_matches_page(p, r) for r in rules):
                excluded.add(p.url)
    return excluded


def _fetch_pages(engine: Engine, urls: list[str]) -> dict[str, dict[str, Any]]:
    if not urls:
        return {}
    cols = ", ".join(f"`{c}`" for c in _PAGE_INSERT_COLS)
    out: dict[str, dict[str, Any]] = {}
    chunk = 300
    with engine.connect() as conn:
        for i in range(0, len(urls), chunk):
            batch = urls[i : i + chunk]
            placeholders = ", ".join(f":u{j}" for j in range(len(batch)))
            params = {f"u{j}": u for j, u in enumerate(batch)}
            rows = conn.execute(
                text(f"SELECT {cols} FROM content_pages WHERE url IN ({placeholders})"),
                params,
            ).mappings().all()
            for row in rows:
                out[str(row["url"])] = dict(row)
    return out


def _fetch_latest_runs(engine: Engine, urls: list[str]) -> dict[str, dict[str, Any]]:
    if not urls:
        return {}
    cols = ", ".join(f"r.`{c}`" for c in _RUN_INSERT_COLS)
    out: dict[str, dict[str, Any]] = {}
    chunk = 200
    with engine.connect() as conn:
        for i in range(0, len(urls), chunk):
            batch = urls[i : i + chunk]
            placeholders = ", ".join(f":u{j}" for j in range(len(batch)))
            params = {f"u{j}": u for j, u in enumerate(batch)}
            params["engine"] = _ENGINE
            sql = f"""
                SELECT {cols}
                FROM content_beta_runs r
                INNER JOIN (
                    SELECT url, MAX(id) AS max_id
                    FROM content_beta_runs
                    WHERE engine = :engine
                      AND cards_returned > 0
                      AND url IN ({placeholders})
                    GROUP BY url
                ) x ON r.id = x.max_id
            """
            for row in conn.execute(text(sql), params).mappings().all():
                out[str(row["url"])] = dict(row)
    return out


def _json_safe(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, (dict, list)):
        return value
    if isinstance(value, (bytes, bytearray)):
        return json.loads(value.decode("utf-8"))
    if isinstance(value, str):
        try:
            return json.loads(value)
        except (TypeError, ValueError):
            return value
    return value


def _serialize_value(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.isoformat(sep=" ")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, (dict, list)):
        return value
    if isinstance(value, (bytes, bytearray)):
        return json.loads(value.decode("utf-8"))
    return value


def _serialize_row(row: dict[str, Any], cols: tuple[str, ...]) -> dict[str, Any]:
    return {c: _serialize_value(row.get(c)) for c in cols}


def _parse_dt(value: Any) -> Any:
    if value is None or isinstance(value, (datetime, date)):
        return value
    if not isinstance(value, str):
        return value
    s = value.strip()
    if not s:
        return None
    try:
        if "T" in s or " " in s:
            return datetime.fromisoformat(s.replace("Z", "+00:00")).replace(tzinfo=None)
        return date.fromisoformat(s)
    except ValueError:
        return value


def normalize_url_list(urls: Iterable[str] | None) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for u in urls or []:
        if not u:
            continue
        s = str(u).strip()
        if not s or s.startswith("#") or s in seen:
            continue
        seen.add(s)
        out.append(s)
    return out


def parse_url_list_payload(raw: Union[str, bytes, dict, list]) -> list[str]:
    """Accept JSON ``{urls:[...]}``, bare JSON array, or newline text."""
    if isinstance(raw, dict):
        return normalize_url_list(raw.get("urls") or raw.get("missing") or [])
    if isinstance(raw, list):
        return normalize_url_list(raw)
    if isinstance(raw, (bytes, bytearray)):
        text_in = raw.decode("utf-8")
    else:
        text_in = str(raw)
    text_in = text_in.strip()
    if not text_in:
        return []
    if text_in.startswith("{") or text_in.startswith("["):
        data = json.loads(text_in)
        return parse_url_list_payload(data)
    return normalize_url_list(text_in.splitlines())


# ── Local / staging export ───────────────────────────────────────────────────


def export_staging_usable_urls(
    *,
    region: str = "us",
) -> dict[str, Any]:
    """Export usable det catalogue URLs from staging (local machine)."""
    if not staging_configured():
        raise ValueError("STAGING_MYSQL_* env vars required")
    region = _norm_region(region)
    urls = sorted(u for u in _usable_det_urls(staging_engine()) if _url_in_region(u, region))
    by_region = Counter(_region_of(u) for u in urls)
    return {
        "version": _PACKAGE_VERSION,
        "kind": "catalogue_usable_urls",
        "source": "staging",
        "engine": _ENGINE,
        "region": region,
        "exported_at": datetime.utcnow().isoformat(sep=" ") + "Z",
        "count": len(urls),
        "by_region": {k: by_region[k] for k in ("us", "uk", "ca", "au") if by_region.get(k)},
        "urls": urls,
        "definitions": {
            "usable": (
                "content_beta_runs with engine=deterministic and cards_returned > 0 "
                "(same as Content Catalogue /pages)."
            ),
        },
    }


def export_staging_package(
    urls: list[str],
    *,
    region: str = "us",
) -> dict[str, Any]:
    """Build an apply package from staging for the given URLs."""
    if not staging_configured():
        raise ValueError("STAGING_MYSQL_* env vars required")
    region = _norm_region(region)
    urls = normalize_url_list(urls)
    urls = [u for u in urls if _url_in_region(u, region)] if region != "all" else urls

    staging = staging_engine()
    pages = _fetch_pages(staging, urls)
    runs = _fetch_latest_runs(staging, urls)

    items: list[dict[str, Any]] = []
    missing_page = 0
    missing_run = 0
    for url in urls:
        page = pages.get(url)
        run = runs.get(url)
        if not run or int(run.get("cards_returned") or 0) <= 0:
            missing_run += 1
            continue
        if not page:
            missing_page += 1
            page = {
                "page_id": "",
                "url": url,
                "canonical_url": url,
                "status_code": 200,
                "primary_category": None,
                "vertical": None,
                "first_seen": date.today(),
                "last_seen": date.today(),
                "sessions": None,
                "audited_verified_at": None,
                "catalogued": 1,
                "fpo_count": 0,
                "product_card_count": 0,
                "carousel_card_count": 0,
                "has_promotions": False,
                "airtable_id": None,
                "channel": None,
                "team": None,
                "brand": None,
                "page_type": None,
                "page_status": None,
                "excluded": False,
                "excluded_reason": None,
                "excluded_at": None,
            }
        items.append(
            {
                "url": url,
                "page": _serialize_row(page, _PAGE_INSERT_COLS),
                "run": _serialize_row(run, _RUN_INSERT_COLS),
            }
        )

    return {
        "version": _PACKAGE_VERSION,
        "kind": "catalogue_gap_package",
        "source": "staging",
        "engine": _ENGINE,
        "region": region,
        "exported_at": datetime.utcnow().isoformat(sep=" ") + "Z",
        "requested": len(urls),
        "count": len(items),
        "skipped_no_run": missing_run,
        "synthesized_pages": missing_page,
        "items": items,
        "note": (
            "Apply on prod via POST /admin/migration/content-catalogue-gap/apply-package. "
            "Inserts content_pages (upsert) + content_beta_runs with new ids; contexts omitted."
        ),
    }


def write_json_file(path: Union[str, Path], payload: dict[str, Any]) -> Path:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    data = json.dumps(payload, indent=2, default=str).encode("utf-8")
    if str(path).endswith(".gz"):
        with gzip.open(path, "wb") as f:
            f.write(data)
    else:
        path.write_bytes(data)
    return path


def load_json_file(path: Union[str, Path]) -> dict[str, Any]:
    path = Path(path)
    raw = path.read_bytes()
    if str(path).endswith(".gz") or raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    data = json.loads(raw.decode("utf-8"))
    if not isinstance(data, dict):
        raise ValueError("Expected a JSON object")
    return data


def load_package_bytes(raw: bytes) -> dict[str, Any]:
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    data = json.loads(raw.decode("utf-8"))
    if not isinstance(data, dict):
        raise ValueError("Expected a JSON object package")
    return data


# ── Prod: compare list / apply package (no staging) ──────────────────────────


def compare_url_list(
    urls: list[str],
    *,
    region: str = "all",
    sample_limit: int = 50,
    include_urls: bool = False,
    max_urls: int = 20000,
) -> dict[str, Any]:
    """Compare an uploaded staging URL list against this target DB."""
    region = _norm_region(region)
    sample_limit = max(0, min(int(sample_limit), 500))
    max_urls = max(1, min(int(max_urls), 20000))

    urls = normalize_url_list(urls)
    if region != "all":
        urls = [u for u in urls if _url_in_region(u, region)]

    target = target_engine()
    prod_usable = _usable_det_urls(target)
    missing = sorted(u for u in urls if u not in prod_usable)
    already = len(urls) - len(missing)

    prod_pages = _page_urls(target, missing)
    page_missing = [u for u in missing if u not in prod_pages]
    page_exists_no_cards = [u for u in missing if u in prod_pages]
    prod_excluded = _excluded_urls(page_exists_no_cards)
    by_region = Counter(_region_of(u) for u in missing)

    sample = [
        {
            "url": u,
            "region": _region_of(u),
            "bucket": "page_missing" if u not in prod_pages else "page_exists_no_cards",
            "prod_excluded": u in prod_excluded,
        }
        for u in missing[:sample_limit]
    ]

    out: dict[str, Any] = {
        "region": region,
        "counts": {
            "input_urls": len(urls),
            "already_usable_on_prod": already,
            "missing": len(missing),
            "page_missing": len(page_missing),
            "page_exists_no_cards": len(page_exists_no_cards),
            "prod_excluded": len(prod_excluded),
            "prod_usable_total": len(prod_usable),
        },
        "by_region": {k: by_region[k] for k in ("us", "uk", "ca", "au") if by_region.get(k)},
        "sample": sample,
        "definitions": {
            "input": "URLs from staging usable-list export (det + cards_returned > 0).",
            "missing": "Input URL with no usable det cards on this DB yet.",
            "next": (
                "Export a package for missing URLs from staging locally, then "
                "POST /admin/migration/content-catalogue-gap/apply-package."
            ),
        },
    }
    if include_urls:
        capped = missing[:max_urls]
        out["urls"] = capped
        out["urls_truncated"] = len(missing) > len(capped)
        out["urls_returned"] = len(capped)
        out["page_missing_urls"] = page_missing[:max_urls]
        out["page_exists_no_cards_urls"] = page_exists_no_cards[:max_urls]
    return out


def _blank(val: Any) -> bool:
    if val is None:
        return True
    if isinstance(val, str) and not val.strip():
        return True
    return False


def _upsert_page(conn, page: dict[str, Any], *, exists: bool) -> str:
    url = page["url"]
    row = dict(page)
    for key in ("first_seen", "last_seen", "audited_verified_at", "excluded_at"):
        if key in row:
            row[key] = _parse_dt(row[key])

    if not exists:
        row["catalogued"] = 1
        if row.get("canonical_url") in (None, ""):
            row["canonical_url"] = url
        if row.get("status_code") is None:
            row["status_code"] = 200
        if row.get("first_seen") is None:
            row["first_seen"] = date.today()
        if row.get("last_seen") is None:
            row["last_seen"] = date.today()
        if row.get("excluded") is None:
            row["excluded"] = False
        cols = [c for c in _PAGE_INSERT_COLS if c in row]
        col_sql = ", ".join(f"`{c}`" for c in cols)
        val_sql = ", ".join(f":{c}" for c in cols)
        conn.execute(text(f"INSERT INTO content_pages ({col_sql}) VALUES ({val_sql})"), row)
        return "inserted_page"

    sets = ["`catalogued` = 1"]
    params: dict[str, Any] = {"url": url}
    prod = conn.execute(
        text(
            "SELECT "
            + ", ".join(f"`{c}`" for c in _PAGE_FILL_COLS)
            + " FROM content_pages WHERE url = :url LIMIT 1"
        ),
        {"url": url},
    ).mappings().first()
    if not prod:
        return _upsert_page(conn, page, exists=False)

    for c in _PAGE_FILL_COLS:
        if _blank(prod.get(c)) and not _blank(row.get(c)):
            sets.append(f"`{c}` = :{c}")
            params[c] = row[c]
    conn.execute(
        text(f"UPDATE content_pages SET {', '.join(sets)} WHERE url = :url"),
        params,
    )
    return "updated_page"


def _insert_run(conn, run: dict[str, Any]) -> int:
    row = {c: run.get(c) for c in _RUN_INSERT_COLS}
    row["engine"] = _ENGINE
    row["cards"] = _json_safe(row.get("cards")) or []
    row["debug"] = _json_safe(row.get("debug")) or {}
    row["validation"] = _json_safe(row.get("validation"))
    row["run_at"] = _parse_dt(row.get("run_at")) or datetime.utcnow()
    row["human_reviewed_at"] = _parse_dt(row.get("human_reviewed_at"))
    # Mark sync provenance inside debug without breaking consumers.
    if isinstance(row["debug"], dict):
        dbg = dict(row["debug"])
        dbg.setdefault("status", "complete")
        dbg["engine"] = _ENGINE
        dbg["synced_from_staging_package"] = True
        row["debug"] = dbg
    if row.get("cards_returned") is None:
        row["cards_returned"] = len(row["cards"]) if isinstance(row["cards"], list) else 0
    if int(row.get("cards_returned") or 0) <= 0:
        raise ValueError(f"package run for {row.get('url')} has no cards")

    cols = list(_RUN_INSERT_COLS)
    col_sql = ", ".join(f"`{c}`" for c in cols)
    val_sql = ", ".join(f":{c}" for c in cols)
    result = conn.execute(
        text(f"INSERT INTO content_beta_runs ({col_sql}) VALUES ({val_sql})"),
        row,
    )
    return int(result.lastrowid or 0)


def apply_catalogue_package(
    package: dict[str, Any],
    *,
    apply: bool = False,
    max_urls: int = 500,
    sample_limit: int = 30,
) -> dict[str, Any]:
    """Apply an exported staging package onto this target DB."""
    kind = package.get("kind")
    if kind != "catalogue_gap_package":
        raise ValueError(f"Expected kind=catalogue_gap_package, got {kind!r}")
    items = package.get("items") or []
    if not isinstance(items, list):
        raise ValueError("package.items must be a list")

    max_urls = max(1, min(int(max_urls), 5000))
    sample_limit = max(0, min(int(sample_limit), 200))
    to_process = items[:max_urls]

    preview = {
        "apply": bool(apply),
        "package_region": package.get("region"),
        "package_count": len(items),
        "will_process": len(to_process),
        "truncated": len(items) > len(to_process),
        "exported_at": package.get("exported_at"),
        "sample_urls": [it.get("url") for it in to_process[:sample_limit]],
    }
    if not apply:
        return {
            **preview,
            "inserted_pages": 0,
            "updated_pages": 0,
            "inserted_runs": 0,
            "skipped": 0,
            "errors": [],
            "message": "Dry-run only. Pass apply=true to write pages + det runs.",
        }

    target = target_engine()
    prod_usable = _usable_det_urls(target)
    inserted_pages = updated_pages = inserted_runs = skipped = 0
    errors: list[dict[str, str]] = []
    results: list[dict[str, Any]] = []

    with target.connect() as conn:
        for it in to_process:
            url = (it.get("url") or "").strip()
            page = it.get("page") or {}
            run = it.get("run") or {}
            if not url:
                skipped += 1
                continue
            if url in prod_usable:
                skipped += 1
                results.append({"url": url, "action": "skipped", "reason": "already_usable"})
                continue
            if not run or int(run.get("cards_returned") or 0) <= 0:
                skipped += 1
                errors.append({"url": url, "error": "package_item_missing_run"})
                continue
            page = dict(page)
            page["url"] = url
            run = dict(run)
            run["url"] = url
            try:
                with conn.begin():
                    live = conn.execute(
                        text("SELECT 1 FROM content_pages WHERE url = :url LIMIT 1"),
                        {"url": url},
                    ).first()
                    page_action = _upsert_page(conn, page, exists=live is not None)
                    new_id = _insert_run(conn, run)
                if page_action == "inserted_page":
                    inserted_pages += 1
                else:
                    updated_pages += 1
                inserted_runs += 1
                prod_usable.add(url)
                results.append(
                    {"url": url, "action": "synced", "page": page_action, "run_id": new_id}
                )
            except Exception as e:  # noqa: BLE001
                errors.append({"url": url, "error": str(e)[:300]})
                results.append({"url": url, "action": "error", "reason": str(e)[:300]})

    return {
        **preview,
        "inserted_pages": inserted_pages,
        "updated_pages": updated_pages,
        "inserted_runs": inserted_runs,
        "skipped": skipped,
        "errors": errors[:100],
        "error_count": len(errors),
        "results_sample": results[:sample_limit],
        "message": (
            f"Synced {inserted_runs} run(s): "
            f"{inserted_pages} page insert(s), {updated_pages} page update(s), "
            f"{skipped} skipped, {len(errors)} error(s)."
        ),
    }


# ── Optional live staging path (only when STAGING_MYSQL_* is available) ──────


def list_catalogue_url_gap(
    *,
    region: str = "us",
    sample_limit: int = 50,
    include_urls: bool = False,
    max_urls: int = 5000,
) -> dict[str, Any]:
    """Live staging↔target diff. Prefer file-based compare when prod has no staging access."""
    if not staging_configured():
        raise ValueError(
            "STAGING_MYSQL_* not configured. Use file-based flow: export-urls from "
            "staging locally, then POST /admin/migration/content-catalogue-gap/compare."
        )
    region = _norm_region(region)
    staging_urls = sorted(
        u for u in _usable_det_urls(staging_engine()) if _url_in_region(u, region)
    )
    return compare_url_list(
        staging_urls,
        region="all",  # already region-filtered
        sample_limit=sample_limit,
        include_urls=include_urls,
        max_urls=max_urls,
    )
