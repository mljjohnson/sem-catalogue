"""Google indexability for content_pages (S3 archive noindex + Excel import).

Rules (aligned with scripts/check_noindex_s3.py):
  * Look at meta tags named robots / googlebot / googlebot-news.
  * If any content contains ``noindex`` → not indexable (False).
  * Else, if HTML was fetched → indexable (True).
  * S3 miss / error → leave the row unchanged (caller counts as skipped).
"""
from __future__ import annotations

import logging
import re
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
from html import unescape
from pathlib import Path
from typing import Any, BinaryIO, Iterable, Optional

import pandas as pd
from sqlalchemy import bindparam, or_, select, text

from app.models.db import get_bg_session, get_session
from app.models.tables import ContentPage
from app.utils.canonical import normalize_url
from app.utils.s3_utils import ARCHIVE_HIT, fetch_html_from_s3_ex

logger = logging.getLogger(__name__)

_META_RE = re.compile(r"<meta\b[^>]*>", re.IGNORECASE)
_ATTR_RE = re.compile(
    r'([a-zA-Z-]+)\s*=\s*"([^"]*)"|([a-zA-Z-]+)\s*=\s*\'([^\']*)\''
)

# Google-facing robots directives (not Bing/Yahoo).
_GOOGLE_ROBOTS_NAMES = frozenset({"robots", "googlebot", "googlebot-news"})

_URL_COL_CANDIDATES = (
    "url",
    "page url",
    "page_url",
    "canonical_url",
    "canonical url",
    "link",
)
_FLAG_COL_CANDIDATES = (
    "is_indexable",
    "is indexable",
    "is indexable to google",
    "indexable",
    "google_indexable",
    "google indexable",
    "index",
    "noindex",  # inverted: 1 means NOT indexable
)


def _parse_attrs(tag: str) -> dict[str, str]:
    attrs: dict[str, str] = {}
    for m in _ATTR_RE.finditer(tag):
        key = (m.group(1) or m.group(3) or "").lower()
        val = m.group(2) if m.group(2) is not None else (m.group(4) or "")
        attrs[key] = unescape(val)
    return attrs


def find_google_robots_meta(html: str) -> list[tuple[str, str]]:
    """Return (name, content) for Google-relevant robots meta tags."""
    found: list[tuple[str, str]] = []
    for m in _META_RE.finditer(html or ""):
        attrs = _parse_attrs(m.group(0))
        name = attrs.get("name", "").lower()
        if name in _GOOGLE_ROBOTS_NAMES:
            found.append((name, attrs.get("content", "")))
    return found


def html_is_indexable_to_google(html: str) -> bool:
    """True unless a Google robots meta content includes noindex."""
    for _, content in find_google_robots_meta(html):
        if "noindex" in (content or "").lower():
            return False
    return True


def indexability_from_s3(url: str) -> tuple[Optional[bool], str]:
    """Fetch archived HTML and decide indexability.

    Returns ``(value, status)`` where status is hit | miss | error.
    ``value`` is None on miss/error.
    """
    html, _lm, status, detail = fetch_html_from_s3_ex(url)
    if status != ARCHIVE_HIT or not html:
        return None, status if status else "miss"
    try:
        return html_is_indexable_to_google(html), "hit"
    except Exception as e:  # noqa: BLE001
        logger.warning("indexability parse failed for %s: %s", url, e)
        return None, "error"


def _norm_header(h: Any) -> str:
    return re.sub(r"\s+", " ", str(h or "").strip().lower())


def _pick_column(columns: Iterable[str], candidates: tuple[str, ...]) -> Optional[str]:
    cols = list(columns)
    by_norm = {_norm_header(c): c for c in cols}
    for cand in candidates:
        if cand in by_norm:
            return by_norm[cand]
    # substring fallback
    for cand in candidates:
        for n, orig in by_norm.items():
            if cand in n:
                return orig
    return None


def _parse_flag(raw: Any, *, inverted_noindex_col: bool) -> Optional[bool]:
    if raw is None or (isinstance(raw, float) and pd.isna(raw)):
        return None
    if isinstance(raw, bool):
        val = raw
    elif isinstance(raw, (int, float)):
        val = bool(int(raw))
    else:
        s = str(raw).strip().lower()
        if s in ("1", "true", "yes", "y", "indexable", "index"):
            val = True
        elif s in ("0", "false", "no", "n", "not indexable", "noindex"):
            val = False
        else:
            return None
    if inverted_noindex_col:
        # Column named noindex: 1 = has noindex = NOT indexable
        return not val
    return val


def read_indexability_table(path_or_buf: str | Path | BinaryIO) -> pd.DataFrame:
    """Load Excel/CSV into a dataframe (first sheet for Excel)."""
    name = ""
    if isinstance(path_or_buf, (str, Path)):
        name = str(path_or_buf).lower()
        if name.endswith((".xlsx", ".xls")):
            return pd.read_excel(path_or_buf, engine="openpyxl")
        return pd.read_csv(path_or_buf)
    # Upload buffer — sniff by trying Excel first
    try:
        return pd.read_excel(path_or_buf, engine="openpyxl")
    except Exception:
        if hasattr(path_or_buf, "seek"):
            path_or_buf.seek(0)
        return pd.read_csv(path_or_buf)


def rows_from_dataframe(df: pd.DataFrame) -> list[tuple[str, bool]]:
    """Extract (url, is_indexable) pairs from a flexible-schema dataframe."""
    if df is None or df.empty:
        return []
    url_col = _pick_column(df.columns, _URL_COL_CANDIDATES)
    flag_col = _pick_column(df.columns, _FLAG_COL_CANDIDATES)
    if not url_col or not flag_col:
        raise ValueError(
            "Spreadsheet must include a URL column and an indexability column "
            f"(tried urls={_URL_COL_CANDIDATES}, flags={_FLAG_COL_CANDIDATES}). "
            f"Found columns: {list(df.columns)}"
        )
    inverted = _norm_header(flag_col) in ("noindex",) or _norm_header(flag_col).endswith(
        "noindex"
    )
    out: list[tuple[str, bool]] = []
    for _, row in df.iterrows():
        raw_url = row.get(url_col)
        if raw_url is None or (isinstance(raw_url, float) and pd.isna(raw_url)):
            continue
        url = str(raw_url).strip()
        if not url or url.lower() in ("url", "nan"):
            continue
        flag = _parse_flag(row.get(flag_col), inverted_noindex_col=inverted)
        if flag is None:
            continue
        out.append((url, flag))
    return out


def _build_url_index(session) -> dict[str, list[int]]:
    """normalize_url(url|canonical) → content_pages.id list."""
    index: dict[str, list[int]] = {}
    rows = session.execute(
        select(ContentPage.id, ContentPage.url, ContentPage.canonical_url)
    ).all()
    for pid, url, canon in rows:
        for candidate in (url, canon):
            if not candidate:
                continue
            try:
                key = normalize_url(str(candidate))
            except Exception:  # noqa: BLE001
                key = str(candidate).strip().lower().rstrip("/")
            if not key:
                continue
            index.setdefault(key, []).append(int(pid))
    return index


def persist_indexability_from_html(
    url: str,
    html: str,
    *,
    source: str = "catalogue",
) -> Optional[bool]:
    """Set ``content_pages.is_indexable`` from already-fetched page HTML.

    Intended to run during content catalogue / re-catalogue (same HTML as the
    extractor), not as a separate S3 crawl. Best-effort: never raises.
    Returns the computed flag, or None if the page row was not found / no html.
    """
    if not url or not html:
        return None
    try:
        flag = html_is_indexable_to_google(html)
    except Exception as e:  # noqa: BLE001
        logger.warning("indexability parse failed for %s: %s", url, e)
        return None
    try:
        key = normalize_url(url)
    except Exception:  # noqa: BLE001
        key = url
    now = datetime.utcnow()
    src = (source or "catalogue")[:32]
    try:
        # Background extract path: use bg pool so catalogue never starves foreground.
        session_factory = get_bg_session if source == "catalogue" else get_session
        with session_factory() as session:
            page = session.execute(
                select(ContentPage).where(ContentPage.url == key).limit(1)
            ).scalar_one_or_none()
            if page is None and key != url:
                page = session.execute(
                    select(ContentPage).where(ContentPage.url == url).limit(1)
                ).scalar_one_or_none()
            if page is None:
                return None
            page.is_indexable = bool(flag)
            page.indexable_checked_at = now
            page.indexable_source = src
            session.commit()
            return bool(flag)
    except Exception as e:  # noqa: BLE001
        logger.warning("could not persist indexability for %s: %s", url, e)
        return None


def apply_indexability_rows(
    pairs: list[tuple[str, bool]],
    *,
    dry_run: bool = False,
    source: str = "import",
) -> dict[str, Any]:
    """Match URL→is_indexable pairs onto content_pages and optionally write.

    Matching uses ``normalize_url`` against both ``url`` and ``canonical_url``.
    Writes use batched UPDATEs (not per-row ORM loads) so large imports stay
    tolerable over VPN latency.
    """
    now = datetime.utcnow()
    updated = 0
    matched_urls = 0
    unmatched: list[str] = []
    invalid = 0
    # id -> flag (last match wins if a page maps from multiple URLs)
    by_id: dict[int, bool] = {}

    with get_session() as session:
        index = _build_url_index(session)

    for raw_url, flag in pairs:
        try:
            key = normalize_url(raw_url)
        except Exception:  # noqa: BLE001
            invalid += 1
            continue
        ids = index.get(key) or []
        if not ids:
            unmatched.append(raw_url)
            continue
        matched_urls += 1
        for pid in ids:
            by_id[pid] = bool(flag)

    updated = len(by_id)
    if dry_run or not by_id:
        return {
            "dry_run": dry_run,
            "rows_in_file": len(pairs),
            "matched_urls": matched_urls,
            "updated_pages": updated,
            "unmatched_urls": len(unmatched),
            "unmatched_sample": unmatched[:25],
            "invalid_rows": invalid,
            "source": source,
            "checked_at": now.isoformat() + "Z",
        }

    src = (source or "import")[:32]
    # Chunk UPDATEs: one statement per (flag) cohort per batch of ids.
    true_ids = [pid for pid, flag in by_id.items() if flag]
    false_ids = [pid for pid, flag in by_id.items() if not flag]
    chunk = 500
    with get_session() as session:
        for flag, ids in ((True, true_ids), (False, false_ids)):
            for i in range(0, len(ids), chunk):
                batch = ids[i : i + chunk]
                session.execute(
                    text(
                        "UPDATE content_pages SET is_indexable = :flag, "
                        "indexable_checked_at = :checked_at, "
                        "indexable_source = :source "
                        "WHERE id IN :ids"
                    ).bindparams(
                        bindparam("ids", expanding=True),
                    ),
                    {
                        "flag": 1 if flag else 0,
                        "checked_at": now,
                        "source": src,
                        "ids": batch,
                    },
                )
        session.commit()

    return {
        "dry_run": dry_run,
        "rows_in_file": len(pairs),
        "matched_urls": matched_urls,
        "updated_pages": updated,
        "unmatched_urls": len(unmatched),
        "unmatched_sample": unmatched[:25],
        "invalid_rows": invalid,
        "source": source,
        "checked_at": now.isoformat() + "Z",
    }


def apply_indexability_file(
    path_or_buf: str | Path | BinaryIO,
    *,
    dry_run: bool = False,
    source: str = "import",
) -> dict[str, Any]:
    df = read_indexability_table(path_or_buf)
    pairs = rows_from_dataframe(df)
    result = apply_indexability_rows(pairs, dry_run=dry_run, source=source)
    result["columns"] = list(df.columns)
    return result


def sync_indexability_from_s3(
    *,
    limit: Optional[int] = None,
    concurrency: int = 8,
    only_stale_days: Optional[int] = None,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Refresh ``is_indexable`` from the S3 HTML archive for content_pages.

    By default scans every non-excluded page. Pass ``only_stale_days`` to skip
    rows checked within that many days.
    """
    raise_if_killed = None
    try:
        from app.services.daily_tasks_killswitch import raise_if_daily_tasks_killed

        raise_if_killed = raise_if_daily_tasks_killed
    except Exception:  # noqa: BLE001
        pass

    with get_session() as session:
        stmt = select(ContentPage.id, ContentPage.url).where(
            ContentPage.excluded.is_(False)
        )
        if only_stale_days is not None and only_stale_days >= 0:
            cutoff = datetime.utcnow() - timedelta(days=int(only_stale_days))
            stmt = stmt.where(
                or_(
                    ContentPage.indexable_checked_at.is_(None),
                    ContentPage.indexable_checked_at < cutoff,
                )
            )
        stmt = stmt.order_by(ContentPage.id.asc())
        if limit is not None and limit > 0:
            stmt = stmt.limit(int(limit))
        targets = [(int(r.id), r.url) for r in session.execute(stmt).all() if r.url]

    stats = {
        "scanned": 0,
        "updated": 0,
        "unchanged": 0,
        "s3_hit": 0,
        "s3_miss": 0,
        "s3_error": 0,
        "indexable_true": 0,
        "indexable_false": 0,
        "dry_run": dry_run,
        "targets": len(targets),
    }
    if not targets:
        return stats

    now = datetime.utcnow()
    updates: list[tuple[int, bool]] = []

    def _one(item: tuple[int, str]) -> tuple[int, Optional[bool], str]:
        pid, url = item
        val, status = indexability_from_s3(url)
        return pid, val, status

    conc = max(1, min(int(concurrency or 8), 32))
    with ThreadPoolExecutor(max_workers=conc) as pool:
        futs = {pool.submit(_one, t): t for t in targets}
        for i, fut in enumerate(as_completed(futs), start=1):
            if raise_if_killed and i % 50 == 0:
                raise_if_killed()
            pid, val, status = fut.result()
            stats["scanned"] += 1
            if status == "hit" and val is not None:
                stats["s3_hit"] += 1
                if val:
                    stats["indexable_true"] += 1
                else:
                    stats["indexable_false"] += 1
                updates.append((pid, val))
            elif status == "miss":
                stats["s3_miss"] += 1
            else:
                stats["s3_error"] += 1
            if i % 200 == 0:
                logger.info(
                    "indexability S3 progress %s/%s hit=%s miss=%s",
                    i,
                    len(targets),
                    stats["s3_hit"],
                    stats["s3_miss"],
                )

    if dry_run:
        stats["updated"] = len(updates)
        return stats

    # Batch write
    with get_session() as session:
        by_id = {pid: flag for pid, flag in updates}
        if by_id:
            pages = session.execute(
                select(ContentPage).where(ContentPage.id.in_(list(by_id.keys())))
            ).scalars().all()
            for page in pages:
                new_val = by_id.get(int(page.id))
                if new_val is None:
                    continue
                if page.is_indexable is not None and bool(page.is_indexable) == bool(new_val):
                    page.indexable_checked_at = now
                    page.indexable_source = "s3"
                    stats["unchanged"] += 1
                else:
                    page.is_indexable = bool(new_val)
                    page.indexable_checked_at = now
                    page.indexable_source = "s3"
                    stats["updated"] += 1
            session.commit()

    return stats
