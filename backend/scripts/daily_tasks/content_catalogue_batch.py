"""
Content catalogue batch runner (content_pages / content_page_extracts / content_listings).

Used by:
  - scripts/daily_tasks/run_daily_tasks.py (optional task after SEM cataloguing)
  - scripts/test_daily_tasks_content_manual.py (CLI wrapper)

Does not write SEM tables.

Scheduled runs: edit ``CONTENT_CATALOGUE_DEFAULTS`` and ``CATALOGUER_CONCURRENCY`` in
``scripts/daily_tasks/run_daily_tasks.py`` (no env vars required).

Optional env override in ``default_content_catalogue_input_path`` only: ``CONTENT_CATALOGUE_FILE``
if you must point to a custom spreadsheet.
"""

from __future__ import annotations

import asyncio
import csv
import json
import logging
import os
from pathlib import Path
from typing import List, Optional, Set

from sqlalchemy import select

from app.ai.process_content import process_content_url
from app.models.db import get_session
from app.services.daily_tasks_killswitch import DailyTasksKilled, raise_if_daily_tasks_killed
from app.models.tables import ContentPage
from app.utils.canonical import normalize_url

logger = logging.getLogger(__name__)

# Written by :func:`write_content_uncatalogued_queue_csv` / ``--content-catalogue-generate-queue`` (Visit-only CSV)
CONTENT_QUEUE_CSV_NAME = "content_queue_uncatalogued.csv"


def _load_urls_from_excel(fp: Path) -> List[str]:
    import pandas as pd

    xl = pd.ExcelFile(fp)
    if "Sheet2" in xl.sheet_names:
        sheet = "Sheet2"
    elif "urls" in xl.sheet_names:
        sheet = "urls"
    else:
        sheet = xl.sheet_names[0]
    df = pd.read_excel(fp, sheet_name=sheet)
    col = "Visit" if "Visit" in df.columns else ("URL" if "URL" in df.columns else df.columns[0])
    out: List[str] = []
    for v in df[col].dropna():
        u = str(v).strip()
        if u:
            out.append(u)
    return out


def catalogued_normalized_urls() -> Set[str]:
    """Normalized URLs that already have content_pages.catalogued == 1."""
    with get_session() as session:
        rows = session.execute(select(ContentPage.url).where(ContentPage.catalogued == 1)).scalars().all()
    return {normalize_url(u) for u in rows if u}


def collect_urls_from_file(
    file_path: Optional[str] = None,
    *,
    urls_csv: Optional[str] = None,
    urls_positional: Optional[List[str]] = None,
) -> List[str]:
    """
    Load URLs from CSV / XLSX / TXT, optional comma-list and positional URLs.
    Dedupes preserving order. CSV: Visit, URL, url, Url, or first column.
    """
    urls: List[str] = []
    if file_path:
        fp = Path(file_path)
        if not fp.exists():
            raise FileNotFoundError(f"URL file not found: {file_path}")
        if fp.suffix.lower() == ".csv":
            with fp.open("r", encoding="utf-8", newline="") as f:
                reader = csv.DictReader(f)
                for row in reader:
                    if not row:
                        continue
                    raw = (
                        row.get("Visit")
                        or row.get("URL")
                        or row.get("url")
                        or row.get("Url")
                        or next(iter(row.values()), "")
                    )
                    u = (raw or "").strip()
                    if u:
                        urls.append(u)
        elif fp.suffix.lower() in (".xlsx", ".xls"):
            urls.extend(_load_urls_from_excel(fp))
        elif fp.suffix.lower() == ".json":
            raw = fp.read_text(encoding="utf-8")
            payload = json.loads(raw)
            if isinstance(payload, dict):
                raw_urls = payload.get("urls", [])
            elif isinstance(payload, list):
                raw_urls = payload
            else:
                raise ValueError(
                    f"JSON URL file must be {{\"urls\": [...]}} or a bare list; got {type(payload).__name__}"
                )
            for u in raw_urls:
                if isinstance(u, str) and u.strip():
                    urls.append(u.strip())
        else:
            with fp.open("r", encoding="utf-8") as f:
                for line in f:
                    u = line.strip()
                    if u:
                        urls.append(u)

    if urls_csv:
        urls.extend([u.strip() for u in urls_csv.split(",") if u.strip()])
    if urls_positional:
        urls.extend([u.strip() for u in urls_positional if u and u.strip()])

    seen: set[str] = set()
    deduped: List[str] = []
    for u in urls:
        if u not in seen:
            seen.add(u)
            deduped.append(u)
    return deduped


def filter_not_fully_catalogued(urls: List[str]) -> List[str]:
    """Keep URLs that are not content_pages.catalogued==1 (file order)."""
    catalogued = catalogued_normalized_urls()
    return [u for u in urls if normalize_url(u) not in catalogued]


def apply_max_urls(urls: List[str], max_urls: Optional[int]) -> List[str]:
    if max_urls is None or max_urls < 1:
        return urls
    return urls[: int(max_urls)]


async def run_content_catalogue_batch(
    urls: List[str],
    *,
    concurrency: int = 10,
    skip_if_exists: bool = True,
    verbose: bool = True,
    primary_model: Optional[str] = None,
    fallback_model: Optional[str] = None,
    fallback_on_context_error: bool = False,
    extraction_timeout_seconds: Optional[int] = None,
    html_cache_dir: Optional[str] = None,
) -> dict:
    """
    Run process_content_url for each URL with bounded concurrency.

    Returns:
        {
            "total": int,
            "ok": int,
            "failed": int,
            "results": list[{"url", "ok", "result"|"error"}],
        }
    """
    if not urls:
        return {"total": 0, "ok": 0, "failed": 0, "results": []}

    concurrency = max(1, int(concurrency))
    fallback_flag = bool(fallback_on_context_error or fallback_model)
    results: List[dict] = []
    async def run_one(i: int, url: str) -> dict:
        raise_if_daily_tasks_killed()
        if verbose:
            print(f"\n{'=' * 80}\n PROCESSING URL {i + 1}/{len(urls)}: {url}\n{'=' * 80}")
        try:
            res = await process_content_url(
                url,
                skip_if_exists=skip_if_exists,
                primary_model=primary_model,
                fallback_model=fallback_model,
                fallback_on_context_error=fallback_flag,
                extraction_timeout_seconds=extraction_timeout_seconds,
                html_cache_dir=html_cache_dir,
            )
            if verbose:
                print(
                    f"  Status: {res.get('status')} | page_id: {res.get('page_id')} | "
                    f"skipped: {res.get('skipped')}"
                )
            return {"url": url, "ok": True, "result": res}
        except DailyTasksKilled:
            raise
        except Exception as e:
            logger.exception("Content catalogue failed for %s", url)
            if verbose:
                print(f"  ERROR: {e}")
            return {"url": url, "ok": False, "error": str(e)}

    if concurrency == 1:
        for i, url in enumerate(urls):
            results.append(await run_one(i, url))
    else:
        semaphore = asyncio.Semaphore(concurrency)
        slots: list[Optional[dict]] = [None] * len(urls)

        async def run_indexed(i: int, url: str) -> None:
            async with semaphore:
                slots[i] = await run_one(i, url)

        await asyncio.gather(*(run_indexed(i, u) for i, u in enumerate(urls)))
        results = [r for r in slots if r is not None]

    ok = sum(1 for r in results if r.get("ok"))
    return {
        "total": len(results),
        "ok": ok,
        "failed": len(results) - ok,
        "results": results,
    }


async def run_content_catalogue_from_file(
    file_path: Optional[str] = None,
    *,
    max_urls: Optional[int] = None,
    concurrency: int = 10,
    only_uncatalogued: bool = False,
    skip_if_exists: bool = True,
    verbose: bool = True,
    primary_model: Optional[str] = None,
    fallback_model: Optional[str] = None,
    fallback_on_context_error: bool = False,
    extraction_timeout_seconds: Optional[int] = None,
    html_cache_dir: Optional[str] = None,
    urls_csv: Optional[str] = None,
    urls_positional: Optional[List[str]] = None,
) -> dict:
    """
    Load URLs from ``file_path`` (and optional extras), optionally drop already-catalogued,
    cap to ``max_urls``, then run the content catalogue pipeline.
    """
    urls = collect_urls_from_file(
        file_path=file_path,
        urls_csv=urls_csv,
        urls_positional=urls_positional or [],
    )
    if not urls:
        if verbose:
            print("[content batch] No URLs to process (empty file or filter).")
        return {"total": 0, "ok": 0, "failed": 0, "results": []}
    if only_uncatalogued:
        urls = filter_not_fully_catalogued(urls)
    urls = apply_max_urls(urls, max_urls)

    if verbose:
        print(
            f"[content batch] Loaded {len(urls)} URL(s); "
            f"only_uncatalogued={only_uncatalogued} max_urls={max_urls} concurrency={concurrency}"
        )

    return await run_content_catalogue_batch(
        urls,
        concurrency=concurrency,
        skip_if_exists=skip_if_exists,
        verbose=verbose,
        primary_model=primary_model,
        fallback_model=fallback_model,
        fallback_on_context_error=fallback_on_context_error,
        extraction_timeout_seconds=extraction_timeout_seconds,
        html_cache_dir=html_cache_dir,
    )


def default_content_catalogue_input_path() -> Optional[str]:
    """
    Default spreadsheet path: env ``CONTENT_CATALOGUE_FILE`` if set, else first existing file
    among ``Working Finserve URLs - Sheet2`` .xlsx / .xls / .csv under ``scripts/daily_tasks/data/``.

    Returns ``None`` if nothing exists (e.g. Docker image without bundled data). In that case set
    ``CONTENT_CATALOGUE_FILE`` to a real path, ship a .csv in the image, or pass
    ``--no-content-catalogue`` for the scheduled task.
    """
    env_path = (os.environ.get("CONTENT_CATALOGUE_FILE") or "").strip()
    if env_path:
        return env_path
    here = Path(__file__).resolve().parent / "data"
    for name in (
        "Working Finserve URLs - Sheet2.xlsx",
        "Working Finserve URLs - Sheet2.xls",
        "Working Finserve URLs - Sheet2.csv",
    ):
        p = here / name
        if p.is_file():
            return str(p)
    return None


def default_finserve_csv_path() -> Optional[str]:
    """Backward-compatible alias; prefers Excel then CSV under data/."""
    return default_content_catalogue_input_path()


def default_content_queue_csv_path() -> Path:
    """Path for the generated ``Visit``-only queue (uncatalogued content URLs)."""
    return Path(__file__).resolve().parent / "data" / CONTENT_QUEUE_CSV_NAME


def build_uncatalogued_queue_from_source(source_path: str) -> List[str]:
    """
    Load URLs from the Finserve spreadsheet/CSV, then keep only those not yet
    ``content_pages.catalogued == 1`` (same as task 7 with ``only_uncatalogued``).
    Preserves file order, dedupes as :func:`collect_urls_from_file`.
    """
    urls = collect_urls_from_file(source_path)
    return filter_not_fully_catalogued(urls)


def write_content_uncatalogued_queue_csv(urls: List[str], out_path: Optional[Path] = None) -> Path:
    """
    Write a CSV with a ``Visit`` column (one URL per row) for use as task 7 input.
    """
    out = out_path or default_content_queue_csv_path()
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["Visit"])
        w.writeheader()
        for u in urls:
            w.writerow({"Visit": u})
    logger.info("[content] Wrote %s uncatalogued URL(s) to %s", len(urls), out)
    return out
