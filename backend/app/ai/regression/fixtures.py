"""Regression fixture store.

A fixture is a frozen, approved test case for one page:

    fixtures/<section>/<case_id>.json     # metadata + golden (expected) cards
    fixtures/<section>/<case_id>.html.gz  # the exact HTML, gzipped

The HTML is stored locally and gzipped so the harness runs OFFLINE and
DETERMINISTICALLY — no ScrapingBee credit, no S3 dependency, and immune to
Forbes editing the live page after the golden was approved. The golden cards
come from a human-approved extraction run (`human_review_status = 'pass'`).

Capture needs the DB + archive (to read the approved run and its HTML); load /
list / score are pure filesystem ops, so the harness itself has no live deps.
"""
from __future__ import annotations

import gzip
import json
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional

from .sections import section_for, vertical_for

_FIXTURES_DIR = Path(__file__).resolve().parent / "fixtures"


def fixtures_dir() -> Path:
    return _FIXTURES_DIR


def _case_id_from_url(url: str) -> str:
    """A filesystem-safe, stable id derived from the URL slug + short hash."""
    import hashlib  # noqa: PLC0415
    from urllib.parse import urlparse  # noqa: PLC0415

    path = urlparse(url).path.strip("/")
    slug = path.split("/")[-1] if path else "root"
    slug = "".join(c if c.isalnum() or c in "-_" else "-" for c in slug)[:60] or "page"
    h = hashlib.sha1(url.encode("utf-8")).hexdigest()[:8]
    return f"{slug}-{h}"


def save_fixture(meta: Dict[str, Any], html: str) -> Path:
    """Write a fixture's JSON + gzipped HTML. Returns the JSON path."""
    section = meta["section"]
    case_id = meta["case_id"]
    sec_dir = _FIXTURES_DIR / section
    sec_dir.mkdir(parents=True, exist_ok=True)

    html_name = f"{case_id}.html.gz"
    with gzip.open(sec_dir / html_name, "wt", encoding="utf-8") as fh:
        fh.write(html or "")

    meta = {**meta, "html_file": html_name}
    json_path = sec_dir / f"{case_id}.json"
    json_path.write_text(json.dumps(meta, indent=2, ensure_ascii=False), encoding="utf-8")
    return json_path


def list_fixtures(section: Optional[str] = None) -> List[Dict[str, Any]]:
    """All fixture metadata (without HTML). Optionally filter to one section."""
    if not _FIXTURES_DIR.exists():
        return []
    out: List[Dict[str, Any]] = []
    sections = [section] if section else [p.name for p in _FIXTURES_DIR.iterdir() if p.is_dir()]
    for sec in sections:
        sec_dir = _FIXTURES_DIR / sec
        if not sec_dir.is_dir():
            continue
        for jp in sorted(sec_dir.glob("*.json")):
            try:
                out.append(json.loads(jp.read_text(encoding="utf-8")))
            except Exception:  # noqa: BLE001
                continue
    return out


def delete_fixture(section: str, case_id: str) -> bool:
    """Remove a fixture's JSON + HTML. Returns True if anything was deleted."""
    sec_dir = _FIXTURES_DIR / section
    removed = False
    for name in (f"{case_id}.json", f"{case_id}.html.gz"):
        p = sec_dir / name
        if p.exists():
            p.unlink()
            removed = True
    # Tidy up an empty section directory so the browser doesn't show ghosts.
    try:
        if sec_dir.is_dir() and not any(sec_dir.iterdir()):
            sec_dir.rmdir()
    except OSError:
        pass
    return removed


def load_html(fixture: Dict[str, Any]) -> str:
    """Read and decompress the HTML for a fixture."""
    sec_dir = _FIXTURES_DIR / fixture["section"]
    html_path = sec_dir / fixture["html_file"]
    with gzip.open(html_path, "rt", encoding="utf-8") as fh:
        return fh.read()


def capture_from_run(
    run_id: int,
    *,
    section: Optional[str] = None,
    approved_by: Optional[str] = None,
    notes: Optional[str] = None,
    require_approved: bool = True,
) -> Dict[str, Any]:
    """Build a fixture from a content_beta_runs row.

    Pulls the run's URL + cards (the golden) and re-fetches its HTML from the
    archive so the case can be replayed offline. By default refuses runs that
    aren't human-approved (`human_review_status='pass'`) — golden output must
    be vetted. Returns the saved fixture metadata.

    Requires DB + archive access (lazy-imported so this module imports cleanly
    without them).
    """
    import asyncio  # noqa: PLC0415

    from sqlalchemy import select  # noqa: PLC0415

    from app.models.db import get_session  # noqa: PLC0415
    from app.models.tables import ContentBetaRun  # noqa: PLC0415

    with get_session() as s:
        run = s.get(ContentBetaRun, run_id)
        if run is None:
            raise ValueError(f"run {run_id} not found")
        url = run.url
        cards = list(run.cards or [])
        debug = dict(run.debug or {})
        hrs = run.human_review_status
        if require_approved and hrs != "pass":
            raise ValueError(
                f"run {run_id} is not approved (human_review_status={hrs!r}); "
                f"pass require_approved=False to override"
            )
        approved_by = approved_by or run.human_reviewed_by

    page_type = debug.get("matched_path_page_type")
    vertical = debug.get("matched_path_vertical")
    # "*" means the run fell through to BASE — resolve the real path if we can.
    if (not page_type or page_type == "*") or (not vertical or vertical == "*"):
        try:
            from app.api.routes_content_beta import _lookup_path_for_url  # noqa: PLC0415
            pt, v = _lookup_path_for_url(url)
            page_type = page_type if page_type and page_type != "*" else pt
            vertical = vertical if vertical and vertical != "*" else v
        except Exception:  # noqa: BLE001
            pass

    sec = section or section_for(url, vertical)

    # Pull the HTML (archive-first via fetch_html).
    from app.crawler.scrape import fetch_html  # noqa: PLC0415

    async def _fetch() -> str:
        _status, html, _resolved = await fetch_html(url, render_js=True)
        return html or ""

    html = asyncio.run(_fetch())
    if not html:
        raise ValueError(f"could not fetch HTML for {url} — cannot freeze fixture")

    from app.api.routes_content_beta import _region_from_url  # noqa: PLC0415

    meta = {
        "case_id": _case_id_from_url(url),
        "section": sec,
        "vertical_slug": vertical_for(vertical, url),
        "url": url,
        "page_type": page_type,
        "vertical": vertical,
        "region": _region_from_url(url),
        "expected_cards": cards,
        "source_run_id": run_id,
        "approved_by": approved_by,
        "captured_at": datetime.utcnow().isoformat(),
        "notes": notes,
    }
    save_fixture(meta, html)
    return meta
