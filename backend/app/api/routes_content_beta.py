"""
Beta extraction API routes.

GET  /content-api/runs          — list the N most recent beta runs
GET  /content-api/runs/{id}     — single run detail
POST /content-api/runs/seed     — seed DB from the two saved JSON fixtures
"""

from __future__ import annotations

import asyncio
import threading
import csv
import io
import json
import os
import random
import re
import time
import uuid
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Optional

import sqlalchemy as sa
from fastapi import APIRouter, BackgroundTasks, Depends, File, HTTPException, Query, Response, UploadFile
from fastapi.responses import StreamingResponse
from pydantic import BaseModel
from sqlalchemy import select, func, and_, or_, text, update

from loguru import logger

from app.core.config import settings
from app.models.db import get_session, get_bg_session
from app.models.tables import ContentBetaRun, ContentBetaReviewPool, ContentPage
from app.services.exclusions import apply_not_excluded, load_rules
from app.utils.canonical import normalize_url
from app.utils.forbes_consent import is_consent_gate_for
from app.utils.user_auth import extract_user_info

router = APIRouter(prefix="/content-api")


# Proxy country for cataloguing fetches. Forbes bounces non-US proxies to its
# cookie-consent gate. The content catalogue covers US pages, so pin the
# geography; the extraction redirect guards below also distinguish this gate
# from a real redirect.
CONTENT_FETCH_COUNTRY = "us"


def _redirect_disposition(
    url: str,
    status_code: int | None,
    location: str | None,
) -> str | None:
    """Classify a redirect as a same-page consent gate or a real redirect."""
    if not status_code or not (300 <= status_code < 400):
        return None
    return "consent_gate" if is_consent_gate_for(location or "", url) else "redirect"


def _consent_gate_failure() -> dict[str, Any]:
    """Terminal run fields when the US-proxy retry is still consent-gated."""
    return {
        "status": "failed",
        "error": "Forbes consent gate blocked the fetch (US-proxy retry also gated)",
        "consent_gated": True,
    }


# Mobile + desktop renders of the same Forbes table produce two cards per
# product row (one with card_type=table_widget_mob, one with table_widget_desk).
# Visually they're the same thing, and the runs UI already collapses them in
# `cardsByType`. The status badge ("X cards") should agree, so we use this
# helper anywhere we expose a user-facing total.
_TABLE_WIDGET_VARIANTS = {"table_widget", "table_widget_mob", "table_widget_desk"}


def _cards_for_validation(cards: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Filter the cards array for vision validation.

    Mobile and desktop renders of a comparison table contain the same rows
    (same brands, same products, same CTA text) — sending both to the
    vision model causes it to flag the redundant set as "extra cards" or
    waste tokens quibbling about mobile variants that aren't actually
    visible on the desktop screenshot we capture.

    Rule: drop every `table_widget_mob` card. If a row has both mob + desk
    variants, the desk version stays. If a row was only ever extracted as
    `table_widget_mob` (rare; would mean the mobile DOM is the only render
    that fired), it would be skipped — acceptable because a desktop
    screenshot wouldn't show it either.
    """
    return [c for c in (cards or []) if (c.get("card_type") or "") != "table_widget_mob"]


def _table_dedupe_key(card: dict[str, Any]) -> str:
    """Identity key for collapsing mobile/desktop table_widget renders."""
    item_id = (card.get("item_id") or "").strip().lower()
    if item_id:
        return item_id
    return (
        f"{(card.get('brand_name') or '').lower()}|"
        f"{(card.get('product_name') or '').lower()}|"
        f"{card.get('position')}"
    )


def _dedupe_export_cards(cards: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Collapse table_widget_mob + table_widget_desk into one card (UI parity)."""
    seen_table_keys: set[str] = set()
    out: list[dict[str, Any]] = []
    for c in cards or []:
        ct = (c.get("card_type") or "").strip().lower()
        if ct in _TABLE_WIDGET_VARIANTS:
            key = _table_dedupe_key(c)
            if key in seen_table_keys:
                continue
            seen_table_keys.add(key)
        out.append(c)
    return out


def _deduped_card_count(cards: list[dict[str, Any]]) -> int:
    """Count cards but collapse table_widget_mob + table_widget_desk variants
    that represent the same product row into one. Keys on item_id when present
    (the data-ecom-product itemId), otherwise on (brand, product, position) —
    same fallback the frontend uses in cardsByType.
    """
    return len(_dedupe_export_cards(cards))


def _card_type_counts(cards: list[dict[str, Any]]) -> dict[str, int]:
    """Per-card-type tallies for the page list 'Widgets' column.

    Normalises every table_widget_* variant to "table_widget" (matching the
    list/export endpoints). Stored on the run's debug at catalogue time so the
    consumer /pages list can render widget counts WITHOUT loading the full (and
    very large, ~40MB across all pages) cards JSON over the VPN on every call.
    """
    counts: dict[str, int] = {}
    for c in cards or []:
        ct = (c.get("card_type") or "").strip()
        if ct.startswith("table_widget"):
            ct = "table_widget"
        if ct:
            counts[ct] = counts.get(ct, 0) + 1
    return counts


def _card_networks(cards: list[dict[str, Any]]) -> list[str]:
    """Distinct affiliate networks present across a run's cards.

    Stored on the run's debug at catalogue time (alongside card_type_counts) so
    the consumer /pages list can filter + facet by network WITHOUT loading the
    full cards JSON. The set is tiny (a handful of network names), so it adds
    negligible weight to the debug blob the fast path already loads per row.
    """
    seen: set[str] = set()
    for c in cards or []:
        net = (c.get("network") or "").strip()
        if net:
            seen.add(net)
    return sorted(seen)


def _card_link_urls(card: dict[str, Any]) -> list[str]:
    """Every link URL on a card across all link buckets (image/name/buttons/
    phone/other). Used for the affiliate-link substring search."""
    urls: list[str] = []

    def _add(obj: Any) -> None:
        if isinstance(obj, dict):
            u = obj.get("url")
            if u:
                urls.append(str(u))

    _add(card.get("image_link"))
    _add(card.get("name_link"))
    for bucket in ("button_links", "phone_links", "other_links"):
        for lk in (card.get(bucket) or []):
            _add(lk)
    return urls


def _primary_affiliate_link(card: dict[str, Any]) -> tuple[str, str]:
    """Best single affiliate (monetised) link for a card → (url, link_type).

    Prefers the first *external* link in priority order name → button → image,
    which is the one most useful for the PCS product-creation use case. Falls
    back to the first link of any type if none are flagged external.
    """
    candidates: list[dict[str, Any]] = []
    nl = card.get("name_link")
    if isinstance(nl, dict):
        candidates.append(nl)
    for lk in (card.get("button_links") or []):
        if isinstance(lk, dict):
            candidates.append(lk)
    il = card.get("image_link")
    if isinstance(il, dict):
        candidates.append(il)

    for c in candidates:
        if (c.get("link_type") or "").strip().lower() == "external" and c.get("url"):
            return str(c.get("url")), "external"
    for c in candidates:
        if c.get("url"):
            return str(c.get("url")), (c.get("link_type") or "")
    return "", ""


def _norm_component(card_type: Any) -> str:
    """Normalise a card_type to its component family (table_widget_* collapse)."""
    ct = (card_type or "").strip() if isinstance(card_type, str) else ""
    if ct.startswith("table_widget"):
        ct = "table_widget"
    return ct


def _is_numeric_pid(pid: Any) -> bool:
    """A real product PID is the numeric data-ecom-product itemId.

    Some catalogued elements (e.g. CTA builders, certain table cells) carry a
    free-text label in the item_id slot like "Compare Rates and Save on Your
    Auto Loan" — those are not products and must be excluded from the PID
    report. Rule: the PID is real iff it is all digits.
    """
    if not isinstance(pid, str):
        return False
    return pid.strip().isdigit()


def _card_product_pids(cards: list[dict[str, Any]]) -> list[str]:
    """Distinct numeric product PIDs on a page.

    Denormalised onto the run's debug at catalogue time (alongside
    card_type_counts + networks) so the per-sub-vertical report overview can
    count pages + distinct products WITHOUT loading the full cards JSON over the
    VPN. Non-numeric item_ids are excluded (see _is_numeric_pid)."""
    seen: set[str] = set()
    for c in cards or []:
        pid = (c.get("item_id") or "").strip()
        if not _is_numeric_pid(pid):
            continue
        # CTA-builder PIDs are promo banners, not products — exclude them here so
        # the overview product counts match the detail report (see _grouped_pid_rows).
        if _norm_component(c.get("card_type")) == "cta_builder":
            continue
        seen.add(pid)
    return sorted(seen)


def _card_product_pids_by_component(cards: list[dict[str, Any]]) -> dict[str, list[str]]:
    """Distinct numeric product PIDs per component family on a page.

    Denormalised onto the run's debug at catalogue time (alongside product_pids)
    so the per-sub-vertical report overview can show the "products split by
    component type" breakdown WITHOUT loading the full cards JSON over the VPN.

    Same PID rules as _card_product_pids: numeric item_ids only, CTA-builder PIDs
    excluded. A single PID rendered in two component families (e.g. an FPO AND a
    table widget) counts once under each — so the per-component totals can sum to
    more than the page's distinct product count, by design.
    """
    by_component: dict[str, set[str]] = {}
    for c in cards or []:
        pid = (c.get("item_id") or "").strip()
        if not _is_numeric_pid(pid):
            continue
        component = _norm_component(c.get("card_type"))
        if component == "cta_builder" or not component:
            continue
        by_component.setdefault(component, set()).add(pid)
    return {comp: sorted(pids) for comp, pids in by_component.items()}


def _is_junk_item_id(item_id: str, card: dict[str, Any]) -> bool:
    """True when the item_id slot holds a label/name rather than a real product ID.

    The DOM (and the extractor's fallback chains) sometimes leave free text in
    the item_id slot — the product name itself, a CTA label like "Compare Rates
    and Save on Your Auto Loan", or a name-ish slug. Those pollute the Product
    ID column/filter and the exports. Rules (conservative — only blank what is
    clearly NOT an ID):
      * all digits                          → real PID, keep
      * equals product/item/brand name      → name-as-id fallback, junk
      * contains whitespace                 → free-text label, junk
      * contains no digit at all            → name-ish slug ("aeroplan-card"), junk
      * compact alphanumeric with ≥1 digit  → code-like ("abc-123", UUID), keep
    """
    pid = (item_id or "").strip()
    if not pid:
        return False  # already blank — nothing to scrub
    if pid.isdigit():
        return False
    folded = pid.casefold()
    for key in ("product_name", "item_name", "brand_name"):
        other = card.get(key)
        if isinstance(other, str) and other.strip().casefold() == folded:
            return True
    if any(ch.isspace() for ch in pid):
        return True
    if not any(ch.isdigit() for ch in pid):
        return True
    return False


def _scrub_junk_item_ids(cards: list[dict[str, Any]]) -> int:
    """Blank junk item_ids in-place across a run's cards; returns count scrubbed.

    MUST run post-extraction only: item_id doubles as a dedup identity key
    inside the extractors, so it can't be blanked mid-pipeline. Applied at the
    persistence choke point in _run_extraction_background (covers both engines)
    and mirrored for stored runs by scripts/scrub_junk_item_ids.py.
    """
    scrubbed = 0
    for c in cards or []:
        pid = c.get("item_id")
        if isinstance(pid, str) and _is_junk_item_id(pid, c):
            c["item_id"] = ""
            scrubbed += 1
    return scrubbed


# Facet-name hygiene + debug.brands/products summary computation lives in
# app.utils.facet_names (dependency-light) so maintenance scripts that resync
# the summaries after mutating cards (refresh_brands.py,
# apply_cleaned_brands_to_db.py) can import the EXACT same logic without
# dragging in FastAPI. Aliased to the historical underscore names used
# throughout this module.
from app.utils.facet_names import (  # noqa: E402
    card_brands as _card_brands,
    card_product_names as _card_product_names,
    card_type_norm as _card_type_norm,
    clean_facet_name as _clean_facet_name,
    is_junk_facet_name as _is_junk_facet_name,
)


def _grouped_pid_rows(
    cards: list[dict[str, Any]],
    include_non_pid: bool = False,
) -> list[dict[str, Any]]:
    """Collapse a page's cards into one row per (PID, component_type).

    This is the core of the per-sub-vertical PID report. A single product (PID)
    can render multiple times on a page — mobile + desktop table variants, or
    the same product promoted into a card AND listed in a table — so we group
    by (item_id, component_family) and aggregate:

      * instances  — how many raw cards collapsed into this row
      * positions  — sorted unique positions the PID appears at
      * is_monetised / has_cta / has_promotion / is_lto — true if ANY instance is
      * everything else — first non-empty value across instances

    When ``include_non_pid`` is False (default) cards without an item_id (PID)
    are skipped — Ryan's PCS use case is PID-driven. Set it True for Dean's
    component-replacement scoping, which cares about components regardless of PID.
    """
    groups: dict[tuple[str, str], dict[str, Any]] = {}
    order: list[tuple[str, str]] = []

    for c in cards or []:
        pid = (c.get("item_id") or "").strip()
        # Only numeric item_ids are real product PIDs. Free-text labels that land
        # in the item_id slot (e.g. "Compare Rates...") are not products: drop
        # the PID so the card is treated as a no-PID component row (kept only when
        # include_non_pid is set, for component-scoping consumers like Dean's).
        if not _is_numeric_pid(pid):
            pid = ""
        component = _norm_component(c.get("card_type"))
        # CTA builders are promo/journey banners, not real product placements.
        # Any PID sourced from a CTA builder is not a product listing — drop the
        # PID so it never surfaces in the product report. The card survives only
        # as a no-PID component row (for component-scoping consumers).
        if component == "cta_builder":
            pid = ""
        if not pid and not include_non_pid:
            continue
        key = (pid, component)
        g = groups.get(key)
        if g is None:
            aff_url, aff_type = _primary_affiliate_link(c)
            g = {
                "pid": pid,
                "component_type": component,
                "product_name": (c.get("product_name") or "").strip(),
                "brand_name": (c.get("brand_name") or "").strip(),
                "network": (c.get("network") or "").strip(),
                "listing_section": (c.get("listing_section") or "").strip(),
                "superlative": (c.get("superlative") or "").strip(),
                "star_rating": c.get("star_rating"),
                "cta_text": (c.get("cta_text") or "").strip(),
                "promotion_text": (c.get("promotion_text") or "").strip(),
                "affiliate_url": aff_url,
                "affiliate_link_type": aff_type,
                "is_monetised": bool(c.get("is_monetised")),
                "has_cta": bool(c.get("has_cta")),
                "has_promotion": bool(c.get("has_promotion")),
                "is_lto": bool(c.get("is_lto")),
                "instances": 0,
                "_positions": set(),
            }
            groups[key] = g
            order.append(key)
        else:
            # Fill any field that was empty on the first instance.
            for fld in (
                "product_name", "brand_name", "network", "listing_section",
                "superlative", "cta_text", "promotion_text",
            ):
                if not g[fld]:
                    v = (c.get(fld) or "").strip() if isinstance(c.get(fld), str) else c.get(fld)
                    if v:
                        g[fld] = v
            if g["star_rating"] in (None, "", 0):
                g["star_rating"] = c.get("star_rating")
            if not g["affiliate_url"]:
                au, at = _primary_affiliate_link(c)
                if au:
                    g["affiliate_url"], g["affiliate_link_type"] = au, at
            g["is_monetised"] = g["is_monetised"] or bool(c.get("is_monetised"))
            g["has_cta"] = g["has_cta"] or bool(c.get("has_cta"))
            g["has_promotion"] = g["has_promotion"] or bool(c.get("has_promotion"))
            g["is_lto"] = g["is_lto"] or bool(c.get("is_lto"))

        g["instances"] += 1
        pos = c.get("position")
        if isinstance(pos, int):
            g["_positions"].add(pos)

    rows: list[dict[str, Any]] = []
    for key in order:
        g = groups[key]
        positions = sorted(g.pop("_positions"))
        g["positions"] = positions
        g["position"] = positions[0] if positions else None
        rows.append(g)

    # Stable, report-friendly order: by component, then first position, then PID.
    rows.sort(key=lambda r: (
        r["component_type"],
        r["position"] if r["position"] is not None else 1_000_000,
        r["pid"],
    ))
    return rows


# Paths to the pre-computed JSON fixtures (relative to this file's package root)
_DATA_DIR = Path(__file__).parent.parent.parent / "data"
_FIXTURES: list[dict[str, Any]] = [
    {
        "path": _DATA_DIR / "beta_extraction_test.json",
        "model_name": "gpt-4.1",
        "run_at": datetime(2026, 4, 28, 11, 0, 0),
    },
    {
        "path": _DATA_DIR / "beta_cc_test_full.json",
        "model_name": "gpt-4.1",
        "run_at": datetime(2026, 4, 28, 14, 30, 0),
    },
]


def _run_to_dict(run: ContentBetaRun) -> dict[str, Any]:
    return {
        "id": run.id,
        "url": run.url,
        "run_at": run.run_at.isoformat() if run.run_at else None,
        "model_name": run.model_name,
        "contexts_sent": run.contexts_sent,
        "cards_returned": run.cards_returned,
        "cards": run.cards,
        "debug": run.debug,
        "validation": run.validation,
        "human_review_status": run.human_review_status,
        "human_reviewed_by": run.human_reviewed_by,
        "human_reviewed_at": run.human_reviewed_at.isoformat() if run.human_reviewed_at else None,
        "human_review_notes": run.human_review_notes,
    }


def _ensure_seeded(session) -> None:
    """If the table is empty, load the two fixture JSON files."""
    # Cheap existence check: SELECT one id with LIMIT 1. The old
    # `select(ContentBetaRun)).first()` issued an unbounded SELECT * that
    # pymysql buffers WHOLE — every row's full cards/debug/validation JSON —
    # into memory on every list_runs call, just to test non-emptiness. Over the
    # VPN that dragged the entire table across the link per history fetch,
    # pinning a connection + the GIL (JSON parse) and starving everything else.
    exists = session.execute(select(ContentBetaRun.id).limit(1)).first()
    if exists is not None:
        return

    for fixture in _FIXTURES:
        path: Path = fixture["path"]
        if not path.exists():
            continue
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            continue

        cards = data.get("cards", [])
        debug = data.get("debug", {})
        run = ContentBetaRun(
            url=data.get("url", str(path.name)),
            run_at=fixture["run_at"],
            model_name=fixture["model_name"],
            engine=(debug.get("engine") or "llm"),
            contexts_sent=debug.get("contexts_sent", len(cards)),
            cards_returned=_deduped_card_count(cards),
            cards=cards,
            debug=debug,
        )
        session.add(run)
    session.commit()


VALID_PATH_STATUSES = {"untested", "in_progress", "done", "needs_work"}


class PathStatusUpsertRequest(BaseModel):
    page_type: str
    vertical: str
    status: str  # one of VALID_PATH_STATUSES
    notes: str | None = None
    tested_by: str | None = None  # caller-supplied display name; optional


@router.get("/paths/known")
def list_known_paths(region: str = Query("us")) -> dict[str, Any]:
    """Enumerate every (vertical, page_type) combination present in content_pages.

    Used by the batch-validate page selector and the paths matrix view.
    Returns row counts per combination so we can show "5 pages exist for
    FinServ / Best" etc.
    """
    base = (
        select(
            ContentPage.vertical.label("vertical"),
            ContentPage.page_type.label("page_type"),
            func.count(ContentPage.id).label("page_count"),
        )
        .where(ContentPage.vertical.isnot(None), ContentPage.page_type.isnot(None))
        .group_by(ContentPage.vertical, ContentPage.page_type)
    )
    base = _apply_region_filter_pages(base, region)

    with get_session() as session:
        rows = session.execute(base).all()

    combinations = [
        {
            "vertical": r.vertical,
            "page_type": r.page_type,
            "page_count": int(r.page_count or 0),
        }
        for r in rows
        if r.vertical and r.page_type
    ]
    combinations.sort(key=lambda c: (c["vertical"], c["page_type"]))

    verticals = sorted({c["vertical"] for c in combinations})
    page_types = sorted({c["page_type"] for c in combinations})

    return {
        "combinations": combinations,
        "verticals": verticals,
        "page_types": page_types,
    }


@router.get("/prompts/path-status")
def list_path_statuses() -> dict[str, Any]:
    """List every (page_type, vertical) row in prompt_path_status, plus the
    current set of configured extract/validate addendums.

    The "matrix" view shipped in the UI is built client-side from this — it
    cross-references status rows against the addendum keys so users see
    which paths have prompt customisations vs which are just being tested
    against the base prompt.
    """
    from app.ai.extract_beta_prompts import list_paths as list_extract_paths  # noqa: PLC0415
    from app.ai.validate_beta_prompts import list_paths as list_validate_paths  # noqa: PLC0415

    with get_session() as session:
        rows = session.execute(
            text("SELECT page_type, vertical, status, notes, last_tested_at, last_tested_by, updated_at "
                 "FROM prompt_path_status ORDER BY vertical ASC, page_type ASC")
        ).mappings().all()

    statuses = [
        {
            "page_type": r["page_type"],
            "vertical": r["vertical"],
            "status": r["status"],
            "notes": r["notes"],
            "last_tested_at": r["last_tested_at"].isoformat() if r["last_tested_at"] else None,
            "last_tested_by": r["last_tested_by"],
            "updated_at": r["updated_at"].isoformat() if r["updated_at"] else None,
        }
        for r in rows
    ]
    extract_paths = list_extract_paths()
    validate_paths = list_validate_paths()
    return {
        "statuses": statuses,
        "extract_addendum_paths": [(p["page_type"], p["vertical"]) for p in extract_paths],
        "validate_addendum_paths": [(p["page_type"], p["vertical"]) for p in validate_paths],
    }


@router.post("/prompts/path-status")
def upsert_path_status(req: PathStatusUpsertRequest) -> dict[str, Any]:
    """Create or update the testing status for a single (page_type, vertical) path."""
    if req.status not in VALID_PATH_STATUSES:
        raise HTTPException(
            status_code=400,
            detail=f"status must be one of {sorted(VALID_PATH_STATUSES)}",
        )
    page_type = (req.page_type or "").strip()
    vertical = (req.vertical or "").strip()
    if not page_type or not vertical:
        raise HTTPException(status_code=400, detail="page_type and vertical are required")

    now = datetime.utcnow()
    # MySQL ON DUPLICATE KEY UPDATE via the unique (page_type, vertical) constraint.
    upsert_sql = text("""
        INSERT INTO prompt_path_status
            (page_type, vertical, status, notes, last_tested_at, last_tested_by, updated_at)
        VALUES
            (:page_type, :vertical, :status, :notes, :last_tested_at, :last_tested_by, :updated_at)
        ON DUPLICATE KEY UPDATE
            status = VALUES(status),
            notes = VALUES(notes),
            last_tested_at = VALUES(last_tested_at),
            last_tested_by = COALESCE(VALUES(last_tested_by), last_tested_by),
            updated_at = VALUES(updated_at)
    """)
    # Only stamp last_tested_at when transitioning into a tested-ish status.
    last_tested_at = now if req.status in {"in_progress", "done", "needs_work"} else None

    with get_session() as session:
        session.execute(upsert_sql, {
            "page_type": page_type,
            "vertical": vertical,
            "status": req.status,
            "notes": req.notes,
            "last_tested_at": last_tested_at,
            "last_tested_by": req.tested_by,
            "updated_at": now,
        })
        session.commit()
        row = session.execute(text(
            "SELECT page_type, vertical, status, notes, last_tested_at, last_tested_by, updated_at "
            "FROM prompt_path_status WHERE page_type = :pt AND vertical = :v"
        ), {"pt": page_type, "v": vertical}).mappings().first()

    return {
        "page_type": row["page_type"],
        "vertical": row["vertical"],
        "status": row["status"],
        "notes": row["notes"],
        "last_tested_at": row["last_tested_at"].isoformat() if row["last_tested_at"] else None,
        "last_tested_by": row["last_tested_by"],
        "updated_at": row["updated_at"].isoformat() if row["updated_at"] else None,
    }


@router.get("/prompts/extract")
def preview_extract_prompt(
    page_type: str | None = None,
    vertical: str | None = None,
) -> dict[str, Any]:
    """Inspect the path-routed extraction prompt.

    With no params: lists every (page_type, vertical) pair that has an
    addendum configured, plus the BASE prompt.

    With params: returns the resolved prompt for that path — exactly what
    extract_beta would send to OpenAI for a URL of that page_type/vertical.
    """
    from app.ai.extract_beta_prompts import (  # noqa: PLC0415
        BASE_PROMPT,
        list_paths,
        resolve_prompt,
    )

    if page_type is None and vertical is None:
        return {
            "base_prompt": BASE_PROMPT.strip(),
            "paths": list_paths(),
            "path_count": len(list_paths()),
        }

    resolved = resolve_prompt(page_type, vertical)
    return {
        "requested": {"page_type": page_type, "vertical": vertical},
        "matched_path": {
            "page_type": resolved["matched_path"][0],
            "vertical": resolved["matched_path"][1],
        },
        "addendum": resolved["addendum"],
        "full_prompt": resolved["prompt"],
    }


@router.get("/prompts/validate")
def preview_validate_prompt(
    page_type: str | None = None,
    vertical: str | None = None,
) -> dict[str, Any]:
    """Inspect the path-routed validation prompt. Same shape as the extract preview."""
    from app.ai.validate_beta_prompts import (  # noqa: PLC0415
        BASE_PROMPT,
        list_paths,
        resolve_prompt,
    )

    if page_type is None and vertical is None:
        return {
            "base_prompt": BASE_PROMPT.strip(),
            "paths": list_paths(),
            "path_count": len(list_paths()),
        }

    resolved = resolve_prompt(page_type, vertical)
    return {
        "requested": {"page_type": page_type, "vertical": vertical},
        "matched_path": {
            "page_type": resolved["matched_path"][0],
            "vertical": resolved["matched_path"][1],
        },
        "addendum": resolved["addendum"],
        "full_prompt": resolved["prompt"],
    }


# ────────────────────────────────────────────────────────────────────────────
# Prompt inspector
# ────────────────────────────────────────────────────────────────────────────


@router.get("/prompts/structure")
def get_prompt_structure() -> dict[str, Any]:
    """Layered view of the extract + validate prompts.

    Returns the global BASE for each, plus every configured path addendum.
    Powers the Prompt Inspector UI so the team can see exactly what gets
    appended to the base for each (vertical, page_type).
    """
    from app.ai.extract_beta_prompts import (  # noqa: PLC0415
        BASE_PROMPT as EXTRACT_BASE,
        list_paths as list_extract_paths,
    )
    from app.ai.validate_beta_prompts import (  # noqa: PLC0415
        BASE_PROMPT as VALIDATE_BASE,
        list_paths as list_validate_paths,
    )

    return {
        "extract": {
            "base_prompt": EXTRACT_BASE.strip(),
            "base_description": (
                "Applied to every cataloguing run regardless of vertical or "
                "page type. Path addendums are appended verbatim after this "
                "for combinations that need extra instructions."
            ),
            "paths": list_extract_paths(),
        },
        "validate": {
            "base_prompt": VALIDATE_BASE.strip(),
            "base_description": (
                "Applied to every validation run. The validator checks the "
                "catalogued cards against a screenshot of the live page."
            ),
            "paths": list_validate_paths(),
        },
    }


# ────────────────────────────────────────────────────────────────────────────
# Review pool — curated URLs per (page_type, vertical)
# ────────────────────────────────────────────────────────────────────────────


def _hash_url(url: str) -> str:
    """Stable short hash of a URL for the unique constraint on the pool table."""
    import hashlib  # noqa: PLC0415

    return hashlib.sha1((url or "").encode("utf-8")).hexdigest()


_VALID_REGIONS = {"us", "uk", "ca", "au"}


def _region_from_url(url: str) -> str:
    """Detect region (us | uk | ca | au) from a Forbes URL path.

    Forbes structures non-US content under `/uk/`, `/ca/`, `/au/` path
    segments under `/advisor/`. Anything without one of those is treated
    as US. Mirrors the logic in `_apply_region_filter_pages`.
    """
    u = (url or "").lower()
    if "/uk/" in u:
        return "uk"
    if "/ca/" in u:
        return "ca"
    if "/au/" in u:
        return "au"
    return "us"


def _norm_region(region: str | None) -> str:
    r = (region or "us").strip().lower()
    return r if r in _VALID_REGIONS else "us"


def _apply_region_filter_to_content_pages_select(stmt, region: str):
    """Same logic as `_apply_region_filter_pages` but for a SELECT that
    already references ContentPage.url. Kept separate because the shared
    helper is used in more places and changing its signature would ripple."""
    r = _norm_region(region)
    if r == "uk":
        return stmt.where(ContentPage.url.ilike("%/uk/%"))
    if r == "ca":
        return stmt.where(ContentPage.url.ilike("%/ca/%"))
    if r == "au":
        return stmt.where(ContentPage.url.ilike("%/au/%"))
    # US = exclude the three non-US regions
    return stmt.where(
        ~ContentPage.url.ilike("%/uk/%"),
        ~ContentPage.url.ilike("%/ca/%"),
        ~ContentPage.url.ilike("%/au/%"),
    )


def _stage_status_for_runs(runs: list[ContentBetaRun]) -> dict[str, Any]:
    """Summarise cataloguing / validation / review status across a URL's runs.

    `runs` is the full set of runs for a single URL, newest-first. The most
    recent run drives "current" status; older runs are informational.
    """
    if not runs:
        return {
            "catalogued": False,
            "validated": False,
            "validation_verdict": None,
            "reviewed": False,
            "review_status": None,
            "latest_run_id": None,
            "latest_run_at": None,
            "run_count": 0,
        }
    latest = runs[0]
    debug = latest.debug or {}
    catalog_status = debug.get("status")
    is_catalogued = catalog_status == "complete" or latest.cards_returned > 0
    validation = latest.validation or {}
    is_validated = (validation.get("status") or "") == "complete"
    verdict = validation.get("verdict") if is_validated else None

    # Review can come from ANY run for this URL — we record reviews against
    # specific runs, so if a prior run was reviewed but the latest wasn't,
    # surface that as "previously reviewed, fresh run unreviewed".
    reviewed_run = next((r for r in runs if r.human_review_status), None)
    return {
        "catalogued": is_catalogued,
        "catalog_status": catalog_status,
        # Extra debug fields the per-path UI uses to distinguish soft-404 /
        # redirect / unreachable in the Catalogued column. Cheap to pass
        # through; the frontend ignores them when they're not relevant.
        "catalog_http_status": debug.get("http_status"),
        "catalog_soft_404": bool(debug.get("soft_404")),
        "catalog_redirect_location": debug.get("redirect_location"),
        "catalog_redirect_status": debug.get("redirect_status"),
        "validated": is_validated,
        "validation_verdict": verdict,
        "reviewed": latest.human_review_status is not None,
        "review_status": latest.human_review_status,
        "review_status_any": reviewed_run.human_review_status if reviewed_run else None,
        "reviewed_by_any": reviewed_run.human_reviewed_by if reviewed_run else None,
        "latest_run_id": latest.id,
        "latest_run_at": latest.run_at.isoformat() if latest.run_at else None,
        "latest_cards": latest.cards_returned,
        "run_count": len(runs),
    }


def _gather_runs_for_urls(session, urls: list[str]) -> dict[str, list[ContentBetaRun]]:
    """Return {url: [runs newest-first]} for every URL in `urls`.

    Matches both raw and normalised URL forms so a pool entry stored as
    `.../foo/` still picks up runs stored as `.../foo`.
    """
    if not urls:
        return {}
    candidates: set[str] = set()
    raw_to_candidates: dict[str, set[str]] = {}
    for u in urls:
        try:
            n = normalize_url(u)
        except Exception:  # noqa: BLE001
            n = u
        forms = {u, n, u.rstrip("/"), n.rstrip("/")}
        raw_to_candidates[u] = forms
        candidates.update(forms)
    if not candidates:
        return {}
    rows = session.execute(
        select(ContentBetaRun)
        .where(ContentBetaRun.url.in_(candidates))
        .order_by(ContentBetaRun.run_at.desc())
    ).scalars().all()
    by_url: dict[str, list[ContentBetaRun]] = {u: [] for u in urls}
    for r in rows:
        for u, forms in raw_to_candidates.items():
            if r.url in forms:
                by_url[u].append(r)
    return by_url


@router.get("/review/paths")
def list_review_paths() -> dict[str, Any]:
    """Matrix view: every (region, page_type, vertical) combination.

    For each combo we return the pool size, stage counts (catalogued /
    validated / reviewed), and any path-level status. Combos come from
    THREE sources unioned:
      1. content_pages — derive region from URL path segment
      2. content_beta_review_pool — already keyed by region
      3. prompt path addendums — region "*" so they appear once
    """
    from app.ai.extract_beta_prompts import list_paths as list_extract_paths  # noqa: PLC0415

    with get_session() as session:
        # content_pages, grouped by (page_type, vertical), splitting by URL token.
        # Use four SUMs of CASE so we count US / UK / CA / AU in one query.
        page_count_sql = text("""
            SELECT
                page_type,
                vertical,
                SUM(CASE WHEN LOWER(url) LIKE '%/uk/%' THEN 1 ELSE 0 END) AS uk_count,
                SUM(CASE WHEN LOWER(url) LIKE '%/ca/%' THEN 1 ELSE 0 END) AS ca_count,
                SUM(CASE WHEN LOWER(url) LIKE '%/au/%' THEN 1 ELSE 0 END) AS au_count,
                SUM(
                    CASE
                        WHEN LOWER(url) NOT LIKE '%/uk/%'
                         AND LOWER(url) NOT LIKE '%/ca/%'
                         AND LOWER(url) NOT LIKE '%/au/%'
                        THEN 1 ELSE 0
                    END
                ) AS us_count
            FROM content_pages
            WHERE page_type IS NOT NULL AND vertical IS NOT NULL
            GROUP BY page_type, vertical
        """)
        cp_rows = session.execute(page_count_sql).mappings().all()

        # Pool counts per (region, pt, v).
        pool_rows = session.execute(
            select(
                ContentBetaReviewPool.region,
                ContentBetaReviewPool.page_type,
                ContentBetaReviewPool.vertical,
                func.count(ContentBetaReviewPool.id).label("pool_size"),
            ).group_by(
                ContentBetaReviewPool.region,
                ContentBetaReviewPool.page_type,
                ContentBetaReviewPool.vertical,
            )
        ).all()
        pool_counts = {
            (r.region, r.page_type, r.vertical): int(r.pool_size or 0)
            for r in pool_rows
        }

        # All pool URLs grouped by (region, pt, v) so we can compute stage status.
        pool_url_rows = session.execute(
            select(
                ContentBetaReviewPool.region,
                ContentBetaReviewPool.page_type,
                ContentBetaReviewPool.vertical,
                ContentBetaReviewPool.url,
            )
        ).all()
        url_groups: dict[tuple[str, str, str], list[str]] = {}
        for r in pool_url_rows:
            url_groups.setdefault((r.region, r.page_type, r.vertical), []).append(r.url)

        # Path-status table is still keyed by (page_type, vertical) — region-
        # agnostic. Surface it on every region row so the user sees the legacy
        # value, but the new review pool drives the real status going forward.
        status_rows = session.execute(
            text(
                "SELECT page_type, vertical, status, notes, last_tested_at, updated_at "
                "FROM prompt_path_status"
            )
        ).mappings().all()
        status_by_key = {(r["page_type"], r["vertical"]): r for r in status_rows}

        all_urls = [u for urls in url_groups.values() for u in urls]
        runs_by_url = _gather_runs_for_urls(session, all_urls)

        combos: list[dict[str, Any]] = []
        seen_keys: set[tuple[str, str, str]] = set()

        def _record(region: str, pt: str, v: str, page_count: int):
            key = (region, pt, v)
            if key in seen_keys:
                return
            seen_keys.add(key)
            urls = url_groups.get(key, [])
            catalogued = validated = reviewed = 0
            for u in urls:
                runs = runs_by_url.get(u, [])
                summary = _stage_status_for_runs(runs)
                if summary["catalogued"]:
                    catalogued += 1
                if summary["validated"]:
                    validated += 1
                if summary["reviewed"]:
                    reviewed += 1
            status_row = status_by_key.get((pt, v))
            combos.append({
                "region": region,
                "page_type": pt,
                "vertical": v,
                "page_count": page_count,
                "pool_size": pool_counts.get(key, 0),
                "catalogued": catalogued,
                "validated": validated,
                "reviewed": reviewed,
                "path_status": status_row["status"] if status_row else None,
                "path_notes": status_row["notes"] if status_row else None,
                "last_tested_at": (
                    status_row["last_tested_at"].isoformat()
                    if status_row and status_row["last_tested_at"] else None
                ),
            })

        # Emit one row per (region, pt, v) where content_pages has matching pages
        # in that region. Don't emit rows with page_count=0 for content_pages-
        # derived combos — otherwise we'd flood the matrix with US/UK/CA/AU
        # quadruples for every combination even when the vertical doesn't exist
        # outside a single market.
        for r in cp_rows:
            for region, count_key in (("us", "us_count"), ("uk", "uk_count"),
                                       ("ca", "ca_count"), ("au", "au_count")):
                page_count = int(r[count_key] or 0)
                if page_count > 0:
                    _record(region, r["page_type"], r["vertical"], page_count)
        # Add any pool combos not already represented.
        for key in pool_counts.keys():
            _record(key[0], key[1], key[2], 0)
        # Surface configured prompt addendums per region too, so a path with a
        # custom prompt shows up even before its pool is seeded.
        for p in list_extract_paths():
            if p["page_type"] == "*" or p["vertical"] == "*":
                continue
            for region in ("us", "uk", "ca", "au"):
                _record(region, p["page_type"], p["vertical"], 0)

    combos.sort(key=lambda c: (c["region"], c["vertical"], c["page_type"]))
    verticals = sorted({c["vertical"] for c in combos})
    page_types = sorted({c["page_type"] for c in combos})
    regions = sorted({c["region"] for c in combos})
    return {
        "combinations": combos,
        "verticals": verticals,
        "page_types": page_types,
        "regions": regions,
    }


@router.get("/review/paths/{region}/{page_type}/{vertical}")
def get_review_path(region: str, page_type: str, vertical: str) -> dict[str, Any]:
    """Detail for one (region, page_type, vertical) combo: every pool URL
    with its cataloguing / validation / review status, plus the path's
    recorded status row (untested / in_progress / done / needs_work).
    """
    region = _norm_region(region)
    page_type = (page_type or "").strip()
    vertical = (vertical or "").strip()
    if not page_type or not vertical:
        raise HTTPException(status_code=400, detail="page_type and vertical are required")

    with get_session() as session:
        pool = session.execute(
            select(ContentBetaReviewPool)
            .where(
                ContentBetaReviewPool.region == region,
                ContentBetaReviewPool.page_type == page_type,
                ContentBetaReviewPool.vertical == vertical,
            )
            .order_by(ContentBetaReviewPool.added_at.asc())
        ).scalars().all()
        urls = [p.url for p in pool]
        runs_by_url = _gather_runs_for_urls(session, urls)

        items: list[dict[str, Any]] = []
        for p in pool:
            runs = runs_by_url.get(p.url, [])
            summary = _stage_status_for_runs(runs)
            items.append({
                "id": p.id,
                "url": p.url,
                "page_id": p.page_id,
                "added_at": p.added_at.isoformat() if p.added_at else None,
                "added_by": p.added_by,
                "notes": p.notes,
                **summary,
            })

        # path_status is still keyed by (page_type, vertical) — region-agnostic.
        # Surface it but note that region scoping isn't tracked there yet.
        status_row = session.execute(
            text(
                "SELECT status, notes, last_tested_at, last_tested_by, updated_at "
                "FROM prompt_path_status "
                "WHERE page_type = :pt AND vertical = :v"
            ),
            {"pt": page_type, "v": vertical},
        ).mappings().first()

    return {
        "region": region,
        "page_type": page_type,
        "vertical": vertical,
        "pool_size": len(items),
        "items": items,
        "path_status": {
            "status": status_row["status"] if status_row else "untested",
            "notes": status_row["notes"] if status_row else None,
            "last_tested_at": (
                status_row["last_tested_at"].isoformat()
                if status_row and status_row["last_tested_at"] else None
            ),
            "last_tested_by": status_row["last_tested_by"] if status_row else None,
        },
    }


class SeedPoolRequest(BaseModel):
    n: int = 10
    added_by: str | None = None


@router.post("/review/paths/{region}/{page_type}/{vertical}/seed")
def seed_review_pool(region: str, page_type: str, vertical: str, req: SeedPoolRequest) -> dict[str, Any]:
    """Auto-populate the pool with up to N URLs sampled from content_pages
    matching (region, page_type, vertical). Region is matched via the URL
    path tokens (/uk/, /ca/, /au/, else US).
    """
    region = _norm_region(region)
    page_type = (page_type or "").strip()
    vertical = (vertical or "").strip()
    if not page_type or not vertical:
        raise HTTPException(status_code=400, detail="page_type and vertical are required")
    n = max(1, min(req.n or 10, 50))

    with get_session() as session:
        existing = {
            r.url_hash for r in session.execute(
                select(ContentBetaReviewPool.url_hash)
                .where(
                    ContentBetaReviewPool.region == region,
                    ContentBetaReviewPool.page_type == page_type,
                    ContentBetaReviewPool.vertical == vertical,
                )
            ).all()
        }
        # Over-fetch so we have room to round-robin across primary_category
        # AND skip URLs already in the pool. Per-category we keep the
        # last_seen-DESC order, so picks within a bucket stay recency-biased.
        stmt = (
            select(ContentPage.url, ContentPage.page_id, ContentPage.primary_category)
            .where(
                ContentPage.page_type == page_type,
                ContentPage.vertical == vertical,
                # Skip pages we already know redirect (3xx) or are unreachable
                # (4xx/5xx). status_code is refreshed on every catalogue run by
                # _persist_page_http_status, so this self-cleans over time and
                # stops the "sampled a 301, re-sample" loop. 0/unknown (<300)
                # stays eligible and gets corrected on its first run.
                ContentPage.status_code < 300,
            )
            .order_by(ContentPage.last_seen.desc(), ContentPage.id.desc())
            .limit(n * 8)
        )
        stmt = _apply_region_filter_to_content_pages_select(stmt, region)
        rows = session.execute(stmt).all()

        # Bucket candidates by primary_category, preserving last_seen order
        # within each bucket. URLs without a primary_category get "" so they
        # still participate (rather than being thrown away).
        from collections import OrderedDict  # noqa: PLC0415

        buckets: "OrderedDict[str, list[Any]]" = OrderedDict()
        for r in rows:
            key = (r.primary_category or "").strip() or ""
            buckets.setdefault(key, []).append(r)

        added = 0
        added_urls: list[str] = []

        # Round-robin: pull one from each bucket in turn until we hit `n` or
        # every bucket is exhausted. Categories with more content get more
        # picks over time, but no single one can dominate the first 10.
        while added < n and any(buckets.values()):
            for cat in list(buckets.keys()):
                if not buckets[cat]:
                    continue
                if added >= n:
                    break
                r = buckets[cat].pop(0)
                url = (r.url or "").strip()
                if not url:
                    continue
                uh = _hash_url(url)
                if uh in existing:
                    continue
                session.add(ContentBetaReviewPool(
                    region=region,
                    page_type=page_type,
                    vertical=vertical,
                    url=url,
                    url_hash=uh,
                    page_id=r.page_id,
                    added_by=req.added_by,
                ))
                existing.add(uh)
                added_urls.append(url)
                added += 1
        session.commit()

    return {
        "region": region,
        "page_type": page_type,
        "vertical": vertical,
        "added": added,
        "added_urls": added_urls,
        "requested": n,
    }


class AddPoolUrlRequest(BaseModel):
    url: str
    notes: str | None = None
    added_by: str | None = None


@router.post("/review/paths/{region}/{page_type}/{vertical}/url")
def add_review_pool_url(region: str, page_type: str, vertical: str, req: AddPoolUrlRequest) -> dict[str, Any]:
    """Manually add a URL to the pool. Idempotent — if already present,
    returns the existing row. The URL's region is taken from the path
    param (NOT inferred from the URL itself) so a reviewer can deliberately
    park, say, a US-style page under a different region for testing.
    """
    region = _norm_region(region)
    page_type = (page_type or "").strip()
    vertical = (vertical or "").strip()
    url = (req.url or "").strip()
    if not page_type or not vertical or not url:
        raise HTTPException(status_code=400, detail="page_type, vertical, and url are required")
    uh = _hash_url(url)

    with get_session() as session:
        existing = session.execute(
            select(ContentBetaReviewPool).where(
                ContentBetaReviewPool.region == region,
                ContentBetaReviewPool.page_type == page_type,
                ContentBetaReviewPool.vertical == vertical,
                ContentBetaReviewPool.url_hash == uh,
            )
        ).scalar_one_or_none()
        if existing:
            return {"id": existing.id, "url": existing.url, "created": False}

        row = ContentBetaReviewPool(
            region=region,
            page_type=page_type,
            vertical=vertical,
            url=url,
            url_hash=uh,
            notes=req.notes,
            added_by=req.added_by,
        )
        session.add(row)
        session.commit()
        session.refresh(row)
        return {"id": row.id, "url": row.url, "created": True}


@router.delete("/review/paths/{region}/{page_type}/{vertical}/url")
def remove_review_pool_url(region: str, page_type: str, vertical: str, url: str = Query(...)) -> dict[str, Any]:
    """Remove a URL from the pool. Does not affect any runs / reviews tied
    to that URL — those still live in content_beta_runs.
    """
    region = _norm_region(region)
    page_type = (page_type or "").strip()
    vertical = (vertical or "").strip()
    url = (url or "").strip()
    if not page_type or not vertical or not url:
        raise HTTPException(status_code=400, detail="page_type, vertical, and url are required")
    uh = _hash_url(url)

    with get_session() as session:
        deleted = session.execute(
            sa.delete(ContentBetaReviewPool).where(
                ContentBetaReviewPool.region == region,
                ContentBetaReviewPool.page_type == page_type,
                ContentBetaReviewPool.vertical == vertical,
                ContentBetaReviewPool.url_hash == uh,
            )
        ).rowcount
        session.commit()
    return {"deleted": int(deleted or 0)}


class HumanReviewRequest(BaseModel):
    status: str  # pass | needs_work | fail | clear (to wipe)
    reviewer: str | None = None
    notes: str | None = None


VALID_HUMAN_REVIEW = {"pass", "needs_work", "fail"}


@router.post("/review/runs/{run_id}/human-review")
def record_human_review(run_id: int, req: HumanReviewRequest) -> dict[str, Any]:
    """Record (or clear) a human-review verdict on a specific run."""
    raw_status = (req.status or "").strip().lower()
    clearing = raw_status == "clear"
    if not clearing and raw_status not in VALID_HUMAN_REVIEW:
        raise HTTPException(
            status_code=400,
            detail=f"status must be one of {sorted(VALID_HUMAN_REVIEW) + ['clear']}",
        )

    # Over the VPN each round-trip to the London RDS costs ~350ms, so do this in
    # the fewest possible: ONE targeted UPDATE (rowcount doubles as the 404
    # check), then ONE SELECT to build the response. The old get->commit->refresh
    # pattern was 4 round-trips; this is 2 (+commit).
    if clearing:
        values: dict[str, Any] = {
            "human_review_status": None,
            "human_reviewed_by": None,
            "human_reviewed_at": None,
            "human_review_notes": None,
        }
    else:
        values = {
            "human_review_status": raw_status,
            "human_reviewed_at": datetime.utcnow(),
            "human_review_notes": req.notes,
        }
        reviewer = (req.reviewer or "").strip()
        if reviewer:
            # Only overwrite reviewer when one was supplied (mirrors the old
            # "or run.human_reviewed_by" fallback without needing to read first).
            values["human_reviewed_by"] = reviewer

    with get_session() as session:
        session.execute(
            update(ContentBetaRun)
            .where(ContentBetaRun.id == run_id)
            .values(**values)
        )
        session.commit()
        # The post-commit read doubles as the 404 check — a missing run yields
        # None here. (Can't rely on UPDATE rowcount: MySQL reports 0 affected
        # rows when the new values equal the old, e.g. clearing an already-clear
        # run, which would be a false 404.)
        run = session.get(ContentBetaRun, run_id)
        if run is None:
            raise HTTPException(status_code=404, detail=f"Run {run_id} not found")
        return _run_to_dict(run)


@router.get("/pipeline")
def get_pipeline() -> dict[str, Any]:
    """Return the extraction pipeline description and live system prompt."""
    from app.ai.extract_beta import _SYSTEM_PROMPT  # noqa: PLC0415

    return {
        "system_prompt": _SYSTEM_PROMPT.strip(),
        "flow": [
            {
                "step": 1,
                "title": "Fetch HTML",
                "detail": "Page is fetched via ScrapingBee with JavaScript rendering enabled so React-hydrated data-ecom-product attributes are present.",
            },
            {
                "step": 2,
                "title": "Anchor on data-ecom-product",
                "detail": "BeautifulSoup selects every element with a data-ecom-product attribute. Each element carries a JSON payload with itemId, itemName, itemBrand, starRating, and affiliation. Nodes inside footnote / sources / citations blocks (id starts with 'footnote', or any ancestor has class footnotes-wrapper / source__container / addsource-wrapper / references-wrapper) are skipped — they carry data-ecom-product for click tracking but aren't product widgets.",
            },
            {
                "step": 3,
                "title": "Deterministic classification",
                "detail": "For each node the code walks its ancestor chain and returns the first matching rule — no LLM involved at this step.",
                "rules": [
                    {"hint": "carousel_card",     "condition": "Ancestor class contains swiper-slide, slick-slide, carousel-item, or er-slide"},
                    {"hint": "table_widget",       "condition": "Ancestor is an HTML <table>, or class matches summary-table / mkpl-market-table"},
                    {"hint": "table_widget_mob",   "condition": "Ancestor class contains summary-table_mob, table-container-mob, table-container mob (space-separated), or mkpl-mobile-table-container"},
                    {"hint": "table_widget_desk",  "condition": "Ancestor class contains summary-table_desk, table-container-desk, table-container desk (space-separated), or mkpl-desktop-table-container"},
                    {"hint": "header_cta",         "condition": "The data-ecom-product JSON's itemId or itemName is a generic CTA token ('forbes', 'advisor', 'find the best credit cards') — Forbes uses these for internal funnel banners ('Get Matched Now', 'Find a Financial Advisor') rather than real products. Confirmed by class hooks like analyze-button-wrap when present."},
                    {"hint": "cta_builder",        "condition": "Triggers on EITHER (a) the data-ecom-product is on an <a> element directly (anchor-as-product = a CTA button, e.g. <a class='compare-btn'>), OR (b) the element's own class/id OR any ancestor's class/id contains one of these banner-CTA tokens: cta-builder, hb-cta-wrapper, journey-cta, journey-wrapper, compare-cta, compare-plans-cta, advisor-cta-banner, advisor-journey, compare-buy-travel-insurance, compare-buy-, compare-btn. (We deliberately don't match the generic `cta-wrapper` because Forbes uses it inside product cards too, e.g. `apply-cta-wrapper`.)"},
                    {"hint": "sticky_header",      "condition": "Ancestor class contains sticky-cc-header"},
                    {"hint": "fpo",                "condition": "Ancestor id is 'featured-partners' OR ancestor class contains featured-partners-card / multi-featured-products / featured-partners-container / fp-wrapper. Falls back to element-own-text containing 'Featured Partner(s)'."},
                    {"hint": "product_card",       "condition": "No ancestor rule matched — fallback"},
                ],
            },
            {
                "step": 4,
                "title": "Build compact context per node",
                "detail": "Each node is packaged into a context dict: structured signals from the JSON attribute (item_id, item_name, item_brand, star_rating, affiliation) plus pre-extracted link_signals (image / button / name link objects with url, link_type, nofollow, follow — sourced directly from data-link-placement and rel attributes), superlative badge text, 600-char HTML snippet, and the ancestor path string. The LLM uses link_signals verbatim rather than re-deriving links from raw HTML.",
            },
            {
                "step": 5,
                "title": "Single LLM call",
                "detail": "All N contexts are numbered #1–#N and sent to the model in one request with a strict JSON schema. The model must return exactly N cards in the same order.",
            },
            {
                "step": 6,
                "title": "Save to DB",
                "detail": "The result is stored in content_beta_runs with the full cards JSON, debug metadata (contexts_sent, cards_returned, widget_type_hints), model name, and timestamp.",
            },
        ],
    }


@router.get("/runs")
def list_runs(
    limit: int = 20, url: str | None = None, engine: str | None = None,
    slim: bool = False,
) -> list[dict[str, Any]]:
    """List recent runs, newest first.

    When `url` is provided, returns every run for that URL (raw + normalised
    forms, with and without trailing slash). Used by the page-view history
    strip on the run detail page so the user can switch between historical
    extractions of the same page.

    When `engine` is provided ("llm" | "deterministic"), only runs produced by
    that extractor are returned. `engine` is now a real indexed column, so this
    is a SQL predicate (no over-fetch + Python filter). Runs predating the
    column default to "llm" via its server_default.

    When `slim=True`, only the lightweight summary columns are selected — never
    the heavy `cards` / `debug` JSON. The history strip only renders id /
    run_at / cards_returned / model_name, so slim avoids hauling every run's
    full cards array across the VPN on every page load.
    """
    with get_session() as session:
        _ensure_seeded(session)

        url_candidates: list[str] | None = None
        if url:
            from app.utils.canonical import normalize_url  # noqa: PLC0415

            raw = url.strip()
            try:
                normalised = normalize_url(raw)
            except Exception:  # noqa: BLE001
                normalised = raw
            url_candidates = list({raw, normalised, raw.rstrip("/"), normalised.rstrip("/")})

        want_engine = engine.strip().lower() if engine else None

        if slim:
            cols = select(
                ContentBetaRun.id,
                ContentBetaRun.url,
                ContentBetaRun.run_at,
                ContentBetaRun.model_name,
                ContentBetaRun.engine,
                ContentBetaRun.contexts_sent,
                ContentBetaRun.cards_returned,
                ContentBetaRun.validation,
                ContentBetaRun.human_review_status,
                ContentBetaRun.human_reviewed_by,
                ContentBetaRun.human_reviewed_at,
            ).order_by(ContentBetaRun.run_at.desc())
            if url_candidates is not None:
                cols = cols.where(ContentBetaRun.url.in_(url_candidates))
            if want_engine:
                cols = cols.where(ContentBetaRun.engine == want_engine)
            rows = session.execute(cols.limit(limit)).mappings().all()
            return [
                {
                    "id": r["id"],
                    "url": r["url"],
                    "run_at": r["run_at"].isoformat() if r["run_at"] else None,
                    "model_name": r["model_name"],
                    "engine": r["engine"],
                    "contexts_sent": r["contexts_sent"],
                    "cards_returned": r["cards_returned"],
                    "validation": r["validation"],
                    "human_review_status": r["human_review_status"],
                    "human_reviewed_by": r["human_reviewed_by"],
                    "human_reviewed_at": (
                        r["human_reviewed_at"].isoformat() if r["human_reviewed_at"] else None
                    ),
                }
                for r in rows
            ]

        stmt = select(ContentBetaRun).order_by(ContentBetaRun.run_at.desc())
        if url_candidates is not None:
            stmt = stmt.where(ContentBetaRun.url.in_(url_candidates))
        if want_engine:
            stmt = stmt.where(ContentBetaRun.engine == want_engine)
        rows = session.execute(stmt.limit(limit)).scalars().all()
        return [_run_to_dict(r) for r in rows]


@router.get("/runs/validated")
def list_validated_runs(limit: int = 200, verdict: str | None = None) -> list[dict[str, Any]]:
    """
    Return runs that have a completed validation. Optionally filter by verdict
    (pass / issues_found / fail). Sorted by validated_at desc, run_at as tiebreaker.
    """
    with get_session() as session:
        rows = session.execute(
            select(ContentBetaRun)
            .where(ContentBetaRun.validation.isnot(None))
            .order_by(ContentBetaRun.run_at.desc())
        ).scalars().all()
        results: list[dict[str, Any]] = []
        for r in rows:
            v = r.validation or {}
            if (v.get("status") or "") != "complete":
                continue
            if verdict and (v.get("verdict") or "") != verdict:
                continue
            results.append(_run_to_dict(r))
            if len(results) >= limit:
                break
        return results


@router.get("/runs/by-ids")
def get_runs_by_ids(ids: str = Query(..., description="Comma-separated run IDs")) -> dict[str, Any]:
    """Slim status payload for a known set of run IDs. Used by the /progress view
    to poll a batch submission without re-fetching the full cards JSON each tick.
    """
    id_list: list[int] = []
    for raw in (ids or "").split(","):
        s = raw.strip()
        if s.isdigit():
            id_list.append(int(s))
    if not id_list:
        return {"runs": []}
    if len(id_list) > 500:
        raise HTTPException(status_code=400, detail="Too many ids (max 500)")

    with get_session() as session:
        rows = session.execute(
            select(
                ContentBetaRun.id,
                ContentBetaRun.url,
                ContentBetaRun.cards_returned,
                ContentBetaRun.debug,
                ContentBetaRun.validation,
                ContentBetaRun.run_at,
            ).where(ContentBetaRun.id.in_(id_list))
        ).all()

        out: list[dict[str, Any]] = []
        for r in rows:
            debug = r.debug or {}
            status = debug.get("status") or "pending"
            validation = r.validation or {}
            out.append({
                "id": r.id,
                "url": r.url,
                "status": status,
                "cards_returned": r.cards_returned or 0,
                "error": debug.get("error"),
                "http_status": debug.get("http_status"),
                "redirect_location": debug.get("redirect_location"),
                "finished_at": debug.get("finished_at"),
                "run_at": r.run_at.isoformat() if r.run_at else None,
                "validation_status": validation.get("status"),
            })
        return {"runs": out}


@router.get("/runs/by-url")
def get_run_by_url(url: str, engine: str | None = None) -> dict[str, Any]:
    """
    Look up the most recent run for a URL where cards were returned.
    Matches on both the raw URL and its normalised form. Returns 404 if
    nothing usable exists.

    When `engine` is given ("llm" | "deterministic"), returns the latest run for
    that extractor only — used by the deterministic compare view to fetch the
    most recent LLM run for the same URL. `engine` is an indexed column, so this
    is a SQL predicate; runs predating the column default to "llm".
    """
    from app.utils.canonical import normalize_url  # noqa: PLC0415

    raw = (url or "").strip()
    if not raw:
        raise HTTPException(status_code=400, detail="url is required")
    normalised = normalize_url(raw)
    candidates = list({raw, normalised, raw.rstrip("/"), normalised.rstrip("/")})

    with get_session() as session:
        stmt = (
            select(ContentBetaRun)
            .where(ContentBetaRun.url.in_(candidates))
            .where(ContentBetaRun.cards_returned > 0)
            .order_by(ContentBetaRun.run_at.desc())
        )
        if engine:
            stmt = stmt.where(ContentBetaRun.engine == engine.strip().lower())
        run = session.execute(stmt.limit(1)).scalars().first()
        if run is None:
            raise HTTPException(status_code=404, detail="No run with cards found for this URL")
        return _run_to_dict(run)


@router.get("/runs/{run_id}")
def get_run(run_id: int) -> dict[str, Any]:
    with get_session() as session:
        run = session.get(ContentBetaRun, run_id)
        if run is None:
            raise HTTPException(status_code=404, detail="Run not found")
        return _run_to_dict(run)


class ReapStaleRequest(BaseModel):
    # Runs still pending/running but older than this are treated as dead. 0 means
    # "everything currently in-progress" (use after a known server stop).
    older_than_minutes: int = 10
    engine: Optional[str] = None


@router.post("/runs/reap-stale")
def reap_stale_runs(body: ReapStaleRequest) -> dict[str, Any]:
    """Mark in-progress runs that can never finish as failed.

    A run interrupted by a server stop keeps debug.status="pending"/"running"
    forever — it shows as "Running" in the workspace and makes the section view
    poll indefinitely. This reaps those: any run whose debug.status is
    pending/running and which started more than ``older_than_minutes`` ago is
    flagged failed (debug.aborted=True). Deterministic runs finish in seconds and
    even LLM runs in well under a minute, so a stale in-progress run is dead.
    """
    cutoff = datetime.utcnow() - timedelta(minutes=max(0, body.older_than_minutes))
    eng = (body.engine or "").strip().lower()
    eng = eng if eng in ("llm", "deterministic") else None

    with get_session() as session:
        # Filter the in-progress status in SQL (JSON path) so we don't scan every
        # historical run just to check a flag in Python.
        if session.bind.dialect.name == "mysql":
            status_pred = text(
                "JSON_UNQUOTE(JSON_EXTRACT(content_beta_runs.debug, '$.status')) "
                "IN ('pending', 'running')"
            )
        else:  # sqlite (dev) and other json_extract dialects
            status_pred = text(
                "json_extract(content_beta_runs.debug, '$.status') "
                "IN ('pending', 'running')"
            )
        # Select ONLY id + debug — never the full ORM object. The cards/contexts
        # JSON columns are huge, and pulling them for every stale row made this
        # endpoint take 30-40s (and the section page auto-fires it on mount).
        q = (
            select(ContentBetaRun.id, ContentBetaRun.debug)
            .where(ContentBetaRun.run_at < cutoff, status_pred)
        )
        if eng:
            q = q.where(ContentBetaRun.engine == eng)

        reaped: list[int] = []
        for run_id, debug_val in session.execute(q).all():
            debug = dict(debug_val or {})
            if debug.get("status") not in ("pending", "running"):
                continue  # belt-and-braces against JSON quirks
            debug["status"] = "failed"
            debug["aborted"] = True
            debug["error"] = debug.get("error") or (
                "Run aborted — the server stopped before it finished."
            )
            session.execute(
                update(ContentBetaRun)
                .where(ContentBetaRun.id == run_id)
                .values(debug=debug)
            )
            reaped.append(run_id)
        session.commit()

    return {"reaped": len(reaped), "run_ids": reaped}


@router.get("/runs/{run_id}/contexts")
def get_run_contexts(run_id: int) -> dict[str, Any]:
    """The DOM-harvested components the LLM actually saw for this run.

    Kept out of the by-ids poll (full html_snippets are heavy); fetched
    on-demand when a reviewer opens a card's "what the model saw" detail.
    Each context carries a context_number that maps to a card's context_number.
    """
    with get_session() as session:
        run = session.get(ContentBetaRun, run_id)
        if run is None:
            raise HTTPException(status_code=404, detail="Run not found")
        contexts = run.contexts or []
        return {
            "run_id": run.id,
            "url": run.url,
            "contexts_sent": run.contexts_sent,
            "count": len(contexts),
            "contexts": contexts,
        }


@router.get("/runs/{run_id}/s3-html")
async def get_run_s3_html(run_id: int, download: bool = False) -> Response:
    """Stream the archived S3 HTML for this run's URL straight to the browser.

    Live pull on every request — no DB storage, no on-disk cache. By default
    injects a `<base href="…">` tag so relative URLs (CSS, JS, images, internal
    links) resolve against the original Forbes origin rather than the backend.

    When `download=true`, the raw archived HTML is returned verbatim (no
    `<base>` injection) with a `Content-Disposition: attachment` header so the
    browser saves it as a file — i.e. the exact bytes stored in S3.
    """
    import re  # noqa: PLC0415
    from urllib.parse import urlparse  # noqa: PLC0415
    from app.utils.s3_utils import fetch_html_from_s3  # noqa: PLC0415

    with get_session() as session:
        run = session.get(ContentBetaRun, run_id)
        if run is None:
            raise HTTPException(status_code=404, detail="Run not found")
        url = run.url

    html, last_modified = await asyncio.to_thread(fetch_html_from_s3, url)
    if not html:
        raise HTTPException(status_code=404, detail=f"No archived HTML in S3 for {url}")

    base_headers = {
        "Cache-Control": "no-store, must-revalidate",
        "X-S3-Last-Modified": last_modified.isoformat() if last_modified else "",
        "X-Source-Url": url,
    }

    if download:
        # Build a readable, filesystem-safe filename from the URL path.
        parsed = urlparse(url)
        slug = (parsed.path or "").strip("/").replace("/", "-") or (parsed.netloc or "page")
        slug = re.sub(r"[^A-Za-z0-9._-]+", "-", slug).strip("-") or "page"
        filename = f"{slug}-run{run_id}.html"
        return Response(
            content=html,
            media_type="text/html; charset=utf-8",
            headers={
                **base_headers,
                "Content-Disposition": f'attachment; filename="{filename}"',
            },
        )

    base_tag = f'<base href="{url}">'
    if re.search(r"<head[^>]*>", html, flags=re.IGNORECASE):
        html_out = re.sub(
            r"(<head[^>]*>)",
            lambda m: m.group(1) + base_tag,
            html,
            count=1,
            flags=re.IGNORECASE,
        )
    else:
        html_out = base_tag + html

    return Response(
        content=html_out,
        media_type="text/html; charset=utf-8",
        headers=base_headers,
    )


class ExtractRequest(BaseModel):
    url: str
    model: str | None = None
    # Optional path overrides. If not provided, we auto-look them up from
    # content_pages by URL. Useful to set explicitly when testing prompts on
    # a URL whose catalogued classification you want to override.
    page_type: str | None = None
    vertical: str | None = None
    # Skip the S3 archive and fetch live via ScrapingBee. Use when the archived
    # HTML is stale (e.g. page updated after the last crawl).
    force_live: bool = False
    # "llm" (default) → extract_beta; "deterministic" → extract_deterministic.
    engine: str = "llm"


class ValidateRequest(BaseModel):
    model: str | None = None
    page_type: str | None = None
    vertical: str | None = None
    force_live: bool = False


def _lookup_path_for_url(url: str) -> tuple[str | None, str | None]:
    """Auto-resolve (page_type, vertical) for a URL from content_pages.

    Returns (None, None) if no matching row. Used by extract/validate when
    the caller didn't pass page_type/vertical explicitly.
    """
    if not url:
        return (None, None)
    try:
        from app.utils.canonical import normalize_url  # noqa: PLC0415
        normalized = normalize_url(url)
    except Exception:
        normalized = url
    with get_session() as session:
        row = session.execute(
            select(ContentPage.page_type, ContentPage.vertical)
            .where(ContentPage.url == normalized)
            .limit(1)
        ).first()
        if row is None and normalized != url:
            row = session.execute(
                select(ContentPage.page_type, ContentPage.vertical)
                .where(ContentPage.url == url)
                .limit(1)
            ).first()
    if row is None:
        return (None, None)
    return (row.page_type, row.vertical)


def _catalogued_for_extract_status(status: str | None) -> int | None:
    """Map a terminal extract status to ``content_pages.catalogued``.

    0=pending, 1=done, 2=error (legacy convention shared with process_content).
    """
    if not status or status in ("pending", "running", "queued", "cancelled"):
        return None
    if status == "failed":
        return 2
    return 1


def _persist_page_catalogued(url: str, catalogued: int) -> None:
    """Write ``content_pages.catalogued`` after a finished extraction run."""
    if catalogued not in (0, 1, 2):
        return
    try:
        from app.utils.canonical import normalize_url  # noqa: PLC0415

        normalized = normalize_url(url)
    except Exception:  # noqa: BLE001
        normalized = url
    try:
        with get_bg_session() as session:
            page = session.execute(
                select(ContentPage).where(ContentPage.url == normalized).limit(1)
            ).scalar_one_or_none()
            if page is None and normalized != url:
                page = session.execute(
                    select(ContentPage).where(ContentPage.url == url).limit(1)
                ).scalar_one_or_none()
            if page is None:
                return
            page.catalogued = catalogued
            page.last_seen = date.today()
            session.commit()
            logger.info(
                f"[extract] persisted content_pages.catalogued={catalogued} for {normalized}"
            )
    except Exception as e:  # noqa: BLE001
        logger.warning(f"[extract] could not persist catalogued for {url}: {e}")


def _persist_page_http_status(
    url: str,
    status_code: int | None,
    canonical_url: str | None = None,
) -> None:
    """Write the live HTTP status (and resolved/canonical URL) back to the
    matching content_pages row.

    Called from the extraction background task whenever we learn a URL's
    current status — a 301/302 redirect, a 4xx / soft-404, or a clean 200.
    Keeping content_pages.status_code fresh lets review-pool seeding skip
    pages that now redirect or 404 instead of repeatedly sampling them
    (which is the daily friction this addresses). The per-run debug JSON
    still carries the same signal for the UI; this just promotes it to the
    durable inventory row.

    Best-effort: never raises into the caller. A URL with no content_pages
    row (ad-hoc extraction) is a silent no-op.
    """
    if not url or not status_code:
        return
    try:
        from app.utils.canonical import normalize_url  # noqa: PLC0415
        normalized = normalize_url(url)
    except Exception:  # noqa: BLE001
        normalized = url
    try:
        with get_bg_session() as session:
            page = session.execute(
                select(ContentPage).where(ContentPage.url == normalized).limit(1)
            ).scalar_one_or_none()
            if page is None and normalized != url:
                page = session.execute(
                    select(ContentPage).where(ContentPage.url == url).limit(1)
                ).scalar_one_or_none()
            if page is None:
                return
            page.status_code = int(status_code)
            if canonical_url:
                page.canonical_url = canonical_url
            session.commit()
            logger.info(
                f"[extract] persisted content_pages.status_code={status_code} "
                f"for {normalized}"
                + (f" canonical={canonical_url}" if canonical_url else "")
            )
    except Exception as e:  # noqa: BLE001
        logger.warning(f"[extract] could not persist page status for {url}: {e}")


def _persist_page_indexability(url: str, html: str) -> None:
    """Derive Google indexability from catalogue-fetch HTML and write content_pages.

    Same HTML already pulled via S3/ScrapingBee for extraction — no extra fetch.
    Best-effort; never raises into the extraction path.
    """
    if not url or not html:
        return
    try:
        from app.services.content_indexability import persist_indexability_from_html

        flag = persist_indexability_from_html(url, html, source="catalogue")
        if flag is not None:
            logger.info(
                f"[extract] persisted content_pages.is_indexable={flag} for {url}"
            )
    except Exception as e:  # noqa: BLE001
        logger.warning(f"[extract] could not persist indexability for {url}: {e}")


# Markers that almost always appear on Forbes' soft-404 templates. These are
# Forbes-specific because that's the only domain we catalogue — the og:title
# and <title> markers are the strongest signals (Forbes' template puts "404"
# in both regardless of the page's HTTP status code, including 403 anti-bot
# responses that still serve the not-found chrome). The phrase markers are
# secondary fallbacks for layout changes.
_SOFT_404_HARD_MARKERS = (
    'og:title" content="404"',
    'og:title" content="404 — ',
    'og:title" content="404 - ',
    "<title>404</title>",
    "<title>404 — ",
    "<title>404 - ",
)
_SOFT_404_PHRASE_MARKERS = (
    "page not found",
    "page you requested could not be found",
    "page you were looking for",
    "this page doesn't exist",
    "this page does not exist",
    "404 — page not found",
    "404 - page not found",
    "we can't find the page",
    "we couldn't find the page",
    "sorry, that page",
    "oops! we can't find",
    "the page you're looking for",
    "the page you are looking for",
)


def _looks_like_soft_404(html: str | None) -> bool:
    """Heuristic: is this HTML really a not-found template?

    Forbes returns the not-found template for genuinely missing pages
    behind a range of HTTP statuses — 200 (true soft 404), 403 (anti-bot
    still serves the not-found chrome), occasionally 404 itself. So this
    runs regardless of HTTP status; the caller decides what to do with
    the verdict.

    Strong signal (any one of):
      - og:title meta tag value is "404"
      - <title>404...</title>

    Phrase signal (any one of `_SOFT_404_PHRASE_MARKERS`) PLUS no
    `data-ecom-product` anchors. The data-ecom-product check guards
    against false positives where a real editorial article discusses
    missing pages.
    """
    if not html:
        return False

    # Strong markers — present even when the page is otherwise un-content-y,
    # and reliable enough that we don't require the data-ecom-product gate.
    for marker in _SOFT_404_HARD_MARKERS:
        if marker in html:
            return True

    if "data-ecom-product" in html:
        return False
    lowered = html.lower()
    return any(marker in lowered for marker in _SOFT_404_PHRASE_MARKERS)


async def _peek_url_status(url: str) -> tuple[int, str | None]:
    """Return (status_code, location_header_if_redirect).

    Uses a GET with follow_redirects=False so we surface the first hop's
    status. Doesn't actually read the body — closes immediately. Falls back
    to HEAD/GET errors gracefully.
    """
    import httpx  # noqa: PLC0415

    try:
        async with httpx.AsyncClient(follow_redirects=False, timeout=15.0) as client:
            try:
                resp = await client.head(url, headers={"User-Agent": "Mozilla/5.0"})
            except httpx.HTTPError:
                resp = await client.get(
                    url,
                    headers={"User-Agent": "Mozilla/5.0"},
                )
            # Some servers reject HEAD with 405 — retry with GET.
            if resp.status_code == 405:
                resp = await client.get(
                    url,
                    headers={"User-Agent": "Mozilla/5.0"},
                )
            location = resp.headers.get("location") if 300 <= resp.status_code < 400 else None
            return resp.status_code, location
    except Exception:
        return 0, None


async def _run_extraction_background(
    run_id: int,
    url: str,
    model: str | None,
    page_type: str | None = None,
    vertical: str | None = None,
    force_live: bool = False,
    engine: str = "llm",
    pre_claimed: bool = False,
) -> None:
    """Long-running extraction. Updates the run row in place as it progresses.

    Status transitions: pending → running → (complete | failed | no_data | redirected | unreachable).
    Stored in debug.status so proxy timeouts on the POST are irrelevant — the
    frontend polls the DB row.

    engine: "llm" (default) routes to extract_beta (single OpenAI call);
    "deterministic" routes to extract_deterministic (pure-Python, no LLM). Both
    share identical fetch + status handling and return the same card shape — the
    only difference is which extractor turns html → cards.
    """
    # Pick the extractor by engine. Both have the same (url, html, *, model_override,
    # page_type, vertical) signature and return shape, so the call site is uniform.
    if engine == "deterministic":
        from app.ai.extract_deterministic import extract_deterministic as _extract  # noqa: PLC0415
    else:
        from app.ai.extract_beta import extract_beta as _extract  # noqa: PLC0415
    from app.crawler.scrape import fetch_html, forbes_status_check  # noqa: PLC0415

    def _patch_sync(d_updates: dict[str, Any], **row_updates: Any) -> None:
        with get_bg_session() as s:
            r = s.get(ContentBetaRun, run_id)
            if r is None:
                return
            d = dict(r.debug or {})
            d.update(d_updates)
            r.debug = d
            for k, v in row_updates.items():
                setattr(r, k, v)
            s.commit()

    async def _patch(d_updates: dict[str, Any], **row_updates: Any) -> None:
        # CRITICAL: offload the blocking DB round-trip to a worker thread. This
        # coroutine runs on the main event loop; on the shared RDS over the VPN
        # each get+commit is hundreds of ms (the final cards/contexts persist is a
        # multi-MB write — even slower). Running it inline froze the event loop, so
        # a catalogue starved every concurrent HTTP request and pages stopped
        # loading. asyncio.to_thread keeps the loop free to serve foreground work.
        await asyncio.to_thread(_patch_sync, d_updates, **row_updates)

    async def _finish(d_updates: dict[str, Any], **row_updates: Any) -> None:
        """Persist run row and flip ``content_pages.catalogued`` when terminal."""
        await _patch(d_updates, **row_updates)
        flag = _catalogued_for_extract_status(d_updates.get("status"))
        if flag is not None:
            await asyncio.to_thread(_persist_page_catalogued, url, flag)

    # Queue-sourced runs were already flipped to status="running" (and stamped
    # with claimed_at/worker/claim_token) by _claim_pending_sync in the SAME
    # UPDATE that won the row — re-writing it here is a wasted ~700ms round-trip
    # (get + commit) over the VPN, multiplied across every row of a big drain.
    # Only the legacy direct fan-out path (and single-run callers) still need it.
    if not pre_claimed:
        await _patch({"status": "running", "engine": engine, "started_at": datetime.utcnow().isoformat()})

    try:
        # --- Free status pre-check via Forbes internal whitelisted UA ---
        # Forbes whitelists ForbesInternalMarketplaceBotUA at the CDN, so a plain
        # httpx GET (no ScrapingBee, no credits) returns real 301/404/200 etc.
        # Skip on ?check=b CMS variants — those don't follow the same URL patterns.
        from app.utils.canonical import url_has_check_b  # noqa: PLC0415
        pre_status: int = 0
        if not url_has_check_b(url):
            pre_status, pre_location = await forbes_status_check(url)
            logger.info(
                f"[extract] Pre-check | run_id={run_id} url={url} "
                f"status={pre_status} location={pre_location or '—'}"
            )
            if pre_status == 404:
                await asyncio.to_thread(_persist_page_http_status,url, 404)
                await _finish({
                    "status": "unreachable",
                    "http_status": 404,
                    "error": "Page not found (HTTP 404)",
                    "finished_at": datetime.utcnow().isoformat(),
                })
                return
            pre_redirect = _redirect_disposition(url, pre_status, pre_location)
            if pre_redirect:
                # A consent gate pointing back at this same page is not a
                # redirect: the page is live behind Forbes' cookie gateway, which
                # fires on cookieless/non-US requests. fetch_html already retries
                # through a US proxy, so treat the bounce as inconclusive (0) and
                # fall through. Recording it would stamp 302 + the gate URL onto a
                # live inventory row and auto-exclude it from future cataloguing.
                if pre_redirect == "consent_gate":
                    logger.info(
                        f"[extract] Pre-check hit consent gate — not a redirect | "
                        f"run_id={run_id} url={url}"
                    )
                    pre_status = 0
                else:
                    await asyncio.to_thread(_persist_page_http_status,url, pre_status, pre_location)
                    await _finish({
                        "status": "redirected",
                        "redirect_status": pre_status,
                        "redirect_location": pre_location,
                        "finished_at": datetime.utcnow().isoformat(),
                    })
                    return
            # pre_status == 0 (network failure) → fall through and try anyway.
            # pre_status == 200 → fall through to full fetch.

        # --- Full fetch (S3 archive → ScrapingBee fallback) ---
        # `fetch_meta` lets us tell a genuine archive MISS from an S3 ACCESS error
        # (expired creds / AccessDenied). Both fall back to ScrapingBee, but the
        # access error is recorded on the run so it's not invisible (task #22).
        fetch_meta: dict[str, Any] = {}
        status_code, html, resolved_url = await fetch_html(
            url, render_js=True, force_live=force_live, meta=fetch_meta,
            # Already ran forbes_status_check above — pass the result so the
            # S3-hit redirect guard doesn't repeat the request. 0 (inconclusive,
            # e.g. rate-limited) makes the guard re-check inside fetch_html.
            precheck_status=pre_status,
            # These are US pages, and a non-US proxy gets bounced to Forbes'
            # consent gate — which this code path would record as a 302 on the
            # inventory row, auto-excluding a live page.
            country_code=CONTENT_FETCH_COUNTRY,
        )
        arch_dbg: dict[str, Any] = {}
        if fetch_meta.get("archive_status") == "error":
            arch_dbg = {
                "archive_status": "error",
                "archive_error": fetch_meta.get("archive_error"),
            }
            logger.warning(
                f"[extract] S3 archive access error | run_id={run_id} url={url} "
                f"detail={fetch_meta.get('archive_error')} — used ScrapingBee fallback"
            )
        logger.info(
            f"[extract] fetch_html result | run_id={run_id} url={url} "
            f"http_status={status_code} resolved={resolved_url or '—'} html_bytes={len(html) if html else 0} "
            f"archive_status={fetch_meta.get('archive_status')}"
        )
        fetch_redirect = _redirect_disposition(url, status_code, resolved_url)
        if fetch_redirect:
            # Same guard as the pre-check: fetch_html retries consent-gated URLs
            # through a US proxy, so a gate still wrapping this page means the
            # fetch failed, not that the page moved. Fail the run (catalogued=2)
            # without writing a dead status, leaving the page retryable.
            if fetch_redirect == "consent_gate":
                logger.warning(
                    f"[extract] Consent gate survived US-proxy retry | "
                    f"run_id={run_id} url={url} gate={resolved_url}"
                )
                failure = _consent_gate_failure()
                failure["finished_at"] = datetime.utcnow().isoformat()
                await _finish(failure)
                return
            await asyncio.to_thread(_persist_page_http_status,url, status_code, resolved_url)
            await _finish({
                "status": "redirected",
                "redirect_status": status_code,
                "redirect_location": resolved_url,
                "finished_at": datetime.utcnow().isoformat(),
            })
            return

        # Soft-404 detection runs BEFORE the 4xx unreachable branch on
        # purpose: Forbes returns the not-found template behind a range
        # of HTTP statuses (200, 403, sometimes 404) — we want all three
        # to land on the same `soft_404=true` verdict so the UI can label
        # them consistently as "404 page" rather than "Unreachable HTTP X".
        if _looks_like_soft_404(html):
            # Persist as 404 even when served behind HTTP 200 so seeding
            # excludes it — the page IS a not-found template regardless of
            # the status code Forbes wrapped it in.
            await asyncio.to_thread(_persist_page_http_status,url, 404)
            # Still record indexability from the HTML we already have.
            await asyncio.to_thread(_persist_page_indexability, url, html)
            await _finish({
                "status": "unreachable",
                "http_status": status_code if status_code else 200,
                "soft_404": True,
                "error": (
                    f"Page not found — 404 template detected"
                    + (f" (HTTP {status_code})" if status_code else "")
                ),
                "finished_at": datetime.utcnow().isoformat(),
            })
            return

        if status_code and 400 <= status_code < 500:
            await asyncio.to_thread(_persist_page_http_status,url, status_code)
            if html:
                await asyncio.to_thread(_persist_page_indexability, url, html)
            await _finish({
                "status": "unreachable",
                "http_status": status_code,
                "error": f"Page unreachable (HTTP {status_code})",
                "finished_at": datetime.utcnow().isoformat(),
            })
            return
        # 5xx or any other non-2xx with no usable html
        if not html or (status_code and status_code >= 500):
            await _finish({
                "status": "failed",
                # When S3 access failed, the fallback was our only shot — say so,
                # since "fetch failed" alone hides that the archive path is broken.
                "error": (
                    f"fetch failed (status={status_code}; "
                    f"S3 archive inaccessible: {arch_dbg['archive_error']})"
                    if arch_dbg else f"fetch failed (status={status_code})"
                ),
                "finished_at": datetime.utcnow().isoformat(),
                **arch_dbg,
            })
            return

        # Google indexability from the same HTML used for extraction (no extra fetch).
        await asyncio.to_thread(_persist_page_indexability, url, html)

        logger.info(f"[extract] HTML ready, calling {engine} extractor | run_id={run_id} url={url}")
        _t0 = time.perf_counter()
        result = await _extract(
            url, html,
            model_override=model,
            page_type=page_type,
            vertical=vertical,
        )
        _elapsed = time.perf_counter() - _t0
        cards = result.get("cards", []) or []
        # Blank name-as-id / free-text junk in the item_id slot BEFORE the debug
        # summaries below are computed and the cards persist. Post-extraction
        # only — item_id is a dedup key inside the extractors (see helper doc).
        _junk_ids = _scrub_junk_item_ids(cards)
        debug = result.get("debug", {}) or {}
        if _junk_ids:
            debug["item_ids_scrubbed"] = _junk_ids
        debug["engine"] = engine
        debug["status"] = "complete" if cards else "no_data"
        debug["finished_at"] = datetime.utcnow().isoformat()
        # Self-heal: the page resolved cleanly, so refresh the inventory row.
        # A page previously marked 3xx/4xx that now returns 200 becomes
        # samplable again; a 200 stays 200. BUT only when the live status was
        # actually verified — an S3 archive hit served while the free status
        # check was inconclusive (rate limit → 0) must not overwrite a
        # possibly-redirected/dead page row with 200 (hurricane-erin bug).
        if fetch_meta.get("status_verified", True):
            await asyncio.to_thread(_persist_page_http_status,url, status_code or 200, resolved_url)
        else:
            debug["status_unverified"] = True
            logger.warning(
                f"[extract] Skipping page-status self-heal — live status unverified | run_id={run_id} url={url}"
            )
        logger.info(f"[extract] Done | run_id={run_id} url={url} cards={len(cards)} status={debug['status']} took={_elapsed:.1f}s")
        # Preserve the raw card count for evals/diagnostics; the user-facing
        # `cards_returned` is the deduped value so the status badge ("X cards")
        # matches what the UI actually renders (mobile+desktop tables collapsed).
        debug["cards_returned_raw"] = len(cards)
        # Precompute the per-type tallies so the consumer /pages list can render
        # the Components column without re-loading the full cards JSON per request.
        debug["card_type_counts"] = _card_type_counts(cards)
        # Precompute distinct affiliate networks for the same reason (network
        # filter + facet on the consumer list run off this, not the cards blob).
        debug["networks"] = _card_networks(cards)
        # Precompute distinct numeric product PIDs so the per-sub-vertical PID
        # report overview can count pages + products without the cards blob.
        debug["product_pids"] = _card_product_pids(cards)
        # Precompute distinct product PIDs per component family so the PID report
        # overview can show the "products by component type" breakdown at every
        # level without the cards blob.
        debug["product_pids_by_component"] = _card_product_pids_by_component(cards)
        # Precompute distinct brand + product names so the consumer /pages brand
        # dropdown facet and the product-name typeahead never load the cards blob.
        debug["brands"] = _card_brands(cards)
        debug["products"] = _card_product_names(cards)
        # Record an S3 archive access error even on success: extraction worked via
        # the ScrapingBee fallback, but the archive path was degraded — surface it
        # so a credential outage isn't invisible just because cards came back.
        if arch_dbg:
            debug.update(arch_dbg)

        await _finish(
            debug,
            contexts_sent=debug.get("contexts_sent", 0),
            cards_returned=_deduped_card_count(cards),
            cards=cards,
            contexts=result.get("contexts") or [],
        )
        logger.info(f"[extract] DB updated | run_id={run_id} status={debug['status']}")
    except asyncio.TimeoutError:
        # asyncio.TimeoutError has an empty str() — surface a useful message
        # instead of a blank `error` field. Most often this fires when the
        # OpenAI call exceeded the asyncio.wait_for budget (200s in
        # extract_beta); means the API was slow, not that our code crashed.
        logger.warning(f"[extract] Timeout | run_id={run_id} url={url}")
        await _finish({
            "status": "failed",
            "error": "OpenAI call timed out (>200s). API was slow or queued — try re-cataloguing.",
            "timeout": True,
            "finished_at": datetime.utcnow().isoformat(),
        })
    except Exception as e:  # noqa: BLE001
        # Fall through with a useful message even when str(e) is empty
        # (some exception classes have unhelpful default __str__).
        msg = (str(e) or repr(e) or f"{type(e).__name__}: <no message>").strip()
        logger.exception(f"[extract] Unexpected error | run_id={run_id} url={url} error={msg[:200]}")
        try:
            await _finish({
                "status": "failed",
                "error": msg[:500],
                "finished_at": datetime.utcnow().isoformat(),
            })
        except Exception as patch_err:  # noqa: BLE001
            logger.error(f"[extract] _patch also failed | run_id={run_id} patch_error={patch_err!r}")


@router.post("/runs/extract")
async def extract_run(req: ExtractRequest, background_tasks: BackgroundTasks) -> dict[str, Any]:
    """Queue an on-demand extraction. Returns the new run row immediately with
    status='pending' in debug; the actual work runs in a background task and
    the row is updated in place. Avoids cloudflare/proxy timeouts.
    """
    url = (req.url or "").strip()
    if not url:
        raise HTTPException(status_code=400, detail="url is required")

    # Auto-lookup path identifiers when caller didn't pass them.
    page_type = req.page_type
    vertical = req.vertical
    if page_type is None or vertical is None:
        auto_pt, auto_v = _lookup_path_for_url(url)
        page_type = page_type or auto_pt
        vertical = vertical or auto_v

    engine = "deterministic" if (req.engine or "llm").lower() == "deterministic" else "llm"

    with get_session() as session:
        run = ContentBetaRun(
            url=url,
            engine=engine,
            model_name=("deterministic-v1" if engine == "deterministic"
                        else (req.model or settings.openai_model)),
            contexts_sent=0,
            cards_returned=0,
            cards=[],
            debug={
                "status": "pending",
                "engine": engine,
                "queued_at": datetime.utcnow().isoformat(),
                "requested_page_type": page_type,
                "requested_vertical": vertical,
                "force_live": req.force_live,
            },
        )
        session.add(run)
        session.commit()
        session.refresh(run)
        run_id = run.id
        run_dict = _run_to_dict(run)

    background_tasks.add_task(
        _run_extraction_background, run_id, url, req.model, page_type, vertical, req.force_live, engine,
    )
    return run_dict


async def _run_validation_background(
    run_id: int,
    model: str | None = None,
    page_type: str | None = None,
    vertical: str | None = None,
) -> None:
    """Run vision-LLM validation for an existing run. Updates the row in place."""
    from app.ai.validate_beta import validate_run  # noqa: PLC0415

    with get_session() as s:
        r = s.get(ContentBetaRun, run_id)
        if r is None:
            return
        url = r.url
        # Drop mobile-table variants — they duplicate desktop rows and only
        # exist in the mobile DOM, not the desktop screenshot.
        cards = _cards_for_validation(list(r.cards or []))
        # Mark as running so the frontend can show a spinner
        r.validation = {"status": "running", "started_at": datetime.utcnow().isoformat()}
        s.commit()

    logger.info(f"[validate] Starting | run_id={run_id} url={url} cards={len(cards)}")
    _t0 = time.perf_counter()
    try:
        result = await validate_run(
            url, cards,
            model=model,
            page_type=page_type,
            vertical=vertical,
        )
        result["status"] = "complete"
        _elapsed = time.perf_counter() - _t0
        logger.info(f"[validate] Done | run_id={run_id} verdict={result.get('verdict')} took={_elapsed:.1f}s")
    except Exception as e:  # noqa: BLE001
        _elapsed = time.perf_counter() - _t0
        logger.exception(f"[validate] Failed | run_id={run_id} took={_elapsed:.1f}s error={e!r}")
        result = {"status": "failed", "error": str(e)[:500]}

    with get_session() as s:
        r = s.get(ContentBetaRun, run_id)
        if r is None:
            return
        r.validation = result
        s.commit()
    logger.info(f"[validate] DB updated | run_id={run_id} status={result.get('status')}")


async def _run_dual_validation_background(
    run_id: int,
    model: str | None = None,
    page_type: str | None = None,
    vertical: str | None = None,
    force_live: bool = False,
) -> None:
    """Run BOTH the screenshot and HTML checkers and store the merged digest.

    Result is written to `run.validation` with mode="dual": the merged issue
    list (with per-issue agreement + confidence) plus each checker's raw report
    under `sources`. The combined verdict remains at the top level so the
    existing single-validate UI degrades gracefully.
    """
    from app.ai.dual_validate import dual_validate  # noqa: PLC0415

    with get_session() as s:
        r = s.get(ContentBetaRun, run_id)
        if r is None:
            return
        url = r.url
        cards = _cards_for_validation(list(r.cards or []))
        r.validation = {"status": "running", "mode": "dual", "started_at": datetime.utcnow().isoformat()}
        s.commit()

    logger.info(f"[validate-dual] Starting | run_id={run_id} url={url} cards={len(cards)}")
    _t0 = time.perf_counter()
    try:
        result = await dual_validate(
            url, cards, model=model, page_type=page_type, vertical=vertical,
            force_live=force_live,
        )
        result["status"] = "complete"
        _elapsed = time.perf_counter() - _t0
        logger.info(
            f"[validate-dual] Done | run_id={run_id} verdict={result.get('verdict')} "
            f"agreed={result.get('counts', {}).get('agreed')} took={_elapsed:.1f}s"
        )
    except Exception as e:  # noqa: BLE001
        _elapsed = time.perf_counter() - _t0
        logger.exception(f"[validate-dual] Failed | run_id={run_id} took={_elapsed:.1f}s error={e!r}")
        result = {"status": "failed", "mode": "dual", "error": str(e)[:500]}

    with get_session() as s:
        r = s.get(ContentBetaRun, run_id)
        if r is None:
            return
        r.validation = result
        s.commit()
    logger.info(f"[validate-dual] DB updated | run_id={run_id} status={result.get('status')}")


@router.post("/runs/{run_id}/validate-dual")
def validate_run_dual_endpoint(
    run_id: int,
    background_tasks: BackgroundTasks,
    req: ValidateRequest | None = None,
) -> dict[str, Any]:
    """Queue a dual-checker validation (screenshot + HTML) for this run.

    Optional body: { "model": "<override>", "page_type": ..., "vertical": ... }.
    """
    with get_session() as session:
        run = session.get(ContentBetaRun, run_id)
        if run is None:
            raise HTTPException(status_code=404, detail="Run not found")
        if not run.cards:
            raise HTTPException(status_code=400, detail="Run has no cards to validate")
        run.validation = {"status": "queued", "mode": "dual", "queued_at": datetime.utcnow().isoformat()}
        session.commit()
        session.refresh(run)
        run_dict = _run_to_dict(run)

    model = (req.model if req else None)
    page_type = (req.page_type if req else None)
    vertical = (req.vertical if req else None)
    force_live = (req.force_live if req else False)
    if page_type is None or vertical is None:
        auto_pt, auto_v = _lookup_path_for_url(run_dict.get("url", ""))
        page_type = page_type or auto_pt
        vertical = vertical or auto_v
    background_tasks.add_task(
        _run_dual_validation_background, run_id, model, page_type, vertical, force_live,
    )
    return run_dict


@router.post("/runs/{run_id}/validate")
def validate_run_endpoint(
    run_id: int,
    background_tasks: BackgroundTasks,
    req: ValidateRequest | None = None,
) -> dict[str, Any]:
    """Queue a vision-LLM validation pass against the latest cards for this run.

    Optional request body: { "model": "<model-name>" } to override the
    default vision model.
    """
    with get_session() as session:
        run = session.get(ContentBetaRun, run_id)
        if run is None:
            raise HTTPException(status_code=404, detail="Run not found")
        if not run.cards:
            raise HTTPException(status_code=400, detail="Run has no cards to validate")
        run.validation = {"status": "queued", "queued_at": datetime.utcnow().isoformat()}
        session.commit()
        session.refresh(run)
        run_dict = _run_to_dict(run)

    model = (req.model if req else None)
    page_type = (req.page_type if req else None)
    vertical = (req.vertical if req else None)
    if page_type is None or vertical is None:
        auto_pt, auto_v = _lookup_path_for_url(run_dict.get("url", ""))
        page_type = page_type or auto_pt
        vertical = vertical or auto_v
    background_tasks.add_task(
        _run_validation_background, run_id, model, page_type, vertical,
    )
    return run_dict


@router.delete("/runs/{run_id}")
def delete_run(run_id: int) -> dict[str, Any]:
    """Delete a single run by id."""
    with get_session() as session:
        run = session.get(ContentBetaRun, run_id)
        if run is None:
            raise HTTPException(status_code=404, detail="Run not found")
        session.delete(run)
        session.commit()
        return {"deleted": run_id}


@router.post("/runs/seed")
def seed_runs() -> dict[str, Any]:
    """Seed the fixture JSON files into the DB (idempotent: skips if records already exist)."""
    with get_session() as session:
        already_has_data = session.execute(select(ContentBetaRun)).first() is not None
        if already_has_data:
            total = len(session.execute(select(ContentBetaRun)).scalars().all())
            return {"seeded": 0, "total": total}
        _ensure_seeded(session)
        total = len(session.execute(select(ContentBetaRun)).scalars().all())
        return {"seeded": total, "total": total}


# ─── evals ────────────────────────────────────────────────────────────────────

from app.ai.pricing import PRICING, PRICING_AS_OF, estimate_cost_usd as _estimate_cost_usd  # noqa: E402


def _link_filled(link: dict[str, Any] | None) -> bool:
    return bool(link and link.get("url"))


def _summarise_cards(cards: list[dict[str, Any]]) -> dict[str, Any]:
    """Field-completeness counters for one run's cards."""
    n = len(cards)
    if n == 0:
        return {"cards": 0}
    counts = {
        "cards": n,
        "brand_name": 0,
        "product_name": 0,
        "star_rating": 0,
        "network": 0,
        "image_link": 0,
        "name_link": 0,
        "any_button": 0,
        "any_other": 0,
        "is_image_only": 0,
        "is_text_only": 0,
        "monetised": 0,
    }
    button_link_total = 0
    other_link_total = 0
    by_card_type: dict[str, int] = {}
    for c in cards:
        if c.get("brand_name"):       counts["brand_name"] += 1
        if c.get("product_name"):     counts["product_name"] += 1
        if c.get("star_rating"):      counts["star_rating"] += 1
        if c.get("network"):          counts["network"] += 1
        if _link_filled(c.get("image_link")): counts["image_link"] += 1
        if _link_filled(c.get("name_link")):  counts["name_link"] += 1
        bl = [b for b in (c.get("button_links") or []) if _link_filled(b)]
        ol = [b for b in (c.get("other_links") or [])  if _link_filled(b)]
        button_link_total += len(bl)
        other_link_total += len(ol)
        if bl: counts["any_button"] += 1
        if ol: counts["any_other"]  += 1
        if c.get("is_image_only"): counts["is_image_only"] += 1
        if c.get("is_text_only"):  counts["is_text_only"]  += 1
        if c.get("is_monetised"):  counts["monetised"]     += 1
        ct = c.get("card_type") or "unknown"
        by_card_type[ct] = by_card_type.get(ct, 0) + 1
    counts["button_links_total"] = button_link_total
    counts["other_links_total"]  = other_link_total
    counts["by_card_type"] = by_card_type
    return counts


@router.get("/evals")
def evals_summary() -> dict[str, Any]:
    """Aggregate stats across all runs — for the Evals dashboard.

    Returns:
      summary       — totals + averages across every run
      by_model      — same metrics, grouped by model_name
      by_url        — completion ratio per URL (one row per distinct URL,
                      using the most recent run for that URL)
      runs          — full list of recent runs with eval-relevant fields only
                      (no `cards` payload, to keep the response small)
    """
    with get_session() as session:
        rows = session.execute(
            select(ContentBetaRun).order_by(ContentBetaRun.run_at.desc())
        ).scalars().all()

    total_runs = len(rows)
    total_input = total_output = total_cached = total_total = 0
    total_cost = 0.0
    total_duration_ms = 0
    duration_count = 0
    total_contexts_all = 0
    total_cards_all = 0
    field_totals = {
        "cards": 0, "brand_name": 0, "product_name": 0, "star_rating": 0,
        "network": 0, "image_link": 0, "name_link": 0, "any_button": 0,
        "any_other": 0, "is_image_only": 0, "is_text_only": 0, "monetised": 0,
        "button_links_total": 0, "other_links_total": 0,
    }
    by_card_type_total: dict[str, int] = {}

    by_model: dict[str, dict[str, Any]] = {}
    by_url_seen: dict[str, dict[str, Any]] = {}
    runs_summary: list[dict[str, Any]] = []

    for r in rows:
        debug = r.debug or {}
        cards = r.cards or []
        model = debug.get("model") or r.model_name or "unknown"
        in_tok = debug.get("input_tokens") or 0
        out_tok = debug.get("output_tokens") or 0
        tot_tok = debug.get("total_tokens") or (in_tok + out_tok)
        cached_tok = debug.get("cached_input_tokens") or 0
        duration = debug.get("duration_ms")
        cost = _estimate_cost_usd(model, in_tok, cached_tok, out_tok)
        ratio = (r.cards_returned / r.contexts_sent) if r.contexts_sent else 0.0
        per_card = _summarise_cards(cards)

        total_input  += in_tok
        total_output += out_tok
        total_cached += cached_tok
        total_total  += tot_tok
        total_cost   += cost
        if duration is not None:
            total_duration_ms += int(duration)
            duration_count += 1
        total_contexts_all += int(r.contexts_sent or 0)
        total_cards_all += int(r.cards_returned or 0)

        for k in ("cards", "brand_name", "product_name", "star_rating",
                  "network", "image_link", "name_link", "any_button",
                  "any_other", "is_image_only", "is_text_only", "monetised",
                  "button_links_total", "other_links_total"):
            field_totals[k] += int(per_card.get(k, 0) or 0)
        for ct, n in (per_card.get("by_card_type") or {}).items():
            by_card_type_total[ct] = by_card_type_total.get(ct, 0) + n

        # by_model
        m = by_model.setdefault(model, {
            "model": model, "runs": 0, "input_tokens": 0, "output_tokens": 0,
            "cached_input_tokens": 0, "total_tokens": 0, "cost_usd": 0.0,
            "duration_ms": 0, "duration_count": 0, "completion_sum": 0.0,
            "cards_total": 0, "contexts_total": 0,
        })
        m["runs"] += 1
        m["input_tokens"]  += in_tok
        m["output_tokens"] += out_tok
        m["cached_input_tokens"] += cached_tok
        m["total_tokens"] += tot_tok
        m["cost_usd"] += cost
        if duration is not None:
            m["duration_ms"] += int(duration)
            m["duration_count"] += 1
        m["completion_sum"] += ratio
        m["cards_total"] += r.cards_returned or 0
        m["contexts_total"] += r.contexts_sent or 0

        # by_url — keep most recent only
        if r.url not in by_url_seen:
            by_url_seen[r.url] = {
                "url": r.url,
                "latest_run_id": r.id,
                "latest_run_at": r.run_at.isoformat() if r.run_at else None,
                "contexts": r.contexts_sent,
                "cards": r.cards_returned,
                "completion": ratio,
                "model": model,
                "input_tokens": in_tok,
                "output_tokens": out_tok,
                "duration_ms": duration,
                "cost_usd": cost,
            }

        runs_summary.append({
            "id": r.id,
            "url": r.url,
            "run_at": r.run_at.isoformat() if r.run_at else None,
            "model": model,
            "contexts_sent": r.contexts_sent,
            "cards_returned": r.cards_returned,
            "completion": round(ratio, 3),
            "input_tokens": in_tok,
            "output_tokens": out_tok,
            "cached_input_tokens": cached_tok,
            "total_tokens": tot_tok,
            "duration_ms": duration,
            "cost_usd": round(cost, 6),
            "response_status": debug.get("response_status"),
            "incomplete_reason": debug.get("incomplete_reason"),
        })

    # finalise per-model averages
    by_model_list = []
    for m in by_model.values():
        # Weighted completion: total cards extracted / total contexts sent.
        # Reflects total products captured, not the per-run ratio mean.
        m["avg_completion"] = round(m["cards_total"] / m["contexts_total"], 3) if m["contexts_total"] else 0
        m["avg_duration_ms"] = (m["duration_ms"] // m["duration_count"]) if m["duration_count"] else None
        m["cost_usd"] = round(m["cost_usd"], 4)
        m.pop("completion_sum", None)
        m.pop("duration_count", None)
        m.pop("duration_ms", None)
        by_model_list.append(m)

    cards_total = field_totals["cards"]
    field_pct = {}
    if cards_total > 0:
        for k in ("brand_name", "product_name", "star_rating", "network",
                  "image_link", "name_link", "any_button", "any_other",
                  "is_image_only", "is_text_only", "monetised"):
            field_pct[k] = round(field_totals[k] / cards_total, 4)
        field_pct["avg_button_links_per_card"] = round(
            field_totals["button_links_total"] / cards_total, 3
        )
        field_pct["avg_other_links_per_card"] = round(
            field_totals["other_links_total"] / cards_total, 3
        )

    # Weighted: how many products did we actually extract vs ask for, total?
    avg_completion = round(total_cards_all / total_contexts_all, 3) if total_contexts_all else 0
    avg_duration_ms = (total_duration_ms // duration_count) if duration_count else None

    return {
        "summary": {
            "total_runs": total_runs,
            "total_input_tokens": total_input,
            "total_output_tokens": total_output,
            "total_cached_input_tokens": total_cached,
            "total_tokens": total_total,
            "total_cost_usd": round(total_cost, 4),
            "avg_completion": avg_completion,
            "avg_duration_ms": avg_duration_ms,
            "cache_hit_rate": round(total_cached / total_input, 4) if total_input else 0,
            "cards_total": cards_total,
            "field_completeness": field_pct,
            "by_card_type": by_card_type_total,
        },
        "by_model": by_model_list,
        "by_url": list(by_url_seen.values()),
        "runs": runs_summary,
        # Pricing context — surfaced so the UI can warn that costs are estimates.
        "pricing": {
            "as_of": PRICING_AS_OF,
            "currency": "USD",
            "unit": "per_million_tokens",
            "table": PRICING,
        },
    }


# ─── Pages view ───────────────────────────────────────────────────────────────
# /content-api/pages — content_pages joined with the latest beta run per URL.

def _apply_region_filter_pages(query, region: str):
    region_norm = (region or "us").strip().lower()
    if region_norm == "all":
        return query
    if region_norm in ("uk", "ca", "au"):
        return query.where(ContentPage.url.ilike(f"%/{region_norm}/%"))
    return query.where(
        ~ContentPage.url.ilike("%/uk/%"),
        ~ContentPage.url.ilike("%/ca/%"),
        ~ContentPage.url.ilike("%/au/%"),
    )


def _latest_beta_run_by_url_subq(engine: str | None = None):
    q = (
        select(
            ContentBetaRun.url.label("url"),
            func.max(ContentBetaRun.id).label("max_id"),
        )
        .where(ContentBetaRun.cards_returned > 0)
    )
    if engine:
        q = q.where(ContentBetaRun.engine == engine)
    return q.group_by(ContentBetaRun.url).subquery()


def _link_has_nofollow_issue(link: Any) -> bool:
    """Same rules as legacy NofollowStatusTag / content_listings report.

    - internal + nofollow → issue
    - external + nofollow is not strictly true (false or null) → issue
    Empty / none link_type ignored.
    """
    if not isinstance(link, dict):
        return False
    url = (link.get("url") or "").strip()
    lt = (link.get("link_type") or "").strip().lower()
    if not url or lt in ("", "none"):
        return False
    nf = link.get("nofollow")
    if lt == "internal" and nf is True:
        return True
    if lt == "external" and nf is not True:
        return True
    return False


def _card_link_slots(card: dict[str, Any]) -> list[tuple[str, dict[str, Any]]]:
    slots: list[tuple[str, dict[str, Any]]] = []
    for name in ("image_link", "name_link"):
        obj = card.get(name)
        if isinstance(obj, dict):
            slots.append((name, obj))
    for i, obj in enumerate(card.get("button_links") or []):
        if isinstance(obj, dict):
            slots.append((f"button_{i + 1}", obj))
    return slots


def _card_has_nofollow_issue(card: dict[str, Any]) -> bool:
    return any(_link_has_nofollow_issue(obj) for _, obj in _card_link_slots(card))


def _nofollow_issue_label(link: dict[str, Any]) -> str:
    lt = (link.get("link_type") or "").strip().lower()
    nf = link.get("nofollow")
    if lt == "internal" and nf is True:
        return "Internal link has nofollow"
    if lt == "external" and nf is not True:
        return "External link missing nofollow"
    return ""


def _scan_beta_nofollow_issue_pages(*, engine: str = "deterministic") -> list[dict[str, Any]]:
    """Latest deterministic run per URL → pages with ≥1 card nofollow issue.

    Loads cards in batches so peak memory stays bounded. Exclusions match /pages.
    """
    pages: list[dict[str, Any]] = []
    with get_session() as session:
        rules = load_rules(session)
        latest_sq = _latest_beta_run_by_url_subq(engine)
        base = (
            select(
                ContentPage.page_id,
                ContentPage.url,
                ContentPage.vertical,
                ContentPage.primary_category,
                ContentPage.last_seen,
                ContentBetaRun.id.label("run_id"),
                ContentBetaRun.run_at.label("run_at"),
            )
            .select_from(ContentPage)
            .join(latest_sq, latest_sq.c.url == ContentPage.url)
            .join(ContentBetaRun, ContentBetaRun.id == latest_sq.c.max_id)
            .where(ContentBetaRun.id.isnot(None))
        )
        base = apply_not_excluded(base, session, rules)
        meta_rows = session.execute(base.order_by(ContentBetaRun.run_at.desc())).all()

    # Batch-load cards JSON
    chunk = 80
    for i in range(0, len(meta_rows), chunk):
        batch = meta_rows[i : i + chunk]
        run_ids = [int(r.run_id) for r in batch if r.run_id is not None]
        cards_map: dict[int, list] = {}
        if run_ids:
            with get_session() as session:
                for rid, cards in session.execute(
                    select(ContentBetaRun.id, ContentBetaRun.cards).where(
                        ContentBetaRun.id.in_(run_ids)
                    )
                ):
                    cards_map[int(rid)] = cards or []

        for r in batch:
            rid = int(r.run_id) if r.run_id is not None else None
            cards = _dedupe_export_cards(cards_map.get(rid, []) if rid is not None else [])
            affected = sum(1 for c in cards if _card_has_nofollow_issue(c))
            if affected <= 0:
                continue
            pages.append({
                "page_id": r.page_id,
                "url": r.url,
                "vertical": r.vertical,
                "primary_category": r.primary_category,
                "last_seen": r.last_seen.isoformat() if r.last_seen else None,
                "run_at": r.run_at.isoformat() if r.run_at else None,
                "run_id": rid,
                "affected_card_count": affected,
                # Compat with legacy UI column name
                "affected_listing_count": affected,
                "source": engine,
            })
    return pages


# In-process TTL cache for the progress snapshot. The snapshot is GLOBAL per
# engine, so every open progress tab computing it independently is pure waste —
# and the underlying query is a full scan over JSON-extracted columns (no index)
# that is slow over the VPN. Each SSE stream ticks every 2s; without this cache,
# N tabs = N expensive foreground queries every 2s, which exhausts the
# foreground connection pool. With it, all streams/polls within the TTL share a
# single query result, so the DB sees ~1 progress query per engine per 2s total.
_PROGRESS_TTL = 2.0
_progress_cache: dict[str, tuple[float, dict[str, Any]]] = {}
_progress_cache_lock = threading.Lock()


def _compute_active_progress(engine: str) -> dict[str, Any]:
    """Cached wrapper around :func:`_compute_active_progress_uncached`.

    Returns a cached snapshot if one was computed within the last ``_PROGRESS_TTL``
    seconds; otherwise computes a fresh one (under a lock, so concurrent callers
    collapse to a single DB query rather than dogpiling)."""
    now = time.monotonic()
    cached = _progress_cache.get(engine)
    if cached is not None and (now - cached[0]) < _PROGRESS_TTL:
        return cached[1]
    with _progress_cache_lock:
        # Re-check inside the lock: a concurrent caller may have just refreshed it
        # while we waited, in which case we reuse theirs instead of querying again.
        cached = _progress_cache.get(engine)
        if cached is not None and (time.monotonic() - cached[0]) < _PROGRESS_TTL:
            return cached[1]
        result = _compute_active_progress_uncached(engine)
        _progress_cache[engine] = (time.monotonic(), result)
        return result


def _compute_active_progress_uncached(engine: str) -> dict[str, Any]:
    """Snapshot of the in-flight cataloguing batch for an engine.

    A "batch" is defined dynamically as every run queued at or after the earliest
    still-active (pending/running) run — so as soon as the queue drains, ``active``
    flips to False and the banner hides. Counts are read straight from MySQL via
    the debug JSON status.

    Returns ``{active, total, done, complete, no_data, running, pending, failed}``.
    """
    status_col = func.json_unquote(func.json_extract(ContentBetaRun.debug, "$.status"))
    queued_col = func.json_unquote(func.json_extract(ContentBetaRun.debug, "$.queued_at"))

    with get_session() as session:
        active_start = session.execute(
            select(func.min(queued_col))
            .where(ContentBetaRun.engine == engine)
            .where(status_col.in_(["pending", "running"]))
        ).scalar()
        if not active_start:
            return {"active": False}

        rows = session.execute(
            select(status_col.label("st"), func.count().label("n"))
            .where(ContentBetaRun.engine == engine)
            .where(queued_col >= active_start)
            .group_by(status_col)
        ).all()

    counts: dict[str, int] = {}
    for st, n in rows:
        counts[(st or "unknown")] = int(n)

    pending = counts.get("pending", 0)
    running = counts.get("running", 0)
    total = sum(counts.values())
    done = total - pending - running
    return {
        "active": True,
        "total": total,
        "done": done,
        "complete": counts.get("complete", 0),
        "no_data": counts.get("no_data", 0),
        "running": running,
        "pending": pending,
        # Everything that finished without producing usable cards, grouped as
        # "failed" for the banner (failed/unreachable/redirected).
        "failed": counts.get("failed", 0) + counts.get("unreachable", 0) + counts.get("redirected", 0),
    }


# NOTE: must NOT live under /runs/* — the dynamic /runs/{run_id} (int) route is
# registered earlier and would shadow it, parsing "active-progress" as an int and
# returning 422.
@router.get("/active-progress")
def active_progress(engine: str = Query("deterministic")) -> dict[str, Any]:
    """One-shot JSON progress snapshot (fallback for clients without SSE)."""
    return _compute_active_progress(engine)


@router.get("/active-progress/stream")
async def active_progress_stream(engine: str = Query("deterministic")) -> StreamingResponse:
    """Server-Sent Events stream of the in-flight batch progress.

    Pushes a snapshot immediately, then on every change (and at least every 15s as
    a keep-alive heartbeat) for as long as the connection is open. The browser's
    EventSource reconnects automatically if the stream drops. Replaces client
    polling for the workspace progress banner.
    """
    async def _gen():
        last_payload: str | None = None
        idle_ticks = 0
        try:
            while True:
                data = await asyncio.to_thread(_compute_active_progress, engine)
                payload = json.dumps(data)
                # Emit on change, or every ~15s (idle_ticks * 2s) as a heartbeat so
                # proxies don't time the connection out.
                if payload != last_payload or idle_ticks >= 7:
                    yield f"data: {payload}\n\n"
                    last_payload = payload
                    idle_ticks = 0
                else:
                    idle_ticks += 1
                await asyncio.sleep(2)
        except asyncio.CancelledError:  # client disconnected
            return

    return StreamingResponse(
        _gen(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


class RecheckApprovedRequest(BaseModel):
    engine: str = "deterministic"
    # Safety cap so a huge approved set can't run forever in one request.
    limit: int = 300


@router.post("/recheck-approved")
async def recheck_approved(body: RecheckApprovedRequest) -> dict[str, Any]:
    """Re-run every approved page through the deterministic engine and report any
    card that changed vs the approved snapshot.

    This is the spot-check safety net for heuristic edits: after changing the
    deterministic extractor, run this to confirm a fix for one layout/section
    didn't silently move cards on pages you'd already signed off elsewhere. It
    reuses the approved runs you create with the Approve button as the known-good
    baseline — no separate golden-management system.

    For each approved URL: re-fetch (S3 archive first, so it's cheap and stable),
    re-extract, and diff with regression.scoring.score_cards. Returns only the
    pages that changed, plus counts.
    """
    from app.ai.extract_deterministic import extract_deterministic  # noqa: PLC0415
    from app.ai.regression.scoring import score_cards  # noqa: PLC0415
    from app.crawler.scrape import fetch_html  # noqa: PLC0415

    engine = "deterministic" if (body.engine or "").lower() == "deterministic" else "deterministic"
    limit = max(1, min(int(body.limit or 300), 1000))

    # Latest approved run per URL (highest id wins), newest first.
    with get_session() as session:
        rows = session.execute(
            select(ContentBetaRun.id, ContentBetaRun.url, ContentBetaRun.cards)
            .where(ContentBetaRun.engine == engine)
            .where(ContentBetaRun.human_review_status == "pass")
            .order_by(ContentBetaRun.id.desc())
        ).all()

    approved: list[tuple[int, str, list]] = []
    seen: set[str] = set()
    for rid, url, cards in rows:
        if url in seen:
            continue
        seen.add(url)
        approved.append((rid, url, list(cards or [])))
        if len(approved) >= limit:
            break

    if not approved:
        return {"engine": engine, "checked": 0, "changed": 0, "unchanged": 0,
                "errors": 0, "results": []}

    sem = asyncio.Semaphore(10)

    async def _check_one(rid: int, url: str, baseline: list) -> dict[str, Any]:
        async with sem:
            page_type, vertical = _lookup_path_for_url(url)
            try:
                status_code, html, _resolved = await fetch_html(
                    url, render_js=True, force_live=False,
                )
                if not html:
                    return {"run_id": rid, "url": url, "vertical": vertical,
                            "page_type": page_type, "error": f"no html (status={status_code})"}
                fresh = await extract_deterministic(
                    url, html, page_type=page_type, vertical=vertical,
                )
                actual = fresh.get("cards", []) or []
            except Exception as e:  # noqa: BLE001
                return {"run_id": rid, "url": url, "vertical": vertical,
                        "page_type": page_type, "error": str(e)[:200]}

            diff = score_cards(baseline, actual)
            changed = (
                diff["score"] < 1.0
                or diff["missing"] or diff["extra"] or diff["field_issues"]
            )
            return {
                "run_id": rid, "url": url, "vertical": vertical, "page_type": page_type,
                "changed": bool(changed),
                "score": diff["score"],
                "n_baseline": diff["n_expected"],
                "n_fresh": diff["n_actual"],
                "missing": diff["missing"],
                "extra": diff["extra"],
                "field_issues": diff["field_issues"],
            }

    results = await asyncio.gather(
        *(_check_one(rid, url, base) for rid, url, base in approved)
    )

    errors = [r for r in results if r.get("error")]
    changed = [r for r in results if r.get("changed")]
    return {
        "engine": engine,
        "checked": len(results),
        "changed": len(changed),
        "unchanged": len(results) - len(changed) - len(errors),
        "errors": len(errors),
        # Only surface the pages that moved (plus any that errored) — the whole
        # point is to see what changed, not scroll past the unchanged ones.
        "results": changed + errors,
    }


def _card_instance_summary(c: dict[str, Any]) -> dict[str, Any]:
    """Compact per-card view for the component drill-down — enough to eyeball
    whether an instance was extracted correctly without opening the full run."""
    return {
        "position": c.get("position"),
        "item_id": (c.get("item_id") or "").strip(),
        "product_name": (c.get("product_name") or "").strip(),
        "brand_name": (c.get("brand_name") or "").strip(),
        "card_type": (c.get("card_type") or "").strip(),
        "widget_signal": (c.get("widget_signal") or "").strip(),
        "cta_text": (c.get("cta_text") or "").strip(),
    }


def _json_str_array(raw: Any) -> list[str]:
    """Parse a JSON_EXTRACT('$[*].key') result into a list of strings.

    MySQL returns the extracted values as a JSON-text array (autowrapped, even for
    a single match). Depending on the driver it may already be a Python list. A
    bare scalar means a single matched value — keep it. Non-strings collapse to ""
    so the array stays positionally aligned with its sibling array."""
    if raw is None:
        return []
    val = raw
    if isinstance(raw, str):
        try:
            val = json.loads(raw)
        except (TypeError, ValueError):
            return []
    if not isinstance(val, list):
        val = [val]
    return [v if isinstance(v, str) else "" for v in val]


def _component_signal_scan(session, latest_sq) -> list[tuple[int, str, list[str], list[str]]]:
    """Return ``(run_id, url, card_types[], widget_signals[])`` for the latest
    catalogued run per URL.

    On MySQL we DO NOT load the full ``cards`` blob (tens of MB per row — loading
    it for every row is what made this endpoint take forever over the VPN).
    Instead we ask MySQL to extract just the two scalar arrays we need
    (``$[*].card_type`` and ``$[*].widget_signal``), a few KB per row. Both keys
    are present on every card, so the arrays align element-for-element. On sqlite
    (dev, small data) ``$[*]`` wildcards aren't supported, so we fall back to
    projecting the arrays from the full cards in Python."""
    if session.bind.dialect.name == "mysql":
        rows = session.execute(
            select(
                ContentBetaRun.id,
                ContentBetaRun.url,
                func.json_extract(ContentBetaRun.cards, "$[*].card_type").label("cts"),
                func.json_extract(ContentBetaRun.cards, "$[*].widget_signal").label("sigs"),
            ).join(latest_sq, latest_sq.c.max_id == ContentBetaRun.id)
        ).all()
        return [(rid, url, _json_str_array(cts), _json_str_array(sigs)) for rid, url, cts, sigs in rows]
    rows = session.execute(
        select(ContentBetaRun.id, ContentBetaRun.url, ContentBetaRun.cards)
        .join(latest_sq, latest_sq.c.max_id == ContentBetaRun.id)
    ).all()
    out: list[tuple[int, str, list[str], list[str]]] = []
    for rid, url, cards in rows:
        cts = [(c.get("card_type") or "") for c in (cards or [])]
        sigs = [(c.get("widget_signal") or "") for c in (cards or [])]
        out.append((rid, url, cts, sigs))
    return out


@router.get("/component-signals")
def component_signals(
    engine: str = Query("deterministic"),
    signal: str = Query("", description="Drill: list pages whose cards carry this signal."),
    card_type: str = Query("", description="Scope overview/drill to one card_type family."),
    match: str = Query("contains", description="Signal match mode: 'contains' (substring) or 'exact'."),
    no_signal: bool = Query(False, description="Drill: list pages with cards that have NO widget_signal."),
    include_cards: bool = Query(False, description="Drill: include matched per-card instance detail."),
) -> dict[str, Any]:
    """Find which pages a given component layout appears on, using the per-card
    ``widget_signal`` fingerprint.

    The fingerprint is the specific DOM token that decided a card's ``card_type``
    (e.g. "table:mkpl-market-table"). ``card_type`` alone is a coarse bucket — two
    very different tables both come back as "table_widget" — so the signal is the
    sub-name that distinguishes layout *variants*.

    Two modes:
      * overview (no ``signal`` and not ``no_signal``) → every distinct
        (card_type, signal) pair across the latest catalogued run per URL, with
        card + page counts. The empty-signal bucket per family is INCLUDED (so
        components that never got a sub-name surface for review). Pass
        ``card_type`` to scope to one family.
      * drill (``signal`` given, or ``no_signal=true``) → the list of pages whose
        latest run has a matching card. ``match=exact`` pins to one signal;
        ``no_signal=true`` finds cards with no sub-name; ``card_type`` scopes the
        family. ``include_cards=true`` returns per-instance card detail.
    """
    needle = (signal or "").strip()
    ct_filter = (card_type or "").strip()
    needle_lc = needle.lower()
    latest_sq = _latest_beta_run_by_url_subq(engine)

    def _match_pair(ct: str, sig: str) -> bool:
        if ct_filter and ct != ct_filter:
            return False
        if no_signal:
            return sig == ""
        if match == "exact":
            return sig == needle
        return needle_lc in sig.lower()

    with get_session() as session:
        scan = _component_signal_scan(session, latest_sq)

        drill = no_signal or bool(needle)

        if not drill:
            # Overview: aggregate by (card_type, signal), INCLUDING empty-signal
            # cards so each family surfaces a "(no sub-name)" bucket for review.
            agg: dict[tuple[str, str], dict[str, Any]] = {}
            for _rid, _url, cts, sigs in scan:
                seen_on_page: set[tuple[str, str]] = set()
                for ct, sig in zip(cts, sigs):
                    ct = ct.strip()
                    if ct_filter and ct != ct_filter:
                        continue
                    sig = sig.strip()
                    key = (ct, sig)
                    bucket = agg.get(key)
                    if bucket is None:
                        bucket = {"signal": sig, "card_type": ct, "has_signal": bool(sig), "cards": 0, "pages": 0}
                        agg[key] = bucket
                    bucket["cards"] += 1
                    seen_on_page.add(key)
                for key in seen_on_page:
                    agg[key]["pages"] += 1
            # Group within a family: real sub-names first (by reach), no-sub-name last.
            signals = sorted(
                agg.values(),
                key=lambda d: (d["card_type"], not d["has_signal"], -d["pages"], -d["cards"], d["signal"]),
            )
            return {"engine": engine, "total_pages": len(scan), "signals": signals}

        # Drill-down. First pass uses the lightweight arrays to find matching pages
        # and their per-page summary — no full cards loaded yet.
        matched_rows: list[tuple[int, str, int, set[str], set[str]]] = []
        for rid, url, cts, sigs in scan:
            n = 0
            sigset: set[str] = set()
            ctset: set[str] = set()
            for ct, sig in zip(cts, sigs):
                ct = ct.strip()
                sig = sig.strip()
                if _match_pair(ct, sig):
                    n += 1
                    sigset.add(sig)
                    ctset.add(ct)
            if n:
                matched_rows.append((rid, url, n, sigset, ctset))
        matched_rows.sort(key=lambda t: -t[2])

        # Per-card instance detail is only needed for the rows we actually show, so
        # load the full cards blob for just those (capped) — never the whole table.
        cards_by_rid: dict[int, list[dict[str, Any]]] = {}
        if include_cards and matched_rows:
            top_ids = [rid for rid, *_ in matched_rows[:50]]
            detail = session.execute(
                select(ContentBetaRun.id, ContentBetaRun.cards)
                .where(ContentBetaRun.id.in_(top_ids))
            ).all()
            for rid, cards in detail:
                cards_by_rid[rid] = [
                    _card_instance_summary(c)
                    for c in (cards or [])
                    if _match_pair((c.get("card_type") or "").strip(), (c.get("widget_signal") or "").strip())
                ][:50]

    pages: list[dict[str, Any]] = []
    for rid, url, n, sigset, ctset in matched_rows:
        page_type, vertical = _lookup_path_for_url(url)
        row: dict[str, Any] = {
            "run_id": rid,
            "url": url,
            "vertical": vertical,
            "page_type": page_type,
            "n_matched": n,
            "signals": sorted(sigset),
            "card_types": sorted(ctset),
        }
        if include_cards:
            row["cards"] = cards_by_rid.get(rid, [])
        pages.append(row)
    return {
        "engine": engine,
        "signal": signal,
        "card_type": ct_filter,
        "no_signal": no_signal,
        "match": match,
        "page_count": len(pages),
        "pages": pages,
    }


_KNOWN_COMPONENTS = {
    "has_fpo": "fpo",
    "has_credit_card_fpo": "credit_card_fpo",
    "has_product_card": "product_card",
    "has_cta_builder": "cta_builder",
    "has_table_widget": "table_widget",
    "has_carousel": "carousel_card",
    "has_sticky_header": "sticky_header",
}


def _split_multi(value: Optional[str]) -> list[str]:
    """Parse a comma-separated multi-value query param into a clean list."""
    if not value:
        return []
    return [v.strip() for v in value.split(",") if v.strip()]


def _name_set(value: Optional[str]) -> set[str]:
    """Comma-separated multi-value param → casefolded set for exact matching.

    Used by the brand and product-name filters: values come from dropdowns of
    real stored values, so matching is exact (case-insensitive) with OR
    semantics across selections. Values are passed through _clean_facet_name so
    stale links from before a hygiene-rule change (e.g. "SoFi®" bookmarked
    pre-trademark-stripping) still match. Known limitation: a name containing a
    comma can't round-trip this param (none observed in extracted brand/product
    names to date).
    """
    return {_clean_facet_name(v).casefold() for v in _split_multi(value)}


def _fold_searchable(s: str) -> str:
    """Collapse a name for punctuation/spacing-insensitive SEARCH: casefold and
    drop every non-alphanumeric character, so a user typing "US Bank" finds
    "U.S. Bank" (both fold to "usbank"). Search-time only — the actual filter
    values stay exact stored strings (see _name_set). Mirrored by foldName in
    frontend/app/content/page.tsx for the brand dropdown's client-side search."""
    return re.sub(r"[^0-9a-z]+", "", (s or "").casefold())


def _card_brand_matches(card: dict, brand_set: set[str]) -> bool:
    # Clean the card side the same way the dropdown values were cleaned when
    # debug.brands was computed, so "Chase" (dropdown) matches a card whose
    # stored brand_name is "1. Chase".
    return _clean_facet_name(card.get("brand_name") or "").casefold() in brand_set


def _card_product_matches(card: dict, product_set: set[str]) -> bool:
    return _clean_facet_name(card.get("product_name") or "").casefold() in product_set


def _like_escape(value: str) -> str:
    """Escape LIKE wildcards in a user-supplied value (used with escape='\\\\')."""
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _matched_products(
    scoped: list[dict],
    *,
    brand_set: set[str],
    product_set: set[str],
    product_pid: Optional[str],
    cap: int = 15,
) -> tuple[list[dict], int]:
    """Cards matching the active brand/product/PID criteria, one entry per
    product (deduped by item_id, mobile/desktop table renders collapse).

    Powers the "Matching products" column on the /pages table: when someone
    filters by brand X they see which products on each page matched, without
    opening the page report. Union across the active criteria (the criteria
    themselves AND at page level, but the column shows every card any of them
    hit). Returns (first ``cap`` entries, total matched)."""
    out: list[dict] = []
    seen: set[str] = set()
    total = 0
    for c in scoped:
        # Cleaned like the dropdown/summary values (rank prefixes stripped) so
        # matching works and the column shows the same form the user selected.
        b = _clean_facet_name(c.get("brand_name") or "")
        p = _clean_facet_name(c.get("product_name") or "")
        iid = (c.get("item_id") or "").strip()
        hit = (
            (brand_set and b.casefold() in brand_set)
            or (product_set and p.casefold() in product_set)
            or (product_pid and iid == product_pid)
        )
        if not hit:
            continue
        key = (iid or f"{b}|{p}").casefold()
        if key in seen:
            continue
        seen.add(key)
        total += 1
        if len(out) < cap:
            out.append({
                "brand_name": b or None,
                "product_name": p or None,
                "item_id": iid or None,
                "component": _card_type_norm(c) or None,
            })
    return out, total


def _selected_component_types(component_filters: Optional[str]) -> set[str]:
    """Positive component selection → the set of card_type strings requested.

    Empty / missing → empty set, meaning "no component filter" (show all).
    """
    if not component_filters:
        return set()
    tokens = {t.strip().lower() for t in component_filters.split(",") if t.strip()}
    return {ct for tok, ct in _KNOWN_COMPONENTS.items() if tok in tokens}


def _cards_in_scope(cards: list[dict], selected_types: set[str]) -> list[dict]:
    """When a positive component filter is set, brand/product/affiliate matching
    is scoped to cards of the selected component type(s); otherwise all cards."""
    if not selected_types:
        return cards
    return [c for c in cards if _card_type_norm(c) in selected_types]


def _facet_summary_candidate(
    dbg: dict,
    *,
    brand_set: set[str],
    product_set: set[str],
    product_pid: Optional[str],
) -> bool:
    """Cheap page-level prefilter for the brand/product/PID filters using the
    run's precomputed debug summaries (brands / products / product_pids), so we
    never load cards — even slim ones — for pages that can't possibly match.

    OR across the active criteria (a superset of the exact AND applied against
    real cards afterwards — over-inclusion is fine, the card-level check is
    authoritative). A row whose summary key is MISSING (older run not yet
    backfilled) is always a candidate: we can't rule it out. Summary values are
    re-cleaned at read time so stale summaries written before a hygiene-rule
    change still match."""
    if brand_set:
        vals = dbg.get("brands")
        if vals is None:
            return True
        if any(_clean_facet_name(v or "").casefold() in brand_set for v in vals):
            return True
    if product_set:
        vals = dbg.get("products")
        if vals is None:
            return True
        if any(_clean_facet_name(v or "").casefold() in product_set for v in vals):
            return True
    if product_pid:
        pids = dbg.get("product_pids")
        if pids is None:
            return True
        if any(product_pid == str(p or "").strip() for p in pids):
            return True
    return False


# Summary keys every /pages-style request needs (widget chips + network filter).
_SUMMARY_BASE_KEYS = ("card_type_counts", "networks")


def _debug_summary_col(*extra_keys: str):
    """SELECT only the debug-summary keys a request actually needs, as a tiny
    JSON_OBJECT, instead of the whole debug blob.

    debug has grown fat (brands / products / product_pids / per-component pids
    on every run) and /pages fetches one per catalogued page — pulling full
    debug for ~18k rows was ~20s over the VPN by itself. A key missing from
    debug comes back as JSON null (not absent), which _facet_summary_candidate
    treats the same as "no summary — can't rule out", so older non-backfilled
    rows still behave correctly. NOTE: a function result isn't a typed JSON
    column, so it arrives as a *string* — always go through
    _parse_debug_summary (this is the same sa.text()/JSON-as-str trap that
    caused the July backfill incident)."""
    args: list = []
    for k in _SUMMARY_BASE_KEYS + tuple(extra_keys):
        args.append(k)
        args.append(sa.func.json_extract(ContentBetaRun.debug, f"$.{k}"))
    return sa.func.json_object(*args).label("debug")


def _parse_debug_summary(raw) -> dict:
    """Parse the _debug_summary_col result (str on MySQL + SQLite; dict never
    hurts to accept)."""
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, (str, bytes)):
        try:
            parsed = json.loads(raw)
            return parsed if isinstance(parsed, dict) else {}
        except ValueError:
            return {}
    return {}


# The four card fields brand/product/PID matching + the matched_products column
# actually need. Everything else in the ~40MB cards blob stays server-side.
_SLIM_CARD_FIELDS = ("card_type", "brand_name", "product_name", "item_id")

_SLIM_CARDS_SQL = sa.text(
    """
    SELECT r.id AS run_id, jt.card_type, jt.brand_name, jt.product_name, jt.item_id
    FROM content_beta_runs r
    JOIN JSON_TABLE(COALESCE(r.cards, '[]'), '$[*]' COLUMNS (
        card_type    VARCHAR(64)   PATH '$.card_type',
        brand_name   VARCHAR(2048) PATH '$.brand_name',
        product_name VARCHAR(2048) PATH '$.product_name',
        item_id      VARCHAR(512)  PATH '$.item_id'
    )) AS jt
    WHERE r.id IN :ids
    """
).bindparams(sa.bindparam("ids", expanding=True))


def _slim_cards_by_run(session, run_ids: list[int]) -> dict[int, list[dict]]:
    """Fetch ONLY the slim card fields for the given runs, keyed by run id.

    This is what makes the brand/product/PID filters usable over the VPN: the
    old path selected the FULL cards JSON for every in-scope page (~40MB
    total), which is why those filters spun forever. JSON_TABLE explodes the
    cards array server-side and ships back four short columns per card instead.
    Chunked so the IN-list stays bounded. SQLite (dev) has no JSON_TABLE, so it
    just loads the cards column — local file, no VPN, doesn't matter."""
    out: dict[int, list[dict]] = {}
    ids = [rid for rid in run_ids if rid is not None]
    if not ids:
        return out
    is_mysql = session.get_bind().dialect.name == "mysql"
    for i in range(0, len(ids), 500):
        chunk = ids[i:i + 500]
        if is_mysql:
            for rid, ct, bn, pn, iid in session.execute(_SLIM_CARDS_SQL, {"ids": chunk}):
                out.setdefault(rid, []).append({
                    "card_type": ct, "brand_name": bn, "product_name": pn, "item_id": iid,
                })
        else:
            rows = session.execute(
                select(ContentBetaRun.id, ContentBetaRun.cards).where(ContentBetaRun.id.in_(chunk))
            ).all()
            for rid, cards in rows:
                out[rid] = [
                    {k: c.get(k) for k in _SLIM_CARD_FIELDS}
                    for c in (cards or []) if isinstance(c, dict)
                ]
    return out


def _apply_page_scope_filters(
    base,
    *,
    search: Optional[str],
    verticals: list[str],
    categories: list[str],
    page_type_exclude: list[str],
    region: str,
    is_indexable: Optional[str] = None,
):
    """Apply the DB-level page filters shared by /pages, /pages/urls, export.

    Multi-select vertical/category (IN clause) and negative page_type
    (NOT IN, keeping NULLs) so the three surfaces stay in lockstep.

    ``is_indexable``: ``yes`` | ``no`` | ``unknown`` (Google indexability).
    """
    base = _apply_region_filter_pages(base, region)
    if search:
        s = search.strip()
        if s:
            base = base.where(ContentPage.url.ilike(f"%{s}%"))
    if verticals:
        base = base.where(ContentPage.vertical.in_(verticals))
    if categories:
        # Hierarchical match: primary_category values are slash-separated
        # subfolder paths stored in varying slash shapes ("banking",
        # "/banking/", "banking/cds", "/banking/cds/"). Normalise the SELECTED
        # value to its bare form and match every stored shape of it (exact, any
        # leading/trailing-slash combination) plus everything nested under it —
        # so picking "banking" (or "/banking/") also matches "/banking/cds/".
        # Flat values degrade gracefully to the old exact-IN behaviour.
        cat_clauses = []
        for c in categories:
            bare = c.strip("/")
            if not bare:
                continue
            esc = _like_escape(bare)
            cat_clauses.append(
                ContentPage.primary_category.in_(
                    [bare, f"/{bare}", f"{bare}/", f"/{bare}/"]
                )
            )
            cat_clauses.append(ContentPage.primary_category.like(f"{esc}/%", escape="\\"))
            cat_clauses.append(ContentPage.primary_category.like(f"/{esc}/%", escape="\\"))
        if cat_clauses:
            base = base.where(or_(*cat_clauses))
    if page_type_exclude:
        base = base.where(
            or_(
                ContentPage.page_type.is_(None),
                ContentPage.page_type.notin_(page_type_exclude),
            )
        )
    idx = (is_indexable or "").strip().lower()
    if idx in ("yes", "true", "1"):
        base = base.where(ContentPage.is_indexable.is_(True))
    elif idx in ("no", "false", "0"):
        base = base.where(ContentPage.is_indexable.is_(False))
    elif idx in ("unknown", "null", "unset"):
        base = base.where(ContentPage.is_indexable.is_(None))
    return base


def _mention_info_by_url(urls: list[str]) -> dict[str, dict]:
    """Latest COMPLETE mention run per URL, keyed by trailing-slash-normalised
    URL. Two bounded queries regardless of page count (the mention_runs table is
    small); count uses the run's occurrence total (the number the mentions UI
    treats as canonical) with a mentions-row fallback, matching /mentions-api.
    """
    if not urls:
        return {}
    from app.api.routes_mentions import ensure_mention_tables  # noqa: PLC0415
    from app.models.mentions import Mention, MentionRun  # noqa: PLC0415

    ensure_mention_tables()
    norm = {(u or "").rstrip("/") for u in urls}
    with get_session() as session:
        latest = (
            select(MentionRun.url, func.max(MentionRun.id).label("max_id"))
            .where(MentionRun.status == "complete")
            .group_by(MentionRun.url)
            .subquery()
        )
        runs = [
            r for r in session.execute(
                select(MentionRun.id, MentionRun.url, MentionRun.debug)
                .join(latest, latest.c.max_id == MentionRun.id)
            ).all()
            if (r.url or "").rstrip("/") in norm
        ]
        counts: dict[int, int] = {}
        ids = [r.id for r in runs]
        if ids:
            for run_id, n in session.execute(
                select(Mention.run_id, func.count())
                .where(Mention.run_id.in_(ids))
                .group_by(Mention.run_id)
            ).all():
                counts[run_id] = n
    out: dict[str, dict] = {}
    for r in runs:
        occ = ((r.debug or {}).get("occurrences") or {}).get("total")
        n = occ if isinstance(occ, int) and occ > 0 else counts.get(r.id, 0)
        out[(r.url or "").rstrip("/")] = {"run_id": r.id, "count": n}
    return out


def _parse_has_mentions(raw: Optional[str]) -> Optional[bool]:
    v = (raw or "").strip().lower()
    if v in ("yes", "true", "1", "with"):
        return True
    if v in ("no", "false", "0", "without"):
        return False
    return None


def _parse_include_mentions(raw: Optional[str]) -> bool:
    """Truthy check for the include_mentions search-scope param."""
    return (raw or "").strip().lower() in ("1", "true", "yes", "on", "mentions")


def _mention_match_map(
    urls: list[str],
    *,
    brand_set: set[str],
    product_set: set[str],
    cap: int = 15,
) -> dict[str, dict]:
    """For the given pages: which of the active brand/product filter values
    appear as EDITORIAL MENTIONS (latest complete mention run per URL).

    Backs the "components + mentions" search scope on /pages: components
    (catalogued cards) and editorial mentions are two separate datasets, and
    this is the bridge for the brand/product filters only. Names are matched
    punctuation/spacing-insensitively via _fold_searchable on BOTH sides,
    because mention brand names come from the self-growing mention_brands
    dictionary and often differ from catalogue facet names in punctuation
    ("U.S. Bank" vs "US Bank"). Semantics mirror the card guards: a brand
    filter matches any mention whose brand_name folds equal, a product filter
    any mention whose product_name folds equal.

    Returns {url_norm: {"run_id", "brand_hit", "product_hit",
    "matched": [{kind, brand_name, product_name, count}], "total"}} —
    only URLs with at least one hit. Bounded: one latest-runs query plus
    chunked grouped-count queries over the small mentions table.
    """
    if not urls or not (brand_set or product_set):
        return {}
    from app.api.routes_mentions import ensure_mention_tables  # noqa: PLC0415
    from app.models.mentions import Mention, MentionRun  # noqa: PLC0415

    ensure_mention_tables()
    brand_folds = {_fold_searchable(v) for v in brand_set} - {""}
    product_folds = {_fold_searchable(v) for v in product_set} - {""}
    norm = {(u or "").rstrip("/") for u in urls}
    out: dict[str, dict] = {}
    with get_session() as session:
        latest = (
            select(MentionRun.url, func.max(MentionRun.id).label("max_id"))
            .where(MentionRun.status == "complete")
            .group_by(MentionRun.url)
            .subquery()
        )
        run_url = {
            r.id: (r.url or "").rstrip("/")
            for r in session.execute(
                select(MentionRun.id, MentionRun.url)
                .join(latest, latest.c.max_id == MentionRun.id)
            ).all()
            if (r.url or "").rstrip("/") in norm
        }
        ids = list(run_url)
        for i in range(0, len(ids), 500):
            chunk = ids[i:i + 500]
            for run_id, kind, bname, pname, n in session.execute(
                select(
                    Mention.run_id, Mention.kind,
                    Mention.brand_name, Mention.product_name,
                    func.count(),
                )
                .where(Mention.run_id.in_(chunk))
                .group_by(
                    Mention.run_id, Mention.kind,
                    Mention.brand_name, Mention.product_name,
                )
            ).all():
                brand_hit = bool(brand_folds) and _fold_searchable(bname or "") in brand_folds
                product_hit = bool(product_folds) and _fold_searchable(pname or "") in product_folds
                if not (brand_hit or product_hit):
                    continue
                url_norm = run_url[run_id]
                slot = out.setdefault(url_norm, {
                    "run_id": run_id, "brand_hit": False, "product_hit": False,
                    "matched": {}, "total": 0,
                })
                slot["brand_hit"] = slot["brand_hit"] or brand_hit
                slot["product_hit"] = slot["product_hit"] or product_hit
                key = (kind or "", (bname or "").casefold(), (pname or "").casefold())
                cur = slot["matched"].get(key)
                if cur is None:
                    slot["matched"][key] = {
                        "kind": kind, "brand_name": bname or None,
                        "product_name": pname or None, "count": n,
                    }
                else:
                    cur["count"] += n
                slot["total"] += n
    for slot in out.values():
        entries = sorted(slot["matched"].values(), key=lambda e: -e["count"])
        slot["matched"] = entries[:cap]
    return out


def _mention_facet_names() -> tuple[list[str], list[str]]:
    """Distinct (brand, product) names from the LATEST complete mention run per
    URL — the selectable values for the "+ article mentions" search mode in the
    Brand/Product dropdowns. Scoped to latest-complete runs exactly like
    _mention_match_map, so every offered name can actually produce a hit.
    Small tables; two bounded DISTINCT queries."""
    from app.api.routes_mentions import ensure_mention_tables  # noqa: PLC0415
    from app.models.mentions import Mention, MentionRun  # noqa: PLC0415

    ensure_mention_tables()
    with get_session() as session:
        latest = (
            select(func.max(MentionRun.id).label("max_id"))
            .where(MentionRun.status == "complete")
            .group_by(MentionRun.url)
            .subquery()
        )
        brand_rows = session.execute(
            select(Mention.brand_name).distinct()
            .join(latest, latest.c.max_id == Mention.run_id)
            .where(Mention.brand_name.isnot(None))
        ).scalars().all()
        product_rows = session.execute(
            select(Mention.product_name).distinct()
            .join(latest, latest.c.max_id == Mention.run_id)
            .where(Mention.product_name.isnot(None))
        ).scalars().all()

    def _dedup(vals: list[str]) -> list[str]:
        seen: dict[str, str] = {}
        for v in vals:
            v = _clean_facet_name(v or "")
            if v and not _is_junk_facet_name(v):
                seen.setdefault(v.casefold(), v)
        return sorted(seen.values(), key=str.casefold)

    return _dedup(brand_rows), _dedup(product_rows)


@router.get("/pages")
def list_beta_pages(
    search: Optional[str] = Query(None),
    vertical: Optional[str] = Query(None),
    primary_category: Optional[str] = Query(None),
    page_type_exclude: Optional[str] = Query(None),
    region: str = Query("us"),
    component_filters: Optional[str] = Query(None),
    brand_name: Optional[str] = Query(None),
    product_id: Optional[str] = Query(None),
    product_search: Optional[str] = Query(None),
    network: Optional[str] = Query(None),
    affiliate_search: Optional[str] = Query(None),
    has_mentions: Optional[str] = Query(None, description="yes|no — filter by presence of a completed editorial-mentions run"),
    include_mentions: Optional[str] = Query(None, description="truthy — brand/product filters also match editorial mentions (components + mentions search scope)"),
    is_indexable: Optional[str] = Query(
        None,
        description="Filter Google indexability: yes | no | unknown",
    ),
    sort: str = Query("recent"),
    limit: int = Query(50, le=200),
    offset: int = Query(0),
):
    """List catalogued pages with their latest deterministic extraction summary.

    Consumer-facing surface: deterministic is the primary cataloguing engine, so
    we deliberately scope to the latest deterministic run per URL (LLM/beta runs
    are admin-only and never surface here).

    Filter model:
      * vertical / primary_category — comma-separated multi-select. Category
        matching is hierarchical: a parent value matches nested subfolders.
      * page_type_exclude — comma-separated page types to HIDE (negative filter).
      * brand_name / product_search — comma-separated multi-select of exact
        (case-insensitive) values chosen from the brand dropdown / product
        typeahead. OR within a filter, AND between filters.
      * component_filters — positive multi-select; a page must contain at least
        one selected component type. When set, brand/product/affiliate matching
        is scoped to cards of the selected component type(s).

    When a brand/product/PID filter is active, each item also carries
    ``matched_products`` (+ ``matched_products_total``) so the table can show
    WHICH products matched without opening the page report.
    """
    verticals = _split_multi(vertical)
    categories = _split_multi(primary_category)
    page_type_excl = _split_multi(page_type_exclude)
    selected_types = _selected_component_types(component_filters)

    brand_set = _name_set(brand_name)
    product_set = _name_set(product_search)
    product_q = (product_id or "").strip() or None
    network_q = (network or "").strip() or None
    affiliate_q = (affiliate_search or "").strip().lower() or None
    # Only the affiliate-link substring search still needs the FULL cards blob
    # (nested link URLs aren't summarised anywhere). Brand / product / PID
    # filters used to load full cards for every in-scope page too — tens of MB
    # over the VPN, which is why those filters spun for minutes — but now run
    # off the debug summaries (prefilter) plus a slim JSON_TABLE fetch of just
    # four card fields for candidate runs. Everything else (default, component,
    # network) stays on the pure summary fast path.
    needs_cards = bool(affiliate_q)
    needs_slim = bool(brand_set or product_set or product_q) and not needs_cards

    # Only ship the summary keys this request will actually read.
    summary_extra: list[str] = []
    if needs_slim:
        if brand_set:
            summary_extra.append("brands")
        if product_set:
            summary_extra.append("products")
        if product_q:
            summary_extra.append("product_pids")

    with get_session() as session:
        latest_sq = _latest_beta_run_by_url_subq("deterministic")
        cards_col = (
            ContentBetaRun.cards.label("cards") if needs_cards
            else ContentBetaRun.id.label("cards_unused")
        )
        base = (
            select(
                ContentPage.id,
                ContentPage.page_id,
                ContentPage.url,
                ContentPage.vertical,
                ContentPage.primary_category,
                ContentPage.team,
                ContentPage.channel,
                ContentPage.page_type,
                ContentPage.airtable_id,
                ContentPage.last_seen,
                ContentPage.status_code,
                ContentPage.sessions,
                ContentPage.is_indexable,
                ContentPage.indexable_checked_at,
                ContentPage.indexable_source,
                ContentBetaRun.id.label("run_id"),
                ContentBetaRun.run_at.label("run_at"),
                cards_col,
                _debug_summary_col(*summary_extra),
                ContentBetaRun.cards_returned.label("cards_returned"),
            )
            .select_from(ContentPage)
            .join(latest_sq, latest_sq.c.url == ContentPage.url, isouter=True)
            .join(ContentBetaRun, ContentBetaRun.id == latest_sq.c.max_id, isouter=True)
            .where(ContentBetaRun.id.isnot(None))
        )
        base = _apply_page_scope_filters(
            base,
            search=search,
            verticals=verticals,
            categories=categories,
            page_type_exclude=page_type_excl,
            region=region,
            is_indexable=is_indexable,
        )

        rows = session.execute(base).all()

        slim_map: dict[int, list[dict]] = {}
        if needs_slim:
            candidate_ids = [
                r.run_id for r in rows
                if _facet_summary_candidate(
                    _parse_debug_summary(r.debug),
                    brand_set=brand_set, product_set=product_set, product_pid=product_q,
                )
            ]
            slim_map = _slim_cards_by_run(session, candidate_ids)

    # "Components + mentions" search scope: brand/product filters may ALSO be
    # satisfied by editorial mentions. Must be computed BEFORE the guard loop
    # (a page can match via mentions alone). AND between filters still holds:
    # each filter passes via its own component OR mention hit.
    mention_matches: dict[str, dict] = {}
    if _parse_include_mentions(include_mentions) and (brand_set or product_set):
        mention_matches = _mention_match_map(
            [r.url for r in rows], brand_set=brand_set, product_set=product_set,
        )

    def _matches_components(card_types: set[str]) -> bool:
        # Positive selection: page must contain at least one selected component.
        if not selected_types:
            return True
        return bool(card_types & selected_types)

    items: list[dict] = []
    for r in rows:
        dbg = _parse_debug_summary(r.debug)
        if needs_cards:
            cards = r.cards or []
            type_counts = _card_type_counts(cards)
            networks = _card_networks(cards)
        else:
            # Fast path: counts + networks come from the run's precomputed debug
            # summary. Older rows lacking it show no chips until re-catalogued or
            # backfilled (cards_returned still reflects total). Slim cards (only
            # present for summary-prefiltered candidates) carry just the fields
            # brand/product/PID matching needs.
            cards = slim_map.get(r.run_id) or [] if needs_slim else []
            type_counts = dbg.get("card_type_counts") or {}
            networks = dbg.get("networks") or []
        card_types = set(type_counts.keys())

        if not _matches_components(card_types):
            continue
        if network_q and network_q not in networks:
            continue
        # brand/product/affiliate matching is scoped to the selected component
        # type(s) when a positive component filter is active, so "FPO + brand X"
        # only matches pages where brand X actually appears inside an FPO.
        scoped = _cards_in_scope(cards, selected_types)
        m_hit = mention_matches.get((r.url or "").rstrip("/")) if mention_matches else None
        if brand_set and not (
            any(_card_brand_matches(c, brand_set) for c in scoped)
            or (m_hit is not None and m_hit["brand_hit"])
        ):
            continue
        if product_set and not (
            any(_card_product_matches(c, product_set) for c in scoped)
            or (m_hit is not None and m_hit["product_hit"])
        ):
            continue
        if product_q and not any(product_q == ((c.get("item_id") or "").strip()) for c in scoped):
            continue
        if affiliate_q and not any(
            affiliate_q in url.lower()
            for c in scoped for url in _card_link_urls(c)
        ):
            continue

        item = {
            "page_id": r.page_id,
            "url": r.url,
            "vertical": r.vertical,
            "primary_category": r.primary_category,
            "team": r.team,
            "channel": r.channel,
            "page_type": r.page_type,
            "airtable_id": r.airtable_id,
            "last_seen": r.last_seen.isoformat() if r.last_seen else None,
            "status_code": r.status_code,
            "sessions": r.sessions,
            "is_indexable": (
                None if r.is_indexable is None else bool(r.is_indexable)
            ),
            "indexable_checked_at": (
                r.indexable_checked_at.isoformat() if r.indexable_checked_at else None
            ),
            "indexable_source": r.indexable_source,
            "run_id": r.run_id,
            "run_at": r.run_at.isoformat() if r.run_at else None,
            "cards_returned": r.cards_returned or 0,
            "card_type_counts": type_counts,
            "networks": networks,
        }
        # Only when a brand/product/PID filter is live (we're already on the
        # cards path, so this is free): surface WHICH products matched.
        if brand_set or product_set or product_q:
            mp, mp_total = _matched_products(
                scoped, brand_set=brand_set, product_set=product_set, product_pid=product_q,
            )
            item["matched_products"] = mp
            item["matched_products_total"] = mp_total
        # "Components + mentions" scope: surface WHICH mentions matched, so the
        # table can distinguish component hits from editorial-mention hits.
        if m_hit is not None:
            item["matched_mentions"] = m_hit["matched"]
            item["matched_mentions_total"] = m_hit["total"]
        items.append(item)

    # Editorial mentions: annotate every row (the table shows a Mentions column)
    # and optionally filter. One bounded lookup over the small mention_runs table.
    mention_map = _mention_info_by_url([it["url"] for it in items])
    for it in items:
        mi = mention_map.get((it["url"] or "").rstrip("/"))
        it["mention_run_id"] = mi["run_id"] if mi else None
        it["mention_count"] = mi["count"] if mi else None
    want_mentions = _parse_has_mentions(has_mentions)
    if want_mentions is not None:
        items = [it for it in items if (it["mention_run_id"] is not None) == want_mentions]

    # Server-side sort so ordering is consistent across the whole result set, not
    # just the rows on the current page (filtering + pagination both happen in
    # Python above, so we sort here too).
    sort_key = (sort or "recent").strip().lower()

    def _comp_total(it: dict) -> int:
        counts = it.get("card_type_counts") or {}
        return sum(int(v or 0) for v in counts.values()) if isinstance(counts, dict) else 0

    def _net_key(it: dict) -> tuple:
        nets = it.get("networks") or []
        if not isinstance(nets, list):
            nets = []
        return (len(nets), ",".join(str(n).lower() for n in nets))

    if sort_key == "cards_desc":
        items.sort(key=lambda it: it["cards_returned"], reverse=True)
    elif sort_key == "cards_asc":
        items.sort(key=lambda it: it["cards_returned"])
    elif sort_key == "sessions_desc":
        # NULL sessions (not_in_bigquery) sort last in both directions.
        items.sort(key=lambda it: (it["sessions"] is None, -(it["sessions"] or 0)))
    elif sort_key == "sessions_asc":
        items.sort(key=lambda it: (it["sessions"] is None, it["sessions"] or 0))
    elif sort_key == "components_desc":
        items.sort(key=_comp_total, reverse=True)
    elif sort_key == "components_asc":
        items.sort(key=_comp_total)
    elif sort_key == "networks_desc":
        items.sort(key=_net_key, reverse=True)
    elif sort_key == "networks_asc":
        items.sort(key=_net_key)
    elif sort_key == "status_desc":
        items.sort(key=lambda it: (it["status_code"] is None, -(it["status_code"] or 0)))
    elif sort_key == "status_asc":
        items.sort(key=lambda it: (it["status_code"] is None, it["status_code"] or 0))
    elif sort_key == "indexable_desc":
        # True first, then False, then NULL
        items.sort(
            key=lambda it: (
                it.get("is_indexable") is None,
                not bool(it.get("is_indexable")),
            )
        )
    elif sort_key == "indexable_asc":
        # False first, then True, then NULL
        items.sort(
            key=lambda it: (
                it.get("is_indexable") is None,
                bool(it.get("is_indexable")),
            )
        )
    elif sort_key == "url":
        items.sort(key=lambda it: (it["url"] or "").lower())
    elif sort_key == "url_desc":
        items.sort(key=lambda it: (it["url"] or "").lower(), reverse=True)
    elif sort_key == "vertical":
        items.sort(key=lambda it: ((it["vertical"] or "").lower(), (it["url"] or "").lower()))
    elif sort_key == "vertical_desc":
        items.sort(key=lambda it: ((it["vertical"] or "").lower(), (it["url"] or "").lower()), reverse=True)
    elif sort_key == "category":
        items.sort(key=lambda it: ((it["primary_category"] or "").lower(), (it["url"] or "").lower()))
    elif sort_key == "category_desc":
        items.sort(
            key=lambda it: ((it["primary_category"] or "").lower(), (it["url"] or "").lower()),
            reverse=True,
        )
    elif sort_key == "page_type":
        items.sort(key=lambda it: ((it["page_type"] or "").lower(), (it["url"] or "").lower()))
    elif sort_key == "page_type_desc":
        items.sort(
            key=lambda it: ((it["page_type"] or "").lower(), (it["url"] or "").lower()),
            reverse=True,
        )
    elif sort_key == "run_at_asc":
        items.sort(key=lambda it: (it["run_at"] or ""))
    else:  # "recent" / run_at_desc (default): most-recently catalogued first, NULLs last
        items.sort(key=lambda it: (it["run_at"] or ""), reverse=True)

    total = len(items)
    page = items[offset:offset + limit]
    return {"items": page, "total": total, "limit": limit, "offset": offset}


@router.get("/pages/urls")
def list_beta_page_urls(
    search: Optional[str] = Query(None),
    vertical: Optional[str] = Query(None),
    primary_category: Optional[str] = Query(None),
    page_type_exclude: Optional[str] = Query(None),
    region: str = Query("us"),
    component_filters: Optional[str] = Query(None),
    brand_name: Optional[str] = Query(None),
    product_id: Optional[str] = Query(None),
    product_search: Optional[str] = Query(None),
    network: Optional[str] = Query(None),
    affiliate_search: Optional[str] = Query(None),
    has_mentions: Optional[str] = Query(None),
    include_mentions: Optional[str] = Query(None),
    is_indexable: Optional[str] = Query(None),
    sort: str = Query("recent"),
):
    """Return the FULL list of page URLs for the current filter set (no paging).

    Backs the "Copy URLs" button on the catalogue: the user wants every URL that
    matches their filters, not just the visible page. Same filter model + sort as
    /pages, but returns URLs only (cheap payload).
    """
    verticals = _split_multi(vertical)
    categories = _split_multi(primary_category)
    page_type_excl = _split_multi(page_type_exclude)
    selected_types = _selected_component_types(component_filters)

    brand_set = _name_set(brand_name)
    product_set = _name_set(product_search)
    product_q = (product_id or "").strip() or None
    network_q = (network or "").strip() or None
    affiliate_q = (affiliate_search or "").strip().lower() or None
    # Same fast-path model as /pages: full cards only for the affiliate search;
    # brand/product/PID use the summary prefilter + slim JSON_TABLE fetch.
    needs_cards = bool(affiliate_q)
    needs_slim = bool(brand_set or product_set or product_q) and not needs_cards

    summary_extra: list[str] = []
    if needs_slim:
        if brand_set:
            summary_extra.append("brands")
        if product_set:
            summary_extra.append("products")
        if product_q:
            summary_extra.append("product_pids")

    with get_session() as session:
        latest_sq = _latest_beta_run_by_url_subq("deterministic")
        cards_col = (
            ContentBetaRun.cards.label("cards") if needs_cards
            else ContentBetaRun.id.label("cards_unused")
        )
        base = (
            select(
                ContentPage.url,
                ContentBetaRun.id.label("run_id"),
                ContentBetaRun.run_at.label("run_at"),
                cards_col,
                _debug_summary_col(*summary_extra),
                ContentBetaRun.cards_returned.label("cards_returned"),
                ContentPage.sessions.label("sessions"),
            )
            .select_from(ContentPage)
            .join(latest_sq, latest_sq.c.url == ContentPage.url, isouter=True)
            .join(ContentBetaRun, ContentBetaRun.id == latest_sq.c.max_id, isouter=True)
            .where(ContentBetaRun.id.isnot(None))
        )
        base = _apply_page_scope_filters(
            base,
            search=search,
            verticals=verticals,
            categories=categories,
            page_type_exclude=page_type_excl,
            region=region,
            is_indexable=is_indexable,
        )
        rows = session.execute(base).all()

        slim_map: dict[int, list[dict]] = {}
        if needs_slim:
            candidate_ids = [
                r.run_id for r in rows
                if _facet_summary_candidate(
                    _parse_debug_summary(r.debug),
                    brand_set=brand_set, product_set=product_set, product_pid=product_q,
                )
            ]
            slim_map = _slim_cards_by_run(session, candidate_ids)

    # Same "components + mentions" search scope as /pages (see there).
    mention_matches: dict[str, dict] = {}
    if _parse_include_mentions(include_mentions) and (brand_set or product_set):
        mention_matches = _mention_match_map(
            [r.url for r in rows], brand_set=brand_set, product_set=product_set,
        )

    def _matches_components(card_types: set[str]) -> bool:
        if not selected_types:
            return True
        return bool(card_types & selected_types)

    matched: list[tuple[str, str, int, Optional[int]]] = []
    for r in rows:
        dbg = _parse_debug_summary(r.debug)
        if needs_cards:
            cards = r.cards or []
            type_counts = _card_type_counts(cards)
            networks = _card_networks(cards)
        else:
            cards = slim_map.get(r.run_id) or [] if needs_slim else []
            type_counts = dbg.get("card_type_counts") or {}
            networks = dbg.get("networks") or []
        card_types = set(type_counts.keys())

        if not _matches_components(card_types):
            continue
        if network_q and network_q not in networks:
            continue
        scoped = _cards_in_scope(cards, selected_types)
        m_hit = mention_matches.get((r.url or "").rstrip("/")) if mention_matches else None
        if brand_set and not (
            any(_card_brand_matches(c, brand_set) for c in scoped)
            or (m_hit is not None and m_hit["brand_hit"])
        ):
            continue
        if product_set and not (
            any(_card_product_matches(c, product_set) for c in scoped)
            or (m_hit is not None and m_hit["product_hit"])
        ):
            continue
        if product_q and not any(product_q == ((c.get("item_id") or "").strip()) for c in scoped):
            continue
        if affiliate_q and not any(
            affiliate_q in url.lower()
            for c in scoped for url in _card_link_urls(c)
        ):
            continue

        matched.append((r.url, r.run_at.isoformat() if r.run_at else "", r.cards_returned or 0, r.sessions))

    want_mentions = _parse_has_mentions(has_mentions)
    if want_mentions is not None:
        mention_map = _mention_info_by_url([t[0] for t in matched])
        matched = [
            t for t in matched
            if (((t[0] or "").rstrip("/") in mention_map)) == want_mentions
        ]

    sort_key = (sort or "recent").strip().lower()
    if sort_key == "cards_desc":
        matched.sort(key=lambda t: t[2], reverse=True)
    elif sort_key == "cards_asc":
        matched.sort(key=lambda t: t[2])
    elif sort_key == "sessions_desc":
        matched.sort(key=lambda t: (t[3] is None, -(t[3] or 0)))
    elif sort_key == "sessions_asc":
        matched.sort(key=lambda t: (t[3] is None, t[3] or 0))
    elif sort_key == "url":
        matched.sort(key=lambda t: (t[0] or "").lower())
    else:  # recent
        matched.sort(key=lambda t: (t[1] or ""), reverse=True)

    urls = [t[0] for t in matched]
    return {"urls": urls, "total": len(urls)}


@router.get("/pages/facets")
def list_beta_pages_facets():
    with get_session() as session:
        # Only surface facet values from pages we'd actually catalogue. Excluded
        # pages (redirects/dead per AUTO_EXCLUDED_STATUS_CODES, rule matches, or
        # manual flags) carry stale/junk vertical+category values — e.g. the old
        # `forbes.com/uk/advisor/...` shapes that all 301 now — and those values
        # were polluting the dropdowns with low-count junk. Load the rule set
        # once and reuse it across every facet query.
        rules = load_rules(session)
        verts = session.execute(
            apply_not_excluded(
                select(ContentPage.vertical).where(ContentPage.vertical.isnot(None)),
                session, rules,
            ).distinct()
        ).scalars().all()
        cats = session.execute(
            apply_not_excluded(
                select(ContentPage.primary_category).where(ContentPage.primary_category.isnot(None)),
                session, rules,
            ).distinct()
        ).scalars().all()
        ptypes = session.execute(
            apply_not_excluded(
                select(ContentPage.page_type).where(ContentPage.page_type.isnot(None)),
                session, rules,
            ).distinct()
        ).scalars().all()

        # (vertical -> sorted primary_categories) so the UI can cascade the
        # Category dropdown off the selected Vertical. Built from distinct
        # (vertical, primary_category) pairs — also exclusion-filtered.
        vc_pairs = session.execute(
            apply_not_excluded(
                select(ContentPage.vertical, ContentPage.primary_category)
                .where(ContentPage.vertical.isnot(None))
                .where(ContentPage.primary_category.isnot(None)),
                session, rules,
            ).distinct()
        ).all()
        vertical_categories: dict[str, set[str]] = {}
        for vert, cat in vc_pairs:
            if vert and cat:
                vertical_categories.setdefault(vert, set()).add(cat)

        # Networks + brands come from the precomputed debug summaries on the
        # latest deterministic run per URL — small JSON, no cards blob over the
        # VPN. Brands power the brand-filter dropdown: real stored values only,
        # so users pick exact spellings instead of free-typing (and can tick
        # both "US Bank" and "U.S. Bank" when the data carries variants).
        latest_sq = _latest_beta_run_by_url_subq("deterministic")
        debug_rows = session.execute(
            select(ContentBetaRun.debug)
            .select_from(ContentPage)
            .join(latest_sq, latest_sq.c.url == ContentPage.url, isouter=True)
            .join(ContentBetaRun, ContentBetaRun.id == latest_sq.c.max_id, isouter=True)
            .where(ContentBetaRun.id.isnot(None))
        ).scalars().all()
        networks: set[str] = set()
        brands: dict[str, str] = {}  # casefold → first-seen display form
        for dbg in debug_rows:
            if isinstance(dbg, dict):
                for net in dbg.get("networks") or []:
                    if net:
                        networks.add(net)
                for b in dbg.get("brands") or []:
                    # Re-apply hygiene at read time too: summaries written
                    # before the cleaning rules existed may still carry rank
                    # prefixes / footnote junk until the --force backfill lands.
                    b = _clean_facet_name(b or "")
                    if b and not _is_junk_facet_name(b):
                        brands.setdefault(b.casefold(), b)

    # Brand names present in editorial mentions (latest complete run per URL):
    # offered in the Brand dropdown when the "+ article mentions" search mode is
    # on, so mention-only brands (hotels, lounges…) are actually selectable.
    mention_brands, _ = _mention_facet_names()

    return {
        "verticals": sorted({v for v in verts if v}),
        "primary_categories": sorted({c for c in cats if c}),
        "vertical_categories": {v: sorted(cs) for v, cs in sorted(vertical_categories.items())},
        "page_types": sorted({p for p in ptypes if p}),
        "networks": sorted(networks),
        "brands": sorted(brands.values(), key=str.casefold),
        "mention_brands": mention_brands,
    }


# Product-name typeahead: the full distinct product-name set is too large to
# ship in the facets payload, so we search it server-side. The set is built
# from the denormalised debug.products summaries (same scan the facets endpoint
# does) and cached in-process for a few minutes — product names only change
# when pages are re-catalogued.
_PRODUCT_FACET_CACHE: dict[str, Any] = {"at": 0.0, "products": []}
_PRODUCT_FACET_TTL_S = 300.0
_PRODUCT_FACET_LOCK = threading.Lock()


def _all_product_names() -> list[str]:
    now = time.monotonic()
    with _PRODUCT_FACET_LOCK:
        if _PRODUCT_FACET_CACHE["products"] and now - _PRODUCT_FACET_CACHE["at"] < _PRODUCT_FACET_TTL_S:
            return _PRODUCT_FACET_CACHE["products"]
    with get_session() as session:
        latest_sq = _latest_beta_run_by_url_subq("deterministic")
        debug_rows = session.execute(
            select(ContentBetaRun.debug)
            .select_from(ContentPage)
            .join(latest_sq, latest_sq.c.url == ContentPage.url, isouter=True)
            .join(ContentBetaRun, ContentBetaRun.id == latest_sq.c.max_id, isouter=True)
            .where(ContentBetaRun.id.isnot(None))
        ).scalars().all()
    seen: dict[str, str] = {}
    for dbg in debug_rows:
        if isinstance(dbg, dict):
            for p in dbg.get("products") or []:
                # Same read-time hygiene as the brands facet (stale summaries).
                p = _clean_facet_name(p or "")
                if p and not _is_junk_facet_name(p):
                    seen.setdefault(p.casefold(), p)
    products = sorted(seen.values(), key=str.casefold)
    with _PRODUCT_FACET_LOCK:
        _PRODUCT_FACET_CACHE["at"] = time.monotonic()
        _PRODUCT_FACET_CACHE["products"] = products
    return products


@router.get("/pages/facets/products")
def list_beta_pages_product_facet(
    q: str = Query(..., min_length=2),
    limit: int = Query(50, le=200),
    include_mentions: Optional[str] = Query(None),
):
    """Search real product names for the product-filter typeahead.

    Substring match, punctuation/spacing-insensitive via _fold_searchable —
    typing "us bank cash" finds "U.S. Bank Cash+ Visa..." — with prefix matches
    ranked first. Returned values are the exact stored product_name strings so
    the /pages product_search filter can match them exactly. NOTE: registered
    before /pages/{page_id} (route order matters — see other /pages/* subroutes).

    With include_mentions truthy, also searches product names from editorial
    mentions and returns the extra (fold-deduped) names as ``mention_products``
    so the dropdown can group them under "Article mentions".
    """
    needle = _fold_searchable(q)
    if not needle:
        return {"products": [], "total": 0}
    prefix: list[str] = []
    contains: list[str] = []
    component_folds: set[str] = set()
    for name in _all_product_names():
        folded = _fold_searchable(name)
        component_folds.add(folded)
        if folded.startswith(needle):
            prefix.append(name)
        elif needle in folded:
            contains.append(name)
    matches = prefix + contains
    out = {"products": matches[:limit], "total": len(matches)}
    if _parse_include_mentions(include_mentions):
        _, mention_products = _mention_facet_names()
        m_prefix: list[str] = []
        m_contains: list[str] = []
        for name in mention_products:
            folded = _fold_searchable(name)
            # A fold-identical component name already matches mentions at
            # filter time (see _mention_match_map) — don't offer a duplicate.
            if folded in component_folds:
                continue
            if folded.startswith(needle):
                m_prefix.append(name)
            elif needle in folded:
                m_contains.append(name)
        out["mention_products"] = (m_prefix + m_contains)[:limit]
    return out


@router.get("/utils/nofollow-issues")
def get_beta_nofollow_issue_pages(
    limit: int = Query(200, ge=1, le=2000),
    offset: int = Query(0, ge=0),
):
    """Pages whose latest deterministic beta cards have a nofollow compliance issue.

    Same rules as the catalogue NofollowBadge: internal+nofollow, or external
    missing nofollow. Scans ``content_beta_runs`` (not legacy content_listings).
    """
    pages = _scan_beta_nofollow_issue_pages(engine="deterministic")
    total = len(pages)
    slice_ = pages[offset : offset + limit]
    return {
        "total": total,
        "limit": limit,
        "offset": offset,
        "source": "deterministic",
        "pages": slice_,
    }


@router.get("/utils/nofollow-issues/export.csv")
def export_beta_nofollow_issue_pages():
    """CSV of card-level nofollow issues from latest deterministic beta runs."""
    pages_meta = _scan_beta_nofollow_issue_pages(engine="deterministic")

    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow([
        "Page URL",
        "Category",
        "Vertical",
        "Last Catalogued",
        "Last Seen",
        "Card Type",
        "Position",
        "Brand",
        "Product",
        "Product ID",
        "Issue Summary",
        "Image Link Issue",
        "Name Link Issue",
        "Button Issues",
        "Image Link URL",
        "Name Link URL",
        "Primary Button URL",
    ])

    # Re-load cards for issue pages only (batched).
    run_ids = [int(p["run_id"]) for p in pages_meta if p.get("run_id") is not None]
    cards_map: dict[int, list] = {}
    for i in range(0, len(run_ids), 80):
        batch = run_ids[i : i + 80]
        with get_session() as session:
            for rid, cards in session.execute(
                select(ContentBetaRun.id, ContentBetaRun.cards).where(
                    ContentBetaRun.id.in_(batch)
                )
            ):
                cards_map[int(rid)] = cards or []

    for p in pages_meta:
        rid = p.get("run_id")
        cards = _dedupe_export_cards(cards_map.get(int(rid), []) if rid is not None else [])
        for card in cards:
            if not _card_has_nofollow_issue(card):
                continue
            image = card.get("image_link") if isinstance(card.get("image_link"), dict) else {}
            name = card.get("name_link") if isinstance(card.get("name_link"), dict) else {}
            buttons = [b for b in (card.get("button_links") or []) if isinstance(b, dict)]
            primary = buttons[0] if buttons else {}
            img_issue = _nofollow_issue_label(image) if _link_has_nofollow_issue(image) else ""
            name_issue = _nofollow_issue_label(name) if _link_has_nofollow_issue(name) else ""
            btn_issues = []
            for bi, b in enumerate(buttons):
                if _link_has_nofollow_issue(b):
                    btn_issues.append(f"button_{bi + 1}: {_nofollow_issue_label(b)}")
            summary = "; ".join(
                x for x in [img_issue, name_issue, *btn_issues] if x
            )
            writer.writerow([
                p.get("url") or "",
                p.get("primary_category") or "",
                p.get("vertical") or "",
                p.get("run_at") or "",
                p.get("last_seen") or "",
                card.get("card_type") or "",
                card.get("position") or "",
                card.get("brand_name") or "",
                card.get("product_name") or "",
                card.get("item_id") or "",
                summary,
                img_issue,
                name_issue,
                " | ".join(btn_issues),
                (image or {}).get("url") or "",
                (name or {}).get("url") or "",
                (primary or {}).get("url") or "",
            ])

    data = buf.getvalue().encode("utf-8")
    filename = f"nofollow_issues_beta_{date.today().isoformat()}.csv"
    return StreamingResponse(
        iter([b"\xef\xbb\xbf" + data]),
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


@router.get("/pages/export.csv")
def export_beta_pages(
    search: Optional[str] = Query(None),
    vertical: Optional[str] = Query(None),
    primary_category: Optional[str] = Query(None),
    page_type_exclude: Optional[str] = Query(None),
    region: str = Query("us"),
    component_filters: Optional[str] = Query(None),
    brand_name: Optional[str] = Query(None),
    product_id: Optional[str] = Query(None),
    product_search: Optional[str] = Query(None),
    network: Optional[str] = Query(None),
    affiliate_search: Optional[str] = Query(None),
    has_mentions: Optional[str] = Query(None),
    include_mentions: Optional[str] = Query(None),
    is_indexable: Optional[str] = Query(None),
    detail: str = Query("pages"),
):
    """Export the filtered Content Catalogue result set as CSV.

    Same filter model as ``GET /pages`` (region, vertical, components, brand, …).

    ``detail``:
      * ``pages`` (default) — one row per matching page (matches the table /
        ``Export (N)`` count).
      * ``cards`` — one row per product card on those pages (deduped
        mobile/desktop table renders; only cards matching active card-level
        filters are emitted).

    Streams in chunks so prod does not OOM (exit 137).
    """
    detail_key = (detail or "pages").strip().lower()
    if detail_key not in ("pages", "cards"):
        detail_key = "pages"

    verticals = _split_multi(vertical)
    categories = _split_multi(primary_category)
    page_type_excl = _split_multi(page_type_exclude)
    selected_types = _selected_component_types(component_filters)

    brand_set = _name_set(brand_name)
    product_set = _name_set(product_search)
    product_q = (product_id or "").strip() or None
    network_q = (network or "").strip() or None
    affiliate_q = (affiliate_search or "").strip().lower() or None
    needs_card_verify = bool(
        selected_types or brand_set or product_set or product_q or network_q or affiliate_q
    )

    # Lightweight page metadata only (no cards) — keep this list; cards load
    # per chunk inside the generator when needed so peak memory stays bounded.
    page_rows: list[dict[str, Any]] = []
    with get_session() as session:
        rules = load_rules(session)
        latest_sq = _latest_beta_run_by_url_subq("deterministic")
        base = (
            select(
                ContentPage.page_id,
                ContentPage.url,
                ContentPage.vertical,
                ContentPage.primary_category,
                ContentPage.team,
                ContentPage.channel,
                ContentPage.page_type,
                ContentPage.airtable_id,
                ContentPage.last_seen,
                ContentPage.status_code,
                ContentPage.sessions,
                ContentPage.is_indexable,
                ContentBetaRun.id.label("run_id"),
                ContentBetaRun.run_at.label("run_at"),
                ContentBetaRun.cards_returned.label("cards_returned"),
                _debug_summary_col(
                    *(["brands"] if brand_set else []),
                    *(["products"] if product_set else []),
                    *(["product_pids"] if product_q else []),
                ),
            )
            .select_from(ContentPage)
            .join(latest_sq, latest_sq.c.url == ContentPage.url, isouter=True)
            .join(ContentBetaRun, ContentBetaRun.id == latest_sq.c.max_id, isouter=True)
            .where(ContentBetaRun.id.isnot(None))
        )
        base = apply_not_excluded(base, session, rules)
        base = _apply_page_scope_filters(
            base,
            search=search,
            verticals=verticals,
            categories=categories,
            page_type_exclude=page_type_excl,
            region=region,
            is_indexable=is_indexable,
        )

        all_rows = session.execute(base.order_by(ContentPage.last_seen.desc())).all()

        # "Components + mentions" search scope (see /pages). Computed over ALL
        # in-scope rows BEFORE the summary prefilter: a page can match a brand
        # purely via editorial mentions, which the component summaries can't see.
        mention_matches: dict[str, dict] = {}
        if _parse_include_mentions(include_mentions) and (brand_set or product_set):
            mention_matches = _mention_match_map(
                [r.url for r in all_rows], brand_set=brand_set, product_set=product_set,
            )

        # Summary-based prefilter (superset of the exact card-level filters
        # applied per streamed chunk; rows lacking a summary key pass through).
        for r in all_rows:
            dbg = _parse_debug_summary(r.debug)
            if selected_types:
                counts = dbg.get("card_type_counts")
                if counts is not None and not (set(counts.keys()) & selected_types):
                    continue
            if network_q:
                networks = dbg.get("networks")
                if networks is not None and network_q not in networks:
                    continue
            if (
                (brand_set or product_set or product_q)
                and not _facet_summary_candidate(
                    dbg, brand_set=brand_set, product_set=product_set, product_pid=product_q,
                )
                # A mention hit keeps the page in play even when no component can match.
                and (r.url or "").rstrip("/") not in mention_matches
            ):
                continue
            type_counts = dbg.get("card_type_counts") or {}
            networks = dbg.get("networks") or []
            page_rows.append({
                "url": r.url,
                "vertical": r.vertical,
                "primary_category": r.primary_category,
                "page_type": r.page_type,
                "team": r.team,
                "channel": r.channel,
                "airtable_id": r.airtable_id,
                "last_seen": r.last_seen.isoformat() if r.last_seen else "",
                "run_at": r.run_at.isoformat() if r.run_at else "",
                "run_id": r.run_id,
                "status_code": r.status_code,
                "sessions": r.sessions,
                "is_indexable": (
                    None if r.is_indexable is None else bool(r.is_indexable)
                ),
                "cards_returned": int(r.cards_returned or 0),
                "card_type_counts": type_counts if isinstance(type_counts, dict) else {},
                "networks": networks if isinstance(networks, list) else [],
            })

        # has_mentions is a PAGE-level filter, so it is applied here to the
        # lightweight page_rows rather than inside the streaming generators —
        # those run per 50-row chunk and would issue one mentions lookup per
        # chunk, which is the OOM/latency shape the streaming rewrite exists to
        # avoid. One lookup for the whole result set instead.
        want_mentions = _parse_has_mentions(has_mentions)
        if want_mentions is not None:
            mention_map = _mention_info_by_url([p["url"] for p in page_rows])
            page_rows = [
                p for p in page_rows
                if (((p["url"] or "").rstrip("/") in mention_map)) == want_mentions
            ]

    def _na(v):
        if v is None:
            return ""
        if isinstance(v, bool) or isinstance(v, (int, float)):
            return v
        if isinstance(v, str) and v.strip() == "":
            return ""
        return v

    def _link_url(obj: dict | None) -> str:
        return (obj or {}).get("url") or ""

    def _link_type(obj: dict | None) -> str:
        return (obj or {}).get("link_type") or ""

    def _link_nofollow(obj: dict | None) -> str:
        val = (obj or {}).get("nofollow")
        return "" if val is None else val

    def _fmt_components(counts: dict) -> str:
        if not counts:
            return ""
        parts = []
        for k in sorted(counts.keys()):
            parts.append(f"{k}:{counts[k]}")
        return "; ".join(parts)

    def _page_passes_card_filters(cards: list[dict], url: str | None = None) -> bool:
        """Card-level filters, with the "components + mentions" scope applied.

        ``url`` is optional only so the cards export can call this without one:
        under detail=cards every emitted row IS a card, so a page that matches
        purely via an editorial mention has nothing to emit and correctly drops
        out. Under detail=pages the page itself is the row, so the mention hit
        must keep it — pass the url there.
        """
        card_types: set[str] = set()
        for c in cards:
            ct = (c.get("card_type") or "").strip()
            if ct.startswith("table_widget"):
                ct = "table_widget"
            if ct:
                card_types.add(ct)
        if selected_types and not (card_types & selected_types):
            return False
        scoped = _cards_in_scope(cards, selected_types)
        m_hit = mention_matches.get((url or "").rstrip("/")) if (mention_matches and url) else None
        if brand_set and not (
            any(_card_brand_matches(c, brand_set) for c in scoped)
            or (m_hit is not None and m_hit["brand_hit"])
        ):
            return False
        if product_set and not (
            any(_card_product_matches(c, product_set) for c in scoped)
            or (m_hit is not None and m_hit["product_hit"])
        ):
            return False
        if product_q and not any(product_q == ((c.get("item_id") or "").strip()) for c in scoped):
            return False
        if network_q and not any(network_q == ((c.get("network") or "").strip()) for c in scoped):
            return False
        if affiliate_q and not any(
            affiliate_q in url.lower()
            for c in scoped for url in _card_link_urls(c)
        ):
            return False
        return True

    def _cards_for_export(cards: list[dict]) -> list[dict]:
        """Deduped cards that also match active card-level filters."""
        scoped = _cards_in_scope(_dedupe_export_cards(cards), selected_types)
        out: list[dict] = []
        for c in scoped:
            if brand_set and not _card_brand_matches(c, brand_set):
                continue
            if product_set and not _card_product_matches(c, product_set):
                continue
            if product_q and product_q != ((c.get("item_id") or "").strip()):
                continue
            if network_q and network_q != ((c.get("network") or "").strip()):
                continue
            if affiliate_q and not any(affiliate_q in u.lower() for u in _card_link_urls(c)):
                continue
            out.append(c)
        return out

    pages_header = [
        "Page URL",
        "Page Type",
        "Vertical",
        "Primary Category",
        "Components",
        "Networks",
        "Cards",
        "Sessions",
        "Is Indexable to Google",
        "Status",
        "Last Catalogued",
        "Last Seen",
        "Team",
        "Channel",
        "Airtable ID",
    ]
    cards_header = [
        "Page URL",
        "Vertical",
        "Primary Category",
        "Page Type",
        "Team",
        "Channel",
        "Airtable ID",
        "Last Seen",
        "Run Date",
        "Card Type",
        "Position",
        "Listing Section",
        "Carousel Rail",
        "Brand Name",
        "Product Name",
        "Product ID",
        "Star Rating",
        "Superlative",
        "Is Monetised",
        "Network",
        "Has CTA",
        "CTA Text",
        "Image Link URL",
        "Image Link Type",
        "Image Link Nofollow",
        "Name Link URL",
        "Name Link Type",
        "Name Link Nofollow",
        "Primary Button URL",
        "Primary Button Type",
        "Primary Button Nofollow",
        "All Button URLs",
        "Has Promotion",
        "Promotion Text",
        "Is LTO",
    ]
    header = pages_header if detail_key == "pages" else cards_header

    def _csv_chunk(rows_out: list[list[Any]]) -> bytes:
        buf = io.StringIO()
        w = csv.writer(buf)
        for row in rows_out:
            w.writerow(row)
        return buf.getvalue().encode("utf-8")

    def _generate_pages():
        yield b"\xef\xbb\xbf" + _csv_chunk([header])
        # Fast path: no card-level filters → emit from summary only (N rows).
        if not needs_card_verify:
            out_rows = [
                [
                    _na(p["url"]),
                    _na(p["page_type"]),
                    _na(p["vertical"]),
                    _na(p["primary_category"]),
                    _fmt_components(p.get("card_type_counts") or {}),
                    ", ".join(str(n) for n in (p.get("networks") or []) if n),
                    _na(p.get("cards_returned")),
                    _na(p.get("sessions")),
                    (
                        ""
                        if p.get("is_indexable") is None
                        else (1 if p.get("is_indexable") else 0)
                    ),
                    _na(p.get("status_code")),
                    p.get("run_at") or "",
                    p.get("last_seen") or "",
                    _na(p["team"]),
                    _na(p["channel"]),
                    _na(p["airtable_id"]),
                ]
                for p in page_rows
            ]
            if out_rows:
                # Stream in batches to keep response chunks reasonable.
                for i in range(0, len(out_rows), 500):
                    yield _csv_chunk(out_rows[i : i + 500])
            return

        chunk_size = 50
        for i in range(0, len(page_rows), chunk_size):
            batch = page_rows[i : i + chunk_size]
            run_ids = [p["run_id"] for p in batch if p.get("run_id") is not None]
            cards_map: dict[int, list] = {}
            if run_ids:
                with get_session() as session:
                    for rid, cards in session.execute(
                        select(ContentBetaRun.id, ContentBetaRun.cards).where(
                            ContentBetaRun.id.in_(run_ids)
                        )
                    ):
                        cards_map[int(rid)] = cards or []

            out_rows: list[list[Any]] = []
            for p in batch:
                cards = cards_map.get(int(p["run_id"])) if p.get("run_id") is not None else []
                cards = cards or []
                if not _page_passes_card_filters(cards, p["url"]):
                    continue
                out_rows.append([
                    _na(p["url"]),
                    _na(p["page_type"]),
                    _na(p["vertical"]),
                    _na(p["primary_category"]),
                    _fmt_components(p.get("card_type_counts") or {}),
                    ", ".join(str(n) for n in (p.get("networks") or []) if n),
                    _na(p.get("cards_returned")),
                    _na(p.get("sessions")),
                    (
                        ""
                        if p.get("is_indexable") is None
                        else (1 if p.get("is_indexable") else 0)
                    ),
                    _na(p.get("status_code")),
                    p.get("run_at") or "",
                    p.get("last_seen") or "",
                    _na(p["team"]),
                    _na(p["channel"]),
                    _na(p["airtable_id"]),
                ])
            if out_rows:
                yield _csv_chunk(out_rows)

    def _generate_cards():
        yield b"\xef\xbb\xbf" + _csv_chunk([header])
        chunk_size = 50
        for i in range(0, len(page_rows), chunk_size):
            batch = page_rows[i : i + chunk_size]
            run_ids = [p["run_id"] for p in batch if p.get("run_id") is not None]
            cards_map: dict[int, list] = {}
            if run_ids:
                with get_session() as session:
                    for rid, cards in session.execute(
                        select(ContentBetaRun.id, ContentBetaRun.cards).where(
                            ContentBetaRun.id.in_(run_ids)
                        )
                    ):
                        cards_map[int(rid)] = cards or []

            out_rows: list[list[Any]] = []
            for p in batch:
                cards = cards_map.get(int(p["run_id"])) if p.get("run_id") is not None else []
                cards = cards or []
                if needs_card_verify and not _page_passes_card_filters(cards):
                    continue

                page_prefix = [
                    _na(p["url"]),
                    _na(p["vertical"]),
                    _na(p["primary_category"]),
                    _na(p["page_type"]),
                    _na(p["team"]),
                    _na(p["channel"]),
                    _na(p["airtable_id"]),
                    p["last_seen"],
                    p["run_at"],
                ]

                export_cards = _cards_for_export(cards) if cards else []
                if export_cards:
                    for card in export_cards:
                        image_link = card.get("image_link") or {}
                        name_link = card.get("name_link") or {}
                        button_links = card.get("button_links") or []
                        primary_btn = button_links[0] if button_links else {}
                        all_btn_urls = " | ".join(
                            b.get("url") or "" for b in button_links if (b.get("url") or "")
                        )
                        out_rows.append(page_prefix + [
                            _na(card.get("card_type")),
                            _na(card.get("position")),
                            _na(card.get("listing_section")),
                            _na(card.get("carousel_rail_index")),
                            _na(card.get("brand_name")),
                            _na(card.get("product_name")),
                            _na(card.get("item_id")),
                            _na(card.get("star_rating")),
                            _na(card.get("superlative")),
                            _na(card.get("is_monetised")),
                            _na(card.get("network")),
                            _na(card.get("has_cta")),
                            _na(card.get("cta_text")),
                            _link_url(image_link),
                            _link_type(image_link),
                            _link_nofollow(image_link),
                            _link_url(name_link),
                            _link_type(name_link),
                            _link_nofollow(name_link),
                            _link_url(primary_btn),
                            _link_type(primary_btn),
                            _link_nofollow(primary_btn),
                            all_btn_urls,
                            _na(card.get("has_promotion")),
                            _na(card.get("promotion_text")),
                            _na(card.get("is_lto", False)),
                        ])
                else:
                    out_rows.append(page_prefix + [""] * 27)

            if out_rows:
                yield _csv_chunk(out_rows)

    filename = (
        f"content_catalogue_pages_{date.today().isoformat()}.csv"
        if detail_key == "pages"
        else f"content_catalogue_cards_{date.today().isoformat()}.csv"
    )
    return StreamingResponse(
        _generate_pages() if detail_key == "pages" else _generate_cards(),
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": f"attachment; filename={filename}"},
    )


@router.get("/pages/{page_id}")
def get_beta_page(page_id: str, url: Optional[str] = Query(None)):
    """Detail for a single page — page metadata + latest deterministic run.

    Consumer-facing: deterministic-only, matching the /pages list.

    page_id is NOT unique in content_pages. It is sha256(normalize_url(X)) where
    X is the URL the crawler treated as the row's identity at FIRST crawl — and
    for a URL that 301-redirected at that time, X is the redirect TARGET, not the
    requested URL. The id is pinned on insert and never recomputed, so a URL that
    once redirected keeps the target's id even after it returns 200. The result:
    distinct URLs (e.g. a /reviews/ page that briefly redirected to its parent
    /best/ listicle) share one page_id (~80 such rows today). The /pages list is
    URL-keyed so it shows each URL correctly, but a page_id-only lookup here would
    resolve an ARBITRARY colliding row — blank report or the wrong page's data.
    So when the caller knows the exact URL (the table row / preview modal always
    do) we disambiguate on it, falling back to page_id-only for older links that
    pre-date the url param. NOTE: this is a band-aid; the real fix is making
    page_id a 1:1 function of the requested URL (see memory.md).
    """
    norm_url = normalize_url(url) if url else None
    with get_session() as session:
        page = None
        if norm_url:
            page = session.execute(
                select(ContentPage)
                .where(ContentPage.page_id == page_id)
                .where(ContentPage.url == norm_url)
                .order_by(ContentPage.id.desc())
                .limit(1)
            ).scalars().first()
        if page is None:
            page = session.execute(
                select(ContentPage)
                .where(ContentPage.page_id == page_id)
                .order_by(ContentPage.id.desc())
                .limit(1)
            ).scalars().first()
        if page is None:
            raise HTTPException(status_code=404, detail="Page not found")
        latest = session.execute(
            select(ContentBetaRun)
            .where(ContentBetaRun.url == page.url)
            .where(ContentBetaRun.cards_returned > 0)
            .where(ContentBetaRun.engine == "deterministic")
            .order_by(ContentBetaRun.id.desc())
            .limit(1)
        ).scalars().first()
        return {
            "page_id": page.page_id,
            "url": page.url,
            "vertical": page.vertical,
            "primary_category": page.primary_category,
            "team": page.team,
            "channel": page.channel,
            "airtable_id": page.airtable_id,
            "sessions": page.sessions,
            "status_code": page.status_code,
            "is_indexable": (
                None if page.is_indexable is None else bool(page.is_indexable)
            ),
            "indexable_checked_at": (
                page.indexable_checked_at.isoformat()
                if page.indexable_checked_at
                else None
            ),
            "indexable_source": page.indexable_source,
            "run": (
                {
                    "id": latest.id,
                    "run_at": latest.run_at.isoformat() if latest.run_at else None,
                    "model_name": latest.model_name,
                    "contexts_sent": latest.contexts_sent,
                    "cards_returned": latest.cards_returned,
                    "cards": latest.cards,
                    "debug": latest.debug,
                    "validation": latest.validation,
                }
                if latest else None
            ),
        }


# ─── PID report (per sub-vertical product/PID crawl) ───────────────────────────
#
# Purpose: a per-sub-vertical crawl of every SEO page mapped to the products /
# PIDs present on it, plus the component each PID renders in. Two consumers:
#   * PCS product-creation (Ryan's team) — needs the distinct products/PIDs per
#     post so they know what to create in PCS.
#   * WordPress→MFE scoping (Dean's team) — needs the component type each PID
#     renders in to scope native-widget replacement.
# Granularity: one row per (post_id, PID, component_type). Mobile/desktop and
# duplicate renders collapse (see _grouped_pid_rows). Deterministic engine only,
# matching the rest of the consumer surface.


_REGION_LOCALES = {"uk", "ca", "au"}


def _sub_vertical_from_url(url: str) -> Optional[str]:
    """The PID report's "sub-vertical" = the first content URL subfolder.

    Forbes structures content under either an /advisor/ tree or a top-level
    section, optionally behind a /<locale>/ prefix (uk|ca|au):
      * /advisor/banking/cds/best-cd-rates/      -> "banking"
      * /uk/advisor/banking/cds/...              -> "banking"
      * /home-improvement/best-mattresses/       -> "home-improvement"
      * /health/best-hearing-aids/               -> "health"
    Rule: strip leading locale segment(s), then the first segment — skipping a
    leading "advisor" wrapper. This groups coarser than the Airtable
    primary_category (title-like, e.g. "CDs"). Returns None when the path has no
    content segment (page buckets as Uncategorised).
    """
    from urllib.parse import urlparse  # noqa: PLC0415
    try:
        path = urlparse(url or "").path
    except Exception:
        return None
    segs = [s for s in path.split("/") if s]
    while segs and segs[0] in _REGION_LOCALES:
        segs = segs[1:]
    if segs and segs[0] == "advisor":
        segs = segs[1:]
    if not segs:
        return None
    return (segs[0] or "").lower() or None


def _sanitise_url_segment(seg: str) -> Optional[str]:
    """Whitelist a URL path segment for safe use in a LIKE pattern.

    Sub-vertical scope values come from our own overview, but treat them as
    untrusted: keep only path-safe chars (alnum + hyphen), which also strips any
    LIKE wildcards. Returns None if nothing usable remains."""
    cleaned = "".join(ch for ch in (seg or "").strip().lower() if ch.isalnum() or ch == "-")
    return cleaned or None


def _sub_vertical_url_clause(seg: str, region: str):
    """LIKE clause matching pages whose first content subfolder == ``seg``.

    Mirrors _sub_vertical_from_url in SQL: ``seg`` sits right after the host
    (optionally behind a locale prefix) or right after .../advisor. Anchored on
    forbes.com/ so it can't match the segment deeper in the path."""
    r = (region or "us").strip().lower()
    if r == "all":
        prefixes = ["", "uk/", "ca/", "au/"]
    elif r in _REGION_LOCALES:
        prefixes = [f"{r}/"]
    else:  # us (or anything unrecognised)
        prefixes = [""]
    pats: list[str] = []
    for p in prefixes:
        pats.append(f"%forbes.com/{p}{seg}/%")
        pats.append(f"%forbes.com/{p}advisor/{seg}/%")
    return or_(*[ContentPage.url.ilike(x) for x in pats])


def _pid_report_query(session, *, vertical, primary_category, page_type, search, region, sub_vertical=None):
    """Shared SELECT for the PID report (list + CSV). Loads the cards blob, so
    callers should scope by sub-vertical to keep the payload bounded.

    ``sub_vertical`` scopes by the first /advisor/<segment>/ URL subfolder (the
    report's grouping; see _sub_vertical_from_url), distinct from the Airtable
    ``primary_category`` filter."""
    latest_sq = _latest_beta_run_by_url_subq("deterministic")
    base = (
        select(
            ContentPage.page_id,
            ContentPage.url,
            ContentPage.vertical,
            ContentPage.primary_category,
            ContentPage.team,
            ContentPage.channel,
            ContentPage.page_type,
            ContentPage.airtable_id,
            ContentPage.sessions,
            ContentBetaRun.run_at.label("run_at"),
            ContentBetaRun.cards.label("cards"),
        )
        .select_from(ContentPage)
        .join(latest_sq, latest_sq.c.url == ContentPage.url, isouter=True)
        .join(ContentBetaRun, ContentBetaRun.id == latest_sq.c.max_id, isouter=True)
        .where(ContentBetaRun.id.isnot(None))
    )
    base = _apply_region_filter_pages(base, region)
    if search:
        s = (search or "").strip()
        if s:
            base = base.where(ContentPage.url.ilike(f"%{s}%"))
    if vertical:
        base = base.where(ContentPage.vertical == vertical)
    if primary_category:
        base = base.where(ContentPage.primary_category == primary_category)
    if sub_vertical:
        seg = _sanitise_url_segment(sub_vertical)
        if seg:
            base = base.where(_sub_vertical_url_clause(seg, region))
    if page_type:
        base = base.where(ContentPage.page_type == page_type)
    return base


@router.get("/pid-report")
def pid_report(
    vertical: Optional[str] = Query(None),
    primary_category: Optional[str] = Query(None),
    sub_vertical: Optional[str] = Query(None, description="First /advisor/<segment>/ URL subfolder."),
    page_type: Optional[str] = Query(None),
    search: Optional[str] = Query(None),
    region: str = Query("us"),
    include_non_pid: bool = Query(False, description="Include component rows with no PID."),
    component: Optional[str] = Query(None, description="Filter to one component_type."),
    network: Optional[str] = Query(None),
    monetised_only: bool = Query(False),
    limit: int = Query(100, le=1000),
    offset: int = Query(0),
):
    """Per-sub-vertical crawl: one row per (post_id, PID, component_type).

    Scope by ``vertical`` and/or ``sub_vertical`` (first /advisor/ URL subfolder)
    and/or ``primary_category``. This loads the cards JSON for every matched
    page, so an unscoped call is heavy — require at least one scope.
    """
    if not (vertical or primary_category or sub_vertical or search):
        raise HTTPException(
            status_code=400,
            detail="Scope the report: pass at least one of vertical, sub_vertical, primary_category, or search.",
        )

    component_q = (component or "").strip() or None
    network_q = (network or "").strip() or None

    with get_session() as session:
        base = _pid_report_query(
            session,
            vertical=vertical,
            primary_category=primary_category,
            sub_vertical=sub_vertical,
            page_type=page_type,
            search=search,
            region=region,
        )
        rows = session.execute(base).all()

    report_rows: list[dict[str, Any]] = []
    post_ids: set[str] = set()
    pids: set[str] = set()
    for r in rows:
        grouped = _grouped_pid_rows(r.cards or [], include_non_pid=include_non_pid)
        for g in grouped:
            if component_q and g["component_type"] != component_q:
                continue
            if network_q and g["network"] != network_q:
                continue
            if monetised_only and not g["is_monetised"]:
                continue
            post_ids.add(r.page_id)
            if g["pid"]:
                pids.add(g["pid"])
            report_rows.append({
                "sub_vertical": r.primary_category,
                "vertical": r.vertical,
                "post_id": r.page_id,
                "url": r.url,
                "page_type": r.page_type,
                "team": r.team,
                "channel": r.channel,
                "sessions": r.sessions,
                "run_at": r.run_at.isoformat() if r.run_at else None,
                **g,
            })

    # Group by post, then component, then position — the natural reading order
    # for both PCS (products per post) and MFE scoping (components per post).
    report_rows.sort(key=lambda x: (
        (x["url"] or "").lower(),
        x["component_type"],
        x["position"] if x["position"] is not None else 1_000_000,
        x["pid"],
    ))

    total = len(report_rows)
    page = report_rows[offset:offset + limit]
    return {
        "items": page,
        "total": total,
        "limit": limit,
        "offset": offset,
        "summary": {
            "posts": len(post_ids),
            "distinct_pids": len(pids),
            "rows": total,
        },
    }


@router.get("/pid-report/export.csv")
def pid_report_export(
    vertical: Optional[str] = Query(None),
    primary_category: Optional[str] = Query(None),
    sub_vertical: Optional[str] = Query(None, description="First /advisor/<segment>/ URL subfolder."),
    page_type: Optional[str] = Query(None),
    search: Optional[str] = Query(None),
    region: str = Query("us"),
    include_non_pid: bool = Query(False),
    component: Optional[str] = Query(None),
    network: Optional[str] = Query(None),
    monetised_only: bool = Query(False),
):
    """CSV of the PID report — one row per (post_id, PID, component_type).

    Same filters as GET /pid-report. This is the primary deliverable handed to
    Ryan's (PCS) and Dean's (MFE) teams. Unlike the paginated JSON endpoint,
    export is allowed unscoped (whole region, all verticals): it's a deliberate
    one-off download, so the heavy full-region cards load is acceptable here.
    """
    component_q = (component or "").strip() or None
    network_q = (network or "").strip() or None

    with get_session() as session:
        base = _pid_report_query(
            session,
            vertical=vertical,
            primary_category=primary_category,
            sub_vertical=sub_vertical,
            page_type=page_type,
            search=search,
            region=region,
        )
        rows = session.execute(base.order_by(ContentPage.url)).all()

    def _na(v):
        if v is None:
            return ""
        return v

    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow([
        "Sub Vertical",          # primary_category
        "Vertical",
        "Post ID",               # page_id
        "Page URL",
        "Page Type",
        "Team",
        "Channel",
        "Sessions",
        "PID",                   # item_id
        "Product Name",
        "Brand Name",
        "Component Type",        # card_type family
        "Network",
        "Listing Section",
        "Position",
        "Instances",
        "Star Rating",
        "Superlative",
        "Is Monetised",
        "Has CTA",
        "CTA Text",
        "Affiliate URL",
        "Affiliate Link Type",
        "Has Promotion",
        "Promotion Text",
        "Is LTO",
        "Run Date",
    ])

    for r in rows:
        grouped = _grouped_pid_rows(r.cards or [], include_non_pid=include_non_pid)
        for g in grouped:
            if component_q and g["component_type"] != component_q:
                continue
            if network_q and g["network"] != network_q:
                continue
            if monetised_only and not g["is_monetised"]:
                continue
            writer.writerow([
                _na(r.primary_category),
                _na(r.vertical),
                _na(r.page_id),
                _na(r.url),
                _na(r.page_type),
                _na(r.team),
                _na(r.channel),
                _na(r.sessions),
                _na(g["pid"]),
                _na(g["product_name"]),
                _na(g["brand_name"]),
                _na(g["component_type"]),
                _na(g["network"]),
                _na(g["listing_section"]),
                _na(g["position"]),
                _na(g["instances"]),
                _na(g["star_rating"]),
                _na(g["superlative"]),
                _na(g["is_monetised"]),
                _na(g["has_cta"]),
                _na(g["cta_text"]),
                _na(g["affiliate_url"]),
                _na(g["affiliate_link_type"]),
                _na(g["has_promotion"]),
                _na(g["promotion_text"]),
                _na(g["is_lto"]),
                r.run_at.isoformat() if r.run_at else "",
            ])

    csv_text = output.getvalue()
    csv_bytes = b"\xef\xbb\xbf" + csv_text.encode("utf-8")
    scope = (sub_vertical or primary_category or vertical or search or "all").strip().replace("/", "_").strip("_")
    region_tag = (region or "all").strip().lower()
    filename = f"pid_report_{scope}_{region_tag}_{date.today().isoformat()}.csv"
    return StreamingResponse(
        iter([csv_bytes]),
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": f"attachment; filename={filename}"},
    )


@router.get("/pid-report/overview")
def pid_report_overview(region: str = Query("us")):
    """Card-navigation overview: verticals → sub-verticals with page + product
    counts. Fast path — reads the denormalised debug.product_pids summary, never
    the cards blob. Sub-verticals lacking the summary (not yet re-catalogued or
    backfilled) show a page count but 0 products until filled."""
    with get_session() as session:
        latest_sq = _latest_beta_run_by_url_subq("deterministic")
        base = (
            select(
                ContentPage.vertical,
                ContentPage.url,
                ContentBetaRun.debug.label("debug"),
            )
            .select_from(ContentPage)
            .join(latest_sq, latest_sq.c.url == ContentPage.url, isouter=True)
            .join(ContentBetaRun, ContentBetaRun.id == latest_sq.c.max_id, isouter=True)
            .where(ContentBetaRun.id.isnot(None))
        )
        base = _apply_region_filter_pages(base, region)
        rows = session.execute(base).all()

    # (vertical, sub_vertical) -> {pages, pids:set, comp: {component: set(pids)}}
    agg: dict[tuple[str, str], dict[str, Any]] = {}
    for r in rows:
        vert = r.vertical or "Unclassified"
        sub = _sub_vertical_from_url(r.url) or "Uncategorised"
        key = (vert, sub)
        bucket = agg.get(key)
        if bucket is None:
            bucket = {"pages": 0, "pids": set(), "comp": {}}
            agg[key] = bucket
        bucket["pages"] += 1
        dbg = r.debug if isinstance(r.debug, dict) else {}
        for pid in (dbg.get("product_pids") or []):
            if pid:
                bucket["pids"].add(pid)
        # Distinct PIDs per component family, denormalised at catalogue time.
        by_comp = dbg.get("product_pids_by_component")
        if isinstance(by_comp, dict):
            for comp, pid_list in by_comp.items():
                if not comp:
                    continue
                dest = bucket["comp"].setdefault(comp, set())
                for pid in (pid_list or []):
                    if pid:
                        dest.add(pid)

    def _merge_components(items: list[dict[str, Any]]) -> dict[str, int]:
        """Roll up per-sub component_products by summing. Matches the existing
        product_count rollup (sum-of-subs); a PID spanning two sub-verticals
        counts in each, by design."""
        merged: dict[str, int] = {}
        for it in items:
            for comp, n in (it.get("component_products") or {}).items():
                merged[comp] = merged.get(comp, 0) + n
        return dict(sorted(merged.items(), key=lambda kv: (-kv[1], kv[0])))

    # Group sub-verticals under their vertical.
    verticals: dict[str, list[dict[str, Any]]] = {}
    for (vert, sub), bucket in agg.items():
        comp_counts = {comp: len(pids) for comp, pids in bucket["comp"].items()}
        verticals.setdefault(vert, []).append({
            "sub_vertical": sub,
            "page_count": bucket["pages"],
            "product_count": len(bucket["pids"]),
            "component_products": dict(sorted(comp_counts.items(), key=lambda kv: (-kv[1], kv[0]))),
        })

    out = []
    for vert in sorted(verticals):
        subs = sorted(verticals[vert], key=lambda s: (-s["page_count"], s["sub_vertical"]))
        out.append({
            "vertical": vert,
            "page_count": sum(s["page_count"] for s in subs),
            "product_count": sum(s["product_count"] for s in subs),
            "component_products": _merge_components(subs),
            "sub_verticals": subs,
        })
    out.sort(key=lambda v: (-v["page_count"], v["vertical"]))
    totals = {
        "page_count": sum(v["page_count"] for v in out),
        "product_count": sum(v["product_count"] for v in out),
        "component_products": _merge_components(out),
    }
    return {"verticals": out, "totals": totals}


@router.get("/pid-report/pages")
def pid_report_pages(
    vertical: Optional[str] = Query(None),
    primary_category: Optional[str] = Query(None),
    sub_vertical: Optional[str] = Query(None, description="First /advisor/<segment>/ URL subfolder."),
    page_type: Optional[str] = Query(None),
    search: Optional[str] = Query(None),
    region: str = Query("us"),
    component: Optional[str] = Query(None),
    network: Optional[str] = Query(None),
    limit: int = Query(100, le=1000),
    offset: int = Query(0),
):
    """Page-first view: one row per page with the products/PIDs on it and the
    component types present. Scope by sub-vertical (loads cards per page)."""
    if not (vertical or primary_category or sub_vertical or search):
        raise HTTPException(
            status_code=400,
            detail="Scope the report: pass at least one of vertical, sub_vertical, primary_category, or search.",
        )
    component_q = (component or "").strip() or None
    network_q = (network or "").strip() or None

    with get_session() as session:
        base = _pid_report_query(
            session, vertical=vertical, primary_category=primary_category,
            sub_vertical=sub_vertical, page_type=page_type, search=search, region=region,
        )
        rows = session.execute(base).all()

    items: list[dict[str, Any]] = []
    distinct_pids: set[str] = set()
    # Distinct PIDs per component family across the scope (reflects the active
    # component/network filters) — powers the detail-header "products by
    # component" breakdown.
    comp_pids: dict[str, set[str]] = {}
    for r in rows:
        grouped = _grouped_pid_rows(r.cards or [], include_non_pid=False)
        if component_q:
            grouped = [g for g in grouped if g["component_type"] == component_q]
        if network_q:
            grouped = [g for g in grouped if g["network"] == network_q]
        if not grouped:
            continue
        products: list[dict[str, Any]] = []
        seen_pid: set[str] = set()
        components: set[str] = set()
        networks: set[str] = set()
        for g in grouped:
            components.add(g["component_type"])
            if g["network"]:
                networks.add(g["network"])
            if g["pid"]:
                comp_pids.setdefault(g["component_type"], set()).add(g["pid"])
            if g["pid"] and g["pid"] not in seen_pid:
                seen_pid.add(g["pid"])
                distinct_pids.add(g["pid"])
                products.append({
                    "pid": g["pid"],
                    "product_name": g["product_name"],
                    "brand_name": g["brand_name"],
                })
        items.append({
            "post_id": r.page_id,
            "url": r.url,
            "sub_vertical": r.primary_category,
            "vertical": r.vertical,
            "page_type": r.page_type,
            "sessions": r.sessions,
            "run_at": r.run_at.isoformat() if r.run_at else None,
            "product_count": len(products),
            "products": products,
            "component_types": sorted(components),
            "networks": sorted(networks),
        })

    items.sort(key=lambda x: (-x["product_count"], (x["url"] or "").lower()))
    total = len(items)
    page = items[offset:offset + limit]
    return {
        "items": page,
        "total": total,
        "limit": limit,
        "offset": offset,
        "summary": {
            "posts": total,
            "distinct_pids": len(distinct_pids),
            "component_products": dict(sorted(
                ((c, len(p)) for c, p in comp_pids.items()),
                key=lambda kv: (-kv[1], kv[0]),
            )),
        },
    }


@router.get("/pid-report/products")
def pid_report_products(
    vertical: Optional[str] = Query(None),
    primary_category: Optional[str] = Query(None),
    sub_vertical: Optional[str] = Query(None, description="First /advisor/<segment>/ URL subfolder."),
    page_type: Optional[str] = Query(None),
    search: Optional[str] = Query(None),
    region: str = Query("us"),
    component: Optional[str] = Query(None),
    network: Optional[str] = Query(None),
    limit: int = Query(100, le=1000),
    offset: int = Query(0),
):
    """Product-first view: one row per product (PID) with the pages it appears on
    and the component types it renders in. Scope by sub-vertical."""
    if not (vertical or primary_category or sub_vertical or search):
        raise HTTPException(
            status_code=400,
            detail="Scope the report: pass at least one of vertical, sub_vertical, primary_category, or search.",
        )
    component_q = (component or "").strip() or None
    network_q = (network or "").strip() or None

    with get_session() as session:
        base = _pid_report_query(
            session, vertical=vertical, primary_category=primary_category,
            sub_vertical=sub_vertical, page_type=page_type, search=search, region=region,
        )
        rows = session.execute(base).all()

    # pid -> aggregate across pages
    prods: dict[str, dict[str, Any]] = {}
    for r in rows:
        grouped = _grouped_pid_rows(r.cards or [], include_non_pid=False)
        for g in grouped:
            if not g["pid"]:
                continue
            if component_q and g["component_type"] != component_q:
                continue
            if network_q and g["network"] != network_q:
                continue
            p = prods.get(g["pid"])
            if p is None:
                p = {
                    "pid": g["pid"],
                    "product_name": g["product_name"],
                    "brand_name": g["brand_name"],
                    "networks": set(),
                    "component_types": set(),
                    "_page_ids": set(),
                    "pages": [],
                }
                prods[g["pid"]] = p
            else:
                if not p["product_name"] and g["product_name"]:
                    p["product_name"] = g["product_name"]
                if not p["brand_name"] and g["brand_name"]:
                    p["brand_name"] = g["brand_name"]
            if g["network"]:
                p["networks"].add(g["network"])
            p["component_types"].add(g["component_type"])
            if r.page_id not in p["_page_ids"]:
                p["_page_ids"].add(r.page_id)
                p["pages"].append({"post_id": r.page_id, "url": r.url})

    items = []
    for p in prods.values():
        items.append({
            "pid": p["pid"],
            "product_name": p["product_name"],
            "brand_name": p["brand_name"],
            "networks": sorted(p["networks"]),
            "component_types": sorted(p["component_types"]),
            "page_count": len(p["pages"]),
            "pages": sorted(p["pages"], key=lambda x: (x["url"] or "").lower()),
        })
    items.sort(key=lambda x: (-x["page_count"], (x["product_name"] or x["brand_name"] or x["pid"]).lower()))
    total = len(items)
    page = items[offset:offset + limit]
    # Distinct PIDs per component family (each product is one PID; a product in
    # two families counts under each) — powers the detail-header breakdown.
    comp_products: dict[str, int] = {}
    for p in prods.values():
        for comp in p["component_types"]:
            comp_products[comp] = comp_products.get(comp, 0) + 1
    return {
        "items": page,
        "total": total,
        "limit": limit,
        "offset": offset,
        "summary": {
            "distinct_pids": total,
            "component_products": dict(sorted(
                comp_products.items(), key=lambda kv: (-kv[1], kv[0]),
            )),
        },
    }


# ─── To Do view ───────────────────────────────────────────────────────────────

@router.get("/todo")
def list_beta_todo(
    vertical: Optional[str] = Query(None),
    primary_category: Optional[str] = Query(None),
    page_type: Optional[str] = Query(None),
    region: str = Query("us"),
    bucket: str = Query("uncatalogued"),
    q: Optional[str] = Query(None, description="Substring match on URL (case-insensitive)"),
    limit: int = Query(100, le=500),
    offset: int = Query(0),
):
    """Pages needing attention. Bucket: uncatalogued | failed | catalogued | all.

    Results are sorted by latest run timestamp (most recent first, NULLs last)
    then by URL. Use `q` for case-insensitive substring search on URL.
    """
    with get_session() as session:
        latest_any_sq = (
            select(ContentBetaRun.url.label("url"), func.max(ContentBetaRun.id).label("max_id"))
            .group_by(ContentBetaRun.url)
            .subquery()
        )
        latest_success_sq = _latest_beta_run_by_url_subq()

        base = (
            select(
                ContentPage.page_id,
                ContentPage.url,
                ContentPage.vertical,
                ContentPage.primary_category,
                ContentPage.team,
                ContentPage.channel,
                ContentPage.page_type,
                ContentPage.airtable_id,
                latest_any_sq.c.max_id.label("latest_run_id"),
                latest_success_sq.c.max_id.label("latest_success_id"),
                # Pulled in via a second join below so we can show + sort by it.
                ContentBetaRun.run_at.label("latest_run_at"),
            )
            .select_from(ContentPage)
            .join(latest_any_sq, latest_any_sq.c.url == ContentPage.url, isouter=True)
            .join(latest_success_sq, latest_success_sq.c.url == ContentPage.url, isouter=True)
            .join(ContentBetaRun, ContentBetaRun.id == latest_any_sq.c.max_id, isouter=True)
        )
        base = _apply_region_filter_pages(base, region)
        if vertical:
            base = base.where(ContentPage.vertical == vertical)
        if primary_category:
            base = base.where(ContentPage.primary_category == primary_category)
        if page_type:
            base = base.where(ContentPage.page_type == page_type)
        if q:
            base = base.where(ContentPage.url.ilike(f"%{q}%"))

        if bucket == "uncatalogued":
            base = base.where(latest_success_sq.c.max_id.is_(None))
        elif bucket == "failed":
            base = base.where(
                and_(
                    latest_any_sq.c.max_id.isnot(None),
                    latest_success_sq.c.max_id.is_(None),
                )
            )
        elif bucket == "catalogued":
            base = base.where(latest_success_sq.c.max_id.isnot(None))

        # Most-recent first (NULLs last), URL as tiebreaker.
        # MySQL doesn't support NULLS LAST; the canonical workaround is to
        # order by `col IS NULL ASC` first so non-NULL rows come before NULLs,
        # then by the actual column.
        base = base.order_by(
            ContentBetaRun.run_at.is_(None).asc(),
            ContentBetaRun.run_at.desc(),
            ContentPage.url.asc(),
        )

        rows = session.execute(base).all()
        items: list[dict] = []
        for r in rows:
            status = "untried"
            if r.latest_success_id is not None:
                status = "catalogued"
            elif r.latest_run_id is not None:
                status = "failed"
            items.append({
                "page_id": r.page_id,
                "url": r.url,
                "vertical": r.vertical,
                "primary_category": r.primary_category,
                "team": r.team,
                "channel": r.channel,
                "page_type": r.page_type,
                "airtable_id": r.airtable_id,
                "status": status,
                "latest_run_id": r.latest_run_id,
                "latest_run_at": r.latest_run_at.isoformat() if r.latest_run_at else None,
            })

    total = len(items)
    page = items[offset:offset + limit]
    return {"items": page, "total": total, "limit": limit, "offset": offset}


class SampleRequest(BaseModel):
    n: int = 20
    region: str = "us"
    bucket: str = "uncatalogued"
    vertical: Optional[str] = None
    primary_category: Optional[str] = None
    page_type: Optional[str] = None
    stratify_by: str = "category"  # "category" | "vertical" | "page_type" | "none"


@router.post("/todo/sample")
def sample_beta_todo(body: SampleRequest):
    """Stratified random sample. `stratify_by` controls the strata:
      - "category":  one bucket per (vertical, category) pair (default)
      - "vertical":  one bucket per vertical
      - "page_type": one bucket per page_type
      - "none":      pure random
    """
    all_items = list_beta_todo(
        vertical=body.vertical, primary_category=body.primary_category,
        page_type=body.page_type,
        region=body.region, bucket=body.bucket,
        limit=10_000, offset=0,
    )["items"]
    if not all_items:
        return {"items": [], "total": 0, "groups_covered": 0}

    groups: dict[tuple, list[dict]] = {}
    if body.stratify_by == "none":
        groups[("__all__",)] = list(all_items)
    elif body.stratify_by == "vertical":
        for it in all_items:
            key = (it.get("vertical") or "—",)
            groups.setdefault(key, []).append(it)
    elif body.stratify_by == "page_type":
        for it in all_items:
            key = (it.get("page_type") or "—",)
            groups.setdefault(key, []).append(it)
    else:  # category (default)
        for it in all_items:
            key = (it.get("vertical") or "—", it.get("primary_category") or "—")
            groups.setdefault(key, []).append(it)

    n = max(1, min(int(body.n), 200))
    total_avail = len(all_items)
    sorted_groups = sorted(groups.items(), key=lambda kv: -len(kv[1]))
    per_group: list[tuple] = []
    rolling = 0
    for key, members in sorted_groups:
        share = max(1, round(n * len(members) / total_avail))
        share = min(share, len(members))
        per_group.append((key, members, share))
        rolling += share

    while rolling > n:
        per_group.sort(key=lambda kv: kv[2], reverse=True)
        per_group[0] = (per_group[0][0], per_group[0][1], per_group[0][2] - 1)
        rolling -= 1
    while rolling < n:
        topped = False
        for i, (key, members, share) in enumerate(per_group):
            if share < len(members):
                per_group[i] = (key, members, share + 1)
                rolling += 1
                topped = True
                if rolling >= n:
                    break
        if not topped:
            break

    sampled: list[dict] = []
    for key, members, share in per_group:
        if share <= 0:
            continue
        sampled.extend(random.sample(members, share))

    return {"items": sampled, "total": len(sampled), "groups_covered": len(per_group)}


class TodoCatalogueRequest(BaseModel):
    urls: list[str]
    concurrency: int = 10
    # "llm" (default) → extract_beta; "deterministic" → extract_deterministic.
    engine: str = "llm"


# Process-wide cap. Even if multiple batches are queued simultaneously, no more than
# this many extractions are in flight at once across the whole backend.
#
# Two pools, picked by engine:
#   * LLM extractions are network/token-bound (OpenAI) — keep this modest.
#   * Deterministic extractions are CPU-bound BeautifulSoup parses offloaded to a
#     worker-thread pool (see extract_deterministic's asyncio.to_thread wrapper),
#     so a higher cap actually parallelises across the box's cores.
# Process-wide caps for the legacy direct fan-out path (_run_batch_extraction).
# Kept in line with the dispatcher's per-engine concurrency so neither path can
# outrun the small background DB pool. See settings.catalogue_*_concurrency.
_BATCH_SEMAPHORE = asyncio.Semaphore(max(1, settings.catalogue_llm_concurrency or 4))
_DET_BATCH_SEMAPHORE = asyncio.Semaphore(max(1, settings.catalogue_det_concurrency or 6))


def _batch_semaphore_for(engine: str) -> asyncio.Semaphore:
    return _DET_BATCH_SEMAPHORE if engine == "deterministic" else _BATCH_SEMAPHORE


async def _run_batch_extraction(
    jobs: list[dict[str, Any]], per_batch_concurrency: int, engine: str = "llm",
    force_live: bool = False,
) -> None:
    """Run a batch of extractions concurrently with bounded parallelism.

    - per_batch_concurrency: how many of THIS batch run in parallel
    - process-wide cap (engine-specific) so concurrent batches don't dogpile
    - engine: "llm" | "deterministic", forwarded to each extraction
    - force_live: skip S3 archive and fetch live HTML (ScrapingBee)
    """
    inner_sem = asyncio.Semaphore(max(1, per_batch_concurrency))
    proc_sem = _batch_semaphore_for(engine)

    async def _one(job: dict[str, Any]) -> None:
        async with proc_sem:
            async with inner_sem:
                try:
                    url = job["url"]
                    page_type, vertical = _lookup_path_for_url(url)
                    await _run_extraction_background(
                        job["id"], url, None, page_type, vertical, force_live, engine,
                    )
                except Exception as e:  # noqa: BLE001
                    # Persist the failure so the run row doesn't stay 'pending' forever.
                    try:
                        with get_bg_session() as s:
                            r = s.get(ContentBetaRun, job["id"])
                            if r is not None:
                                d = dict(r.debug or {})
                                d["status"] = "failed"
                                d["error"] = f"batch task crashed: {str(e)[:200]}"
                                d["finished_at"] = datetime.utcnow().isoformat()
                                r.debug = d
                                s.commit()
                    except Exception:
                        pass

    await asyncio.gather(*(_one(j) for j in jobs), return_exceptions=True)


def _catalogue_concurrency(engine: str) -> int:
    if engine == "deterministic":
        n = settings.catalogue_det_concurrency
        if n and n > 0:
            return n
        return max(2, (os.cpu_count() or 4) - 1)
    n = settings.catalogue_llm_concurrency
    return n if n and n > 0 else 8


def _status_json_path(dialect: str) -> str:
    if dialect == "mysql":
        return "JSON_UNQUOTE(JSON_EXTRACT(content_beta_runs.debug, '$.status'))"
    return "json_extract(content_beta_runs.debug, '$.status')"


# Tag for workspace / To-Do batch enqueues (distinct from single-run /runs/extract).
_WORKSPACE_SOURCE = "workspace"


def _schedule_catalogue_batch(
    engine: str,
    jobs: list[dict[str, Any]],
    *,
    force_live: bool = False,
) -> None:
    """Fire-and-forget batch extraction for an explicit UI enqueue only."""
    if not jobs:
        return
    concurrency = _catalogue_concurrency(engine)
    asyncio.create_task(
        _run_batch_extraction(
            jobs, concurrency, engine=engine, force_live=force_live,
        )
    )
    logger.info(
        "[catalogue] scheduled batch engine={} jobs={} concurrency={} force_live={}",
        engine, len(jobs), concurrency, force_live,
    )


# Process-wide cap on how many validations run at once. Each validation is now a
# single vision-LLM call (the HTML checker is disabled — see dual_validate.py),
# so this bounds the burst when a whole section is validated in one click.
_VALIDATION_SEMAPHORE = asyncio.Semaphore(20)


async def _run_batch_validation(jobs: list[dict[str, Any]]) -> None:
    """Run a batch of dual (vision-only) validations concurrently, capped at 20.

    Each job: {"run_id", "model", "page_type", "vertical"}. Scheduled as ONE
    background task that fans out with asyncio.gather rather than N sequential
    add_task() calls (which FastAPI runs one-at-a-time). _run_dual_validation_background
    writes its own failed-result on error; the outer guard only catches crashes
    outside it so a run never stays stuck on "queued".
    """
    async def _one(job: dict[str, Any]) -> None:
        async with _VALIDATION_SEMAPHORE:
            try:
                await _run_dual_validation_background(
                    job["run_id"], job.get("model"),
                    job.get("page_type"), job.get("vertical"),
                )
            except Exception as e:  # noqa: BLE001
                try:
                    with get_session() as s:
                        r = s.get(ContentBetaRun, job["run_id"])
                        if r is not None:
                            r.validation = {
                                "status": "failed", "mode": "dual",
                                "error": f"batch task crashed: {str(e)[:200]}",
                            }
                            s.commit()
                except Exception:
                    pass

    await asyncio.gather(*(_one(j) for j in jobs), return_exceptions=True)


def _already_queued_urls(session, engine: str, urls: list[str]) -> set[str]:
    """Return URLs that already have a pending/running run for ``engine``."""
    if not urls:
        return set()
    dialect = session.bind.dialect.name
    st = _status_json_path(dialect)
    found: set[str] = set()
    for i in range(0, len(urls), 500):
        chunk = urls[i : i + 500]
        sel = text(
            f"SELECT DISTINCT url FROM content_beta_runs "
            f"WHERE engine = :e AND {st} IN ('pending', 'running') AND url IN :urls"
        ).bindparams(sa.bindparam("urls", expanding=True))
        rows = session.execute(sel, {"e": engine, "urls": chunk}).all()
        found.update(r.url for r in rows)
    return found


def _pending_catalogue_jobs(engine: str, urls: list[str]) -> list[dict[str, Any]]:
    """Latest pending/running run id per URL (for re-scheduling stuck batches)."""
    urls = [u.strip() for u in (urls or []) if u and u.strip()]
    if not urls:
        return []
    out: list[dict[str, Any]] = []
    with get_session() as session:
        dialect = session.bind.dialect.name
        st = _status_json_path(dialect)
        for i in range(0, len(urls), 500):
            chunk = urls[i : i + 500]
            # One row per URL: highest id among pending/running.
            sel = text(
                f"""
                SELECT r.url, r.id FROM content_beta_runs r
                INNER JOIN (
                    SELECT url, MAX(id) AS max_id FROM content_beta_runs
                    WHERE engine = :e
                      AND {st} IN ('pending', 'running')
                      AND url IN :urls
                    GROUP BY url
                ) t ON r.id = t.max_id
                """
            ).bindparams(sa.bindparam("urls", expanding=True))
            for row in session.execute(sel, {"e": engine, "urls": chunk}).all():
                out.append({"id": int(row.id), "url": row.url})
    return out


def _enqueue_catalogue_runs(engine: str, urls: list[str]) -> dict[str, Any]:
    """Insert pending ContentBetaRun rows for workspace / To-Do catalogue clicks.

    Returns created job ids; callers schedule ``_schedule_catalogue_batch`` to
    process only this batch (never auto-drains on API startup).
    """
    urls = [u.strip() for u in (urls or []) if u and u.strip()]
    # De-dup within the request itself.
    urls = list(dict.fromkeys(urls))
    if not urls:
        return {
            "queued": 0,
            "runs": [],
            "runs_to_schedule": [],
            "engine": engine,
            "skipped_excluded": 0,
            "skipped_in_flight": 0,
        }

    from app.services.exclusions import excluded_urls as _excluded_urls
    with get_session() as session:
        blocked = _excluded_urls(session)
        skipped_excluded = sum(1 for u in urls if u in blocked)
        urls = [u for u in urls if u not in blocked]

        already = _already_queued_urls(session, engine, urls)
        skipped_in_flight = len(already)
        to_create = [u for u in urls if u not in already]

        if not to_create:
            pending = _pending_catalogue_jobs(engine, list(already))
            return {
                "queued": 0,
                "runs": [],
                "runs_to_schedule": pending,
                "engine": engine,
                "skipped_excluded": skipped_excluded,
                "skipped_in_flight": skipped_in_flight,
            }

        queued_at = datetime.utcnow().isoformat()
        batch_token = uuid.uuid4().hex
        model_name = "deterministic-v1" if engine == "deterministic" else settings.openai_model
        now = datetime.utcnow()
        payload = [
            {
                "url": url,
                "run_at": now,
                "engine": engine,
                "model_name": model_name,
                "contexts_sent": 0,
                "cards_returned": 0,
                "cards": [],
                "debug": {
                    "status": "pending",
                    "engine": engine,
                    "queued_at": queued_at,
                    "source": _WORKSPACE_SOURCE,
                    "batch_token": batch_token,
                },
            }
            for url in to_create
        ]
        # One batched INSERT (pymysql collapses an executemany INSERT into a
        # single multi-row statement) instead of the ORM's per-row INSERT.
        # MySQL has no RETURNING, so ORM add_all/flush round-trips once PER ROW
        # to read each autoincrement id (~350ms each over the VPN -> ~50s for a
        # few hundred URLs). We tag the batch with a token and re-select the ids
        # in a single follow-up query.
        session.execute(sa.insert(ContentBetaRun), payload)
        session.commit()
        dialect = session.bind.dialect.name
        tok = (
            "JSON_UNQUOTE(JSON_EXTRACT(content_beta_runs.debug, '$.batch_token'))"
            if dialect == "mysql"
            else "json_extract(content_beta_runs.debug, '$.batch_token')"
        )
        sel = text(f"SELECT id, url FROM content_beta_runs WHERE {tok} = :tok")
        created = [
            {"id": r.id, "url": r.url}
            for r in session.execute(sel, {"tok": batch_token}).all()
        ]

    pending_already = _pending_catalogue_jobs(engine, list(already)) if already else []
    by_id: dict[int, dict[str, Any]] = {}
    for job in [*created, *pending_already]:
        by_id[int(job["id"])] = {"id": int(job["id"]), "url": job["url"]}
    runs_to_schedule = list(by_id.values())

    return {
        "queued": len(created),
        "runs": created,
        "runs_to_schedule": runs_to_schedule,
        "engine": engine,
        "skipped_excluded": skipped_excluded,
        "skipped_in_flight": skipped_in_flight,
    }


@router.post("/todo/catalogue")
async def todo_catalogue(body: TodoCatalogueRequest):
    """Enqueue extraction for selected URLs and run this batch in-process."""
    engine = "deterministic" if (body.engine or "llm").lower() == "deterministic" else "llm"
    result = _enqueue_catalogue_runs(engine, body.urls or [])
    _schedule_catalogue_batch(
        engine, result.get("runs_to_schedule") or result.get("runs") or [],
    )
    return result


class QueueCrawlerRecatalogueRequest(BaseModel):
    """Queue URLs for the next daily-tasks C1 drain (no immediate extraction)."""

    urls: list[str]
    dry_run: bool = False


def _enqueue_crawler_pending_runs(urls: list[str]) -> dict[str, Any]:
    """Insert pending deterministic runs tagged source=crawler (A3 / C1 path).

    Does **not** schedule in-process extraction — daily-tasks Phase C1 collects
    ``debug.source == 'crawler'`` pending rows and drains them.
    """
    urls = [u.strip() for u in (urls or []) if u and u.strip()]
    urls = list(dict.fromkeys(urls))
    if not urls:
        return {
            "queued": 0,
            "runs": [],
            "engine": "deterministic",
            "skipped_excluded": 0,
            "skipped_in_flight": 0,
        }

    from app.services.exclusions import excluded_urls as _excluded_urls

    engine = "deterministic"
    with get_session() as session:
        blocked = _excluded_urls(session)
        skipped_excluded = sum(1 for u in urls if u in blocked)
        urls = [u for u in urls if u not in blocked]

        already = _already_queued_urls(session, engine, urls)
        skipped_in_flight = len(already)
        urls = [u for u in urls if u not in already]

        if not urls:
            return {
                "queued": 0,
                "runs": [],
                "engine": engine,
                "skipped_excluded": skipped_excluded,
                "skipped_in_flight": skipped_in_flight,
            }

        queued_at = datetime.utcnow().isoformat()
        batch_token = uuid.uuid4().hex
        now = datetime.utcnow()
        payload = [
            {
                "url": url,
                "run_at": now,
                "engine": engine,
                "model_name": "deterministic-v1",
                "contexts_sent": 0,
                "cards_returned": 0,
                "cards": [],
                "debug": {
                    "status": "pending",
                    "engine": engine,
                    "queued_at": queued_at,
                    "source": "crawler",
                    "batch_token": batch_token,
                    "catchup": "api_queue_crawler_recatalogue",
                },
            }
            for url in urls
        ]
        session.execute(sa.insert(ContentBetaRun), payload)
        session.commit()
        dialect = session.bind.dialect.name
        tok = (
            "JSON_UNQUOTE(JSON_EXTRACT(content_beta_runs.debug, '$.batch_token'))"
            if dialect == "mysql"
            else "json_extract(content_beta_runs.debug, '$.batch_token')"
        )
        created = [
            {"id": r.id, "url": r.url}
            for r in session.execute(
                text(f"SELECT id, url FROM content_beta_runs WHERE {tok} = :tok"),
                {"tok": batch_token},
            ).all()
        ]

    return {
        "queued": len(created),
        "runs": created,
        "engine": engine,
        "skipped_excluded": skipped_excluded,
        "skipped_in_flight": skipped_in_flight,
    }


@router.post("/admin/import-indexability")
async def import_content_indexability(
    file: UploadFile = File(
        ...,
        description="Excel (.xlsx) or CSV with URL + 0/1 indexability columns.",
    ),
    apply: bool = Query(
        False,
        description="If false (default), dry-run match counts only. If true, write content_pages.",
    ),
    user_info: dict = Depends(extract_user_info),
):
    """One-time (or ad-hoc) fill of ``content_pages.is_indexable`` from a spreadsheet.

    Expected columns (flexible names): URL + is_indexable / indexable / 0|1.
    Matching uses normalize_url against content_pages.url and canonical_url.
    """
    if not user_info.get("is_admin"):
        raise HTTPException(status_code=403, detail="Admin access required")
    if not file or not file.filename:
        raise HTTPException(status_code=400, detail="Excel/CSV file is required")

    from app.services.content_indexability import apply_indexability_file

    raw = await file.read()
    if not raw:
        raise HTTPException(status_code=400, detail="Uploaded file is empty")

    suffix = Path(file.filename).suffix.lower() or ".xlsx"
    backend_root = Path(__file__).resolve().parents[2]
    uploads_dir = backend_root / "data" / "uploads"
    uploads_dir.mkdir(parents=True, exist_ok=True)
    ts = datetime.utcnow().strftime("%Y%m%d-%H%M%S")
    dest = uploads_dir / f"indexability_import_{ts}{suffix}"
    dest.write_bytes(raw)

    try:
        result = await asyncio.to_thread(
            apply_indexability_file,
            dest,
            dry_run=not apply,
            source="import",
        )
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e)) from e
    except Exception as e:  # noqa: BLE001
        logger.exception("import-indexability failed")
        raise HTTPException(status_code=500, detail=str(e)) from e

    result["file"] = dest.name
    result["apply"] = apply
    return result


@router.post("/admin/queue-crawler-recatalogue")
def queue_crawler_recatalogue(body: QueueCrawlerRecatalogueRequest):
    """Queue Content URLs for the **next daily-tasks C1** run.

    Inserts pending ``content_beta_runs`` with ``engine=deterministic`` and
    ``debug.source=crawler`` — the same shape A3 uses. Does **not** start
    extraction in this request (unlike ``POST /todo/catalogue``).

    Body: ``{"urls": ["https://...", ...], "dry_run": false}``
    """
    urls = [u.strip() for u in (body.urls or []) if u and str(u).strip()]
    urls = list(dict.fromkeys(urls))
    if body.dry_run:
        return {
            "dry_run": True,
            "would_queue": len(urls),
            "sample": urls[:20],
            "note": "Pass dry_run=false to insert pending source=crawler runs for C1.",
        }
    result = _enqueue_crawler_pending_runs(urls)
    return {
        "dry_run": False,
        "queued_for_daily_c1": True,
        **result,
        "note": (
            "Pending source=crawler runs inserted. Next daily-tasks C1 will "
            "drain them (capped by CONTENT_CATALOGUE_MAX_URLS)."
        ),
    }


class MarkUpdatedUncataloguedRequest(BaseModel):
    """Last-N-days crawler/PH updates → catalogued=0 for C1 catch-up."""

    days: int = 14
    apply: bool = False
    enqueue_crawler: bool = False
    sample_limit: int = 30


@router.post("/admin/mark-updated-uncatalogued")
def mark_updated_uncatalogued(body: MarkUpdatedUncataloguedRequest = MarkUpdatedUncataloguedRequest()):
    """Identify pages updated in the last N days and set ``catalogued=0``.

    Same crawler + Partner Hubs window as daily A3 / the catch-up script.
    Skips excluded URLs and pages already fresh (catalogued=1 with a complete
    run on/after lastModified). Does **not** start extraction in-process.

    Body: ``{"days": 14, "apply": false, "enqueue_crawler": false}``

    Set ``enqueue_crawler=true`` to also insert pending ``source=crawler`` runs
    (C1 refresh priority). Crawler fetch can take several minutes for days=14.
    """
    from app.services.content_updated_recatalogue import run_mark_updated_uncatalogued

    return run_mark_updated_uncatalogued(
        days=int(body.days or 14),
        apply=bool(body.apply),
        enqueue_crawler=bool(body.enqueue_crawler),
        sample_limit=int(body.sample_limit or 30),
    )


class AuditUrlListRequest(BaseModel):
    """External URL list (e.g. JO CCAT export) → catalogue / exclusion breakdown."""

    urls: list[str] = []
    region: str = "all"
    sample_limit: int = 30
    include_urls: bool = False
    max_urls: int = 5000


@router.post("/admin/audit-url-list")
def audit_url_list_endpoint(body: AuditUrlListRequest = AuditUrlListRequest()):
    """Compare an uploaded URL list to this DB's Content Catalogue.

    Use for JO / crawl exports: paste ``{urls:[...]}`` (status=200 pages) and
    see how many are already in the UI catalogue vs excluded vs missing.

    - ``region``: ``all`` | ``us`` | ``uk`` | ``ca`` | ``au`` (UI default is US)
    - ``include_urls=true``: attach capped URL lists for each gap bucket
    """
    from app.services.content_audit_url_list import audit_url_list

    if not body.urls:
        raise HTTPException(status_code=400, detail="urls list is empty")
    return audit_url_list(
        list(body.urls),
        region=str(body.region or "all"),
        sample_limit=int(body.sample_limit or 30),
        include_urls=bool(body.include_urls),
        max_urls=int(body.max_urls or 5000),
    )


class RetireCheckBRequest(BaseModel):
    """One-shot: set existing ``?check=b`` rows to status 410 (Gone)."""

    apply: bool = False
    sample_limit: int = 20


@router.post("/admin/retire-check-b")
def retire_check_b(body: RetireCheckBRequest = RetireCheckBRequest()):
    """Mark existing ``?check=b`` SEM + content inventory rows as dead (410).

    Does **not** change how brand-new ``check=b`` inserts are handled. After
    apply, dead status hides them from Content Catalogue (auto-exclude), SEM
    list/export, A3 update fan-out, BQ session sync, check=b session copy, and
    low-sessions page_status updates.
    """
    from app.services.retire_check_b import run_retire_check_b

    return run_retire_check_b(apply=bool(body.apply), sample_limit=int(body.sample_limit or 20))


class RetireSemDirectAddNonLRequest(BaseModel):
    """One-shot: non-``/l/`` SEM direct-adds → status 410 (Gone)."""

    apply: bool = False
    sample_limit: int = 20


@router.post("/admin/retire-sem-direct-add-non-l")
def retire_sem_direct_add_non_l(
    body: RetireSemDirectAddNonLRequest = RetireSemDirectAddNonLRequest(),
):
    """Mark SEM direct-add rows without ``/l/`` as dead (410).

    Direct-add = ``pages_sem_inventory.airtable_id IS NULL`` (UI Source →
    Direct add). Only listicle ``/l/`` URLs belong there; this retires the rest
    the same way as ``retire-check-b`` (status 410 → auto-skip SEM list/export,
    A3 recatalogue, B1 uncatalogued drain).

    Content Catalogue is **not** touched. Airtable-linked SEM rows and ``/l/``
    direct-adds are unchanged.
    """
    from app.services.retire_sem_direct_add_non_l import run_retire_sem_direct_add_non_l

    return run_retire_sem_direct_add_non_l(
        apply=bool(body.apply), sample_limit=int(body.sample_limit or 20),
    )


class RetireSemUrlDuplicatesRequest(BaseModel):
    """One-shot: same URL under multiple page_ids → keep one, 410 the rest."""

    apply: bool = False
    sample_limit: int = 20
    # When true, only consider airtable_id IS NULL identities (Direct add filter).
    direct_add_only: bool = False


@router.post("/admin/retire-sem-url-duplicates")
def retire_sem_url_duplicates(
    body: RetireSemUrlDuplicatesRequest = RetireSemUrlDuplicatesRequest(),
):
    """Collapse duplicate SEM identities that share one canonical URL.

    The SEM list shows one row per ``page_id``. Direct-add / Ads inserts that
    minted a new ``unified_…`` for an URL that already had another page_id
    (e.g. trailing-slash variants) show as repeats in the UI — like
    ``/health/l/walk-in-tubs-box`` seven times.

    Keeps one page_id per URL (prefer Airtable-linked, then ``/l/``, then
    highest id); sets ``status_code=410`` on live rows of the other page_ids.
    """
    from app.services.retire_sem_url_duplicates import run_retire_sem_url_duplicates

    return run_retire_sem_url_duplicates(
        apply=bool(body.apply),
        sample_limit=int(body.sample_limit or 20),
        direct_add_only=bool(body.direct_add_only),
    )


class MarkUrlsForRecatalogueRequest(BaseModel):
    """Explicit URL list → catalogued=0 (+ optional enqueue / SEM refresh)."""

    urls: list[str] = []
    apply: bool = False
    enqueue_crawler: bool = True
    run_now: bool = False
    # Default true: missing content URLs become searchable direct-adds (airtable_id NULL).
    insert_missing_pages: bool = True
    skip_excluded: bool = True
    # JO said 200 but our DB still has dead/redirect status — clear status then catalogue.
    revive_dead_status: bool = False
    sem_refresh_urls: list[str] = []
    sample_limit: int = 30


@router.post("/admin/mark-urls-for-recatalogue")
async def mark_urls_for_recatalogue(
    background_tasks: BackgroundTasks,
    body: MarkUrlsForRecatalogueRequest = MarkUrlsForRecatalogueRequest(),
):
    """Mark an explicit URL list for Content Catalogue recatalogue (prod-safe).

    Use when you already have the missing-URL list (e.g. outside exclusion
    rules from staging compare). Does **not** need staging DB access.

    - ``apply=false`` (default): counts only (sync response).
    - ``apply=true``: accepted immediately; revive/mark/enqueue run in a
      background task so ALB's ~60s idle timeout is not hit. Extraction is
      scheduled on the event loop after DB work (``run_now``), not awaited.
    - ``insert_missing_pages=true`` (default): insert missing ``content_pages``
      as direct-adds (``airtable_id`` NULL, ``catalogued=0``).
    - ``enqueue_crawler=true``: pending ``source=crawler`` runs for daily C1.
    - ``run_now=true``: enqueue + schedule in-process det extraction.
    - ``skip_excluded=true`` (default): drop calculators / methodology / manual.
    - ``revive_dead_status=true``: status-only exclusions cleared to 200;
      mark/enqueue scoped to revived no-cards + other no-cards gap URLs.
    - ``sem_refresh_urls``: SEM inventory refresh / direct-add for B1.
    """
    from app.services.content_mark_urls_recatalogue import run_mark_urls_for_recatalogue

    urls = list(body.urls or [])
    sem_urls = list(body.sem_refresh_urls or [])

    def _crawler_enqueue(u: list[str]) -> dict[str, Any]:
        return _enqueue_crawler_pending_runs(u)

    def _live_enqueue(u: list[str]) -> dict[str, Any]:
        return _enqueue_catalogue_runs("deterministic", u)

    # Dry-run stays synchronous (no schedule / no ALB risk for counts).
    if not body.apply:
        return await asyncio.to_thread(
            run_mark_urls_for_recatalogue,
            urls=urls,
            apply=False,
            enqueue_crawler=False,
            run_now=False,
            insert_missing_pages=bool(body.insert_missing_pages),
            skip_excluded=bool(body.skip_excluded),
            revive_dead_status=bool(body.revive_dead_status),
            sem_refresh_urls=sem_urls,
            sample_limit=int(body.sample_limit or 30),
            enqueue_fn=None,
            schedule_fn=None,
        )

    run_now = bool(body.run_now)
    enqueue_crawler = bool(body.enqueue_crawler) and not run_now

    async def _apply_bg() -> None:
        try:
            result = await asyncio.to_thread(
                run_mark_urls_for_recatalogue,
                urls=urls,
                apply=True,
                enqueue_crawler=enqueue_crawler,
                run_now=run_now,
                insert_missing_pages=bool(body.insert_missing_pages),
                skip_excluded=bool(body.skip_excluded),
                revive_dead_status=bool(body.revive_dead_status),
                sem_refresh_urls=sem_urls,
                sample_limit=int(body.sample_limit or 30),
                enqueue_fn=(
                    _live_enqueue if run_now else _crawler_enqueue
                )
                if (run_now or enqueue_crawler)
                else None,
                # Never asyncio.create_task inside to_thread (no running loop).
                schedule_fn=None,
            )
            queue = result.get("queue") or {}
            jobs = queue.get("runs_to_schedule") or queue.get("runs") or []
            # Also schedule any pending runs left over from a prior failed apply.
            if run_now and not jobs:
                jobs = _pending_catalogue_jobs(
                    "deterministic", list(result.get("enqueue_urls") or []),
                )
            if run_now and jobs:
                _schedule_catalogue_batch("deterministic", jobs, force_live=False)
                logger.info(
                    "[mark-urls] scheduled {} run(s) after apply | {}",
                    len(jobs),
                    result.get("message"),
                )
            else:
                logger.info("[mark-urls] apply finished | {}", result.get("message"))
        except Exception:
            logger.exception("[mark-urls] background apply failed")

    background_tasks.add_task(_apply_bg)

    return {
        "accepted": True,
        "apply": True,
        "enqueue_crawler": enqueue_crawler,
        "run_now": run_now,
        "insert_missing_pages": bool(body.insert_missing_pages),
        "skip_excluded": bool(body.skip_excluded),
        "revive_dead_status": bool(body.revive_dead_status),
        "input_urls": len(urls),
        "message": (
            "Apply accepted and running in the background (revive/mark/enqueue). "
            "With run_now, extraction is scheduled after DB work — do not wait "
            "on this response for completion. Re-dry-run to confirm the 51 gap."
        ),
    }


class BackfillCataloguedRequest(BaseModel):
    """C1 backlog hygiene: mark has-data + excluded done; leave true no-data at 0."""

    apply: bool = False
    cancel_active: bool = True


@router.post("/admin/backfill-catalogued-from-runs")
def backfill_catalogued_from_runs(body: BackfillCataloguedRequest = BackfillCataloguedRequest()):
    """Hygiene for ``content_pages.catalogued`` (staging-style, selective).

    Ignores pending/queued/running as data. Sets:

    - ``catalogued=1`` when excluded, or finished run / legacy extract exists
    - ``catalogued=2`` when latest finished run failed
    - leaves ``catalogued=0`` only for true no-data (not excluded)

    On ``apply=true``, also cancels pending/running/queued deterministic runs
    unless ``cancel_active=false``.

    Body: ``{"apply": false, "cancel_active": true}``
    """
    from app.services.content_catalogued_backfill import run_backfill_catalogued_from_runs

    return run_backfill_catalogued_from_runs(
        apply=bool(body.apply),
        cancel_active=bool(body.cancel_active),
    )


@router.get("/admin/catalogue-gaps")
def catalogue_gaps(
    sample_limit: int = Query(50, ge=0, le=500),
    include_urls: bool = Query(False),
    max_urls: int = Query(5000, ge=1, le=20000),
):
    """Inventory audit: no catalogue data / exclusion rules / excluded / non-200.

    Buckets:

    - **no_catalogue_data** — in ``content_pages``, not excluded, and no finished
      ``content_beta_runs`` / legacy extract (true never-catalogued backlog).
    - **exclusion_rules** — same list as Inventory → Exclusion rules UI
      (e.g. ``/advisory-board/``, ``calculator``, ``methodology``), with
      per-rule ``matches`` + URL sample/list.
    - **excluded** — all excluded (manual + auto status + rules).
    - **non_200** — ``status_code`` set and not 200.

    Default: counts + samples only. ``include_urls=true`` adds capped URL lists.
    """
    from app.services.content_catalogue_gaps import run_catalogue_gaps

    return run_catalogue_gaps(
        sample_limit=sample_limit,
        include_urls=include_urls,
        max_urls=max_urls,
    )


@router.get("/admin/catalogued-1-no-data")
def catalogued_1_no_data(
    sample_limit: int = Query(50, ge=0, le=500),
    include_urls: bool = Query(False),
    max_urls: int = Query(5000, ge=1, le=20000),
    skip_excluded: bool = Query(True),
):
    """Pages with ``catalogued=1`` but no deterministic cards (Content Catalogue gap).

    Matches never-tried det runs or latest finished det = ``no_data`` / 0 cards.
    Default ``skip_excluded=true`` omits calculators / dead / manual blocks.
    """
    from app.services.content_catalogued_1_no_data import run_catalogued_1_no_data

    return run_catalogued_1_no_data(
        sample_limit=sample_limit,
        include_urls=include_urls,
        max_urls=max_urls,
        skip_excluded=skip_excluded,
    )


class RecatalogueCatalogued1NoDataRequest(BaseModel):
    """Re-queue catalogued=1 / no-cards pages for deterministic extraction."""

    apply: bool = False
    run_now: bool = True
    force_live: bool = False
    skip_excluded: bool = True
    max_urls: int = 500
    sample_limit: int = 30


@router.post("/admin/recatalogue-catalogued-1-no-data")
async def recatalogue_catalogued_1_no_data(
    body: RecatalogueCatalogued1NoDataRequest = RecatalogueCatalogued1NoDataRequest(),
):
    """Re-catalogue ``catalogued=1`` pages that have no det cards.

    - ``apply=false`` (default): dry-run counts + sample URLs only.
    - ``apply=true`` + ``run_now=true`` (default): enqueue pending runs and
      schedule ``_run_batch_extraction`` **in this backend process** (same as
      ``POST /todo/catalogue``).
    - ``apply=true`` + ``run_now=false``: enqueue ``source=crawler`` pending
      runs for the **next daily-tasks C1** only (no immediate extraction).

    ``force_live=true`` skips S3 archive HTML (only when ``run_now=true``).
    Cap with ``max_urls`` (default 500). Excluded pages skipped by default.
    """
    from app.services.content_catalogued_1_no_data import list_catalogued_1_no_data_urls

    max_urls = max(1, min(int(body.max_urls or 500), 5000))
    sample_limit = max(0, min(int(body.sample_limit or 30), 200))
    urls = list_catalogued_1_no_data_urls(
        skip_excluded=bool(body.skip_excluded),
        max_urls=max_urls,
    )
    preview = {
        "apply": bool(body.apply),
        "run_now": bool(body.run_now),
        "force_live": bool(body.force_live),
        "skip_excluded": bool(body.skip_excluded),
        "max_urls": max_urls,
        "matched": len(urls),
        "sample": urls[:sample_limit],
    }
    if not body.apply:
        return {
            **preview,
            "queued": 0,
            "message": (
                "Dry-run only. Pass apply=true to enqueue. "
                "run_now=true schedules extraction in this backend; "
                "run_now=false leaves them for daily C1."
            ),
        }

    if body.run_now:
        result = _enqueue_catalogue_runs("deterministic", urls)
        _schedule_catalogue_batch(
            "deterministic",
            result.get("runs") or [],
            force_live=bool(body.force_live),
        )
        return {
            **preview,
            **result,
            "scheduled_in_backend": True,
            "message": (
                f"Queued {result.get('queued', 0)} run(s) and scheduled "
                "in-process deterministic extraction "
                f"(force_live={bool(body.force_live)})."
            ),
        }

    result = _enqueue_crawler_pending_runs(urls)
    return {
        **preview,
        **result,
        "scheduled_in_backend": False,
        "queued_for_daily_c1": True,
        "message": (
            f"Queued {result.get('queued', 0)} source=crawler pending run(s) "
            "for the next daily-tasks C1."
        ),
    }
