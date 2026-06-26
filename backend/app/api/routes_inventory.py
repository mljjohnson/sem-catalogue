"""URL inventory + pruning API.

Backs the standalone ``/content/workspace/inventory`` page where a human reviews the
full URL inventory (sourced from Airtable into ``content_pages``) and prunes it:
block URLs we don't want to catalogue (e.g. calculator pages, dead redirects),
either one-by-one or by a reusable rule over a whole bucket.

Excluded pages then disappear from the workspace section views and are skipped by
cataloguing + auto-heal (see app/services/exclusions.py for the shared predicate).

Endpoints (mounted bare and under /sem-api):
  * GET    /inventory-api/overview   -> counts by page_type / status_code / vertical
  * GET    /inventory-api/pages      -> filterable, paginated page list
  * POST   /inventory-api/block      -> set excluded flag on URLs/page_ids
  * POST   /inventory-api/unblock    -> clear excluded flag
  * GET    /inventory-api/rules      -> list exclusion rules
  * POST   /inventory-api/rules      -> create a rule
  * DELETE /inventory-api/rules/{id} -> delete a rule
"""
from __future__ import annotations

from datetime import datetime
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel
from sqlalchemy import func, or_, select

from app.api.routes_content_beta import _apply_region_filter_pages
from app.models.db import get_session
from app.models.tables import ContentExclusionRule, ContentPage
from app.services.exclusions import (
    RULE_FIELDS,
    _rule_clause,
    exclusion_meta,
    load_rules,
)

router = APIRouter(prefix="/inventory-api")


# ---------------------------------------------------------------------------
# Overview — how the inventory breaks down, so you know what to prune.
# ---------------------------------------------------------------------------
def _status_label(code: Optional[int]) -> str:
    if code is None:
        return "unknown"
    if code == 200:
        return "200 OK"
    if code in (301, 302, 303, 307, 308):
        return f"{code} Redirect"
    if code == 403:
        return "403 Forbidden"
    if code == 404:
        return "404 Not found"
    if 400 <= code < 600:
        return f"{code} Error"
    return str(code)


@router.get("/overview")
def overview(region: str = Query("us")) -> Dict[str, Any]:
    """Counts of pages by page_type, status_code and vertical, split by whether
    they're currently excluded — the headline for the pruning view."""
    with get_session() as session:
        rules = load_rules(session)
        q = _apply_region_filter_pages(select(ContentPage), region)
        pages = list(session.execute(q).scalars())

        def bucket(rows: List[ContentPage], key) -> List[Dict[str, Any]]:
            agg: Dict[str, Dict[str, int]] = {}
            for p in rows:
                k = key(p)
                a = agg.setdefault(k, {"total": 0, "excluded": 0})
                a["total"] += 1
                if exclusion_meta(p, rules)["excluded"]:
                    a["excluded"] += 1
            out = [
                {"value": k, "total": v["total"], "excluded": v["excluded"],
                 "active": v["total"] - v["excluded"]}
                for k, v in agg.items()
            ]
            out.sort(key=lambda x: (-x["total"], str(x["value"])))
            return out

        total = len(pages)
        excluded_total = sum(1 for p in pages if exclusion_meta(p, rules)["excluded"])
        return {
            "region": region,
            "totals": {"pages": total, "excluded": excluded_total, "active": total - excluded_total},
            "by_page_type": bucket(pages, lambda p: p.page_type or "—"),
            "by_status": bucket(pages, lambda p: _status_label(p.status_code)),
            "by_vertical": bucket(pages, lambda p: p.vertical or "—"),
            "n_rules": len(rules),
        }


# ---------------------------------------------------------------------------
# Pages — the filterable list the pruning table renders.
# ---------------------------------------------------------------------------
@router.get("/pages")
def pages(
    region: str = Query("us"),
    vertical: Optional[str] = Query(None),
    page_type: Optional[str] = Query(None),
    status_code: Optional[int] = Query(None),
    search: Optional[str] = Query(None),
    # excluded filter: "all" | "active" (not excluded) | "excluded"
    show: str = Query("active"),
    limit: int = Query(200, ge=1, le=2000),
    offset: int = Query(0, ge=0),
) -> Dict[str, Any]:
    with get_session() as session:
        rules = load_rules(session)
        q = _apply_region_filter_pages(select(ContentPage), region)
        if vertical is not None:
            q = q.where(ContentPage.vertical == vertical)
        if page_type is not None:
            q = q.where(ContentPage.page_type == page_type)
        if status_code is not None:
            q = q.where(ContentPage.status_code == status_code)
        if search:
            q = q.where(ContentPage.url.ilike(f"%{search.strip()}%"))
        q = q.order_by(ContentPage.url)
        rows = list(session.execute(q).scalars())

        items: List[Dict[str, Any]] = []
        for p in rows:
            meta = exclusion_meta(p, rules)
            if show == "active" and meta["excluded"]:
                continue
            if show == "excluded" and not meta["excluded"]:
                continue
            items.append({
                "page_id": p.page_id,
                "url": p.url,
                "vertical": p.vertical,
                "page_type": p.page_type,
                "primary_category": p.primary_category,
                "status_code": p.status_code,
                "status_label": _status_label(p.status_code),
                "page_status": p.page_status,
                "sessions": p.sessions,
                "excluded": meta["excluded"],
                "excluded_source": meta["source"],   # manual | rule | None
                "excluded_reason": meta["reason"],
            })

        total = len(items)
        page_items = items[offset:offset + limit]
        return {"total": total, "limit": limit, "offset": offset, "pages": page_items}


# ---------------------------------------------------------------------------
# Block / unblock — per-URL manual exclusion.
# ---------------------------------------------------------------------------
class BlockRequest(BaseModel):
    urls: Optional[List[str]] = None
    page_ids: Optional[List[str]] = None
    reason: Optional[str] = None


def _target_clause(req: BlockRequest):
    clauses = []
    if req.urls:
        clauses.append(ContentPage.url.in_(req.urls))
    if req.page_ids:
        clauses.append(ContentPage.page_id.in_(req.page_ids))
    if not clauses:
        return None
    return or_(*clauses)


@router.post("/block")
def block(req: BlockRequest) -> Dict[str, Any]:
    clause = _target_clause(req)
    if clause is None:
        raise HTTPException(status_code=400, detail="urls or page_ids required")
    now = datetime.utcnow()
    with get_session() as session:
        rows = list(session.execute(select(ContentPage).where(clause)).scalars())
        for p in rows:
            p.excluded = True
            p.excluded_reason = (req.reason or "manually blocked")[:255]
            p.excluded_at = now
        session.commit()
        return {"blocked": len(rows)}


@router.post("/unblock")
def unblock(req: BlockRequest) -> Dict[str, Any]:
    clause = _target_clause(req)
    if clause is None:
        raise HTTPException(status_code=400, detail="urls or page_ids required")
    with get_session() as session:
        rows = list(session.execute(select(ContentPage).where(clause)).scalars())
        for p in rows:
            p.excluded = False
            p.excluded_reason = None
            p.excluded_at = None
        session.commit()
        return {"unblocked": len(rows)}


# ---------------------------------------------------------------------------
# Rules — reusable whole-bucket exclusions.
# ---------------------------------------------------------------------------
class RuleRequest(BaseModel):
    field: str
    value: str
    reason: Optional[str] = None
    created_by: Optional[str] = None


def _rule_view(r: ContentExclusionRule, matched: Optional[int] = None) -> Dict[str, Any]:
    return {
        "id": r.id,
        "field": r.field,
        "value": r.value,
        "reason": r.reason,
        "created_at": r.created_at.isoformat() if r.created_at else None,
        "created_by": r.created_by,
        "matched_pages": matched,
    }


@router.get("/rules")
def list_rules() -> Dict[str, Any]:
    with get_session() as session:
        rules = load_rules(session)
        out = []
        for r in rules:
            # Count via the shared per-rule clause so the number always matches
            # the real exclusion behaviour (exact match, status int, url contains).
            clause = _rule_clause([r])
            if clause is None:
                cnt = 0
            else:
                cnt = session.execute(
                    select(func.count()).select_from(ContentPage).where(clause)
                ).scalar_one()
            out.append(_rule_view(r, matched=cnt))
        return {"rules": out}


@router.post("/rules")
def create_rule(req: RuleRequest) -> Dict[str, Any]:
    if req.field not in RULE_FIELDS:
        raise HTTPException(
            status_code=400,
            detail=f"field must be one of {', '.join(RULE_FIELDS)}",
        )
    if not req.value.strip():
        raise HTTPException(status_code=400, detail="value is required")
    with get_session() as session:
        # De-dupe: same field+value is a no-op.
        existing = session.execute(
            select(ContentExclusionRule)
            .where(ContentExclusionRule.field == req.field)
            .where(ContentExclusionRule.value == req.value)
        ).scalar_one_or_none()
        if existing is not None:
            return {"rule": _rule_view(existing), "created": False}
        rule = ContentExclusionRule(
            field=req.field, value=req.value.strip(),
            reason=req.reason, created_by=req.created_by,
        )
        session.add(rule)
        session.commit()
        session.refresh(rule)
        return {"rule": _rule_view(rule), "created": True}


@router.delete("/rules/{rule_id}")
def delete_rule(rule_id: int) -> Dict[str, Any]:
    with get_session() as session:
        rule = session.get(ContentExclusionRule, rule_id)
        if rule is None:
            raise HTTPException(status_code=404, detail="rule not found")
        session.delete(rule)
        session.commit()
        return {"deleted": rule_id}
