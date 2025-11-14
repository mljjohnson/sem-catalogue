from __future__ import annotations

from datetime import date
from typing import Any, Dict, List, Optional, Tuple

from sqlalchemy import and_, func, select, or_, not_
import sqlalchemy as sa
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.orm import Session

from app.models.tables import PageSEMInventory, PageAIExtract
from datetime import datetime


def upsert_page(
    session: Session,
    *,
    page_id: str,
    url: str,
    canonical_url: str,
    status_code: int,
    primary_category: Optional[str] = None,
    vertical: Optional[str] = None,
    template_type: Optional[str],
    has_coupons: bool,
    has_promotions: bool = False,
    brand_list: Optional[List[str]] = None,
    brand_positions: Optional[str] = None,
    product_list: Optional[List[str]] = None,
    product_positions: Optional[str] = None,
    # Airtable sync fields
    airtable_id: Optional[str] = None,
    channel: Optional[str] = None,
    team: Optional[str] = None,
    brand: Optional[str] = None,
    page_status: Optional[str] = None,
    # Cataloguing status
    catalogued: Optional[int] = None,
    # Specific record ID to update
    record_id: Optional[int] = None,
) -> None:
    today = date.today()
    brand_list = brand_list or []
    product_list = product_list or []
    # Build base values
    values = dict(
        page_id=page_id,
        url=url,
        canonical_url=canonical_url,
        status_code=status_code,
        primary_category=primary_category,
        vertical=vertical,
        template_type=template_type,
        has_coupons=has_coupons,
        has_promotions=has_promotions,
        brand_list=brand_list,
        brand_positions=brand_positions,
        product_list=product_list,
        product_positions=product_positions,
        first_seen=today,
        last_seen=today,
        # Airtable fields
        airtable_id=airtable_id,
        channel=channel,
        team=team,
        brand=brand,
        page_status=page_status,
        # Cataloguing status (auto-set based on status_code if not provided)
        catalogued=catalogued if catalogued is not None else (1 if status_code != 0 else 0),
    )
    update_cols = {
        "url": url,
        "canonical_url": canonical_url,
        "status_code": status_code,
        "primary_category": primary_category,
        "vertical": vertical,
        "template_type": template_type,
        "has_coupons": has_coupons,
        "has_promotions": has_promotions,
        "brand_list": brand_list,
        "brand_positions": brand_positions,
        "product_list": product_list,
        "product_positions": product_positions,
        "last_seen": today,
        # Airtable fields
        "airtable_id": airtable_id,
        "channel": channel,
        "team": team,
        "brand": brand,
        "page_status": page_status,
        # Cataloguing status (auto-set based on status_code if not provided)
        "catalogued": catalogued if catalogued is not None else (1 if status_code != 0 else 0),
    }
    # If we have a specific record_id, update that exact record
    if record_id:
        existing = session.execute(
            sa.select(PageSEMInventory).where(PageSEMInventory.id == record_id)
        ).scalars().first()
        
        if existing:
            # UPDATE the specific record
            for key, val in update_cols.items():
                setattr(existing, key, val)
        else:
            # Record not found - this shouldn't happen but insert anyway
            new_record = PageSEMInventory(**values)
            session.add(new_record)
    else:
        # No specific record_id - find the LATEST uncatalogued record for this page_id
        existing = session.execute(
            sa.select(PageSEMInventory)
            .where(PageSEMInventory.page_id == page_id)
            .where(PageSEMInventory.catalogued == 0)
            .order_by(PageSEMInventory.id.desc())
        ).scalars().first()
        
        if existing:
            # UPDATE the existing uncatalogued record
            for key, val in update_cols.items():
                setattr(existing, key, val)
        else:
            # No uncatalogued record found - check if ANY record exists for this page_id
            any_existing = session.execute(
                sa.select(PageSEMInventory)
                .where(PageSEMInventory.page_id == page_id)
                .order_by(PageSEMInventory.last_seen.desc())
            ).scalars().first()
            
            if any_existing:
                # Record exists but is already catalogued - INSERT new version
                new_record = PageSEMInventory(**values)
                session.add(new_record)
            else:
                # No record exists at all - INSERT new
                new_record = PageSEMInventory(**values)
                session.add(new_record)


def query_pages(
    session: Session,
    *,
    coupons: Optional[bool] = None,
    promotions: Optional[bool] = None,
    brands: Optional[List[str]] = None,
    products: Optional[List[str]] = None,
    primary_category: Optional[str] = None,
    vertical: Optional[str] = None,
    template_type: Optional[str] = None,
    status: Optional[int] = None,
    publisher: Optional[str] = None,
    search: Optional[str] = None,
    page_status: Optional[str] = None,
    page_groups: Optional[List[str]] = None,  # New: filter by page groups
    limit: int = 50,
    offset: int = 0,
    sort: Optional[str] = "page_id:asc",
) -> Tuple[List[Dict[str, Any]], int]:
    # IMPORTANT: Only get the latest catalogued version of each URL
    # AND only show URLs that exist in Airtable (airtable_id IS NOT NULL)
    # Using a subquery to get the max ID (most recent record) for each page_id
    latest_subq = (
        select(
            PageSEMInventory.page_id,
            func.max(PageSEMInventory.id).label('max_id')
        )
        .where(PageSEMInventory.catalogued == 1)
        .where(PageSEMInventory.airtable_id.isnot(None))
        .group_by(PageSEMInventory.page_id)
        .subquery()
    )
    
    q = select(PageSEMInventory).join(
        latest_subq,
        and_(
            PageSEMInventory.page_id == latest_subq.c.page_id,
            PageSEMInventory.id == latest_subq.c.max_id
        )
    )
    
    dialect = session.bind.dialect.name  # type: ignore[attr-defined]
    
    # Filter by page_status
    # If "all", don't filter by status at all
    # If None (not provided), default to Active only
    # Otherwise filter by the specified status
    if page_status == "all":
        # Show all pages regardless of status
        pass
    elif page_status == "Active":
        q = q.where(or_(PageSEMInventory.page_status.is_(None), PageSEMInventory.page_status == "Active"))
    elif page_status == "Paused":
        q = q.where(PageSEMInventory.page_status == "Paused")
    elif page_status is None:
        # Default: only show Active pages or pages without status
        q = q.where(or_(PageSEMInventory.page_status.is_(None), PageSEMInventory.page_status == "Active"))
    
    # Filter out excluded domains
    excluded_domains = ['usatoday.com', 'gorenewalbyandersen.com', 'carshieldplans.com']
    for domain in excluded_domains:
        q = q.where(~PageSEMInventory.url.like(f'%{domain}%'))

    if coupons is not None:
        q = q.where(PageSEMInventory.has_coupons == coupons)
    if promotions is not None:
        q = q.where(PageSEMInventory.has_promotions == promotions)
    if brands:
        if dialect == "sqlite":
            for b in brands:
                q = q.where(PageSEMInventory.brand_list.like(f'%"{b}"%'))  # type: ignore
        else:
            for b in brands:
                q = q.where(func.json_search(PageSEMInventory.brand_list, "one", b) != None)  # type: ignore
    if products:
        if dialect == "sqlite":
            for p in products:
                q = q.where(PageSEMInventory.product_list.like(f'%"{p}"%'))  # type: ignore
        else:
            for p in products:
                q = q.where(func.json_search(PageSEMInventory.product_list, "one", p) != None)  # type: ignore
    if primary_category:
        q = q.where(PageSEMInventory.primary_category == primary_category)
    if vertical:
        q = q.where(PageSEMInventory.vertical == vertical)
    if template_type:
        q = q.where(PageSEMInventory.template_type == template_type)
    if status is not None:
        q = q.where(PageSEMInventory.status_code == status)
    if publisher:
        # Publisher filter logic:
        # - "forbes.com" -> all forbes.com URLs (www.forbes.com, forbes.com, but NOT expertise/dollargeek)
        # - "forbeshealth.com" -> forbeshealth.com domain OR /health/ path
        # - "expertise.com" -> expertise.com domain
        # - "dollargeek.com" -> dollargeek.com domain
        if publisher == "forbes.com":
            # Match forbes.com but exclude expertise and dollargeek
            q = q.where(
                and_(
                    or_(
                        PageSEMInventory.url.like('%www.forbes.com%'),
                        PageSEMInventory.url.like('%forbes.com%')
                    ),
                    not_(PageSEMInventory.url.like('%expertise.com%')),
                    not_(PageSEMInventory.url.like('%dollargeek.com%'))
                )
            )
        elif publisher == "forbeshealth.com":
            # Match forbeshealth.com domain OR /health/ path
            q = q.where(
                or_(
                    PageSEMInventory.url.like('%forbeshealth.com%'),
                    PageSEMInventory.url.like('%/health/%')
                )
            )
        elif publisher == "expertise.com":
            q = q.where(PageSEMInventory.url.like('%expertise.com%'))
        elif publisher == "dollargeek.com":
            q = q.where(PageSEMInventory.url.like('%dollargeek.com%'))
        else:
            # Fallback for any other publisher value
            q = q.where(PageSEMInventory.url.like(f'%{publisher}%'))
    if search:
        # Build tolerant search variants to handle trailing slashes and protocol/host normalization
        s = (search or "").strip()
        variants = {s}
        if s.endswith("/"):
            variants.add(s.rstrip("/"))
        # Protocol-insensitive
        if s.startswith("https://"):
            variants.add("http://" + s[len("https://"):])
        if s.startswith("http://"):
            variants.add("https://" + s[len("http://"):])
        # Ensure www.
        if s.startswith("http://forbes.com"):
            variants.add(s.replace("http://forbes.com", "http://www.forbes.com", 1))
        if s.startswith("https://forbes.com"):
            variants.add(s.replace("https://forbes.com", "https://www.forbes.com", 1))

        like_clauses = []
        for v in variants:
            like = f"%{v}%"
            like_clauses.append(PageSEMInventory.url.like(like))  # type: ignore
            like_clauses.append(PageSEMInventory.canonical_url.like(like))  # type: ignore
        
        # Also search affiliate links in page_ai_extracts
        # Join with latest AI extracts to search affiliate links
        latest_extract_subq = (
            select(
                PageAIExtract.page_id,
                func.max(PageAIExtract.id).label('max_id')
            )
            .group_by(PageAIExtract.page_id)
            .subquery()
        )
        
        # Create a subquery to find page_ids that have matching affiliate links
        # Use text-based search on JSON for partial matching (works for both MySQL and SQLite)
        affiliate_search_conditions = []
        for v in variants:
            search_pattern = f"%{v}%"
            if dialect == "sqlite":
                # SQLite: cast JSON to text and search
                affiliate_search_conditions.append(
                    sa.cast(PageAIExtract.data, sa.String).like(search_pattern)
                )
            else:
                # MySQL: cast JSON column to CHAR and search for the pattern
                # This will search in all affiliate_link fields in listings and other_promotions
                affiliate_search_conditions.append(
                    sa.cast(PageAIExtract.data, sa.String).like(search_pattern)
                )
        
        affiliate_search_subq = None
        if affiliate_search_conditions:
            affiliate_search_subq = (
                select(PageAIExtract.page_id)
                .join(
                    latest_extract_subq,
                    and_(
                        PageAIExtract.page_id == latest_extract_subq.c.page_id,
                        PageAIExtract.id == latest_extract_subq.c.max_id
                    )
                )
                .where(or_(*affiliate_search_conditions))
                .distinct()
            )
        
        # Combine URL search with affiliate link search
        url_search_condition = or_(*like_clauses) if like_clauses else None
        affiliate_search_condition = PageSEMInventory.page_id.in_(affiliate_search_subq) if affiliate_search_subq is not None else None
        
        if url_search_condition is not None and affiliate_search_condition is not None:
            q = q.where(or_(url_search_condition, affiliate_search_condition))
        elif url_search_condition is not None:
            q = q.where(url_search_condition)
        elif affiliate_search_condition is not None:
            q = q.where(affiliate_search_condition)
    
    # Filter by page groups (if specified)
    if page_groups:
        # Need to join with page_group_links to filter by group names
        from app.models.page_groups import PageGroupLink
        q = q.join(
            PageGroupLink,
            PageSEMInventory.page_id == PageGroupLink.page_id
        ).where(PageGroupLink.group_name.in_(page_groups))
    
    # Get total count - should be one row per page_id due to max(id) join
    # BUT if we joined with page_groups, there could be duplicates (one per group match)
    if page_groups:
        # Need distinct count when filtering by page groups
        total = session.execute(select(func.count(func.distinct(PageSEMInventory.page_id))).select_from(q.subquery())).scalar() or 0
        # Apply distinct to the main query too
        q = q.distinct()
    else:
        total = session.execute(select(func.count()).select_from(q.subquery())).scalar() or 0

    if sort:
        col, _, direction = sort.partition(":")
        direction = (direction or "asc").lower()
        sort_col = getattr(PageSEMInventory, col, PageSEMInventory.page_id)
        if direction == "desc":
            q = q.order_by(sort_col.desc())
        else:
            q = q.order_by(sort_col.asc())

    q = q.limit(limit).offset(offset)
    rows = session.execute(q).scalars().all()

    # Batch load page groups AND AI extracts for all pages at once to avoid N+1 queries
    page_ids = [r.page_id for r in rows]
    page_groups_map: dict = {}
    page_types_map: dict = {}
    
    if page_ids:
        # Load page groups
        try:
            from app.models.page_groups import PageGroupLink
            group_links = session.execute(
                select(PageGroupLink.page_id, PageGroupLink.group_name)
                .where(PageGroupLink.page_id.in_(page_ids))
            ).all()
            for page_id, group_name in group_links:
                if page_id not in page_groups_map:
                    page_groups_map[page_id] = []
                page_groups_map[page_id].append(group_name)
        except Exception:
            pass
        
        # Batch load latest AI extracts for page_type
        try:
            # Get the latest extract for each page_id using a subquery
            latest_ids_subquery = (
                select(PageAIExtract.page_id, func.max(PageAIExtract.id).label('max_id'))
                .where(PageAIExtract.page_id.in_(page_ids))
                .group_by(PageAIExtract.page_id)
                .subquery()
            )
            
            extracts = session.execute(
                select(PageAIExtract)
                .join(latest_ids_subquery, 
                      (PageAIExtract.page_id == latest_ids_subquery.c.page_id) &
                      (PageAIExtract.id == latest_ids_subquery.c.max_id))
            ).scalars().all()
            
            for extract in extracts:
                if isinstance(extract.data, dict):
                    pt = extract.data.get("page_type")
                    if isinstance(pt, str):
                        page_types_map[extract.page_id] = pt
        except Exception:
            pass

    items = []
    for r in rows:
        # Get page_type from batch-loaded map
        page_type = page_types_map.get(r.page_id)
        
        # Get page groups from batch-loaded map
        page_group_names = page_groups_map.get(r.page_id, [])
        
        items.append(
            {
                "id": r.id,
                "page_id": r.page_id,
                "url": r.url,
                "canonical_url": r.canonical_url,
                "status_code": r.status_code,
                "primary_category": r.primary_category,
                "vertical": r.vertical,
                "template_type": r.template_type,
                "has_coupons": r.has_coupons,
                "has_promotions": getattr(r, "has_promotions", None),
                "brand_list": r.brand_list or [],
                "brand_positions": r.brand_positions,
                "product_list": getattr(r, "product_list", []) or [],
                "product_positions": getattr(r, "product_positions", None),
            "first_seen": r.first_seen.isoformat() if r.first_seen and hasattr(r.first_seen, 'isoformat') else (str(r.first_seen) if r.first_seen else None),
            "last_seen": r.last_seen.isoformat() if r.last_seen and hasattr(r.last_seen, 'isoformat') else (str(r.last_seen) if r.last_seen else None),
                "sessions": getattr(r, "sessions", None),
                "page_type": page_type,
                "page_groups": page_group_names,
                # Airtable fields
                "airtable_id": getattr(r, "airtable_id", None),
                "channel": getattr(r, "channel", None),
                "team": getattr(r, "team", None),
                "brand": getattr(r, "brand", None),
                "page_status": getattr(r, "page_status", None),
            }
        )
    return items, int(total)


def save_ai_extract(
    session: Session,
    *,
    page_id: str,
    url: str,
    html_bytes: int,
    screenshot_bytes: int,
    data: Dict[str, Any],
) -> None:
    record = PageAIExtract(
        page_id=page_id,
        url=url,
        created_at=datetime.utcnow().isoformat(),
        html_bytes=html_bytes,
        screenshot_bytes=screenshot_bytes,
        data=data,
    )
    session.add(record)


