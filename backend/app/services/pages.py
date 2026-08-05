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
from app.utils.affiliate_normalize import (
    normalize_affiliate_link_for_search,
    normalize_db_affiliate_link,
    create_search_pattern
)
from app.utils.canonical import normalize_url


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
    department: Optional[str] = None,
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
        department=department,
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
        "department": department,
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
            # Preserve Airtable fields if not provided (don't overwrite with None)
            # Category/vertical are set by Airtable sync, so preserve them if not explicitly provided
            for key, val in update_cols.items():
                # Only update Airtable-managed fields if they're explicitly provided (not None)
                if key in ["airtable_id", "channel", "team", "brand", "department", "page_status", "primary_category", "vertical"]:
                    if val is not None:
                        setattr(existing, key, val)
                    # else: keep existing value (don't overwrite Airtable data with None)
                else:
                    # Always update non-Airtable fields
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
            # Preserve Airtable fields (category/vertical) if not provided
            for key, val in update_cols.items():
                # Preserve category/vertical if not explicitly provided (Airtable owns these)
                if key in ["primary_category", "vertical"] and val is None:
                    # Keep existing value, don't overwrite with None
                    continue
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
                # Preserve Airtable-managed fields from existing record if not explicitly provided
                # This ensures category/vertical and other Airtable data is not lost when creating new versions
                if primary_category is None and any_existing.primary_category:
                    values["primary_category"] = any_existing.primary_category
                if vertical is None and any_existing.vertical:
                    values["vertical"] = any_existing.vertical
                if airtable_id is None and any_existing.airtable_id:
                    values["airtable_id"] = any_existing.airtable_id
                if channel is None and any_existing.channel:
                    values["channel"] = any_existing.channel
                if team is None and any_existing.team:
                    values["team"] = any_existing.team
                if brand is None and any_existing.brand:
                    values["brand"] = any_existing.brand
                if department is None and getattr(any_existing, "department", None):
                    values["department"] = any_existing.department
                if page_status is None and any_existing.page_status:
                    values["page_status"] = any_existing.page_status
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
    affiliate_search: Optional[str] = None,  # New: separate search for affiliate links
    item_id: Optional[str] = None,  # Filter pages that list this product item_id
    page_status: Optional[str] = None,
    page_groups: Optional[List[str]] = None,  # New: filter by page groups
    department: Optional[str] = None,
    inventory_scope: Optional[str] = "all",
    # yes | no | unknown — see filter block below. None/"all" = no filter.
    hidden_listings: Optional[str] = None,
    limit: int = 50,
    offset: int = 0,
    sort: Optional[str] = "page_id:asc",
) -> Tuple[List[Dict[str, Any]], int]:
    # Latest catalogued row per page_id. inventory_scope controls Airtable vs
    # direct-add SEM pages (add_url.py / bulk URL lists — no airtable_id).
    scope = (inventory_scope or "all").strip().lower()
    if scope not in ("all", "airtable", "manual"):
        scope = "all"

    from app.services.exclusions import RETIRED_CHECK_B_STATUS

    latest_q = (
        select(
            PageSEMInventory.page_id,
            func.max(PageSEMInventory.id).label('max_id')
        )
        .where(PageSEMInventory.catalogued == 1)
    )
    # HTTP "All" (status=None) shows every live/redirect/404 row, but still
    # hides retired ?check=b pages stamped 410. Explicit status=200|301|404|…
    # bypasses this so a caller can inspect a single code, including 410.
    if status is None:
        latest_q = latest_q.where(
            or_(
                PageSEMInventory.status_code.is_(None),
                PageSEMInventory.status_code != RETIRED_CHECK_B_STATUS,
            )
        )
    if scope == "airtable":
        latest_q = latest_q.where(PageSEMInventory.airtable_id.isnot(None))
    elif scope == "manual":
        latest_q = latest_q.where(PageSEMInventory.airtable_id.is_(None))
    latest_subq = latest_q.group_by(PageSEMInventory.page_id).subquery()
    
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
    if page_status == "all":
        pass  # Show all pages
    elif page_status == "Active":
        q = q.where(or_(PageSEMInventory.page_status.is_(None), PageSEMInventory.page_status == "Active"))
        # Default: only show Active pages or pages without status
    elif page_status == "Paused":
        q = q.where(PageSEMInventory.page_status == "Paused")
    elif page_status is None:
        q = q.where(or_(PageSEMInventory.page_status.is_(None), PageSEMInventory.page_status == "Active"))
    
    # Filter out excluded domains
    excluded_domains = ['gorenewalbyandersen.com', 'carshieldplans.com']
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
    if department:
        q = q.where(PageSEMInventory.department == department)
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
        # Normalize the search URL to handle trailing slashes before query parameters
        # This ensures URLs like /path/?check=b are normalized to /path?check=b
        s = (search or "").strip()
        
        # Normalize the search term using the same logic as URL storage
        # This handles trailing slashes before query params (e.g., /path/?check=b → /path?check=b)
        normalized_search = normalize_url(s)
        
        # Build tolerant search variants to handle protocol/host normalization
        variants = {normalized_search, s}  # Include both normalized and original
        
        # Also add variant without trailing slash if it exists
        if s.endswith("/"):
            variants.add(s.rstrip("/"))
        
        # Protocol-insensitive variants
        if normalized_search.startswith("https://"):
            variants.add("http://" + normalized_search[len("https://"):])
        if normalized_search.startswith("http://"):
            variants.add("https://" + normalized_search[len("http://"):])
        
        # Ensure www. variants
        if normalized_search.startswith("http://forbes.com"):
            variants.add(normalized_search.replace("http://forbes.com", "http://www.forbes.com", 1))
        if normalized_search.startswith("https://forbes.com"):
            variants.add(normalized_search.replace("https://forbes.com", "https://www.forbes.com", 1))

        like_clauses = []
        for v in variants:
            like = f"%{v}%"
            like_clauses.append(PageSEMInventory.url.like(like))  # type: ignore
            # Note: Only searching url column, not canonical_url
        
        # URL search only (affiliate links handled separately)
        if like_clauses:
            q = q.where(or_(*like_clauses))
    
    # Separate affiliate link search with dynamic value normalization
    if affiliate_search:
        s = (affiliate_search or "").strip()
        if s:
            # Normalize the user's search input to handle dynamic values
            # This replaces dynamic parameter values with wildcards
            normalized_search_url = normalize_affiliate_link_for_search(s)
            
            # Create SQL LIKE pattern from normalized URL
            # Replace * wildcards with % for SQL LIKE
            base_pattern = create_search_pattern(normalized_search_url)
            # Wrap in % to allow for JSON structure and surrounding text
            search_pattern = f"%{base_pattern}%"
            
            # Also try exact match on original input (in case it matches exactly)
            original_pattern = f"%{s}%"
            
            # Log for debugging (can be removed in production)
            import logging
            logger = logging.getLogger(__name__)
            logger.debug(f"Affiliate search - Original: {s[:100]}...")
            logger.debug(f"Affiliate search - Normalized: {normalized_search_url[:100]}...")
            logger.debug(f"Affiliate search - Pattern: {search_pattern[:150]}...")
            
            # Join with latest AI extracts to search affiliate links
            latest_extract_subq = (
                select(
                    PageAIExtract.page_id,
                    func.max(PageAIExtract.id).label('max_id')
                )
                .group_by(PageAIExtract.page_id)
                .subquery()
            )
            
            # Build search conditions that match:
            # 1. Normalized pattern (user input with dynamic values as % wildcards)
            #    This will match both:
            #    - Normalized user input (with % where dynamic values were)
            #    - Database links with placeholders (because % matches PARTNER_TID_VALUE, etc.)
            # 2. Original exact match (in case user pasted exact database link or exact match exists)
            
            if dialect == "sqlite":
                # SQLite: cast JSON to text and search
                affiliate_condition = or_(
                    sa.cast(PageAIExtract.data, sa.String).like(search_pattern),  # Normalized pattern
                    sa.cast(PageAIExtract.data, sa.String).like(original_pattern),  # Exact match
                )
            else:
                # MySQL: cast JSON column to CHAR and search
                affiliate_condition = or_(
                    sa.cast(PageAIExtract.data, sa.String).like(search_pattern),  # Normalized pattern
                    sa.cast(PageAIExtract.data, sa.String).like(original_pattern),  # Exact match
                )
            
            affiliate_search_subq = (
                select(PageAIExtract.page_id)
                .join(
                    latest_extract_subq,
                    and_(
                        PageAIExtract.page_id == latest_extract_subq.c.page_id,
                        PageAIExtract.id == latest_extract_subq.c.max_id
                    )
                )
                .where(affiliate_condition)
                .distinct()
            )
            
            # Filter by page_ids that have matching affiliate links
            q = q.where(PageSEMInventory.page_id.in_(affiliate_search_subq))

    # Filter by item_id (pages that list this product)
    if item_id:
        iid = (item_id or "").strip()
        if iid:
            latest_extract_subq = (
                select(
                    PageAIExtract.page_id,
                    func.max(PageAIExtract.id).label('max_id')
                )
                .group_by(PageAIExtract.page_id)
                .subquery()
            )
            # Match item_id in listings or other_promotions (JSON text search)
            pattern1 = f'%"item_id": "{iid}"%'
            pattern2 = f'%"item_id":"{iid}"%'
            item_id_cond = or_(
                sa.cast(PageAIExtract.data, sa.String).like(pattern1),
                sa.cast(PageAIExtract.data, sa.String).like(pattern2),
            )
            item_id_subq = (
                select(PageAIExtract.page_id)
                .join(
                    latest_extract_subq,
                    and_(
                        PageAIExtract.page_id == latest_extract_subq.c.page_id,
                        PageAIExtract.id == latest_extract_subq.c.max_id
                    )
                )
                .where(item_id_cond)
                .distinct()
            )
            q = q.where(PageSEMInventory.page_id.in_(item_id_subq))

    # Filter by hideProduct / listings[].hidden on the latest extract.
    #   yes     — at least one listing with hidden:true
    #   no      — extract has the hidden field, and none are true (all active)
    #   unknown — has listings but no hidden field yet (pre mid-June 2026 extracts)
    # This filters which *pages* appear. It does not rewrite brand/product facets
    # to only the non-active products on those pages.
    hl = (hidden_listings or "").strip().lower()
    if hl in ("yes", "no", "unknown"):
        latest_extract_subq = (
            select(
                PageAIExtract.page_id,
                func.max(PageAIExtract.id).label("max_id"),
            )
            .group_by(PageAIExtract.page_id)
            .subquery()
        )
        base_latest = (
            select(PageAIExtract.page_id)
            .join(
                latest_extract_subq,
                and_(
                    PageAIExtract.page_id == latest_extract_subq.c.page_id,
                    PageAIExtract.id == latest_extract_subq.c.max_id,
                ),
            )
        )

        if dialect == "sqlite":
            data_txt = sa.cast(PageAIExtract.data, sa.String)
            has_true = or_(
                data_txt.like('%"hidden": true%'),
                data_txt.like('%"hidden":true%'),
            )
            has_field = data_txt.like('%"hidden"%')
            has_listings = or_(
                data_txt.like('%"listings": [{%'),
                data_txt.like('%"listings":[{%'),
            )
            if hl == "yes":
                page_ids_q = base_latest.where(has_true).distinct()
            elif hl == "no":
                page_ids_q = base_latest.where(and_(has_field, ~has_true)).distinct()
            else:  # unknown
                page_ids_q = base_latest.where(and_(has_listings, ~has_field)).distinct()
        else:
            listings_json = func.json_extract(PageAIExtract.data, "$.listings")
            n_listings = func.coalesce(func.json_length(listings_json), 0)
            has_true_n = func.coalesce(
                func.json_contains(listings_json, '{"hidden": true}'), 0
            )
            has_field_n = func.coalesce(
                func.json_contains_path(PageAIExtract.data, "one", "$.listings[0].hidden"),
                0,
            )
            if hl == "yes":
                page_ids_q = base_latest.where(has_true_n == 1).distinct()
            elif hl == "no":
                page_ids_q = base_latest.where(
                    and_(n_listings > 0, has_field_n == 1, has_true_n == 0)
                ).distinct()
            else:  # unknown
                page_ids_q = base_latest.where(
                    and_(n_listings > 0, has_field_n == 0)
                ).distinct()

        q = q.where(PageSEMInventory.page_id.in_(page_ids_q))
    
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
    item_ids_map: dict = {}
    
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
        
        # Batch load latest AI extracts for page_type and item_ids
        try:
            # Strategy 1: Match by page_id (works when extract and inventory share same page_id)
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
                    # Collect item_ids from listings and other_promotions
                    item_ids = []
                    for li in (extract.data.get("listings") or []):
                        iid = (li.get("item_id") or "").strip()
                        if iid and iid not in item_ids:
                            item_ids.append(iid)
                    for p in (extract.data.get("other_promotions") or []):
                        iid = (p.get("item_id") or "").strip()
                        if iid and iid not in item_ids:
                            item_ids.append(iid)
                    if item_ids:
                        item_ids_map[extract.page_id] = item_ids

            # Strategy 2: Fallback to URL lookup for rows that have no item_ids yet
            # Handles page_id mismatch (e.g. Airtable unified_XXXXXX vs hash-based page_id in extracts)
            inventory_urls = set()
            for r in rows:
                if not item_ids_map.get(r.page_id):
                    norm = normalize_url(r.url)
                    inventory_urls.add(norm)
                    if r.url != norm:
                        inventory_urls.add(r.url)

            if inventory_urls:
                # Get latest extract per URL (extracts may have different page_id)
                latest_by_url_subq = (
                    select(PageAIExtract.url, func.max(PageAIExtract.id).label('max_id'))
                    .where(PageAIExtract.url.in_(inventory_urls))
                    .group_by(PageAIExtract.url)
                    .subquery()
                )
                url_extracts = session.execute(
                    select(PageAIExtract)
                    .join(latest_by_url_subq,
                          (PageAIExtract.url == latest_by_url_subq.c.url) &
                          (PageAIExtract.id == latest_by_url_subq.c.max_id))
                ).scalars().all()

                for extract in url_extracts:
                    if isinstance(extract.data, dict):
                        item_ids = []
                        for li in (extract.data.get("listings") or []):
                            iid = (li.get("item_id") or "").strip()
                            if iid and iid not in item_ids:
                                item_ids.append(iid)
                        for p in (extract.data.get("other_promotions") or []):
                            iid = (p.get("item_id") or "").strip()
                            if iid and iid not in item_ids:
                                item_ids.append(iid)
                        if item_ids:
                            norm_url = normalize_url(extract.url)
                            item_ids_map[norm_url] = item_ids
                            if extract.url != norm_url:
                                item_ids_map[extract.url] = item_ids
        except Exception:
            pass

    items = []
    for r in rows:
        # Get page_type from batch-loaded map
        page_type = page_types_map.get(r.page_id)
        # Get item_ids: try page_id first, then URL fallback (handles page_id mismatch)
        page_item_ids = item_ids_map.get(r.page_id, [])
        if not page_item_ids:
            norm_url = normalize_url(r.url)
            page_item_ids = item_ids_map.get(norm_url, []) or item_ids_map.get(r.url, [])
        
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
                "department": getattr(r, "department", None),
                "brand": getattr(r, "brand", None),
                "page_status": getattr(r, "page_status", None),
                "item_ids": page_item_ids,
                "inventory_source": "airtable" if getattr(r, "airtable_id", None) else "manual",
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
    fetch_source: Optional[str] = None,
) -> None:
    record = PageAIExtract(
        page_id=page_id,
        url=url,
        created_at=datetime.utcnow().isoformat(),
        html_bytes=html_bytes,
        screenshot_bytes=screenshot_bytes,
        data=data,
        fetch_source=fetch_source,
    )
    session.add(record)


