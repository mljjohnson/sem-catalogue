"""
Extract product item_id from HTML by scanning entire document and building a catalog.

Flow:
1. Scan entire HTML for all product entities (data-ecom-product, wui-product-list list attr, etc.)
2. For each entity, extract: item_id, item_name, item_brand, affiliate_link, description
3. Match listings and other_promotions to the catalog by brand, product_name, affiliate_link

Sources:
- data-ecom-product (JSON on elements)
- wui-product-list-* list attribute (HTML-entity encoded JSON array)
- data-product-id, data-item-id, etc.

Used by:
- Daily run: process.py
- Backfill: scripts/backfill_item_ids.py
"""
import html
import json
import re
from typing import Any

from bs4 import BeautifulSoup

ID_ATTRS = [
    "data-ecom-product",
    "data-product-id",
    "data-item-id",
    "data-itemid",
    "data-productid",
]


def _normalize(s: str) -> str:
    """Lowercase, strip, collapse spaces."""
    if not s or not isinstance(s, str):
        return ""
    return re.sub(r"\s+", " ", s.strip().lower())


def _extract_affiliate_link(el) -> str:
    """Find nearest affiliate-like link (href with tracking params) in element or ancestors."""
    current = el
    for _ in range(20):  # Max 20 levels up
        if not current or not hasattr(current, "find_all"):
            break
        for a in current.find_all("a", href=True):
            href = (a.get("href") or "").strip()
            if not href or href.startswith("#"):
                continue
            if any(
                x in href.lower()
                for x in [
                    "impact.com",
                    "awin.com",
                    "cj.com",
                    "partnerize",
                    "sjv.io",
                    "pxf.io",
                    "go2cloud",
                    "sharedid",
                    "subid",
                    "utm_",
                ]
            ):
                return href
            if href.startswith("http") and len(href) > 20:
                return href
        current = getattr(current, "parent", None)
    return ""


def _extract_products_from_wui_json_fallback(decoded: str) -> list[dict]:
    """Fallback: extract product fields via regex when JSON parse fails."""
    out = []
    id_pattern = re.compile(r'"productIdentifier"\s*:\s*"([^"]*)"|"itemId"\s*:\s*"([^"]*)"')
    name_pattern = re.compile(r'"productTitle"\s*:\s*"([^"]*)"|"itemName"\s*:\s*"([^"]*)"')
    brand_pattern = re.compile(r'"brandName"\s*:\s*"([^"]*)"|"itemBrand"\s*:\s*"([^"]*)"')
    url_pattern = re.compile(r'"affiliateUrl"\s*:\s*"([^"]*)"')
    # Split by },{"product": to get each product block (first part has leading prefix)
    parts = re.split(r'\}\s*,\s*\{\s*"product"\s*:\s*', decoded)
    for part in parts:
        if '"productIdentifier"' not in part and '"itemId"' not in part:
            continue
        item_id = ""
        for m in id_pattern.finditer(part):
            v = (m.group(1) or m.group(2) or "").strip()
            if v and not item_id:
                item_id = v
                break
        item_name = ""
        for m in name_pattern.finditer(part):
            v = (m.group(1) or m.group(2) or "").strip()
            if v and not item_name:
                item_name = v
                break
        item_brand = ""
        for m in brand_pattern.finditer(part):
            v = (m.group(1) or m.group(2) or "").strip()
            if v and not item_brand:
                item_brand = v
                break
        affiliate = ""
        for m in url_pattern.finditer(part):
            v = (m.group(1) or "").strip()
            if v and not affiliate:
                affiliate = v
                break
        if item_id or item_name or item_brand or affiliate:
            out.append({
                "item_id": item_id,
                "item_name": item_name,
                "item_brand": item_brand or item_name,
                "affiliate_link": affiliate,
                "description": "",
            })
    return out


def _parse_wui_list_attr(raw: str) -> list[dict]:
    """Parse wui-product-list-* list attribute (HTML-entity encoded JSON array)."""
    if not raw or not isinstance(raw, str):
        return []
    decoded = html.unescape(raw)
    decoded = "".join(c for c in decoded if ord(c) >= 32 or c in "\t\n\r")
    try:
        arr = json.loads(decoded)
        if not isinstance(arr, list):
            return _extract_products_from_wui_json_fallback(decoded)
        out = []
        for item in arr:
            if not isinstance(item, dict):
                continue
            prod = item.get("product") or {}
            if not isinstance(prod, dict):
                continue
            tracking = prod.get("tracking") or {}
            item_id = (
                (prod.get("productIdentifier") or "")
                or (tracking.get("itemId") if isinstance(tracking, dict) else "")
                or ""
            )
            item_id = str(item_id).strip()
            item_name = (prod.get("productTitle") or (tracking.get("itemName") if isinstance(tracking, dict) else "") or "").strip()
            item_brand = (
                (prod.get("brandName") or (tracking.get("itemBrand") if isinstance(tracking, dict) else "") or "")
            )
            item_brand = str(item_brand).strip()
            affiliate = (prod.get("affiliateUrl") or "").strip()
            if item_id or item_name or item_brand or affiliate:
                out.append({
                    "item_id": item_id,
                    "item_name": item_name,
                    "item_brand": item_brand or item_name,
                    "affiliate_link": affiliate,
                    "description": "",
                })
        return out
    except (json.JSONDecodeError, TypeError):
        return _extract_products_from_wui_json_fallback(decoded)


def extract_all_products_from_html(html_content: str) -> list[dict]:
    """
    Scan entire HTML and extract all product entities with item_id and context.

    Returns list of dicts with: item_id, item_name, item_brand, affiliate_link, description.
    Sources: data-ecom-product (JSON), wui-product-list list attr, data-product-id, etc.
    """
    if not html_content:
        return []

    soup = BeautifulSoup(html_content, "lxml")
    catalog = []
    seen_ids = set()

    # 1. wui-product-list-* elements with list attribute (JSON array)
    for el in soup.find_all(attrs={"list": True}):
        raw = el.get("list")
        if not raw:
            continue
        items = _parse_wui_list_attr(raw)
        for p in items:
            item_id = p.get("item_id") or ""
            if item_id and item_id not in seen_ids:
                seen_ids.add(item_id)
                catalog.append(p)
            elif not item_id:
                catalog.append(p)

    # 2. data-ecom-product elements (richest source)
    for el in soup.select("[data-ecom-product]"):
        raw = el.get("data-ecom-product")
        if not raw:
            continue
        try:
            obj = json.loads(raw)
            item_id = (obj.get("itemId") or "").strip()
            item_name = (obj.get("itemName") or "").strip()
            item_brand = (obj.get("itemBrand") or "").strip()
            if not item_id and not item_name and not item_brand:
                continue
            if item_id and item_id in seen_ids:
                continue
            if item_id:
                seen_ids.add(item_id)
            affiliate = _extract_affiliate_link(el) or ""
            desc = (obj.get("secondaryCallout") or obj.get("coupon") or "").strip() or ""
            catalog.append({
                "item_id": item_id,
                "item_name": item_name,
                "item_brand": item_brand or item_name,
                "affiliate_link": affiliate,
                "description": desc,
            })
        except (json.JSONDecodeError, TypeError):
            continue

    # 3. Other ID attributes (data-product-id, etc.)
    for attr in ID_ATTRS:
        if attr == "data-ecom-product":
            continue
        for el in soup.select(f"[{attr}]"):
            raw = el.get(attr)
            if not raw or not str(raw).strip():
                continue
            item_id = str(raw).strip()
            # Avoid duplicates (may already have from data-ecom-product)
            if any(c["item_id"] == item_id for c in catalog):
                continue
            affiliate = _extract_affiliate_link(el) or ""
            # Try to get name from data-ecom-product on same/parent element
            item_name = ""
            item_brand = ""
            for e in [el] + list(el.parents)[:5]:
                dep = (e.get("data-ecom-product") or "")
                if dep:
                    try:
                        o = json.loads(dep)
                        item_name = (o.get("itemName") or "").strip()
                        item_brand = (o.get("itemBrand") or "").strip()
                        break
                    except Exception:
                        pass
            if item_name or item_brand or affiliate:
                catalog.append({
                    "item_id": item_id,
                    "item_name": item_name,
                    "item_brand": item_brand or item_name,
                    "affiliate_link": affiliate,
                    "description": "",
                })

    return catalog


def _normalize_link(url: str) -> str:
    """Normalize URL for matching (strip tracking var values, lowercase)."""
    if not url:
        return ""
    url = url.lower().strip()
    # Keep base + path, normalize query for comparison
    return re.sub(r"(subid\d*|sharedid|utm_[^=]*)=[^&]*", r"\1=X", url)


def _score_listing_match(listing: dict, product: dict) -> float:
    """Return match score 0..1. Higher = better match."""
    score = 0.0
    bn = _normalize(listing.get("brand_name") or "")
    pn = _normalize(listing.get("product_name") or "")
    al = (listing.get("affiliate_link") or "").strip()

    ib = _normalize(product.get("item_brand") or "")
    in_ = _normalize(product.get("item_name") or "")
    pa = (product.get("affiliate_link") or "").strip()

    # Exact affiliate link match = very strong
    if al and pa:
        if _normalize_link(al) == _normalize_link(pa):
            score += 0.8
        elif pa in al or al in pa:
            score += 0.5

    # Brand match
    if bn and ib and bn in ib:
        score += 0.4
    if bn and in_ and bn in in_:
        score += 0.3

    # Product name match
    if pn and in_ and pn in in_:
        score += 0.4
    if pn and ib and pn in ib:
        score += 0.2

    return min(score, 1.0)


def _score_promo_match(promo: dict, product: dict) -> float:
    """Match other_promotions by affiliate_link or description keywords."""
    score = 0.0
    al = (promo.get("affiliate_link") or "").strip()
    desc = _normalize(promo.get("description") or "")

    pa = (product.get("affiliate_link") or "").strip()
    ib = _normalize(product.get("item_brand") or "")
    in_ = _normalize(product.get("item_name") or "")

    if al and pa:
        if _normalize_link(al) == _normalize_link(pa):
            score += 0.9
        elif pa in al or al in pa:
            score += 0.6

    if desc and (ib in desc or in_ in desc):
        score += 0.3

    return min(score, 1.0)


def _best_match_listing(listing: dict, catalog: list[dict]) -> dict | None:
    """Find best matching product from catalog for a listing."""
    if not catalog:
        return None
    best = None
    best_score = 0.0
    for p in catalog:
        if not p.get("item_id"):
            continue
        s = _score_listing_match(listing, p)
        if s > best_score:
            best_score = s
            best = p
    return best if best_score >= 0.3 else None


def _best_match_promo(promo: dict, catalog: list[dict]) -> dict | None:
    """Find best matching product from catalog for an other_promotion."""
    if not catalog:
        return None
    best = None
    best_score = 0.0
    for p in catalog:
        if not p.get("item_id"):
            continue
        s = _score_promo_match(promo, p)
        if s > best_score:
            best_score = s
            best = p
    return best if best_score >= 0.3 else None


def enrich_listings_with_item_ids(html: str, listings: list[dict]) -> list[dict]:
    """
    Enrich listings with item_id by matching to product catalog from HTML scan.
    """
    if not html or not listings:
        return list(listings) if listings else []

    catalog = extract_all_products_from_html(html)
    result = []
    for listing in listings:
        listing = dict(listing)
        match = _best_match_listing(listing, catalog)
        listing["item_id"] = (match["item_id"] or "") if match else ""
        result.append(listing)
    return result


def enrich_other_promotions_with_item_ids(html: str, other_promotions: list[dict]) -> list[dict]:
    """
    Enrich other_promotions with item_id by matching to product catalog.
    """
    if not html or not other_promotions:
        return list(other_promotions) if other_promotions else []

    catalog = extract_all_products_from_html(html)
    result = []
    for promo in other_promotions:
        promo = dict(promo)
        match = _best_match_promo(promo, catalog)
        promo["item_id"] = (match["item_id"] or "") if match else ""
        result.append(promo)
    return result


def enrich_extract_data(html: str, data: dict) -> dict:
    """
    Enrich both listings and other_promotions in extract data with item_id.
    Returns new data dict (does not mutate input).
    """
    if not isinstance(data, dict):
        return data
    data = dict(data)
    if data.get("listings"):
        data["listings"] = enrich_listings_with_item_ids(html, data["listings"])
    if data.get("other_promotions"):
        data["other_promotions"] = enrich_other_promotions_with_item_ids(
            html, data["other_promotions"]
        )
    return data
