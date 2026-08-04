"""
Extract product item_id from HTML by scanning entire document and building a catalog.

Flow:
1. Scan entire HTML for all product entities (data-ecom-product, wui-product-list list attr, etc.)
2. For each entity, extract: item_id, item_name, item_brand, affiliate_link, description
3. Match listings and other_promotions to the catalog by brand, product_name, affiliate_link

Sources:
- Raw HTML: productIdentifier / itemId JSON snippets (script-embedded / hydration)
- data-ecom-product (JSON on elements; itemId, productIdentifier, productTitle, …)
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


# Keys on Forbes / dream-advisor product cards (data-ecom-product JSON)
_ECOM_ITEM_ID_RE = re.compile(
    r'"(?:itemId|productIdentifier|productId)"\s*:\s*"([^"]+)"',
    re.I,
)
_ECOM_ITEM_NAME_RE = re.compile(r'"(?:itemName|productTitle)"\s*:\s*"([^"]*)"', re.I)
_ECOM_ITEM_BRAND_RE = re.compile(r'"(?:itemBrand|brandName)"\s*:\s*"([^"]*)"', re.I)


def _parse_data_ecom_product_attr(raw: str | None) -> dict | None:
    """
    Parse data-ecom-product attribute value (JSON). Handles HTML entities and
    minor malformation where json.loads fails (regex fallback for itemId, etc.).
    """
    if not raw or not str(raw).strip():
        return None
    s = html.unescape(str(raw).strip())
    obj: dict | None = None
    try:
        parsed = json.loads(s)
        if isinstance(parsed, dict):
            obj = parsed
    except (json.JSONDecodeError, TypeError):
        obj = None

    if obj is not None:
        item_id = (
            str(obj.get("itemId") or obj.get("productIdentifier") or obj.get("productId") or "")
            .strip()
        )
        item_name = str(obj.get("itemName") or obj.get("productTitle") or "").strip()
        item_brand = str(obj.get("itemBrand") or obj.get("brandName") or "").strip()
        desc = str(obj.get("secondaryCallout") or obj.get("coupon") or "").strip()
        return {
            "item_id": item_id,
            "item_name": item_name,
            "item_brand": item_brand or item_name,
            "description": desc,
        }

    # Fallback: pull fields from string (escaped quotes, truncated JSON, etc.)
    mid = _ECOM_ITEM_ID_RE.search(s)
    item_id = (mid.group(1) or "").strip() if mid else ""
    mn = _ECOM_ITEM_NAME_RE.search(s)
    item_name = (mn.group(1) or "").strip() if mn else ""
    mb = _ECOM_ITEM_BRAND_RE.search(s)
    item_brand = (mb.group(1) or "").strip() if mb else ""
    if not item_id and not item_name and not item_brand:
        return None
    return {
        "item_id": item_id,
        "item_name": item_name,
        "item_brand": item_brand or item_name,
        "description": "",
    }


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


def _extract_products_from_raw_json_snippets(html_content: str) -> list[dict]:
    """
    Forbes sometimes embeds product JSON only in large inline/script blobs, not on DOM attributes.
    Scan raw HTML for productIdentifier / itemId and nearby affiliateUrl / titles.
    """
    if not html_content or len(html_content) < 200:
        return []
    out: list[dict] = []
    seen: set[str] = set()
    for m in re.finditer(
        r'"(?:productIdentifier|itemId)"\s*:\s*"([^"]+)"',
        html_content,
    ):
        item_id = (m.group(1) or "").strip()
        if not item_id or item_id in seen:
            continue
        start = max(0, m.start() - 800)
        end = min(len(html_content), m.end() + 4000)
        chunk = html_content[start:end]
        affiliate = ""
        am = re.search(r'"(?:affiliateUrl|affiliate_url)"\s*:\s*"([^"]*)"', chunk)
        if am:
            affiliate = (am.group(1) or "").replace("\\/", "/").strip()
        name = ""
        nm = re.search(r'"(?:productTitle|itemName)"\s*:\s*"([^"]*)"', chunk)
        if nm:
            name = (nm.group(1) or "").strip()
        brand = ""
        bm = re.search(r'"(?:brandName|itemBrand)"\s*:\s*"([^"]*)"', chunk)
        if bm:
            brand = (bm.group(1) or "").strip()
        seen.add(item_id)
        out.append({
            "item_id": item_id,
            "item_name": name,
            "item_brand": brand or name,
            "affiliate_link": affiliate,
            "description": "",
        })
    return out


def parse_product_lookup(html_content: str) -> list[dict]:
    """Parse the embedded productLookup payload into one row per product.

    Forbes "sniper widget" / Builder.io pages (e.g. /health/l/...) render their
    product table client-side from an embedded JSON payload. Each product object
    carries `productLookup.productIdentifier` (== our item_id) and a sibling
    `hideProduct` boolean. `hideProduct: true` means the product is configured
    but NOT shown on the page; absent/false means visible.

    The payload is JSON embedded in a Next.js RSC stream, so quotes are
    backslash-escaped (\\"). We normalise that, then split on the productLookup
    key so each chunk is bounded to a single product object: it runs from this
    product's productLookup up to the next one, so the hideProduct sibling we
    find belongs to THIS product.

    Returns one dict per UNIQUE productIdentifier with keys `item_id`, `name`
    and `hidden`. A product is hidden only when EVERY occurrence sets
    `hideProduct: true`; if any slot is visible (hideProduct false or absent)
    the product is active. This matters because the same identifier can appear
    both shown and in a suppressed slot (e.g. a "Best Overall" card plus a
    hidden bundle offer) — a single hidden slot must NOT hide a product the page
    actually shows. Absent `hideProduct` always counts as visible.

    Pages without this payload (e.g. classic data-ecom-product pages) yield an
    empty list, making this a safe no-op there.
    """
    if not html_content:
        return []
    work = html_content.replace('\\"', '"')
    by_id: dict[str, dict] = {}
    chunks = re.split(r'"productLookup"\s*:', work)
    for chunk in chunks[1:]:
        pid = re.search(r'"productIdentifier"\s*:\s*"([^"]+)"', chunk)
        if not pid:
            continue
        item_id = pid.group(1).strip()
        if not item_id:
            continue
        hidden = bool(re.search(r'"hideProduct"\s*:\s*true', chunk))
        # Names live close to the identifier; a bounded window keeps us from
        # picking up the NEXT product's name when a field is absent.
        name_m = re.search(r'"productName"\s*:\s*"([^"]+)"', chunk[:900])
        name = name_m.group(1).strip() if name_m else ""
        row = by_id.get(item_id)
        if row is None:
            by_id[item_id] = {"item_id": item_id, "name": name, "hidden": hidden}
        else:
            # Hidden only if EVERY occurrence is hidden; a single visible slot
            # keeps the product active.
            row["hidden"] = row["hidden"] and hidden
            if not row["name"] and name:
                row["name"] = name
    return [by_id[k] for k in sorted(by_id)]


def extract_hidden_item_ids(html_content: str) -> set[str]:
    """Return the set of product item_ids the page has flagged as hidden.

    Thin wrapper over :func:`parse_product_lookup` — see there for the payload
    shape and why duplicate identifiers union to hidden.
    """
    return {p["item_id"] for p in parse_product_lookup(html_content) if p["hidden"]}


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

    # 0. Raw HTML JSON snippets (script-embedded / hydrated data without DOM attrs)
    for p in _extract_products_from_raw_json_snippets(html_content):
        iid = p.get("item_id") or ""
        if iid and iid not in seen_ids:
            seen_ids.add(iid)
            catalog.append(p)
        elif not iid:
            catalog.append(p)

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

    # 2. data-ecom-product elements (richest source) — e.g. {"itemId":"FNPDDLV87","itemName":"BetterMe",...}
    for el in soup.select("[data-ecom-product]"):
        raw = el.get("data-ecom-product")
        parsed = _parse_data_ecom_product_attr(raw)
        if not parsed:
            continue
        item_id = parsed.get("item_id") or ""
        item_name = parsed.get("item_name") or ""
        item_brand = parsed.get("item_brand") or ""
        desc = parsed.get("description") or ""
        if not item_id and not item_name and not item_brand:
            continue
        if item_id and item_id in seen_ids:
            continue
        if item_id:
            seen_ids.add(item_id)
        affiliate = _extract_affiliate_link(el) or ""
        catalog.append({
            "item_id": item_id,
            "item_name": item_name,
            "item_brand": item_brand or item_name,
            "affiliate_link": affiliate,
            "description": desc,
        })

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
                    pdep = _parse_data_ecom_product_attr(dep)
                    if pdep:
                        item_name = (pdep.get("item_name") or "").strip()
                        item_brand = (pdep.get("item_brand") or "").strip()
                        break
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
    # Slightly lower bar when catalog comes from loose JSON snippets (brand text often truncated)
    return best if best_score >= 0.25 else None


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
    # Slightly lower bar when catalog comes from loose JSON snippets (brand text often truncated)
    return best if best_score >= 0.25 else None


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
        prior = (listing.get("item_id") or "").strip()
        match = _best_match_listing(listing, catalog)
        if match and (match.get("item_id") or "").strip():
            listing["item_id"] = (match["item_id"] or "").strip()
        elif prior:
            listing["item_id"] = prior
        else:
            listing["item_id"] = ""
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
        prior = (promo.get("item_id") or "").strip()
        match = _best_match_promo(promo, catalog)
        if match and (match.get("item_id") or "").strip():
            promo["item_id"] = (match["item_id"] or "").strip()
        elif prior:
            promo["item_id"] = prior
        else:
            promo["item_id"] = ""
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

    # Tag products the page configured as hidden (hideProduct:true). We keep them
    # in the catalogue but flag them so downstream (e.g. the brand-coverage
    # report) can exclude products that aren't actually shown on the page. The
    # flag is deterministic and set to False by default so consumers can rely on
    # it being present.
    hidden_ids = extract_hidden_item_ids(html or "")
    for key in ("listings", "other_promotions"):
        for row in data.get(key) or []:
            if not isinstance(row, dict):
                continue
            iid = (row.get("item_id") or "").strip()
            row["hidden"] = bool(iid and iid in hidden_ids)

    return data
