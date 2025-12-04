#!/usr/bin/env python3
"""
Compare affiliate_link values between base URLs and their ?check=b CMS variants.

For each SEM page where:
  - url CONTAINS '?check=b'
  - airtable_id IS NOT NULL

We:
  1. Derive the corresponding base URL (same path, without ?check=b).
  2. Find the matching base URL in SEM inventory (by normalized URL).
  3. Load the latest PageAIExtract.data for both base and CMS variant.
  4. Extract all affiliate_link values from listings + other_promotions.
  5. Compare the sets of affiliate links and report differences.

Outputs:
  - Console summary of all base vs CMS pairs where affiliate links differ.
  - Optional CSV/Excel export under backend/data/exports/.
"""

import sys
from pathlib import Path
from typing import Dict, Any, List, Optional, Tuple, Set
from urllib.parse import urlparse, parse_qs, urlunparse, parse_qsl

# Add backend to path
backend_dir = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(backend_dir))

from loguru import logger
import pandas as pd

from app.models.db import get_session
from app.models.tables import PageSEMInventory, PageAIExtract
from app.utils.canonical import normalize_url


def get_base_url_from_cms_variant(cms_url: str) -> str:
    """
    Given a CMS variant URL with ?check=b, derive the corresponding base URL
    by removing the ?check=b query parameter and normalizing.
    """
    parsed = urlparse(cms_url)
    query_params = parse_qs(parsed.query)

    # Remove 'check=b' while preserving any other params (rare, but be safe)
    if "check" in query_params and query_params["check"] == ["b"]:
        del query_params["check"]

    # Rebuild query string without check=b
    if query_params:
        # Flatten query back to string
        query_str_parts = []
        for key, values in query_params.items():
            for v in values:
                query_str_parts.append(f"{key}={v}")
        new_query = "&".join(query_str_parts)
    else:
        new_query = ""

    base_url = urlunparse(
        (
            parsed.scheme,
            parsed.netloc,
            parsed.path,
            parsed.params,
            new_query,
            parsed.fragment,
        )
    )
    # Normalize trailing slash etc. via canonical normalize_url
    # but we return the original scheme/host/path form for reporting
    return base_url


def extract_affiliate_links_from_data(data: Dict[str, Any]) -> List[str]:
    """
    Extract affiliate_link values from listings and other_promotions in AI extract data.
    """
    if not isinstance(data, dict):
        return []

    links: List[str] = []

    listings = data.get("listings", []) or []
    for listing in listings:
        if isinstance(listing, dict):
            aff = listing.get("affiliate_link") or ""
            if aff:
                links.append(aff)

    promos = data.get("other_promotions", []) or []
    for promo in promos:
        if isinstance(promo, dict):
            aff = promo.get("affiliate_link") or ""
            if aff:
                links.append(aff)

    return links


def get_latest_extract_by_page_id(session, page_id: str) -> Optional[PageAIExtract]:
    """
    Get the latest PageAIExtract row for a given page_id.
    """
    return (
        session.query(PageAIExtract)
        .filter(PageAIExtract.page_id == page_id)
        .order_by(PageAIExtract.id.desc())
        .first()
    )


def compare_affiliate_links(
    base_links: List[str], cms_links: List[str]
) -> Tuple[Set[str], Set[str], List[Dict[str, Any]]]:
    """
    Compare affiliate links from base and CMS variant.

    Returns:
      - links_only_in_base (present only in base extraction)
      - links_only_in_cms (present only in CMS extraction)
      - query_param_diffs: list of dicts describing cases where
        base and CMS share the same host+path but have different query
        parameter counts or names (e.g., base has 4 params, CMS has 2).
    """
    base_set = set([l for l in base_links if l])
    cms_set = set([l for l in cms_links if l])

    only_in_base = base_set - cms_set
    only_in_cms = cms_set - base_set

    # For links that look like the "same" destination (same host+path)
    # but possibly different query params, compare query structures.
    # This is where cases like data-url vs href (2 params vs 4 params)
    # will show up when the LLM picked different underlying URLs.
    def group_by_host_path(links: Set[str]) -> Dict[Tuple[str, str, str], List[str]]:
        groups: Dict[Tuple[str, str, str], List[str]] = {}
        for url in links:
            try:
                p = urlparse(url)
                key = (p.scheme.lower(), p.netloc.lower(), p.path)
                groups.setdefault(key, []).append(url)
            except Exception:
                continue
        return groups

    base_groups = group_by_host_path(base_set)
    cms_groups = group_by_host_path(cms_set)

    query_param_diffs: List[Dict[str, Any]] = []

    # For each host+path that exists in both base and CMS extractions,
    # compare all combinations of URLs under that key.
    for key in base_groups.keys() & cms_groups.keys():
        base_urls_for_key = base_groups.get(key, [])
        cms_urls_for_key = cms_groups.get(key, [])

        for b_url in base_urls_for_key:
            for c_url in cms_urls_for_key:
                try:
                    pb = urlparse(b_url)
                    pc = urlparse(c_url)
                    base_params = parse_qsl(pb.query, keep_blank_values=True)
                    cms_params = parse_qsl(pc.query, keep_blank_values=True)

                    base_param_names = sorted({k for k, _ in base_params})
                    cms_param_names = sorted({k for k, _ in cms_params})

                    base_count = len(base_params)
                    cms_count = len(cms_params)

                    if base_count != cms_count or base_param_names != cms_param_names:
                        query_param_diffs.append(
                            {
                                "host": key[1],
                                "path": key[2],
                                "base_url": b_url,
                                "cms_url": c_url,
                                "base_query_param_count": base_count,
                                "cms_query_param_count": cms_count,
                                "base_param_names": base_param_names,
                                "cms_param_names": cms_param_names,
                            }
                        )
                except Exception:
                    continue

    return only_in_base, only_in_cms, query_param_diffs


def main(export: bool = True) -> None:
    print("=" * 80)
    print(" Compare affiliate_link values between base URLs and ?check=b variants")
    print("=" * 80)

    with get_session() as session:
        # 1. Get all CMS variant URLs (?check=b) from SEM inventory with Airtable IDs
        print("\n📋 Step 1: Loading CMS variant URLs from database...")
        cms_pages: List[Tuple[str, str, str]] = (
            session.query(
                PageSEMInventory.page_id,
                PageSEMInventory.url,
                PageSEMInventory.canonical_url,
            )
            .filter(
                PageSEMInventory.url.ilike("%?check=b%"),
                PageSEMInventory.airtable_id.isnot(None),
            )
            .distinct()
            .all()
        )

        print(f"   ✅ Found {len(cms_pages)} CMS variant URLs (?check=b) with Airtable IDs")

        if not cms_pages:
            print("\n❌ No CMS variant URLs found; nothing to compare.")
            return

        # 2. Build lookup of normalized DB URLs to (url, page_id)
        print("\n📋 Step 2: Building normalized URL lookup for all SEM pages...")
        all_pages: List[Tuple[str, str]] = (
            session.query(PageSEMInventory.page_id, PageSEMInventory.url)
            .filter(PageSEMInventory.airtable_id.isnot(None))
            .all()
        )

        normalized_to_pages: Dict[str, List[Tuple[str, str]]] = {}
        for page_id, url in all_pages:
            norm = normalize_url(url)
            normalized_to_pages.setdefault(norm, []).append((url, page_id))

        print(f"   📊 Total SEM pages with Airtable IDs: {len(all_pages)}")

        # 3. For each CMS variant, find base URL page and compare affiliate links
        print("\n📋 Step 3: Comparing base vs CMS variant affiliate links...")
        comparisons: List[Dict[str, Any]] = []
        pairs_checked = 0
        pairs_with_differences = 0
        pairs_missing_base = 0
        pairs_missing_extract = 0

        for idx, (cms_page_id, cms_url, cms_canonical) in enumerate(cms_pages, start=1):
            base_candidate = get_base_url_from_cms_variant(cms_url)
            norm_base = normalize_url(base_candidate)

            base_candidates = normalized_to_pages.get(norm_base)
            if not base_candidates:
                pairs_missing_base += 1
                continue

            # Use the first base candidate
            base_url, base_page_id = base_candidates[0]
            pairs_checked += 1

            # Get latest extracts
            cms_extract = get_latest_extract_by_page_id(session, cms_page_id)
            base_extract = get_latest_extract_by_page_id(session, base_page_id)

            if not cms_extract or not base_extract:
                pairs_missing_extract += 1
                continue

            cms_links = extract_affiliate_links_from_data(cms_extract.data or {})
            base_links = extract_affiliate_links_from_data(base_extract.data or {})

            only_in_base, only_in_cms, query_param_diffs = compare_affiliate_links(
                base_links, cms_links
            )
            has_diff = bool(only_in_base or only_in_cms)

            if has_diff:
                pairs_with_differences += 1

            comparisons.append(
                {
                    "cms_url": cms_url,
                    "cms_page_id": cms_page_id,
                    "base_url": base_url,
                    "base_page_id": base_page_id,
                    "cms_canonical": cms_canonical,
                    "base_candidate": base_candidate,
                    "normalized_base": norm_base,
                    "base_links_count": len(base_links),
                    "cms_links_count": len(cms_links),
                    "only_in_base_count": len(only_in_base),
                    "only_in_cms_count": len(only_in_cms),
                    "only_in_base": list(only_in_base),
                    "only_in_cms": list(only_in_cms),
                    "query_param_diffs": query_param_diffs,
                    "has_difference": has_diff,
                }
            )

            if idx % 20 == 0:
                print(
                    f"   Progress: {idx}/{len(cms_pages)} CMS URLs processed "
                    f"(pairs checked: {pairs_checked}, diffs: {pairs_with_differences})"
                )

        # 4. Report results
        print("\n📋 Step 4: Reporting results...")
        print(f"   • CMS variant URLs considered: {len(cms_pages)}")
        print(f"   • Pairs with matching base URL: {pairs_checked}")
        print(f"   • Pairs with NO base URL match: {pairs_missing_base}")
        print(f"   • Pairs missing AI extract (base or CMS): {pairs_missing_extract}")
        print(f"   • Pairs with affiliate_link differences: {pairs_with_differences}")

        # Print a concise list of differing pairs
        if pairs_with_differences:
            print("\n📋 Base vs CMS variant pairs with affiliate_link differences:")
            for row in comparisons:
                if not row["has_difference"]:
                    continue
                qp_diffs = row.get("query_param_diffs") or []
                print(
                    f"\n🔀 Base vs CMS difference:"
                    f"\n   Base URL: {row['base_url']}"
                    f"\n   CMS URL:  {row['cms_url']}"
                    f"\n   Base links: {row['base_links_count']} | CMS links: {row['cms_links_count']}"
                    f"\n   Only in base: {row['only_in_base_count']} | Only in CMS: {row['only_in_cms_count']}"
                    f"\n   Query-param diff entries: {len(qp_diffs)}"
                )
                # For quick inspection, show up to 2 query-param diff examples
                for idx, qpd in enumerate(qp_diffs[:2], start=1):
                    print(
                        f"     ↪ Param diff #{idx} for host={qpd.get('host')} path={qpd.get('path')}:"
                        f"\n        Base params ({qpd.get('base_query_param_count')}): {qpd.get('base_param_names')}"
                        f"\n        CMS  params ({qpd.get('cms_query_param_count')}): {qpd.get('cms_param_names')}"
                    )

        # 5. Optional export
        if export and comparisons:
            output_dir = backend_dir / "data" / "exports"
            output_dir.mkdir(parents=True, exist_ok=True)
            df = pd.DataFrame(comparisons)

            from datetime import datetime

            ts = datetime.now().strftime("%Y%m%d_%H%M%S")
            csv_path = output_dir / f"compare_checkb_affiliate_links_{ts}.csv"
            xlsx_path = output_dir / f"compare_checkb_affiliate_links_{ts}.xlsx"

            df.to_csv(csv_path, index=False)
            df.to_excel(xlsx_path, index=False, engine="openpyxl")

            print("\n📁 Exported comparison results:")
            print(f"   • CSV:  {csv_path}")
            print(f"   • XLSX: {xlsx_path}")

    print("\n" + "=" * 80)
    print(" DONE")
    print("=" * 80)


if __name__ == "__main__":
    main()


