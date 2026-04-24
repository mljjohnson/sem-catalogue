#!/usr/bin/env python3
"""
Refresh backend/data/edit-urls.csv from crawler/partner-hubs endpoint and produce a
balanced unique-100 URL sample across Team/Category.

Behavior:
1) Calls API (default: /sem-api/partner-hubs/list-pages).
2) Extracts production_url values as the refreshed URL universe.
3) Rebuilds edit-urls.csv using existing metadata where URL matches.
4) Writes a backup before overwrite.
5) Writes backend/data/edit-urls.unique-100.csv with unique 100 URLs sampled
   across Team/Category buckets.
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import os
import sys
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Tuple
from urllib.parse import urlparse, urlunparse

import requests
import httpx

# Ensure backend/app imports work when run as script from backend/
backend_dir = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(backend_dir))

from app.config.partner_hub_mapping import convert_partner_hub_url_to_production
from app.api.partner_hubs import PARTNER_HUB_ENDPOINTS


REQUIRED_COLUMNS = [
    "URL",
    "URL Status Code from JO",
    "Page Name",
    "Page Type",
    "Category",
    "Team",
    "Priority",
]


def normalize_url(url: str) -> str:
    """Normalize URL for matching while preserving query params."""
    raw = (url or "").strip()
    if not raw:
        return ""
    try:
        p = urlparse(raw)
        scheme = (p.scheme or "https").lower()
        host = p.netloc.lower()
        path = p.path.rstrip("/") or "/"
        # Keep query exactly; drop fragments.
        return urlunparse((scheme, host, path, "", p.query, ""))
    except Exception:
        return raw.rstrip("/")


def _title_from_slug(slug: str) -> str:
    return " ".join([part for part in slug.replace("-", " ").split()]).strip()


def infer_metadata_from_url(url: str) -> Dict[str, str]:
    """
    Infer lightweight metadata when CSV has no existing row for a URL.
    Produces Team, Category, and Page Name to avoid Unknown-only sampling.
    """
    out = {"Page Name": "", "Category": "", "Team": ""}
    try:
        p = urlparse(url)
        host = (p.netloc or "").lower().replace("www.", "")
        segs = [s for s in (p.path or "").split("/") if s]

        # Page name from trailing path segment
        if segs:
            out["Page Name"] = _title_from_slug(segs[-1])

        # Forbes Advisor patterns (including prefixed routes like /l/advisor/*, /m/advisor/*)
        if host.endswith("forbes.com"):
            prefix_routes = {"l", "m", "b", "uk", "ca", "v1", "v1b", "native"}

            if len(segs) >= 2 and segs[0] == "advisor":
                vertical = segs[1]
                out["Category"] = f"/{vertical}/"
                out["Team"] = _title_from_slug(vertical)
            elif len(segs) >= 3 and segs[0] in prefix_routes and segs[1] == "advisor":
                vertical = segs[2]
                out["Category"] = f"/{vertical}/"
                out["Team"] = _title_from_slug(vertical)
            elif len(segs) >= 2 and segs[0] in prefix_routes and segs[1] == "health":
                out["Category"] = "/health/"
                out["Team"] = "Health"
            elif len(segs) >= 1 and segs[0] == "health":
                out["Category"] = "/health/"
                out["Team"] = "Health"
            elif len(segs) >= 1:
                out["Category"] = f"/{segs[0]}/"
                out["Team"] = _title_from_slug(segs[0])
        elif host.endswith("forbeshealth.com"):
            out["Category"] = "/health/"
            out["Team"] = "Health"
        elif host.endswith("expertise.com"):
            out["Category"] = "/expertise/"
            out["Team"] = "Expertise"
        elif host.endswith("dollargeek.com"):
            out["Category"] = "/dollargeek/"
            out["Team"] = "DollarGeek"
        elif host.endswith("gorenewalbyandersen.com"):
            out["Category"] = "/home-improvement/"
            out["Team"] = "Home Improvement"
        elif host.endswith("carshieldplans.com"):
            out["Category"] = "/carshield/"
            out["Team"] = "CarShield"
        elif segs:
            out["Category"] = f"/{segs[0]}/"
            out["Team"] = _title_from_slug(segs[0])
    except Exception:
        pass
    return out


def read_csv_rows(path: Path) -> List[Dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        rows = list(reader)
    return rows


def write_csv_rows(path: Path, rows: List[Dict[str, str]], columns: List[str]) -> None:
    with path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=columns)
        writer.writeheader()
        for row in rows:
            writer.writerow({k: row.get(k, "") for k in columns})


def fetch_pages(api_url: str, access_token: str | None = None) -> List[Dict]:
    params = {}
    if access_token:
        params["access"] = access_token
    resp = requests.get(api_url, params=params, timeout=120)
    resp.raise_for_status()
    data = resp.json()
    pages = data.get("pages", []) if isinstance(data, dict) else []
    if not isinstance(pages, list):
        raise RuntimeError("Unexpected API response: 'pages' is not a list")
    return pages


async def _fetch_one_partner_hub(
    client: httpx.AsyncClient, endpoint: str, token: str
) -> List[Dict]:
    try:
        resp = await client.get(endpoint, params={"access": token}, timeout=40.0)
        resp.raise_for_status()
        payload = resp.json()
        pages = payload.get("pages", []) if isinstance(payload, dict) else []
        return pages if isinstance(pages, list) else []
    except Exception:
        return []


async def fetch_pages_direct_from_partner_hubs(token: str) -> List[Dict]:
    """Fallback path when /partner-hubs/list-pages endpoint errors."""
    all_pages: List[Dict] = []
    async with httpx.AsyncClient(follow_redirects=True) as client:
        tasks = [_fetch_one_partner_hub(client, ep, token) for ep in PARTNER_HUB_ENDPOINTS]
        results = await asyncio.gather(*tasks)
    for page_list in results:
        for p in page_list:
            original_url = p.get("url", "")
            all_pages.append(
                {
                    "url": original_url,
                    "production_url": convert_partner_hub_url_to_production(original_url),
                    "publishedDate": p.get("publishedDate"),
                    "lastModifiedDate": p.get("lastModifiedDate"),
                    "postId": p.get("postId"),
                }
            )
    return all_pages


def choose_source_url(page: Dict) -> str:
    # Prefer production URL from mapping endpoint.
    return (
        page.get("production_url")
        or page.get("url")
        or ""
    )


def rebuild_rows(existing_rows: List[Dict[str, str]], refreshed_urls: List[str]) -> List[Dict[str, str]]:
    """Build fresh rows by URL set, preserving metadata from existing CSV where possible."""
    by_norm: Dict[str, Dict[str, str]] = {}
    for row in existing_rows:
        u = normalize_url(row.get("URL", ""))
        if u and u not in by_norm:
            by_norm[u] = row

    out: List[Dict[str, str]] = []
    seen = set()
    for url in refreshed_urls:
        n = normalize_url(url)
        if not n or n in seen:
            continue
        seen.add(n)
        base = by_norm.get(n, {})
        inferred = infer_metadata_from_url(url)
        out.append(
            {
                "URL": url,
                "URL Status Code from JO": base.get("URL Status Code from JO", ""),
                "Page Name": base.get("Page Name", "") or inferred.get("Page Name", ""),
                "Page Type": base.get("Page Type", ""),
                "Category": base.get("Category", "") or inferred.get("Category", ""),
                "Team": base.get("Team", "") or inferred.get("Team", ""),
                "Priority": base.get("Priority", "0"),
            }
        )
    return out


def balanced_unique_sample(rows: List[Dict[str, str]], n: int = 100) -> List[Dict[str, str]]:
    """
    Return up to n rows with unique URL, attempting to cover Team/Category buckets.
    """
    # Deduplicate by URL first
    unique_rows: List[Dict[str, str]] = []
    seen = set()
    for r in rows:
        nu = normalize_url(r.get("URL", ""))
        if nu and nu not in seen:
            seen.add(nu)
            unique_rows.append(r)

    if len(unique_rows) <= n:
        return unique_rows

    # Group by Team+Category
    groups: Dict[Tuple[str, str], List[Dict[str, str]]] = defaultdict(list)
    for r in unique_rows:
        team = (r.get("Team") or "Unknown").strip() or "Unknown"
        cat = (r.get("Category") or "Unknown").strip() or "Unknown"
        groups[(team, cat)].append(r)

    # Deterministic order for reproducibility
    sorted_keys = sorted(groups.keys(), key=lambda k: (k[0].lower(), k[1].lower()))

    selected: List[Dict[str, str]] = []
    selected_norm = set()

    # Pass 1: one per bucket (up to n)
    for key in sorted_keys:
        if len(selected) >= n:
            break
        candidate = groups[key][0]
        nu = normalize_url(candidate.get("URL", ""))
        if nu and nu not in selected_norm:
            selected.append(candidate)
            selected_norm.add(nu)

    # Pass 2: round-robin fill remainder across buckets
    if len(selected) < n:
        idx = {k: 1 for k in sorted_keys}  # start at second row per bucket
        made_progress = True
        while len(selected) < n and made_progress:
            made_progress = False
            for key in sorted_keys:
                if len(selected) >= n:
                    break
                pos = idx[key]
                if pos < len(groups[key]):
                    candidate = groups[key][pos]
                    idx[key] += 1
                    nu = normalize_url(candidate.get("URL", ""))
                    if nu and nu not in selected_norm:
                        selected.append(candidate)
                        selected_norm.add(nu)
                        made_progress = True

    return selected[:n]


def main() -> int:
    parser = argparse.ArgumentParser(description="Refresh edit-urls.csv from crawler endpoint and sample unique 100.")
    parser.add_argument(
        "--api-url",
        default="http://localhost:8082/sem-api/partner-hubs/list-pages",
        help="Crawler endpoint URL returning {pages:[...]}",
    )
    parser.add_argument(
        "--csv",
        default=str(Path(__file__).resolve().parents[1] / "data" / "edit-urls.csv"),
        help="Path to edit-urls.csv",
    )
    parser.add_argument(
        "--sample-size",
        type=int,
        default=100,
        help="Number of unique URLs to sample",
    )
    parser.add_argument(
        "--access-token",
        default=os.getenv("PARTNERS_HUB_ACCESS_TOKEN"),
        help="Optional token for partner-hubs endpoint",
    )
    args = parser.parse_args()

    csv_path = Path(args.csv).resolve()
    if not csv_path.exists():
        print(f"[ERROR] CSV not found: {csv_path}")
        return 1

    print(f"[INFO] Reading CSV: {csv_path}")
    existing_rows = read_csv_rows(csv_path)

    print(f"[INFO] Fetching pages from API: {args.api_url}")
    try:
        pages = fetch_pages(args.api_url, access_token=args.access_token)
    except Exception as e:
        print(f"[WARN] API fetch failed: {e}")
        if not args.access_token:
            print("[ERROR] Fallback requires PARTNERS_HUB_ACCESS_TOKEN (or --access-token).")
            return 1
        print("[INFO] Falling back to direct Partner Hubs fetch...")
        pages = asyncio.run(fetch_pages_direct_from_partner_hubs(args.access_token))
    refreshed_urls = [choose_source_url(p) for p in pages]
    refreshed_urls = [u for u in refreshed_urls if u]

    # Dedup refreshed URL list
    dedup_urls: List[str] = []
    seen = set()
    for u in refreshed_urls:
        nu = normalize_url(u)
        if nu and nu not in seen:
            seen.add(nu)
            dedup_urls.append(u)

    print(f"[INFO] API pages: {len(pages)} | unique URLs: {len(dedup_urls)}")
    if not dedup_urls:
        print("[ERROR] No URLs returned from endpoint.")
        return 1

    updated_rows = rebuild_rows(existing_rows, dedup_urls)

    # Backup old CSV
    ts = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
    backup_path = csv_path.with_name(f"{csv_path.stem}.backup.{ts}{csv_path.suffix}")
    csv_path.replace(backup_path)
    print(f"[INFO] Backup created: {backup_path}")

    # Write updated CSV to original path
    write_csv_rows(csv_path, updated_rows, REQUIRED_COLUMNS)
    print(f"[INFO] Updated CSV written: {csv_path} ({len(updated_rows)} rows)")

    # Create unique sample
    sample_rows = balanced_unique_sample(updated_rows, n=args.sample_size)
    sample_path = csv_path.with_name(f"{csv_path.stem}.unique-{args.sample_size}{csv_path.suffix}")
    write_csv_rows(sample_path, sample_rows, REQUIRED_COLUMNS)
    print(f"[INFO] Sample CSV written: {sample_path} ({len(sample_rows)} rows)")

    # Print quick bucket summary
    bucket = defaultdict(int)
    for r in sample_rows:
        bucket[((r.get("Team") or "Unknown").strip() or "Unknown", (r.get("Category") or "Unknown").strip() or "Unknown")] += 1
    print("[INFO] Sample distribution (Team, Category -> count):")
    for k in sorted(bucket.keys()):
        print(f"  - {k[0]} | {k[1]} -> {bucket[k]}")

    return 0


if __name__ == "__main__":
    sys.exit(main())

