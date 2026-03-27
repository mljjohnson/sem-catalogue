#!/usr/bin/env python3
"""
Compare pages marked as updated by:
1. OLD: Crawler GraphQL (sandbox-crawler-alb) - CRAWLER_API_TOKEN
2. NEW: Partner Hubs API - PARTNERS_HUB_ACCESS_TOKEN

Runs for specified dates and reports:
- Total pages per source per date
- SEM pages (URL contains /l/) vs SEO (non-SEM) breakdown
- URL comparison: in OLD only, in NEW only, in both
- Excel cross-check: --excel path to compare with partner hubs

Usage:
  python scripts/analyze_crawler_vs_partner_hubs.py
  python scripts/analyze_crawler_vs_partner_hubs.py --excel path/to/updates.xlsx
  python scripts/analyze_crawler_vs_partner_hubs.py --new-url http://localhost:8000/sem-api/partner-hubs/list-pages

Ensure the backend server is running for the NEW partner hubs API.
"""
import sys
import os
import argparse
import requests
import pandas as pd
from pathlib import Path

backend_dir = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(backend_dir))

# Load .env from backend dir or cwd
from dotenv import load_dotenv
for p in [backend_dir / ".env", backend_dir.parent / ".env", Path(".env")]:
    if p.exists():
        load_dotenv(p)
        break
else:
    load_dotenv()  # fallback to cwd

# Config
OLD_CRAWLER_URL = "http://sandbox-crawler-alb-567754458.us-east-1.elb.amazonaws.com/graphql"
DEFAULT_NEW_URL = "http://localhost:8081/sem-api/partner-hubs/list-pages"
DATES = ["2026-03-12", "2026-03-13", "2026-03-14", "2026-03-15", "2026-03-16", "2026-03-17"]


def is_sem_page(url: str) -> bool:
    """SEM pages typically have /l/ in the path."""
    return "/l/" in (url or "")


def normalize_url_for_compare(url: str) -> str:
    """Normalize URL for comparison (lowercase, strip, no trailing slash)."""
    if not url or not isinstance(url, str):
        return ""
    u = url.strip().lower().rstrip("/")
    u = u.replace("https://", "http://")
    if u.startswith("http://forbes.com"):
        u = u.replace("http://forbes.com", "http://www.forbes.com")
    return u


def load_urls_from_excel(path: str) -> list[str]:
    """Load URLs from Excel/CSV. Tries common URL column names."""
    path = Path(path)
    if not path.exists():
        return []
    url_cols = ("url", "URL", "landing_page", "DE: Landing Page", "Landing Page", "postUrl", "production_url")
    try:
        if path.suffix.lower() in (".csv",):
            df = pd.read_csv(path)
        else:
            df = pd.read_excel(path)
        cols_lower = {c.lower(): c for c in df.columns}
        for cand in url_cols:
            if cand.lower() in cols_lower:
                col = cols_lower[cand.lower()]
                urls = df[col].dropna().astype(str).str.strip()
                return [u for u in urls if u and (u.startswith("http") or "forbes.com" in u or "expertise.com" in u)]
    except Exception as e:
        print(f"  Excel load error: {e}")
    return []


SITE_NAMES = [
    "health", "advisor", "home", "usat", "ca", "au", "it", "india", "de", "uk",
    "betting", "expertise", "casino", "rba", "dream-advisor",
]


def fetch_old_crawler(date: str, first: int = 500, use_all_sites: bool = True, verbose: bool = False) -> list[dict]:
    """
    Fetch from old GraphQL crawler.
    Pass siteName=None, postType=None to get ALL pages (no filter).
    """
    token = os.getenv("CRAWLER_API_TOKEN")
    if not token:
        print("[X] CRAWLER_API_TOKEN not set")
        return []

    query = """
    query GetPosts($siteName: String, $postType: String, $postUrlContains: String, $lastModifiedPrefix: String, $first: Int!, $offset: Int!) {
        postsConnection(
            condition: {siteName: $siteName, postType: $postType},
            first: $first,
            offset: $offset,
            filter: {
                postUrl: { includesInsensitive: $postUrlContains },
                lastModifiedDate: { includesInsensitive: $lastModifiedPrefix }
            },
            orderBy: LAST_MODIFIED_DATE_DESC
        ) {
            nodes {
                postUrl
                publishedDate
                lastModifiedDate
            }
        }
    }
    """
    all_pages = []
    offset = 0
    while True:
        # Omit siteName and postType (don't send null) - matches user's working query
        variables = {
            "postUrlContains": None,
            "lastModifiedPrefix": date,
            "first": first,
            "offset": offset,
        }
        try:
            if verbose:
                print(f"  OLD crawler: requesting date={date} offset={offset} (siteName/postType=null)...")
            resp = requests.post(
                OLD_CRAWLER_URL,
                json={"query": query, "variables": variables},
                headers={"Content-Type": "application/json", "Authorization": token},
                timeout=120,
            )
            if verbose:
                print(f"  OLD crawler: status={resp.status_code} in {resp.elapsed.total_seconds():.1f}s")
            resp.raise_for_status()
            data = resp.json()
            if "errors" in data:
                print(f"  OLD crawler GraphQL errors for {date}: {data['errors']}")
                break
            conn = data.get("data", {}).get("postsConnection")
            if not conn:
                break
            nodes = conn.get("nodes", [])
            if not nodes:
                break
            for n in nodes:
                all_pages.append({
                    "url": n.get("postUrl"),
                    "publishedDate": n.get("publishedDate"),
                    "lastModifiedDate": n.get("lastModifiedDate"),
                })
            offset += len(nodes)
            if len(nodes) < first:
                break
        except Exception as e:
            print(f"  Old crawler error for {date}: {e}")
            break

    # Fallback: if null condition returns 0, try per-site (like check_updated_urls)
    if use_all_sites and len(all_pages) == 0:
        if verbose:
            print("  OLD crawler: null returned 0, trying per-site fallback...")
        for site in SITE_NAMES:
            try:
                variables = {
                    "siteName": site,
                    "postType": None,  # Try null for all post types
                    "postUrlContains": None,
                    "lastModifiedPrefix": date,
                    "first": first,
                    "offset": 0,
                }
                resp = requests.post(
                    OLD_CRAWLER_URL,
                    json={"query": query, "variables": variables},
                    headers={"Content-Type": "application/json", "Authorization": token},
                    timeout=120,
                )
                if resp.status_code != 200:
                    continue
                data = resp.json()
                if "errors" in data:
                    variables["postType"] = "SEM"  # Retry with SEM only
                    resp2 = requests.post(
                        OLD_CRAWLER_URL,
                        json={"query": query, "variables": variables},
                        headers={"Content-Type": "application/json", "Authorization": token},
                        timeout=120,
                    )
                    if resp2.status_code != 200:
                        continue
                    data = resp2.json()
                conn = data.get("data", {}).get("postsConnection")
                nodes = conn.get("nodes", []) if conn else []
                if nodes and verbose:
                    print(f"    site={site}: {len(nodes)} pages")
                if conn:
                    for n in nodes:
                        all_pages.append({
                            "url": n.get("postUrl"),
                            "publishedDate": n.get("publishedDate"),
                            "lastModifiedDate": n.get("lastModifiedDate"),
                        })
            except Exception:
                pass
        # Dedupe by URL
        seen = set()
        unique = []
        for p in all_pages:
            u = p.get("url")
            if u and u not in seen:
                seen.add(u)
                unique.append(p)
        all_pages = unique
    return all_pages


def fetch_new_partner_hubs_since(since_date: str, base_url: str) -> list[dict]:
    """Fetch from new partner hubs API (since = exact calendar day for date_field)."""
    token = os.getenv("PARTNERS_HUB_ACCESS_TOKEN")
    if not token:
        print("[X] PARTNERS_HUB_ACCESS_TOKEN not set")
        return []

    try:
        resp = requests.get(
            base_url,
            params={"access": token, "since": since_date, "date_field": "lastModifiedDate"},
            timeout=120,
        )
        resp.raise_for_status()
        data = resp.json()
        return data.get("pages", [])
    except Exception as e:
        print(f"  New partner hubs error: {e}")
        return []


def filter_pages_by_date(pages: list[dict], date: str) -> list[dict]:
    """Filter pages where lastModifiedDate starts with date (YYYY-MM-DD)."""
    return [p for p in pages if (p.get("lastModifiedDate") or "").startswith(date)]


def analyze_pages(pages: list[dict], source: str) -> dict:
    """Analyze SEM vs non-SEM for a list of pages."""
    urls = [p.get("url") or p.get("production_url") or "" for p in pages]
    sem = [u for u in urls if is_sem_page(u)]
    seo = [u for u in urls if u and not is_sem_page(u)]
    return {
        "total": len(pages),
        "sem": len(sem),
        "seo": len(seo),
    }


def _url_sets(pages: list[dict], use_production: bool = False) -> set[str]:
    """Build set of normalized URLs from pages. OLD uses postUrl; NEW uses production_url if available."""
    out = set()
    for p in pages:
        u = p.get("production_url") if use_production else p.get("url") or p.get("postUrl")
        if u:
            n = normalize_url_for_compare(u)
            if n:
                out.add(n)
    return out


def compare_urls(old_pages: list[dict], new_pages: list[dict]) -> dict:
    """Compare OLD vs NEW URLs. Returns in_old_only, in_new_only, in_both."""
    old_urls = _url_sets(old_pages, use_production=False)  # OLD has postUrl (production)
    new_urls = _url_sets(new_pages, use_production=True)   # NEW has production_url
    in_both = old_urls & new_urls
    in_old_only = old_urls - new_urls
    in_new_only = new_urls - old_urls
    return {
        "in_both": sorted(in_both),
        "in_old_only": sorted(in_old_only),
        "in_new_only": sorted(in_new_only),
        "count_both": len(in_both),
        "count_old_only": len(in_old_only),
        "count_new_only": len(in_new_only),
    }


def main():
    parser = argparse.ArgumentParser(description="Compare old crawler vs new partner hubs")
    parser.add_argument("--new-url", default=DEFAULT_NEW_URL, help="Partner hubs API URL")
    parser.add_argument("--access", help="Partner hubs access token (overrides env)")
    parser.add_argument("--excel", help="Path to Excel/CSV to cross-check URLs with partner hubs")
    parser.add_argument("--out", help="Write URL comparison lists to this directory (creates .txt files)")
    parser.add_argument("--verbose", "-v", action="store_true", help="Print crawler request details")
    args = parser.parse_args()
    new_url = args.new_url
    verbose = getattr(args, "verbose", False)
    excel_path = getattr(args, "excel", None)
    out_dir = getattr(args, "out", None)
    if args.access:
        os.environ["PARTNERS_HUB_ACCESS_TOKEN"] = args.access

    print("=" * 80)
    print("CRAWLER vs PARTNER HUBS - UPDATED PAGES ANALYSIS")
    print("Dates: " + ", ".join(DATES))
    print("=" * 80)

    print("\nOLD crawler: CRAWLER_API_TOKEN")
    print("NEW partner hubs: PARTNERS_HUB_ACCESS_TOKEN")
    print("   URL:", new_url)
    print("   SEM pages = URL contains /l/")
    print()

    # Fetch new partner hubs once per date (API: since = exact day only), then merge
    new_all_pages: list[dict] = []
    seen_urls: set[str] = set()
    for d in sorted(DATES):
        batch = fetch_new_partner_hubs_since(d, new_url)
        for p in batch:
            u = (p.get("url") or p.get("production_url") or "").strip()
            if u and u not in seen_urls:
                seen_urls.add(u)
                new_all_pages.append(p)

    old_totals = {"total": 0, "sem": 0, "seo": 0}
    new_totals = {"total": 0, "sem": 0, "seo": 0}
    all_old_pages: list[dict] = []
    all_new_pages: list[dict] = []

    for date in DATES:
        print(f"\nDate: {date}")
        print("-" * 40)

        old_pages = fetch_old_crawler(date, verbose=verbose)
        old_stats = analyze_pages(old_pages, "old")
        print(f"  OLD (crawler):      {old_stats['total']:5d} total | SEM: {old_stats['sem']:5d} | SEO: {old_stats['seo']:5d}")

        new_pages = filter_pages_by_date(new_all_pages, date)
        new_stats = analyze_pages(new_pages, "new")
        print(f"  NEW (partner hubs): {new_stats['total']:5d} total | SEM: {new_stats['sem']:5d} | SEO: {new_stats['seo']:5d}")

        # URL comparison per date
        cmp = compare_urls(old_pages, new_pages)
        print(f"  URL comparison:     in both: {cmp['count_both']} | OLD only: {cmp['count_old_only']} | NEW only: {cmp['count_new_only']}")

        if out_dir:
            od = Path(out_dir)
            od.mkdir(parents=True, exist_ok=True)
            for name, urls in [("in_both", cmp["in_both"]), ("in_old_only", cmp["in_old_only"]), ("in_new_only", cmp["in_new_only"])]:
                (od / f"{date}_{name}.txt").write_text("\n".join(urls) if urls else "", encoding="utf-8")

        for k in ["total", "sem", "seo"]:
            old_totals[k] += old_stats[k]
            new_totals[k] += new_stats[k]
        all_old_pages.extend(old_pages)
        all_new_pages.extend(new_pages)

    # Overall URL comparison (deduplicated)
    old_urls_all = _url_sets(all_old_pages, use_production=False)
    new_urls_all = _url_sets(all_new_pages, use_production=True)
    in_both_all = old_urls_all & new_urls_all
    in_old_only_all = old_urls_all - new_urls_all
    in_new_only_all = new_urls_all - old_urls_all

    print("\n" + "=" * 80)
    print("TOTALS (all 6 dates combined)")
    print("=" * 80)
    print(f"  OLD (crawler):      {old_totals['total']:5d} total | SEM: {old_totals['sem']:5d} | SEO: {old_totals['seo']:5d}")
    print(f"  NEW (partner hubs): {new_totals['total']:5d} total | SEM: {new_totals['sem']:5d} | SEO: {new_totals['seo']:5d}")
    print()
    print("URL comparison (unique URLs across all 6 days):")
    print(f"  in both:    {len(in_both_all)}")
    print(f"  OLD only:   {len(in_old_only_all)}")
    print(f"  NEW only:   {len(in_new_only_all)}")
    print()

    if out_dir:
        od = Path(out_dir)
        od.mkdir(parents=True, exist_ok=True)
        for name, urls in [
            ("overall_in_both", sorted(in_both_all)),
            ("overall_in_old_only", sorted(in_old_only_all)),
            ("overall_in_new_only", sorted(in_new_only_all)),
        ]:
            (od / f"{name}.txt").write_text("\n".join(urls) if urls else "", encoding="utf-8")
        print(f"  Wrote URL lists to {od.absolute()}")
        print()

    # Excel cross-check
    if excel_path:
        excel_urls = load_urls_from_excel(excel_path)
        print("=" * 80)
        print("EXCEL CROSS-CHECK (vs Partner Hubs)")
        print("=" * 80)
        print(f"  Excel file: {excel_path}")
        print(f"  URLs loaded from Excel: {len(excel_urls)}")
        if excel_urls:
            excel_set = {normalize_url_for_compare(u) for u in excel_urls if normalize_url_for_compare(u)}
            ph_set = new_urls_all  # partner hubs production URLs
            matches = excel_set & ph_set
            print(f"  Matching partner hubs (production URLs): {len(matches)} / {len(excel_set)} ({100 * len(matches) / len(excel_set):.1f}%)")
            if out_dir:
                (Path(out_dir) / "excel_matching.txt").write_text("\n".join(sorted(matches)), encoding="utf-8")
                (Path(out_dir) / "excel_not_matching.txt").write_text("\n".join(sorted(excel_set - ph_set)), encoding="utf-8")
                print(f"  Wrote excel_matching.txt and excel_not_matching.txt to {out_dir}")
        else:
            print("  No valid URLs found in Excel (check column names: url, URL, landing_page, etc.)")
        print()

    print("Note: Partner Hubs list-pages 'since' matches that calendar day only (date_field);")
    print("      crawler lastModifiedPrefix matches date prefix (e.g. 2026-03-10 matches 2026-03-10T...)")
    print()


if __name__ == "__main__":
    main()
