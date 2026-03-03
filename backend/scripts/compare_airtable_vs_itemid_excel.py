#!/usr/bin/env python3
"""
Compare Airtable URLs vs item_id Excel. Output: Airtable URLs that are NOT in the Excel.

Usage:
  cd backend
  python scripts/compare_airtable_vs_itemid_excel.py data/exports/products_with_ids_20260219_191136.xlsx
"""
import sys
from pathlib import Path

backend_dir = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(backend_dir))


def normalize_url(url: str) -> str:
    """Same logic as scheduled_airtable_sync_optimized.py"""
    if not url:
        return ""
    from urllib.parse import urlparse, urlunparse, parse_qs
    url = url.strip()
    if not url.startswith(("http://", "https://")):
        url = "https://" + url
    parsed = urlparse(url)
    query_params = parse_qs(parsed.query)
    has_check_b = "check" in query_params and query_params["check"] == ["b"]
    new_query = "check=b" if has_check_b else ""
    normalized = urlunparse((
        "http",
        parsed.netloc.lower(),
        parsed.path.rstrip("/"),
        "",
        new_query,
        "",
    ))
    if normalized.startswith("http://forbes.com"):
        normalized = normalized.replace("http://forbes.com", "http://www.forbes.com")
    return normalized


def main() -> None:
    import pandas as pd

    excel_path = backend_dir / "data" / "exports" / "products_with_ids_20260219_191136.xlsx"
    if len(sys.argv) > 1:
        excel_path = Path(sys.argv[1])
        if not excel_path.is_absolute():
            excel_path = backend_dir / excel_path

    if not excel_path.exists():
        print(f"Error: Excel not found: {excel_path}")
        sys.exit(1)

    # 1. Load Excel page_urls
    df = pd.read_excel(excel_path, engine="openpyxl")
    col_map = {c.lower().replace(" ", "_"): c for c in df.columns}
    url_col = None
    for key in ("page_url", "url", "landing_page"):
        if key in col_map:
            url_col = col_map[key]
            break
    if not url_col:
        print(f"Error: No URL column in Excel. Columns: {list(df.columns)}")
        sys.exit(1)

    excel_urls = set()
    for v in df[url_col].dropna().astype(str):
        u = str(v).strip()
        if u:
            excel_urls.add(normalize_url(u))
    print(f"Excel: {len(excel_urls)} unique normalized URLs")

    # 2. Fetch Airtable URLs
    try:
        from app.services.airtable import airtable_service
    except Exception as e:
        print(f"Error: Could not load Airtable service: {e}")
        sys.exit(1)

    if airtable_service is None:
        print("Error: Airtable not configured (AIRTABLE_PAT missing)")
        sys.exit(1)

    records = airtable_service.fetch_all_records()
    airtable_urls = set()
    for rec in records:
        lp = rec.get("landing_page")
        if lp:
            airtable_urls.add(normalize_url(lp))
        if rec.get("new_cms_variant"):
            cms = rec.get("new_cms_url")
            if cms:
                airtable_urls.add(normalize_url(cms))
    print(f"Airtable: {len(airtable_urls)} unique normalized URLs")

    # 3. Missing in Excel
    missing = sorted(airtable_urls - excel_urls)
    print(f"\nAirtable URLs NOT in Excel: {len(missing)}")
    for u in missing:
        print(u)

    # Save to file
    out_path = backend_dir / "data" / "exports" / "airtable_urls_missing_from_itemid_excel.txt"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with open(out_path, "w") as f:
        f.write("\n".join(missing))
    print(f"\nSaved to: {out_path}")


if __name__ == "__main__":
    main()
