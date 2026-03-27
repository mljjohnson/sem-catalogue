"""
Check session data for a specific URL from BigQuery.
Usage: python -m scripts.check_url_sessions
"""
import sys
from pathlib import Path

# Add backend to path
sys.path.insert(0, str(Path(__file__).parent.parent))

from app.core.config import settings
from app.services.bigquery_page_views import BigQueryPageViews, sessions_bigquery_project_id
from app.utils.canonical import normalize_url


def check_url_sessions(url: str):
    """Check session data for a specific URL."""
    print(f"\n{'='*80}")
    print(f"Checking session data for URL:")
    print(f"  Original: {url}")
    
    # Normalize the URL
    normalized = normalize_url(url)
    print(f"  Normalized: {normalized}")
    
    # Extract the path (what BigQuery stores) and strip trailing slash
    path = normalized.replace("https://www.forbes.com", "").replace("https://www.dollargeek.com", "").replace("https://www.expertise.com", "").rstrip('/')
    print(f"  Path (for BigQuery): {path}")
    print(f"{'='*80}\n")
    
    # Initialize BigQuery service
    print("Initializing BigQuery connection...")
    bq_service = BigQueryPageViews(
        project_id=sessions_bigquery_project_id(),
        credentials_path=settings.google_application_credentials,
    )
    
    # Get all session data from BigQuery
    print("Fetching all session data from BigQuery (this may take a moment)...\n")
    df = bq_service.run_page_views_analysis()
    
    print(f"Total records from BigQuery (normalized): {len(df):,}\n")
    
    # Check for potential duplicates (URLs that differ only by trailing slash)
    print("Checking for duplicate URLs (with/without trailing slash)...")
    
    # Gold-only debug query (partition_date). If BQ_SESSIONS_SOURCE=silver, use Gold for this slice or align table/date column manually.
    raw_query = """
    SELECT 
      'health' AS property,
      CASE 
        WHEN STRPOS(visit_page, '?') > 0 THEN SUBSTR(visit_page, 1, STRPOS(visit_page, '?') - 1)
        ELSE visit_page
      END AS visit_page,
      COUNT(DISTINCT session_id) AS sessions
    FROM
      `fm-gold-layer.fm_health_reporting.00_reports_fm_hea_page_views`
    WHERE
      partition_date > DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
      AND visit_page LIKE '%/l/%'
    GROUP BY ALL
    """
    
    raw_df = bq_service.run_query(raw_query)
    
    # Find URLs that have both trailing slash and non-trailing slash versions
    raw_df['path_normalized'] = raw_df['visit_page'].str.rstrip('/')
    duplicates = raw_df.groupby(['property', 'path_normalized']).size()
    duplicates = duplicates[duplicates > 1]
    
    if len(duplicates) > 0:
        print(f"⚠️  FOUND {len(duplicates)} URLs with trailing slash duplicates:\n")
        for (prop, path_norm), count in duplicates.head(10).items():
            matches = raw_df[(raw_df['property'] == prop) & (raw_df['path_normalized'] == path_norm)]
            print(f"  {prop}: {path_norm}")
            for _, row in matches.iterrows():
                print(f"    → '{row['visit_page']}' ({row['sessions']:,} sessions)")
            total_sessions = matches['sessions'].sum()
            print(f"    TOTAL: {total_sessions:,} sessions (normalized)\n")
    else:
        print("✓ No trailing slash duplicates found\n")
    
    # Check specifically for the target URL in raw data
    print(f"\nChecking raw data for target URL: {path}")
    target_in_raw = raw_df[raw_df['path_normalized'] == path]
    if len(target_in_raw) > 1:
        print(f"⚠️  TARGET URL HAS DUPLICATES IN RAW DATA:")
        for _, row in target_in_raw.iterrows():
            print(f"    → '{row['visit_page']}' ({row['sessions']:,} sessions)")
        print(f"    TOTAL: {target_in_raw['sessions'].sum():,} sessions (normalized)")
    else:
        print(f"✓ Target URL has no trailing slash duplicate")
    
    print(f"\n{'='*80}\n")
    
    # Try to find exact match
    exact_match = df[df['visit_page'] == path]
    
    if not exact_match.empty:
        print(f"✅ FOUND EXACT MATCH")
        for _, row in exact_match.iterrows():
            print(f"   Property: {row['property']}")
            print(f"   Path: {row['visit_page']}")
            print(f"   Sessions: {row['sessions']:,}")
            print(f"   Status: {row['live']}")
            print()
    else:
        print(f"❌ NO EXACT MATCH FOUND for path: {path}\n")
        
        # Try to find similar URLs
        print(f"Searching for similar paths...")
        
        # Try with trailing slash removed
        path_no_slash = path.rstrip('/')
        similar = df[df['visit_page'].str.contains(path_no_slash, case=False, na=False)]
        
        if not similar.empty:
            print(f"\nFound {len(similar)} similar path(s):")
            for _, row in similar.head(10).iterrows():  # Show max 10
                print(f"  {row['property']}: {row['visit_page']} → {row['sessions']:,} sessions")
        else:
            # Try just the last part of the path
            last_segment = path.split('/')[-1] or path.split('/')[-2]
            if last_segment:
                print(f"\nSearching for paths containing: '{last_segment}'")
                similar = df[df['visit_page'].str.contains(last_segment, case=False, na=False)]
                
                if not similar.empty:
                    print(f"\nFound {len(similar)} path(s) with '{last_segment}':")
                    for _, row in similar.head(10).iterrows():
                        print(f"  {row['property']}: {row['visit_page']} → {row['sessions']:,} sessions")
                else:
                    print("\nNo similar paths found in BigQuery data.")
    
    print(f"\n{'='*80}\n")


if __name__ == "__main__":
    # The URL to check
    target_url = "https://www.forbes.com/health/l/best-sleep-supplements/"
    
    # Allow override from command line
    if len(sys.argv) > 1:
        target_url = sys.argv[1]
    
    check_url_sessions(target_url)

