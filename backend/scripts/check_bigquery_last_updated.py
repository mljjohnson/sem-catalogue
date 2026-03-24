"""
Check the last partition_date (most recent data) for each BigQuery dataset.
Run from backend: python scripts/check_bigquery_last_updated.py
"""

import os
import sys

# Add backend to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.services.bigquery_page_views import BigQueryPageViews

TABLES = [
    ("advisor", "fm-gold-layer.fm_advisor_reporting.00_reports_fm_adv_page_views"),
    ("home", "fm-gold-layer.fm_home_reporting.00_reports_fm_hom_page_views"),
    ("health", "fm-gold-layer.fm_health_reporting.00_reports_fm_hea_page_views"),
    ("betting", "fm-gold-layer.fm_betting_reporting.00_reports_fm_bet_page_views"),
    ("dollargeek", "fm-gold-layer.fm_dollargeek_tracking.fm_dol_ga_page_views"),
    ("expertise", "fm-gold-layer.fm_expertise_tracking.fm_exp_ga_page_views"),
]

def main():
    bq = BigQueryPageViews()
    print("BigQuery dataset last updated (max partition_date):\n")
    for name, table in TABLES:
        query = f"""
        SELECT MAX(partition_date) AS last_partition_date
        FROM `{table}`
        """
        try:
            df = bq.run_query(query)
            last_date = df["last_partition_date"].iloc[0]
            print(f"  {name:12} | last partition: {last_date}")
        except Exception as e:
            print(f"  {name:12} | ERROR: {e}")
    print()

if __name__ == "__main__":
    main()
