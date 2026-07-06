"""Storage report for tables in the prod migration scope."""
from __future__ import annotations

import os
from urllib.parse import quote_plus

from sqlalchemy import create_engine, text

MISSING_TABLES = [
    "content_pages",
    "content_page_extracts",
    "content_listings",
    "content_beta_runs",
    "content_beta_review_pool",
    "content_exclusion_rules",
    "content_review_issues",
    "page_ads_traffic",
    "page_publish_status",
    "prodcat_lookup",
    "prompt_path_status",
    "admin_users",
    "daily_tasks_control",
    "alembic_version",
]

SHARED_DRIFT = {
    "pages_sem_inventory": "department, url_normalized",
    "products": "brand_id",
}


def main() -> None:
    host = os.environ.get("STAGING_MYSQL_HOST", os.environ.get("MYSQL_HOST"))
    port = int(os.environ.get("STAGING_MYSQL_PORT", os.environ.get("MYSQL_PORT", "3306")))
    user = os.environ.get("STAGING_MYSQL_USER", os.environ.get("MYSQL_USER"))
    password = os.environ.get("STAGING_MYSQL_PASSWORD", os.environ.get("MYSQL_PASSWORD"))
    database = os.environ.get("STAGING_MYSQL_DATABASE", os.environ.get("MYSQL_DATABASE"))

    url = f"mysql+pymysql://{quote_plus(user)}:{quote_plus(password)}@{host}:{port}/{database}"
    engine = create_engine(url, pool_pre_ping=True)

    all_tables = MISSING_TABLES + list(SHARED_DRIFT)
    meta_q = text(
        """
        SELECT table_name, table_rows,
          ROUND((data_length + index_length)/1024/1024, 2) AS total_mb,
          ROUND(data_length/1024/1024, 2) AS data_mb,
          ROUND(index_length/1024/1024, 2) AS index_mb
        FROM information_schema.tables
        WHERE table_schema = DATABASE() AND table_name IN :tbls
        ORDER BY 3 DESC
        """
    )

    with engine.connect() as conn:
        raw = conn.execute(meta_q, {"tbls": tuple(all_tables)}).fetchall()
        rows = {r[0]: {"total_mb": r[2], "data_mb": r[3], "index_mb": r[4]} for r in raw}

    def row_count(tbl: str) -> int:
        with engine.connect() as conn:
            return conn.execute(text(f"SELECT COUNT(*) FROM `{tbl}`")).scalar()

    print("=== MISSING TABLES (14) ===")
    hdr = f"{'Table':<30} {'Rows':>10} {'Total MB':>10} {'Data MB':>10} {'Index MB':>10}"
    print(hdr)
    print("-" * len(hdr))
    sub_rows = 0
    sub_mb = 0.0
    for tbl in sorted(MISSING_TABLES, key=lambda t: -(rows.get(t, {}).get("total_mb") or 0)):
        r = rows.get(tbl, {})
        exact = row_count(tbl)
        total_mb = float(r.get("total_mb") or 0)
        sub_rows += exact
        sub_mb += total_mb
        print(
            f"{tbl:<30} {exact:>10,} {total_mb:>10.2f} "
            f"{float(r.get('data_mb') or 0):>10.2f} {float(r.get('index_mb') or 0):>10.2f}"
        )
    print("-" * len(hdr))
    print(f"{'SUBTOTAL':<30} {sub_rows:>10,} {sub_mb:>10.2f}")

    print()
    print("=== EXISTING TABLES WITH MISSING COLUMNS (2) ===")
    hdr2 = f"{'Table':<30} {'Rows':>10} {'Total MB':>10} {'Missing columns'}"
    print(hdr2)
    print("-" * len(hdr2))
    sd_rows = 0
    sd_mb = 0.0
    for tbl, cols in SHARED_DRIFT.items():
        r = rows.get(tbl, {})
        exact = row_count(tbl)
        total_mb = float(r.get("total_mb") or 0)
        sd_rows += exact
        sd_mb += total_mb
        print(f"{tbl:<30} {exact:>10,} {total_mb:>10.2f}  {cols}")
    print("-" * len(hdr2))
    print(f"{'SUBTOTAL (full table today)':<30} {sd_rows:>10,} {sd_mb:>10.2f}")
    print()
    print(f"GRAND TOTAL (all 16 tables): {sub_mb + sd_mb:.2f} MB")
    print()
    print("Content-only scope (7 content_* tables):")
    content_only = [t for t in MISSING_TABLES if t.startswith("content_")]
    c_rows = sum(row_count(t) for t in content_only)
    c_mb = sum(float(rows.get(t, {}).get("total_mb") or 0) for t in content_only)
    print(f"  {len(content_only)} tables, {c_rows:,} rows, {c_mb:.2f} MB")


if __name__ == "__main__":
    main()
