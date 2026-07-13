"""Report disk size and row counts for content_* tables (migration planning)."""
from __future__ import annotations

from sqlalchemy import text

from app.models.db import engine


def main() -> None:
    meta_q = text(
        """
        SELECT
            table_name AS tbl,
            table_rows AS est_rows,
            ROUND((data_length + index_length) / 1024 / 1024, 2) AS total_mb,
            ROUND(data_length / 1024 / 1024, 2) AS data_mb,
            ROUND(index_length / 1024 / 1024, 2) AS index_mb,
            ROUND(data_free / 1024 / 1024, 2) AS free_mb,
            engine,
            ROUND(avg_row_length) AS avg_row_bytes
        FROM information_schema.TABLES
        WHERE table_schema = DATABASE()
          AND table_name LIKE 'content%'
        ORDER BY (data_length + index_length) DESC
        """
    )

    with engine.connect() as conn:
        rows = list(conn.execute(meta_q).mappings().all())

    hdr = (
        f"{'Table':<30} {'Est Rows':>10} {'Exact Rows':>12} "
        f"{'Total MB':>10} {'Data MB':>10} {'Index MB':>10} {'Avg Row B':>10}"
    )
    print(hdr)
    print("-" * len(hdr))

    total_rows = 0
    total_mb = 0.0
    for r in rows:
        tbl = r["tbl"]
        with engine.connect() as conn:
            exact = conn.execute(text(f"SELECT COUNT(*) FROM `{tbl}`")).scalar()
        total_rows += exact
        total_mb += float(r["total_mb"] or 0)
        print(
            f"{tbl:<30} {int(r['est_rows'] or 0):>10,} {exact:>12,} "
            f"{float(r['total_mb'] or 0):>10.2f} {float(r['data_mb'] or 0):>10.2f} "
            f"{float(r['index_mb'] or 0):>10.2f} {int(r['avg_row_bytes'] or 0):>10,}"
        )

    print("-" * len(hdr))
    print(f"{'TOTAL (content*)':<30} {'':>10} {total_rows:>12,} {total_mb:>10.2f}")


if __name__ == "__main__":
    main()
