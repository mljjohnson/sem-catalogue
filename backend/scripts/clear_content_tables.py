#!/usr/bin/env python3
"""Clear all content catalogue tables (content_listings, content_page_extracts, content_pages).
SEM tables are NOT touched.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.models.db import get_session
from sqlalchemy import text

TABLES = ["content_listings", "content_page_extracts", "content_pages"]

with get_session() as session:
    session.execute(text("SET FOREIGN_KEY_CHECKS = 0"))
    for table in TABLES:
        result = session.execute(text(f"SELECT COUNT(*) FROM `{table}`")).scalar()
        session.execute(text(f"TRUNCATE TABLE `{table}`"))
        print(f"  Cleared {table} ({result} rows deleted)")
    session.execute(text("SET FOREIGN_KEY_CHECKS = 1"))
    session.commit()

print("\nDone — content tables cleared.")
