# Migration seeds (not in git)

Bundled SQL seed files were removed from the repo after the prod-gap migration
completed (July 2026). They were ~0.84 GB and only needed for the one-time
staging → prod table backfill.

**To create tables on a fresh DB:** use `/admin/migration` — schema comes from
SQLAlchemy models, staging DDL, or fallback DDL in `db_migration.py`.

**To load data:**

1. **Staging copy** — set `STAGING_MYSQL_*` on the backend and run prod-gap apply.
2. **SQL upload** — `POST /admin/migration/upload-sql` or the admin UI (for large
   tables like `content_beta_runs`).
3. **Re-export locally** — `python scripts/database/export_migration_files.py --scope all`
   (writes into this directory; do not commit unless on a dedicated migration branch).
