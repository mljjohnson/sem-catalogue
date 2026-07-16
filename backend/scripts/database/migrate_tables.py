"""Deprecated: use export_migration_files.py + admin migration API instead."""
from __future__ import annotations

import sys


def main() -> None:
    sys.exit(
        "Direct staging->target copy removed.\n"
        "  Export:  python scripts/database/export_migration_files.py --scope content\n"
        "  Import:  POST /sem-api/admin/migration/apply-bundled or upload-sql\n"
        "  UI:      /admin/migration"
    )


if __name__ == "__main__":
    main()
