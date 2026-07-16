"""One BigQuery sessions pull shared by SEM + Content matchers.

The all-paths aggregate is a strict superset of the listicle-only result, so a
single pull with ``BQ_SESSIONS_LISTICLE_PATH_ONLY=false`` can feed both
``sync_sessions`` and ``sync_content_sessions`` (via their optional ``df=``).
"""
from __future__ import annotations

import os
import sys
from pathlib import Path
from typing import Any

backend_dir = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(backend_dir))


def fetch_all_path_sessions_df(*, use_cache: bool = False) -> tuple[Any, Any]:
    """One BigQuery pull with listicle filter OFF. Returns (df, service_or_None)."""
    os.environ["BQ_SESSIONS_LISTICLE_PATH_ONLY"] = "false"

    from app.services.bigquery_integration import BigQueryIntegrationService  # noqa: E402

    service = BigQueryIntegrationService()
    df = service.get_page_sessions_data(force_refresh=not use_cache, use_disk_cache=use_cache)
    return df, service
