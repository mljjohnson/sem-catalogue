"""Backfill content catalogue to current normalize_url() (trailing slash). Used by script + admin API."""
from __future__ import annotations

import logging
import sys
import time
from collections.abc import Callable
from typing import Any, Optional

from sqlalchemy import delete, select, update
from sqlalchemy.exc import OperationalError

from app.models.db import get_session
from app.models.tables import ContentListing, ContentPage, ContentPageExtract
from app.utils.canonical import normalize_url, page_id_from_canonical

logger = logging.getLogger(__name__)


def _migration_tuple(row: ContentPage) -> tuple[str, str, str, str] | None:
    """Return (old_pid, new_url, new_canonical, new_pid) or None if no change needed."""
    old_pid = (row.page_id or "").strip()
    if not old_pid:
        return None
    new_url = normalize_url(row.url or "")
    if not new_url:
        return None
    canon = (row.canonical_url or "").strip()
    new_canonical = normalize_url(canon) if canon else new_url
    new_pid = page_id_from_canonical(new_url)
    if old_pid == new_pid:
        return None
    return (old_pid, new_url, new_canonical, new_pid)


def run_trailing_slash_backfill(
    *,
    apply: bool,
    catalogued_only: bool,
    progress: Optional[Callable[[dict[str, Any]], None]] = None,
) -> dict[str, Any]:
    """
    Returns a JSON-serializable result dict.
    - apply=False: preview only (no DB writes).
    - apply=True: migrate page_id, url, canonical_url; re-point extracts/listings.

    If ``progress`` is set, it receives events such as:
    - ``{"event": "planned", "total": n, "apply": bool, "catalogued_only": bool}``
    - ``{"event": "applying", "total": n}`` (apply path only, before the loop)
    - ``{"event": "row", "index": i, "total": n, "old_page_id", "new_page_id", "url": ...}`` (per commit)
    """
    def _emit(event: dict[str, Any]) -> None:
        if progress:
            try:
                progress(event)
            except Exception:  # noqa: S110 — never fail backfill on progress hook
                logger.exception("progress callback failed")

    if progress:
        _emit(
            {
                "event": "scanning",
                "catalogued_only": catalogued_only,
            }
        )

    with get_session() as session:
        q = select(ContentPage).order_by(ContentPage.id)
        if catalogued_only:
            q = q.where(ContentPage.catalogued == 1)
        rows = list(session.execute(q).scalars().all())

    migrations: dict[str, tuple[str, str, str]] = {}
    for row in rows:
        t = _migration_tuple(row)
        if not t:
            continue
        old_pid, new_url, new_canonical, new_pid = t
        if old_pid in migrations and migrations[old_pid] != (new_url, new_canonical, new_pid):
            msg = f"Warning: same old page_id {old_pid[:12]}... with inconsistent targets; using last"
            logger.warning(msg)
            print(msg, file=sys.stderr)
        migrations[old_pid] = (new_url, new_canonical, new_pid)

    if not migrations:
        r: dict[str, Any] = {
            "ok": True,
            "apply": apply,
            "catalogued_only": catalogued_only,
            "planned": 0,
            "message": "Nothing to do — all content_pages rows already match normalize_url().",
        }
        if progress:
            _emit({"event": "empty", **r})
        return r

    _emit(
        {
            "event": "planned",
            "total": len(migrations),
            "apply": apply,
            "catalogued_only": catalogued_only,
        }
    )

    if not apply:
        preview = []
        for i, (old_pid, (nu, nc, np)) in enumerate(migrations.items()):
            if i >= 15:
                break
            preview.append(
                {
                    "old_page_id": old_pid,
                    "new_page_id": np,
                    "url": nu[:500],
                }
            )
        out: dict[str, Any] = {
            "ok": True,
            "apply": False,
            "catalogued_only": catalogued_only,
            "planned": len(migrations),
            "message": f"Planned {len(migrations)} page_id migration(s). Re-run with apply=true to write.",
            "preview": preview,
            "more_than_preview": max(0, len(migrations) - len(preview)),
        }
        if progress:
            _emit({"event": "complete", "result": out})
        return out

    n_ext = 0
    n_li = 0
    n_up = 0
    n_del = 0
    max_attempts = 8
    total = len(migrations)
    if progress:
        _emit({"event": "applying", "total": total})

    with get_session() as session:
        for index, (old_pid, (new_url, new_canonical, new_pid)) in enumerate(
            migrations.items(), start=1
        ):
            for attempt in range(max_attempts):
                try:
                    r1 = session.execute(
                        update(ContentPageExtract)
                        .where(ContentPageExtract.page_id == old_pid)
                        .values(page_id=new_pid, url=new_url)
                    )
                    r2 = session.execute(
                        update(ContentListing)
                        .where(ContentListing.page_id == old_pid)
                        .values(page_id=new_pid)
                    )

                    target_exists = (
                        session.execute(
                            select(ContentPage)
                            .where(ContentPage.page_id == new_pid)
                            .limit(1)
                        )
                        .scalars()
                        .first()
                        is not None
                    )

                    if target_exists:
                        r3 = session.execute(
                            delete(ContentPage).where(ContentPage.page_id == old_pid)
                        )
                        page_delta = ("del", r3.rowcount or 0)
                    else:
                        r4 = session.execute(
                            update(ContentPage)
                            .where(ContentPage.page_id == old_pid)
                            .values(
                                page_id=new_pid,
                                url=new_url,
                                canonical_url=new_canonical,
                            )
                        )
                        page_delta = ("up", r4.rowcount or 0)

                    session.commit()
                    n_ext += r1.rowcount or 0
                    n_li += r2.rowcount or 0
                    if page_delta[0] == "del":
                        n_del += page_delta[1]
                    else:
                        n_up += page_delta[1]
                    if progress:
                        _emit(
                            {
                                "event": "row",
                                "index": index,
                                "total": total,
                                "old_page_id": old_pid,
                                "new_page_id": new_pid,
                                "url": (new_url[:200] + "…")
                                if len(new_url) > 200
                                else new_url,
                            }
                        )
                    break
                except OperationalError as e:
                    session.rollback()
                    errno = None
                    if getattr(e, "orig", None) and getattr(e.orig, "args", None):
                        errno = e.orig.args[0]
                    if errno in (1205, 1213) and attempt < max_attempts - 1:
                        time.sleep(min(4.0, 0.2 * (2**attempt)))
                        continue
                    raise

    msg = (
        f"Applied: extracts={n_ext}, listings={n_li}, "
        f"content_pages_updated={n_up}, content_pages_deleted_merged={n_del}."
    )
    logger.info("[backfill_trailing_slash] %s", msg)
    out: dict[str, Any] = {
        "ok": True,
        "apply": True,
        "catalogued_only": catalogued_only,
        "planned": len(migrations),
        "message": msg,
        "extracts_rows_updated": n_ext,
        "listings_rows_updated": n_li,
        "content_pages_rows_updated": n_up,
        "content_pages_rows_deleted_merged": n_del,
    }
    if progress:
        _emit({"event": "complete", "result": out})
    return out
