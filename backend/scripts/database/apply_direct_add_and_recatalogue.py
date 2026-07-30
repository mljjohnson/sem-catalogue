#!/usr/bin/env python3
"""Build + optionally apply: content recatalogue (outside 3 rules) + SEM direct-add splits.

See module docstring usage in --help.

Daily A3 already includes SEM direct-adds once catalogued=1
(``WHERE airtable_id IS NOT NULL OR catalogued = 1``).
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
from datetime import date, datetime
from pathlib import Path
from typing import Any
from urllib.parse import quote_plus

backend_dir = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(backend_dir))

from dotenv import load_dotenv

load_dotenv(backend_dir / ".env")

ROOT = backend_dir.parent
TMP = ROOT / "tmp"


def _bootstrap() -> None:
    if os.getenv("MYSQL_HOST"):
        return
    secret_id = os.getenv("SEM_CATALOGUE_SECRET_ID")
    if not secret_id:
        return
    import boto3

    region = os.getenv("AWS_DEFAULT_REGION_STAGING") or os.getenv("AWS_DEFAULT_REGION") or "eu-west-2"
    session = boto3.session.Session(
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID_STAGING") or os.getenv("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY_STAGING")
        or os.getenv("AWS_SECRET_ACCESS_KEY"),
        aws_session_token=os.getenv("AWS_SESSION_TOKEN_STAGING") or os.getenv("AWS_SESSION_TOKEN"),
        region_name=region,
    )
    data = json.loads(
        session.client("secretsmanager").get_secret_value(SecretId=secret_id)["SecretString"]
    )
    for k in ("MYSQL_HOST", "MYSQL_USER", "MYSQL_PASSWORD", "MYSQL_DATABASE", "MYSQL_PORT"):
        if data.get(k) and not os.getenv(k):
            os.environ[k] = str(data[k])
    os.environ.setdefault("MYSQL_DATABASE", "sem_catalogue")
    os.environ.setdefault("MYSQL_PORT", "3306")


def _ensure_staging_from_mysql() -> None:
    """When only MYSQL_* is set (from staging secrets), mirror to STAGING_*."""
    if os.getenv("STAGING_MYSQL_HOST"):
        return
    for a, b in (
        ("MYSQL_HOST", "STAGING_MYSQL_HOST"),
        ("MYSQL_USER", "STAGING_MYSQL_USER"),
        ("MYSQL_PASSWORD", "STAGING_MYSQL_PASSWORD"),
        ("MYSQL_DATABASE", "STAGING_MYSQL_DATABASE"),
        ("MYSQL_PORT", "STAGING_MYSQL_PORT"),
    ):
        if os.getenv(a) and not os.getenv(b):
            os.environ[b] = os.environ[a]


def _staging_engine():
    from sqlalchemy import create_engine

    _ensure_staging_from_mysql()
    host = os.environ["STAGING_MYSQL_HOST"]
    user = os.environ["STAGING_MYSQL_USER"]
    pw = os.environ["STAGING_MYSQL_PASSWORD"]
    db = os.environ.get("STAGING_MYSQL_DATABASE") or "sem_catalogue"
    port = int(os.environ.get("STAGING_MYSQL_PORT") or 3306)
    return create_engine(
        f"mysql+pymysql://{quote_plus(user)}:{quote_plus(pw)}@{host}:{port}/{db}?charset=utf8mb4",
        pool_pre_ping=True,
    )


def _page_id_for_url(url: str) -> str:
    return hashlib.sha256(url.encode("utf-8")).hexdigest()


def _next_unified_page_id(session) -> str:
    from sqlalchemy import text

    max_id = session.execute(
        text(
            "SELECT MAX(CAST(SUBSTRING(page_id, 9) AS UNSIGNED)) "
            "FROM pages_sem_inventory WHERE page_id LIKE 'unified_%'"
        )
    ).scalar()
    return f"unified_{(int(max_id or 0) + 1):06d}"


def build_lists_from_staging(*, outside_urls: list[str]) -> dict[str, Any]:
    from sqlalchemy import text

    eng = _staging_engine()
    sql = text(
        """
        SELECT p.page_id, p.url, p.canonical_url, p.catalogued, p.status_code, p.vertical
        FROM pages_sem_inventory p
        INNER JOIN (
          SELECT page_id, MAX(id) AS max_id
          FROM pages_sem_inventory
          WHERE airtable_id IS NULL
          GROUP BY page_id
        ) x ON p.id = x.max_id
        """
    )
    with eng.connect() as c:
        rows = [dict(r) for r in c.execute(sql).mappings()]
        content_urls = {
            u for (u,) in c.execute(text("SELECT url FROM content_pages")).fetchall() if u
        }

    with_l: list[str] = []
    non_l_missing: list[str] = []
    for r in rows:
        u = r.get("url") or ""
        blob = u + " " + (r.get("canonical_url") or "")
        if "/l/" in blob.lower():
            if u:
                with_l.append(u)
        elif u and u not in content_urls and (r.get("canonical_url") or "") not in content_urls:
            non_l_missing.append(u)

    payload = {
        "built_at": datetime.utcnow().isoformat(sep=" ") + "Z",
        "content_recatalogue_outside_3_rules": {
            "count": len(outside_urls),
            "urls": outside_urls,
            "note": "Prod missing vs staging usable; not calculator/methodology/advisory-board",
        },
        "sem_direct_add_with_l": {
            "count": len(with_l),
            "urls": with_l,
            "note": "SEM airtable_id NULL + /l/ — mark for SEM cataloguing (B1)",
        },
        "content_add_from_sem_direct_non_l": {
            "count": len(non_l_missing),
            "urls": non_l_missing,
            "note": "SEM direct-add without /l/, not in content_pages — insert + mark C1",
        },
        "sem_direct_add_total_on_staging": len(rows),
    }
    TMP.mkdir(parents=True, exist_ok=True)
    (TMP / "recatalogue_and_direct_add_lists.json").write_text(
        json.dumps(payload, indent=2), encoding="utf-8"
    )
    for key, name in (
        ("content_recatalogue_outside_3_rules", "content_recatalogue_outside_3_rules.json"),
        ("sem_direct_add_with_l", "sem_direct_add_with_l.json"),
        ("content_add_from_sem_direct_non_l", "content_add_from_sem_direct_non_l.json"),
    ):
        (TMP / name).write_text(json.dumps(payload[key], indent=2), encoding="utf-8")
    return payload


def apply_lists(payload: dict[str, Any], *, apply: bool) -> dict[str, Any]:
    from sqlalchemy import bindparam, text

    from app.models.db import get_session

    outside = list(payload.get("content_recatalogue_outside_3_rules", {}).get("urls") or [])
    with_l = list(payload.get("sem_direct_add_with_l", {}).get("urls") or [])
    non_l = list(payload.get("content_add_from_sem_direct_non_l", {}).get("urls") or [])

    stats = {
        "apply": apply,
        "content_would_mark_uncatalogued": 0,
        "content_urls_not_on_target": 0,
        "sem_l_refresh_rows": 0,
        "content_non_l_inserts": 0,
        "content_non_l_already_present": 0,
    }

    with get_session() as session:
        for i in range(0, len(outside), 200):
            batch = outside[i : i + 200]
            n_present = int(
                session.execute(
                    text("SELECT COUNT(*) FROM content_pages WHERE url IN :urls").bindparams(
                        bindparam("urls", expanding=True)
                    ),
                    {"urls": batch},
                ).scalar()
                or 0
            )
            n_flip = int(
                session.execute(
                    text(
                        "SELECT COUNT(*) FROM content_pages "
                        "WHERE url IN :urls AND catalogued != 0"
                    ).bindparams(bindparam("urls", expanding=True)),
                    {"urls": batch},
                ).scalar()
                or 0
            )
            stats["content_would_mark_uncatalogued"] += n_flip
            stats["content_urls_not_on_target"] += len(batch) - n_present
            if apply and n_flip:
                session.execute(
                    text(
                        "UPDATE content_pages SET catalogued = 0 "
                        "WHERE url IN :urls AND catalogued != 0"
                    ).bindparams(bindparam("urls", expanding=True)),
                    {"urls": batch},
                )

        for url in with_l:
            row = session.execute(
                text(
                    """
                    SELECT page_id, url, canonical_url, status_code, vertical,
                           primary_category, brand, channel, team, department, page_status
                    FROM pages_sem_inventory
                    WHERE url = :url OR canonical_url = :url
                    ORDER BY id DESC LIMIT 1
                    """
                ),
                {"url": url},
            ).mappings().first()
            stats["sem_l_refresh_rows"] += 1
            if not apply:
                continue
            if not row:
                session.execute(
                    text(
                        """
                        INSERT INTO pages_sem_inventory
                          (page_id, url, canonical_url, status_code, catalogued,
                           brand_list, product_list, first_seen, last_seen)
                        VALUES
                          (:page_id, :url, :url, 0, 0, '[]', '[]', :today, :today)
                        """
                    ),
                    {
                        "page_id": _next_unified_page_id(session),
                        "url": url,
                        "today": date.today(),
                    },
                )
                continue
            session.execute(
                text(
                    """
                    INSERT INTO pages_sem_inventory
                      (page_id, url, canonical_url, status_code, catalogued,
                       brand_list, product_list, first_seen, last_seen,
                       vertical, primary_category, brand, channel, team,
                       department, page_status, airtable_id)
                    VALUES
                      (:page_id, :url, :canonical_url, :status_code, 0,
                       '[]', '[]', :today, :today,
                       :vertical, :primary_category, :brand, :channel, :team,
                       :department, :page_status, NULL)
                    """
                ),
                {
                    "page_id": row["page_id"],
                    "url": row["url"] or url,
                    "canonical_url": row["canonical_url"] or url,
                    "status_code": row["status_code"] or 0,
                    "today": date.today(),
                    "vertical": row.get("vertical"),
                    "primary_category": row.get("primary_category"),
                    "brand": row.get("brand"),
                    "channel": row.get("channel"),
                    "team": row.get("team"),
                    "department": row.get("department"),
                    "page_status": row.get("page_status"),
                },
            )

        for url in non_l:
            exists = session.execute(
                text("SELECT 1 FROM content_pages WHERE url = :url LIMIT 1"),
                {"url": url},
            ).first()
            if exists:
                stats["content_non_l_already_present"] += 1
                if apply:
                    session.execute(
                        text(
                            "UPDATE content_pages SET catalogued = 0 "
                            "WHERE url = :url AND catalogued != 0"
                        ),
                        {"url": url},
                    )
                continue
            stats["content_non_l_inserts"] += 1
            if apply:
                session.execute(
                    text(
                        """
                        INSERT INTO content_pages
                          (page_id, url, canonical_url, status_code, catalogued,
                           first_seen, last_seen, has_promotions, fpo_count,
                           product_card_count, carousel_card_count, excluded)
                        VALUES
                          (:page_id, :url, :url, 200, 0,
                           :today, :today, 0, 0, 0, 0, 0)
                        """
                    ),
                    {
                        "page_id": _page_id_for_url(url),
                        "url": url,
                        "today": date.today(),
                    },
                )

        if apply:
            session.commit()

    return stats


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Build/apply outside-3-rules content recatalogue + SEM direct-add splits"
    )
    parser.add_argument(
        "--rebuild-from-staging",
        action="store_true",
        help="Refresh /l/ and non-/l/ lists from staging SEM direct-adds",
    )
    parser.add_argument(
        "--outside-file",
        default=str(TMP / "content_recatalogue_outside_3_rules.json"),
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Write DB changes (default is dry-run counts only)",
    )
    args = parser.parse_args()

    _bootstrap()
    _ensure_staging_from_mysql()

    outside_urls: list[str] = []
    outside_path = Path(args.outside_file)
    if outside_path.exists():
        outside_urls = list(
            json.loads(outside_path.read_text(encoding="utf-8")).get("urls") or []
        )

    lists_path = TMP / "recatalogue_and_direct_add_lists.json"
    if args.rebuild_from_staging or not lists_path.exists():
        payload = build_lists_from_staging(outside_urls=outside_urls)
    else:
        payload = json.loads(lists_path.read_text(encoding="utf-8"))
        if outside_urls:
            payload["content_recatalogue_outside_3_rules"] = {
                "count": len(outside_urls),
                "urls": outside_urls,
            }

    print(
        json.dumps(
            {
                "outside_3_rules": payload.get("content_recatalogue_outside_3_rules", {}).get(
                    "count"
                ),
                "sem_l": payload.get("sem_direct_add_with_l", {}).get("count"),
                "content_non_l_missing": payload.get(
                    "content_add_from_sem_direct_non_l", {}
                ).get("count"),
                "sem_direct_add_total_on_staging": payload.get(
                    "sem_direct_add_total_on_staging"
                ),
            },
            indent=2,
        )
    )

    stats = apply_lists(payload, apply=bool(args.apply))
    print(json.dumps(stats, indent=2))
    if not args.apply:
        print(
            "\n# Dry-run only. Pass --apply to mark catalogued=0 / insert rows.",
            file=sys.stderr,
        )


if __name__ == "__main__":
    main()
