#!/usr/bin/env python3
"""Apply LLM-cleaned brands onto content_beta_runs cards (in place).

Step 3 of the brand-cleaning pipeline:
  1. clean_brands_llm.py           -> brand_cleaned.csv  (noisy input -> clean brand)
  2. map_cleaned_brands_to_cards.py -> flat CSV join (optional, reporting only)
  3. THIS script                   -> writes the clean brand back into the live
                                      content_beta_runs.cards JSON.

What it does, per card in the LATEST run per URL where brand_name == product_name
(the same rows clean_brands_llm.py was fed):

  * clean brand found      -> OVERWRITE card["brand_name"] with the clean value.
                              The original value is captured in the backup CSV
                              first so the change is fully reversible.
  * "[Not Product or Brand]"
      - card_type is a CTA (cta_builder / header_cta / sticky_header) -> IGNORE.
      - any other component (product_card, fpo, credit_card_fpo, carousel_card,
        table_widget*) -> do NOT overwrite; write a row to the FLAG report CSV
        for human review.
  * blank clean brand (LLM chunk failed for that value) -> skipped, left as-is.

SAFETY:
  * DRY-RUN by default. It always writes the backup + flag CSVs (pure reads), but
    only mutates the database when you pass --apply.
  * On --apply, updates are committed in batches with exponential-backoff retry on
    MySQL 1205 (lock wait timeout) -- same approach as the sessions sync -- so a
    transient lock retries one batch instead of rolling back everything.

Run from backend/ with the venv python (loads .env / DB config):

    # dry run: produce backup + flag CSVs, change nothing
    ../.venv/bin/python scripts/database/apply_cleaned_brands_to_db.py

    # actually write brand_name changes to the DB
    ../.venv/bin/python scripts/database/apply_cleaned_brands_to_db.py --apply
"""
from __future__ import annotations

import argparse
import csv
import json
import sys
import time
from pathlib import Path

backend_dir = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(backend_dir))
repo_root = backend_dir.parent

DEFAULT_CLEANED = repo_root / "brand_cleaned.csv"
DEFAULT_BACKUP = repo_root / "brand_overwrite_backup.csv"
DEFAULT_FLAGS = repo_root / "brand_not_a_brand_flags.csv"

# Must match the sentinel emitted by clean_brands_llm.py.
NOT_A_BRAND = "[Not Product or Brand]"

# Component types treated as CTAs -> a "not a brand" result here is expected and
# ignored (CTAs legitimately have no brand). Every other card_type gets flagged.
CTA_TYPES = {"cta_builder", "header_cta", "sticky_header"}


def _norm(v) -> str:
    return v.strip().lower() if isinstance(v, str) else ""


def load_mapping(path: Path) -> dict[str, str]:
    """input (noisy brand string) -> cleaned brand. Keyed by the raw string."""
    m: dict[str, str] = {}
    with open(path, newline="", encoding="utf-8-sig") as f:
        for row in csv.DictReader(f):
            k = (row.get("input") or "").strip()
            if k:
                m[k] = (row.get("brand") or "").strip()
    return m


def _apply_updates(session, updates: list[tuple[int, str, str]], chunk_size: int, max_retries: int = 4) -> int:
    """Write [(run_id, cards_json, brands_json)] back to content_beta_runs,
    committing in batches. Retries a batch on MySQL 1205 (lock wait timeout)
    with backoff.

    debug.brands is rewritten in the SAME statement as cards: the /pages brand
    facet reads the denormalised debug.brands summary (never the cards blob),
    so overwriting card brand_names without resyncing it leaves the facet
    offering stale product-name-as-brand values that match zero pages."""
    import sqlalchemy as sa
    from sqlalchemy.exc import OperationalError

    applied = 0
    total = len(updates)
    n_chunks = (total + chunk_size - 1) // chunk_size
    stmt = sa.text(
        "UPDATE content_beta_runs SET cards = :cards, "
        "debug = JSON_SET(COALESCE(debug, JSON_OBJECT()), '$.brands', CAST(:brands AS JSON)) "
        "WHERE id = :id"
    )
    for ci in range(n_chunks):
        chunk = updates[ci * chunk_size:(ci + 1) * chunk_size]
        backoff = 2.0
        for attempt in range(max_retries):
            try:
                for run_id, cards_json, brands_json in chunk:
                    session.execute(stmt, {"cards": cards_json, "brands": brands_json, "id": run_id})
                session.commit()
                applied += len(chunk)
                break
            except OperationalError as e:
                session.rollback()
                code = e.orig.args[0] if getattr(e, "orig", None) and e.orig.args else None
                if code == 1205 and attempt < max_retries - 1:
                    print(f"  lock wait timeout on batch {ci + 1}/{n_chunks}; "
                          f"retry {attempt + 1} in {backoff:.0f}s", file=sys.stderr)
                    time.sleep(backoff)
                    backoff *= 2
                    continue
                raise
        if (ci + 1) % 10 == 0 or ci + 1 == n_chunks:
            print(f"  committed {applied}/{total} runs")
    return applied


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--cleaned", default=str(DEFAULT_CLEANED))
    ap.add_argument("--backup", default=str(DEFAULT_BACKUP),
                    help="before/after CSV of every brand_name overwrite")
    ap.add_argument("--flags", default=str(DEFAULT_FLAGS),
                    help="CSV of non-CTA cards that came back [Not Product or Brand]")
    ap.add_argument("--unmapped", default=None,
                    help="optional CSV to dump the UNIQUE brand==product strings that "
                         "were not in the cleaned mapping (feed back into clean_brands_llm.py)")
    ap.add_argument("--apply", action="store_true",
                    help="actually write brand_name changes to the DB (default: dry run)")
    ap.add_argument("--chunk-size", type=int, default=200,
                    help="runs per commit batch when --apply")
    args = ap.parse_args()

    import sqlalchemy as sa
    from app.models.db import get_session

    mapping = load_mapping(Path(args.cleaned))
    print(f"cleaned mapping: {len(mapping)} unique strings")

    overwrite_rows: list[list] = []   # backup CSV: what we changed (or would)
    flag_rows: list[list] = []        # flag CSV: non-CTA not-a-brand cards
    updates: list[tuple[int, str, str]] = []  # (run_id, new cards json, resynced debug.brands json)

    n_runs = n_cards_bp = n_overwrite = n_flag = n_cta_ignored = n_blank = n_unmapped = 0
    unmapped_strings: set[str] = set()

    with get_session() as session:
        rows = session.execute(sa.text(
            """
            SELECT r.id, r.url, r.cards
            FROM content_beta_runs r
            JOIN (SELECT url, MAX(run_at) mx FROM content_beta_runs GROUP BY url) t
              ON r.url = t.url AND r.run_at = t.mx
            WHERE JSON_LENGTH(r.cards) > 0
            """
        )).fetchall()

        for run_id, url, cards in rows:
            n_runs += 1
            arr = cards if isinstance(cards, list) else json.loads(cards or "[]")
            changed = False
            for c in arr:
                bn, pn = c.get("brand_name"), c.get("product_name")
                # Only the brand==product rows the LLM was actually fed.
                if not (_norm(bn) and _norm(bn) == _norm(pn)):
                    continue
                n_cards_bp += 1
                key = (bn or "").strip()
                if key not in mapping:
                    n_unmapped += 1
                    unmapped_strings.add(key)
                    continue
                clean = mapping[key]
                ct = c.get("card_type") or ""
                if clean == "":
                    n_blank += 1  # LLM chunk failed for this value; leave untouched
                    continue
                if clean == NOT_A_BRAND:
                    if ct in CTA_TYPES:
                        n_cta_ignored += 1
                    else:
                        n_flag += 1
                        flag_rows.append([run_id, url, ct, c.get("position"),
                                          c.get("item_id"), bn])
                    continue
                # Real cleaned brand -> overwrite in place, backup first.
                if clean != bn:
                    overwrite_rows.append([run_id, url, ct, c.get("position"),
                                           c.get("item_id"), bn, clean])
                    c["brand_name"] = clean
                    changed = True
                    n_overwrite += 1
            if changed:
                from app.utils.facet_names import card_brands as _card_brands
                updates.append((
                    run_id,
                    json.dumps(arr, ensure_ascii=False),
                    json.dumps(_card_brands(arr), ensure_ascii=False),
                ))

    # Always write the report CSVs (pure output; useful in dry run and apply).
    with open(args.backup, "w", newline="", encoding="utf-8-sig") as f:
        w = csv.writer(f)
        w.writerow(["run_id", "url", "card_type", "position", "item_id",
                    "old_brand_name", "new_brand_name"])
        w.writerows(overwrite_rows)
    with open(args.flags, "w", newline="", encoding="utf-8-sig") as f:
        w = csv.writer(f)
        w.writerow(["run_id", "url", "card_type", "position", "item_id", "brand_name"])
        w.writerows(flag_rows)

    print(f"runs scanned              : {n_runs}")
    print(f"brand==product cards      : {n_cards_bp}")
    print(f"  overwrites (brand fixed): {n_overwrite}  -> backup: {args.backup}")
    print(f"  flagged (not a brand)   : {n_flag}       -> flags:  {args.flags}")
    print(f"  CTA not-a-brand ignored : {n_cta_ignored}")
    print(f"  blank (LLM failed)      : {n_blank}")
    print(f"  not in cleaned mapping  : {n_unmapped} ({len(unmapped_strings)} unique)")
    print(f"runs needing a DB update  : {len(updates)}")

    if args.unmapped:
        # Header matches clean_brands_llm.py's expected input columns so the dump
        # can be fed straight back in with --input.
        with open(args.unmapped, "w", newline="", encoding="utf-8-sig") as f:
            w = csv.writer(f)
            w.writerow(["brand_name", "product_name"])
            for s in sorted(unmapped_strings):
                w.writerow([s, s])
        print(f"  unmapped unique strings -> {args.unmapped}")

    if not args.apply:
        print("\nDRY RUN -- no DB changes made. Review the backup CSV, then re-run "
              "with --apply to write brand_name overwrites.")
        return

    if not updates:
        print("nothing to write.")
        return

    print(f"\nAPPLYING {len(updates)} run updates to content_beta_runs ...")
    with get_session() as session:
        applied = _apply_updates(session, updates, args.chunk_size)
    print(f"done -> updated {applied} runs")


if __name__ == "__main__":
    main()
