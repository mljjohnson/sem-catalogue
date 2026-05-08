import json
from collections import defaultdict
import argparse
from datetime import datetime
from pathlib import Path
from typing import Any
import re

import pandas as pd


DEFAULT_BENCHMARK_FILE = Path(
    "data/benchmarks/content_html_20260408_172212/model_benchmark_from_local_20260408_190841.json"
)
BASELINE_MODEL = "gpt-4.1"

CARD_COLUMNS = [
    "card_type",
    "position",
    "is_monetised",
    "brand_name",
    "product_name",
    "superlative",
    "star_rating",
    "item_id",
    "has_cta",
    "cta_text",
    "has_promotion",
    "promotion_text",
    "image_link.url",
    "image_link.link_type",
    "image_link.nofollow",
    "image_link.follow",
    "button_link.url",
    "button_link.link_type",
    "button_link.nofollow",
    "button_link.follow",
    "name_link.url",
    "name_link.link_type",
    "name_link.nofollow",
    "name_link.follow",
]

TOP_LEVEL_COLUMNS = [
    "primary_category",
    "vertical",
    "has_promotions",
]


def norm(v: Any) -> Any:
    if isinstance(v, str):
        return v.strip().lower()
    return v


_ILLEGAL_XLSX_RE = re.compile(r"[\x00-\x08\x0B\x0C\x0E-\x1F]")


def sanitize_excel_value(v: Any) -> Any:
    if isinstance(v, str):
        return _ILLEGAL_XLSX_RE.sub("", v)
    return v


def sanitize_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for row in rows:
        out.append({k: sanitize_excel_value(v) for k, v in row.items()})
    return out


def get_nested(card: dict[str, Any], path: str) -> Any:
    if "." not in path:
        return card.get(path)
    root, leaf = path.split(".", 1)
    obj = card.get(root)
    if isinstance(obj, dict):
        return obj.get(leaf)
    return None


def safe_output(row: dict[str, Any]) -> dict[str, Any]:
    out = row.get("output")
    return out if isinstance(out, dict) else {}


def safe_cards(row: dict[str, Any]) -> list[dict[str, Any]]:
    out = safe_output(row)
    cards = out.get("cards")
    if not isinstance(cards, list):
        return []
    return [c for c in cards if isinstance(c, dict)]


def card_key(card: dict[str, Any]) -> tuple[str, str, str, str]:
    item_id = norm(card.get("item_id") or "")
    if item_id:
        return ("item_id", item_id, "", "")
    return (
        "fallback",
        norm(card.get("brand_name") or ""),
        norm(card.get("product_name") or ""),
        str(card.get("position") if card.get("position") is not None else ""),
    )


def flatten_top(model: str, url: str, row: dict[str, Any]) -> dict[str, Any]:
    out = safe_output(row)
    cards = safe_cards(row)
    base = {
        "model": model,
        "url": url,
        "status": "error" if "error" in row else "ok",
        "error": row.get("error", ""),
        "cards_count": len(cards),
    }
    for c in TOP_LEVEL_COLUMNS:
        base[c] = out.get(c)
    usage = row.get("usage") if isinstance(row.get("usage"), dict) else {}
    base["input_tokens"] = usage.get("input_tokens")
    base["output_tokens"] = usage.get("output_tokens")
    base["cached_input_tokens"] = usage.get("cached_input_tokens")
    base["total_tokens"] = usage.get("total_tokens")
    base["extract_seconds"] = row.get("extract_seconds")
    return base


def flatten_card(model: str, url: str, row: dict[str, Any], idx: int, card: dict[str, Any]) -> dict[str, Any]:
    rec = {
        "model": model,
        "url": url,
        "status": "error" if "error" in row else "ok",
        "error": row.get("error", ""),
        "card_index": idx,
    }
    for c in CARD_COLUMNS:
        rec[c] = get_nested(card, c)
    return rec


def main(benchmark_file: Path) -> None:
    data = json.loads(benchmark_file.read_text(encoding="utf-8"))
    by_model: dict[str, list[dict[str, Any]]] = data.get("results_by_model", {})
    baseline_map = {r["url"]: r for r in by_model.get(BASELINE_MODEL, [])}
    models = sorted(by_model.keys())
    # Keep URL ordering aligned with baseline run order for readability.
    ordered_urls = [r["url"] for r in by_model.get(BASELINE_MODEL, [])]
    url_rank = {u: i for i, u in enumerate(ordered_urls)}
    model_rank = {m: i for i, m in enumerate(models)}

    top_rows: list[dict[str, Any]] = []
    card_rows: list[dict[str, Any]] = []

    # Flatten all extracted data for Excel cross-verification.
    for model in models:
        for row in by_model.get(model, []):
            url = row["url"]
            top_rows.append(flatten_top(model, url, row))
            for idx, card in enumerate(safe_cards(row), start=1):
                card_rows.append(flatten_card(model, url, row, idx, card))

    # Column-by-column comparison against gpt-4.1
    top_stats: dict[str, dict[str, int]] = {
        m: {c: 0 for c in TOP_LEVEL_COLUMNS} for m in models if m != BASELINE_MODEL
    }
    top_den: dict[str, dict[str, int]] = {
        m: {c: 0 for c in TOP_LEVEL_COLUMNS} for m in models if m != BASELINE_MODEL
    }

    card_stats: dict[str, dict[str, int]] = {
        m: {c: 0 for c in CARD_COLUMNS} for m in models if m != BASELINE_MODEL
    }
    card_den: dict[str, dict[str, int]] = {
        m: {c: 0 for c in CARD_COLUMNS} for m in models if m != BASELINE_MODEL
    }

    for model in models:
        if model == BASELINE_MODEL:
            continue
        model_map = {r["url"]: r for r in by_model.get(model, [])}
        for url, base_row in baseline_map.items():
            targ_row = model_map.get(url)
            if not targ_row or "error" in targ_row or "error" in base_row:
                # Count top-level denominator only where both rows are present and non-error.
                continue

            base_out = safe_output(base_row)
            targ_out = safe_output(targ_row)
            for c in TOP_LEVEL_COLUMNS:
                top_den[model][c] += 1
                if norm(base_out.get(c)) == norm(targ_out.get(c)):
                    top_stats[model][c] += 1

            base_cards = safe_cards(base_row)
            targ_cards = safe_cards(targ_row)
            targ_groups: dict[tuple[str, str, str, str], list[dict[str, Any]]] = defaultdict(list)
            for c in targ_cards:
                targ_groups[card_key(c)].append(c)

            for b in base_cards:
                key = card_key(b)
                t = None
                if targ_groups.get(key):
                    t = targ_groups[key].pop(0)
                for c in CARD_COLUMNS:
                    card_den[model][c] += 1
                    if t is not None and norm(get_nested(b, c)) == norm(get_nested(t, c)):
                        card_stats[model][c] += 1

    top_cmp_rows: list[dict[str, Any]] = []
    for model in models:
        if model == BASELINE_MODEL:
            continue
        for c in TOP_LEVEL_COLUMNS:
            d = top_den[model][c]
            m = top_stats[model][c]
            top_cmp_rows.append(
                {
                    "model": model,
                    "column": c,
                    "matches": m,
                    "denominator": d,
                    "match_rate": round(m / d, 4) if d else 0.0,
                }
            )

    card_cmp_rows: list[dict[str, Any]] = []
    for model in models:
        if model == BASELINE_MODEL:
            continue
        for c in CARD_COLUMNS:
            d = card_den[model][c]
            m = card_stats[model][c]
            card_cmp_rows.append(
                {
                    "model": model,
                    "column": c,
                    "matches": m,
                    "denominator": d,
                    "match_rate": round(m / d, 4) if d else 0.0,
                }
            )

    # URL-first ordering for manual review in Excel.
    top_rows.sort(key=lambda r: (url_rank.get(r["url"], 9999), model_rank.get(r["model"], 9999)))
    card_rows.sort(
        key=lambda r: (
            url_rank.get(r["url"], 9999),
            model_rank.get(r["model"], 9999),
            int(r.get("card_index") or 0),
        )
    )

    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    out_xlsx = benchmark_file.parent / f"full_extraction_audit_{stamp}.xlsx"
    with pd.ExcelWriter(out_xlsx, engine="openpyxl") as writer:
        pd.DataFrame(sanitize_rows(top_rows)).to_excel(writer, sheet_name="top_level_all", index=False)
        pd.DataFrame(sanitize_rows(card_rows)).to_excel(writer, sheet_name="cards_all", index=False)
        pd.DataFrame(sanitize_rows(top_cmp_rows)).to_excel(writer, sheet_name="top_level_match_vs_gpt41", index=False)
        pd.DataFrame(sanitize_rows(card_cmp_rows)).to_excel(writer, sheet_name="card_match_vs_gpt41", index=False)

    print(f"wrote_xlsx={out_xlsx.as_posix()}")

    # Print a compact chat-friendly summary table by model.
    for model in models:
        if model == BASELINE_MODEL:
            continue
        # Average card column rate for this model
        rates = [r["match_rate"] for r in card_cmp_rows if r["model"] == model]
        top_rates = [r["match_rate"] for r in top_cmp_rows if r["model"] == model]
        print(
            f"{model}: avg_card_column_match={round(sum(rates)/len(rates),4) if rates else 0.0}, "
            f"avg_top_level_match={round(sum(top_rates)/len(top_rates),4) if top_rates else 0.0}"
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--benchmark-file",
        default=str(DEFAULT_BENCHMARK_FILE),
        help="Path to benchmark JSON file",
    )
    args = parser.parse_args()
    main(Path(args.benchmark_file))

