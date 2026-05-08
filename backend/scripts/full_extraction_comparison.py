import csv
import json
from pathlib import Path
from typing import Any
from collections import defaultdict


BENCHMARK_FILE = Path(
    "data/benchmarks/content_html_20260408_172212/model_benchmark_from_local_20260408_190841.json"
)
OUT_CSV = Path(
    "data/benchmarks/content_html_20260408_172212/full_extraction_comparison_vs_gpt41.csv"
)


TOP_FIELDS = ["primary_category", "vertical", "has_promotions"]
CARD_FIELDS = [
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
]
LINK_FIELDS = ["url", "link_type", "nofollow", "follow"]
LINK_KEYS = ["image_link", "button_link", "name_link"]


def norm(v: Any) -> Any:
    if isinstance(v, str):
        return v.strip().lower()
    return v


def safe_cards(row: dict[str, Any]) -> list[dict[str, Any]]:
    out = row.get("output")
    if not isinstance(out, dict):
        return []
    cards = out.get("cards")
    if not isinstance(cards, list):
        return []
    return [c for c in cards if isinstance(c, dict)]


def card_key(card: dict[str, Any]) -> tuple[str, str, str, str]:
    item_id = norm(card.get("item_id") or "")
    if item_id:
        return ("item_id", item_id, "", "")
    brand = norm(card.get("brand_name") or "")
    product = norm(card.get("product_name") or "")
    pos = str(card.get("position") if card.get("position") is not None else "")
    return ("fallback", brand, product, pos)


def compare_cards(b: dict[str, Any], t: dict[str, Any]) -> tuple[int, int, int, int]:
    """
    Returns:
    - base_field_total, base_field_match
    - link_field_total, link_field_match
    """
    base_total = 0
    base_match = 0
    for f in CARD_FIELDS:
        base_total += 1
        if norm(b.get(f)) == norm(t.get(f)):
            base_match += 1

    link_total = 0
    link_match = 0
    for lk in LINK_KEYS:
        bl = b.get(lk) if isinstance(b.get(lk), dict) else {}
        tl = t.get(lk) if isinstance(t.get(lk), dict) else {}
        for f in LINK_FIELDS:
            link_total += 1
            if norm(bl.get(f)) == norm(tl.get(f)):
                link_match += 1
    return base_total, base_match, link_total, link_match


def main() -> None:
    data = json.loads(BENCHMARK_FILE.read_text(encoding="utf-8"))
    by_model: dict[str, list[dict[str, Any]]] = data.get("results_by_model", {})
    baseline_name = "gpt-4.1"
    baseline_rows = {r["url"]: r for r in by_model.get(baseline_name, [])}

    header = [
        "model",
        "ok_urls",
        "error_urls",
        "top_level_match_rate",
        "card_recall_vs_gpt41",
        "card_precision_vs_gpt41",
        "card_field_match_rate",
        "link_field_match_rate",
        "exact_top_level_url_count",
    ]
    out_rows: list[list[str]] = [header]

    for model, rows in by_model.items():
        model_map = {r["url"]: r for r in rows}
        ok = 0
        err = 0

        top_total = 0
        top_match = 0
        top_exact_url = 0

        matched_cards_total = 0
        base_cards_total = 0
        model_cards_total = 0

        card_fields_total = 0
        card_fields_match = 0
        link_fields_total = 0
        link_fields_match = 0

        for url, b in baseline_rows.items():
            t = model_map.get(url)
            if not t or "error" in t:
                err += 1
                continue
            ok += 1

            b_out = b.get("output") if isinstance(b.get("output"), dict) else {}
            t_out = t.get("output") if isinstance(t.get("output"), dict) else {}

            # Top-level fields
            exact_here = True
            for f in TOP_FIELDS:
                top_total += 1
                if norm(b_out.get(f)) == norm(t_out.get(f)):
                    top_match += 1
                else:
                    exact_here = False
            if exact_here:
                top_exact_url += 1

            # Cards
            b_cards = safe_cards(b)
            t_cards = safe_cards(t)
            base_cards_total += len(b_cards)
            model_cards_total += len(t_cards)

            b_groups: dict[tuple[str, str, str, str], list[dict[str, Any]]] = defaultdict(list)
            t_groups: dict[tuple[str, str, str, str], list[dict[str, Any]]] = defaultdict(list)
            for c in b_cards:
                b_groups[card_key(c)].append(c)
            for c in t_cards:
                t_groups[card_key(c)].append(c)

            all_keys = set(b_groups.keys()).union(t_groups.keys())
            for k in all_keys:
                b_list = b_groups.get(k, [])
                t_list = t_groups.get(k, [])
                n = min(len(b_list), len(t_list))
                matched_cards_total += n
                for i in range(n):
                    bt, bm, lt, lm = compare_cards(b_list[i], t_list[i])
                    card_fields_total += bt
                    card_fields_match += bm
                    link_fields_total += lt
                    link_fields_match += lm

        top_rate = (top_match / top_total) if top_total else 0.0
        recall = (matched_cards_total / base_cards_total) if base_cards_total else 0.0
        precision = (matched_cards_total / model_cards_total) if model_cards_total else 0.0
        card_field_rate = (card_fields_match / card_fields_total) if card_fields_total else 0.0
        link_field_rate = (link_fields_match / link_fields_total) if link_fields_total else 0.0

        out_rows.append(
            [
                model,
                str(ok),
                str(err),
                f"{top_rate:.4f}",
                f"{recall:.4f}",
                f"{precision:.4f}",
                f"{card_field_rate:.4f}",
                f"{link_field_rate:.4f}",
                str(top_exact_url),
            ]
        )

    with OUT_CSV.open("w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f)
        writer.writerows(out_rows)

    print(f"wrote={OUT_CSV.as_posix()}")
    for row in out_rows[1:]:
        print(",".join(row))


if __name__ == "__main__":
    main()

