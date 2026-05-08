import csv
import json
from pathlib import Path


BENCHMARK_FILE = Path(
    "data/benchmarks/content_html_20260408_172212/model_benchmark_from_local_20260408_190841.json"
)
OUT_CSV = Path(
    "data/benchmarks/content_html_20260408_172212/model_vs_gpt41_output_comparison.csv"
)


def safe_cards(row: dict) -> list[dict]:
    out = row.get("output")
    if not isinstance(out, dict):
        return []
    cards = out.get("cards")
    if not isinstance(cards, list):
        return []
    return [c for c in cards if isinstance(c, dict)]


def non_empty_item_ids(cards: list[dict]) -> set[str]:
    ids = set()
    for c in cards:
        val = (c.get("item_id") or "").strip()
        if val:
            ids.add(val)
    return ids


def main() -> None:
    data = json.loads(BENCHMARK_FILE.read_text(encoding="utf-8"))
    by_model: dict[str, list[dict]] = data.get("results_by_model", {})
    baseline_model = "gpt-4.1"
    baseline_rows = {r["url"]: r for r in by_model.get(baseline_model, [])}

    header = [
        "url",
        "model",
        "status",
        "baseline_cards",
        "model_cards",
        "delta_cards",
        "baseline_item_ids",
        "model_item_ids",
        "matched_item_ids",
        "missing_item_ids",
        "extra_item_ids",
        "item_id_recall_vs_gpt41",
        "item_id_precision_vs_gpt41",
        "error",
    ]
    rows_out: list[list[str]] = [header]

    for model, rows in by_model.items():
        model_map = {r["url"]: r for r in rows}
        for url, b in baseline_rows.items():
            t = model_map.get(url)
            if not t:
                rows_out.append(
                    [url, model, "missing_row", "0", "0", "0", "0", "0", "0", "0", "0", "0", "0", "missing row"]
                )
                continue

            b_cards = safe_cards(b)
            b_item_ids = non_empty_item_ids(b_cards)
            b_cards_n = len(b_cards)
            b_ids_n = len(b_item_ids)

            if "error" in t:
                rows_out.append(
                    [
                        url,
                        model,
                        "error",
                        str(b_cards_n),
                        "0",
                        str(-b_cards_n),
                        str(b_ids_n),
                        "0",
                        "0",
                        str(b_ids_n),
                        "0",
                        "0",
                        "0",
                        str(t.get("error", "")),
                    ]
                )
                continue

            t_cards = safe_cards(t)
            t_item_ids = non_empty_item_ids(t_cards)
            t_cards_n = len(t_cards)
            t_ids_n = len(t_item_ids)

            matched = len(b_item_ids.intersection(t_item_ids))
            missing = len(b_item_ids - t_item_ids)
            extra = len(t_item_ids - b_item_ids)
            recall = matched / b_ids_n if b_ids_n else 1.0
            precision = matched / t_ids_n if t_ids_n else 1.0

            rows_out.append(
                [
                    url,
                    model,
                    "ok",
                    str(b_cards_n),
                    str(t_cards_n),
                    str(t_cards_n - b_cards_n),
                    str(b_ids_n),
                    str(t_ids_n),
                    str(matched),
                    str(missing),
                    str(extra),
                    f"{recall:.4f}",
                    f"{precision:.4f}",
                    "",
                ]
            )

    with OUT_CSV.open("w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f)
        writer.writerows(rows_out)

    print(f"wrote={OUT_CSV.as_posix()}")


if __name__ == "__main__":
    main()

