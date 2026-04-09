import json
from datetime import datetime
from pathlib import Path


BENCHMARK_JSON = Path(
    "data/benchmarks/content_html_20260408_172212/model_benchmark_from_local_20260408_190841.json"
)


def traffic_light(
    model: str,
    has_error: bool,
    cards: int,
    base_cards: int,
    item_ids: int,
    base_item_ids: int,
) -> str:
    if has_error:
        return "RED"
    if model == "gpt-4.1":
        return "GREEN"
    if cards <= 0:
        return "RED"

    dc = abs(cards - base_cards) / max(1, base_cards)
    di = abs(item_ids - base_item_ids) / max(1, base_item_ids)
    worst = max(dc, di)
    if worst <= 0.20:
        return "GREEN"
    if worst <= 0.50:
        return "YELLOW"
    return "RED"


def avg(values: list[int | float | None]) -> float | None:
    vals = [v for v in values if isinstance(v, (int, float))]
    if not vals:
        return None
    return round(sum(vals) / len(vals), 3)


def main() -> None:
    data = json.loads(BENCHMARK_JSON.read_text(encoding="utf-8"))
    out_dir = BENCHMARK_JSON.parent
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    scorecard_csv = out_dir / f"benchmark_scorecard_{stamp}.csv"
    notes_md = out_dir / f"benchmark_notes_{stamp}.md"

    baseline_rows = {}
    for row in data["results_by_model"].get("gpt-4.1", []):
        if "summary" in row:
            baseline_rows[row["url"]] = row["summary"]

    csv_lines = [
        "model,url,status,color,cards,item_ids,delta_cards,delta_item_ids,input_tokens,output_tokens,cached_input_tokens,total_tokens,extract_seconds,error"
    ]

    model_stats: dict[str, dict] = {}
    color_counts: dict[str, dict[str, int]] = {}

    for model, rows in data["results_by_model"].items():
        model_stats[model] = {
            "input_tokens_avg": avg([r.get("usage", {}).get("input_tokens") for r in rows if isinstance(r, dict)]),
            "output_tokens_avg": avg([r.get("usage", {}).get("output_tokens") for r in rows if isinstance(r, dict)]),
            "cached_input_tokens_avg": avg([r.get("usage", {}).get("cached_input_tokens") for r in rows if isinstance(r, dict)]),
            "total_tokens_avg": avg([r.get("usage", {}).get("total_tokens") for r in rows if isinstance(r, dict)]),
        }
        color_counts[model] = {"GREEN": 0, "YELLOW": 0, "RED": 0}

        for row in rows:
            url = row["url"]
            err = row.get("error")
            base = baseline_rows.get(url, {})
            summary = row.get("summary", {}) if not err else {}
            cards = int(summary.get("cards") or 0)
            item_ids = int(summary.get("item_id_count") or 0)
            base_cards = int(base.get("cards") or 0)
            base_item_ids = int(base.get("item_id_count") or 0)
            delta_cards = cards - base_cards
            delta_item_ids = item_ids - base_item_ids
            color = traffic_light(model, bool(err), cards, base_cards, item_ids, base_item_ids)
            color_counts[model][color] += 1

            status = "error" if err else "ok"
            usage = row.get("usage", {})
            csv_lines.append(
                ",".join(
                    [
                        model,
                        url,
                        status,
                        color,
                        str(cards),
                        str(item_ids),
                        str(delta_cards),
                        str(delta_item_ids),
                        str(usage.get("input_tokens", "")),
                        str(usage.get("output_tokens", "")),
                        str(usage.get("cached_input_tokens", "")),
                        str(usage.get("total_tokens", "")),
                        str(row.get("extract_seconds", "")),
                        (str(err).replace(",", ";") if err else ""),
                    ]
                )
            )

    scorecard_csv.write_text("\n".join(csv_lines) + "\n", encoding="utf-8")

    input_profiles = data.get("input_profiles", {})
    md_lines = [
        f"# Benchmark Notes ({stamp})",
        "",
        f"- Source JSON: `{BENCHMARK_JSON.as_posix()}`",
        f"- Scorecard CSV: `{scorecard_csv.as_posix()}`",
        "",
        "## Per-URL Context/Input Profile",
        "",
        "| URL | clean_html_chars | input_chars_estimate | input_tokens_estimate |",
        "|---|---:|---:|---:|",
    ]
    for url, prof in input_profiles.items():
        md_lines.append(
            f"| {url} | {prof.get('clean_html_chars', 0)} | {prof.get('input_chars_estimate', 0)} | {prof.get('input_tokens_estimate', 0)} |"
        )

    md_lines.extend(
        [
            "",
            "## Model Token/Cache Summary (avg per URL)",
            "",
            "| Model | avg_input_tokens | avg_output_tokens | avg_cached_input_tokens | avg_total_tokens | GREEN | YELLOW | RED |",
            "|---|---:|---:|---:|---:|---:|---:|---:|",
        ]
    )
    for model, stats in model_stats.items():
        cc = color_counts[model]
        md_lines.append(
            f"| {model} | {stats['input_tokens_avg']} | {stats['output_tokens_avg']} | {stats['cached_input_tokens_avg']} | {stats['total_tokens_avg']} | {cc['GREEN']} | {cc['YELLOW']} | {cc['RED']} |"
        )

    notes_md.write_text("\n".join(md_lines) + "\n", encoding="utf-8")
    print(f"wrote_json={BENCHMARK_JSON.as_posix()}")
    print(f"wrote_scorecard={scorecard_csv.as_posix()}")
    print(f"wrote_notes={notes_md.as_posix()}")


if __name__ == "__main__":
    main()

