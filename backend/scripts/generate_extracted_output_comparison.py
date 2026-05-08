import json
from datetime import datetime
from pathlib import Path
from typing import Any


BENCHMARK_JSON = Path(
    "data/benchmarks/content_html_20260408_172212/model_benchmark_from_local_20260408_190841.json"
)
BASELINE_MODEL = "gpt-4.1"


def card_key(card: dict[str, Any]) -> tuple[str, str, str]:
    brand = (card.get("brand_name") or "").strip().lower()
    product = (card.get("product_name") or "").strip().lower()
    item_id = (card.get("item_id") or "").strip().lower()
    return (brand, product, item_id)


def summarize_card_set(cards: list[dict[str, Any]]) -> set[tuple[str, str, str]]:
    out: set[tuple[str, str, str]] = set()
    for c in cards:
        if isinstance(c, dict):
            out.add(card_key(c))
    return out


def jaccard(a: set[Any], b: set[Any]) -> float:
    if not a and not b:
        return 1.0
    if not a and b:
        return 0.0
    if a and not b:
        return 0.0
    inter = len(a.intersection(b))
    union = len(a.union(b))
    return inter / max(1, union)


def as_display_key(k: tuple[str, str, str]) -> str:
    return f"brand={k[0] or '-'} | product={k[1] or '-'} | item_id={k[2] or '-'}"


def main() -> None:
    data = json.loads(BENCHMARK_JSON.read_text(encoding="utf-8"))
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    out_dir = BENCHMARK_JSON.parent
    out_md = out_dir / f"benchmark_output_comparison_{ts}.md"
    out_csv = out_dir / f"benchmark_output_comparison_{ts}.csv"

    by_model = data.get("results_by_model", {})
    baseline_rows = {r["url"]: r for r in by_model.get(BASELINE_MODEL, [])}

    csv_lines = [
        "url,model,status,cards,item_ids,has_promotions,jaccard_vs_baseline,missing_keys_count,extra_keys_count,promo_delta,missing_nofollow_delta,error"
    ]
    md_lines = [
        f"# Extracted Output Comparison ({ts})",
        "",
        f"- Source: `{BENCHMARK_JSON.as_posix()}`",
        f"- Baseline model: `{BASELINE_MODEL}`",
        "",
        "## Per-URL Comparison",
        "",
    ]

    urls = sorted(baseline_rows.keys())
    for url in urls:
        base = baseline_rows[url]
        base_ok = "error" not in base
        base_out = base.get("output") if base_ok else {}
        base_cards = base_out.get("cards", []) if isinstance(base_out, dict) else []
        base_set = summarize_card_set(base_cards if isinstance(base_cards, list) else [])
        base_summary = base.get("summary") or {}
        base_promo = int(base_summary.get("promo_count") or 0)
        base_missing_nf = int(base_summary.get("external_missing_nofollow") or 0)

        md_lines.append(f"### {url}")
        md_lines.append("")
        md_lines.append("| Model | Status | Cards | Item IDs | Jaccard vs gpt-4.1 | Missing keys | Extra keys | Promo delta | Missing nofollow delta |")
        md_lines.append("|---|---|---:|---:|---:|---:|---:|---:|---:|")

        for model, rows in by_model.items():
            row = next((r for r in rows if r.get("url") == url), None)
            if not row:
                continue

            if "error" in row:
                err = str(row.get("error", "unknown_error")).replace(",", ";")
                csv_lines.append(
                    f"{url},{model},error,0,0,,0,0,0,0,0,{err}"
                )
                md_lines.append(f"| {model} | error | 0 | 0 | 0.000 | 0 | 0 | 0 | 0 |")
                continue

            out = row.get("output") or {}
            cards = out.get("cards", []) if isinstance(out, dict) else []
            cards = cards if isinstance(cards, list) else []
            model_set = summarize_card_set(cards)
            jac = jaccard(base_set, model_set)
            missing = list(base_set - model_set)
            extra = list(model_set - base_set)

            summary = row.get("summary") or {}
            promo = int(summary.get("promo_count") or 0)
            missing_nf = int(summary.get("external_missing_nofollow") or 0)
            promo_delta = promo - base_promo
            missing_nf_delta = missing_nf - base_missing_nf
            cards_n = int(summary.get("cards") or 0)
            item_ids_n = int(summary.get("item_id_count") or 0)
            has_promotions = bool(summary.get("has_promotions_page"))

            csv_lines.append(
                ",".join(
                    [
                        url,
                        model,
                        "ok",
                        str(cards_n),
                        str(item_ids_n),
                        str(has_promotions),
                        f"{jac:.6f}",
                        str(len(missing)),
                        str(len(extra)),
                        str(promo_delta),
                        str(missing_nf_delta),
                        "",
                    ]
                )
            )

            md_lines.append(
                f"| {model} | ok | {cards_n} | {item_ids_n} | {jac:.3f} | {len(missing)} | {len(extra)} | {promo_delta:+} | {missing_nf_delta:+} |"
            )

            # Add compact examples for non-baseline models when content differs materially.
            if model != BASELINE_MODEL and (len(missing) > 0 or len(extra) > 0):
                missing_examples = ", ".join(as_display_key(x) for x in missing[:2])
                extra_examples = ", ".join(as_display_key(x) for x in extra[:2])
                if missing_examples:
                    md_lines.append(f"- `{model}` missing examples: {missing_examples}")
                if extra_examples:
                    md_lines.append(f"- `{model}` extra examples: {extra_examples}")

        md_lines.append("")

    out_csv.write_text("\n".join(csv_lines) + "\n", encoding="utf-8")
    out_md.write_text("\n".join(md_lines) + "\n", encoding="utf-8")
    print(f"wrote_comparison_csv={out_csv.as_posix()}")
    print(f"wrote_comparison_md={out_md.as_posix()}")


if __name__ == "__main__":
    main()

