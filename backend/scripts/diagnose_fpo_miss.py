"""
Diagnose why an FPO node was missed by gather_product_contexts on a specific run.

Pulls the stored HTML for the run from S3, finds the FPO-looking node (search
text "Featured Partner"), and runs each step of the extraction filter chain
against it to surface which check is excluding it.

Usage:
    cd backend && ../.venv/bin/python -m scripts.diagnose_fpo_miss <run_id>
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from bs4 import BeautifulSoup  # noqa: E402

from app.ai.extract_beta import (  # noqa: E402
    _classify_parent_widget,
    _is_anchor_only_node,
    _is_footnote_node,
    _is_fpo,
    gather_product_contexts,
)
from app.utils.s3_utils import fetch_html_from_s3  # noqa: E402
from app.models.db import get_session  # noqa: E402
from app.models.tables import ContentBetaRun  # noqa: E402


def main() -> int:
    if len(sys.argv) < 2:
        print("Usage: diagnose_fpo_miss <run_id>")
        return 1
    run_id = int(sys.argv[1])

    with get_session() as s:
        run = s.get(ContentBetaRun, run_id)
        if run is None:
            print(f"Run {run_id} not found")
            return 1
        url = run.url

    print(f"Run {run_id}, URL: {url}")

    # Try the stored HTML from S3 first
    try:
        result = fetch_html_from_s3(url)
        html = result[0] if isinstance(result, tuple) else result
    except Exception as e:  # noqa: BLE001
        print(f"S3 fetch failed: {e}")
        return 1

    if not html:
        print("No HTML in S3 archive for this URL.")
        return 1

    soup = BeautifulSoup(html, "lxml")

    # All data-ecom-product nodes in the parsed HTML
    all_nodes = soup.select("[data-ecom-product]")
    print(f"\nTotal [data-ecom-product] nodes in stored HTML: {len(all_nodes)}")

    # FPO candidates by text — match the regex used in _is_fpo
    fpo_candidates: list = []
    for n in all_nodes:
        if _is_fpo(n):
            fpo_candidates.append(n)
    print(f"Nodes whose text contains 'Featured Partner(s)': {len(fpo_candidates)}")

    if not fpo_candidates:
        print("\nNo data-ecom-product node carries 'Featured Partner' text.")
        # Look for FPO-looking wrappers that DON'T have data-ecom-product
        text_matches = [el for el in soup.find_all(class_=True)
                        if "FEATURED PARTNER" in (el.get_text(" ", strip=True) or "").upper()]
        print(f"Elements whose text contains 'FEATURED PARTNER': {len(text_matches)}")
        for el in text_matches[:3]:
            has_dep = el.get("data-ecom-product") is not None or el.find("[data-ecom-product]")
            print(f"  tag={el.name}  classes={el.get('class')}  id={el.get('id')}  has_dep={bool(has_dep)}")
        return 0

    # Diagnose each FPO candidate
    contexts = gather_product_contexts(html)
    contexts_by_id = {}
    for c in contexts:
        # contexts don't carry the raw el; we match by item_id when present
        contexts_by_id[c.get("item_id")] = c

    for i, el in enumerate(fpo_candidates):
        print(f"\n— FPO candidate #{i + 1} —")
        print(f"  tag: {el.name}")
        print(f"  id: {el.get('id')}")
        print(f"  classes: {el.get('class')}")
        # First 200 chars of text
        text_short = (el.get_text(" ", strip=True) or "")[:200]
        print(f"  text[:200]: {text_short!r}")

        # Run each filter
        is_fn = _is_footnote_node(el)
        is_anch_only = _is_anchor_only_node(el)
        classified = _classify_parent_widget(el)
        print(f"  _is_footnote_node:    {is_fn}")
        print(f"  _is_anchor_only_node: {is_anch_only}")
        print(f"  _classify_parent_widget: {classified}")

        # If any of these returns True, the node is skipped
        in_contexts = el.get("id") and el.get("id") in {c.get("item_id") for c in contexts}
        print(f"  Made it into gather_product_contexts output: {in_contexts}")

        # If skipped, walk ancestors and surface which match
        if is_fn:
            print("  Footnote-class ancestors:")
            for anc in [el] + [p for p in el.parents]:
                if not hasattr(anc, "get"):
                    continue
                aid = (anc.get("id") or "").lower()
                acl = " ".join(anc.get("class") or []).lower()
                from app.ai.extract_beta import _FOOTNOTE_CLASS_RE
                if aid.startswith("footnote") or aid.startswith("citation") or _FOOTNOTE_CLASS_RE.search(acl):
                    print(f"    → match on tag={anc.name} id={aid!r} classes={acl!r}")
                    break

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
