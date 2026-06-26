# Extractor context for the fix agent

Read this FIRST, before exploring. It is the orientation you would otherwise
have to reconstruct by grepping. It does not replace reading the actual code for
the specific bug you are fixing — line numbers drift and details change — but it
saves you the cold-start. The system prompt has the authoritative code map and
the section-isolation rules; this doc fills in the *domain* (what Forbes pages
look like, what the cards mean, where bugs usually live).

You may ONLY edit two files: `backend/app/ai/extract_beta.py` and
`backend/app/ai/extract_beta_prompts.py`. Everything else is read-only.

---

## 1. The mental model in one paragraph

A Forbes Advisor page is parsed into a flat list of **cards**. Each card is one
*widget instance* — a product card, a row of a comparison table, a Featured
Partner Offer (FPO), a CTA banner, a carousel slide. The extractor finds every
candidate node in the DOM (mostly via `data-ecom-product` attributes), classifies
each one's widget type **deterministically from its DOM ancestors**, builds one
numbered "context" per node, sends them all in **one** LLM call, and gets back
one card per context. URLs and several derived fields are then injected by the
server — the LLM never emits them. A page "extracted wrong" almost always means:
a node was wrongly dropped, wrongly classified, wrongly merged/duplicated, or a
server-injected field came out wrong.

## 2. Pipeline order (what runs, in sequence)

`extract_beta(url, html, model)` (~L1887) orchestrates:

1. `gather_product_contexts(html)` (~L889) — walk the DOM, find every
   `data-ecom-product` node, synthesise rows for HTML-only table rows, attach an
   ancestor-derived context string + a `widget_type_hint` per node.
2. `_synthesize_missing_table_rows`, `_promote_section_siblings` — recover table
   rows / sibling nodes that lack a marker.
3. `_collapse_table_rows` / `_merge_row_cells` (~L1570 / L1608) — collapse the
   per-*cell* contexts of ONE table render into one row.
4. **Mobile-table drop**: right after collapse, contexts whose
   `widget_type_hint == "table_widget_mob"` are filtered out *at source* (we do
   not catalogue mobile renders — they duplicate the desktop render and never
   appear on the desktop screenshot the validator sees). If a comparison table
   is missing/duplicated, check this and the collapse step.
5. `_build_schema()` (~L1693) + `resolve_prompt(page_type, vertical)` — build the
   schema and the system prompt (BASE + the section's PATH_ADDENDA entry).
6. ONE LLM call with all numbered contexts → one card per context.
7. `_extract_link_signals` (~L501) — server splits anchors into `image_link`,
   `name_link`, `button_links[]`, `other_links[]` and injects them. The LLM
   never sees or emits URLs.
8. Derived fields computed server-side (see §5).

## 3. Card taxonomy (`card_type` / `widget_type_hint` values)

`widget_type_hint` is computed deterministically from ancestor DOM and is the
authoritative classification; the LLM only overrides on clear contradiction.

| value | what it is | DOM signal |
|---|---|---|
| `product_card` | standalone product card (the default) | none of the below |
| `carousel_card` | a slide in a carousel/rail | ancestor `swiper-slide` / `slick-slide` / `er-slide` |
| `table_widget` | a comparison-table row (generic) | ancestor `<table>` or div-table class |
| `table_widget_desk` | desktop render of a table row | ancestor class has `summary-table_desk` |
| `table_widget_mob` | **mobile** render of a table row — DROPPED at step 4, never catalogued | ancestor class has `summary-table_mob` |
| `fpo` | Featured Partner Offer | `Featured Partner` label/badge in snippet |
| `cta_builder` | a CTA-builder banner widget | ancestor id/class has `cta-builder` |
| `header_cta` | Forbes-internal "Get Matched" / "Find a …" funnel banner | internal-journey funnel markers |
| `sticky_header` | sticky credit-card header bar | ancestor class `sticky-cc-header` |

Mobile vs desktop tables: Forbes renders the SAME comparison table twice in the
DOM (one mobile, one desktop layout). We only keep the desktop render. Do not
"fix" a missing-row problem by re-enabling mobile rows.

CTA widgets (`cta_builder`, `header_cta`, `sticky_header`) are first-class
catalogue entries and must NEVER be skipped, even though they aren't products.

## 4. Forbes DOM patterns you will grep for

- `data-ecom-product` — the JSON-bearing attribute on most product nodes. Carries
  `itemId`, `itemName`, `itemBrand`, affiliation, etc. The server cleans these
  before extraction; the LLM is told to copy `item_id` verbatim, never re-infer.
- Placeholder funnel boxes with itemId/itemName == `"forbes"` / `"advisor"` are
  stripped by the server before extraction. Any CTA context that survives is real.
- Title sources (in priority order): `product-card-title`, `cc-card__title`,
  `mkpl-product-name`, then the visible H3/H4.
- Partner-network brands (Rakuten, Impact, CJ/Commission Junction, Fintel, Tune,
  Short.io, Awin, ZipHearing, "Has Offers", "Advisor Internal Journey") go in
  `network`, NOT `brand_name`.

## 5. Server-computed fields (do NOT try to fix these via the prompt)

These are set deterministically AFTER the LLM call. If one is wrong, the fix is
in `extract_beta.py` (usually `_extract_link_signals`), not the prompt:

- `is_monetised` — true iff any of `image_link`, `name_link`, or any
  `button_links[*]` has `link_type == "external"`. `other_links` is excluded by
  design. The prompt tells the LLM to leave it `false`.
- `cta_text` / `has_cta` — **DOM-first**: if `button_links[0].text` exists (true
  for tables + CTA builder), the server uses it. Otherwise the LLM's value is
  kept (necessary for product cards whose CTA anchor lacks a recognisable verb).
- link URLs (`image_link`, `name_link`, `button_links`, `other_links`) — always
  injected server-side. The LLM is told NOT to emit them.

So: "wrong/missing URL or monetised flag" → `_extract_link_signals`. "CTA text
wrong on a table" → `_extract_link_signals` button detection. "CTA text wrong on
a product card with no DOM button" → the prompt (BASE or the section addendum).

## 6. Where bugs usually live (symptom → suspect)

- **Card missing from output** → it was filtered/dropped. Check the node filters
  in `gather_product_contexts`: `_is_text_only_node` / `_is_image_only_node` /
  `_is_anchor_only_node` / `_is_footnote_node` (~L223/251/801/852), or the mobile
  drop (step 4), or the LLM SKIP rules in BASE_PROMPT.
- **Missing comparison-table row** → `_synthesize_missing_table_rows` (~L1335) or
  `_collapse_table_rows` (~L1570).
- **Duplicate / merged rows** → `_collapse_table_rows` / `_merge_row_cells`.
- **Wrong widget_type / card_type** → `_classify_parent_widget` /
  `_classify_by_ancestor` (~L277 / L375), or `_is_fpo` / `_fpo_label`
  (~L215 / L176).
- **Wrong superlative / "Most Popular" mislabelled** → prompt. `is_most_popular`
  is a boolean wrapper flag, never a superlative; superlative is a NARROW
  editorial "Best for …" / "Editor's Pick" field — empty is correct more often
  than a guess.
- **Wrong brand vs network** → prompt brand rules, but if `item_brand` itself is
  wrong it's the DOM/cleaning step.

## 7. Section isolation — where your fix goes (summary; full rules in system prompt)

The system prompt is `BASE_PROMPT` (shared, every page) + the matching
`PATH_ADDENDA[(page_type, vertical)]` entry (appended for that path ONLY).
`resolve_prompt` matches most-specific-first:
`(pt, v) → (pt, "*") → ("*", v) → BASE only`.

Decision order for WHERE to put a fix:
1. **DEFAULT — section addendum.** If the model needs different *guidance* for
   this kind of page, add/extend `PATH_ADDENDA[(page_type, vertical)]` in
   `extract_beta_prompts.py`. Physically cannot affect other sections — safest.
2. **Targeted code fix** in `extract_beta.py` — when the bug is in how the DOM is
   parsed/classified/collapsed or how links/fields are injected. Shared logic;
   make it correct and well-conditioned, not a loosening of shared behaviour.
3. **BASE_PROMPT** — only if the guidance is genuinely correct for EVERY section.

Forbidden: per-page hacks keyed to a single URL or brand name. A fix scoped to a
whole section (a page_type/vertical path) is encouraged and is NOT a per-page
hack.

## 8. Investigation recipe

You are given (in the user message) paths to `page.html` (the exact archived
DOM), `baseline_cards.json` (what the extractor produced), and
`extraction_debug.json` (contexts gathered vs sent, widget hints, matched prompt
path). The HTML is large — **Grep it**, don't read it whole. Typical loop:

1. Read the validator complaint: which card is missing/extra/wrong.
2. Grep `page.html` for the relevant node (e.g. the brand name, `summary-table`,
   `data-ecom-product`, `Featured Partner`).
3. Map that DOM to the function in §2/§6 that should have handled it.
4. Read that function in `extract_beta.py`, form a hypothesis for WHY it failed.
5. Make the smallest correct, general fix in the right location (§7). State your
   hypothesis and which location you chose. Then stop — the supervisor re-runs it.
