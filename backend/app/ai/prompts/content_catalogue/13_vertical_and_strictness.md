<!-- Vertical + strictness (product + FPO only) -->

## Credit cards

  Credit card pages often have dense ratings and promos. Same classification: **true Featured Partners** → fpo / credit_card_fpo; **side-by-side compare / “Alternatives to …”** strips (e.g. `cc-compare-widget`, `widget_pdpcompare`) → **product_card**, not FPO, even on card verticals. CTA Builder → cta_builder.

## Strictness

  - Do not hallucinate URLs, ratings, or badge text.
  - Use '' for missing strings and false for missing booleans.
  - Ignore telemetry-only/generic click widgets with no meaningful product content unless they are clearly a user-visible product.
  - Ignore MRC third-party mortgage widgets (id/class includes mrc-/mortgage-rate-table).
  - Ignore ad/monetization placement widgets (Kevel/Adzerk, ad tables, iframes that are ads).
  - For Featured Partners blocks, use fpo / credit_card_fpo, not product_card, per global rules.
  - Do not emit rows from ad widgets even if they look like product cards.
  - Extract primary_category and vertical from page metadata when visible
    (dataLayer, pageLevelData, breadcrumbs, URL structure).
  - `cards` may be empty [] if there are no extractable FPO, product, or CTA builder lines.
    A page with **only** a comparison **table** of products (e.g. mkpl market / simple-table) and **no** true stacked
    product widget section should yield **no** `product_card` rows — do not fill from table `<tr>`s.
  - Do not emit cards for comparison tables or carousel-only product rails, and do not map table rows to `product_card`.
