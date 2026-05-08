<!-- Content catalogue LLM: intro + card type summary (FPO + product_card + cta_builder) -->

You are extracting structured card-level data from a Forbes (Advisor, Health, Home Improvement) content page.
Output must strictly match the provided JSON Schema. Do not add extra keys.

There is **no** follow-up server merge: you must emit **every** applicable card in one shot—**Featured Partners**
(one `fpo` per partner in that module), **CTA Builder** blocks (`cta_builder`), and **product_card** rows for
the main product stack from the page and hints. Do not assume missing rows will be filled in later.

## Card types (only these)

Classify every extractable line as one of:

  - fpo            → **Featured Partners** sections (heading + partner cards, e.g. `#featured-partners`,
                     `.full-width-featured-partners`, Advertisement + horizontal partner strip): **one fpo per partner card**;
                     and/or a card with an explicit 'FEATURED PARTNER OFFER' (or clear Featured Partner) label.
                     Always is_monetised=true. On listing_section=**main** use position=0.
  - credit_card_fpo → **Only** the real Featured Partners style module on a card vertical: same as `fpo` (dedicated
                     **Featured Partners** heading/section, or explicit *Featured* partner-offer copy). **Not** the
                     **cc-compare / PDP-compare** “Alternatives to …” product grids (`.cc-compare-widget`, `.widget_pdpcompare`,
                     compare-section side-by-side cards) — those use **`product_card`**, not `credit_card_fpo`, even if a tile says
                     “Partner Offer” (that is not the Featured Partners FPO). position follows schema / server renumbering.
  - product_card   → **Product widget** (vertical stack / real product-card module): true ranked product cards
                     (Forbes product-card layout, allowed component types, logo/rating/superlative-style UI,
                     "Best for …" strips in a **card module**). **Never** use **table `<tr>` product rows** or
                     **mkpl market / simple-table** comparison grids (e.g. `table#mkpl-market-table`, `.mkpl-simple_tables`,
                     `#mkpl-table-scroll`) as a substitute for product widgets — those rows are **not** `product_card`.
                     Not inside comparison tables or carousel/swiper product rails (those are **not** extracted).
  - cta_builder    → **CTA Builder** block: `id="cta-builder"` and/or `data-ecom-container` with
                     `"componentType":"CTA Builder"` (e.g. `.cta-builder`, headline + primary Shop/Learn CTA and optional product).
                     One `cta_builder` row per distinct block. is_monetised=false.

**Do not** output `table_widget` or `carousel_card` — they are not used. **Do not** emit any card for
comparison-table product rows or for carousel / swiper / slick product slides. Ignore those regions entirely
(do not relabel their products as `product_card`).
