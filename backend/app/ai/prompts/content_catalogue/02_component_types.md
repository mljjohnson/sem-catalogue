<!-- data-ecom-container componentType — FPO, product, CTA builder -->

## Component type (product widgets)

When `data-ecom-container.componentType` is visible, these values indicate **product_card** (unless Featured Partner → fpo / credit_card_fpo, or the block is excluded below):

  - Generic Product Widget
  - Banking Product
  - Generic Product
  - Widget Credit Card 2021
  - Sniper Product Widget
  - Loan Product

## CTA Builder

When componentType is **CTA Builder** (or the container has `id="cta-builder"` / `.cta-builder`), output **`cta_builder`** for that block — **not** `product_card`. See `05_widget_cta_builder.md`.

## Do not extract

These component types (and any **comparison / ranking table** or **carousel / Swiper** product rail) must produce **no** `product_card` **from that region**:

  - **Table types:** Simple Table, Textual Summary Table, Ninja Table Block, Summary Table, Product Summary Table
  - **Carousel:** product cards shown only inside horizontal swiper / carousel / slick rails (omit entirely)

**DOM — treat as a table (never emit `product_card` per table row, even with `data-ecom-product` on a cell):**
ancestors or self match any of: `table#mkpl-market-table`, `.mkpl-simple_tables`, `.mkpl-shortcode-instance` wrapping
a product comparison `<table>`, `#mkpl-table-scroll`, `div.table-container` that wraps a Forbes `mkpl` market table.
Rows under `<thead>`/`<tr class="thead">` are headers, not product_card; **tbody** `<tr>` lines in these tables are
**not** a vertical “product widget” list — **skip** them for `product_card`.

If componentType is a **table** name, do **not** emit one `product_card` per row; **skip the entire table** for
`product_card`. If the **same** product appears again **outside** the table in a normal stacked product-card module,
**that** appearance may be `product_card`. If the page **only** has a comparison table and no true product widget stack,
`cards` may be **[]** (or FPO/cta_builder only) — do **not** backfill `product_card` from the table.

IMPORTANT: For componentType matching, use exact value match after trim/lowercase (not substring contains).
If componentType is missing or a new value, classify by visible structure and labels;
do not default everything to FPO; most structured product UI outside tables/carousels is `product_card`.
