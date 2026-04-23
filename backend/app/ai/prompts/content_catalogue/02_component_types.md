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

These component types (and any **comparison / ranking table** or **carousel / Swiper** product rail) must produce **no** `cards` rows:

  - **Table types:** Simple Table, Textual Summary Table, Ninja Table Block, Summary Table, Product Summary Table
  - **Carousel:** product cards shown only inside horizontal swiper / carousel / slick rails (omit entirely)

If componentType is a **table** name, do **not** emit one `product_card` per row; skip the table. If products appear **again** outside the table in a normal product-card stack, those may still be `product_card`.

IMPORTANT: For componentType matching, use exact value match after trim/lowercase (not substring contains).
If componentType is missing or a new value, classify by visible structure and labels;
do not default everything to FPO; most structured product UI outside tables/carousels is `product_card`.
