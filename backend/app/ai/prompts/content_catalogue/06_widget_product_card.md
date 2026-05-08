<!-- card_type=product_card — true product widgets (not tables, not carousels, not CTA builder) -->

  - product_card (product widget):
      * The default type for any **real** product/offer line that is not fpo / credit_card_fpo per Featured Partner rules
        and not a **CTA Builder** block (`cta_builder`).
      * **HARD — comparison tables are NOT product widgets:** A dense grid of bank/vendor rows with columns such as
        ACCOUNT, FORBES ADVISOR RATING, BEST FOR, ANNUAL PERCENTAGE YIELD, MINIMUM DEPOSIT, TERMS, **LEARN MORE** /
        **View More** in a **single `<table>`** (Forbes `mkpl` / “Simple Table” / `mkpl-market-table` style) is a
        **table listing**, not a product-card stack. You must **not** copy each `<tr>` into a `product_card` row.
        The model must **not** “rescue” table products into `product_card` when the page has no true vertical
        product-card modules — an empty `product_card` list is correct in that case.
      * **Do not** emit `product_card` for products that appear **only** inside a comparison table row or **only** inside
        a horizontal carousel / swiper / slick product rail — those regions are skipped entirely. This includes
        `data-ecom-product` on nodes **inside** an excluded `<table>`: still **not** `product_card`.
      * Product cards must show real product identity (brand/name) when present in the page or embedded JSON.
      * HARD RULE: stacked blocks with
        superlative / 'Best for …' + product name + CTA (Learn More / Shop Now / View More / Apply)
        and/or expandable **Our Expert Take** / **Pros & Cons** / **Card Details** are product cards when not in a table/carousel/CTA builder.
      * HARD RULE: containers with classes like **cc-widget-wrapper**, **all-cardboxes**,
        **cc-wrapper-inner[data-ecom-product]**, or heading class **title_above_card** are product-card UIs.
      * HARD RULE: componentType in the product allowlist
        (Generic Product Widget, Banking Product, Generic Product, Widget Credit Card 2021, Sniper Product Widget, Loan Product)
        → emit **product_card** from that container, except **CTA Builder** and **table** component types.
      * HARD RULE: **Widget Credit Card 2021** in **cc-widget-wrapper**-style cards → product_card.
      * HARD RULE: **Product-vs-product comparison** rows (e.g. **`.cc-compare-widget`**, **`.widget_pdpcompare`**, **`.compare-section`**, **`.cc-card-container`** in a 2–3 up “Alternatives to …” / compare strip with `data-ecom-product` on each card) are **`product_card`**, not `fpo` / `credit_card_fpo`. This is a different template from the **Featured Partners** module.
      * Hints: if **product_widget_summary** shows all_cardboxes / cc_widget_wrappers / expert_take high counts, ensure you
        are not under-extracting `product_card` rows where the layout is a true vertical stack (not a table or carousel).
