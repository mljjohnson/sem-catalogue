## card_type = cta_builder

  - **When:** The block is a Forbes **CTA Builder** widget. Match any of:
      * `id="cta-builder"` (or id ends with/equals `cta-builder`), and/or
      * `class` contains `cta-builder`, and/or
      * `data-ecom-container` JSON has `"componentType":"CTA Builder"` (any casing).
  - **One row per block:** If multiple distinct CTA Builder sections appear in the article, emit one `cta_builder` per section.
  - **Never** classify these blocks as `product_card` or as table rows.
  - **Fields:** Use `.cta-builder__title` (or `componentTitle` from the container JSON) for product/title line;
      `data-ecom-product` on `.cta-builder__wrap` for itemId / itemName / itemBrand when present;
      primary button `.cta-builder__btn` / `.cta-builder-button` for `button_link`, `has_cta`, `cta_text`.
  - **position:** Number CTA builder blocks in **visible order** in the main story (1, 2, 3… alongside other non-FPO content as appropriate), or use a single consistent sequence for all non-FPO cards—do not duplicate `carousel_rail_index` (always 0).
  - **is_monetised:** always **false** for `cta_builder`.
