<!-- DISABLED: not loaded. Reusable table/carousel layout archetypes. -->

## Layout archetypes (high recall)

These patterns often appear on Advisor + Health verticals. They do **not** replace the global rules; they make sure
common layouts are not skipped.

### A) "Best … of 20XX" horizontal card strip (carousel)

- A **section heading** like `Best … Companies Of 2026`, `The Best …`, or similar.
- **Multiple product cards in one horizontal row** (often 3–4 visible) with a **circular prev/next** control
  and/or **dot pagination** under the row.
- Cards share one template: company name, "Best for …" line, blurb, **Learn More** (or **Shop Now** on Health),
  logo thumbnail.
- **MUST** emit these cards as **carousel_card** (listing_section=**carousel**, carousel_rail_index>=1, per-slide position 1..N),
  not as `product_card` in the main list, **unless** the same card is only in the main vertical list with no rail UI
  in that module (then product_card is correct for that copy).

### B) "… Software Comparison" / vendor matrix (table)

- Heading such as `HCM Software Comparison`, or intro text: "quick look at how the top … compare".
- **Header row** with columns like **Company** + **(Forbes Advisor) Rating** + **Best For** + **Price** + **Learn More** / **View More**.
- Rows have logos + CTA. Emit **one table_widget per data row**; CTA text may be "View More", "Shop Now", or "Learn More".

### C) "Comparison: Best …" (Health / long-form table)

- Heading **Comparison: Best [Category]** (Forbes Health often uses a grey header bar).
- Columns like **PRODUCT**, **FORBES HEALTH RATING** (or similar), **BEST FOR**, **PRICE**, **LEARN MORE** / **SHOP NOW** with row-level CTAs.
- Emit as **table_widget** for every product row, even when a separate **"The Best …"** carousel exists above/below
  with overlapping products (keep both widget types per your duplication rules).

### D) Same page, carousel + table + main cards

- If the page has a **swipeable strip** and a **comparison table** and **stacked/vertical** product cards, you must
  return rows for **each visible widget** when hints (or DOM/screenshot) show all three. Do not return only the vertical list.
