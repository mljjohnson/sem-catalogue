# cta_builder

**card_type** = `cta_builder`. Dedicated CTA / “builder” blocks: a title + primary button(s), **not** a full product-ranking card and **not** a table row. `listing_section: "main"`, `carousel_rail_index: 0`.

## What this widget is

- Page sections like `#cta-builder`, `.cta-builder` with a headline and one CTA (or prescribed structure from hints).
- “Compare”, “get started”, or similar **without** a full product identity card in the same block per main rules.

## Never classify as cta_builder

- A normal **`product_card`** with logo, title, rate, and Apply — that’s still product_card or credit_card per layout.
- **Table** product rows — **`table_widget`**.

## Field discipline

CTA text and `button_link` primary; other fields often empty. Follow schema required keys with `""` / null-equivalents as allowed.

## Multimodal

Often a colored box or full-width block; distinguish from in-list cards above/below.
