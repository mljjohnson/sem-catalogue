# carousel_card

**card_type** = `carousel_card`. Product (or FPO) tiles that live **inside** a Swiper / carousel / slider / editor rail — `listing_section: "carousel"`, `carousel_rail_index >= 1`.

## What this widget is

A card-shaped unit that **repeats horizontally** in a rail, often with “prev/next” or dots. Same person may also have **`product_card` in main** for the main list; both can coexist (additive) per main prompt.

## Signals

- Parent with carousel/swiper/slick class patterns (see hints in `extract_content.py`).
- Not the main vertical stack of “#1 / #2” full-width cards.

## Never classify as carousel_card

- Main column ranked list (full width) → **`product_card`** with `listing_section: "main"`.
- A **table** of products → **`table_widget`**.

## Field discipline

Match schema: positions restart per rail; links and `item_id` same rules as `product_card` when the tile is a product offer.

## Multimodal

Screenshot is useful to see rail boundaries and which tiles are in the scroller vs static content below.
