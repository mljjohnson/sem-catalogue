<!-- listing_section / position for product_card only -->

## listing_section / carousel_rail_index / position

- **listing_section=main** for the primary ranked product list in the page body (non-carousel product cards).
- **listing_section=carousel** only if the product card lives inside a swiper/carousel rail but is still a **product_card** (same product-card structure). Use **carousel_rail_index** ≥ 1 for that rail. Use **0** when `listing_section=main`.
- **position**: start at **1** for the first product card in that section, then 2, 3… In each carousel rail, positions restart at 1 for that rail.
- **is_monetised**: `false` for product cards in this mode (we are not classifying FPO rows).
