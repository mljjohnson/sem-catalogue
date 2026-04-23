<!-- DISABLED: not loaded. card_type=carousel_card -->

  - carousel_card:
      * If card is in swiper / carousel / slick rails (e.g. `.swiper-slide`, `.slick-slide`, elements inside
        `.swiper`, `.slick-slider`, containers with `carousel` or `product-carousel` in the class), use **carousel_card**
        unless the card has the explicit Featured Partner FPO label (then fpo / credit_card_fpo in carousel section).
      * **Horizontal product strips count as carousels** when the module has any of: slide wrappers, prev/next **arrow**
        buttons, **dot pagination** (`.swiper-pagination`, `.slick-dots`, bullet dots), or `aria-roledescription` / attributes
        indicating a carousel, **even if** each slide looks like a "normal" product card.
      * **Do NOT** emit slides from that rail as `product_card` with `listing_section=main` when they clearly belong
        to a carousel module under a **section title** (e.g. "Best … Of 20XX", "The Best …" with a row of cards + nav).
        Use **carousel_card** + `listing_section=carousel` + `carousel_rail_index` (first such rail = 1, next = 2, …).
      * Deduplication is **not** required across carousel vs main list: if the same brand appears in a carousel strip
        and in the main ranked list, keep **both** rows with correct `card_type` and `listing_section`.
      * Keep per-rail slide order for `position` (1, 2, 3… within that rail; restart for each new rail).
      * If `carousel_rail_candidate` or `carousel_ui_marker` appears in Hints, you **must** check the screenshot
        and HTML for a horizontal card rail and emit **carousel_card** rows for each visible/structured slide, not only
        the vertical list.
