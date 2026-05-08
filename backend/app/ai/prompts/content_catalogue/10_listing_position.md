<!-- listing — main; positions for FPO, product_card, cta_builder -->

## listing_section / carousel_rail_index / position

  - In this schema, `listing_section` is always **main**. Set **carousel_rail_index** to **0** for every card
    (carousel slides are not extracted as cards).
  - **position**:
      - fpo and credit_card_fpo on the page: use **0** (or a single agreed convention if multiple FPOs appear).
      - product_card and cta_builder: **1, 2, 3 …** in a sensible global top-to-bottom order in the main story.
        Do not assign positions to skipped table or carousel content.

  - Do NOT infer position from analytics attributes like itemCategory/quantity if visible card order disagrees.
