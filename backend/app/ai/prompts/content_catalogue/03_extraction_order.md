<!-- DISABLED: not loaded (product + FPO only). Pass order when table/carousel types return. -->

## Structural fallback rules (when componentType is missing/new)

  - REQUIRED EXTRACTION ORDER:
      * First run a dedicated TABLE pass across the page and classify all valid table rows as table_widget.
      * Then run CTA Builder pass and carousel/main-card pass.
      * Do not reclassify already-detected table rows as product_card in later passes.
