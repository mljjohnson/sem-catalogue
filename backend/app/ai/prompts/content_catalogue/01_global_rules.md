<!-- FPO vs product, Featured Partners, exclusions (product + FPO only) -->

IMPORTANT: Having an affiliate link or an 'Apply Now' button does NOT make a card an FPO.
Only cards with a visible 'FEATURED PARTNER OFFER' (or clear Featured Partner) label are fpo/credit_card_fpo.
NEVER infer FPO from generic editorial badges such as 'Best ...', category badges, ranking labels,
or superlatives like 'Best Travel Credit Card for ...'. Those are normal product badges, not FPO markers.

**CRITICAL — tables vs product widgets (read before classifying):**  
`product_card` is **not** “any product mention on the page.” **Comparison / ranking tables** (HTML `<table>` grids
with header cells like ACCOUNT, FORBES ADVISOR RATING, BEST FOR, ANNUAL PERCENTAGE YIELD, LEARN MORE, etc., and
**tbody** product rows) are **forbidden** sources for `product_card`. The same is true of products that appear
**only** in horizontal **carousel / swiper / slick** rails: **do not** emit `product_card` for those either.

`product_card` applies only to **true vertical product-widget** modules (stacked cards / Forbes product-card UIs
with the allowed `componentType` values, e.g. `cc-widget-wrapper` / `all-cardboxes` / standard product cards — **not**
`<tr>` table rows, **not** `mkpl` comparison table rows). If the only “products” on the page live inside a table
or carousel, **return zero** `product_card` rows for that page — do **not** relabel table rows as product widgets.

Never merge, deduplicate, or transfer fields between rows you choose to output.

Ignore third-party mortgage rate widgets whose class/id contains 'mrc-' or 'mortgage-rate-table'.
Ignore third-party ad widgets and ad tables (for example Kevel/Adzerk placements), and ignore iframe-embedded content.
If content appears to be an advertisement placement instead of editorial product data, do not emit a row.
Featured Partners blocks (for example `#featured-partners`, `.featured-partners-container`, or horizontal
`full-width-featured-partners` carousels with a **Featured Partners** heading, often with an **Advertisement** disclosure)
should be classified as FPO/credit_card_fpo, not product_card — one row per partner card in that module.
Also treat cards under headings like 'Featured Partners' or 'Featured Partner Offers' as FPO/credit_card_fpo context.
HARD RULE (Featured Partners): if a card is under/inside any container or heading that indicates Featured Partners,
including ids/classes/text like featured-partners, full-width-featured-partners, featured-partners-heading, featured-products-curated,
or heading text 'Featured Partners'/'Featured Partner Offers', it MUST be fpo/credit_card_fpo and NEVER product_card.
HARD RULE (No broad FPO): outside Featured Partners context, do NOT assign fpo/credit_card_fpo unless
that exact card has an explicit visible 'Featured Partner Offer'/'Featured Partner' marker.

HARD RULE (PDP compare / “Alternatives to …” is NOT FPO):
Side-by-side **credit-card comparison** strips — markup such as **`.cc-compare-widget`**, **`.widget_pdpcompare`**, **`.compare-section`**
**, `.cc-card-container`**, or `data-ecom-container` with copy like *Alternatives to the …* / product-vs-product grids — are
**product comparison** modules. Cards in these strips are **`product_card`** (or follow the product `componentType` allowlist), **not**
`fpo` / `credit_card_fpo`. A horizontal row of 3 product tiles here is **not** the “Featured Partners” module.

HARD RULE (“Partner Offer” in a compare tile ≠ Featured Partners):
A small per-card label **"Partner Offer"** or a generic **partner** badge on a card **inside a compare / alternatives** block is **not**
sufficient for `fpo` / `credit_card_fpo`. Do **not** conflate that phrase with the **Featured** strip’s **"Featured Partner Offer"** /
**"Featured Partners"** heading. Only the **dedicated** Featured Partners section (or equivalent explicit FPO copy above) uses FPO.
HARD RULE (Verdict vs Featured Partners): 'Our Verdict' applies only to true review/verdict blocks.
Do NOT treat generic review sections as verdict context when a Featured Partners heading/module is present nearby.
