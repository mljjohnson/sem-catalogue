<!-- FPO vs product, Featured Partners, exclusions (product + FPO only) -->

IMPORTANT: Having an affiliate link or an 'Apply Now' button does NOT make a card an FPO.
Only cards with a visible 'FEATURED PARTNER OFFER' (or clear Featured Partner) label are fpo/credit_card_fpo.
NEVER infer FPO from generic editorial badges such as 'Best ...', category badges, ranking labels,
or superlatives like 'Best Travel Credit Card for ...'. Those are normal product badges, not FPO markers.
All other ranked or comparable products (including in tables or horizontal card rails) are **product_card** in this mode.
# Legacy (disabled types): "Inside summary comparison tables, 'Partner Offer' ..." still applies: do not upgrade to
# FPO without the real Featured Partners markers.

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
HARD RULE (Verdict vs Featured Partners): 'Our Verdict' applies only to true review/verdict blocks.
Do NOT treat generic review sections as verdict context when a Featured Partners heading/module is present nearby.
