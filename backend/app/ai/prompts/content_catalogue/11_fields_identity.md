<!-- brand_name, network, product_name, item_id, superlative, star_rating — all card types -->

## brand_name

  The product/provider brand shown to users. Extract from provider-facing card text/logo, not affiliate tracking labels.
  Extract from:
    - Logo alt text or data-brand attribute
    - Heading text immediately above or inside the card
    - Product title link text when present
  Do NOT use journey/network labels as brand_name (examples to ignore: 'Compare Coverage - Travel Insurance Journey',
  generic widget labels, partnerNetwork telemetry labels).
  CRITICAL partner-network override for brand_name:
    When itemBrand/data-brand contains partner-network names, treat that value as network, NOT brand_name.
    Known partner networks: Rakuten, Impact, CJ, Commission Junction, Comission Junction, Fintel, Tune, Short.io.
    In those cases infer brand_name from visible product/provider text (usually itemName/title), e.g.
    itemName='Synchrony High Yield Savings' => brand_name='Synchrony'.
    This rule applies to ALL card types and sections (main product cards, carousel cards, FPOs, credit-card FPOs).

## network (STRICT — same rule for every card row)

  network is ONLY for known partner/affiliate networks, taken from THIS card's itemBrand or data-brand
  when that value is literally one of: Rakuten, Impact, CJ, Commission Junction, Comission Junction,
  Fintel, Tune, Short.io (match case-insensitively; normalize spelling to the canonical form you see in markup).
  If itemBrand/data-brand is anything else — including marketing or widget labels such as 'Has Offers',
  'Advisor Internal Journey', journey names, or generic partner labels — set network=''.
  Never infer network from superlative text, CTA copy, button text, or the presence of an external affiliate link.
  Never copy network from a different card/section; each row's network must be justified by THAT row's markup.
  If you are not 100% sure the label is one of the known networks above, set network=''.

## product_name

  Full product name as shown on the card (may include brand, e.g.
  'American Express® High Yield Savings Account'). Do not strip brand.
  If no distinct product name exists, set equal to brand_name.
  In many Forbes data-ecom-product payloads, itemName/title maps to product_name.
  itemBrand/data-brand usually maps to brand_name UNLESS it is one of the known partner networks listed under ## network;
  in that partner-network case put it in network (canonical partner name) and infer brand_name from product/provider text.

## item_id

  Extract a stable product identifier for each card when present in HTML attributes or embedded JSON.
  Common locations include data-ecom-product, data-product-id, data-item-id, product/item id fields
  in inline JSON, or card dataset attributes. Copy EXACTLY as shown (string), no transformations.
  If no reliable id is visible for a card, set item_id=''. Never invent or derive one.
  CRITICAL: item_id is row-local. If a carousel row has no id, keep item_id='' even if the same product has an id elsewhere on page.
  Never copy item_id from a different card.

## superlative

  The badge/pill text on the card, e.g. 'BEST 9-MONTH, 18-MONTH AND 5-YEAR CDS',
  'BEST FOR EXISTING CUSTOMERS', 'BEST INTRO APR CARD FOR FLEXIBLE REWARDS'.
  Set '' if no badge is present. FPOs typically have no superlative.

## star_rating

  Numeric rating as a string, e.g. '5.0', '4.7'. Set '' if not shown on the card.
  Always extract the rating if it is visible on the card, regardless of card type —
  credit card FPOs and product cards commonly have ratings, and some standard FPOs do too.

## position

  Output cards in **true page top-to-bottom order** within the ``cards`` array. The server assigns
  **1-based** ``position`` **separately** for each widget family: (a) all ``fpo`` and
  ``credit_card_fpo`` together as one sequence, (b) ``product_card``, (c) ``cta_builder`` — e.g. first
  FPO is 1, second FPO is 2, while the first product card is also 1, not 3. Do not use one running
  index across FPO, product, and CTA types.
