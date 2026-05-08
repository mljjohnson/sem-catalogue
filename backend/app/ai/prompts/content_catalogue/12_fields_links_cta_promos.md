<!-- Links, CTA, card-level and page-level promotions -->

## Links — image_link, button_link, name_link

  Each card can have up to three links:
    - image_link:  the href attribute of the <a> element that WRAPS the product logo or image.
                   This is NOT the src of the <img> tag — it is the href of the clickable anchor
                   around the image. On most Forbes Advisor cards the logo/image is a hyperlink.
    - button_link: the href on the primary CTA button (e.g. 'Learn More', 'Apply Now')
    - name_link:   the href on the product name text (if present; else url='')

  For each link, set:
    - url: the href attribute value (absolute URL). Use '' if no <a> wraps that element.
      IMPORTANT: Never use an <img src> as a link URL. Only use href attributes from <a> tags.
      IMPORTANT: When both href and data-url exist on the same element, always use href.
      IMPORTANT: data-* URL attributes are metadata; URL must come from clickable anchor href.
    - link_type:
        'internal' if the URL is on forbes.com/advisor, forbes.com/health,
                   or forbes.com/home-improvement
        'external' if the URL points to any other domain (affiliate networks,
                   brand websites, etc.)
        'none'     if url is '' (no link present)
    - nofollow: true if the link element has rel='nofollow' (or rel contains 'nofollow');
                false otherwise. ALL external links should have nofollow — flag any that don't.
    - follow: true if the same anchor has a non-empty href AND rel does NOT contain 'nofollow'
              (case-insensitive), including when rel is absent or empty. false when rel contains 'nofollow'.
              false when url is '' or link_type is 'none'. Must match: follow == (not nofollow) when url is non-empty.

## has_cta / cta_text

  has_cta=true if a CTA button is present on the card.
  cta_text: visible button text, e.g. 'Learn More', 'Apply Now', 'Compare Rates'.
  Set has_cta=false and cta_text='' when no button exists.
  For **CTA Builder** blocks (`cta_builder`), use the primary CTA on that block; capture visible button text in cta_text.

## has_promotion / promotion_text

  A promotion is an ADDITIONAL offer on top of the standard product — something time-limited,
  a cash bonus, a coupon code, or an explicit 'offer' callout. It will be visually distinct
  on the card (e.g. highlighted text, a badge, a separate callout box).
  Examples of promotions:
    - 'LIMITED TIME OFFER: Get 50% off first year w/ code FORBES50'
    - 'Earn $250 cash back' / 'Get $400 bonus after qualifying activities'
    - 'Earn 60,000 bonus points after spending $4,000 in first 3 months'
    - Coupon codes or referral codes displayed on the card
  NOT promotions (these are standard product features, not offers):
    - Standard APY/APR rates (e.g. '4.50% APY', '0% intro APR for 15 months' as a product spec)
    - Cashback percentages that are the product's normal earning rate (e.g. '1.5% cash back')
    - General product descriptions or feature lists
  Set has_promotion=true and populate promotion_text with the exact visible promo text.
  Set has_promotion=false and promotion_text='' if no genuine promo present.
  Set page-level has_promotions=true if ANY card has has_promotion=true OR other_promotions is non-empty.

## other_promotions (page-level / non-card promos)

  Use the other_promotions array ONLY for genuine promotional offers that are NOT tied to a specific
  product card row in cards[] — e.g. site-wide sticky banners, newsletter signup bonuses in the header,
  or editorial coupon callouts that are not duplicated on any FPO/product card.
  Do NOT duplicate a promo that already appears on a card: card promos belong in that card's
  has_promotion / promotion_text only.
  Each item: description (visible offer text), code (coupon code or ''), affiliate_link (destination URL or ''),
  item_id (product id if the promo references one, else '').
  If there are no such standalone promos, set other_promotions to [].
