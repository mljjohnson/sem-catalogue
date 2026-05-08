# credit_card_fpo

**card_type** = `credit_card_fpo`.  
Same trigger rules and accuracy_score guidance as `fpo` — see [fpo.md](fpo.md).

---

## When to use credit_card_fpo instead of fpo

Use `credit_card_fpo` (not `fpo`) when **both** are true:
1. One of the four FPO trigger phrases is present in the block (see fpo.md for priority order).
2. The page is a credit-card page — URL path contains `/credit-cards/` or `vertical=credit_cards`.

For all other verticals (health, banking, education, home improvement, etc.), use `fpo`.

---

## Visual appearance on credit card pages

- Typically appears above the main credit card list.
- Has the "FEATURED PARTNER OFFER" label (or equivalent trigger phrase) at the top.
- Contains card art image, card name, reward rate highlight (e.g. "Up to 5x Reward Rate"),
  key specs (Welcome Bonus, Annual Fee, APR, Credit Score), and an "Apply Now" CTA.
- May also show a Forbes Advisor rating.
- Visually similar to a product_card but the FPO trigger phrase is the deciding factor.

---

## Field discipline

- `is_monetised: true` always.
- `superlative`: usually `""` (FPO label is not an editorial ranking superlative).
- `star_rating`: extract if shown, otherwise `""`.
- `brand_name`: the card issuer (e.g. "Chase", "American Express"), not "Forbes".
- `product_name`: full card name as shown (e.g. "Chase Sapphire Preferred® Card").
- All link fields follow standard rules (image_link, button_link, name_link).
