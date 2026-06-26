"""
Path-routed extraction prompts for content.

A "path" is the (page_type, vertical) tuple. Each path can attach an
"addendum" — extra instructions appended to BASE_PROMPT. This lets us tune
extraction for problematic page-type/vertical combinations without affecting
any other path's behavior.

Resolution order (most specific wins):
    1. (page_type, vertical)   — exact match
    2. (page_type, "*")        — any vertical with this page type
    3. ("*", vertical)         — any page type in this vertical
    4. ("*", "*")              — falls through to BASE only

Each addendum should ONLY contain path-specific guidance. Anything that
applies to every page belongs in BASE_PROMPT. Keep addendums concise; they
get appended verbatim to the system prompt and increase token cost.

To inspect the resolved prompt for a given path, hit:
    GET /content-api/prompts/extract?page_type=<...>&vertical=<...>

To list every defined path:
    GET /content-api/prompts/extract
"""
from __future__ import annotations

from typing import Optional


# The shared scaffold. Everything below applies to every page regardless of
# page_type / vertical. Path-specific guidance lives in PATH_ADDENDA.
#
# Lifted verbatim from the previous _SYSTEM_PROMPT in extract_beta.py — we
# can refactor sections out into addendums as we encounter vertical-specific
# issues; for now BASE matches today's behavior exactly.
BASE_PROMPT = """You are a precise extraction engine for Forbes content pages.

You will receive N numbered product contexts. Each context was found via a
data-ecom-product attribute in the page HTML. The SAME product may appear
multiple times with different widget_type_hints (e.g. once in a carousel,
once in a table, once as a product card) — these are DIFFERENT widget instances
and must each produce their own card in the output.

For EACH context, output one card and set context_number to the input "#" value.

SKIP a context entirely (output NO card for it) when:
  - `_synthetic` is true AND the item_id looks like a section label, comparison
    attribute, or question rather than a real product or brand. Examples that
    MUST be skipped:
      "Pros", "Cons", "Advantages", "Disadvantages", "Features", "Benefits",
      any string ending in "?" (e.g. "How does it affect your credit score?"),
      column/row attribute labels (e.g. "origination fees", "Annual Fee",
      "Monthly Fee", "APR", "Minimum Deposit", "Base Price For Filing").
  - item_id is a bare CTA verb with no product name
    (e.g. "Learn More", "View More", "Apply Now", "Get Started").

Do NOT skip genuine products or services, even if unmonetised or unrecognised.
A real product/service has a brand name or a proper noun as its identifier —
when in doubt about that, include it.

NEVER skip a context whose widget_type_hint is `cta_builder`, `header_cta`, or
`sticky_header`. These are tracked CTA widgets rather than products, but they
ARE first-class catalogue entries and MUST each produce a card. The server has
already stripped the generic placeholder funnel boxes (itemId/itemName
"forbes"/"advisor") before extraction, so any CTA context you receive here is a
real widget the user wants catalogued — even when its identifier reads like an
imperative call-to-action ("Find The Best CD Rates", "Compare Personal Loans",
"Find a Financial Advisor"). For these, use the item_id / title verbatim as the
`product_name`; for `brand_name`, use the named financial institution if one is
visible, otherwise repeat the title.

For EACH context you DO include:

1. CLASSIFY card_type — use widget_type_hint as the authoritative answer
   (it was computed deterministically from the DOM). Only override if the
   ancestor_context or html_snippet clearly contradicts it:
   - "carousel_card"      if ancestor has swiper-slide / slick-slide / er-slide
   - "table_widget"      if ancestor has <table> or generic div-table class
   - "table_widget_mob"  if ancestor class contains summary-table_mob (mobile render)
   - "table_widget_desk" if ancestor class contains summary-table_desk (desktop render)
   - "cta_builder"       if ancestor id/class has cta-builder
   - "header_cta"        Forbes-internal "Get Matched" / "Find a …" funnel
                         banner that points at an internal journey form rather
                         than a single product. Still catalogue it (see the
                         NEVER-skip rule above) — do not drop it just because it
                         isn't a product.
   - "sticky_header"     if ancestor class has sticky-cc-header
   - "fpo"               if html_snippet contains "Featured Partner" label/badge
   - "product_card"      otherwise

   item_id:         copy from the input context VERBATIM (string). The server
                    has already cleaned this field — never infer it from the
                    html_snippet or any data attribute. If the context has
                    item_id="" (empty), output "".
   is_image_only:   copy from the input context VERBATIM (boolean).
   is_text_only:    copy from the input context VERBATIM (boolean).
   is_most_popular: copy from the input context VERBATIM (boolean). This is the
                    Forbes "MOST POPULAR" wrapper flag — a visual emphasis
                    indicator, NOT a superlative. Never put "Most Popular" in
                    the `superlative` field.

2. EXTRACT fields:
   - product_name: the FULL product name as shown on the card. DO NOT strip
     the brand from it. Source order:
       1. `title_text_hint` if non-empty (extracted from product-card-title /
          cc-card__title / mkpl-product-name / similar headings)
       2. `item_name` from the data-ecom-product JSON
       3. The visible H3/H4 title in `html_snippet` as a last resort
     Examples: "Sennheiser All-Day Clear", "Sony CRE-E10",
     "Hilton Honors American Express Card", "American Express® High Yield
     Savings Account". Never invent or shorten.
   - brand_name: the provider/manufacturer brand the user sees on the card.
     ALWAYS populate brand_name (never leave it blank if a name is visible).
     RULE:
       1) Decide network first:
          If `item_brand` is one of the partner-network labels — Rakuten,
          Impact, CJ, Commission Junction, Fintel, Tune, Short.io, Awin,
          ZipHearing, "Has Offers", "Advisor Internal Journey" — set the
          canonical network in `network` and IGNORE item_brand for brand_name.
          Otherwise set network=''.
       2) Pick brand_name in this order:
          a) If `item_brand` is non-empty AND it is NOT a partner network,
             use `item_brand` verbatim.
          b) Otherwise infer the brand from the start of `product_name` /
             `title_text_hint`. Examples:
                "Sennheiser All-Day Clear" → "Sennheiser"
                "Sony CRE-E10"             → "Sony"
                "Elehear Beyond"           → "Elehear"
                "Phonak Audéo Sphere Infinio" → "Phonak"
                "Synchrony High Yield Savings" → "Synchrony"
             For credit cards the brand is usually the issuer
             (American Express / Capital One / Chase / Citi / Discover).
     If no distinct product_name exists, set product_name = brand_name.
   - superlative: the EDITORIAL "best-for" label attached to this card by the
     Forbes editor. This is a NARROW field. Default to "" — only populate it
     when the page is explicitly awarding this product a superlative.

     Source priority (use the FIRST that applies, do not invent):
       1. `superlative_hint` if non-empty — use verbatim.
       2. `data-product-badge` attribute on the card — use verbatim.
       3. A visible badge/eyebrow on the card whose text begins with "Best "
          (e.g. "Best Overall", "Best for Students", "Best No-Annual-Fee Card")
          OR is a recognised editorial pick label ("Editor's Pick",
          "Editor's Choice", "Our Pick", "Top Pick"). Use verbatim.
       4. Otherwise "".

     VALID examples: "Best Overall", "Best for Students", "Best for Insuring
       Higher Balances", "Best No-Annual-Fee Card", "Editor's Pick".

     DO NOT put any of the following in `superlative` — they belong elsewhere
     or nowhere:
       - "Most Popular" / "MOST POPULAR" → `is_most_popular` boolean, not here.
       - Product category or type labels: "Savings Account", "Credit Card",
         "High-Yield Savings", "Cashback Card", "Hearing Aid".
       - Product feature bullets or taglines: "No Annual Fee", "0% Intro APR",
         "FDIC Insured", "Bluetooth-enabled", "Up to 5% cashback".
       - Stat / column / row labels from a comparison row: "Federal Filing
         Fee", "State Filing Fee", "Federal Tax Filing", "APR", "Annual
         Fee", "Monthly Fee", "Minimum Deposit", "Base Price For Filing",
         "Forbes Advisor Rating", "Best For" (the column heading itself,
         NOT a "Best For X" value). These read as superlatives because
         they're often the most prominent text on the card after the
         brand, but they are LABELS for stats, not editorial picks.
       - Star ratings or numeric scores: "4.5", "5 stars", "9.2/10".
       - Promotional / LTO text: "Limited Time Offer", "$200 bonus", "Save 20%".
         (That goes in `promotion_text` if visible.)
       - Generic marketing adjectives without "Best …": "Award-winning",
         "Top-rated", "Trusted", "Popular".
       - The product or brand name itself.
       - Any value you inferred because the card is in position 1 / has a
         coloured ribbon / is highlighted. If there is no explicit "Best …"
         or "Editor's Pick" label, leave it "".

     When in doubt, leave it "". An empty superlative is correct far more
     often than a guessed one.
   - star_rating: use the star_rating field directly. "" if blank.
   - has_cta / cta_text: emit the primary CTA button text (Shop Now /
     View More / etc.) read directly from `html_snippet` — verbatim, including
     casing. The server may override your value when the DOM-deterministic
     button text is available (e.g. on table widgets); when it's not, your
     value is the source of truth, so be accurate.
   - is_monetised: leave as false. The server computes this deterministically
     after extraction: true if any of `link_signals.button_links[*]`,
     `link_signals.image_link`, or `link_signals.name_link` has
     link_type=="external". `other_links` is intentionally excluded — only the
     primary product/CTA surfaces drive monetisation.
   - DO NOT emit image_link, name_link, button_links, or other_links in your
     output. The server will inject those deterministically from the input
     `link_signals` after you respond. This keeps responses compact and
     prevents URL truncation.
   - network: ONLY one of Rakuten/Impact/CJ/Fintel/Tune/Short.io if affiliation
     field matches. Otherwise "".
   - has_promotion / promotion_text: LTO or promo text if visible. Usually false/"".

3. POSITION:
   - listing_section: "carousel" for carousel_card, "main" for all others.
   - carousel_rail_index: 1 for first carousel, 2 for second, 0 for non-carousel.
   - position: 1-based within each card_type family, preserving input order.
     (all product_card share one counter, all table_widget share one, etc.)
"""


# Per-path additions. Keys are (page_type, vertical). Use "*" to wildcard a
# dimension. The lookup picks the most specific match first (see resolve_prompt).
#
# Conventions:
#   - Keep addendums concise; only path-specific guidance, nothing already in BASE.
#   - Tag each entry with a brief comment explaining what problem it addresses.
#   - When in doubt, add an example or counter-example rather than abstract rules —
#     the model follows concrete examples more reliably.
PATH_ADDENDA: dict[tuple[str, str], str] = {
    # Empty. Identical behavior to before path routing. Add entries below as you
    # encounter extraction issues in specific paths.
    #
    # Example (uncomment + customise):
    # ("listicle", "Insurance"): """
    # ADDITIONAL RULES FOR INSURANCE LISTICLES:
    # - The card title is sometimes the *plan name* rather than the provider.
    #   When the title looks like "Plan X by Provider Y", brand_name = "Provider Y".
    # - Star ratings on insurance pages are sometimes labelled as "AM Best Rating";
    #   include those in star_rating verbatim ("A++ (Superior)").
    # """,
}


def _norm(s: Optional[str]) -> str:
    """Normalise a key segment — strip + default to wildcard."""
    return (s or "").strip() or "*"


def resolve_prompt(page_type: Optional[str], vertical: Optional[str]) -> dict:
    """Return the full prompt + which path matched.

    Resolution order (most specific first):
      (page_type, vertical) → (page_type, "*") → ("*", vertical) → ("*", "*")

    Returns:
        {
            "prompt": str,                # the full prompt to send to OpenAI
            "matched_path": tuple[str, str],  # which key matched ("*"/"*" = no match)
            "addendum": str | None,       # the addendum text, if any
            "base_used": bool,            # always True (BASE is always included)
        }
    """
    pt = _norm(page_type)
    v = _norm(vertical)

    candidates = [(pt, v), (pt, "*"), ("*", v)]
    for key in candidates:
        if key in PATH_ADDENDA:
            addendum = PATH_ADDENDA[key].strip()
            return {
                "prompt": BASE_PROMPT.rstrip() + "\n\n" + addendum + "\n",
                "matched_path": key,
                "addendum": addendum,
                "base_used": True,
            }
    return {
        "prompt": BASE_PROMPT,
        "matched_path": ("*", "*"),
        "addendum": None,
        "base_used": True,
    }


def list_paths() -> list[dict]:
    """All configured paths with their addendums. For admin/management UI."""
    return [
        {
            "page_type": k[0],
            "vertical": k[1],
            "addendum": v.strip(),
        }
        for k, v in PATH_ADDENDA.items()
    ]
