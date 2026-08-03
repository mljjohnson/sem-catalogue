from datetime import date, datetime

from sqlalchemy import JSON, Boolean, Column, Date, DateTime, Float, Integer, String, Text
from sqlalchemy.orm import declarative_base, deferred


Base = declarative_base()


class PageSEMInventory(Base):
    __tablename__ = "pages_sem_inventory"

    id = Column(Integer, primary_key=True, autoincrement=True)  # Auto-increment ID for versioning
    page_id = Column(String(64), nullable=False, index=True)    # Non-unique page identifier
    url = Column(Text, nullable=False)
    canonical_url = Column(Text, nullable=False)
    status_code = Column(Integer, nullable=False)
    primary_category = Column(String(255))
    vertical = Column(String(255))
    template_type = Column(String(128))
    has_coupons = Column(Boolean, nullable=False, default=False)
    has_promotions = Column(Boolean, nullable=False, default=False)
    brand_list = Column(JSON, nullable=False, default=list)
    brand_positions = Column(Text)
    product_list = Column(JSON, nullable=False, default=list)
    product_positions = Column(Text)
    first_seen = Column(Date, nullable=False, default=date.today)
    last_seen = Column(Date, nullable=False, default=date.today)
    sessions = Column(Integer)  # BigQuery sessions data
    # Airtable sync fields
    airtable_id = Column(String(255), nullable=True)  # Airtable record ID
    channel = Column(String(255), nullable=True)      # DE Channel
    team = Column(String(255), nullable=True)         # DE Team
    brand = Column(String(255), nullable=True)        # DE Brand
    department = Column(String(255), nullable=True)   # DE Department
    catalogued = Column(Integer, nullable=False, default=0)  # 0=not catalogued, 1=successfully catalogued
    page_status = Column(String(50), nullable=True)   # Page Status (Active/Inactive/Paused)


class PageBrand(Base):
    __tablename__ = "page_brands"

    id = Column(Integer, primary_key=True, autoincrement=True)
    page_id = Column(String(64), nullable=False, index=True)
    brand_slug = Column(String(255), nullable=False)
    brand_name = Column(String(255), nullable=False)
    position = Column(String(8))
    module_type = Column(String(64))


class Product(Base):
    """Global product catalog keyed by item_id (from HTML/data-ecom-product)."""

    __tablename__ = "products"

    id = Column(Integer, primary_key=True, autoincrement=True)
    item_id = Column(String(64), nullable=False, unique=True, index=True)
    product_name = Column(String(255), nullable=False)
    brand_name = Column(String(255), nullable=True)
    brand_id = Column(String(64), nullable=True, index=True)  # PCat brandIdentifier
    affiliate_url = Column(Text(), nullable=True)  # canonical
    created_at = Column(DateTime, nullable=True)
    updated_at = Column(DateTime, nullable=True)


class PageProduct(Base):
    __tablename__ = "page_products"

    id = Column(Integer, primary_key=True, autoincrement=True)
    page_id = Column(String(64), nullable=False, index=True)
    product_name = Column(String(255), nullable=False)
    position = Column(String(8))
    module_type = Column(String(64))
    item_id = Column(String(64), nullable=True, index=True)  # FK to products.item_id
    affiliate_url = Column(Text(), nullable=True)  # page-specific affiliate link


class PageAIExtract(Base):
    __tablename__ = "page_ai_extracts"

    id = Column(Integer, primary_key=True, autoincrement=True)
    page_id = Column(String(64), nullable=False, index=True)
    url = Column(Text, nullable=False)
    created_at = Column(String(32), nullable=False)
    html_bytes = Column(Integer, nullable=False, default=0)
    screenshot_bytes = Column(Integer, nullable=False, default=0)
    data = Column(JSON, nullable=False, default=dict)
    # Which fetcher produced the HTML this extract was built from:
    # "scrapingbee" (live), "s3" (archive hit), "scrapingbee_fallback"
    # (archive missed or errored). NULL on rows written before this shipped.
    fetch_source = Column(String(32), nullable=True)


class SemEngineTrial(Base):
    """One deterministic-vs-LLM SEM categoriser comparison trial.

    Created by POST /sem-api/ai/trials/run: the deterministic engine is run on
    a page that already has an LLM extract, the two outputs are diffed
    (app/ai/compare_sem_engines.py), and the result is stored here for human
    review in the /sem/engine-trials UI. Deliberately NOT written to
    page_ai_extracts — trial extracts must never become the page's "latest"
    extract in the Page Details UI.
    """

    __tablename__ = "sem_engine_trials"

    id = Column(Integer, primary_key=True, autoincrement=True)
    created_at = Column(DateTime, nullable=False, default=datetime.utcnow, index=True)
    page_id = Column(String(64), nullable=False, index=True)
    url = Column(Text, nullable=False)
    # Denormalised inventory metadata for filtering/sampling breakdowns
    vertical = Column(String(255), nullable=True)
    primary_category = Column(String(255), nullable=True)
    template_type = Column(String(128), nullable=True)
    status = Column(String(20), nullable=False, default="pending")  # pending|complete|failed
    error = Column(Text, nullable=True)
    # The LLM extract this trial was compared against
    llm_extract_id = Column(Integer, nullable=True)
    llm_extract_created_at = Column(String(32), nullable=True)
    # Deterministic output (same shape as page_ai_extracts.data) + the diff
    det_data = Column(JSON, nullable=True)
    comparison = Column(JSON, nullable=True)
    score = Column(Float, nullable=True)  # 0..1 automated agreement score
    # Human review
    verdict = Column(String(32), nullable=True)  # det_ok|det_wrong|llm_wrong|both_wrong|unsure
    verdict_notes = Column(Text, nullable=True)
    verdict_by = Column(String(255), nullable=True)


class PageView(Base):
    __tablename__ = "page_views"

    id = Column(Integer, primary_key=True, autoincrement=True)
    page_id = Column(String(64), nullable=False, index=True)
    route_path = Column(String(512), nullable=True, index=True)
    user_email = Column(String(255), nullable=True)
    user_name = Column(String(255), nullable=True)
    viewed_at = Column(DateTime, nullable=False, default=datetime.utcnow, index=True)
    user_agent = Column(Text, nullable=True)


# ---------------------------------------------------------------------------
# Content Catalogue tables
# ---------------------------------------------------------------------------

class ContentPage(Base):
    """Page-level inventory for the content catalogue (non-SEM pages)."""

    __tablename__ = "content_pages"

    id = Column(Integer, primary_key=True, autoincrement=True)
    page_id = Column(String(64), nullable=False, index=True)
    url = Column(Text, nullable=False)
    canonical_url = Column(Text, nullable=False)
    status_code = Column(Integer, nullable=False)
    primary_category = Column(String(255))
    vertical = Column(String(255))
    first_seen = Column(Date, nullable=False, default=date.today)
    last_seen = Column(Date, nullable=False, default=date.today)
    sessions = Column(Integer)
    # On-page editorial stamp (DOM / Audited & Verified), not article:modified_time alone
    audited_verified_at = Column(DateTime, nullable=True)
    catalogued = Column(Integer, nullable=False, default=0)  # 0=pending, 1=done, 2=error
    fpo_count = Column(Integer, nullable=False, default=0)
    product_card_count = Column(Integer, nullable=False, default=0)
    carousel_card_count = Column(Integer, nullable=False, default=0)
    has_promotions = Column(Boolean, nullable=False, default=False)
    # Airtable sync fields
    airtable_id = Column(String(255), nullable=True)
    channel = Column(String(255), nullable=True)
    team = Column(String(255), nullable=True)
    brand = Column(String(255), nullable=True)
    page_type = Column(String(128), nullable=True, index=True)  # DE: Page Type from Airtable
    page_status = Column(String(50), nullable=True)
    # Manual pruning: a human marked this URL "don't care" so it's hidden from
    # the workspace and never catalogued/healed. Reversible (see routes_inventory).
    # Rule-based exclusions live in ContentExclusionRule and are applied on top of
    # this flag at query/selection time, so a URL can be excluded by EITHER.
    excluded = Column(Boolean, nullable=False, default=False, index=True)
    excluded_reason = Column(String(255), nullable=True)
    excluded_at = Column(DateTime, nullable=True)
    # Google indexability from robots/googlebot meta (S3 archive or Excel import).
    # True = indexable, False = noindex present, NULL = not checked yet.
    is_indexable = Column(Boolean, nullable=True, index=True)
    indexable_checked_at = Column(DateTime, nullable=True)
    indexable_source = Column(String(32), nullable=True)  # import | s3


class ContentExclusionRule(Base):
    """A reusable rule that excludes whole buckets of content pages.

    e.g. field="page_type", value="Calculator" hides every calculator page (and
    any future Airtable-synced calculator pages) without per-URL clicks. Applied
    dynamically wherever pages are listed or selected for cataloguing/heal, so
    new matching URLs are auto-excluded with no backfill step.
    """

    __tablename__ = "content_exclusion_rules"

    id = Column(Integer, primary_key=True, autoincrement=True)
    # Which ContentPage attribute the rule matches on.
    field = Column(String(32), nullable=False)   # page_type | vertical | primary_category | status_code
    value = Column(String(255), nullable=False)  # the matched value (string; status_code compared as text)
    reason = Column(String(255), nullable=True)
    created_at = Column(DateTime, nullable=False, default=datetime.utcnow)
    created_by = Column(String(255), nullable=True)


class ContentPageExtract(Base):
    """Raw LLM extraction output for content catalogue pages."""

    __tablename__ = "content_page_extracts"

    id = Column(Integer, primary_key=True, autoincrement=True)
    page_id = Column(String(64), nullable=False, index=True)
    url = Column(Text, nullable=False)
    created_at = Column(String(32), nullable=False)
    html_bytes = Column(Integer, nullable=False, default=0)
    screenshot_bytes = Column(Integer, nullable=False, default=0)
    data = Column(JSON, nullable=False, default=dict)


class ContentListing(Base):
    """One row per card (FPO or product card) per extraction run.

    History is preserved — multiple rows per page_id over time, keyed by
    extract_id so a given run's snapshot can be reconstructed in full.
    """

    __tablename__ = "content_listings"

    id = Column(Integer, primary_key=True, autoincrement=True)
    page_id = Column(String(64), nullable=False, index=True)
    extract_id = Column(Integer, nullable=False, index=True)  # FK to content_page_extracts.id

    # Card classification
    # Values: fpo | product_card | credit_card_fpo (legacy rows may have carousel_card | table_widget | cta_builder)
    card_type = Column(String(64), nullable=False)
    # main = hero + main ranked list; carousel = inside a swiper/carousel rail (includes FPO-in-carousel)
    listing_section = Column(String(16), nullable=False, default="main")
    # 1-based rail index when listing_section=carousel; NULL when main
    carousel_rail_index = Column(Integer, nullable=True)
    # Position within section: main FPO=0, main products 1..N; each carousel rail restarts at 1..M
    position = Column(Integer, nullable=True)
    is_monetised = Column(Boolean, nullable=False, default=False)

    # Product identity
    network = Column(String(128), nullable=True, index=True)   # e.g. Rakuten, Impact, CJ, Fintel, Tune, Short.io
    brand_name = Column(String(255), nullable=True, index=True)
    product_name = Column(String(512), nullable=True)
    superlative = Column(String(512), nullable=True)   # e.g. "BEST 9-MONTH, 18-MONTH AND 5-YEAR CDS"
    star_rating = Column(String(16), nullable=True)    # e.g. "4.7", stored as string to preserve source format
    item_id = Column(String(64), nullable=True, index=True)

    # CTA
    has_cta = Column(Boolean, nullable=False, default=False)
    cta_text = Column(String(255), nullable=True)      # e.g. "Learn More", "Apply Now"

    # Image/logo link
    image_link_url = Column(Text, nullable=True)
    image_link_type = Column(String(16), nullable=True)      # internal | external | none
    image_link_nofollow = Column(Boolean, nullable=True)
    # True when rel does not contain nofollow (same anchor as image_link_nofollow); false when none link
    image_link_follow = Column(Boolean, nullable=True)

    # CTA button link
    button_link_url = Column(Text, nullable=True)
    button_link_type = Column(String(16), nullable=True)     # internal | external | none
    button_link_nofollow = Column(Boolean, nullable=True)
    button_link_follow = Column(Boolean, nullable=True)

    # Product name link when present
    name_link_url = Column(Text, nullable=True)
    name_link_type = Column(String(16), nullable=True)       # internal | external | none
    name_link_nofollow = Column(Boolean, nullable=True)
    name_link_follow = Column(Boolean, nullable=True)

    # Promotions / LTO
    has_promotion = Column(Boolean, nullable=False, default=False)
    is_lto = Column(Boolean, nullable=False, default=False)   # True only for explicit Limited Time Offers
    promotion_text = Column(Text, nullable=True)

    created_at = Column(DateTime, nullable=False, default=datetime.utcnow)
    # Vision-validation score when populated by the content lab pipeline.
    accuracy_score = Column(Integer, nullable=True)


class ContentBetaRun(Base):
    """One row per beta extraction pipeline run."""

    __tablename__ = "content_beta_runs"

    id = Column(Integer, primary_key=True, autoincrement=True)
    url = Column(Text, nullable=False)
    run_at = Column(DateTime, nullable=False, default=datetime.utcnow, index=True)
    model_name = Column(String(128), nullable=True)
    # Which extraction pipeline produced this run: "llm" (extract_beta, one
    # OpenAI call) or "deterministic" (extract_deterministic, no model call).
    # Mirrors debug["engine"] but promoted to a real indexed column so the
    # workspace can aggregate/section by engine in SQL. Rows predating this
    # column default to "llm".
    engine = Column(String(32), nullable=False, default="llm", server_default="llm", index=True)
    contexts_sent = Column(Integer, nullable=False, default=0)
    cards_returned = Column(Integer, nullable=False, default=0)
    cards = Column(JSON, nullable=False, default=list)
    # The deterministic DOM-harvested components actually sent to the LLM
    # (one per context_number). Stored so the UI / self-heal can see exactly
    # what the model was looking at — the LLM never sees the page, only these.
    # Deferred: the per-card DOM snippets are the heaviest column on the row and
    # are ONLY read by the run-contexts detail endpoint. Loading them on every
    # list / history / poll query was dragging megabytes across the VPN per
    # request. Deferred => loaded lazily only when `.contexts` is actually
    # accessed (get_run_contexts), never on list/summary queries.
    contexts = deferred(Column(JSON, nullable=True))
    debug = Column(JSON, nullable=False, default=dict)
    validation = Column(JSON, nullable=True)  # Latest validation result (vision LLM check)
    # Human-review verdict — recorded against the specific run a reviewer
    # signed off on. Re-cataloguing produces a new row so prior approvals
    # aren't silently invalidated. status: pass | needs_work | fail
    human_review_status = Column(String(32), nullable=True)
    human_reviewed_by = Column(String(255), nullable=True)
    human_reviewed_at = Column(DateTime, nullable=True)
    human_review_notes = Column(Text, nullable=True)


class ContentBetaReviewPool(Base):
    """Curated set of URLs to review for each (page_type, vertical).

    The review hub UI groups URLs by path so the team can systematically
    work through every prompt-routing combination. Membership is decoupled
    from the actual runs — adding/removing a URL here is just managing the
    test set; the work itself is in content_beta_runs.
    """

    __tablename__ = "content_beta_review_pool"

    id = Column(Integer, primary_key=True, autoincrement=True)
    # us / uk / ca / au — derived from URL path tokens
    region = Column(String(8), nullable=False, default="us")
    page_type = Column(String(128), nullable=False)
    vertical = Column(String(255), nullable=False)
    url = Column(Text, nullable=False)
    # Hashed URL for the UNIQUE(page_type, vertical, url_hash) constraint —
    # MySQL can't put a UNIQUE on a TEXT column directly.
    url_hash = Column(String(64), nullable=False)
    page_id = Column(String(64), nullable=True)
    added_at = Column(DateTime, nullable=False, default=datetime.utcnow)
    added_by = Column(String(255), nullable=True)
    notes = Column(Text, nullable=True)


class ContentReviewIssue(Base):
    """An issue flagged while reviewing a catalogued run — the 'issue bucket'.

    While reviewing a run report the user can flag a specific component (or the
    page as a whole) with a short comment. These accumulate into a bucket the
    user can later review, copy as context, or hand off as a fix campaign.
    Decoupled from runs by value (we snapshot url/vertical/etc.) so a flag
    survives re-cataloguing.
    """

    __tablename__ = "content_review_issues"

    id = Column(Integer, primary_key=True, autoincrement=True)
    # The run the reviewer was looking at when they flagged (nullable so a flag
    # outlives a deleted/re-catalogued run).
    run_id = Column(Integer, nullable=True, index=True)
    url = Column(Text, nullable=False)
    vertical = Column(String(255), nullable=True)
    page_type = Column(String(128), nullable=True)
    region = Column(String(8), nullable=True)
    engine = Column(String(32), nullable=False, default="deterministic")
    # The specific component flagged, if any. card_type + index pinpoint it;
    # component_label is a human-readable snapshot for the bucket list.
    card_type = Column(String(64), nullable=True)
    card_index = Column(Integer, nullable=True)
    component_label = Column(Text, nullable=True)
    comment = Column(Text, nullable=False)
    status = Column(String(16), nullable=False, default="open", index=True)
    created_at = Column(DateTime, nullable=False, default=datetime.utcnow)
    created_by = Column(String(255), nullable=True)
    resolved_at = Column(DateTime, nullable=True)


class AdminUser(Base):
    """Email-based admin access for protected SEM admin routes and UI nav."""

    __tablename__ = "admin_users"

    id = Column(Integer, primary_key=True, autoincrement=True)
    email = Column(String(255), nullable=False, unique=True, index=True)
    name = Column(String(255), nullable=True)
    is_active = Column(Boolean, nullable=False, default=True, index=True)
    created_at = Column(DateTime, nullable=False, default=datetime.utcnow)
    updated_at = Column(
        DateTime,
        nullable=False,
        default=datetime.utcnow,
        onupdate=datetime.utcnow,
    )


class UserPreference(Base):
    """Per-user UI preferences (email-keyed), e.g. saved default filters.

    Deliberately schema-light: a single JSON blob keyed by email so the
    frontend can persist whatever preference shape it needs (saved default
    filters today) without a migration each time. No PII beyond the work email
    that already identifies the user via SSO.
    """

    __tablename__ = "user_preferences"

    id = Column(Integer, primary_key=True, autoincrement=True)
    email = Column(String(255), nullable=False, unique=True, index=True)
    preferences = Column(JSON, nullable=True)
    created_at = Column(DateTime, nullable=False, default=datetime.utcnow)
    updated_at = Column(
        DateTime,
        nullable=False,
        default=datetime.utcnow,
        onupdate=datetime.utcnow,
    )


class BrandOverride(Base):
    """Persistent noisy-brand-string -> clean-brand map used to fix cards whose
    brand_name was scraped identical to the product_name.

    Seeded from the batch LLM cleaner (clean_brands_llm.py -> brand_cleaned.csv)
    and grown by the daily catalogue refresh (refresh_brands.py): any new
    brand==product string not already here is sent to the fixer LLM once and
    upserted, so the same string is never cleaned twice. The daily apply step
    overwrites card brand_name in content_beta_runs from this map.

    norm_key is the lookup key: the noisy string lowercased + stripped. raw_input
    keeps the first-seen original casing for reference. When the LLM decides a
    string is not a product/brand at all, is_not_a_brand is set and clean_brand
    is left NULL (those cards are reported for review, never overwritten).
    """

    __tablename__ = "brand_overrides"

    id = Column(Integer, primary_key=True, autoincrement=True)
    norm_key = Column(String(512), nullable=False, unique=True, index=True)
    raw_input = Column(Text, nullable=True)
    clean_brand = Column(String(255), nullable=True)
    is_not_a_brand = Column(Boolean, nullable=False, default=False)
    source = Column(String(32), nullable=True)  # seed | daily | manual
    created_at = Column(DateTime, nullable=False, default=datetime.utcnow)
    updated_at = Column(
        DateTime,
        nullable=False,
        default=datetime.utcnow,
        onupdate=datetime.utcnow,
    )
