from datetime import date, datetime

from sqlalchemy import JSON, Boolean, Column, Date, DateTime, Integer, String, Text
from sqlalchemy.orm import declarative_base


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


class PageView(Base):
    __tablename__ = "page_views"

    id = Column(Integer, primary_key=True, autoincrement=True)
    page_id = Column(String(64), nullable=False, index=True)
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


class ContentBetaRun(Base):
    """One row per beta extraction pipeline run."""

    __tablename__ = "content_beta_runs"

    id = Column(Integer, primary_key=True, autoincrement=True)
    url = Column(Text, nullable=False)
    run_at = Column(DateTime, nullable=False, default=datetime.utcnow, index=True)
    model_name = Column(String(128), nullable=True)
    contexts_sent = Column(Integer, nullable=False, default=0)
    cards_returned = Column(Integer, nullable=False, default=0)
    cards = Column(JSON, nullable=False, default=list)
    debug = Column(JSON, nullable=False, default=dict)
    validation = Column(JSON, nullable=True)  # Latest validation result (vision LLM check)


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
