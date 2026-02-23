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


