"""Page Groups table definition for many-to-many relationship."""

from sqlalchemy import Column, Integer, String, Index
from app.models.tables import Base


class PageGroupLink(Base):
    """
    Junction table linking pages to their groups.
    A page can belong to multiple groups.
    """
    __tablename__ = "page_group_links"
    
    id = Column(Integer, primary_key=True, autoincrement=True)
    page_id = Column(String(64), nullable=False, index=True)  # Our internal page_id
    group_id = Column(String(255), nullable=False)            # Airtable Page Group ID (e.g., "rec0KfE4O17lLtxQy")
    group_name = Column(String(255), nullable=False)          # Human-readable group name (e.g., "Home Warranty")
    
    # Create compound index for efficient lookups
    __table_args__ = (
        Index('idx_page_group', 'page_id', 'group_id'),
        Index('idx_group_name', 'group_name'),
    )

