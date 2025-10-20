"""
Create the page_group_links table for many-to-many page-to-group relationships.
"""

import sys
from pathlib import Path

# Add backend to path
backend_dir = Path(__file__).parent.parent.parent
sys.path.insert(0, str(backend_dir))

from app.models.db import engine
from app.models.page_groups import PageGroupLink
from loguru import logger


def create_table():
    """Create the page_group_links table."""
    
    logger.info("Creating page_group_links table...")
    
    try:
        PageGroupLink.__table__.create(engine, checkfirst=True)
        logger.info("✅ Table created successfully (or already exists)")
        
        # Show table structure
        logger.info("\nTable structure:")
        for column in PageGroupLink.__table__.columns:
            logger.info(f"  - {column.name}: {column.type} (nullable={column.nullable})")
        
        logger.info("\nIndexes:")
        for index in PageGroupLink.__table__.indexes:
            logger.info(f"  - {index.name}: {[c.name for c in index.columns]}")
        
    except Exception as e:
        logger.error(f"Failed to create table: {e}")
        raise


if __name__ == "__main__":
    create_table()

