"""Service for syncing Page Groups from Airtable."""

from typing import List, Dict, Any
from pyairtable import Table
from loguru import logger
import sqlalchemy as sa

from app.core.config import settings
from app.models.db import get_session
from app.models.page_groups import PageGroupLink


class PageGroupsService:
    """Service for managing page group relationships."""
    
    def __init__(self):
        if not settings.airtable_pat or not settings.airtable_pg_table_id:
            raise ValueError("AIRTABLE_PAT and AIRTABLE_PG_TABLE_ID are required")
        
        self.pg_table = Table(
            settings.airtable_pat,
            settings.airtable_base_id,
            settings.airtable_pg_table_id
        )
    
    def fetch_all_page_groups(self) -> List[Dict[str, Any]]:
        """
        Fetch all page groups from Airtable.
        
        Returns:
            List of dicts with structure:
            {
                'group_id': 'rec0KfE4O17lLtxQy',
                'group_name': 'Home Warranty',
                'page_airtable_ids': ['recmvqBa1da3bcZPg', ...]
            }
        """
        logger.info("Fetching Page Groups from Airtable...")
        
        records = self.pg_table.all()
        logger.info(f"Found {len(records)} page groups")
        
        page_groups = []
        
        for record in records:
            fields = record.get("fields", {})
            
            group_id = fields.get("Page Group ID")
            group_name = fields.get("Name")
            page_ids = fields.get("Pages", [])  # List of Airtable page record IDs
            
            # Skip if missing required fields
            if not group_id or not group_name:
                logger.warning(f"Skipping record {record['id']} - missing group_id or name")
                continue
            
            # Skip if no pages
            if not page_ids:
                logger.debug(f"Skipping group '{group_name}' - no pages linked")
                continue
            
            page_groups.append({
                'group_id': group_id,
                'group_name': group_name,
                'page_airtable_ids': page_ids
            })
        
        logger.info(f"Processed {len(page_groups)} page groups with pages")
        return page_groups
    
    def sync_page_groups_to_db(self, clear_existing: bool = True) -> Dict[str, int]:
        """
        Sync page groups from Airtable to database.
        
        Args:
            clear_existing: If True, delete all existing page group links before syncing
            
        Returns:
            Dict with stats: {'groups_processed', 'links_created', 'pages_not_found'}
        """
        logger.info("Syncing page groups to database...")
        
        # Fetch page groups from Airtable
        page_groups = self.fetch_all_page_groups()
        
        with get_session() as session:
            # Clear existing links if requested
            if clear_existing:
                logger.info("Clearing existing page group links...")
                session.execute(sa.text("DELETE FROM page_group_links"))
                session.commit()
            
            # Build mapping: airtable_id -> page_id from database
            # Use latest record per airtable_id to handle multiple page_id types correctly
            logger.info("Building Airtable ID → Page ID mapping...")
            result = session.execute(sa.text("""
                SELECT p1.airtable_id, p1.page_id
                FROM pages_sem_inventory p1
                INNER JOIN (
                    SELECT airtable_id, MAX(id) as max_id
                    FROM pages_sem_inventory
                    WHERE airtable_id IS NOT NULL
                    GROUP BY airtable_id
                ) p2 ON p1.airtable_id = p2.airtable_id AND p1.id = p2.max_id
            """))
            
            airtable_to_page_id = {row[0]: row[1] for row in result}
            logger.info(f"Found {len(airtable_to_page_id)} pages with Airtable IDs")
            
            # Create page group links
            links_created = 0
            pages_not_found = 0
            
            for group in page_groups:
                group_id = group['group_id']
                group_name = group['group_name']
                page_at_ids = group['page_airtable_ids']
                
                for page_at_id in page_at_ids:
                    # Look up our internal page_id
                    page_id = airtable_to_page_id.get(page_at_id)
                    
                    if not page_id:
                        logger.debug(f"Page {page_at_id} not found in database for group '{group_name}'")
                        pages_not_found += 1
                        continue
                    
                    # Insert link (use INSERT IGNORE to avoid duplicates)
                    session.execute(sa.text("""
                        INSERT IGNORE INTO page_group_links (page_id, group_id, group_name)
                        VALUES (:page_id, :group_id, :group_name)
                    """), {
                        'page_id': page_id,
                        'group_id': group_id,
                        'group_name': group_name
                    })
                    links_created += 1
            
            session.commit()
        
        stats = {
            'groups_processed': len(page_groups),
            'links_created': links_created,
            'pages_not_found': pages_not_found
        }
        
        logger.info(f"✅ Sync complete: {stats}")
        return stats
    
    def sync_page_groups_for_airtable_ids(self, airtable_ids: List[str]) -> Dict[str, int]:
        """
        Incrementally sync page groups for specific Airtable page IDs only.
        This is more efficient than full sync when only new pages are added.
        
        Args:
            airtable_ids: List of Airtable page record IDs to sync groups for
            
        Returns:
            Dict with stats: {'links_created', 'pages_not_found', 'groups_found'}
        """
        if not airtable_ids:
            return {'links_created': 0, 'pages_not_found': 0, 'groups_found': 0}
        
        logger.info(f"Incrementally syncing page groups for {len(airtable_ids)} new pages...")
        
        # Fetch all page groups from Airtable (we need to check all groups)
        page_groups = self.fetch_all_page_groups()
        
        with get_session() as session:
            # Build mapping: airtable_id -> page_id for the specific pages
            # Use latest record per airtable_id to handle multiple page_id types correctly
            result = session.execute(sa.text("""
                SELECT p1.airtable_id, p1.page_id
                FROM pages_sem_inventory p1
                INNER JOIN (
                    SELECT airtable_id, MAX(id) as max_id
                    FROM pages_sem_inventory
                    WHERE airtable_id IN :airtable_ids
                    GROUP BY airtable_id
                ) p2 ON p1.airtable_id = p2.airtable_id AND p1.id = p2.max_id
            """), {"airtable_ids": tuple(airtable_ids)})
            
            airtable_to_page_id = {row[0]: row[1] for row in result}
            logger.info(f"Found {len(airtable_to_page_id)} pages with Airtable IDs")
            
            # Find which groups contain these pages
            links_created = 0
            pages_not_found = 0
            groups_found = set()
            
            for group in page_groups:
                group_id = group['group_id']
                group_name = group['group_name']
                page_at_ids = group['page_airtable_ids']
                
                # Check if any of our new pages are in this group
                for page_at_id in page_at_ids:
                    if page_at_id in airtable_to_page_id:
                        # This page is in this group - create link
                        page_id = airtable_to_page_id[page_at_id]
                        groups_found.add(group_name)
                        
                        try:
                            session.execute(sa.text("""
                                INSERT IGNORE INTO page_group_links (page_id, group_id, group_name)
                                VALUES (:page_id, :group_id, :group_name)
                            """), {
                                'page_id': page_id,
                                'group_id': group_id,
                                'group_name': group_name
                            })
                            links_created += 1
                        except Exception as e:
                            logger.error(f"Failed to create page group link for {page_at_id}: {e}")
            
            session.commit()
        
        stats = {
            'links_created': links_created,
            'pages_not_found': len(airtable_ids) - len(airtable_to_page_id),
            'groups_found': len(groups_found)
        }
        
        logger.info(f"✅ Incremental sync complete: {stats}")
        return stats


# Global service instance
page_groups_service = PageGroupsService() if (settings.airtable_pat and settings.airtable_pg_table_id) else None

