#!/usr/bin/env python3
"""TEST MODE: mock crawler + partner hub update check (no external APIs)."""


def check_updated_urls(days: int = 1):
    return {
        "checked": 0,
        "crawler_pages_checked": 0,
        "partner_hub_pages_checked": 0,
        "partner_hub_skipped": True,
        "partner_hub_skip_reason": "TEST_MODE",
        "found_in_db": 0,
        "from_crawler_only": 0,
        "from_partner_hub_only": 0,
        "from_both_sources": 0,
        "marked_for_recatalogue": 0,
        "marked_direct_add": 0,
        "marked_direct_add_urls": [],
        "marked_normal": 0,
        "marked_cms_variant": 0,
        "marked_from_crawler_only": 0,
        "marked_from_partner_hub_only": 0,
        "marked_from_both_sources": 0,
        "skipped_recently_catalogued": 0,
        "skipped_already_pending": 0,
        "updated_urls": [],
        "updated_urls_from_crawler_in_db": [],
        "updated_urls_from_partner_hub_in_db": [],
        "content_marked_for_recatalogue": 0,
        "content_marked_urls": [],
        "content_skipped_already_pending": 0,
    }
