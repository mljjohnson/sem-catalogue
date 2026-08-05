from __future__ import annotations

from contextlib import contextmanager
from datetime import date

import pandas as pd
import sqlalchemy as sa
from sqlalchemy.orm import sessionmaker

from app.models.tables import (
    Base,
    ContentBetaRun,
    ContentExclusionRule,
    ContentPage,
)
from scripts.daily_tasks import check_updated_urls
from scripts.daily_tasks import process_content_deterministic
from scripts.database import sync_content_sessions_from_bigquery


URL = "https://www.forbes.com/financial-services/best-pet-insurance/"


def _session_factory():
    engine = sa.create_engine("sqlite:///:memory:")
    Base.metadata.create_all(
        engine,
        tables=[
            ContentPage.__table__,
            ContentBetaRun.__table__,
            ContentExclusionRule.__table__,
        ],
    )
    factory = sessionmaker(bind=engine)

    @contextmanager
    def get_session():
        session = factory()
        try:
            yield session
        finally:
            session.close()

    return factory, get_session


def _direct_add() -> ContentPage:
    return ContentPage(
        page_id="direct-add-finserv-test",
        url=URL,
        canonical_url=URL,
        status_code=200,
        primary_category="Insurance",
        vertical="Financial Services",
        first_seen=date.today(),
        last_seen=date.today(),
        catalogued=0,
        fpo_count=0,
        product_card_count=0,
        carousel_card_count=0,
        has_promotions=False,
        airtable_id=None,
        excluded=False,
    )


def test_direct_add_participates_in_a3_c1_and_session_sync(monkeypatch):
    factory, get_session = _session_factory()
    with get_session() as session:
        session.add(_direct_add())
        session.commit()

    # A3 matches all content_pages by normalized URL; airtable_id is irrelevant.
    monkeypatch.setattr(check_updated_urls, "get_session", get_session)
    a3 = check_updated_urls._enqueue_content_crawler_runs({URL})
    assert a3["content_marked_for_recatalogue"] == 1
    assert a3["content_marked_urls"] == [URL]

    with get_session() as session:
        pending = session.execute(
            sa.select(ContentBetaRun).where(ContentBetaRun.url == URL)
        ).scalar_one()
        assert pending.debug["source"] == "crawler"
        assert pending.debug["status"] == "pending"

    # C1's uncatalogued path includes the same direct-add page.
    monkeypatch.setattr(process_content_deterministic, "get_session", get_session)
    with get_session() as session:
        assert process_content_deterministic._collect_uncatalogued_urls(session) == [
            URL
        ]

    # A4 session sync also covers all live content_pages, not just Airtable rows.
    import app.models.db as db_module

    monkeypatch.setattr(db_module, "get_session", get_session)
    stats = sync_content_sessions_from_bigquery.sync_content_sessions(
        df=pd.DataFrame(
            [{"visit_page": "/financial-services/best-pet-insurance/", "sessions": 321}]
        )
    )
    assert stats["matched_in_bigquery"] == 1

    with factory() as session:
        page = session.execute(
            sa.select(ContentPage).where(ContentPage.url == URL)
        ).scalar_one()
        assert page.airtable_id is None
        assert page.sessions == 321
