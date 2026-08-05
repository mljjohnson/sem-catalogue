from __future__ import annotations

from app.services import sem_recatalogue_batch as svc


def _inventory():
    return {
        "https://example.com/a": {
            "id": 30,
            "page_id": "page-a",
            "url": "https://example.com/a",
            "status_code": 200,
        },
        "https://example.com/b": {
            "id": 20,
            "page_id": "page-b",
            "url": "https://example.com/b",
            "status_code": 200,
        },
        "https://example.com/c": {
            "id": 10,
            "page_id": "page-c",
            "url": "https://example.com/c",
            "status_code": 404,
        },
    }


def test_hidden_recatalogue_dry_run_selects_only_eligible(monkeypatch):
    latest = _inventory()
    monkeypatch.setattr(
        svc, "load_hidden_page_ids", lambda: {"page-a", "page-b", "page-c", "orphan"}
    )
    monkeypatch.setattr(
        svc,
        "load_inventory_state",
        lambda: (
            {svc.url_key("https://example.com/b")},
            {svc.url_key("https://example.com/c")},
            {svc.url_key(url): row for url, row in latest.items()},
        ),
    )

    result = svc.mark_hidden_recatalogue_batch(apply=False)

    assert result["hidden_pages"] == 4
    assert result["eligible"] == 1
    assert result["batch_size"] == 1
    assert result["marked"] == 0
    assert result["urls"] == ["https://example.com/a"]
    assert result["skipped"] == {
        "already_pending": 1,
        "dead_per_db": 1,
        "not_in_inventory": 1,
    }


def test_hidden_recatalogue_apply_inserts_selected_rows(monkeypatch):
    latest = _inventory()
    monkeypatch.setattr(svc, "load_hidden_page_ids", lambda: {"page-a"})
    monkeypatch.setattr(
        svc,
        "load_inventory_state",
        lambda: (
            set(),
            set(),
            {svc.url_key(url): row for url, row in latest.items()},
        ),
    )
    inserted: list[str] = []

    def fake_insert(batch, _latest):
        inserted.extend(batch)
        return len(batch)

    monkeypatch.setattr(svc, "_insert_batch", fake_insert)

    result = svc.mark_hidden_recatalogue_batch(apply=True, include_urls=False)

    assert inserted == ["https://example.com/a"]
    assert result["marked"] == 1
    assert "urls" not in result


def _live_rows():
    """Latest Airtable/200 row per page_id — /dup is one URL under two page_ids."""
    return [
        {"id": 30, "page_id": "page-a", "url": "https://example.com/a",
         "canonical_url": None, "status_code": 200, "airtable_id": "rec-a"},
        {"id": 25, "page_id": "page-b", "url": "https://example.com/b",
         "canonical_url": None, "status_code": 200, "airtable_id": "rec-b"},
        {"id": 20, "page_id": "page-dup-new", "url": "https://example.com/dup",
         "canonical_url": None, "status_code": 200, "airtable_id": "rec-d"},
        {"id": 15, "page_id": "page-dup-old", "url": "https://example.com/dup",
         "canonical_url": None, "status_code": 200, "airtable_id": "rec-d"},
    ]


def test_missing_product_status_counts_each_url_once(monkeypatch):
    monkeypatch.setattr(
        svc,
        "load_missing_product_status_page_ids",
        lambda: {"page-a", "page-b", "page-dup-new", "page-dup-old", "orphan"},
    )
    monkeypatch.setattr(
        svc,
        "load_inventory_state",
        lambda: ({svc.url_key("https://example.com/b")}, set(), {}),
    )
    monkeypatch.setattr(svc, "load_latest_airtable_live_rows", _live_rows)

    result = svc.mark_missing_product_status_recatalogue_batch(apply=False)

    # page-a plus ONE of the two duplicate identities; page-b is pending.
    assert result["urls"] == ["https://example.com/a", "https://example.com/dup"]
    assert result["eligible"] == 2
    assert result["skipped"] == {
        "already_pending": 1,
        "not_missing_status": 0,
        "duplicate_page_ids": 1,
    }


def test_missing_product_status_ignores_pages_with_hidden_flag(monkeypatch):
    monkeypatch.setattr(
        svc, "load_missing_product_status_page_ids", lambda: {"page-a"}
    )
    monkeypatch.setattr(svc, "load_inventory_state", lambda: (set(), set(), {}))
    monkeypatch.setattr(svc, "load_latest_airtable_live_rows", _live_rows)

    result = svc.mark_missing_product_status_recatalogue_batch(apply=False)

    assert result["urls"] == ["https://example.com/a"]
    assert result["skipped"]["not_missing_status"] == 3


def test_missing_product_status_apply_queues_selected_rows(monkeypatch):
    monkeypatch.setattr(
        svc, "load_missing_product_status_page_ids", lambda: {"page-a"}
    )
    monkeypatch.setattr(svc, "load_inventory_state", lambda: (set(), set(), {}))
    monkeypatch.setattr(svc, "load_latest_airtable_live_rows", _live_rows)
    inserted: list[dict] = []

    def fake_insert(rows):
        inserted.extend(rows)
        return len(rows)

    monkeypatch.setattr(svc, "_insert_rows", fake_insert)

    result = svc.mark_missing_product_status_recatalogue_batch(
        apply=True, include_urls=False
    )

    assert [row["page_id"] for row in inserted] == ["page-a"]
    assert result["marked"] == 1
    assert "urls" not in result

