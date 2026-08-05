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


def test_missing_product_status_selects_airtable_http_200_only(monkeypatch):
    latest = _inventory()
    latest["https://example.com/a"]["airtable_id"] = "rec-a"
    latest["https://example.com/b"]["airtable_id"] = None
    latest["https://example.com/c"]["airtable_id"] = "rec-c"
    monkeypatch.setattr(
        svc,
        "load_missing_product_status_page_ids",
        lambda: {"page-a", "page-b", "page-c", "orphan"},
    )
    monkeypatch.setattr(
        svc,
        "load_inventory_state",
        lambda: (
            set(),
            {svc.url_key("https://example.com/c")},
            {svc.url_key(url): row for url, row in latest.items()},
        ),
    )

    result = svc.mark_missing_product_status_recatalogue_batch(apply=False)

    assert result["eligible"] == 1
    assert result["batch_size"] == 1
    assert result["urls"] == ["https://example.com/a"]
    assert result["skipped"] == {
        "already_pending": 0,
        "dead_per_db": 1,
        "not_airtable": 1,
        "not_http_200": 0,
        "not_in_inventory": 1,
    }


def test_missing_product_status_apply_queues_selected_rows(monkeypatch):
    latest = _inventory()
    latest["https://example.com/a"]["airtable_id"] = "rec-a"
    monkeypatch.setattr(
        svc, "load_missing_product_status_page_ids", lambda: {"page-a"}
    )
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

    result = svc.mark_missing_product_status_recatalogue_batch(
        apply=True, include_urls=False
    )

    assert inserted == ["https://example.com/a"]
    assert result["marked"] == 1
    assert "urls" not in result

