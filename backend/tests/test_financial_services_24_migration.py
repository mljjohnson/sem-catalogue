from __future__ import annotations

from app.services import content_financial_services_migration as svc


def _db_report(*, preserve_ok: bool = True, complete: bool = False):
    return {
        "missing_schema_columns": [],
        "max_allowed_packet": 64 * 1024 * 1024,
        "pages_found": 24 if complete else 6,
        "duplicate_page_urls": [],
        "usable_runs": 24 if complete else 6,
        "migration_runs": 18 if complete else 0,
        "preserve_not_usable": [] if preserve_ok else [svc.PRESERVE_URLS[0]],
        "import_repair_needed": [] if complete else list(svc.IMPORT_URLS),
        "details": [],
    }


def test_bundled_sql_has_exact_scope_and_full_runs():
    artifact = svc._artifact_report()

    assert artifact["valid"] is True
    assert artifact["page_urls"] == 24
    assert artifact["run_inserts"] == 18
    assert artifact["includes_contexts"] is True
    assert artifact["errors"] == []

    sql = svc.SQL_PATH.read_text(encoding="utf-8")
    assert set(
        line.removeprefix("-- page: ").strip()
        for line in sql.splitlines()
        if line.startswith("-- page: ")
    ) == set(svc.ALL_URLS)
    assert "INSERT INTO `content_pages` (`id`" not in sql
    assert "INSERT INTO `content_beta_runs` (`id`" not in sql
    assert "DELETE FROM" not in sql.upper()
    assert "JSON_EXTRACT(`debug`, '$.migration_id')" in sql


def test_dry_run_reports_scope_without_executing(monkeypatch):
    monkeypatch.setattr(svc, "_database_report", lambda: _db_report())
    called = False

    def unexpected_execute(_sql):
        nonlocal called
        called = True

    monkeypatch.setattr(svc, "execute_sql", unexpected_execute)

    result = svc.run_migration(apply=False)

    assert result["scope"] == {
        "page_urls": 24,
        "import_full_runs": 18,
        "preserve_prod_runs": 6,
    }
    assert result["safe_to_apply"] is True
    assert result["complete"] is False
    assert called is False


def test_apply_rejects_when_preserved_prod_run_is_not_usable(monkeypatch):
    monkeypatch.setattr(
        svc, "_database_report", lambda: _db_report(preserve_ok=False)
    )
    monkeypatch.setattr(
        svc,
        "execute_sql",
        lambda _sql: (_ for _ in ()).throw(AssertionError("must not execute")),
    )

    try:
        svc.run_migration(apply=True)
    except svc.MigrationPreconditionError as exc:
        assert exc.report["safe_to_apply"] is False
        assert exc.report["database"]["preserve_not_usable"] == [
            svc.PRESERVE_URLS[0]
        ]
    else:
        raise AssertionError("expected MigrationPreconditionError")


def test_apply_rejects_duplicate_page_identity(monkeypatch):
    report = _db_report()
    report["duplicate_page_urls"] = [svc.IMPORT_URLS[0]]
    monkeypatch.setattr(svc, "_database_report", lambda: report)

    try:
        svc.run_migration(apply=True)
    except svc.MigrationPreconditionError as exc:
        assert exc.report["safe_to_apply"] is False
        assert exc.report["database"]["duplicate_page_urls"] == [
            svc.IMPORT_URLS[0]
        ]
    else:
        raise AssertionError("expected MigrationPreconditionError")


def test_apply_executes_once_then_verifies_complete(monkeypatch):
    reports = iter((_db_report(), _db_report(complete=True)))
    monkeypatch.setattr(svc, "_database_report", lambda: next(reports))
    executed: list[str] = []
    monkeypatch.setattr(
        svc,
        "execute_sql",
        lambda sql: executed.append(sql) or {"statements_run": 1},
    )

    result = svc.run_migration(apply=True)

    assert len(executed) == 1
    assert svc.MIGRATION_ID in executed[0]
    assert result["complete"] is True
    assert result["database"]["migration_runs"] == 18
    assert result["message"] == "Migration applied and verified."


def test_reapply_is_idempotent_at_sql_and_report_level(monkeypatch):
    monkeypatch.setattr(svc, "_database_report", lambda: _db_report(complete=True))
    executed: list[str] = []
    monkeypatch.setattr(
        svc,
        "execute_sql",
        lambda sql: executed.append(sql) or {"statements_run": 1},
    )

    result = svc.run_migration(apply=True)

    assert result["before"]["complete"] is True
    assert result["complete"] is True
    assert result["already_complete"] is True
    assert result["execution"] == {"statements_run": 0, "skipped": True}
    assert executed == []
