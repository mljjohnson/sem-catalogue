from __future__ import annotations

from app.api.routes_content_beta import (
    _catalogued_for_extract_status,
    _consent_gate_failure,
    _redirect_disposition,
)


URL = "https://www.forbes.com/financial-services/best-pet-insurance/"


def test_same_page_ketch_gate_is_not_a_real_redirect():
    gate = f"https://www.forbes.com/consent/ketch/?toURL={URL}"

    assert _redirect_disposition(URL, 302, gate) == "consent_gate"


def test_genuine_redirect_stays_a_redirect():
    destination = (
        "https://www.forbes.com/advisor/insurance/pet-insurance/"
    )

    assert _redirect_disposition(URL, 301, destination) == "redirect"


def test_gate_wrapping_another_page_stays_a_redirect():
    other_gate = (
        "https://www.forbes.com/consent/ketch/"
        "?toURL=https://www.forbes.com/financial-services/somewhere-else/"
    )

    assert _redirect_disposition(URL, 302, other_gate) == "redirect"


def test_non_redirect_has_no_redirect_disposition():
    assert _redirect_disposition(URL, 200, None) is None
    assert _redirect_disposition(URL, 0, None) is None


def test_surviving_consent_gate_is_failed_and_retryable_not_redirected():
    failure = _consent_gate_failure()

    assert failure == {
        "status": "failed",
        "error": "Forbes consent gate blocked the fetch (US-proxy retry also gated)",
        "consent_gated": True,
    }
    assert "redirect_status" not in failure
    assert "redirect_location" not in failure
    assert _catalogued_for_extract_status(failure["status"]) == 2
