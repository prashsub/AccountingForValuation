import pytest

from valuation.ledger_market import parse_close, preceding


def test_cns_does_not_equal_settlement():
    assert preceding("2025-12-22") == "2025-12-19"
    assert preceding("2025-12-26") == "2025-12-24"
    with pytest.raises(ValueError):
        preceding("2025-12-25")
    with pytest.raises(ValueError):
        parse_close(b"", {"settlement": "2025-12-22", "session": "2025-12-22"})


def test_refuse_unselected_provider_and_live_local_import():
    from valuation.close_sources import admit

    for name in ("unknown", "export"):
        with pytest.raises(ValueError):
            admit(None, dict(provider=name), object())


def test_duplicate_export_cannot_be_corroboration():
    from valuation.close_sources import distinct

    with pytest.raises(ValueError):
        distinct([])
    with pytest.raises(ValueError):
        distinct([dict(evidence="shared", mode="export")] * 2)
    for mode in ["manual", "automatic"]:
        with pytest.raises(ValueError):
            distinct([dict(evidence="source", mode=mode)])


def test_archive_period_and_exchange_require_positive_evidence():
    from valuation.close_sources import archive_name

    assert archive_name("2025-12-22") == "cnsfails202512b.zip"
    assert archive_name("2025-12-15") == "cnsfails202512a.zip"
