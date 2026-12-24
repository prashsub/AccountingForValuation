"""Public filing metadata only. The private checks use the actual tagged amounts."""

import pytest

from valuation.annual_checks import dates, record, validate_components, vintage


def test_comparative_observation_has_distinct_release_and_digest():
    period = "2025-06-30"
    issuer = "0000789019"
    first = record(
        issuer=issuer,
        end=period,
        accession="0000950170-25-100235",
        filed="2025-07-30",
        accepted="2025-07-30T16:11:40-04:00",
    )
    later = record(
        issuer=issuer,
        end=period,
        accession="0001193125-26-323660",
        filed="2026-07-29",
        accepted="2026-07-29T16:08:01-04:00",
    )
    for rows in ([later, first], [first, later]):
        assert vintage(rows, issuer, period, "2026-07-29") == first
        assert vintage(rows, issuer, period, "2026-12-18") == later
    assert vintage([later], issuer, period, "2025-12-19") is None
    with pytest.raises(ValueError, match="changed vintage"):
        vintage([dict(later, accession=first["accession"])], issuer, period, "2026-12-18")


def test_declaration_record_and_scheduled_dates_are_distinct():
    assert dates("june 10, 2025 august 21, 2025 september 11, 2025") == [
        "2025-06-10",
        "2025-08-21",
        "2025-09-11",
    ]


def test_lease_location_evidence_required_before_arithmetic():
    with pytest.raises(ValueError, match="missing location"):
        validate_components(None, None, None, None)
