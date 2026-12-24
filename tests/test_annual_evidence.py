"""Checks on filed observations. Arithmetic is independent of class admission."""

from dataclasses import replace

import pytest

from valuation.annual_evidence import AnnualEvidence, leads


def test_competing_claim_cannot_be_silently_omitted():
    part = AnnualEvidence(
        "0000097476",
        "0000097476-25-000007",
        "10-K",
        "2023-12-31",
        "2024-12-31",
        "2025-02-15",
        "2025-12-19",
        "reviewed",
        "4799000000",
        "4799000000",
        "4775000000",
        "24000000",
        None,
        "basic",
    )
    with pytest.raises(ValueError, match="allocations"):
        replace(part, participation=None)
    with pytest.raises(ValueError, match="Participating"):
        replace(part, basic_common=part.gross)
    with pytest.raises(ValueError, match="dates"):
        replace(part, cutoff=part.closing)


def test_outside_profit_is_distinct_from_basic_allocation():
    parent = AnnualEvidence(
        "0000018230",
        "0000018230-25-000008",
        "10-K",
        "2023-12-31",
        "2024-12-31",
        "2025-02-15",
        "2025-12-19",
        "portable",
        "10788000000",
        "10792000000",
        "10792000000",
        None,
        "equity",
        "basic",
    )
    assert parent.gross != parent.basic_common
    with pytest.raises(ValueError, match="allocations"):
        replace(parent, parent_income=parent.gross)


def test_link_is_a_lead_until_its_instrument_is_present():
    url = "https://www.sec.gov/Archives/edgar/data/93410/000009341025000024/a2025form8-kasmex31.htm"
    result = leads({"charter": [url, url]}, None, "0000093410", "2026-02-25")
    assert len(result) == 1 and result[0]["accession"] == "0000093410-25-000024"
    assert result[0]["filed"] is None
    with pytest.raises(ValueError):
        leads({"charter": [url]}, None, "0000018230", "2026-02-25")
