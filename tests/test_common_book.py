"""Check the real annual incorporation chain without certifying claims."""

import pytest

from valuation.common_book import link_for


def test_incorporated_description_rejects_obsolete_security_reference():
    url = "https://www.sec.gov/Archives/edgar/data/789019/000095017024087843/msft-ex4_26.htm"
    old = "https://www.sec.gov/Archives/edgar/data/789019/000156459019027952/msft-ex416_464.htm"
    assert link_for(url, "0000789019", url)
    for substitute in (old, "", url.replace("789019", "97476")):
        with pytest.raises(ValueError):
            link_for(url, "0000789019", substitute)


def test_ownership_review_requires_matching_period_and_security():
    from valuation.common_book import scope_matches

    # Actual original and comparative dates in the FY2026 disclosure.
    security = "0000789019:Nasdaq:common"
    identity = dict(security=security, opening="2025-06-30", closing="2026-06-30")
    record = dict(security=security, through=identity["closing"], terms_from="2016-12-01")
    assert scope_matches(record, identity)
    for change in (
        dict(security=""),
        dict(through=identity["opening"]),
        dict(terms_from="2026-06-30"),
    ):
        assert not scope_matches(dict(record, **change), identity)
