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
