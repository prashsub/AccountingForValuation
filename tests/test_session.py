from datetime import date

import pytest

from valuation.screen import quotes_for
from valuation.sessions import last_session


def test_closed():
    assert last_session(date(2026, 7, 5)) == date(2026, 7, 2)
    assert last_session(date(2025, 1, 9)) == date(2025, 1, 8)
    with pytest.raises(ValueError):
        last_session(date(2024, 12, 31))
    q = dict(
        security="TEST", date="2026-07-03", close="1", currency="USD", provider="test", basis="raw"
    )
    with pytest.raises(ValueError):
        quotes_for([q], "TEST", date(2026, 7, 5))
