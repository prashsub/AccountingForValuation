from valuation.edgar import available
from valuation.rolling import next_session


def test_real_after_close_and_weekend():
    # September quarter confirmations, reported in October.
    assert available("2026-10-28", "2026-10-28T22:23:01Z") == "2026-10-29"
    assert next_session("2026-10-24") == "2026-10-26"
    assert next_session("2026-12-25") == "2026-12-28"
    assert next_session("2025-07-04") == "2025-07-07"


def test_no_pending_filing_may_use_an_earlier_or_future_close():
    import pytest

    from valuation.rolling import clock

    filing = dict(acc="0000097476-26-000169", available="2026-10-24", end="2026-09-30")
    r = dict(cutoff="2026-10-24", knowledge=dict(filing=filing))
    assert clock(r)["status"].startswith("Pending first")
    for session in ("2026-10-23", "2026-10-26"):
        with pytest.raises(ValueError):
            clock(dict(r, raw_quote=dict(session=session)))
