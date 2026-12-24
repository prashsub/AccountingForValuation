"""Independent offline checks at 7280434. See the adjacent review for sources."""

from types import SimpleNamespace

import pytest

from valuation.annual_feed import admission, choose
from valuation.assessment import recovery


def test_later_microsoft_comparative_cannot_replace_first_vintage():
    # SEC index times in New York. Metadata-only selection with one fixed
    # replay clock after both filings. No private capture or claim is asserted.
    def filing(accession, accepted, end):
        return dict(
            form="10-K",
            issuer="0000789019",
            accession=accession,
            filed=accepted[:10],
            accepted=accepted,
            end=end,
            observed="2026-12-23T00:00:00Z",
            facts=[],
        )

    first = filing("0000950170-25-100235", "2025-07-30T16:11:40-04:00", "2025-06-30")
    second = filing("0001193125-26-323660", "2026-07-29T16:08:01-04:00", "2026-06-30")
    for docs in ([first, second], [second, first]):
        assert choose(docs, "2025-12-19") == first
        assert choose(docs, second["filed"]) == first
        assert choose(docs, "2026-12-18") == second


def test_truncated_scope_review_cannot_reenter_as_complete():
    # A source key alone omits security, split history and rights evidence.
    # This tests the admission gate only, before the separate accounting checks.
    audit = dict(
        version="annual-inventory-1",
        proof={"source": "redacted"},
        review={"source": "redacted"},
        issues={},
        missing=[],
        residuals={},
    )
    with pytest.raises(ValueError, match="claim|context"):
        admission({"normalization": audit})


@pytest.mark.parametrize(
    ("field", "expected"),
    [("total_equity", "equity"), ("lease_outside", "lease")],
)
def test_last_remaining_blocker_has_a_safe_recovery_step(field, expected):
    # Isolate each observed blocker so another message cannot mask its omission.
    audit = dict(
        version="annual-inventory-1",
        issues={},
        missing=[field, "private-reference"],
    )
    req = SimpleNamespace(audit={"source": {"normalization": audit}})
    message = recovery(req, "missing").lower()
    assert expected in message
    assert "private-reference" not in message
