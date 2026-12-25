"""Identity and permission controls independent of the private close values."""

import pytest

from valuation.bulk_close import eligible_session, independent, rights


def test_receipt_mirrors_do_not_create_another_origin():
    a = dict(
        origin="895421",
        source="Morgan Stanley",
        locator="https://www.sec.gov/Archives/edgar/data/895421/000183988225072381/ms12566_424b2-42610.htm",
    )
    b = dict(
        origin="70858",
        source="BofA",
        locator="https://www.sec.gov/Archives/edgar/data/70858/000191870425022280/form424b2.htm",
    )
    independent([a, b])
    for key in a:
        with pytest.raises(ValueError):
            independent([a, dict(b, **{key: a[key].upper()})])


def test_session_and_lag():
    eligible_session("2025-12-19", "2025-12-19", "2025-12-19")
    for at, session, known in [
        ("2025-12-19", "2025-12-18", "2025-12-19"),
        ("2025-12-20", "2025-12-20", "2025-12-19"),
        ("2025-12-19", "2025-12-19", "2025-12-20"),
    ]:
        with pytest.raises(ValueError):
            eligible_session(at, session, known)


def test_permissions_are_positive_and_revocable():
    a = dict(
        local=True,
        derived=True,
        terms="https://www.sec.gov/about/webmaster-frequently-asked-questions",
    )
    rights(a)
    for k in a:
        with pytest.raises(ValueError):
            rights(dict(a, **{k: False}))


def test_unconfirmed_range_cannot_authorize_a_comparison():
    from valuation.claim_basis import bounded

    with pytest.raises(ValueError, match="bounded"):
        bounded({}, {"sensitivity": []})


def test_conditional_results_are_not_full_matches():
    from valuation.research_watch import summary

    item = dict(
        issuer="0000909832",
        cutoff="2026-12-18",
        status="indicative",
        anchors={},
        alternatives=[{"comparison": [{"growth": None}]}],
    )
    counts = summary([item])
    assert counts["conditional"] == 1
    assert counts["priced"] == counts["growth"] == 0
