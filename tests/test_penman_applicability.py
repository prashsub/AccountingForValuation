"""Structural guards. Exercise all financial cases privately on frozen filings."""
import pytest

from valuation.penman_applicability import classify, validate_grid


@pytest.mark.parametrize("label,expected", [
    ("parent ceiling", "ceiling"), ("consolidated ceiling", "ceiling"),
    ("signed deficit", "deficit"), ("parent proxy", None), ("held", None), (None, None),
])
def test_book_route_preserves_other_holds(label, expected):
    assert classify(label, "unresolved preferred claim") == expected


def test_only_explicit_loss_refusal_enters_loss_group():
    assert classify(None, "nonpositive EPS") == "nonpositive"
    for reason in ("missing basic EPS", "REIT paused", "subsequent split", None):
        assert classify(None, reason) is None
    with pytest.raises(ValueError, match="overlap"):
        classify("signed deficit", "nonpositive EPS")


def test_hurdle_grid_refuses_duplicate_or_lost_case():
    rows = [dict(cik="issuer", cutoff="date", hurdle=h, route="deficit", financial_id="snapshot")
            for h in (8, 10, 12)]
    validate_grid(rows)
    for changed in (rows[:-1], rows + rows[:1], rows[:2] + [dict(rows[2], route="ceiling")],
                    rows[:2] + [dict(rows[2], financial_id="different")]):
        with pytest.raises(ValueError, match="grid"):
            validate_grid(changed)


@pytest.mark.parametrize("change", [
    {"route": "nonpositive"}, {"route": "ceiling"}, {"bound_only": True},
    {"price_hold": "restricted"}, {"growth_hold": "unsupported"}, {"algebraic_high": None}
])
def test_no_promotion_of_signed_stress(change):
    from valuation.penman_applicability import check_interval

    row = dict(route="deficit", algebraic_low=0, algebraic_high=0, rate=0.10, bound_only=False,
               price_hold=None, growth_hold=None)
    check_interval(row, "algebraic", "deficit")
    with pytest.raises(ValueError, match="invalid interval"):
        check_interval(dict(row, **change), "algebraic", "deficit")


def test_no_disclosure_when_both_endpoints_held():
    from valuation.penman_applicability import check_interval

    check_interval(dict(conditional_low=None, conditional_high=None), "conditional", "ceiling")
