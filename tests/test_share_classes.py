"""Class scope and missing-data guards for the private original-filing audit."""

from valuation.physical_units import STOCK_POINTS, opaque_class, share_class, stock_comparison


def test_ignore_equity_column_and_eps_denominators_as_class_totals():
    ns = "{http://fasb.org/us-gaap/2025}"
    member = ns + "CommonClassAMember"
    axis = ["segment", ns + "StatementClassOfStockAxis", member]
    assert share_class([axis]) == "CommonClassAMember"
    assert share_class([axis, axis]) is None
    assert share_class([["segment", ns + "StatementEquityComponentsAxis", member]]) is None
    assert (
        share_class(
            [["segment", ns + "StatementClassOfStockAxis", "{urn:other}CommonClassAMember"]]
        )
        is None
    )
    assert "WeightedAverageNumberOfSharesOutstandingBasic" not in STOCK_POINTS
    assert "SharesOutstanding" not in STOCK_POINTS
    extension = "{urn:other}CommonClassAMember"
    assert opaque_class([["segment", axis[1], extension]]) == extension
    assert opaque_class([axis]) is None
    assert opaque_class([["segment", ns + "StatementEquityComponentsAxis", extension]]) is None


def test_missing_class_or_treasury_is_not_an_observed_zero():
    result = stock_comparison({"CommonClassAMember": {}}, {})
    assert result["sums"]["outstanding"] is None
    assert result["differences"]["treasury"] is None
    assert result["issued_less_treasury_less_outstanding"] is None
    assert stock_comparison({}, {})["sums"]["issued"] is None
