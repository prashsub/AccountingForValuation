"""Structural controls. The signed reconciliations are checked against local filings."""

import pytest

from valuation.equity_diagnostic import direction, partition


def test_column_specific_signs_and_unrecognized_movements():
    tag = "StockIssuedDuringPeriodValueTreasuryStockReissued"
    assert direction(tag, "TreasuryStockCommonMember", "USD") == 1
    assert (
        direction("StockRepurchasedAndRetiredDuringPeriodShares", "CommonStockMember", "shares")
        == -1
    )
    assert (
        direction("StockRepurchasedDuringPeriodShares", "TreasuryStockCommonMember", "shares") == 1
    )
    assert direction(tag, "CommonStockMember", "USD") is None
    assert direction(tag, "TreasuryStockCommonMember", "shares") is None
    assert direction("ProfitLoss", "AdditionalPaidInCapitalMember", "USD") is None


def test_aggregate_and_parts_cannot_be_added_twice():
    span = ("2026-02-01", "2026-10-31")
    parts = [
        ("2026-02-01", "2026-04-30"),
        ("2026-05-01", "2026-07-31"),
        ("2026-08-01", "2026-10-31"),
    ]
    assert partition([span, *parts], span) == [span]
    assert partition(parts, span) == parts
    with pytest.raises(ValueError):
        partition(parts[::2], span)
    with pytest.raises(ValueError):
        partition([*parts, ("2026-02-01", "2026-07-31")], span)
