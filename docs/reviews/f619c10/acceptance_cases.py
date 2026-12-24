"""Arithmetic controls only. Public annual observations are sourced in README.md.

These tests supply no feed, rights attestation, price, forecast or eligible claim.
"""

from decimal import Decimal

import pytest

from valuation.model import chapter3, per_share, project


@pytest.mark.parametrize(
    ("capital", "retained", "aoci", "reported", "earnings", "ending", "weighted", "eps"),
    [
        (109095, 237731, -3347, 343479, 101832, 7434, 7433, "13.70"),
        (117406, 328265, -3284, 442387, 133749, 7427, 7429, "18.00"),
    ],
    ids=["fy2025", "fy2026"],
)
@pytest.mark.parametrize("rate", ["0.08", "0.10", "0.12"])
def test_flat_residual_identity_on_reported_amounts(
    capital, retained, aoci, reported, earnings, ending, weighted, eps, rate
):
    # Positive component tie at displayed precision. This proves no rights.
    assert capital + retained + aoci == reported
    assert round(Decimal(earnings) / weighted, 2) == Decimal(eps)
    h = Decimal(rate)
    expected = Decimal(earnings) / (h * ending)
    # Conditional scenario only. Full net payout keeps book flat. A repeated
    # input across algebraic routes does not independently validate that input.
    one = project(reported, [(earnings, earnings)], float(h))
    two = chapter3(reported, earnings, earnings, earnings, float(h))
    assert one.years[0].closing == reported
    for total in (one.value, one.dividend_value, two):
        assert per_share(total, ending) == pytest.approx(float(expected), rel=1e-12)
    assert abs(expected - Decimal(earnings) / (h * weighted)) > Decimal("0.01")
    assert abs(expected - Decimal(eps) / h) > Decimal("0.01")
