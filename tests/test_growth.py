"""Original annual and September 10-Q comparative cells in USD millions."""

import pytest

from valuation.interim import seasonal


@pytest.mark.parametrize(
    "annual,current,prior,answer,decline",
    [
        (281724, 77673, 65585, 293812, -5.59),
        (331839, 92279, 77673, 346445, -5.75),
    ],
)
def test_first_year_seasonality(annual, current, prior, answer, decline):
    result = seasonal(annual, current, prior, annual)
    assert result["fiscal"] == answer
    assert result["remaining"] + prior == annual
    assert round(100 * result["old_required_growth"], 2) == decline
    with pytest.raises(ValueError):
        seasonal(annual, current, annual, annual)


def test_september_direct_movements_are_not_dividends():
    from valuation.earnings_power import roll

    v = dict(
        issues=689,
        buybacks=1801 + 3841,
        dividends=6764,
        paid=6169,
        purchases=5650,
        income=27747,
        oci=586,
        direct=2983 - 2,
    )
    result = roll(343479, 363076, v)
    assert result["net_distributions"] == 11717
    assert result["cash_distributions"] == 11130
    with pytest.raises(ValueError):
        roll(343479, 363076, dict(v, dividends=v["dividends"] + v["paid"]))


def test_capital_charge_resets_with_the_hurdle():
    from valuation.anchor import level

    # September 2025 book, trailing reported earnings sensitivity and declared distributions.
    rows = [level(363076, 104912, 25270, 7434, rate, 80) for rate in (0.08, 0.10, 0.12)]
    for row in rows:
        rate = row["rate"]
        assert row["total"]["residual"] == pytest.approx(104912 - rate * 363076)
        assert row["per_share"]["anchor"] == pytest.approx(104912 / 7434 / rate)
        assert row["dated"] == pytest.approx(104912 / 7434 / rate * (1 + rate) ** (80 / 365))
    assert rows[0]["total"]["residual"] > rows[2]["total"]["residual"]
    for invalid in (0, -0.1, float("nan")):
        with pytest.raises(ValueError):
            level(363076, 104912, 25270, 7434, invalid, 80)


def reported_anchor(rate=0.10):
    from valuation.anchor import level

    return level(363076, 104912, 25270, 7434, rate, 80)


def test_inverse_of_accounting_anchors():
    from valuation.required_growth import solve

    a = reported_anchor()
    for hurdle in (0.08, 0.10, 0.12):
        price = reported_anchor(hurdle)["dated"]
        row = solve(a, price)
        assert row["gap_fraction"] == pytest.approx(1 - a["dated"] / price)
        assert abs(row["repriced"] - price) < 0.01
        if hurdle == a["rate"]:
            assert row["growth"] == pytest.approx(0)
        else:
            assert row["growth"] * (a["rate"] - hurdle) > 0


def test_growth_refusals():
    from valuation.required_growth import solve

    a = reported_anchor()
    s = a["per_share"]
    at_book = s["book"] * a["factor"]
    for invalid in (0, -at_book, float("inf")):
        with pytest.raises(ValueError):
            solve(a, invalid)
    for price in (
        at_book - 1,
        at_book,
        at_book + 0.001,
        at_book + 1,
        at_book + s["residual"] * a["factor"] / 1e-6,
    ):
        assert "reason" in solve(a, price)
    for charge in (s["earnings"], 2 * s["earnings"]):
        b = reported_anchor(charge / s["book"])
        assert "reason" in solve(b, a["dated"])


def test_equity_funding_uses_the_first_increment():
    from valuation.funding import funding

    a = reported_anchor()
    g = a["rate"]
    with pytest.raises(ValueError):
        funding(a, g, g)
    assert "reason" in funding(a, g / 2, g)
    assert "reason" in funding(a, -g / 2, 2 * g)
    x = funding(a, g / 2, 2 * g)
    t = a["total"]
    assert x["retention"] != x["limit"]
    assert x["closing"] == pytest.approx(t["book"] + t["earnings"] - x["distribution"])
    assert x["next_earnings"] - g * x["closing"] == pytest.approx((1 + g / 2) * t["residual"])
    assert funding(a, g / 2, g * 1.25)["external"] > 0


def test_finite_growth_is_not_a_perpetuity():
    from valuation.funding import duration

    a = reported_anchor()
    q = reported_anchor(0.08)["dated"]
    assert duration(a, q, 0)["status"] == "impossible"
    assert duration(a, q, 0.10, 1)["status"] == "search limit"
    assert duration(a, a["dated"], 0.1)["years"] == 0
    for g in (0.10, 0.15):
        x = duration(a, q, g)
        assert x["before"] < q <= x["after"]
        assert x["status"] == "crossing"
    s = a["per_share"]
    ceiling = (s["book"] + s["residual"] / (a["rate"] - 0.05)) * a["factor"]
    assert duration(a, ceiling, 0.05)["status"] == "impossible"
    with pytest.raises(ValueError):
        duration(a, q, -0.1)


def test_residual_history_uses_lagged_equity():
    from valuation.sustainability import transition

    # FY 2023 and FY 2024 parent income and opening common proxies, USD millions.
    first = (72361, 166542)
    last = (88136, 206223)
    result = transition([first, last], 0.10)
    assert result["incremental"] == pytest.approx((88136 - 72361) / (206223 - 166542))
    assert result["growth"] == pytest.approx((88136 - 0.1 * 206223) / (72361 - 0.1 * 166542) - 1)
    assert transition([first, last], 0.50)["growth"] is None
    assert transition([first, first], 0.1)["incremental"] is None


def test_missing_window_is_not_shortened():
    from valuation.sustainability import window

    assert window([], 10, 0.1)["missing"] == 11
    assert window([], 3, 0.1)["missing"] == 4


def test_reported_annual_residual_window_counts_intervals():
    from valuation.sustainability import transition

    # FY20 comparative through FY25 original. Parent earnings and prior June equity.
    points = [
        (44281, 102330),
        (61271, 118304),
        (72738, 141988),
        (72361, 166542),
        (88136, 206223),
        (101832, 268477),
    ]
    w = transition(points, 0.10)
    assert w["growth"] == pytest.approx((74984.3 / 34048) ** 0.2 - 1)
    assert w["incremental"] == pytest.approx(57551 / 166147)
    assert transition(points[-4:], 0.10)["growth"] == pytest.approx(
        (74984.3 / 58539.2) ** (1 / 3) - 1
    )
