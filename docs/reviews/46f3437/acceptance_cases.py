"""Independent public-data diagnostics for business-1 at 46f3437. See adjacent README."""

from datetime import date
from itertools import product

import pytest

from valuation.business import price_free

# Annual USD millions and millions of shares. No market inputs.
CASES = ("bear", "base", "bull")
RATES = (0.12, 0.10, 0.08)
TAILS = (
    ("expiry", 5),
    ("finite", 5),
    ("finite", 10),
    ("incremental", 5),
    ("incremental", 10),
    ("persistent", 5),
)


def inputs(year, name="base"):
    ix = CASES.index(name)
    if year == 2025:
        x = dict(
            sales=281724,
            shares=7434,
            book=343479,
            plant=204966,
            credit=11974,
            proceeds=2056,
            withheld=18424 - 13000,
            replacement=13000 * 31 / 31,
            issued=31,
            carry=-1646,
            debt=40152 + 2999,
            depreciation_rate=22000 / 135591,
            plant_intensity=(204966 - 74398) / (281724 - 198270),
        )
        tax = (16950 + 19651 + 21795) / (89311 + 107787 + 123627)
        retained = 1 - 24677 / 101832
        margin = (88523 + 109433 + 128528) / (211915 + 245122 + 281724)
        peak = 128528 / 281724
        capital = (343479 - 166542) / (281724 - 198270)
    else:
        assert year == 2026
        x = dict(
            sales=331839,
            shares=7427,
            book=442387,
            plant=313076,
            credit=12405,
            proceeds=2009,
            withheld=22286 - 16719,
            replacement=16719 * 29 / 36,
            issued=29,
            carry=-1646,
            debt=31067 + 9227,
            depreciation_rate=34300 / 204966,
            plant_intensity=(313076 - 95641) / (331839 - 211915),
        )
        tax = (19651 + 21795 + 32185) / (107787 + 123627 + 165934)
        retained = 1 - 27034 / 133749
        margin = (109433 + 128528 + 155237) / (245122 + 281724 + 331839)
        peak = 155237 / 331839
        capital = (442387 - 206223) / (331839 - 211915)
    return x, dict(
        rate=RATES[ix],
        margin=(69916 / 168088, margin, peak)[ix],
        capital=((206223 - 166542) / (211915 - 198270), capital, x["plant_intensity"])[ix],
        tax=tax,
        retention=retained,
        policy=("finite", "incremental", "persistent")[ix],
        duration=5,
    )


def bridge(year, rate):
    cutoff, dividend = (19, 0.91) if year == 2025 else (18, 0.98)
    days = (date(year, 12, cutoff) - date(year, 6, 30)).days
    return (1 + rate) ** (days / 365), dividend * (1 + rate) ** (8 / 365)


def independent(x, p, horizon=5):
    """Finite geometric distributions plus end book and separately priced excess streams."""
    r, t, n = p["rate"], p["retention"], p["duration"]
    b = x["book"] / x["shares"]
    settlement = x["credit"] + x["proceeds"] - x["withheld"] - x["replacement"]
    earnings = ((x["sales"] * p["margin"] + x["carry"]) * (1 - p["tax"]) + settlement) / x["shares"]
    m = (p["margin"] * (1 - p["tax"]) + settlement / x["sales"]) / p["capital"]
    incomes = [earnings * (1 + t * m) ** i for i in range(horizon)]
    added = t * sum(incomes)
    distributions = sum((1 - t) * y / (1 + r) ** j for j, y in enumerate(incomes, 1))
    legacy = earnings - r * b
    new = (m - r) * added
    fixed, declining = {
        "expiry": (0, 0),
        "finite": (0, legacy + new),
        "incremental": (legacy, new),
        "persistent": (legacy + new, 0),
    }[p["policy"]]
    weight = sum((1 - j / n) / (1 + r) ** j for j in range(1, n))
    return distributions + (b + added + fixed / r + weight * declining) / (1 + r) ** horizon


@pytest.mark.parametrize("year,name", product((2025, 2026), CASES))
def test_geometric_grid(year, name):
    x, p = inputs(year, name)
    for r, (policy, n) in product(RATES, TAILS):
        params = dict(p, rate=r, policy=policy, duration=n)
        expected = independent(x, params)
        path = price_free(x, **params)
        assert abs(path["value"] - expected) < 1e-8, params
        assert abs(path["distribution_check"] - expected) < 1e-8, params


@pytest.mark.parametrize("year,cents", [(2025, (7815, 14355, 27964)), (2026, (9483, 18102, 31996))])
def test_published_dated_range(year, cents):
    for name, expected in zip(CASES, cents, strict=True):
        x, p = inputs(year, name)
        factor, cash = bridge(year, p["rate"])
        assert round((independent(x, p) * factor - cash) * 100) == expected


@pytest.mark.parametrize(
    "year,annual_op,sales_pair,op_pair,gaps,stress",
    [
        (2025, 128528, (77673, 65585), (37961, 30552), (-5.59, -11.67), 15904),
        (2026, 155237, (92279, 77673), (45915, 37961), (-5.75, -9.58), 19649),
    ],
)
def test_annual_anchor_and_known_quarter(year, annual_op, sales_pair, op_pair, gaps, stress):
    """Characterize the frozen annual method only. Future interim methods should differ."""
    x, p = inputs(year)
    current, prior = sales_pair
    profit, old_profit = op_pair
    first = price_free(x, **p)["operating"][0]
    assert first["sales"] == x["sales"]
    implied_sales = (first["sales"] - current) / (x["sales"] - prior) - 1
    implied_profit = (first["operating"] - profit) / (annual_op - old_profit) - 1
    assert (round(100 * implied_sales, 2), round(100 * implied_profit, 2)) == gaps
    # Substitute known Q1, hold other nine months flat. A level/margin stress only.
    sales = x["sales"] + current - prior
    op = annual_op + profit - old_profit
    revised_x = dict(x, sales=sales)
    revised_p = dict(p, margin=op / sales)
    expected = independent(revised_x, revised_p)
    assert abs(price_free(revised_x, **revised_p)["value"] - expected) < 1e-8
    factor, cash = bridge(year, p["rate"])
    assert round(100 * (expected * factor - cash)) == stress


@pytest.mark.parametrize("year,delta", [(2025, 4499), (2026, 5365)])
def test_existing_franchise_only(year, delta):
    x, p = inputs(year)
    base = price_free(x, **p)
    fade = price_free(x, **dict(p, policy="finite"))
    assert base["operating"] == fade["operating"]
    # Five identical explicit years. Legacy advantage reaches full difference in year 10.
    d = 1 + p["rate"]
    premium = (base["operating"][0]["owner"] - p["rate"] * x["book"]) / x["shares"]
    stream = sum(i / 5 / d ** (5 + i) for i in range(1, 6)) + 1 / p["rate"] / d**10
    difference = base["value"] - fade["value"]
    assert abs(difference - premium * stream) < 1e-8
    assert round(100 * difference * bridge(year, p["rate"])[0]) == delta
