"""Public arithmetic checks for 10310c9. No source attestations or market data."""

from decimal import Decimal as D
from decimal import localcontext
from itertools import product

import pytest

from valuation.common_forecast import forecast
from valuation.financing import carry


def observations(year):
    if year == 2025:
        return dict(
            annual=101832,
            declared=24677,
            proceeds=2056,
            credit=11974,
            other=-2,
            issued=31,
            program=13000,
            retired=31,
            withholding=5400,
            vested=38,
            espp=6,
            stock=7434,
            cover="7432.377655",
            days=80,
            book=363076,
            reported=104912,
            anchor=104912,
            stress=3086,
            core=30833,
            prior=25190,
            interim=6764,
            q1=27747,
        )
    return dict(
        annual=133749,
        declared=27034,
        proceeds=2009,
        credit=12405,
        other=2,
        issued=29,
        program=16719,
        retired=36,
        withholding=5600,
        vested=35,
        espp=5,
        stock=7427,
        cover="7426.194552",
        days=79,
        book=470509,
        reported=142631,
        anchor=134375,
        stress=3086,
        core=36422,
        prior=30833,
        interim=7277,
        q1=36629,
    )


def notes():
    # October 29 final offering table. USD millions, rates in percent.
    rows = [
        (2028, 1000, "999.2", None, "0.35"),
        (2028, 2000, "1997.68", "4.85", None),
        (2029, 1000, "999", None, "0.53"),
        (2029, 3250, "3243.5325", "5", None),
        (2031, 3250, "3245.5475", "5.2", None),
        (2033, 2500, "2491.075", "5.35", None),
        (2036, 4000, "3978.36", "5.55", None),
        (2046, 2000, "1986.48", "6.15", None),
        (2056, 4000, "3980.76", "6.25", None),
        (2066, 2000, "1990.28", "6.35", None),
    ]
    return dict(
        settled="2026-11-04",
        face=25000,
        expense="34.7",
        net="24877.215",
        series=[
            dict(
                face=face,
                before=D(before),
                maturity=f"{year}-11-03",
                coupon=D(rate) / 100 if rate else None,
                spread=D(spread) / 100 if spread else None,
            )
            for year, face, before, rate, spread in rows
        ],
    )


def inputs(year):
    x = {k: D(v) for k, v in observations(year).items()}
    x["unit_cost"] = x["program"] / x["retired"]
    x["replacement"] = x["issued"] * x["unit_cost"]
    funding = None
    if year == 2026:
        funding = carry(
            notes(), "2026-12-18", D(9324) / 45953, deployment=D(".04619"), reset=D(".04619")
        )
    return x, funding


def limits(x):
    conversion = (
        1
        + (x["credit"] + x["proceeds"] + x["other"] - x["replacement"] - x["withholding"])
        / x["annual"]
    )
    retention = 1 - x["declared"] / (x["annual"] * conversion)
    upper = min(x["anchor"] * conversion / x["book"], (x["core"] / x["prior"] - 1) / retention)
    return D(".1"), (D(".1") + upper) / 2, upper


def dividends(x, flows, anchor, rate, marginal, tail):
    # Closed-form earnings progression followed by dividends at fixed book.
    factor = (
        1
        + (x["credit"] + x["other"] + x["proceeds"] - x["replacement"] - x["withholding"])
        / x["annual"]
    )
    pay = x["declared"] / x["annual"]
    retained = factor - pay
    stub = (
        anchor * factor * x["days"] / 365
        - (x["stock"] - x["cover"]) * x["unit_cost"]
        + flows.get(0, D(0))
    )
    first = anchor + stub * marginal / factor
    earnings = [first * (1 + marginal * retained / factor) ** i for i in range(5)]
    book = x["book"] + stub + sum(earnings) * retained
    premium = earnings[-1] * factor - (book - earnings[-1] * retained) * rate
    discount = 1 / (1 + rate)
    total = sum(net * pay * discount**i for i, net in enumerate(earnings, 1))
    # Stationary distributions imply a perpetuity worth closing book in year 5.
    total += book * discount**5
    if tail == "flat":
        total += premium / rate * discount**5
    if tail == "fade":
        total += premium * sum(D(5 - k) / 5 * discount ** (5 + k) for k in range(1, 5))
    total += sum(flow * discount**t for t, flow in flows.items() if t)
    return total / x["cover"]


@pytest.mark.parametrize("year", [2025, 2026])
def test_public_forecast_and_grid_against_distributions(year):
    with localcontext() as ctx:
        ctx.prec = 50
        x, funding = inputs(year)
        flows = {r["year"]: D(r["net"]) for r in funding["schedule"]} if funding else {}
        modes = ("expiry", "fade", "flat")
        increments = limits(x)
        for i, tail in enumerate(modes):
            anchor = x["anchor"] - (x["stress"] if i == 0 else 0)
            rate = D(".1")
            row = forecast(x, anchor, rate, increments[i], 5, tail, 5, funding)
            expected = dividends(x, flows, anchor, rate, increments[i], tail)
            assert abs(D(row["value"]) - expected) < D("1e-12")
        count = 0
        for declared, r, marginal, tail in product(
            (x["declared"], x["annual"] * x["interim"] / x["q1"]),
            (D(".08"), D(".1"), D(".12")),
            increments,
            modes,
        ):
            data = dict(x, declared=declared)
            row = forecast(data, x["anchor"], r, marginal, 5, tail, 5, funding)
            expected = dividends(data, flows, x["anchor"], r, marginal, tail)
            assert abs(D(row["value"]) - expected) < D("1e-12")
            count += 1
        assert count == 54


def test_survival_assumption_and_restored_investment_election():
    with localcontext() as ctx:
        ctx.prec = 50
        x, funding = inputs(2026)
        flows = {r["year"]: D(r["net"]) for r in funding["schedule"]}
        r = D(".10")
        mid = limits(x)[1]
        original = forecast(x, x["anchor"], r, mid, 5, "fade", 5, funding)
        assert D(original["expiry"]) < D(original["value"]) < D(original["persistent"])
        retained = dict(x, anchor=x["reported"])
        alternative = forecast(
            retained, retained["anchor"], r, limits(retained)[1], 5, "fade", 5, funding
        )
        assert D(alternative["value"]) > D(original["value"])
        assert abs(
            D(alternative["value"])
            - dividends(retained, flows, retained["anchor"], r, limits(retained)[1], "fade")
        ) < D("1e-12")
        assert original == forecast(x, x["anchor"], r, mid, 5, "fade", 5, funding)


def test_financing_runoff_and_two_day_count_conventions():
    with localcontext() as ctx:
        ctx.prec = 50
        _, funding = inputs(2026)
        rows = funding["schedule"]
        assert funding["accrual_days"] == [44, 44]
        assert sum(D(r["redemption"]) for r in rows) == 25000
        assert abs(sum(D(r["amortization"]) for r in rows) - D("122.785")) < D("1e-30")
        assert abs(D(rows[0]["fixed"]) - D("1284.25") * 44 / 360) < D("1e-30")
        assert abs(D(rows[0]["floating"]) - D("101.18") * 44 / 360) < D("1e-30")


@pytest.mark.parametrize(
    ("profit", "common", "weight", "eps"),
    [("4799", "4775", "912", "5.24"), ("5001", "4973", "909", "5.47")],
)
def test_participating_units_prevent_unassisted_parent_shortcut(profit, common, weight, eps):
    from valuation.common_metrics import reconcile

    # The common EPS numerator differs from parent earnings even before EPS rounding.
    with pytest.raises(ValueError, match="competing claims"):
        reconcile(dict(parent=profit, common=common, basic=weight, eps=eps))


@pytest.mark.parametrize("year", [2025, 2026])
def test_raw_limit_and_next_cent_without_market_data(year):
    from decimal import ROUND_FLOOR

    from valuation.purchase import UNKNOWN, evaluate

    with localcontext() as ctx:
        ctx.prec = 50
        x, funding = inputs(year)
        flows = {r["year"]: D(r["net"]) for r in funding["schedule"]} if funding else {}
        values = {}
        for i, (field, tail) in enumerate(
            zip(("downside", "base", "upside"), ("expiry", "fade", "flat"), strict=True)
        ):
            level = x["anchor"] - (x["stress"] if not i else 0)
            values[field] = str(dividends(x, flows, level, D(".1"), limits(x)[i], tail))
        session = "2025-12-19" if year == 2025 else "2026-12-18"
        identity = dict(
            session=session,
            security="MSFT",
            claim="common",
            currency="USD",
            basis="raw",
            split="control",
        )
        model = dict(
            **identity,
            **values,
            method="residual-equity",
            supported=True,
            available=True,
            unresolved=False,
            source="public arithmetic",
            judgments="test",
            assumptions="review",
            forecast="test",
        )
        ctx.prec = 120
        limit = D(values["downside"]) * D(".8")
        cent = limit.quantize(D(".01"), rounding=ROUND_FLOOR)

        def check_price(price, permitted=True):
            q = dict(
                **identity,
                source="boundary only",
                close=str(price),
                permitted=permitted,
                available=True,
            )
            return evaluate(model, q, "0.20", trial=True)

        assert check_price(limit)["outcome"] == "GO"
        assert check_price(cent)["outcome"] == "GO"
        assert check_price(cent + D(".01"))["outcome"] == "NO-GO"
        result = check_price(cent, False)
        assert result["outcome"] == UNKNOWN
        assert "close" not in result
