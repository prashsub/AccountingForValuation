"""Public arithmetic and refusal controls only. See README.md for sources."""

from decimal import Decimal as D
from decimal import localcontext

import pytest

from valuation.forecast import scenarios
from valuation.forecast_bridge import interim
from valuation.history import digest


def test_plan_approval_requires_more_than_event_codes_and_nonempty_text():
    # Actual 2025-12-08 Microsoft 8-K, with the economic evidence removed.
    snapshot = {
        "events": [
            dict(
                form="8-K",
                items="5.02,5.07",
                day="2025-12-09",
                acc="0001193125-25-311196",
                name="d34077d8k.htm",
            )
        ]
    }
    review = dict(
        resolution="same-common",
        evidence=digest(snapshot),
        policy={"stub": "actual-365-cum"},
        class_scope="Common",
        awards="Unresolved",
        events="Terms missing",
        financing="Unresolved",
        persistence="Retain",
        distributions="Declared",
        reinvestment="See path",
        uncertainty="Award effects unknown",
    )
    with pytest.raises(ValueError):
        interim(review, snapshot)


@pytest.mark.parametrize("later", [False, True], ids=["dec-2025", "sep-2026-only"])
def test_five_year_model_against_direct_dividend_sum(later):
    # Reconstruct the reviewed experiment independently in millions.
    with localcontext() as ctx:
        ctx.prec = 50
        if later:
            inputs = dict(
                annual=133749,
                declared=27034,
                proceeds=2009,
                credit=12405,
                other=2,
                issued=29,
                unit_cost=str(D(6105 + 16181) / 36),
                stock=7427,
                cover=7427,
                book=470509,
                trailing=142631,
                adjusted=134375,
                current_adjustment=-207,
                prior_adjustment=3086,
                current_core=36422,
                prior_core=30833,
            )
        else:
            inputs = dict(
                annual=101832,
                declared=24677,
                proceeds=2056,
                credit=11974,
                other=-2,
                issued=31,
                unit_cost=str(D(5856 + 12568) / 31),
                stock=7434,
                cover="7432.377655",
                days=80,
                book=363076,
                trailing=104912,
                current_adjustment=3086,
                prior_adjustment=523,
                current_core=30833,
                prior_core=25190,
            )
        policy = dict(
            method="common-reinvestment-1",
            years=5,
            rates=[".08", ".10", ".12"],
            investment="strip" if later else "retain",
            awards="offset-at-annual-cost",
            oci="no-directional-drift",
            stub="reporting-anchor" if later else "actual-365-cum",
            terminal="expire-low-flat-others",
        )
        case = scenarios(inputs, policy)
        x = {k: D(v) for k, v in inputs.items()}
        income = x.get("adjusted", x["trailing"])
        payout = x["declared"] / x["annual"]
        factor = (
            1
            + (x["credit"] + x["other"] + x["proceeds"] - x["issued"] * x["unit_cost"])
            / x["annual"]
        )
        retained = factor - payout
        r = D(".10")
        cap = min(
            income * factor / x["book"],
            (x["current_core"] / x["prior_core"] - 1) * factor / retained,
        )
        spreads = (r, (r + cap) / 2, cap)
        for name, marginal in zip(("downside", "base", "upside"), spreads, strict=True):
            low = name == "downside"
            start = income - (max(x["current_adjustment"], x["prior_adjustment"]) if low else 0)
            stub = (
                start * factor * x.get("days", 0) / 365 - (x["stock"] - x["cover"]) * x["unit_cost"]
            )
            first = start + stub * marginal / factor
            net = [first * (1 + marginal * retained / factor) ** i for i in range(5)]
            final_book = x["book"] + stub + sum(net) * retained
            dividends = sum(v * payout / (1 + r) ** t for t, v in enumerate(net, 1))
            final_payment = r * final_book if low else net[-1] * (factor + r * retained)
            per_share = (dividends + final_payment / r / (1 + r) ** 5) / x["cover"]
            row = case["paths"][name]
            assert abs(D(row["value"]) - per_share) < D("1e-12")
            assert (row["stub"] is None) == later
