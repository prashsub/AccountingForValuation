"""Independent public controls for M14. No quotes, private captures or eligible feeds."""

from decimal import Decimal as D
from decimal import localcontext
from pathlib import Path
from runpy import run_path

import pytest

from valuation.common_forecast import forecast
from valuation.forecast_bridge import events
from valuation.history import digest
from valuation.residual_growth import finite, reprice, solve

BASE = run_path(str(Path(__file__).resolve().parents[1] / "10310c9" / "acceptance_cases.py"))


def extended_case(year):
    x, funding = BASE["inputs"](year)
    rate = D(".10")
    marginal = BASE["limits"](x)[1]
    base = forecast(x, x["anchor"], rate, marginal, 5, "fade", 5, funding)
    snapshot = dict(
        inputs={k: str(v) for k, v in x.items()},
        financing=funding,
        paths=dict(base=base),
        awards=dict(
            program_cost=x["unit_cost"], **{k: x[k] for k in ("withholding", "vested", "espp")}
        ),
        policy=dict(years=5),
        economics=dict(fade_years=5),
    )
    snapshot["awards"] = {k: str(v) for k, v in snapshot["awards"].items()}
    result = finite(dict(snapshot, id=digest(snapshot)))
    return x, funding, rate, marginal, result


@pytest.mark.parametrize("year,rounded", [(2025, "136.67"), (2026, "166.25")])
def test_ten_year_dividends_by_geometric_sum(year, rounded):
    with localcontext() as c:
        c.prec = 50
        x, funding, r, inc, result = extended_case(year)
        flows = {v["year"]: D(v["net"]) for v in funding["schedule"]} if funding else {}
        net = x["credit"] + x["proceeds"] + x["other"] - x["replacement"] - x["withholding"]
        factor = 1 + net / x["annual"]
        payout = x["declared"] / x["annual"]
        retained = factor - payout
        stub = x["anchor"] * factor * x["days"] / 365 + flows.get(0, D(0))
        stub -= (x["stock"] - x["cover"]) * x["unit_cost"]
        first = x["anchor"] + stub * inc / factor
        growth = 1 + inc * retained / factor
        streams = [first * growth**t for t in range(10)]
        book = x["book"] + stub + retained * sum(streams)
        pv = book / (1 + r) ** 10
        pv += sum(v * payout / (1 + r) ** t for t, v in enumerate(streams, 1))
        pv += sum(v / (1 + r) ** t for t, v in flows.items() if t)
        expected = pv / x["cover"]
        assert str(expected.quantize(D(".01"))) == rounded
        for key in ("value", "dividends"):
            assert abs(D(result[key]) - expected) < D("1e-12")
        assert len(result["years"]) == 5
        for t, row in enumerate(result["years"], 6):
            assert row["year"] == t
            assert abs(D(row["closing"]) - x["book"] - stub - retained * sum(streams[:t])) < D(
                "1e-12"
            )


@pytest.mark.parametrize("year", [2025, 2026])
def test_invert_actual_finite_sensitivity_without_a_quote(year):
    with localcontext() as c:
        c.prec = 50
        _, _, r, _, result = extended_case(year)
        expiry, flat = (D(result["variants"][k]["value"]) for k in ("expiry", "flat"))
        target = D(result["value"])
        # The finite value is an algebraic target only. No market observation.
        g = D(solve(expiry, flat, r, target)["growth"])
        assert -1 < g < 0
        assert abs(reprice(expiry, flat, r, g) - target) < D("1e-12")
        # Discount a long finite sequence independently of the closed form.
        ratio = (1 + g) / (1 + r)
        premium = D(result["last"]) / (1 + r) ** 5
        assert abs(expiry + premium * sum(ratio**t for t in range(1, 501)) - target) < D("1e-12")


def test_missing_history_page_is_not_a_clean_event_search():
    # Removal probe only. Simulate an unavailable page overlapping the reviewed
    # October-November offering interval. No assertion about the real page split.
    incomplete = dict(
        filings=dict(
            recent={"form": []},
            files=[dict(filingFrom="2026-10-28", filingTo="2026-11-04")],
        )
    )
    with pytest.raises(ValueError):
        events(incomplete, "2026-09-30", "2026-12-18")
