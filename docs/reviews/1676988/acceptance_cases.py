"""Explicit independent controls at 1676988. Run at the repository root."""

import json
import runpy
from dataclasses import replace
from decimal import Decimal as D
from pathlib import Path
from random import Random

import pytest

from valuation import case
from valuation.cashflow import Operations, Period
from valuation.comparison import assess_date, compare
from valuation.reconciliation import CapitalStructure, reconcile


def annual():
    return runpy.run_path("tests/test_case.py")["sample"]()


def test_reject_inverted_weighted_counts_even_when_eps_ties():
    raw, sub, config = annual()
    # Net income 20, basic weighted 11, diluted weighted 10, ending 10.
    # Each individual EPS rounds correctly. The weighted counts conflict.
    gaap = raw["facts"]["us-gaap"]
    gaap["WeightedAverageNumberOfSharesOutstandingBasic"]["units"]["shares"][0]["val"] = 11000000
    gaap["EarningsPerShareBasic"]["units"]["USD/shares"][0]["val"] = 1.82
    config["statement"].update(basic=11, basic_eps=1.82)
    with pytest.raises(ValueError, match="(?i)claim|share|weighted|dilut"):
        case.assess(case.select_inputs(raw, sub, config))


def test_reject_negative_gross_flows_that_cancel():
    raw, sub, config = annual()
    # 9 + (-1) - (-2) = 10, exactly like 9 + 2 - 1.
    config["statement"].update(released=-1, retired=-2)
    with pytest.raises(ValueError, match="(?i)claim|share|release|retire|sign|magnitude"):
        case.assess(case.select_inputs(raw, sub, config))


def test_two_dates_against_closed_form():
    data = json.loads(Path("examples/two_dates.json").read_text(encoding="utf8"))
    early, late = (assess_date(data, day) for day in data["dates"])
    a = D(150) * D("1.10") ** (D(10) / 365)
    b = (5 + 15 / D("0.11")) * D("1.11") ** (D(59) / 365 - 1)
    effects = compare(early, late)
    assert abs(sum(effects["ordered"].values()) - float(30 + a - b)) < 1e-10
    assert (
        abs(sum(effects["standalone"].values()) + effects["interaction"] - effects["total"]) < 1e-10
    )
    data["filings"][-1]["income"] += 5
    assert assess_date(data, early.date) == early
    with pytest.raises(ValueError):
        assess_date(data, late.date)


def test_matched_cash_paths_and_terminal_shift():
    rng = Random(1048)
    for _ in range(500):
        start = capital = D(rng.randint(100, 2000))
        horizon = rng.randint(1, 6)
        rate, growth = D(rng.randint(6, 18)) / 100, D(rng.randint(-3, 4)) / 100
        flows, pv = [], D(0)
        for year in range(1, horizon + 1):
            profit = D(rng.randint(30, 200))
            tax, investment = profit / 4, D(rng.randint(1, 35))
            flows.append(Period(float(profit), float(tax), float(investment)))
            residual = profit - tax - rate * capital
            pv += (profit - tax - investment) / (1 + rate) ** year
            capital += investment
        terminal_return = rate + residual * (1 + growth) / capital
        factor = (rate - growth) * (1 + rate) ** horizon
        pv += capital * (terminal_return - growth) / factor
        path = Operations(
            "I",
            "2025-12-31",
            "USD",
            float(start),
            flows,
            float(rate),
            float(growth),
            float(terminal_return),
        )
        claims = CapitalStructure("I", path.anchor, "USD", "common", 30, 5, 4, 2, 10, 12)
        result = reconcile(path, claims)
        assert result["status"] == "matched"
        for key in ("residual", "fcff"):
            assert abs(result[key]["diluted_per_share"] - float((pv - 31) / 12)) < 1e-9
        changed = reconcile(
            replace(path, terminal_return=float(terminal_return + D("0.01"))), claims
        )
        assert abs(changed["difference"] - float(capital * D("0.01") / factor / 12)) < 1e-9
