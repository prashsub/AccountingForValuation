"""Observed fiscal and reporting boundaries from the development filings."""

import json
from pathlib import Path

import pytest

from valuation.company import apply_rule, decision, validate


def template():
    return json.loads(
        (Path(__file__).parents[1] / "examples/company.json").read_text(encoding="utf8")
    )


def test_nonrecurring_payable_requires_evidence():
    p = template()
    date = "2026-12-18"
    x = decision(p, date)
    result = apply_rule(x, 13967, 653, 13314)
    assert result["original"] == 13967 and result["effect"] == -13314 and result["recurring"] == 653
    with pytest.raises(ValueError):
        apply_rule(x, 13967, 653, 0)
    p["rules"][0]["enabled"] = False
    assert apply_rule(decision(p, date), 13967, 653, 13314)["recurring"] is None
    assert decision(template(), date) == x


def test_pin_scope_conflicts_and_expiry():
    p = template()
    with pytest.raises(ValueError):
        decision(p, "2026-12-19")
    with pytest.raises(ValueError):
        validate(dict(p, answer=1))
    with pytest.raises(ValueError):
        validate(dict(p, rules=p["rules"] * 2))
    for k, v in [
        ("accession", "0000909832-25-000169"),
        ("through", "2026-12-17"),
        ("name", "eval()"),
        ("enabled", 1),
    ]:
        with pytest.raises(ValueError):
            validate(dict(p, rules=[dict(p["rules"][0], **{k: v})]))


def test_revalidate_new_period_and_amendment():
    from valuation.company import confirm

    x = decision(template(), "2026-12-18")
    annual = dict(form="10-K", acc=x["scope"]["annual"], available="2026-10-08")
    q = dict(form="10-Q", acc=x["scope"]["interim"], end=x["scope"]["end"], available="2026-12-17")
    confirm(x, annual, q)
    for changed in (dict(q, form="10-Q/A"), dict(q, acc=annual["acc"]), dict(q, end="2025-11-23")):
        with pytest.raises(ValueError):
            confirm(x, annual, changed)


def test_weekly_equity_charge_excludes_payable_once():
    from valuation.weekly import reconcile

    v = dict(book=23866, comprehensive=2163, credit=492, withheld=351, retired=274, declared=13967)
    assert reconcile(35803, v) == -11937
    with pytest.raises(ValueError):
        reconcile(35803, dict(v, declared=653))


def test_metric_comparison_rejects_duplicate_grain_and_unit():
    from valuation.metric_view import comparison

    x = dict(
        issuer="0000909832",
        security="0000909832:Nasdaq:common",
        cutoff="2026-12-18",
        metric="book",
        unit="USD",
        value=23866000000,
        scenario=None,
    )
    assert comparison([x], "book") == [x]
    for rows in ([x, x], [dict(x, unit="shares")]):
        with pytest.raises(ValueError):
            comparison(rows, "book")


def test_effective_alias():
    x = template()
    x["aliases"][0]["through"] = "2025-12-19"
    with pytest.raises(ValueError):
        decision(x, "2026-12-18")


def test_parent_reconciliation_requires_the_outside_component():
    from valuation.transfer_annual import parent

    # 2024 comparative presentations, USD millions.
    assert parent(35509, 18606, 16903, None, None) == 16903
    assert parent(256938, 103781, 152318, 153157, 839) == 152318
    assert parent(87764, 68270, None, 19494, 3) == 19491
    with pytest.raises(ValueError):
        parent(87764, 68270, None, 19494, None)
    with pytest.raises(ValueError):
        parent(256938, 103781, 153157, 153157, 839)


def test_consolidated_balance_cannot_become_parent_without_evidence():
    from valuation.transfer_annual import balances

    assert balances(180104, 108614, None, 71490, None) == (71490, None)
    with pytest.raises(ValueError):
        balances(199210, 117666, None, 71490, None)
