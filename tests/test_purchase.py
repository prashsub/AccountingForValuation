"""Policy boundaries on existing demo arithmetic. No filing, model or permission attestation."""

from decimal import Decimal as D
from decimal import localcontext

import pytest

from valuation.purchase import UNKNOWN, changes, evaluate, lines

# Same public 150 control at all three endpoints. No business scenario inferred.
session = dict(
    session="2025-12-30",
    security="DEMO-01",
    claim="common",
    currency="USD",
    basis="raw",
    split="control",
)
forward = dict(
    **session,
    source="demo",
    judgments="initial",
    method="residual-equity",
    assumptions="control",
    forecast="demo",
    supported=True,
    unresolved=False,
    available=True,
    downside="150",
    base="150",
    upside="150",
)
price = dict(**session, source="prices", close="125", permitted=True, available=True)


def test_exact_policy_boundary():
    with localcontext() as ctx:
        ctx.prec = 5
        at = evaluate(forward, dict(price, close="120"), ".20", trial=True)
        assert at["outcome"] == "GO" and D(at["distance"]) == 0
        assert D(at["minimum_low"]) == 150 and D(at["largest_margin"]) == D(".20")
        assert evaluate(forward, dict(price, close="119." + "9" * 40), ".2")["outcome"] == "GO"
        assert (
            evaluate(forward, dict(price, close="120." + "0" * 39 + "1"), ".2")["outcome"]
            == "NO-GO"
        )
        assert at["policy"] == "test"
        assert evaluate(forward, dict(price, close="150"), "0")["outcome"] == "GO"
        assert evaluate(forward, dict(price, close="150"), "0")["range"] == "within"
        assert "GO" in " ".join(lines(at))


def test_discount_does_not_meet_margin():
    first = evaluate(forward, price, ".2")
    assert first["outcome"] == "NO-GO" and D(first["discount"]) > 0
    assert D(first["minimum_low"]) == D("156.25") and D(first["distance"]) == -5
    premium = evaluate(forward, dict(price, close="155"), ".2")
    assert (
        D(premium["discount"]) < 0
        and premium["range"] == "above"
        and premium["largest_margin"] is None
    )
    assert changes(first, premium) == ["price"]
    assert changes(first, evaluate(forward, price, "0")) == ["policy"]
    assert first["forward"] == premium["forward"]
    assert changes(first, evaluate(dict(forward, judgments="exclude"), price, ".2")) == [
        "judgments"
    ]
    assert evaluate(forward, None, ".2")["ceiling"] == "120"


@pytest.mark.parametrize("margin", [None, "NaN", "1", "-0.2", 0.2])
def test_no_margin_default(margin):
    result = evaluate(forward, price, margin)
    assert result["outcome"] == UNKNOWN and "ceiling" not in result


@pytest.mark.parametrize(
    "bad",
    [
        {"session": "2025-12-19"},
        {"claim": "preferred"},
        {"split": "changed"},
        {"security": "other"},
        {"currency": ""},
        {"basis": "adjusted"},
        {"close": "0"},
        {"available": False},
        {"permitted": False},
    ],
)
def test_refuse_mismatched_or_denied_close(bad):
    out = evaluate(forward, dict(price, **bad), ".2")
    assert out["outcome"] == UNKNOWN and out["ceiling"] == "120"
    assert not set(out) & {
        "close",
        "discount",
        "price",
        "range",
        "distance",
        "minimum_low",
        "largest_margin",
    }
    assert "125" not in " ".join(lines(out))


@pytest.mark.parametrize(
    "bad",
    [
        {"base": "0"},
        {"base": "Infinity"},
        {"upside": "125"},
        {"supported": False},
        {"available": False},
        {"unresolved": True},
        {"assumptions": ""},
        {"method": "annual-repeat-1"},
    ],
)
def test_unsupported_thesis(bad):
    out = evaluate(dict(forward, **bad), price, ".2")
    assert out["outcome"] == UNKNOWN and "close" not in out and "ceiling" not in out


def test_tradable_limit_uses_exact_floor_even_when_caller_rounds():
    with localcontext() as ctx:
        ctx.prec = 2
        at = evaluate(forward, price, ".20", trial=True)
        assert at["whole_cent"] == "120.00"
        # Perturb only margin precision on the existing boundary control.
        under = evaluate(forward, price, ".2" + "0" * 40 + "1")
        assert under["whole_cent"] == "119.99"
        assert under["forward"] == at["forward"]
        assert "whole_cent" not in evaluate(forward, price, None)


def test_reassessment_attribution_redacts_a_missing_observation():
    from valuation.purchase import transition

    a = evaluate(forward, price, ".20", trial=True)
    b = evaluate(forward, dict(price, close="120"), "0")
    bridge = transition(a, b)
    assert bridge["value_effect"] == "0" and bridge["price_effect"] == "5"
    assert bridge["policy_effect"] == "30" and bridge["distance"] == "35"
    denied = evaluate(forward, dict(price, permitted=False), ".20", trial=True)
    assert "price_effect" not in transition(a, denied)
    assert "distance" not in transition(a, denied)


def test_reprice_verified_rows_without_inheriting_a_revoked_comparison():
    from valuation.entry_report import assess, counts, render

    key = session["security"], session["session"]
    row = dict(symbol=key[0], cutoff=key[1], intrinsic=dict(status="conditional", model=forward))
    obs = {key: ({"source": price["source"]}, price)}
    demo = assess([row], obs, None, trial=True)
    first = demo[0]
    assert first["screen"]["outcome"] == "NO-GO"
    assert first["screen"]["whole_cent"] == "120.00"
    assert "Demonstration only" in render(first)
    unset = assess(demo, obs, None)
    assert counts(unset)["comparisons"] == 1 and counts(unset)["screens"] == 0
    assert "ceiling" not in unset[0]["screen"]
    zero = assess(unset, obs, "0")[0]
    assert zero["screen"]["outcome"] == "GO"
    assert zero["assessment"] != first["assessment"]
    revoked = assess(demo, {}, None, trial=True)
    assert counts(revoked)["forecasts"] == 1
    assert counts(revoked)["comparisons"] == counts(revoked)["required"] == 0
    assert revoked[0]["reverse"] is None and revoked[0]["screen"]["outcome"] == UNKNOWN
    assert "close" not in revoked[0]["screen"] and "125.00" not in render(revoked[0])
    for r in (zero, unset[0], revoked[0]):
        assert r["intrinsic"] is row["intrinsic"]
        assert r["screen"]["forward"] == first["screen"]["forward"]
    assert assess(revoked, obs, None, trial=True) == demo
    experiment = dict(row, intrinsic=dict(row["intrinsic"], status="experiment"))
    assert counts(assess([experiment], obs, None, trial=True))["forecasts"] == 0
