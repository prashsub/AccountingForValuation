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
