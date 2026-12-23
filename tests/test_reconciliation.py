import runpy
from dataclasses import replace

import pytest

from valuation.reconciliation import CapitalStructure, reconcile

path = runpy.run_path("tests/test_cashflow.py")["PATH"]
claims = CapitalStructure("DEMO", "2025-12-31", "USD", "common", 30, 5, 4, 2, 10, 12)


def test_common_bridge():
    report = reconcile(path, claims)
    assert report["status"] == "matched"
    assert report["forecast_id"] == path.id
    assert abs(report["difference"]) < 1e-10
    for key in ("fcff", "residual"):
        row = report[key]
        assert row["common"] == pytest.approx(1750 / 11 - 31)
        assert row["ending_per_share"] == pytest.approx((1750 / 11 - 31) / 10)
        assert row["diluted_per_share"] == pytest.approx(10.674242424242424)
    assert "blend" not in report


def test_tail_diagnostic():
    report = reconcile(replace(path, terminal_return=0.15), claims)
    assert report["status"] == "terminal mismatch"
    assert report["difference"] == pytest.approx(1.0537190082644627)
    assert report["tail_effect"] == pytest.approx(0.01 * 122.4 / 0.08 / 1.1**2 / 12)
    assert abs(report["unexplained"]) < 1e-10
    assert report["implied_terminal_return"] == pytest.approx(0.14)
    assert report["terminal_return"] == 0.15


def test_tax_is_an_operating_flow():
    altered = replace(path, periods=(replace(path.periods[0], operating_tax=6), path.periods[1]))
    new = reconcile(altered, claims)
    for method in ("fcff", "residual"):
        assert new[method]["common"] == pytest.approx(1750 / 11 - 31 - 1 / 1.1)
    assert new["status"] == "matched"
    limited = reconcile(replace(path, terminal_return=None), claims)
    assert limited["fcff"] is None and limited["residual"]["common"] > 0
    assert limited["difference"] is None and limited["reason"]


@pytest.mark.parametrize(
    "change",
    [
        dict(issuer="OTHER"),
        dict(anchor="2024-12-31"),
        dict(currency="EUR"),
        dict(claim="other"),
        dict(preferred=None),
        dict(minority=-1),
        dict(diluted=9),
    ],
)
def test_wrong_basis(change):
    with pytest.raises(ValueError):
        reconcile(path, replace(claims, **change))
