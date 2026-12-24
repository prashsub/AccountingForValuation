"""Filed FY25 Microsoft amounts in millions. Arithmetic only (0000950170-25-100235)."""

import pytest

from valuation.evaluate import scenario, select


def test_annual_screen_reconciles_residuals():
    result = scenario(343479, 101832, 7434, 0.1, 0.4, 0.18)
    years = result["years"]
    assert years[0]["charge"] == pytest.approx(34347.9)
    assert years[0]["earnings"] == 101832
    assert years[1]["earnings"] == pytest.approx(101832 + 0.18 * 0.4 * 101832)
    assert result["value"] == pytest.approx(
        (343479 + sum(y["pv"] for y in years) + result["pv_tail"]) / 7434
    )
    assert result["distribution_check"] == pytest.approx(result["value"], abs=0.01)
    with pytest.raises(ValueError):
        scenario(343479, 101832, None, 0.1, 0.4, 0.18)


def test_unknown_or_duplicate_vintage_refused():
    row = dict(symbol="MSFT", since="2025-07-31", through="2025-12-19")
    for rows in ([], [row, row]):
        with pytest.raises(ValueError):
            select(rows, "MSFT", "2025-12-19")


def test_claim_bounds_and_policy_isolation():
    import json

    from valuation.purchase import UNKNOWN, evaluate
    from valuation.screen_context import classify, limits

    v = scenario(343479, 101832, 7434, 0.10, 0.4, 0.18)["value"]
    interval = limits(v, 7434, 82, 1 + 4 + 24)
    assert interval["low"] < v < interval["high"]
    assert classify(v, interval, interval) == "uncertain"
    low, high = [
        scenario(343479, 101832, 7434, r, 0.4, i)["value"] for r, i in ((0.12, 0.12), (0.08, 0.25))
    ]
    for name, quote in [("below", low), ("inside", v), ("above", high)]:
        assert (
            classify(
                quote,
                interval if name == "below" else limits(low, 7434, 82, 29),
                interval if name == "above" else limits(high, 7434, 82, 29),
            )
            == name
        )
    obj = dict(schema="indicative-1", status="indicative", purchase_eligible=False)
    assert evaluate(json.loads(json.dumps(obj)))["outcome"] == UNKNOWN
    from valuation.evaluate import assumptions
    from valuation.history import digest

    p = dict(symbol="MSFT", accession="0000950170-25-100235", through="2025-12-19")
    edit = dict(
        replaces=digest(p),
        accession=p["accession"],
        through=p["through"],
        rationale="stress",
        cases={},
    )
    assert assumptions(dict(p, revision=edit))["cases"] == {}
    with pytest.raises(ValueError):
        assumptions(dict(p, through="2026-12-18", revision=edit))


def test_profile_expiry():
    row = dict(symbol="MSFT", since="2025-07-31", through="2025-12-19")
    assert select([row], "MSFT", row["through"]) == row
    with pytest.raises(ValueError):
        select([row], "MSFT", "2026-12-18")


def test_ticker_endpoints_and_withdrawal():
    from valuation.screen_context import classify
    from valuation.ticker_report import render

    lo, hi = [
        scenario(343479, 101832, 7434, r, 0.4, i)["value"] for r, i in ((0.12, 0.12), (0.08, 0.25))
    ]
    for v in (lo, hi):
        assert classify(v, dict(low=lo, high=lo), dict(low=hi, high=hi)) == "inside"
    html = render(
        dict(
            status="withheld",
            symbol="MSFT",
            achieved="none",
            requested="deep",
            cutoff="2025-12-19",
            warnings=["<missing>"],
        )
    )
    assert "&lt;missing&gt;" in html and "Discount" not in html


def test_report_canonical_order_on_cache_hit(tmp_path):
    from valuation.evaluate import publish

    row = dict(
        status="withheld",
        symbol="MSFT",
        achieved="none",
        requested="deep",
        cutoff="2025-12-19",
        warnings=["missing"],
    )

    def files(r):
        path = publish(tmp_path, r)
        return path.read_bytes(), path.with_suffix(".html").read_bytes()

    assert files(dict(row)) == files(dict(sorted(row.items())))
