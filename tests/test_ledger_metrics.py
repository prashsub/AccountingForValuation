import pytest

from valuation.ledger_metrics import project
from valuation.metric_view import comparison


def test_absent_claim_is_a_gap_without_a_dimensional_key():
    gap = {"reason": "alias", "next": "Verify listing"}
    item = dict(input="DEMO", cutoff="2025-12-19", issues=[gap])
    result = project(None, item)
    assert result["issues"] == [gap] and not result["measures"]
    assert not result["facts"] and not result["sources"]


def test_partial_snapshot_keeps_missing_metrics_and_no_scenario(monkeypatch):
    from valuation import ledger_metrics

    reason = {"reason": "judgment"}
    data = dict(
        symbol="DEMO",
        cutoff="2025-12-19",
        issues=[reason],
        financial="partial",
        status="partial",
        statements=dict(
            identity=dict(issuer="issuer", security="claim"),
            status="partial",
            accounts=dict(periods={}),
            mapping_ids={},
            decisions=[],
        ),
    )
    monkeypatch.setattr(ledger_metrics, "view", lambda *_: data)
    result = project(None, {})
    rows = list(result["measures"].values())
    assert {r["metric"] for r in rows} == {"income", "book", "trailing", "owner", "price"}
    assert all(r["value"] is None and r["reason"] == [reason] for r in rows)
    assert not comparison(rows, "anchor")
    with pytest.raises(ValueError, match="duplicate"):
        comparison(rows + rows, "income")


def test_trailing_evidence_is_grouped_by_period_not_summed_by_locator(monkeypatch):
    from valuation import ledger_metrics
    from valuation.metric_view import trace

    roles = ("annual", "current", "prior")
    data = dict(
        symbol="DEMO",
        cutoff="2025-12-19",
        issues=[],
        financial="verified",
        status="reconciled",
        statements=dict(
            identity=dict(issuer="issuer", security="claim"),
            status="reconciled",
            accounts=dict(periods={}, trailing={"income": 0}),
            mapping_ids={k: k for k in roles},
            decisions=[],
        ),
    )
    monkeypatch.setattr(ledger_metrics, "view", lambda *_: data)

    def lineage(*args):
        for role in roles:
            for locator in ("first", "second"):
                yield dict(
                    period=role,
                    coefficient=-1 if role == "prior" else 1,
                    row={"key": role + locator},
                    source={},
                    context={},
                    unit=[],
                )

    monkeypatch.setattr(ledger_metrics, "trace", lineage)
    result = project(None, {})
    (key,) = result["contributions"]
    measure = trace(result, key)
    assert measure["measure"]["state"] == "available" and measure["measure"]["value"] == 0
    assert len(measure["observations"]) == 6
    groups = result["contributions"][key]
    assert [groups[k]["coefficient"] for k in roles] == [1, 1, -1]
    assert all(len(g["alternatives"]) == 2 for g in groups.values())
