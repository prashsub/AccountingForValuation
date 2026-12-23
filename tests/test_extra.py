import pytest

from valuation.edgar import duration
from valuation.interim import trailing_common
from valuation.model import project
from valuation.returns import implied_return
from valuation.sec import annual, reconcile


def test_return():
    flows = [(12, 4), (13, 5)]
    for g in [0.03, 0, -0.05]:
        p = project(80, flows, 0.11, g)
        assert implied_return(80, flows, p.value, g) == pytest.approx(0.11, abs=1e-10)
    with pytest.raises(ValueError, match="multiple"):
        implied_return(200, [(1, 130), (-2, 0)], 100, 0)
    with pytest.raises(ValueError, match="no feasible"):
        implied_return(80, flows, p.value, g, (0.2, 0.3))


def test_quarter():
    def fact(start, end, val):
        return dict(
            field="income", unit="USD", start=start, end=end, val=val, duration=duration(start, end)
        )

    last = dict(
        acc="a", end="2024-12-31", provenance={"income": fact("2024-01-01", "2024-12-31", 80)}
    )
    doc = dict(
        metadata=dict(acc="q", end="2025-06-30", url=""),
        cik="1",
        scope="issuer-wide",
        facts=[
            fact("2025-01-01", "2025-06-30", 50),
            fact("2024-01-01", "2024-06-30", 40),
            fact("2025-04-01", "2025-06-30", 25),
        ],
    )
    assert trailing_common(last, doc)["income"] == 90
    doc["facts"].pop(0)
    with pytest.raises(ValueError):
        trailing_common(last, doc)


def test_conflict():
    doc = dict(
        metadata=dict(end="2024-12-31"),
        retrieved="",
        sources={},
        mapping="",
        scope="",
        taxonomy="",
        facts=[dict(field="book", end="2024-12-31", duration="instant", val=x) for x in (1, 2)],
    )
    with pytest.raises(ValueError, match="conflicting"):
        annual(doc, {})
    base = dict(book=100, liabilities=100, assets=200, shares=10, income=10)
    for bad in [dict(shares=0), dict(preferred=5), dict(total_equity=150), dict(assets=205)]:
        with pytest.raises(ValueError):
            reconcile(base | bad, 1)
