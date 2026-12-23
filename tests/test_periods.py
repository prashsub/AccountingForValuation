from datetime import date

import pytest

from valuation.edgar import available, extract, filings
from valuation.interim import trailing_common
from valuation.sec import annual
from valuation.sessions import last_session


@pytest.mark.parametrize(
    "filed,utc,first",
    [
        ("2026-10-07", "2026-10-07T01:13:15Z", "2026-10-08"),
        ("2026-10-28", "2026-10-28T20:07:39Z", "2026-10-29"),
        ("2026-12-16", "2026-12-16T21:38:13Z", "2026-12-17"),
        ("2026-12-24", None, "2026-12-28"),
    ],
)
def test_disclosure(filed, utc, first):
    d = available(filed, utc)
    assert filed < d <= first and last_session(date.fromisoformat(first)).isoformat() == first
    if utc:
        from valuation.edgar import eastern

        assert (
            eastern(utc)[11:19]
            == {"2026-10-07": "21:13:15", "2026-10-28": "16:07:39", "2026-12-16": "16:38:13"}[filed]
        )


def test_native_units():
    acc = "0000000001-26-000001"
    sub = dict(
        cik=1,
        filings=dict(
            recent=dict(
                accessionNumber=[acc],
                form=["10-K"],
                filingDate=["2026-02-05"],
                reportDate=["2025-12-31"],
            )
        ),
    )
    meta = filings(sub, "1")
    tags = {}
    for tag, unit, val in [
        ("WeightedAverageNumberOfDilutedSharesOutstanding", "shares", 200),
        ("EarningsPerShareDiluted", "USD/shares", 0.5),
        ("RevenueFromContractWithCustomerExcludingAssessedTax", "USD", 560),
        ("NetIncomeLoss", "USD", 100),
    ]:
        tags[tag] = dict(
            units={
                unit: [
                    dict(
                        start="2025-01-01",
                        end="2025-12-31",
                        accn=acc,
                        form="10-K",
                        filed="2026-02-05",
                        val=val,
                    )
                ]
            }
        )
    data = extract(dict(cik=1, facts={"us-gaap": tags}), meta, "1")
    a = annual(
        dict(
            metadata=meta[acc],
            facts=data[acc],
            retrieved="",
            sources={},
            mapping="",
            scope="issuer-wide",
            taxonomy="us-gaap",
        ),
        {"net_is_common": True},
    )
    assert (a["diluted"], a["eps"], a["revenue"]) == (200, 0.5, 560)
    assert a["income"] == 100


def test_first_quarter_12_weeks():
    def f(start, end, val):
        return dict(start=start, end=end, field="net", unit="USD", val=val, duration="quarter")

    fy = dict(acc="fy", end="2025-08-31", provenance={"income": f("2024-09-02", "2025-08-31", 50)})
    q = dict(
        cik="123",
        scope="issuer-wide",
        metadata=dict(acc="q", url="", end="2025-11-23"),
        facts=[f("2025-09-01", "2025-11-23", 13), f("2024-09-02", "2024-11-24", 11)],
    )
    assert trailing_common(fy, q)["income"] == 52
