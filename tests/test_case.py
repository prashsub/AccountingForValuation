"""Tiny original 52-week operating company. Amounts in millions."""

import pytest

from valuation import case
from valuation.edgar import link


def sample():
    start, end, filed, cutoff = "2024-12-30", "2025-12-28", "2026-02-02", "2026-02-03"
    acc = "0000000123-26-000001"
    cik = "0000000123"
    accepted = filed + "T20:00:00Z"
    sub = dict(
        cik=cik,
        tickers=["DEMO"],
        filings={
            "recent": dict(
                accessionNumber=[acc],
                form=["10-K"],
                reportDate=[end],
                filingDate=[filed],
                acceptanceDateTime=[accepted],
                primaryDocument=["demo.htm"],
            )
        },
    )
    gaap = {}
    raw = dict(cik=123, facts={"us-gaap": gaap})
    ref = dict(
        cik=cik,
        security="DEMO",
        form="10-K",
        acc=acc,
        index=link(cik, acc),
        source=link(cik, acc).rsplit("/", 1)[0] + "/demo.htm",
        start=start,
        end=end,
        filed=filed,
        accepted=accepted,
        scope="consolidated",
        claim="common",
        currency="USD",
        unit=1000000,
        share_scale="millions",
        assets=200,
        liabilities=100,
        book=100,
        shares=10,
        opening=90,
        opening_shares=9,
        released=2,
        retired=1,
        net=20,
        basic=10,
        diluted=10,
        basic_eps=2,
        eps=2,
        revenue=400,
        movements=dict(oci=1, dividends=-11),
        locator="face statements",
        retrieved="2026-02-05",
    )
    instant = dict(
        Assets=200,
        Liabilities=100,
        StockholdersEquity=100,
        PreferredStockValue=0,
        CommonStockSharesOutstanding=10,
        CashAndCashEquivalentsAtCarryingValue=25,
        ShortTermInvestments=5,
        LongTermDebtCurrent=10,
        LongTermDebtNoncurrent=40,
    )
    flows = dict(
        RevenueFromContractWithCustomerExcludingAssessedTax=400,
        NetIncomeLoss=20,
        ComprehensiveIncomeNetOfTax=21,
        WeightedAverageNumberOfSharesOutstandingBasic=10,
        WeightedAverageNumberOfDilutedSharesOutstanding=10,
        EarningsPerShareBasic=2,
        EarningsPerShareDiluted=2,
        OperatingIncomeLoss=32,
        FinanceLeaseInterestExpense=2,
    )
    for key, value in (instant | flows).items():
        unit = (
            "USD/shares" if key.startswith("Earnings") else "shares" if "Shares" in key else "USD"
        )
        fact = dict(
            val=value if unit == "USD/shares" else value * 1000000,
            accn=acc,
            filed=filed,
            form="10-K",
            end=end,
        )
        if key in flows:
            fact["start"] = start
        gaap[key] = dict(units={unit: [fact]})
    cfg = dict(
        statement=ref,
        cutoff=cutoff,
        assembled="2026-02-05T21:00:00Z",
        review="single common",
        mapping_source="face and notes",
        controls=dict(cash=25, investments=5, current=10, debt=40, operating=32, lease=2),
        payable=0,
        distribution_source="paid before close",
        quote=dict(
            date=cutoff,
            provider="Example",
            basis="raw",
            currency="USD",
            security="DEMO",
            close=30,
            url="example",
        ),
        tax=0.25,
        rate=0.1,
    )
    return raw, sub, cfg


def test_freeze_annual_case(tmp_path):
    raw, sub, cfg = sample()
    frozen = case.select_inputs(raw, sub, cfg)
    result = case.assess(frozen)
    assert result["economics"]["capital"] == 120
    assert result["methods"]["fcff"]["value"] == pytest.approx(225)
    assert result["methods"]["residual"]["common"] == pytest.approx(205)
    assert result["value"] == pytest.approx((225 * 1.1 ** (37 / 365) - 20) / 10)
    assert result["implied_nopat"] == pytest.approx(320 * 0.1 / 1.1 ** (37 / 365))
    assert result["grid"][0]["value"] > result["value"] > result["grid"][-1]["value"]
    path = case.save(tmp_path, result)
    assert case.replay(path) == result
    path.write_text(path.read_text().replace('"close": 30.0', '"close": 31.0'))
    with pytest.raises(ValueError):
        case.replay(path)


@pytest.mark.parametrize(
    "problem",
    ["late", "claim", "roll", "share", "currency", "mapping", "conflict", "price", "missing"],
)
def test_case_abstains(problem):
    raw, sub, cfg = sample()
    s = cfg["statement"]
    rows = raw["facts"]["us-gaap"]["OperatingIncomeLoss"]["units"]["USD"]
    if problem == "late":
        cfg["cutoff"] = cfg["quote"]["date"] = s["filed"]
    if problem == "claim":
        s["claim"] = None
    if problem == "roll":
        s["opening"] += 0.000001
    if problem == "share":
        s["retired"] += 0.000001
    if problem == "currency":
        cfg["quote"]["currency"] = "CAD"
    if problem == "mapping":
        cfg["controls"]["debt"] += 1
    if problem == "conflict":
        rows.append(dict(rows[0], val=1))
    if problem == "price":
        cfg["quote"]["date"] = "2026-02-04"
    if problem == "missing":
        rows.clear()
    with pytest.raises(ValueError):
        case.assess(case.select_inputs(raw, sub, cfg))
