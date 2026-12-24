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
        lease_allocation=dict(
            accession=acc,
            outside=2,
            inside=0,
            evidence="Synthetic note A assigns all lease interest to financing",
        ),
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


def next_sample():
    raw, sub, cfg = sample()
    s = cfg["statement"]
    acc = "0000000123-26-000002"
    start, end, filed = "2025-12-29", "2026-03-29", "2026-04-15"
    s.update(
        acc=acc,
        form="10-Q",
        accepted=filed + "T20:00:00Z",
        filed=filed,
        start=start,
        end=end,
        index=link(s["cik"], acc),
        source=link(s["cik"], acc).rsplit("/", 1)[0] + "/q.htm",
        prior_start="2024-12-30",
        prior_end="2025-03-30",
        opening_shares=10,
        released=1,
        opening=100,
        movements=dict(oci=1, dividends=-21),
        ordinary_dps=1,
        retrieved="2026-04-18",
    )
    cfg.update(
        cutoff="2026-04-16",
        assembled="2026-04-18T18:00:00Z",
        payable=10,
        paid="2026-04-06",
        exclusion=2,
        evidence=s["source"] + " expense recovery",
        rationale="test gross exclusion",
        rate=0.11,
    )
    cfg["quote"].update(date=cfg["cutoff"], close=35)
    cfg["controls"].pop("lease")
    cfg.pop("lease_allocation")
    cfg["controls"].update(operating=10, prior=8, payable=10)
    for key, value in dict(
        accessionNumber=acc,
        form="10-Q",
        reportDate=end,
        filingDate=filed,
        acceptanceDateTime=s["accepted"],
        primaryDocument="q.htm",
    ).items():
        sub["filings"]["recent"][key].append(value)
    g = raw["facts"]["us-gaap"]
    for tag, entry in g.items():
        if tag == "FinanceLeaseInterestExpense":
            continue
        rows = next(iter(entry["units"].values()))
        x = dict(rows[0], end=end, form="10-Q", filed=filed, accn=acc)
        if "start" in x:
            x["start"] = start
        if tag == "OperatingIncomeLoss":
            x["val"] = 10000000
            rows.append(dict(x, start=s["prior_start"], end=s["prior_end"], val=8000000))
        rows.append(x)
    f = dict(form="10-Q", filed=filed, accn=acc, end=end)
    g["DividendsPayableCurrent"] = dict(units={"USD": [dict(f, val=10000000)]})
    g["CommonStockDividendsPerShareDeclared"] = dict(
        units={"USD/shares": [dict(f, start=start, val=1)]}
    )
    return raw, sub, cfg


def test_frozen_pair_and_reversal(tmp_path):
    first = case.assess(case.select_inputs(*sample()))
    path = case.save(tmp_path, first)
    raw, sub, cfg = next_sample()
    second = case.assess(case.select_inputs(raw, sub, cfg, first))
    report = case.compare(first, second)
    assert report["quote_change"] == 5
    assert report["unexplained"] == pytest.approx(0, abs=1e-10)
    assert sum(report["ordered"].values()) == pytest.approx(second["value"] - first["value"])
    assert report["interaction"] == pytest.approx(
        report["change"] - sum(report["isolated"].values())
    )
    assert second["grid"][1]["nopat"] == pytest.approx((32 + 10 - 8 - 2 - 2) * 0.75)
    assert second["economics"]["debt"] == 60
    assert report["undone"] > report["restored"] == second["value"]
    assert case.replay(case.save(tmp_path, second)) == second
    assert case.replay(path) == first
    assert case.assess(case.select_inputs(raw, sub, sample()[2])) == first
    html = case.render(report)
    for item in (first, second):
        assert item["id"] in html and f"{item['value']:.6f}" in html
    for value in report["ordered"].values():
        assert f"{value:.6f}" in html
    with pytest.raises(ValueError):
        case.render(dict(report, change=0))


@pytest.mark.parametrize(
    "error", ["window", "opening", "settlement", "overlap", "early", "wrong_identity"]
)
def test_reject_unsafe_followup(error):
    first = case.assess(case.select_inputs(*sample()))
    raw, sub, cfg = next_sample()
    if error == "window":
        cfg["statement"]["prior_start"] = "2024-12-31"
    if error == "opening":
        cfg["statement"]["opening_shares"] = 12
    if error == "settlement":
        cfg["payable"] = 0
    if error == "overlap":
        cfg["paid"] = "2026-05-01"
    if error == "early":
        cfg["quote"]["date"] = "2026-04-14"
    if error == "wrong_identity":
        cfg["statement"]["security"] = "OTHER"
    with pytest.raises(ValueError):
        case.assess(case.select_inputs(raw, sub, cfg, first))


def test_exclusion_provenance_and_private_precision():
    from decimal import Inexact, localcontext

    first = case.assess(case.select_inputs(*sample()))
    raw, sub, cfg = next_sample()
    cfg["exclusion"] = 1.23
    frozen = case.select_inputs(raw, sub, cfg, first)
    expected = case.assess(frozen)
    with localcontext() as context:
        context.prec = 3
        context.traps[Inexact] = True
        assert case.assess(frozen) == expected
        case.compare(first, expected)
    cfg["evidence"] = ""
    with pytest.raises(ValueError, match="gross"):
        case.assess(case.select_inputs(raw, sub, cfg, first))
    with pytest.raises(ValueError):
        case.select_inputs(*sample()[:2], dict(sample()[2], exclusion=5))


@pytest.mark.parametrize(
    "opening,released,retired", [(9, -1, -2), (12, -1, 1), (8, 1, -1), (0, 11, 1)]
)
def test_gross_share_evidence_even_if_net_roll_ties(opening, released, retired):
    raw, sub, cfg = sample()
    assert opening + released - retired == 10
    cfg["statement"].update(opening_shares=opening, released=released, retired=retired)
    with pytest.raises(ValueError, match="share"):
        case.assess(case.select_inputs(raw, sub, cfg))


def test_weighted_inversion_despite_rounded_eps():
    raw, sub, cfg = sample()
    gaap = raw["facts"]["us-gaap"]
    gaap["WeightedAverageNumberOfSharesOutstandingBasic"]["units"]["shares"][0]["val"] = 12500000
    gaap["EarningsPerShareBasic"]["units"]["USD/shares"][0]["val"] = 1.6
    cfg["statement"].update(basic=12.5, basic_eps=1.6)
    with pytest.raises(ValueError, match="weighted"):
        case.assess(case.select_inputs(raw, sub, cfg))


def test_ending_shares_can_exceed_weighted_counts():
    raw, sub, cfg = sample()
    cfg["statement"].update(shares=12, released=3, retired=0)
    raw["facts"]["us-gaap"]["CommonStockSharesOutstanding"]["units"]["shares"][0]["val"] = 12000000
    result = case.assess(case.select_inputs(raw, sub, cfg))
    for key in ("residual", "fcff"):
        method = result["methods"][key]
        assert method["ending_per_share"] == pytest.approx(method["common"] / 12)
        assert method["diluted_per_share"] == pytest.approx(method["common"] / 10)
    assert result["value"] == pytest.approx((225 * 1.1 ** (37 / 365) - 20) / 12)


@pytest.mark.parametrize("outside", [0, 0.75, 2, None])
def test_lease_scenarios_and_reversible_comparison(tmp_path, outside):
    raw, sub, cfg = sample()
    if outside is None:
        cfg.pop("lease_allocation", None)
    else:
        cfg["lease_allocation"] = dict(
            accession=cfg["statement"]["acc"],
            outside=outside,
            inside=2 - outside,
            evidence="Illustrative note A",
        )
    first = case.assess(case.select_inputs(raw, sub, cfg))
    original = case.save(tmp_path, first)
    second = case.assess(case.select_inputs(*next_sample(), first))
    report = case.compare(first, second)
    html = case.render(report)
    for i, item in enumerate([first, second]):
        assert item["lease"]["total"] == 2 and item["lease"]["outside"] == outside
        assert item["lease"]["proxy"] == bool(i)
        assert case.replay(case.save(tmp_path, item)) == item
        low, high = [item["sensitivities"][k] for k in ("full", "none")]
        assert low["normalized_profit"] == 30 and high["normalized_profit"] == 32
        e = low["economics"]
        spread = 2 * 0.75 * (1 + e["rate"]) ** (e["days"] / 365) / (e["rate"] * 10)
        assert high["value"] - low["value"] == pytest.approx(spread, abs=1e-10)
        assert item["bounds"]["spread"] == pytest.approx(spread, abs=1e-10)
        assert all(f"{n:.6f}" in html for n in item["bounds"].values())
        for endpoint in (low, high):
            assert f"{endpoint['value']:.6f}" in html
            assert endpoint["grid"][1]["cash_value"] == pytest.approx(endpoint["value"], abs=1e-10)
        if outside is None:
            assert item["value"] is item["normalized_profit"] is None
            assert report["change"] is None and "unresolved" in html.lower()
        else:
            assert item["normalized_profit"] == 32 - outside
            assert item["value"] == pytest.approx(high["value"] - spread * outside / 2)
            assert report["restored"] == second["value"] < report["undone"]
    for key, delta in report["sensitivities"].items():
        a, b = [x["sensitivities"][key]["value"] for x in (first, second)]
        assert delta["undone"] > delta["restored"] == b
        assert sum(delta["ordered"].values()) == pytest.approx(b - a)
        assert abs(delta["unexplained"]) < 1e-10
        assert f"{delta['undone']:.6f}" in html
    assert case.replay(original) == first


@pytest.mark.parametrize(
    "change",
    [
        dict(outside=-1, inside=3),
        dict(outside=3, inside=-1),
        dict(outside=True),
        dict(inside=0.7),
        dict(evidence=" "),
        dict(accession="later"),
    ],
)
def test_unsupported_lease_allocation(change):
    raw, sub, cfg = sample()
    cfg["lease_allocation"] = (
        dict(accession=cfg["statement"]["acc"], outside=1, inside=1, evidence="note") | change
    )
    with pytest.raises(ValueError):
        case.assess(case.select_inputs(raw, sub, cfg))


def test_followup_cannot_rewrite_annual_lease_split():
    first = case.assess(case.select_inputs(*sample()))
    raw, sub, cfg = next_sample()
    cfg["lease_allocation"] = dict(outside=0, inside=2, evidence="unrelated")
    with pytest.raises(ValueError, match="lease"):
        case.assess(case.select_inputs(raw, sub, cfg, first))


def test_revert_and_restore_lease_allocation_on_both_dates(tmp_path):
    raw, sub, cfg = sample()

    def run_pair(outside):
        cfg["lease_allocation"] = dict(
            accession=cfg["statement"]["acc"],
            outside=outside,
            inside=2 - outside,
            evidence="Synthetic classification note",
        )
        a = case.assess(case.select_inputs(raw, sub, cfg))
        b = case.assess(case.select_inputs(*next_sample(), a))
        return [case.save(tmp_path, item) for item in (a, b)]

    partial = run_pair(0.5)
    undo = run_pair(0)
    assert run_pair(0.5) == partial
    for before, after in zip(partial, undo, strict=True):
        reviewed = case.replay(before)
        assert (
            case.replay(after)["value"]
            == reviewed["sensitivities"]["none"]["value"]
            > reviewed["value"]
        )
