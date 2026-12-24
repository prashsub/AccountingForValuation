"""Invented annual disclosures, in millions. Kept separate from the reader."""


def panel(symbols):
    feed = dict(schema="annual-feed-1", synthetic=True, filings=[], quotes=[], decisions=[])
    for i, symbol in enumerate(symbols, 1):
        issuer = f"fixture-{i}"
        facts = []

        def add(tag, value, kind="instant", unit="USD"):
            facts.append(
                dict(
                    tag=tag,
                    value=value,
                    unit=unit,
                    scale=0 if unit == "ratio" else 6,
                    start="2025-01-01" if kind == "flow" else None,
                    end="2024-12-31" if kind == "opening" else "2025-12-31",
                    scope="consolidated",
                    context=kind,
                    dimensions={},
                    taxonomy="us-gaap",
                )
            )

        for k, v in dict(
            Assets=200,
            Liabilities=100,
            StockholdersEquity=100,
            StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest=100,
            minority=0,
            PreferredStockValue=0,
            CashAndCashEquivalentsAtCarryingValue=25,
            ShortTermInvestments=5,
            LongTermDebtCurrent=10,
            LongTermDebtNoncurrent=40,
            DividendsPayableCurrent=0,
        ).items():
            add(k, v)
        add("StockholdersEquity", 90, "opening")
        add("CommonStockSharesOutstanding", 9, "opening", "shares")
        add("CommonStockSharesOutstanding", 10, unit="shares")
        add("split", 1, "flow", "ratio")
        for k, v in dict(
            issued_shares=2,
            repurchased_shares=1,
            WeightedAverageNumberOfSharesOutstandingBasic=10,
            WeightedAverageNumberOfDilutedSharesOutstanding=11,
        ).items():
            add(k, v, "flow", "shares")
        for k, v in dict(
            OperatingIncomeLoss=32,
            FinanceLeaseInterestExpense=0,
            NetIncomeLoss=20,
            NetIncomeLossAvailableToCommonStockholdersBasic=20,
            IncomeTaxExpenseBenefit=7,
            pretax=27,
            oci=1,
            issues=5,
            dividends=10,
            buybacks=6,
            direct=0,
        ).items():
            add(k, v, "flow")
        feed["filings"].append(
            dict(
                symbol=symbol,
                issuer=issuer,
                claim="common",
                kind="operating",
                form="10-K",
                accession=f"{i:010d}-26-000001",
                start="2025-01-01",
                end="2025-12-31",
                filed="2026-02-02",
                accepted="2026-02-02T20:00:00Z",
                observed="2026-02-05T20:00:00Z",
                facts=facts,
            )
        )
        feed["quotes"].append(
            dict(
                security=symbol,
                issuer=issuer,
                claim="common",
                basis="raw",
                currency="USD",
                date="2026-02-03",
                close=20 + i,
                provider="Synthetic",
                observed="2026-02-05T21:00:00Z",
            )
        )
    return feed


def example(root):
    from copy import deepcopy

    from .batch import refresh
    from .watch_report import publish

    names = ["ALTO", "BRIO", "DUNE", "ECHO", "FERN", "GROVE"]
    feed = panel(names)
    symbols = ",".join(names)
    feed["filings"][3]["claim"] = None
    feed["filings"][5]["end"] = "2024-12-31"
    refresh(symbols, "2026-02-03", feed, root)
    change = deepcopy(feed["filings"][0])
    change.update(
        form="10-K/A",
        accession="0000000001-26-000002",
        filed="2026-02-03",
        accepted="2026-02-03T21:00:00Z",
    )
    next(f for f in change["facts"] if f["tag"] == "OperatingIncomeLoss")["value"] += 4
    feed["filings"].append(change)
    feed["filings"][4]["error"] = True
    for q in feed["quotes"]:
        q["date"] = "2026-02-04"
    feed["quotes"][0]["close"] += 2
    feed["quotes"][1]["close"] -= 3
    feed["quotes"].pop(2)
    publish(root, refresh(symbols, "2026-02-04", feed, root))
