"""Fact-based selection for the opt-in watchlist. No symbol-dependent mapping."""

from datetime import timedelta
from decimal import Decimal

from .case import require
from .claims import gather, reconcile_claim
from .decisions import day
from .edgar import TAGS, available, duration
from .history import digest, encode
from .observations import Observation, Provenance, exact_amounts, instant
from .selection import Request

MAP = TAGS | dict(
    OperatingIncomeLoss="operating",
    FinanceLeaseInterestExpense="lease",
    CashAndCashEquivalentsAtCarryingValue="cash",
    ShortTermInvestments="investments",
    LongTermDebtCurrent="current",
    LongTermDebtNoncurrent="debt",
    DividendsPayableCurrent="payable",
    IncomeTaxExpenseBenefit="tax",
    IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest="pretax",
    DividendsCommonStockCash="dividends",
    CommonStockDividendsDeclared="dividends",
)
M = Decimal(1000000)


def release(doc):
    return max(
        available(doc["filed"], doc["accepted"]),
        day(doc.get("available", doc["filed"])).isoformat(),
    )


def canonical(doc):
    return dict(doc, facts=sorted(doc["facts"], key=encode))


def evidence(doc):
    """A filing is independent of ticker assignment and local receipt."""
    return digest(
        {
            k: v
            for k, v in doc.items()
            if k not in {"symbol", "valid_from", "valid_until", "observed", "error"}
        }
    )


def choose(documents, cutoff):
    if any(d.get("error") for d in documents):
        raise ValueError("provider")
    eligible = [d for d in documents if d["form"] in ("10-K", "10-K/A") and release(d) <= cutoff]
    require(eligible, "unavailable")
    issuer = {
        d["issuer"]
        for d in eligible
        if d.get("valid_from", "") <= cutoff <= d.get("valid_until", "9999-12-31")
    }
    require(len(issuer) == 1, "claim")
    eligible = [
        canonical(d)
        for d in eligible
        if d["issuer"] in issuer
        and d.get("valid_from", "") <= cutoff <= d.get("valid_until", "9999-12-31")
    ]
    require(
        len(
            {
                (d.get("claim"), d.get("security_id"))
                for d in eligible
                if d["end"] == max(x["end"] for x in eligible)
            }
        )
        == 1,
        "claim",
    )
    rank = max((d["end"], release(d)) for d in eligible)
    winners = {digest(d): d for d in eligible if (d["end"], release(d)) == rank}
    require(len({evidence(d) for d in winners.values()}) == 1, "conflict")
    return max(winners.values(), key=lambda d: (instant(d["observed"]), digest(d)))


def observations(doc):
    src = Provenance(
        "annual-feed",
        doc["accession"],
        doc["filed"],
        doc["accepted"],
        release(doc),
        doc["observed"],
        "annual-1",
        digest(doc),
        1,
        doc.get("reference", "staged"),
        doc["form"],
    )
    for f in doc["facts"]:
        if f.get("taxonomy") != "us-gaap" or not f.get("context"):
            continue
        unit = f["unit"]
        tag = f["tag"]
        value = f.get("value")
        dims = f.get("dimensions")
        yield Observation(
            src,
            doc["issuer"],
            doc["claim"],
            "us-gaap",
            tag,
            MAP.get(tag, tag),
            unit,
            "USD" if unit == "USD" else None,
            f["scope"],
            f["end"],
            f.get("start"),
            f["context"],
            None if dims is None else tuple(dims.items()),
            Decimal(str(value)) if value is not None else None,
            f.get("scale", 0),
        )


def check(reasons):
    if reasons:
        for word, code in [
            ("ambiguous", "conflict"),
            ("unsupported", "context"),
            ("missing", "missing"),
        ]:
            if any(word in r for r in reasons):
                raise ValueError(code)
        raise ValueError("claim")


def admission(doc, cutoff=None):
    """New adapter controls supplement, never replace, the existing annual checks."""
    audit = doc.get("normalization")
    if audit is None:
        return
    from .annual_adapter import recheck

    require(isinstance(audit, dict) and audit.get("version") == "annual-inventory-1", "context")
    require(
        isinstance(audit.get("issues"), dict) and isinstance(audit.get("missing"), list), "context"
    )
    require(audit.get("review"), "claim")
    try:
        recheck(doc, doc["valid_from"] if cutoff is None else cutoff)
    except (ValueError, KeyError, TypeError, ArithmeticError, AttributeError, IndexError):
        # Older refusal-only records may lack the document. Never admit them.
        if "facts" in doc or not audit["issues"]:
            raise ValueError("context") from None
    require("common_income" not in audit["issues"], "claim")
    require("payable" not in audit["issues"], "financing")
    require(not audit["issues"], "conflict")
    require(not audit["missing"], "missing")


def normalize(doc, cutoff):
    admission(doc, cutoff)
    issuer, start, end = doc["issuer"], doc["start"], doc["end"]
    require(doc.get("claim") == "common" and issuer, "claim")
    require(doc.get("kind") == "operating", "unsupported")
    require(
        doc["accepted"]
        and doc["observed"]
        and instant(doc["observed"]) >= instant(doc["accepted"]),
        "context",
    )
    require(duration(start, end) == "annual" and end <= doc["filed"], "context")
    require(not doc.get("inapplicable"), "inapplicable")
    rows = tuple(observations(doc))
    claim = reconcile_claim(rows, issuer, start, end, cutoff)
    check(claim.reasons)
    fields = {
        k: Request(issuer, "common", k, end)
        for k in ("cash", "investments", "current", "debt", "payable")
    }
    for k in (
        "income",
        "net",
        "tax",
        "pretax",
        "operating",
        "lease",
        "oci",
        "issues",
        "buybacks",
        "dividends",
        "direct",
    ):
        fields[k] = Request(issuer, "common", k, end, start)
    fields["opening"] = Request(
        issuer, "common", "book", (day(start) - timedelta(days=1)).isoformat()
    )
    selected, reasons, v = gather(rows, fields, cutoff)
    check(reasons)
    v.update({k: sel.fact.value for k, sel in claim.selections})
    with exact_amounts():
        require(v["minority"] == v["preferred"] == 0 and v["income"] == v["net"], "claim")
        require(
            min(v["issues"], v["dividends"], v["buybacks"]) >= 0
            and v["pretax"] - v["tax"] == v["net"]
            and v["opening"]
            + v["income"]
            + v["oci"]
            + v["issues"]
            - v["dividends"]
            - v["buybacks"]
            + v["direct"]
            == claim.common,
            "equity",
        )
        require(
            min(v["cash"], v["investments"], v["current"], v["debt"]) >= 0 and v["payable"] == 0,
            "financing",
        )
        cash = v["cash"] + v["investments"]
        debt = v["debt"] + v["current"]
        oa = v["assets"] - cash
        ol = v["liabilities"] - debt
        capital = oa - ol
        require(
            min(oa, ol) >= 0 and capital == claim.common + debt - cash and capital > 0, "financing"
        )
        outside = Decimal(0)
        if v["lease"] != 0:
            split, why, amounts = gather(
                rows,
                {
                    k: Request(issuer, "common", k, end, start)
                    for k in ("lease_inside", "lease_outside")
                },
                cutoff,
            )
            require(
                not why and min(amounts.values()) >= 0 and sum(amounts.values()) == v["lease"],
                "lease",
            )
            selected += split
            outside = amounts["lease_outside"]
        economics = {
            k: float(x / M)
            for k, x in dict(
                operating_assets=oa,
                operating_liabilities=ol,
                capital=capital,
                cash=cash,
                debt=debt,
                shares=claim.ending,
                basic=claim.basic,
                diluted=claim.diluted,
                profit=v["operating"] - outside,
            ).items()
        }
    return dict(
        split=str(v["split"].normalize()),
        economics=economics,
        references={k: sel.fact.id for k, sel in claim.selections + selected},
    )


def sec_directory(folder):
    """Read local SEC exports for triage. Company Facts omits dimensional proof."""
    from datetime import UTC, datetime

    from .edgar import filings
    from .review import parse

    result = dict(schema="annual-feed-1", synthetic=False, filings=[])
    sources = sorted(folder.glob("*-submissions.json"))
    require(sources, "supply feed.json or local SEC exports")
    for path in sources:
        sub = parse(path.read_text(encoding="utf-8-sig"))
        symbols = sub["tickers"]
        try:
            facts_path = path.with_name(path.name.removesuffix("-submissions.json") + "-facts.json")
            raw = parse(facts_path.read_text(encoding="utf-8-sig"))
            issuer = str(sub["cik"]).zfill(10)
            require(int(raw["cik"]) == int(issuer), "claim")
            # Bound by file receipt on this machine. Never infer observation from filing.
            received = datetime.fromtimestamp(
                max(path.stat().st_mtime, facts_path.stat().st_mtime), UTC
            ).isoformat()
            reports = {
                k: v for k, v in filings(sub, issuer).items() if v["form"] in ("10-K", "10-K/A")
            }
            by_acc = {k: [] for k in reports}
            for tag, values in raw["facts"]["us-gaap"].items():
                if tag not in MAP:
                    continue
                for unit, points in values["units"].items():
                    for point in points:
                        acc = point["accn"]
                        if acc not in reports:
                            continue
                        m = reports[acc]
                        require(
                            point["form"] == m["form"] and point["filed"] == m["filed"], "conflict"
                        )
                        by_acc[acc].append(
                            dict(
                                tag=tag,
                                unit=unit,
                                start=point.get("start"),
                                end=point["end"],
                                value=point["val"],
                                taxonomy="us-gaap",
                                scope="issuer-wide",
                                context=None,
                                dimensions=None,
                            )
                        )
            for acc, m in reports.items():
                starts = {
                    x["start"]
                    for x in by_acc[acc]
                    if x["end"] == m["end"] and duration(x["start"], m["end"]) == "annual"
                }
                for symbol in symbols:
                    result["filings"].append(
                        dict(
                            symbol=symbol,
                            issuer=issuer,
                            claim=None,
                            kind=None,
                            form=m["form"],
                            accession=acc,
                            reference=m["url"],
                            accepted=m["accepted"],
                            filed=m["filed"],
                            observed=received,
                            start=next(iter(starts)) if len(starts) == 1 else None,
                            end=m["end"],
                            facts=by_acc[acc],
                        )
                    )
        except (ValueError, TypeError, KeyError, OSError):
            result["filings"].extend(dict(symbol=name, error=True) for name in symbols)
    return result
