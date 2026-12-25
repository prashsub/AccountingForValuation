"""As-of company facts backed by the annual ledger and original interim primary."""

import json
from datetime import timedelta
from decimal import Decimal
from pathlib import Path

from .annual_notes import SHARES, USD, X, measure
from .annual_screen import read
from .assessment import load
from .bundles import check
from .decisions import day
from .edgar import duration
from .inline_inventory import member
from .observations import instant
from .operating_history import FLOW, PRETAX, STOCK
from .transfer_annual import balances

BALANCES = {k: STOCK[k] for k in ("book", "assets", "liabilities", "shares")} | dict(
    total="StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest",
    minority="MinorityInterest",
    issued="CommonStockSharesIssued",
    treasury_shares="TreasuryStockCommonShares",
    preferred="PreferredStockValue",
    common="CommonStockValue",
    capital=("AdditionalPaidInCapital", "AdditionalPaidInCapitalCommonStock"),
    retained="RetainedEarningsAccumulatedDeficit",
    oci="AccumulatedOtherComprehensiveIncomeLossNetOfTax",
    treasury="TreasuryStockValue",
    payable="DividendsPayableCurrent",
)
FLOWS = {
    k: FLOW[k]
    for k in ("sales", "operating", "tax", "income", "cash_flow", "cash_capex", "purchases")
} | dict(
    profit="ProfitLoss",
    outside="NetIncomeLossAttributableToNoncontrollingInterest",
    pretax=PRETAX[1],
    basic="WeightedAverageNumberOfSharesOutstandingBasic",
    diluted="WeightedAverageNumberOfDilutedSharesOutstanding",
    eps="EarningsPerShareBasic",
    diluted_eps="EarningsPerShareDiluted",
    allocated="NetIncomeLossAvailableToCommonStockholdersBasic",
    declared=("DividendsCommonStock", "DividendsCommonStockCash", "Dividends"),
    paid=("PaymentsOfDividends", FLOW["paid"], "PaymentsOfOrdinaryDividends"),
    comprehensive="ComprehensiveIncomeNetOfTax",
    credit="StockIssuedDuringPeriodValueShareBasedCompensation",
    count="TreasuryStockSharesAcquired",
    retired="TreasuryStockValueAcquiredCostMethod",
)
COUNTS = {"shares", "issued", "treasury_shares", "count", "basic", "diluted"}


def reconcile(values, *, disabled=False):
    v = dict(values)
    if "total" in v or "book" in v:
        _, b = balances(
            v["assets"], v["liabilities"], v.get("book"), v.get("total"), v.get("minority")
        )
        if b is not None:
            v["parent"] = b
    from .interventions import signed_parent

    result = signed_parent(v, disabled=disabled)
    if result["after"] is not None:
        v["income"] = result["after"]
    if "allocated" in v and "income" in v:
        v["participation"] = v["income"] - v["allocated"]
    if "issued" in v and "treasury_shares" in v:
        v["issued_less_treasury"] = v["issued"] - v["treasury_shares"]
    return v


def inputs(cfg, d):
    i = d["issuer"]
    src = cfg["issuers"][i]
    receipt = src["facts_receipt"]
    root = Path(cfg["capture"])
    check(
        src["metrics_allowed"] is True
        and receipt["url"] == f"https://data.sec.gov/api/xbrl/companyfacts/CIK{i}.json"
        and receipt["sha256"] == src["hashes"][0],
        "revalidate facts",
    )
    raw = member(root, receipt)
    q = d["selection"]["interim"]
    check(
        instant(receipt["observed"]) >= instant((q or d["selection"]["annual"])["accepted"]),
        "facts predate filing",
    )
    if not q:
        return raw, None, None
    acc = q["acc"]
    uid = src["quarters"].get(acc)
    check(uid, "missing current primary inventory")
    staged = load(root, "quarters", uid)
    item = staged["receipt"]
    cols = read(src["submissions"])["filings"]["recent"]
    filename = cols["primaryDocument"][cols["accessionNumber"].index(acc)]
    proof = item["receipt"]
    check(
        staged["reader"] == "edgartools-6.7.0"
        and item["accession"] == acc
        and item["submissions"] == src["hashes"][1]
        and proof["url"]
        == f"https://www.sec.gov/Archives/edgar/data/{int(i)}/{acc.replace('-', '')}/{filename}"
        and instant(proof["observed"]) >= instant(q["accepted"]),
        "interim receipt",
    )
    member(root, proof)
    return raw, staged, uid


def primary_cells(staged, issuer):
    inv = staged["inventory"]
    out = {}
    for row in inv["rows"]:
        ctx = inv["contexts"][row["context"]]
        if ctx["scope"] != "undimensioned" or int(ctx["entity"]) != int(issuer) or row["reason"]:
            continue
        check(
            row["accession"] == staged["receipt"]["accession"]
            and row["sha256"] == staged["receipt"]["receipt"]["sha256"],
            "inventory receipt",
        )
        ns, _, tag = row["concept"].partition("}")
        if not ns.startswith(("{http://fasb.org/us-gaap/", "{https://fasb.org/us-gaap/")):
            continue
        unit = inv["units"][row["unit"]]
        label = (
            "shares"
            if unit == [[X + "unit", SHARES]]
            else "USD"
            if unit == [[X + "unit", USD]]
            else "USD/shares"
            if unit == measure("EarningsPerShareBasic")
            else None
        )
        key = tag, label, ctx["start"], ctx["end"] or ctx["instant"]
        out.setdefault(key, []).append(row)
    return out


def period(g, doc, start, slot, *, primary=None, comparative=None):
    end = doc["end"]
    check(
        duration(start, end) in (("annual",) if doc["form"] == "10-K" else ("quarter", "ytd")),
        "unsupported fiscal span",
    )
    obs, conflicts = {}, []
    for role, tags in (BALANCES | FLOWS).items():
        unit = "shares" if role in COUNTS else "USD/shares" if role.endswith("eps") else "USD"
        since = None if role in BALANCES else start
        found = []
        for tag in tags if isinstance(tags, tuple) else [tags]:
            rows = g.get(tag, {}).get("units", {}).get(unit, [])
            for filing in [doc] + ([comparative] if comparative else []):
                for n, x in enumerate(rows):
                    if (x["accn"], x["form"], x["filed"], x.get("start"), x["end"]) != (
                        filing["acc"],
                        filing["form"],
                        filing["filed"],
                        since,
                        end,
                    ):
                        continue
                    item = dict(
                        concept=tag,
                        start=since,
                        end=end,
                        unit=unit,
                        value=x["val"],
                        role=role,
                        slot=slot,
                        locator=f"companyfacts/{tag}/{unit}/{n}",
                    )
                    if primary is not None and (not comparative or filing == comparative):
                        refs = primary.get((tag, unit, since, end), [])
                        if not refs or {Decimal(f["value"]) for f in refs} != {
                            Decimal(str(x["val"]))
                        }:
                            conflicts.append(role)
                            continue
                        ref = refs[0]
                        item.update(
                            context=ref["context"],
                            scale=ref["scale"],
                            decimals=ref["decimals"],
                            inline=ref["locator"],
                            sha256=ref["sha256"],
                        )
                    found.append([filing, item])
        if len({x["value"] for _, x in found}) > 1:
            conflicts.append(role)
        if found and role not in conflicts:
            obs[role] = found[0]
    if {"profit", "outside"} <= obs.keys() and obs["profit"][0]["acc"] != obs["outside"][0]["acc"]:
        conflicts.append("outside")
        del obs["outside"]
    return dict(
        source=doc,
        start=start,
        span=duration(start, end),
        facts=obs,
        conflicts=sorted(set(conflicts)),
    )


def recover(cfg, d, r):
    raw, staged, uid = inputs(cfg, d)
    export = json.loads(raw)
    check(int(export["cik"]) == int(d["issuer"]), "wrong issuer")
    g = export["facts"]["us-gaap"]
    s = d["selection"]
    y, q, like = s["annual"], s["interim"], s["like"]
    years = s["years"]
    check(len(years) == 4, "three annual periods required")

    def after(doc):
        return (day(doc["end"]) + timedelta(days=1)).isoformat()

    periods = {
        k: period(g, doc, after(prev), k)
        for k, prev, doc in zip(
            ("oldest", "previous", "annual"), years[:-1], years[1:], strict=True
        )
    }
    from .interventions import signed_parent

    if q:
        cells = primary_cells(staged, d["issuer"])
        periods["current"] = period(g, q, after(y), "current", primary=cells)
        periods["prior"] = period(g, like, after(years[-2]), "prior", primary=cells, comparative=q)
    off = "exclude-signed" in d["actions"]["applied"]
    for p in periods.values():
        reported = {role: x[1]["value"] for role, x in p["facts"].items()}
        p["outside_check"] = signed_parent(reported, disabled=off)
        p["values"] = reconcile(reported, disabled=off)
    a = periods["annual"]["values"]
    check(
        y["end"] == r["annual"]["end"]
        and (off and "income" not in a or a.get("income") == r["annual"]["income"])
        and a["assets"] == r["annual"]["assets"]
        and a["liabilities"] == r["annual"]["liabilities"]
        and (r["annual"]["book"] is None or a.get("parent") == r["annual"]["book"]),
        "annual tie",
    )
    result = assemble(
        periods, quarter_inventory=uid, receipt=cfg["issuers"][d["issuer"]]["facts_receipt"]
    )
    t = result["trailing"]
    r["recovery"] = result
    r["trailing"] = t
    for p in periods.values():
        r["observations"].extend(p["facts"].values())


def assemble(periods, **references):
    """Calculate the same fiscal bridge from either verified input path."""
    a = periods["annual"]["values"]
    y = periods["annual"]["source"]
    q = periods.get("current", {}).get("source")
    v = {k: p["values"] for k, p in periods.items()}
    t = {}
    for k in set(FLOWS) - {"basic", "diluted", "eps", "diluted_eps"}:
        if k in a and (not q or k in v["current"] and k in v["prior"]):
            t[k] = a[k] if not q else a[k] + v["current"][k] - v["prior"][k]
    last = v["current"] if q else a
    result = dict(
        periods=periods,
        trailing=t,
        balance_date=(q or y)["end"],
        **references,
        missing=sorted(
            {
                "income",
                "operating",
                "pretax",
                "sales",
                "cash_flow",
                "cash_capex",
                "declared",
                "paid",
                "credit",
                "count",
                "retired",
                "comprehensive",
            }
            - set(t)
        ),
        conflicts={k: p["conflicts"] for k, p in periods.items() if p["conflicts"]},
    )
    if "parent" in last:
        result["parent"] = last["parent"]
    result.update(movements=movements(result), gaps=diagnose(result))
    return result


def diagnose(a):
    """Separate missing observations, reconciliation exceptions and unsupported economics."""
    slots = a["periods"]
    live = slots.get("current", slots["annual"])["values"]
    gaps = []

    def gap(kind, action):
        gaps.append(dict(kind=kind, action=action))

    if a["conflicts"]:
        gap("conflict", "Review competing or unmatched primary contexts: " + str(a["conflicts"]))
    if a["missing"]:
        gap("mapping", "Verify treatments or map missing flow roles: " + ", ".join(a["missing"]))
    if live.get("participation"):
        gap("claim", "Reconcile participating award rights to both common earnings and book.")
    if "parent" not in live:
        gap("claim", "Obtain parent equity or disclosed minority interests.")
    if live.get("minority") or live.get("outside"):
        gap("judgment", "Separate outside equity and earnings from operating income and tax.")
    if live.get("shares") is None and "issued_less_treasury" not in live:
        gap(
            "claim",
            "Verify outstanding shares. Issued shares alone cannot establish the denominator.",
        )
    if (
        "issued_less_treasury" in live
        and "shares" in live
        and live["shares"] != live["issued_less_treasury"]
    ):
        gap(
            "conflict",
            "Reconcile the exact issued less treasury count to rounded outstanding shares.",
        )
    if "allocated" not in live:
        gap(
            "claim",
            "Check EPS and the component reconciliation before using parent as a common proxy.",
        )
    if "current" not in slots:
        gap("timing", "Use the latest annual balance. No later eligible interim in submissions.")
    return gaps


def movements(a):
    periods = a["periods"]
    results = {}
    for prev, key in (("previous", "annual"), ("previous", "prior"), ("annual", "current")):
        if key not in periods:
            continue
        o, v = (periods[k]["values"] for k in (prev, key))
        row = {}
        if "parent" in o and "parent" in v:
            row["book_change"] = v["parent"] - o["parent"]
            if "comprehensive" in v:
                row["direct_change"] = row["book_change"] - v["comprehensive"]
                if all(k in v for k in ("credit", "retired", "declared")):
                    row["unallocated"] = (
                        row["direct_change"] - v["credit"] + v["retired"] + v["declared"]
                    )
        if "shares" in v and "shares" in o:
            row["share_change"] = v["shares"] - o["shares"]
            if "count" in v:
                row["net_deliveries"] = row["share_change"] + v["count"]
        if "declared" in v and "paid" in v:
            row["declared_less_paid"] = v["declared"] - v["paid"]
        if "retired" in v and "purchases" in v:
            row["debit_less_cash"] = v["retired"] - v["purchases"]
        results[key] = row
    return results
