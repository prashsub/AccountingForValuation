"""One current earnings-power year. No price or five-year extrapolation in the estimate."""

import re
from datetime import timedelta
from pathlib import Path

from . import business
from . import operating_history as past
from .annual_adapter import CAPITAL, COMP, RETAINED
from .annual_checks import load_exports
from .annual_notes import primary_xml, text
from .annual_screen import annual
from .assessment import load, store
from .bundles import check
from .coverage import index, pinned
from .decisions import day
from .edgar import filings, trailing
from .inline_inventory import member
from .interim import seasonal
from .quarter_roles import BUY, NET, OCI, Quarter, bridge, columns, primary, reconciliation, unique
from .screen_context import dividend


def stage(cfg, p):
    """One-time offline preparation using the existing optional reader."""
    from .annual_screen import read
    from .quarter_roles import inventory

    check(read(cfg["annual"])["metrics_allowed"] is True, "metric rights")
    exports = load_exports([[Path(cfg[k]) for k in ("facts", "submissions")]])
    check(exports[p["issuer"]][2] == p["export_hashes"], "vintage")
    source = primary(Path(cfg["interim"]), p["issuer"], exports, p["quarter"], p["through"])
    return store(
        Path(cfg["quarter_store"]).parent,
        "quarters",
        dict(reader="edgartools-6.7.0", receipt=source[2], inventory=inventory(*source)),
    )


def quarterly(reader, start, end, opening, j, gaap, meta):
    def cell(tag, unit="USD", instant=False):
        return past.select_cell(
            gaap[tag]["units"][unit], dict(meta, end=end), None if instant else start
        )

    v = {k: cell(tag) for k, tag in past.FLOW.items()}
    v.update(
        pretax=cell(past.PRETAX[-1]),
        issues=cell("ProceedsFromIssuanceOfCommonStock"),
        oci=cell("OtherComprehensiveIncomeLossNetOfTaxPortionAttributableToParent"),
        note=cell("DividendsCommonStockCash"),
    )
    check(v["pretax"] - v["tax"] == v["income"], "quarter tax")
    flow = dict(start=start, end=end, val=v["income"])
    role = reader.earnings(flow, j, meta["end"])
    table = columns(unique(reader.tree, "cash dividends declared per common share"), meta["end"])
    starts = [i for i, r in enumerate(table) if text(r[0]) == "balance, beginning of period"]
    a, b, c = starts

    def movement(i, tag, axis, debit=False):
        return int(reader.read(table[i], j, tag, (start, end, None), axis, debit))

    check(
        movement(a + 1, "StockIssuedDuringPeriodValueNewIssues", CAPITAL) == v["issues"]
        and movement(a + 3, COMP, CAPITAL) == v["compensation"]
        and movement(b + 1, NET, RETAINED) == v["income"]
        and movement(c + 1, "OtherComprehensiveIncomeLossNetOfTaxPortionAttributableToParent", OCI)
        == v["oci"],
        "quarter statement roles",
    )
    v["buybacks"] = movement(a + 2, BUY, CAPITAL, True) + movement(b + 3, BUY, RETAINED, True)
    v["dividends"] = movement(b + 2, "DividendsCommonStockCash", RETAINED, True)
    v["direct"] = v["compensation"] - movement(a + 4, "StockholdersEquityOther", CAPITAL, True)
    end_book = cell("StockholdersEquity", instant=True)
    return dict(
        start=start, end=end, common=role, flows=v, book=end_book, roll=roll(opening, end_book, v)
    )


def roll(opening, closing, v):
    net = v["dividends"] + v["buybacks"] - v["issues"]
    check(opening + v["income"] + v["oci"] + v["direct"] - net == closing, "equity roll")
    return dict(
        opening=opening,
        closing=closing,
        net_distributions=net,
        investment=closing - opening,
        cash_distributions=v["paid"] + v["purchases"] - v["issues"],
        dividend_timing=v["paid"] - v["dividends"],
        repurchase_timing=v["purchases"] - v["buybacks"],
    )


def share_change(tree, start, end, flows):
    tables = [text(t) for t in tree.xpath('//*[local-name()="table"]')]
    (exact,) = [
        int(m[1].replace(",", ""))
        for s in tables
        if "average price paid per share" in s and (m := re.search(r" ([\d,]+) \1$", s))
    ]
    ((rounded, program),) = [
        (int(m[1]), int(m[2].replace(",", "")) * 10**6)
        for s in tables
        if "shares amount shares amount" in s
        and (m := re.search(r"first quarter (\d+) \$ ([\d,]+)", s))
    ]
    check(round(exact / 1e6) == rounded and flows["buybacks"] > program, "program scope")
    return dict(
        opening=start,
        closing=end,
        program_shares=exact,
        program_usd=program,
        nonprogram_debit=flows["buybacks"] - program,
        implied_net_issues=end - start + exact,
        rounding_each=500000,
        scope="Net issuance inferred from rounded outstanding counts and exact program shares. Gross vesting and tax shares unresolved.",
    )


def interim(cfg, p, r):
    h = r["history"]
    issuer = p["issuer"]
    at = r["cutoff"]
    exports = load_exports([[Path(cfg[k]) for k in ("facts", "submissions")]])
    facts, sub, hashes = exports[issuer]
    check(hashes == h["exports"], "exports")
    m = h["interim"]
    fiscal = h["forecast_from"]
    start = (day(fiscal) + timedelta(days=1)).isoformat()
    periods = [
        d
        for d in filings(sub, issuer).values()
        if d["form"].startswith("10-Q") and d["end"] >= start and d["available"] <= at
    ]
    check(periods == [m] and m["available"] <= at == p["distribution_scope"], "interim chronology")
    source = primary(Path(cfg["interim"]), issuer, exports, p["quarter"], at)
    check(Path(cfg["quarter_store"]).name == "quarters", "inventory directory")
    staged = load(Path(cfg["quarter_store"]).parent, "quarters", p["inventory_id"])
    q = Quarter(source, issuer, staged=staged)
    gaap = facts["facts"]["us-gaap"]
    end = m["end"]
    prior_end = day(end).replace(year=day(end).year - 1).isoformat()
    last = h["rows"][-1]
    s = r["statement"]["reported"]
    current = quarterly(q, start, end, s["book"], 3, gaap, m)
    prior = quarterly(q, last["start"], prior_end, s["opening"], 7, gaap, m)
    stock = {
        k: past.select_cell(gaap[tag]["units"]["shares" if k == "shares" else "USD"], m, None)
        for k, tag in past.STOCK.items()
    }
    check(
        stock["book"] == current["book"] == stock["assets"] - stock["liabilities"]
        and stock["shares"] > 0,
        "balance",
    )
    # Recheck all current equity columns, face totals and undimensioned share cells.
    used = q.used
    q.used = {}
    eq = q.equity(
        fiscal,
        dict(start=start, end=end, val=current["flows"]["income"]),
        r["statement"]["parent"],
        stock["shares"],
    )
    check(eq["reported"] == stock["book"] and eq["paid"] == current["flows"]["paid"], "stock")
    shares = share_change(q.tree, s["shares"], stock["shares"], current["flows"])
    year = dict(last["values"])
    year.update({k: s[k] for k in ("issues", "oci", "buybacks", "dividends", "direct")})
    year["note"] = s["dividends"] + s["note_less_declared"]
    v = {k: year[k] - prior["flows"][k] + v for k, v in current["flows"].items()}

    def item(x, amount):
        return dict(
            cik=issuer,
            field="income",
            unit="USD",
            scope=p["security"],
            start=x["start"],
            end=x["end"],
            val=amount,
        )

    check(
        trailing(
            item(r["earnings"], year["income"]),
            item(current, current["flows"]["income"]),
            item(prior, prior["flows"]["income"]),
        )
        == v["income"],
        "trailing",
    )
    total = roll(prior["book"], stock["book"], v)
    div = dividend(q.tree)
    check(div["declared"] <= end < div["record"] < div["paid"] <= at, "ex-payable date")
    return (
        dict(
            quarter=current,
            prior=prior,
            stock=stock,
            shares=shares,
            annual_flows={k: year[k] for k in v},
            trailing=v,
            roll=total,
            dividend=div,
            day_count=(day(at) - day(end)).days,
            roles={**used, **q.used},
        ),
        q.tree,
        exports,
    )


def adjustments(cfg, p, r, tree, exports):
    manifest = Path(cfg["manifest"])
    row = index(pinned(manifest))[p["symbol"], r["cutoff"]]
    (a,) = row["chain"]
    raw = member(manifest.parent, a["files"][a["primary"]])
    info = r["interim"]
    cur, prev = info["quarter"], info["prior"]
    q = reconciliation(tree, cur["end"])
    y = reconciliation(primary_xml(raw), a["end"], annual=True)
    now, prior = q["values"]
    check(
        now[0] == cur["flows"]["income"] and prior[0] == prev["flows"]["income"], "adjustment scope"
    )
    out = dict(quarter=q, annual=y, reported=info["trailing"]["income"])
    if y is None:
        return dict(
            out,
            gap="No original annual after-tax bridge. The current Q1 exclusion alone is a sensitivity, not a complete trailing exclusion.",
        )
    (original,) = [
        m
        for m in filings(exports[p["issuer"]][1], p["issuer"]).values()
        if m["form"].startswith("10-Q")
        and m["end"] == prev["end"]
        and m["available"] <= r["cutoff"]
    ]
    prior_tree = primary(Path(cfg["interim"]), p["issuer"], exports, original["acc"], r["cutoff"])[
        1
    ]
    old = reconciliation(prior_tree, prev["end"])
    check(
        y["subject"]
        and y["subject"] == q["subject"] == old["subject"]
        and old["values"][0] == prior,
        "adjustment revisions",
    )
    (year,) = y["values"]
    gross, delta, net = bridge(year, now, prior)
    check(gross == out["reported"] and net - delta == gross, "adjustment tie")
    return dict(
        out, original=original, changes=[year[1], -prior[1], now[1]], adjusted=net, delta=delta
    )


def forecast(r, p):
    v = r["interim"]["trailing"]
    x = business.economics(r)
    # Keep sales and operating earnings at the observed seasonal run rate for one year.
    tax = p["cases"]["base"]["tax"]
    return one_year(
        v,
        r["interim"]["stock"],
        x,
        tax,
        v["dividends"],
        r["interim"]["quarter"]["end"],
        r["adjustment"],
    )


def one_year(v, s, x, tax, payout, year, adj=None, *, payout_policy=None, after_tax_investee=None):
    carry = x["carry"]
    income = (v["operating"] + carry) * (1 - tax)
    attribution = {}
    if after_tax_investee is not None:
        check(v["pretax"] - v["tax"] + v["equity_method"] == v["income"], "investee basis")
        income += after_tax_investee
        attribution = dict(
            reported=v["income"],
            investee_change=after_tax_investee - v["equity_method"],
        )
    replacement = (
        (
            (x["net_credit"] if "net_credit" in x else x["credit"] + x["proceeds"] - x["withheld"])
            - x["replacement"]
        )
        * v["sales"]
        / x["sales"]
    )
    e = income + replacement
    check(
        e > payout
        and (payout > 0 or (payout == 0 and payout_policy == "no-cash-dividends"))
        and s["book"] > 0,
        "funding",
    )
    alt = {"Repeat reported": v["income"] + replacement, "Normalize carry and tax": e}
    if adj and "adjusted" in adj:
        alt["Exclude investment item"] = adj["adjusted"] + replacement
    elif adj:
        alt["Exclude latest Q1 item only"] = (
            v["income"] + adj["quarter"]["values"][0][1] + replacement
        )
    return dict(
        start=(day(year) + timedelta(days=1)).isoformat(),
        end=day(year).replace(year=day(year).year + 1).isoformat(),
        opening=s["book"],
        shares=s["shares"],
        sales=v["sales"],
        operating=v["operating"],
        carry=carry,
        carry_change=carry - (v["pretax"] - v["operating"]),
        tax=tax,
        tax_change=v["tax"] - (v["operating"] + carry) * tax,
        normalized=income,
        replacement=replacement,
        earnings=e,
        payout=payout,
        retained=e - payout,
        closing=s["book"] + e - payout,
        alternatives=alt,
        settlement=x,
        **attribution,
        method="Hold observed trailing sales and operating income for one forward year. Replace net nonoperating income with the three-year median and use pooled tax. Scale annual net share replacement by sales. Hold shares and declared dividends flat. No new OCI or unrelated direct movements assumed.",
    )


def build(cfg, symbol, cutoff, level):
    from .evaluate import ERRORS, select

    r = dict(
        schema="growth-1",
        symbol=symbol,
        cutoff=cutoff,
        claim="common",
        currency="USD",
        requested=level,
        status="withheld",
        purchase_eligible=False,
        warnings=[],
    )
    reason = "Check active profile and filing permissions."
    try:
        p = select(cfg["profiles"], symbol, cutoff)
        check(
            p["version"] == "business-1" and p["basis"] == "operating" and "revision" not in p,
            "use original profile",
        )
        annual(cfg, p, cutoff, r)
        r["profile"] = p
        reason = "Annual view only. Confirm original exports, Q1 inventory, primary, chronology, EPS and equity movements."
        r["history"] = past.evidence(cfg, p, r)
        check(
            p["cases"] == business.calibration(r, {k: v["rate"] for k, v in p["cases"].items()}),
            "recheck assumptions",
        )
        data, tree, exports = interim(cfg, p, r)
        r["interim"] = data
        a = data["annual_flows"]
        old = {"sales": a["sales"], "operating": a["sales"] * p["cases"]["base"]["margin"]}
        r["seasonal"] = {
            k: seasonal(a[k], data["quarter"]["flows"][k], data["prior"]["flows"][k], v)
            for k, v in old.items()
        }
        reason = "Check normalization, original comparatives and settlement applicability."
        r["adjustment"] = adjustments(cfg, p, r, tree, exports)
        r["forecast"] = forecast(r, p)
        r["status"] = "indicative"
        r["warnings"] = [
            "Filed common proxy only. Complete instrument and plan history, subsequent financing and gross award settlements remain unverified.",
            "September book already excludes its declaration. December comparison assumes unchanged share basis, regular distributions and no separate entitlement change.",
            "Reinvestment can lag demand. Flat remaining operations assume installed capacity supports last year's comparable nine months.",
        ]
        if "gap" in r["adjustment"]:
            r["warnings"].append(r["adjustment"]["gap"])
        from .anchor import freeze

        reason = (
            "Earnings only. Confirm dated support for level residuals and a funded first payout."
        )
        r["status"] = "earnings only"
        r["anchors"] = freeze(r, cfg["persistence"][cutoff])
        r["status"] = "indicative"
    except ERRORS:
        r["warnings"].append(reason)
    return r


def run(cfg, symbol, cutoff, level):
    from .growth_report import publish

    r = build(cfg, symbol, cutoff, level)
    out = Path(cfg["output"]) / "growth"
    if r["status"] == "indicative":
        r["freeze"] = store(out, "forward", r)
        from .required_growth import match

        match(cfg, r)
        from .evaluate import ERRORS
        from .growth_changes import compare
        from .sustainability import assess, interpret

        try:
            r["challenge"] = assess(cfg, r)
            r["reading"] = interpret(r)
            for w in r["challenge"]["rates"][0]["windows"]:
                if "missing" in w:
                    r["warnings"].append(
                        f"{w['years']}-year comparison unavailable. Missing {w['missing']} comparable annual observations including the starting endpoint."
                    )
        except ERRORS:
            r["warnings"].append(
                "Historical comparison incomplete. Check prior equity, original flow and financing tags, acquisitions and periods."
            )
        compare(cfg, r, out)
    publish(out, r)
    return 0 if r["status"] == "indicative" else 2
