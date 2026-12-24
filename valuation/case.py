"""Opt-in, offline 52-week common-claim experiment. See docs/CASE.md."""

import sys
from datetime import datetime
from decimal import Decimal
from math import isclose
from pathlib import Path

from . import edgar
from .cashflow import Operations, Period
from .decisions import day
from .history import digest, encode, revision
from .model import numbers
from .observations import exact_amounts, instant
from .reconciliation import WeightedCapitalStructure, reconcile
from .research import M, check_statement
from .review import parse
from .screen import quotes_for
from .sec import annual
from .sec import reconcile as balance

TAGS = dict(
    cash="CashAndCashEquivalentsAtCarryingValue",
    investments="ShortTermInvestments",
    current="LongTermDebtCurrent",
    debt="LongTermDebtNoncurrent",
    operating="OperatingIncomeLoss",
    lease="FinanceLeaseInterestExpense",
)


def require(ok, message):
    if not ok:
        raise ValueError(message)


def selected_usd(raw, meta, tag, start, end):
    facts = raw["facts"]["us-gaap"].get(tag, {}).get("units", {}).get("USD", [])
    selected = [
        x for x in facts if x["accn"] == meta["acc"] and x["end"] == end and x.get("start") == start
    ]
    require(
        selected
        and all(
            (x["filed"], x["form"], x["val"]) == (meta["filed"], meta["form"], selected[0]["val"])
            for x in selected
        ),
        "missing or conflicting " + tag,
    )
    numbers(selected[0]["val"])
    return dict(tag=tag, unit="USD", start=start, end=end, val=selected[0]["val"])


def consecutive(previous, filings, cfg, meta):
    old = previous["inputs"]["config"]
    a, s = old["statement"], cfg["statement"]
    require(
        previous == assess(previous["inputs"]) and a["form"] == "10-K" and meta["form"] == "10-Q",
        "invalid first assessment",
    )
    require(
        a["security"] == s["security"]
        and a["cik"] == s["cik"]
        and old["cutoff"] < cfg["cutoff"]
        and instant(old["assembled"]) <= instant(cfg["assembled"]),
        "wrong series",
    )
    require(a["book"] == s["opening"] and a["shares"] == s["opening_shares"], "opening mismatch")
    require(
        (day(s["start"]) - day(a["end"])).days == 1
        and a["start"] == s["prior_start"]
        and 77 <= (day(s["end"]) - day(s["start"])).days + 1 <= 105
        and day(s["end"]) - day(s["start"]) == day(s["prior_end"]) - day(s["prior_start"]),
        "noncomparable quarters",
    )
    seen = {
        x["acc"]
        for x in filings.values()
        if x["form"].startswith(("10-K", "10-Q"))
        and old["cutoff"] <= x["available"] <= cfg["cutoff"]
    }
    require(seen == {a["acc"], s["acc"]}, "expected consecutive annual and quarterly filings")
    return dict(
        id=previous["id"],
        annual=old["controls"]["operating"],
        lease=old["controls"]["lease"],
        allocation=old.get("lease_allocation"),
        accession=a["acc"],
    )


def select_inputs(raw, sub, cfg, previous=None):
    s = cfg["statement"]
    acc = s["acc"]
    filings = edgar.filings(sub, s["cik"])
    meta = filings[acc]
    require(meta["available"] == cfg["cutoff"], "wrong filing eligibility")
    if previous is None:
        require(
            meta["form"] == "10-K" and (day(meta["end"]) - day(s["start"])).days == 363,
            "require a 52-week annual filing",
        )
        require(
            not {"exclusion", "paid", "rationale", "evidence"}.intersection(cfg),
            "unexpected annual decision or settlement",
        )
        base = None
    else:
        base = consecutive(previous, filings, cfg, meta)
    require(
        sub["tickers"] == [s["security"]] and cfg["review"] == "single common", "unverified claim"
    )
    recent = sub["filings"]["recent"]
    primary = recent["primaryDocument"][recent["accessionNumber"].index(acc)]
    require(
        s["source"] == meta["url"].rsplit("/", 1)[0] + "/" + primary
        and s["locator"]
        and cfg["mapping_source"],
        "missing statement reference",
    )
    retrieved = instant(cfg["assembled"])
    require(
        day(cfg["cutoff"]) <= day(s["retrieved"]) <= datetime.fromisoformat(retrieved).date(),
        "invalid local chronology",
    )
    facts = edgar.extract(raw, {acc: meta}, s["cik"])[acc]
    doc = dict(
        metadata=meta,
        cik=s["cik"],
        retrieved=retrieved,
        sources=[meta["url"], s["source"]],
        mapping=edgar.MAPPING,
        scope="issuer-wide, dimensions unknown",
        taxonomy="us-gaap",
        facts=facts,
    )
    statement = annual(
        doc,
        dict(net_is_common=True),
        interval="quarter" if base else "annual",
        period_start=s["start"],
    )
    extra = {
        k: selected_usd(
            raw, meta, tag, s["start"] if k in ("operating", "lease") else None, s["end"]
        )
        for k, tag in TAGS.items()
        if not base or k != "lease"
    }
    if base:
        extra["prior"] = selected_usd(
            raw, meta, TAGS["operating"], s["prior_start"], s["prior_end"]
        )
        extra["payable"] = selected_usd(raw, meta, "DividendsPayableCurrent", None, s["end"])
    q = quotes_for([cfg["quote"]], s["security"], day(cfg["cutoff"]))
    require(q["date"] == cfg["cutoff"] and q.get("url"), "require exact close and reference")
    return dict(config=dict(cfg, quote=q), statement=statement, extra=extra, base=base)


def dec(x):
    numbers(x)
    return Decimal(str(x))


def verify(frozen):
    cfg, a, extra = frozen["config"], frozen["statement"], frozen["extra"]
    s = cfg["statement"]
    checks = check_statement(a, s)
    require(all(x["passed"] for x in checks), "statement mismatch")
    balance(a, M)
    require(
        a.get("preferred") == 0
        and a["income"] == a["net"]
        and a["shares"] > 0
        and 0 < a["basic"] <= a["diluted"],
        "unsupported claim or inconsistent weighted shares",
    )
    for count, eps in [("basic", "basic_eps"), ("diluted", "eps")]:
        require(abs(a["income"] / a[count] - a[eps]) <= 0.005, "EPS disagreement")
    with exact_amounts():
        require(dec(a["assets"]) - dec(a["liabilities"]) == dec(a["book"]), "balance mismatch")
        require(
            (dec(s["opening"]) + sum(map(dec, s["movements"].values()))) * M + dec(a["net"])
            == dec(a["book"]),
            "equity roll mismatch",
        )
        require(
            dec(s["movements"]["oci"]) * M == dec(a["comprehensive"]) - dec(a["net"]),
            "OCI mismatch",
        )
        require(
            dec(s["opening_shares"]) > 0 and min(dec(s["released"]), dec(s["retired"])) >= 0,
            "require positive opening shares and nonnegative gross releases and retirements",
        )
        require(
            (dec(s["opening_shares"]) + dec(s["released"]) - dec(s["retired"])) * M
            == dec(a["shares"]),
            "share roll mismatch",
        )
        require(
            cfg["controls"].keys() == extra.keys()
            and all(dec(cfg["controls"][k]) * M == dec(v["val"]) for k, v in extra.items()),
            "operating mapping mismatch",
        )
    return checks


def lease_basis(frozen):
    """Use the same reviewed annual split, if available, for the trailing proxy."""
    cfg, base = frozen["config"], frozen["base"]
    if base:
        require("lease_allocation" not in cfg, "cannot override frozen annual lease allocation")
        total, allocation, acc = base["lease"], base["allocation"], base["accession"]
    else:
        total, allocation, acc = (
            cfg["controls"]["lease"],
            cfg.get("lease_allocation"),
            cfg["statement"]["acc"],
        )
    require(dec(total) >= 0, "negative lease interest")
    outside = None
    if allocation is not None:
        require(
            isinstance(allocation, dict)
            and set(allocation) == {"outside", "inside", "accession", "evidence"}
            and allocation["accession"] == acc
            and isinstance(allocation["evidence"], str)
            and allocation["evidence"].strip(),
            "require annual lease allocation evidence",
        )
        outside = allocation["outside"]
        with exact_amounts():
            x, y = dec(outside), dec(allocation["inside"])
            require(min(x, y) >= 0 and x + y == dec(total), "lease split must reconcile to total")
    return dict(
        total=total,
        outside=outside,
        accession=acc,
        proxy=bool(base),
        status="unresolved" if outside is None else "reviewed annual allocation",
    )


def lease_endpoints(total):
    """Conditional outside expense under the two existing all-expensed endpoints."""
    require(total >= 0, "negative lease interest")
    return (("none", 0), ("full", total))


def financing_bridge(assets, liabilities, cash, borrowings, payable):
    """Isolate a recognized distribution once, without changing total liabilities."""
    debt = borrowings + payable
    oa = assets - cash
    ol = liabilities - debt
    return oa, ol, debt, oa - ol


def economics(frozen, outside):
    cfg, a = frozen["config"], frozen["statement"]
    c = cfg["controls"]
    require(cfg["distribution_source"], "require explicit paid distribution review")
    base = frozen["base"]
    if base:
        require(
            cfg["payable"] == c["payable"] > 0
            and day(a["end"]) < day(cfg["paid"]) <= day(cfg["cutoff"]),
            "verify settlement",
        )
        profit = base["annual"] + c["operating"] - c["prior"] - outside
    else:
        require(cfg["payable"] == 0, "verify annual distribution review")
        profit = c["operating"] - outside
    cash = c["cash"] + c["investments"]
    oa, ol, debt, capital = financing_bridge(
        a["assets"] / M, a["liabilities"] / M, cash, c["current"] + c["debt"], cfg["payable"]
    )
    require(
        min(oa, ol, c["cash"], c["investments"], c["current"], c["debt"], outside) >= 0
        and capital == a["book"] / M + debt - cash,
        "financing bridge mismatch",
    )
    lag = (day(cfg["cutoff"]) - day(a["end"])).days
    numbers(cfg["rate"], cfg["tax"])
    require(
        0 <= lag < 365 and 0.02 < cfg["rate"] < 1 and 0 <= cfg["tax"] < 1,
        "invalid forecast assumptions",
    )
    return dict(
        operating_assets=oa,
        operating_liabilities=ol,
        capital=capital,
        debt=debt,
        cash=cash,
        shares=a["shares"] / M,
        basic=a["basic"] / M,
        diluted=a["diluted"] / M,
        profit=profit,
        rate=cfg["rate"],
        tax=cfg["tax"],
        days=lag,
        adjustment=0,
    )


def calculate(e, issuer, end, rate):
    profit = e["profit"] + e["adjustment"]
    flow = Period(profit, profit * e["tax"], 0)
    path = Operations(
        issuer, end, "USD", e["capital"], (flow, flow), rate, 0, flow.nopat / e["capital"]
    )
    claims = WeightedCapitalStructure(
        issuer,
        end,
        "USD",
        "common",
        e["debt"],
        e["cash"],
        0,
        0,
        e["shares"],
        e["diluted"],
        e["basic"],
    )
    methods = reconcile(path, claims)
    factor = (1 + rate) ** (e["days"] / 365)
    values = [
        (methods[k]["value"] * factor - e["debt"] + e["cash"]) / e["shares"]
        for k in ("residual", "fcff")
    ]
    numbers(*values)
    require(
        max(abs(v - values[0]) for v in values) <= 0.01 and methods["status"] == "matched",
        "method gap",
    )
    control = (flow.nopat / rate * factor - e["debt"] + e["cash"]) / e["shares"]
    require(isclose(values[0], control, abs_tol=1e-8, rel_tol=0), "perpetuity check failed")
    return dict(
        rate=rate, value=values[0], cash_value=values[1], control=control, nopat=flow.nopat
    ), methods


def scenario(frozen, outside, adjustment):
    e = economics(frozen, outside)
    e["adjustment"] = adjustment
    cfg = frozen["config"]
    s = cfg["statement"]
    price = cfg["quote"]["close"]
    r = e["rate"]
    runs = [calculate(e, s["security"], s["end"], rate) for rate in (r - 0.02, r, r + 0.02)]
    grid = [x for x, _ in runs]
    value = grid[1]["value"]
    implied = (price * e["shares"] + e["debt"] - e["cash"]) * r / (1 + r) ** (e["days"] / 365)
    return dict(
        reclassified=outside,
        normalized_profit=e["profit"] + adjustment,
        economics=e,
        methods=runs[1][1],
        grid=grid,
        value=value,
        premium=price - value,
        implied_nopat=implied,
    )


def assess(frozen):
    checks = verify(frozen)
    lease = lease_basis(frozen)
    adjustment, ledger = 0, []
    if frozen["base"]:
        from .case_change import decision

        adjustment, ledger = decision(frozen, 1)
    endpoints = {
        name: scenario(frozen, amount, adjustment)
        for name, amount in lease_endpoints(lease["total"])
    }
    if lease["outside"] is None:
        point = dict(value=None, normalized_profit=None)
    else:
        point = scenario(frozen, lease["outside"], adjustment)
    data = dict(
        schema="operating-case-2",
        code=revision(),
        inputs=frozen,
        ledger=ledger,
        checks=checks,
        lease=lease,
        bounds=dict(
            profit_low=endpoints["full"]["normalized_profit"],
            profit_high=endpoints["none"]["normalized_profit"],
            value_low=endpoints["full"]["value"],
            value_high=endpoints["none"]["value"],
            spread=endpoints["none"]["value"] - endpoints["full"]["value"],
        ),
        sensitivities=endpoints,
        **point,
    )
    return dict(data, id=digest(data))


def save(folder, result):
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / (result["id"] + ".json")
    if path.exists():
        require(parse(path.read_text(encoding="utf8")) == result, "stored content changed")
    else:
        with path.open("x", encoding="utf8") as f:
            f.write(encode(result))
    return path


def replay(path):
    saved = parse(path.read_text(encoding="utf8"))
    rebuilt = assess(saved["inputs"])
    require(rebuilt == saved and path.stem == rebuilt["id"], "changed snapshot or code")
    return rebuilt


def read(path):
    return parse(Path(path).read_text(encoding="utf8"))


def compare(first, second):
    from .case_change import bridge

    return bridge(first, second, calculate)


def render(report):
    from .case_change import render as html

    return html(report)


def main(mode, *args):
    if mode == "first":
        facts, sub, config, folder = args
        result = assess(select_inputs(read(facts), read(sub), read(config)))
        save(Path(folder), result)
    elif mode == "next":
        facts, sub, config, first_path, folder = args
        first = replay(Path(first_path))
        result = assess(select_inputs(read(facts), read(sub), read(config), first))
        save(Path(folder), result)
        report = compare(replay(Path(first_path)), result)
        path = save(Path(folder), report).with_suffix(".html")
        html = render(report)
        if path.exists():
            require(path.read_text(encoding="utf8") == html, "stored HTML changed")
        else:
            with path.open("x", encoding="utf8") as out:
                out.write(html)
        print(report["id"])
    elif mode == "replay":
        result = replay(Path(args[0]))
    else:
        raise ValueError("expected first, next or replay")
    print(result["id"])


if __name__ == "__main__":
    main(*sys.argv[1:])
