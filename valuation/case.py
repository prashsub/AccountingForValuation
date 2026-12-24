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
from .reconciliation import CapitalStructure, reconcile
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


def select_inputs(raw, sub, cfg):
    s = cfg["statement"]
    acc = s["acc"]
    filings = edgar.filings(sub, s["cik"])
    meta = filings[acc]
    require(
        meta["form"] == "10-K"
        and meta["available"] == cfg["cutoff"]
        and (day(meta["end"]) - day(s["start"])).days == 363,
        "wrong filing or eligibility",
    )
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
    statement = annual(doc, dict(net_is_common=True), period_start=s["start"])
    extra = {
        k: selected_usd(
            raw, meta, tag, s["start"] if k in ("operating", "lease") else None, s["end"]
        )
        for k, tag in TAGS.items()
    }
    q = quotes_for([cfg["quote"]], s["security"], day(cfg["cutoff"]))
    require(q["date"] == cfg["cutoff"] and q.get("url"), "require exact close and reference")
    return dict(config=dict(cfg, quote=q), statement=statement, extra=extra)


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
        and a["diluted"] >= a["shares"] > 0
        and a["basic"] > 0,
        "unsupported claim",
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


def economics(frozen):
    cfg, a = frozen["config"], frozen["statement"]
    c = cfg["controls"]
    require(
        cfg["payable"] == 0 and cfg["distribution_source"],
        "require explicit paid distribution review",
    )
    cash = c["cash"] + c["investments"]
    debt = c["current"] + c["debt"] + cfg["payable"]
    oa = a["assets"] / M - cash
    ol = a["liabilities"] / M - debt
    capital = oa - ol
    require(
        min(oa, ol, c["cash"], c["investments"], c["current"], c["debt"], c["lease"]) >= 0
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
        diluted=a["diluted"] / M,
        profit=c["operating"] - c["lease"],
        rate=cfg["rate"],
        tax=cfg["tax"],
        days=lag,
        adjustment=0,
    )


def calculate(e, issuer, end, rate):
    flow = Period(e["profit"], e["profit"] * e["tax"] - e["adjustment"], 0)
    path = Operations(
        issuer, end, "USD", e["capital"], (flow, flow), rate, 0, flow.nopat / e["capital"]
    )
    claims = CapitalStructure(
        issuer, end, "USD", "common", e["debt"], e["cash"], 0, 0, e["shares"], e["diluted"]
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


def assess(frozen):
    checks = verify(frozen)
    e = economics(frozen)
    cfg = frozen["config"]
    s = cfg["statement"]
    price = cfg["quote"]["close"]
    r = e["rate"]
    runs = [calculate(e, s["security"], s["end"], rate) for rate in (r - 0.02, r, r + 0.02)]
    grid = [x for x, _ in runs]
    value = grid[1]["value"]
    implied = (price * e["shares"] + e["debt"] - e["cash"]) * r / (1 + r) ** (e["days"] / 365)
    data = dict(
        schema="operating-case-1",
        code=revision(),
        inputs=frozen,
        checks=checks,
        economics=e,
        methods=runs[1][1],
        grid=grid,
        value=value,
        premium=price - value,
        implied_nopat=implied,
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


def main(mode, *args):
    if mode == "first":
        facts, sub, config, folder = args
        result = assess(select_inputs(read(facts), read(sub), read(config)))
        save(Path(folder), result)
    elif mode == "replay":
        result = replay(Path(args[0]))
    else:
        raise ValueError("expected first or replay")
    print(result["id"])


if __name__ == "__main__":
    main(*sys.argv[1:])
