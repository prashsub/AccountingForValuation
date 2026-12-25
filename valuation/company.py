"""Closed historical and durable company schemas. Runtime locations and permissions are separate."""

import re
from copy import deepcopy
from pathlib import Path

from .annual_screen import read
from .bundles import check
from .decisions import day
from .history import digest

TRIGGERS = ["filing", "amendment", "claim", "period", "source"]


def fields(obj, keys):
    check(type(obj) is dict and set(obj) == set(keys.split()), "unexpected company fields")


def prose(x):
    check(type(x) is str and x.strip(), "missing rationale")


def accession(value):
    check(re.fullmatch(r"[0-9]{10}-[0-9]{2}-[0-9]{6}", value), "accession")


def validate(p):
    durable = p.get("schema") == "company-2"
    fields(
        p,
        "schema version issuer security aliases calendar mapping review triggers scopes rules"
        + (" rationale interventions" if durable else ""),
    )
    if durable:
        prose(p["rationale"])
        refs = p["interventions"]
        check(
            type(refs) is list
            and len(set(refs)) == len(refs)
            and all(re.fullmatch("[0-9a-f]{64}", x) for x in refs),
            "intervention references",
        )
    check(
        p["schema"] in ("company-1", "company-2")
        and type(p["version"]) is int
        and p["version"] > 0,
        "profile version",
    )
    check(
        re.fullmatch(r"[0-9]{10}", p["issuer"])
        and re.fullmatch(p["issuer"] + r":(Nasdaq|NYSE|unverified):common", p["security"]),
        "security scope",
    )
    check(
        p["calendar"] in ("weeks", "calendar")
        and p["mapping"] in ("business-1", "fiscal-quarter-1", "annual-ledger-1"),
        "unknown mapping",
    )
    check(p["review"] in ("assisted", "pending") and p["triggers"] == TRIGGERS, "review")
    check(
        all(type(p[k]) is list for k in ("scopes", "aliases", "rules"))
        and (durable or p["scopes"])
        and p["aliases"],
        "company lists",
    )
    end = None
    for a in p["aliases"]:
        fields(a, "symbol since through")
        check(
            re.fullmatch("[A-Z][A-Z0-9.-]*", a["symbol"])
            and day(a["since"]) <= day(a["through"])
            and (end is None or end < day(a["since"])),
            "alias conflict",
        )
        end = day(a["through"])
    dates = set()
    for d in p["scopes"]:
        fields(d, "annual interim end cutoff rationale")
        accession(d["annual"])
        if d["interim"] is not None:
            accession(d["interim"])
        check(day(d["end"]) < day(d["cutoff"]) and d["cutoff"] not in dates, "filing scope")
        check(sum(a["since"] <= d["cutoff"] <= a["through"] for a in p["aliases"]) == 1, "alias")
        dates.add(d["cutoff"])
        prose(d["rationale"])
    used = set()
    for rule in p["rules"]:
        fields(rule, "name enabled accession period since through evidence rationale review")
        check(
            p["mapping"] == "fiscal-quarter-1"
            and rule["name"] == "separate-payable-1"
            and type(rule["enabled"]) is bool
            and rule["review"] == "assisted",
            "unapproved rule",
        )
        prose(rule["rationale"])
        prose(rule["evidence"])
        accession(rule["accession"])
        check(day(rule["period"]) < day(rule["since"]) <= day(rule["through"]), "expiry")
        (scope,) = [
            d
            for d in p["scopes"]
            if d["interim"] == rule["accession"]
            and d["end"] == rule["period"]
            and rule["since"] <= d["cutoff"] <= rule["through"]
        ]
        check(scope["cutoff"] not in used, "conflicting rule")
        used.add(scope["cutoff"])


def decision(p, cutoff):
    validate(p)
    (d,) = [s for s in p["scopes"] if s["cutoff"] == cutoff]
    (alias,) = [a for a in p["aliases"] if a["since"] <= cutoff <= a["through"]]
    rule = next(
        (
            r
            for r in p["rules"]
            if r["accession"] == d["interim"]
            and r["period"] == d["end"]
            and r["since"] <= cutoff <= r["through"]
        ),
        None,
    )
    body = {k: v for k, v in p.items() if k not in ("aliases", "scopes", "rules")}
    body.update(alias=alias, scope=d, rule=rule)
    return deepcopy(dict(body, id=digest(body)))


def bind(cfg, issuer, cutoff):
    check(re.fullmatch("[0-9]{10}", issuer), "issuer")
    path = Path(cfg["company_files"]) / (issuer + ".json")
    p = read(path)
    check(p["issuer"] == issuer, "file isolation")
    if p["schema"] == "company-2":
        from .discovery import discover

        validate(p)
        return discover(cfg, p, cutoff)
    return decision(p, cutoff)


def confirm(d, annual, current):
    s = d["scope"]
    check(
        annual["form"] == "10-K"
        and annual["acc"] == s["annual"]
        and annual["available"] <= s["cutoff"],
        "revalidate annual",
    )
    check(
        (current is None and s["interim"] is None)
        or (
            current
            and current["form"] == "10-Q"
            and current["acc"] == s["interim"]
            and current["available"] <= s["cutoff"]
        ),
        "revalidate interim",
    )
    check((current or annual)["end"] == s["end"], "revalidate period")


def apply_rule(d, declared, paid, payable):
    rule = d["rule"]
    result = dict(
        original=declared,
        paid=paid,
        payable=payable,
        decision=d["id"],
        recurring=None,
        applied=False,
    )
    if not rule or not rule["enabled"]:
        if declared == paid and payable in (0, None):
            result.update(recurring=declared, effect=0)
        return result
    check(declared > paid > 0 and declared - paid == payable, "unexplained distribution")
    return dict(result, recurring=paid, effect=-payable, applied=True, rule=rule)


def filing_pair(cfg, d):
    from .annual_checks import load_exports
    from .edgar import filings

    source = cfg["issuers"][d["issuer"]]
    check(source["metrics_allowed"] is True, "metric permission")
    pair = [Path(source[k]) for k in ("facts", "submissions")]
    facts, sub, hashes = load_exports([pair])[d["issuer"]]
    check(hashes == source["hashes"], "revalidate changed source")
    check(
        d["alias"]["symbol"] in sub["tickers"] and d["security"].split(":")[1] in sub["exchanges"],
        "security mismatch",
    )
    at = d["scope"]["cutoff"]
    docs = sorted(
        (
            v
            for v in filings(sub, d["issuer"]).values()
            if v["form"].startswith(("10-K", "10-Q")) and v["available"] <= at
        ),
        key=lambda v: v["end"],
    )
    annual = [m for m in docs if m["form"] == "10-K"]
    check(
        len(annual) >= 3
        and all(
            m["accepted"] and m["form"] in ("10-K", "10-Q")
            for m in docs
            if m["end"] >= annual[-3]["end"]
        ),
        "review amendments",
    )
    check(
        len({m["end"] for m in docs if m["end"] >= annual[-3]["end"]})
        == len([m for m in docs if m["end"] >= annual[-3]["end"]]),
        "competing reports",
    )
    confirm(d, annual[-1], docs[-1])
    return facts["facts"]["us-gaap"], docs, hashes


def load_decision(cfg, issuer, cutoff):
    d = bind(cfg, issuer, cutoff)
    check(d["review"] == "assisted", "pending profile")
    return record_decision(cfg, d, *filing_pair(cfg, d))


def record_decision(cfg, d, gaap, docs, hashes):
    from datetime import timedelta

    from .assessment import store
    from .operating_history import select_cell

    q = docs[-1]
    record = dict(company=d, source=hashes, filing=q)
    if d["mapping"] == "fiscal-quarter-1":
        start = (day(docs[-2]["end"]) + timedelta(days=1)).isoformat()

        def get(k, s=start):
            return select_cell(gaap[k]["units"]["USD"], q, s)

        declared = get("DividendsCash")
        paid = get("PaymentsOfDividends")
        payable = get("DividendsPayableCurrent", None) if declared != paid or d["rule"] else None
        record["distribution"] = apply_rule(d, declared, paid, payable)
    key = store(Path(cfg["output"]), "knowledge", record)
    return dict(record, vintage=key)
