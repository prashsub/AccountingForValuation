"""Joint claim stress and a narrow, optional ex-distribution bridge."""

import re
from pathlib import Path

from .annual_checks import load_exports
from .annual_notes import primary_xml, text
from .annual_screen import read
from .bundles import check
from .coverage import index, pinned
from .decisions import day
from .earnings import permitted_market, resolved_close
from .edgar import filings
from .financing import DAY, iso
from .history import digest
from .inline_inventory import member
from .model import numbers
from .quarter_roles import primary


def limits(value, shares, awards, exposure, rounding=0):
    numbers(value, shares, awards, exposure, rounding)
    check(0 <= rounding < shares and awards >= 0 and 0 <= exposure < value * shares, "unbounded")
    return dict(
        low=(value * shares - exposure) / (shares + awards + rounding),
        high=(value * shares + exposure) / (shares - rounding),
    )


def classify(price, bear, bull):
    if price < bear["low"]:
        return "below"
    if price > bull["high"]:
        return "above"
    if bear["high"] <= price <= bull["low"]:
        return "inside"
    return "uncertain"


def uncertainty(report, values, paths):
    statement = report["statement"]

    def half_unit(k):
        precision = {
            int(statement["refs"][str(i)]["decimals"]) for i in statement["fields"][k]["ordinals"]
        }
        (d,) = precision
        return 0.5 * 10 ** (-d)

    award = report["proxy"]["settlement"]
    gaps = dict(
        declaration=abs(values["note_less_declared"]),
        payment=abs(values["paid_less_equity"]),
        withholding=abs(int(award["difference"])),
        book_precision=half_unit("book"),
    )
    check(
        gaps["declaration"] <= 2 * half_unit("note_less_declared")
        and max(
            abs(int(award["difference"])),
            abs(values["paid_less_equity"] + int(award["difference"])),
        )
        <= award["half_unit"],
        "review differences",
    )
    shares = values["shares"]
    spread = half_unit("shares")
    all_awards = award["award_close"]
    check(all_awards >= values["diluted"] - values["basic"] >= 0, "dilution")
    total = sum(gaps.values())
    return dict(
        dollars=gaps,
        per_share={k: v / shares for k, v in gaps.items()},
        combined_cash=total / shares,
        additional_shares=all_awards,
        share_precision=spread,
        assumption="Stress all outstanding nonvested awards as extra shares without proceeds versus none. Stack absolute payment, withholding, declaration and precision differences as one-off claim risk even if overlapping. No EPS dilution added twice.",
        bounds={
            name: limits(p["value"], shares, all_awards, total, spread) for name, p in paths.items()
        },
    )


def dividend(tree):
    rows = [text(t) for t in tree.xpath('//*[local-name()="table"]')]
    prefix = r"declaration date record date payment date dividend per share amount \(in millions\) "
    pattern = prefix + " ".join([DAY] * 3) + r" \$ ([\d.]+) \$ ([\d,]+)"
    (match,) = [m for s in rows if (m := re.fullmatch(pattern, s))]
    declared, record, paid = map(iso, match.groups()[:3])
    check(declared < record < paid and float(match[4]) > 0, "dividend chronology")
    return dict(
        declared=declared, record=record, paid=paid, dps=float(match[4]), role=digest(match[0])
    )


def bridge(cfg, report):
    p = report["profile"]
    issuer = p["issuer"]
    end = report["economic_date"]
    at = report["cutoff"]
    manifest = Path(cfg["manifest"])
    entry = index(pinned(manifest))[report["symbol"], at]
    (annual,) = entry["chain"]
    original = member(manifest.parent, annual["files"][annual["primary"]])
    prior = dividend(primary_xml(original))
    exports = load_exports([[Path(cfg[k]) for k in ("facts", "submissions")]])
    acc = p["quarter"]
    _, tree, item, _ = primary(Path(cfg["interim"]), issuer, exports, acc, at)
    meta = filings(exports[issuer][1], issuer)[acc]
    current = dividend(tree)

    def months(since):
        return (day(since).year - day(end).year) * 12 + day(since).month - day(end).month

    check(months(meta["end"]) == 3 and meta["end"] < at and months(at) == 6, "first interim only")
    check(
        prior["declared"] <= end < prior["record"] < prior["paid"] <= at
        and end < current["declared"] <= meta["end"] < current["record"] < current["paid"] <= at
        and p["distribution_scope"] == at
        and p["through"] == at,
        "coverage",
    )

    def carry(value, rate):
        def factor(start):
            return (1 + rate) ** ((day(at) - day(start)).days / 365)

        return value * factor(end) - current["dps"] * factor(current["paid"])

    rows = {}
    for name, path in report["paths"].items():
        r = path["rate"]
        rows[name] = {
            k: carry(v, r)
            for k, v in dict(report["uncertainty"]["bounds"][name], value=path["value"]).items()
        }
    check(
        0
        < rows["bear"]["low"]
        <= rows["bear"]["value"]
        < rows["base"]["value"]
        < rows["bull"]["value"],
        "order",
    )
    return dict(
        date=at,
        annual_payable=prior,
        distribution=current,
        interim=meta,
        receipt=item["receipt"],
        basis="Annual thesis carried at each equity hurdle ACT/365. June payable already outside book. Strip subsequent cash at payment. Assume regular declarations only and no tender by continuing holder. No interim earnings update.",
        rows=rows,
    )


def dated_price(report, quote, decision, *, split=None):
    check(
        quote
        and quote["currency"] == "USD"
        and quote["basis"] == "raw"
        and quote["session"] == report["cutoff"] == decision
        and quote["security_id"] == report["profile"]["security"]
        and quote["last_split"]
        == (report["statement"]["identity"]["split"] if split is None else split),
        "price",
    )
    q = float(quote["close"])
    numbers(q)
    check(q > 0, "price")
    return q


def comparison(report, quote):
    q = dated_price(report, quote, report["bridge"]["date"])
    rows = report["bridge"]["rows"]
    return dict(
        quote=quote,
        relation=classify(q, rows["bear"], rows["bull"]),
        discount={k: 1 - q / v for k, v in rows["base"].items()},
    )


def observation(cfg, report):
    feed = read(cfg["annual"])
    path = Path(cfg["market"])
    entry = dict(symbol=report["symbol"], cik=report["profile"]["issuer"], cutoff=report["cutoff"])
    quote = resolved_close(entry, permitted_market(feed, path), path)
    return quote


def market(cfg, report):
    return comparison(report, observation(cfg, report))
