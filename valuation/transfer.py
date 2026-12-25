"""One indicative assessment per issuer, independent of other watchlist rows."""

import json
from pathlib import Path

from . import company, earnings_power, weekly
from .assessment import store
from .bundles import check
from .evaluate import ERRORS
from .growth_report import anchors, market
from .history import encode
from .report import h, table
from .required_growth import match
from .ticker_report import STYLE


def blank(symbol, issuer, cutoff):
    return dict(
        schema="transfer-1",
        symbol=symbol,
        issuer=issuer,
        cutoff=cutoff,
        status="withheld",
        warnings=[],
        claim="common",
        currency="USD",
        purchase_eligible=False,
    )


def forward(cfg, issuer, cutoff):
    src = cfg["issuers"][issuer]
    symbol = src["symbol"]
    r = blank(symbol, issuer, cutoff)
    check(src["metrics_allowed"] is True, "permission")
    d = company.bind(cfg, issuer, cutoff)
    check(d["alias"]["symbol"] == symbol and d["review"] == "assisted", "check effective profile")
    if d["mapping"] == "annual-ledger-1":
        from .transfer_annual import build

        build(cfg, d, r)
        if "selection" in d:
            from .refresh_facts import recover

            try:
                recover(cfg, d, r)
            except ERRORS:
                r["warnings"].append(
                    "Annual evidence only. Check missing receipts, interim context, conflicts, comparatives and identity."
                )
            else:
                from .treasury_bridge import estimate

                decision = d["actions"]["applied"].get("treasury-proxy")
                if decision:
                    try:
                        estimate(r, decision)
                    except ERRORS:
                        r["warnings"].append(
                            "Recheck treasury and class reconciliation, fiscal inputs and the distribution record."
                        )
                if "anchors" not in r:
                    r["warnings"].extend(gap["action"] for gap in r["recovery"]["gaps"])
                    r["warnings"].append(
                        "No qualified estimate. Review the dated standalone basis, net issuance and subsequent distributions."
                    )
        r["snapshot"] = store(Path(cfg["output"]), "snapshots", r)
        return r
    gaap, docs, hashes = company.filing_pair(cfg, d)
    k = company.record_decision(cfg, d, gaap, docs, hashes)
    if d["mapping"] == "business-1":
        check(
            d["calendar"] == "calendar"
            and [src["facts"], src["submissions"]] == [cfg["facts"], cfg["submissions"]],
            "source mismatch",
        )
        r = earnings_power.build(cfg, symbol, cutoff, "screening")
        if "anchors" in r:
            check(
                r["profile"]["security"] == d["security"]
                and r["profile"]["accession"] == d["scope"]["annual"]
                and r["profile"]["quarter"] == d["scope"]["interim"]
                and r["anchors"]["policy"]["reason"] == d["scope"]["rationale"],
                "source mismatch",
            )
            r["freeze"] = store(Path(cfg["output"]), "forward", r)
        r.update(knowledge=k, issuer=issuer)
    else:
        r["knowledge"] = k
        try:
            weekly.build(r, gaap, docs)
        except ERRORS as exc:
            r["warnings"].append(
                "Review fiscal spans, parent equity, EPS and the recurring distribution. "
                + str(exc)
                if isinstance(exc, ValueError)
                else "Check missing fiscal filing roles."
            )
    r["snapshot"] = store(Path(cfg["output"]), "snapshots", r)
    return r


def price(cfg, r):
    quote = None
    if "bulk_close" in cfg:
        from .bulk_close import lookup

        try:
            quote = lookup(cfg, r)
            r["raw_quote"] = quote
        except ERRORS as exc:
            r["price_gap"] = (
                str(exc)
                if type(exc) is ValueError
                else "Check the export and its permission records."
            )
    if "anchors" not in r:
        return
    from .claim_basis import review
    from .history import digest

    try:
        check(
            digest({k: v for k, v in r.items() if k not in ("snapshot", "raw_quote", "price_gap")})
            == r["snapshot"],
            "changed freeze",
        )
        basis = review(cfg, r)
        r["claim_review"] = basis
        if "limitation" in basis:
            r["warnings"].append(basis["limitation"])
            return
        if cfg["issuers"][r["issuer"]].get("price_allowed") is not True:
            r["warnings"].append(
                "Price permission withheld. Verify authorized local close evidence."
            )
            return
        if "bulk_close" in cfg:
            if quote is None:
                r["warnings"].append(r["price_gap"])
                return
            check(
                quote["entitlement"] == basis.get("evidence", {}).get("treatment", "unchanged"),
                "distribution rights mismatch",
            )
        match(cfg, r, split=basis["split"], verified_quote=quote)
    except ERRORS:
        r["warnings"].append(
            "No compatible price comparison. Verify snapshot, security, session, splits and entitlement history."
        )


def assess(cfg, issuer, cutoff):
    try:
        r = forward(cfg, issuer, cutoff)
        price(cfg, r)
        from .metric_view import project

        src = cfg["issuers"][issuer]
        r["view"] = project(r, metrics=src["metrics_allowed"], prices=src.get("price_allowed"))
        return r
    except ERRORS:
        r = blank(cfg["issuers"][issuer]["symbol"], issuer, cutoff)
        r["warnings"].append(
            "Revalidate permission, identity, mappings, source hashes and latest eligible accession or amendment."
        )
        return r


def detail(r):
    k = r.get("knowledge")
    s = "".join(f"<p>{h(msg)}</p>" for msg in r["warnings"])
    if k:
        d = k["company"]
        s += f"<p>{h(d['security'])} · {h(d['mapping'])} · profile {d['version']} · {h(d['review'])}</p>"
        if "distribution" in k:
            x = k["distribution"]
            s += table(
                ["Declared USD", "Paid", "Payable", "Effect on recurring", "Recurring Q1"],
                [
                    [
                        x.get(z) if x.get(z) is not None else "—"
                        for z in ("original", "paid", "payable", "effect", "recurring")
                    ]
                ],
            )
            if d["rule"]:
                s += f"<p>{h(d['rule']['rationale'])} · {h(d['rule']['accession'])} · applied {x['applied']}</p>"
    if "periods" in r:
        s += table(
            ["Filing", "End", "Days", "Income USD", "Book", "Shares"],
            [
                [
                    y["source"]["acc"],
                    y["source"]["end"],
                    y["days"],
                    *[y["values"][k] for k in ("income", "book", "shares")],
                ]
                for y in r["periods"]
            ],
        )
    if "forecast" in r:
        f = r["forecast"]
        s += f"<p>{h(f['method'])}</p>"
        s += table(
            ["Forward USD", "Normalized", "Replacement", "Payout", "Closing book"],
            [
                [
                    f"{f[k]:,.0f}"
                    for k in ("earnings", "normalized", "replacement", "payout", "closing")
                ]
            ],
        )
    if "anchors" in r:
        s += anchors(r)
    if "market" in r:
        s += market(r)
    if "claim_review" in r:
        s += (
            "<details><summary>Claim and interest sensitivity</summary><pre>"
            + h(json.dumps(r["claim_review"], indent=2))
            + "</pre></details>"
        )
    if "view" in r:
        v = r["view"]
        s += table(
            ["Metric", "Period", "Unit", "Value", "Filing contexts"],
            [
                [
                    m["metric"],
                    m["period"],
                    m["unit"],
                    m["value"] if m["value"] is not None else "—",
                    len(v["links"][key]),
                ]
                for key, m in v["measures"].items()
                if m["scenario"] is None
            ],
        )
    return s


def run(cfg, symbol, at):
    (issuer,) = [i for i, x in cfg["issuers"].items() if x["symbol"] == symbol]
    r = assess(cfg, issuer, at)
    root = Path(cfg["output"]) / "company"
    root.mkdir(exist_ok=True, parents=True)
    path = root / (symbol + "-" + at)
    body = encode(r)
    store(root, "runs", r)
    path.with_suffix(".json").write_text(body, encoding="utf8")
    page = f'<!doctype html><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><style>{STYLE}</style><main><h1>{h(symbol)} · {at}</h1><p>{r["status"]} · No investment verdict</p>{detail(r)}<details><summary>Private reconciliation</summary><pre>{h(json.dumps(r, indent=2))}</pre></details></main>'
    path.with_suffix(".html").write_text(page, encoding="utf8")
    print(path, r["status"], *[round(x["dated"], 2) for x in r.get("anchors", {}).get("rows", [])])
    return 0 if "anchors" in r else 2
