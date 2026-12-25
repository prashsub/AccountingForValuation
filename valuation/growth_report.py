"""Private, local, one-period accounting research."""

import json

from .growth_review import attribution, lead, record
from .history import connect, digest, encode
from .report import h, table
from .ticker_report import STYLE, details


def million(v):
    return f"{v / 1e6:,.1f}"


def accounts(r):
    if "forecast" not in r:
        return "<p>Forward estimate withheld. See the available evidence below.</p>"
    f = r["forecast"]
    info = r["interim"]
    flow = info["trailing"]
    q = info["quarter"]
    meta = r["history"]["interim"]
    a = r["earnings"]
    s = f"<section><h2>What was known</h2><p>USD millions · fiscal close {a['end']} available {a['available']} · Q1 {q['end']} available {meta['available']}</p>"
    s += table(
        [
            "Measure",
            "Annual",
            "Prior Q1",
            "Known Q1",
            "Prior nine months",
            "R2 required change",
            "Updated FY",
        ],
        [
            [
                k,
                *[million(v[x]) for x in ("annual", "prior", "current", "remaining")],
                f"{v['old_required_growth']:+.2%}",
                million(v["fiscal"]),
            ]
            for k, v in r["seasonal"].items()
        ],
    )
    s += "<p>Replace the prior Q1 once. The remaining nine months repeat the prior comparable period. This seasonal full-year diagnostic overlaps the trailing period in amounts only.</p>"
    s += table(
        ["USD millions", "Annual", "Less prior Q1", "Plus current Q1", "Trailing"],
        [
            [
                k.replace("_", " "),
                *[
                    million(z[k])
                    for z in (info["annual_flows"], info["prior"]["flows"], q["flows"], flow)
                ],
            ]
            for k in (
                "income",
                "cash_capex",
                "depreciation",
                "cash_flow",
                "dividends",
                "buybacks",
                "issues",
                "direct",
                "oci",
            )
        ],
    )
    s += f"<p>Trailing book grew from {million(info['roll']['opening'])} to {million(f['opening'])} after {million(info['roll']['net_distributions'])} net equity distributions. Closing shares {million(f['shares'])} million. {h(info['shares']['scope'])}</p></section>"
    s += f"<section><h2>One forward year · {f['start']} to {f['end']}</h2><p>{h(f['method'])}</p>"
    s += table(
        ["Income bridge", "USD millions"],
        [
            [k, million(v)]
            for k, v in (
                ("Reported trailing", flow["income"]),
                ("Nonoperating reset", f["carry_change"]),
                ("Tax change", f["tax_change"]),
                ("Normalized", f["normalized"]),
                ("Net replacement", f["replacement"]),
                ("Owner earnings", f["earnings"]),
                ("Net payout", f["payout"]),
                ("Retained", f["retained"]),
                ("Closing book", f["closing"]),
            )
        ],
    )
    s += "<p>Separate sensitivities, each after replacement. The issuer adjustment is after tax and never stacked on the operating normalization.</p>"
    s += table(
        ["Alternative", "USD millions"], [[k, million(v)] for k, v in f["alternatives"].items()]
    )
    return s + "</section>"


def anchors(r):
    a = r["anchors"]
    rows = a["rows"]
    s = f"<section><h2>Accounting anchor · {a['decision']}</h2><p>{h(a['basis'])}</p><p>{h(a['policy']['reason'])}</p>"
    s += '<div class="grid">'
    for x in rows:
        s += f'<section class="{"base" if x["rate"] == 0.10 else "case"}"><small>{x["rate"]:.0%} HURDLE</small><strong>${x["dated"]:,.2f}</strong> per share</section>'
    s += "</div>"
    for scope, label, fmt in [
        ("per_share", "USD per share", lambda v: f"{v:,.3f}"),
        ("total", "USD millions", million),
    ]:
        s += f"<h3>{a['at']} · {label}</h3>"
        s += table(
            ["Rate", "Book", "Earnings", "Charge", "Residual", "RE / r", "Anchor", "E / r"],
            [
                [
                    f"{x['rate']:.0%}",
                    *[
                        fmt(x[scope][k])
                        for k in (
                            "book",
                            "earnings",
                            "charge",
                            "residual",
                            "capitalized",
                            "anchor",
                            "crosscheck",
                        )
                    ],
                ]
                for x in rows
            ],
        )
    s += f"<p>Only the hurdle changes. Carry spans {a['days']} days. The starting book differs from the earnings anchor. These are conditional references, distinct from the prior five-year projections.</p>"
    s += table(
        ["Dated sensitivity", *[f"{x['rate']:.0%}" for x in rows]],
        [[k, *[f"{x:,.2f}" for x in v]] for k, v in a["sensitivity"].items()],
    )
    return s + "</section>"


def market(r):
    m = r["market"]
    q = m["quote"]
    s = f"""<section><h2>What growth is in the price?</h2>
    <p>Raw common close · ${h(str(q["close"]))} on {h(q["session"])} · USD per share. Gap = price less dated anchor. Positive means a premium. Divide by price for its share of the close.</p>"""
    rows = []
    for a, x in zip(r["anchors"]["rows"], m["rows"], strict=True):
        u = a["per_share"]
        rows.append(
            [
                f"{x['rate']:.0%}",
                f"{u['book']:.2f}",
                f"{u['capitalized']:.2f}",
                f"{a['timing']:+.2f}",
                f"{a['dated']:.2f}",
                f"{x['gap']:+.2f}",
                f"{x['gap_fraction']:+.2%}",
                f"{x['opening_price']:.2f}",
                f"{x['growth']:.3%}" if "growth" in x else h(x["reason"]),
                f"{x['repriced']:.4f}" if "growth" in x else "—",
            ]
        )
    return (
        s
        + table(
            [
                "Hurdle",
                "Book",
                "RE / r",
                "Carry",
                "Anchor",
                "Gap",
                "% price",
                "At book date",
                "Implied g",
                "Repriced",
            ],
            rows,
        )
        + """<p>Undo the carry. Divide first residual by the price above opening book and subtract from the hurdle. Annual dollar residuals grow from year two forever at this conditional rate below the hurdle. Small changes in the spread can move value sharply. Sales, EPS and the R2 inverse after five years answer different questions. Reprice via payout and terminal book with carry restored.</p></section>"""
    )


def requirements(r):
    s = """<section><h2>Can retained earnings fund it?</h2>
    <p>Conditional USD millions. The model reinvests at year-end. Each dollar earns the assumed incremental return from year two. The excess over the hurdle must produce the next residual increase. These are required economics, separate from the one-year estimate. Constant returns, no new direct adjustments.</p>
    <p>Net payout is earnings left after investment. A negative amount requires new equity even with no dividend. The payout shortfall assumes the forecast dividend is preserved. External funds challenge the fixed-share basis. The limiting retention ratio assumes continued expansion. Book capacity does not establish cash availability.</p>"""
    for x in r["market"]["rows"]:
        h3 = f"{x['rate']:.0%} hurdle"
        rows = []
        for v in x.get("funding", []):
            name = f"{v['incremental']:.0%}"
            if "reason" in v:
                rows.append([name, h(v["reason"]), *(["—"] * 7)])
                continue
            rows.append(
                [
                    name,
                    million(v["investment"]),
                    f"{v['retention']:.1%}",
                    f"{v['limit']:.1%}",
                    *[
                        million(v[k])
                        for k in (
                            "distribution",
                            "payout_shortfall",
                            "external",
                            "closing",
                            "next_earnings",
                        )
                    ],
                ]
            )
        if rows:
            s += f"<h3>{h3}</h3>"
            v = x["funding"][-1]
            if v.get("required_return") is not None:
                s += f"""<p>Next residual increase {million(v["change"])} · available after payout {million(v["available"])} · return required on that retention {v["required_return"]:.2%}.</p>"""
            s += table(
                [
                    "Assumed return",
                    "Reinvest",
                    "First retention",
                    "Limit",
                    "Net payout",
                    "Payout shortfall",
                    "New equity minimum",
                    "Closing book",
                    "Required earnings Y2",
                ],
                rows,
            )
    s += """<h2>How long must residuals grow?</h2><p>Each step raises annual residual earnings once, starting in year two. After n steps, year n + 1 residuals persist forever. USD per share at decision. Compare the last insufficient value with the first sufficient one. This measures growth duration under a level tail, independent of company lifespan or funding feasibility.</p>
    <p>Below the hurdle the perpetual ceiling cannot be reached in finite time. Higher finite rates are allowed. Search stops at 100 steps. An unresolved search does not establish impossibility.</p>"""
    rows = []
    for x in r["market"]["rows"]:
        for d in x.get("duration", []):
            rows.append(
                [
                    f"{x['rate']:.0%}",
                    f"{d['growth']:.0%}",
                    d["status"],
                    str(d.get("years", "—")),
                    *[
                        f"{d[k]:.3f}" if k in d else "—"
                        for k in ("before", "after", "ceiling", "last")
                    ],
                ]
            )
    return (
        s
        + table(
            ["Hurdle", "Growth", "Result", "Steps", "Before", "After", "Ceiling", "At limit"], rows
        )
        + "</section>"
    )


def render(r):
    title = h(r["symbol"]) + " · " + h(r["cutoff"])
    s = f"""<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
    <title>{title} | Earnings power</title><style>{STYLE}</style><main>
    <header><small>COMMON EQUITY / PRIVATE RESEARCH</small><h1>{title}</h1>
    {h(r["status"])} · One-year earnings power · No investment verdict</header>"""
    if "anchors" in r:
        s += lead(r)
        if "changes" in r:
            s += attribution(r)
        if "market" in r:
            s += market(r)
        s += anchors(r)
        if "market" in r:
            s += requirements(r)
    s += (
        '<section class="warn"><h2>Limits</h2>'
        + "".join(f"<p>{h(x)}</p>" for x in r["warnings"])
        + "</section>"
    )
    if "challenge" in r:
        s += record(r)
    s += accounts(r)
    return (
        s
        + details(
            "Reconciliation, periods and filing references",
            "<pre>" + h(json.dumps(r, indent=2, ensure_ascii=False)) + "</pre>",
        )
        + "</main></html>"
    )


def publish(out, r):
    r = json.loads(encode(r))
    page = render(r)
    stem = r["symbol"] + "-" + r["cutoff"]
    with connect(out) as db:
        uid = digest(r)
        db.begin()
        db.execute("INSERT OR IGNORE INTO runs VALUES (?,?)", [uid, encode(r)])
        if r["status"] == "indicative":
            db.execute("INSERT OR REPLACE INTO latest VALUES (?,?)", ["growth:" + stem, uid])
        db.commit()
    for suffix, body in [(".json", json.dumps(r, indent=2, allow_nan=False)), (".html", page)]:
        path = out / (stem + suffix)
        temp = path.with_suffix(suffix + ".tmp")
        temp.write_text(body, encoding="utf8")
        temp.replace(path)
    print(stem, r["status"], out / (stem + ".html"))
    for key in ("Price test", "Evidence test", "What would change the assessment"):
        if key in r.get("reading", {}):
            print(r["reading"][key])
    for warning in r["warnings"]:
        print(warning)
    if "anchors" in r:
        print(
            "Dated anchors (USD/share)",
            *[f"{x['rate']:.0%} {x['dated']:.2f}" for x in r["anchors"]["rows"]],
        )
    if "forecast" in r:
        print("One-year owner earnings, USD millions", million(r["forecast"]["earnings"]))
