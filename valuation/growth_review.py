"""Readable history and attribution from the same persisted report payload."""

from .report import h, pct, table


def bn(x):
    return f"{x / 1e9:,.2f}"


def lead(r):
    if "reading" not in r:
        return ""
    s = "<section><small>GROWTH &amp; DURABILITY · 10% RESEARCH CASE</small><h2>Can the business sustain it?</h2>"
    if "market" in r:
        x = r["market"]["rows"][1]
        if "growth" in x:
            s += f"""<div class="grid"><section><small>LEVEL ANCHOR</small><strong>${x["dated"]:.2f}</strong></section><section><small>DATED CLOSE</small><strong>${float(r["market"]["quote"]["close"]):.2f}</strong></section><section class="base"><small>IMPLIED RE GROWTH</small><strong>{pct(x["growth"])}</strong></section></div>"""
    if r["warnings"]:
        s += "<p><em>Indicative common proxy. " + h(r["warnings"][-1]) + "</em></p>"
    for title in (
        "Price test",
        "Evidence test",
        "Business evidence",
        "Demand and cost",
        "Capital charge",
        "Comparability",
        "What would change the assessment",
    ):
        if title in r["reading"]:
            s += f"<p><b>{h(title)}</b> · {h(r['reading'][title])}</p>"
    return s + '<a href="#record">Check the filings and measurement windows</a></section>'


def record(r):
    c = r["challenge"]
    s = f"""<section id="record"><h2>What the filings support</h2><p>{h(c["basis"])} Growth rates use total dollars between fiscal endpoints, not EPS. An asterisk marks a comparative available only with the following annual filing.</p>"""
    rows = []
    for a in c["rates"]:
        for w in a["windows"]:
            if "missing" in w:
                continue
            rows.append(
                [
                    pct(a["rate"]),
                    str(w["years"]),
                    w["start"] + ("*" if w["comparative"] else ""),
                    w["end"],
                    *[
                        pct(w[k][m])
                        for m in ("growth", "incremental")
                        for k in ("reported", "common_basis")
                    ],
                    pct(w["share_change"]),
                    f"{w['funding_years']}/{w['years']}",
                    bn(w["net_cash"]),
                ]
            )
    s += table(
        [
            "Hurdle",
            "Years",
            "From",
            "To",
            "RE CAGR",
            "Recast CAGR",
            "ΔE / ΔB",
            "Recast ΔE / ΔB",
            "Shares Δ",
            "Cash covered",
            "Net cash bn",
        ],
        rows,
    )
    s += """<p>Incremental return divides the change in earnings by the change in opening book. These averages include acquisitions and financing. Incremental returns require positive net investment. Compound rates require positive residuals throughout. Cash coverage counts intervening years with nonnegative operating cash after cash capex, dividends and repurchases less share proceeds. No deduction for acquisitions here.</p>"""
    years = c["years"]
    s += "<h3>Annual economics · USD billions</h3>" + table(
        [
            "End",
            "Opening book",
            "Income",
            "Recast",
            "ROE",
            "Operating margin",
            "Sales / assets",
            "Plant / sales",
            "Capex / sales",
            "LT debt / book",
            "Acquired goodwill",
            "Net payout",
            "Net cash",
        ],
        [
            [
                y["end"] + ("*" if y["comparative"] else ""),
                bn(y["opening"]),
                bn(y["income"]),
                bn(y["owner"]),
                pct(y["roe"]),
                pct(y["margin"]),
                f"{y['turnover']:.3f}",
                pct(y["intensity"]),
                pct(y["capex"]),
                pct(y["debt"]),
                bn(y["goodwill_added"]),
                bn(y["payout"]),
                bn(y["net_cash"]),
            ]
            for y in years
        ],
    )
    s += "<p>ROE uses reported income and opening book. Assets and net plant use ending balances. Long-term debt includes current maturities and excludes other financing. Recast applies one cutoff to all periods.</p>"
    s += "<h3>Annual residuals · reported / recast · USD billions</h3>" + table(
        ["End", *[pct(a["rate"]) for a in c["rates"]]],
        [
            [y["end"], *[bn(x["reported"]) + " / " + bn(x["common_basis"]) for x in line]]
            for y, line in zip(
                years, zip(*(a["annual"] for a in c["rates"]), strict=True), strict=True
            )
        ],
    )
    docs = [y["source"] for y in r["history"]["rows"]] + [r["history"]["interim"]]
    s += "<h3>Original filing contexts</h3>" + table(
        ["Form", "Period end", "Accession", "Filed", "Available"],
        [[d[k] for k in ("form", "end", "acc", "filed", "available")] for d in docs],
    )
    return (
        s
        + "<p>The first filing supplies the earlier balance and any marked comparative. Exact concepts, capture vintage and adjustments appear in the reconciliation below.</p></section>"
    )


def attribution(r):
    c = r["changes"]
    x = c["rows"][1]
    s = f"""<section><h2>What changed since {h(c["prior"])}?</h2><p>At 10%, the anchor moved by ${x["anchor"]:+.2f} per share."""
    if "price" in x:
        s += f""" Price moved by ${x["price"]:+.2f}. The premium changed by ${x["gap"]:+.2f}."""
    if "growth_change" in x:
        s += f""" Required growth moved from {x["old_growth"]:.3%} by {100 * x["growth_change"]:+.3f} percentage points."""
    s += "</p><p>USD per share. First update trailing profit and normalization at the earlier share count and timing. Then change shares and carry. Hurdles and persistence are held fixed. Book cancels from the level anchor but still changes the first residual and implied growth.</p>"
    rows = c["rows"]
    lines = [
        [key, *[f"{y['parts'][key]:+.4f}" for y in rows]]
        for key in (
            "Reported trailing",
            "Nonoperating reset",
            "Tax reset",
            "Replacement volume",
            "Replacement rate",
            "Share count",
            "Days",
        )
    ]
    for key in ("anchor", "remainder", "price", "gap", "gap_remainder"):
        if key in x:
            lines.append([key.replace("_", " ").title(), *[f"{y[key]:+.4f}" for y in rows]])
    s += table(["Change", *[pct(y["rate"]) for y in rows]], lines)
    prior, u = c["inputs"]
    return (
        s
        + f"""<p>Median net carry moved from {bn(prior["carry"])} to {bn(u["carry"])} billion, pooled tax from {pct(prior["tax"])} to {pct(u["tax"])} and replacement per sales from {pct(prior["settlement"])} to {pct(u["settlement"])}. Each date retains its original evidence. Earlier annual and interim accessions {h(", ".join(c["prior_sources"]))}.</p></section>"""
    )
