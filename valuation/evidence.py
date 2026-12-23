"""Dated statement checks and explicit assumptions in the existing report."""

from html import escape
from urllib.parse import urlsplit


def link(url, label):
    dest = urlsplit(url)
    if dest.scheme != "https" or dest.hostname not in {
        "www.sec.gov",
        "stockanalysis.com",
        "news.microsoft.com",
        "data.sec.gov",
    }:
        return escape(label)
    return f'<a href="{escape(url)}">{escape(label)}</a>'


def adjustments(row, money, pct, table):
    b = row["bridge"]
    parts = [
        "<h3>From reported earnings to the analyst scenario</h3>",
        "<p>Keep opening book, stub, closing shares, payouts, price and hurdle fixed. Each decision changes earnings in both forecast years. Dollars per share except for income in millions. Reversals test restoration and leave the selected case unchanged.</p>",
    ]
    first = b["reported"]
    values = [
        [
            "Reported run rate",
            "—",
            first["net"],
            money(first["eps"]),
            money(first["value"]),
            "—",
            money(first["threshold"]),
            pct(first["growth"]),
            first["status"],
        ]
    ]
    for step in b["steps"]:
        a = step["after"]
        values.append(
            [
                step["rule"],
                f"{step['amount']:+,.2f}",
                f"{a['net']:,.2f}",
                money(a["eps"]),
                money(a["value"]),
                money(a["value"] - step["before"]["value"]),
                money(a["threshold"]),
                pct(a["growth"]),
                a["status"],
            ]
        )
    parts.append(
        table(
            [
                "Case",
                "Δ income m",
                "Income m",
                "EPS",
                "Value",
                "Δ value",
                "Review at",
                "Implied g",
                "Assessment",
            ],
            values,
        )
    )
    for step in b["steps"]:
        if step["supersedes"]:
            continue
        parts.append(
            f"<p><b>{escape(step['rule'])}</b> · {link(step['link'], step['source_id'])} · {escape(step['period'])}. {escape(step['evidence'])}. {escape(step['tax_basis'])}. {escape(step['rationale'])}</p>"
        )
    parts.append(f"""<p>Each change in price less value is the opposite of the value change because price is fixed. Value interaction {money(round(b["value_interaction"], 8))}. Unexplained {money(round(b["value_residual"], 8))}. The reversal recovers {money(b["restored"]["value"])}.</p>
<h3>How long do excess earnings last?</h3>
<p>At the base hurdle the flat and expiry grid excludes a gradual fade. Holding year-two residual earnings for years 3–5, then reducing them by one fifth of that amount annually to zero in year 10 gives <b>{money(b["fade"]["value"])}</b>. Pay out all earnings from year 3 to hold book constant. The price-implied growth rate instead assumes perpetual residual growth. Small changes near the hurdle can move value sharply.</p>""")
    delta = row.get("comparison_to_previous")
    if delta and row.get("changes") != ["No change"]:
        if "reason" in delta:
            parts.append("<p>" + escape(delta["reason"]) + "</p>")
        else:
            parts.append(
                f"""<h3>Since the prior assessment</h3><p>Price changed {money(delta["quote"])}. Holding the previous hurdle, reported earnings per ending share changed value by {money(delta["reported"])}, analyst adjustments by {money(delta["decisions"])} and payouts by {money(delta["payout"])}. Applying policy last contributed {money(delta["policy"])} including interactions. Unexplained {money(round(delta["residual"], 8))}. Value moved {money(delta["value"])}, price less value {money(delta["premium"])} and review threshold {money(delta["threshold"])}. Filing accession changed · {delta["source_changed"]}.</p>"""
            )
    return "".join(parts)


def evidence(row, money, pct, table):
    research = row.get("research")
    issuer = row["inputs"].get("issuer", {})
    if "exclusion" in issuer:
        if not issuer.get("source"):
            return "<p>No industry source link supplied.</p>"
        return link(issuer["source"], "SEC industry classification")
    parts = []
    q = row.get("quote", {})
    if q.get("url"):
        parts.append(link(q["url"], "Historical close · USD · unadjusted"))
    if research:
        s = row["inputs"]["study"]
        a = row["annual"][-1]
        k = row["quarter"]
        f = research["forecast"]
        gap = research["gap"]
        parts.append(f"""<h3>Historical scenario · {escape(row["cutoff"])}</h3>
<p>The {escape(k["end"])} balance sheet precedes the close by {gap} days. Its {research["days"]}-day interim report was accepted {escape(k["accepted_et"])} Eastern. Filing availability is tested at that close. Analyst judgments are retrospective.</p>
<p>{escape(s["note"])} {link(s["dividend_source"], "Dividend dates")} · {link(s["source"], "Filing context")}</p>
<h3>Reported earnings and assumptions</h3>
<p>Trailing net income in USD millions equals {a["net"] / 1e6:,.0f} + {k["net"] / 1e6:,.0f} − {row["ttm"]["prior_ytd"]["val"] / 1e6:,.0f} = <b>{research["gaap"]:,.0f}</b>.
{escape(s["normalization"])}</p>""")
        if s["basis"] == "management":
            fy, qt = [c["statement"] for c in row["checks"]]
            parts.append(
                f"<p>Management-adjusted trailing income in millions = {fy['management_net']:,} + {qt['management_net']:,} − {qt['prior_management_net']:,} = {research['normalized']:,}. Our choice is to carry this rate forward.</p>"
            )
        else:
            parts.append(
                f"<p>Project scenario in USD millions = {research['gaap']:,} − {s['tax_benefit']} − ({s['refunds']} + {sum(s['interest_loss']) / 2:g}) × (1 − {pct(s['tax_rate'])}) = {research['normalized']:,.2f}.</p>"
            )
        parts.append(f"""<p>Project assumptions for the next two twelve-month periods hold normalized income at {research["normalized"]:,.2f} million USD and shares at {k["shares"] / 1e6:,.3f}m. That gives {money(f["e1"])} per share each year. Regular distributions of {money(k["ordinary_dps"])} × 4 = {money(f["d1"])} each year. No net issuance, repurchases, new special dividends or other direct changes. Earnings beyond the forecast have to cover the charge on retained capital.</p>
<p>Estimated opening book per share = reported book {money(research["book_per_share"])} + {gap}/365 of scenario earnings ({money(research["stub"])}) + unexpired dividend right {money(s["pending"])} = {money(f["book"])}. The stub assumes smooth accrual. No exact interim book is available.</p>
<p>At the same hurdle, payouts and opening anchor, repeating GAAP earnings gives {money(research["gaap_value"])} versus {money(row["projection"]["value"])} using normalized earnings. Using the latest diluted average as an earnings-only stress gives {money(research["diluted_value"])}. Closing shares still determine book.</p>""")
        if "growth" in row:
            parts.append(
                f"""<p><b>What would change the comparison?</b> The grid excludes perpetual positive residual growth. Holding both forecast years fixed, {pct(row["growth"])} annual residual growth from year 3 makes the model match the close. Faster growth below the hurdle puts the model above the price. With flat residuals instead, year-two EPS would need to reach {money(research["required_e2"])}. These are alternative break-even assumptions. The range is a stress test.</p>"""
            )
    if "bridge" in row:
        parts.append(adjustments(row, money, pct, table))
    if row.get("checks"):
        parts.append("<h3>Reconciliation · USD and shares in millions, EPS in dollars</h3>")
    for c in row.get("checks", []):
        s = c["statement"]
        parts.append(
            f"<h4>{escape(s['form'])} · {escape(c['end'])} · {link(s['source'], s['acc'])}</h4>"
        )
        if "equity_difference" in c:
            movements = " ".join(
                f"{escape(k.replace('_', ' '))} {v:+,}" for k, v in s["movements"].items()
            )
            parts.append(f"""<p>Assets {s["assets"]:,} − liabilities {s["liabilities"]:,} = {s["book"]:,}.
Opening equity {s["opening"]:,}, net income +{s["net"]:,}, {movements} = {s["book"]:,}. Difference {c["equity_difference"]:g}.</p>
<p>Common income / diluted average = {s["net"]:,} / {s["diluted"]:,} = {c["diluted_implied_eps"]:.5f}, reported {s["eps"]:.2f}. Closing shares {s["shares"]:,}. Source scale for shares · {escape(s["share_scale"])}.</p>""")
            if "sales" in s:
                parts.append(
                    f"<p>Net sales {s['sales']:,} + membership fees {s['fees']:,} = revenue {s['revenue']:,}. Closing shares = {s['opening_shares']:,} + {s['released']} − {s['retired']} million.</p>"
                )
        parts.append(
            "<details><summary>Compare SEC tags and statement amounts</summary>"
            + table(
                ["Field", "Statement", "API", "Difference", "Unit", "Check"],
                [
                    [
                        x["field"],
                        x["expected"],
                        x["observed"],
                        x["delta"],
                        x["units"],
                        "Pass" if x["passed"] else "Review",
                    ]
                    for x in c["differences"]
                ],
            )
            + "</details>"
        )
    if research:
        parts.append(
            "<p>Common attribution is manually reviewed. No separate common income tag was used. Company Facts supplies issuer-wide totals. Signed movements, special distributions and management adjustments come from the primary statements and notes. The standard revenue tag includes membership fees where relevant. No cover-page shares or differenced EPS.</p>"
        )
        parts.append(
            link(row["quarter"]["sources"]["facts"], "Company Facts")
            + " · "
            + link(row["quarter"]["sources"]["submissions"], "Submissions")
        )
    return "".join(parts)
