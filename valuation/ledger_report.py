"""Read-only private research review. The page embeds the exact JSON payload."""

from html import escape

from .financial_store import publish, require
from .history import digest, encode
from .ledger_view import view


def history(accounts):
    rows = []
    for k in ("oldest", "previous", "annual", "trailing"):
        interim = k == "trailing"
        p = accounts["periods"]["current" if interim else k]
        v = accounts["trailing"] if interim else p["values"]
        if (
            accounts.get("presentation")
            in ("employee-plan", "deferred-units", "separate-retirement-1")
            and v.get("sales", 0) > 0
            and {"income", "operating", "cash_capex", "cash_flow"} <= v.keys()
        ):
            rows.append(
                dict(
                    period=k,
                    end=p["source"]["end"],
                    income=v["income"],
                    book=p["values"]["book"],
                    margin=v["operating"] / v["sales"],
                    intensity=v["cash_capex"] / v["sales"],
                    surplus=v["cash_flow"] - v["cash_capex"],
                    basis="before financing",
                )
            )
            continue
        if (
            not all(
                field in v
                for field in (
                    "sales",
                    "operating",
                    "cash_capex",
                    "cash_flow",
                    "paid",
                    "purchases",
                    "income",
                )
            )
            or v["sales"] <= 0
        ):
            continue
        rows.append(
            dict(
                period=k,
                end=p["source"]["end"],
                income=v["income"],
                book=p["values"].get("book"),
                margin=v["operating"] / v["sales"],
                intensity=v["cash_capex"] / v["sales"],
                surplus=v["cash_flow"] - v["cash_capex"] - v["paid"] - v["purchases"],
            )
        )
    return rows


def review(db, batches, quotes):
    rows = []
    seen = set()
    for batch in batches:
        require(batch["schema"] == "frozen-1", "review frozen rows only")
        for item in batch["rows"]:
            identity = (item["input"], item["cutoff"])
            require(identity not in seen, "duplicate review")
            seen.add(identity)
            row = view(db, item, quotes.get(item.get("estimate")))
            if "model" in row:
                row["history"] = history(row["statements"]["accounts"])
            rows.append(row)
    return dict(schema="ledger-review-1", rows=rows)


def render(row):
    buf = [
        f"<article><h2>{escape(row['symbol'])} · {escape(row['cutoff'])}</h2><b>{escape(row['status'])}</b>"
    ]

    def note(text):
        buf.append("<p>" + escape(str(text)) + "</p>")

    def table(labels, lines):
        buf.append(
            "<div><table><thead><tr>"
            + "".join("<th>" + escape(k) + "</th>" for k in labels)
            + "</tr></thead><tbody>"
        )
        for line in lines:
            buf.append("<tr>" + "".join("<td>" + escape(str(v)) + "</td>" for v in line) + "</tr>")
        buf.append("</tbody></table></div>")

    for gap in row["issues"]:
        if gap.get("admission"):
            note("Original rejected · " + gap["admission"])
        note(gap["reason"] + " · " + str(gap.get("scope", "")) + " · " + gap["next"])
    if "statements" in row:
        note("Financial snapshot " + row["financial"])
        accounts = row["statements"].get("accounts", {})
        if accounts.get("share_disclosures"):
            for limit in accounts["limitations"]:
                note(limit)
            table(
                ["Period", "Explicit repurchase shares", "Evidence"],
                [(k, v["shares"], v["mapping"]) for k, v in accounts["share_disclosures"].items()],
            )
    if "sensitivity" in row:
        c = row["sensitivity"]
        f = c["forecast"]
        buf.append("<h3>What does the reporting date support?</h3>")
        note(
            c["period"]
            + " · Conditional arithmetic only. Comparison withheld for "
            + row["cutoff"]
            + "."
        )
        note(c["decision"]["reason"])
        note(c["decision"]["exclusions"])
        note(f["method"])
        table(
            ["Earnings bridge", "USD millions"],
            [
                (k, f"{v / 1e6:+,.2f}")
                for k, v in [
                    ("Trailing income", c["reported"]),
                    ("Change in nonoperating income", f["carry_change"]),
                    ("Change in tax cost (benefit positive)", f["tax_change"]),
                    ("Normalized earnings", f["normalized"]),
                    ("Net replacement adjustment", f["replacement"]),
                    ("One-year earnings", f["earnings"]),
                    ("Retained after distributions", f["retained"]),
                ]
            ],
        )
        note(
            f"Opening common book ${f['opening'] / 1e6:,.2f}m · {f['shares']:,} closing shares · conditional EPS ${f['earnings'] / f['shares']:.3f}."
        )
        table(
            ["Hurdle", "Charge $m", "Residual $m", "Level $/share", "Expiry $/share"],
            [
                (
                    f"{x['rate']:.0%}",
                    f"{x['charge'] / 1e6:,.2f}",
                    f"{x['residual'] / 1e6:,.2f}",
                    f"{x['level']:.2f}",
                    f"{x['expiry']:.2f}",
                )
                for x in c["rows"]
            ],
        )
        note(
            "Level holds the first residual constant indefinitely at the reporting date. Expiry assumes no further residual earnings after year one."
        )
        table(
            ["Sensitivity", "Earnings $m"],
            [(k, f"{v / 1e6:,.2f}") for k, v in sorted(f["alternatives"].items())],
        )
        note(
            f"Historical cash after productive purchases ${c['cash_before_financing'] / 1e6:,.2f}m. Modeled distributions and net cash settlement ${c['spending'] / 1e6:,.2f}m. Difference ${c['headroom_before_commitments'] / 1e6:,.2f}m before other commitments and debt service. Future funding remains unverified."
        )
        note("Frozen reporting-date check " + row["period_check"])
    if "model" in row:
        m = row["model"]
        f = m["forecast"]
        a = m["anchors"]
        buf.append("<h3>What could the business earn?</h3>")
        note(
            f"One year to {f['end']} · Conditional common earnings ${f['earnings'] / 1e9:,.3f}bn or ${f['earnings'] / f['shares']:.2f} per share. Retained after distributions ${f['retained'] / 1e9:,.3f}bn."
        )
        note(f["method"])
        if "bridge" in m:
            b = m["bridge"]
            h = b["facts"]
            note(m["assumptions"]["period"]["reason"])
            note(
                f"Trailing income ${f['reported'] / 1e6:,.2f}m · Carry change ${f['carry_change'] / 1e6:+,.2f}m · Tax effect ${f['tax_change'] / 1e6:+,.2f}m · Net replacement ${f['replacement'] / 1e6:+,.2f}m."
            )
            buf.append("<h3>Which shares and cash rights remain?</h3>")
            note(
                f"From {a['at']} to {a['decision']} · {a['days']} days. Period shares {f['shares']:,} less {h['retired']:,.0f} repurchased through {h['last']} leaves {a['shares']:,} assumed units. A new buyer after {h['record']} is assumed to miss the ${h['amount']} payable {h['payment']}. Exact ex-date unknown."
            )
            note(h["url"] + " · " + h["sha256"])
            note(
                f"Book ${f['opening'] / 1e6:,.2f}m · Annual payout including this installment ${f['payout'] / 1e6:,.2f}m. Pooled tax {f['tax']:.2%}. Median annual carry ${f['carry'] / 1e6:,.2f}m."
            )
            note(
                f"Unobserved activity can change both the denominator and cash available. The downside reduces operating cash by {m['assumptions']['decision']['stress']['cfo_decline']:.1%} and compares pausing further purchases with continuing them."
            )
            table(
                [
                    "Hurdle",
                    "Charge $m",
                    "Residual $m",
                    "Carried program / unit",
                    "Payment PV / unit",
                ],
                [
                    (
                        f"{v['rate']:.0%}",
                        f"{v['total']['charge'] / 1e6:,.2f}",
                        f"{v['total']['residual'] / 1e6:,.2f}",
                        f"{v['program_per_unit']:.5f}",
                        f"{v['right']:.5f}",
                    )
                    for v in a["rows"]
                ],
            )
            table(
                ["Conditional $ / unit"] + [f"{v['rate']:.0%}" for v in a["rows"]],
                [
                    (label, *[f"{value:.5f}" for value in values])
                    for label, values in sorted(a["sensitivity"].items())
                ],
            )
            table(
                ["Funding stress", "USD millions"],
                [
                    (label, f"{b['funding'][key] / 1e6:,.2f}")
                    for key, label in (
                        ("before", "Trailing cash after productive investment"),
                        ("annual", "Annual payout and settlement needs"),
                        ("program", "Separate disclosed repurchase"),
                        ("after_commitments", "Remaining after principal and commitments"),
                        ("downside_paused", "Downside with further purchases paused"),
                        ("downside_program", "Downside with further purchases"),
                    )
                ],
            )
        if "deferred_units" in f:
            table(
                ["Earnings bridge", "USD millions"],
                [
                    (label, f"{f[key] / 1e6:+,.3f}")
                    for label, key in (
                        ("Trailing reported", "reported"),
                        ("Change in financing and other income", "carry_change"),
                        ("Tax effect", "tax_change"),
                        ("Normalized", "normalized"),
                        ("Net plan adjustment", "replacement"),
                        ("Conditional earnings", "earnings"),
                    )
                ],
            )
            settlement = f["settlement"]
            note(
                f"Annual net delivery {settlement['net_delivery']:,} common equivalents at a historical program cost of ${settlement['program_unit_cost']:,.2f} each. The plan adjustment scales the net credit less replacement cost by trailing sales relative to annual sales."
            )
        if "investee_change" in f:
            table(
                ["From trailing income to conditional earnings", "USD billions"],
                [
                    (label, f"{f[field] / 1e9:+.3f}")
                    for label, field in [
                        ("Reported trailing income", "reported"),
                        ("Pretax carry including new interest", "carry_change"),
                        ("Change in tax expense (benefit positive)", "tax_change"),
                        ("After-tax investee change", "investee_change"),
                        ("Net plan replacement", "replacement"),
                        ("Conditional earnings", "earnings"),
                    ]
                ],
            )
            note(
                "The investee contribution is already after tax. The tax bridge covers only the pretax operating and financing result."
            )
        note(m["assumptions"]["decision"]["reason"])
        note(a["basis"])
        note(
            "Conditional value assumes a level residual stream. The reported-income alternative changes the earnings starting point only. Neither scenario assigns value to future residual growth."
        )
        table(
            [
                "Hurdle",
                "Book/share",
                "Charge",
                "Residual",
                "Dated no-growth anchor",
                "Repeat reported",
            ],
            [
                (
                    f"{x['rate']:.0%}",
                    *[f"${x['per_share'][k]:.2f}" for k in ("book", "charge", "residual")],
                    f"${x['dated']:.2f}",
                    f"${a['sensitivity']['Repeat reported'][i]:.2f}",
                )
                for i, x in enumerate(a["rows"])
            ],
        )
        if "market" in row:
            c = row["market"]
            q = c["quote"]
            buf.append("<h3>What growth does the close require?</h3>")
            note(
                f"{q['session']} · Same-session raw USD close ${q['close']} · Tier {q['tier']} · {q['entitlement']} · {c['review']['scope']['mode']} · Observed {q['observed']}"
            )
            note(c["caveat"])
            if "bridge" in m:
                note(
                    "The growth test uses retained earnings before the additional repurchase and other commitments. Compare the separate cash stress above before assuming the business can fund that growth."
                )
            note(
                "The inverse holds first residual earnings fixed. It measures perpetual growth in residual dollars, not EPS or sales growth. A finite growth phase followed by level residuals is a different path."
            )
            for x in c["rows"]:
                note(
                    f"{x['rate']:.0%} hurdle · Price less anchor ${x['gap']:+.2f} ({x['gap_fraction']:+.2%} of price)"
                )
                if "growth" not in x:
                    note(x["reason"])
                    continue
                note(f"Required residual growth {x['growth']:.3%} · Repriced ${x['repriced']:.4f}")
                funded = [v for v in x["funding"] if "investment" in v]
                if funded and funded[0]["required_return"] is not None:
                    note(
                        f"Preserving the assumed payout requires {funded[0]['required_return']:.2%} on retained equity in the first step."
                    )
                if funded:
                    table(
                        ["Incremental return", "Invest $bn", "Retention", "Payout gap $bn"],
                        [
                            (
                                f"{v['incremental']:.0%}",
                                f"{v['investment'] / 1e9:.3f}",
                                f"{v['retention']:.1%}",
                                f"{v['payout_shortfall'] / 1e9:.3f}",
                            )
                            for v in funded
                        ],
                    )
                else:
                    note(x["funding"][0]["reason"])
                table(
                    ["Growth", "Steps to level stream", "Result"],
                    [
                        (f"{d['growth']:.0%}", d.get("years", "—"), d["status"])
                        for d in x.get("duration", [])
                    ],
                )
        buf.append("<h3>Can the business sustain it?</h3>")
        gross = "cash_before_financing" in f
        table(
            [
                "Period end",
                "Operating margin",
                "Cash capex / sales",
                "Before financing $bn" if gross else "After payouts $bn",
            ],
            [
                (
                    v["end"] + (" trailing" if v["period"] == "trailing" else ""),
                    f"{v['margin']:.2%}",
                    f"{v['intensity']:.2%}",
                    f"{v['surplus'] / 1e9:+.3f}",
                )
                for v in row["history"]
            ],
        )
        note(
            "Operating cash less spending on productive assets. This excludes financing, hypothetical replacement and noncash leases. Annual and trailing periods overlap."
            if gross
            else "After payouts means operating cash less cash capex, dividends paid and repurchases. Trailing and annual periods overlap. Compare margins with investment intensity and funding. Buybacks can change. Earnings retention alone cannot establish cash coverage or durable returns on new equity."
        )
        for warning in m["warnings"]:
            note(warning)
        note("Frozen estimate " + row["estimate"])
    if "statements" in row:
        buf.append("<details><summary>Filing and decision trail</summary>")
        s = row["statements"]
        for k, v in s["accounts"]["periods"].items():
            note(k + " · " + v["source"]["acc"] + " · " + v["source"]["end"] + " · " + v["mapping"])
        for limitation in s["accounts"].get("limitations", []):
            note(limitation)
        for d in s["decisions"]:
            note(d["reason"] + " · " + d["id"])
        buf.append("</details>")
    return "".join(buf) + "</article>"


def html(report):
    body = "".join(map(render, report["rows"]))
    if "change" in report:
        from .investment_history import summary

        body = summary(report["change"]) + body
    data = encode(report).replace("<", "\\u003c")
    return (
        """<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Financial evidence review</title><style>
body{background:#eff4f3;color:#16343c;font:1rem/1.55 system-ui;margin:auto;max-width:58rem;padding:1rem;overflow-wrap:anywhere}
article{background:white;border-top:4px solid #22786f;padding:clamp(1rem,4vw,2rem);margin:2rem 0}
h1,h2,h3{line-height:1.2}h3{color:#09645e;margin-top:2rem}div{overflow:auto}table{border-collapse:collapse;width:100%;font-variant-numeric:tabular-nums}
th,td{padding:.6rem;border-bottom:1px solid #cddedb;text-align:right;white-space:nowrap}th{background:#e6f1ed}summary{cursor:pointer}
</style><main><h1>Financial evidence review</h1>Private research · Indicative assumptions · No investment verdict
"""
        + body
        + '</main><script type="application/json" id="data">'
        + data
        + "</script></html>"
    )


def write(db, options):
    import json
    import re

    batches = []
    for key in options["frozen"]:
        require(re.fullmatch("[0-9a-f]{64}", key), "frozen ID")
        data = json.loads((db.root / "frozen" / (key + ".json")).read_bytes())
        require(digest(data) == key, "changed frozen batch")
        batches.append(data)
    report = review(db, batches, options.get("quotes", {}))
    folder = db.root / "reviews" / digest(report)
    page = html(report)
    publish(folder / "review.json", encode(report).encode())
    publish(folder / "review.html", page.encode())
    return digest(report)
