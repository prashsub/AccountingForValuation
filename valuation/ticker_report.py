"""Local indicative presentation. Render only reauthorized current outputs."""

import json

from . import history
from .report import h, money, table

STYLE = """
*{box-sizing:border-box}
body{margin:0;background:#f4f5ef;color:#172f33;font:16px/1.55 system-ui,sans-serif;font-variant-numeric:tabular-nums}
main{max-width:1024px;margin:auto;padding:clamp(14px,4vw,46px);overflow-wrap:anywhere}
header{border-top:5px solid #0b685e;padding:18px 0}
h1,h2,p{margin:0 0 10px}
h1{font:normal clamp(32px,6vw,58px)/1.1 Georgia,serif}
h2{font-size:21px}
small{font-weight:700;letter-spacing:.08em}
section,details{border:1px solid #d3ded6;background:#fff;border-radius:14px;margin:14px 0;padding:clamp(14px,3vw,26px)}
.grid{display:grid;grid-template-columns:repeat(3,1fr);gap:10px}
.grid section{margin:0;min-width:0}
.base{color:white;background:#114640}
strong{font-size:clamp(24px,4vw,38px);display:block}
summary,a{cursor:pointer;color:#075e56;font-weight:650}
summary{padding:6px 0}
.scroll{overflow:auto}
table{border-collapse:collapse;width:100%;white-space:nowrap}
td,th{text-align:right;padding:8px;border-bottom:1px solid #dae4dd}
td:first-child,th:first-child{text-align:left}
.warn{border-left:5px solid #b77218}
pre{white-space:pre-wrap;word-break:break-word;font-size:13px}
@media(max-width:640px){.grid{grid-template-columns:1fr}.grid section{padding:10px 14px}
strong{display:inline-block;margin-left:14px}small{font-size:12px}}
@media print{body{background:white}.base{color:black;background:white}section{break-inside:avoid}}
"""


def changes(db, key, r):
    if r["status"] != "indicative":
        return ["Attempt withheld. Previous successful snapshot preserved privately."]
    prior = history.previous(db, key)
    if not prior:
        before = db.execute(
            "SELECT key FROM latest WHERE starts_with(key,?) AND key<? ORDER BY key DESC LIMIT 1",
            [key.rsplit(":", 1)[0] + ":", key],
        ).fetchone()
        prior = history.previous(db, before[0]) if before else None
    if not prior or prior.get("profile", {}).get("security") != r["profile"]["security"]:
        return ["First observation of this claim."]
    if all(prior.get(k) == v for k, v in r.items()) and set(prior) - set(r) <= {"changes"}:
        return prior["changes"]
    result = [f"Compared with {prior['cutoff']}"]
    for field, label in [
        ("earnings", "Annual earnings evidence"),
        ("profile", "Profile"),
        ("valuation_id", "Forward inputs or method"),
        ("bridge", "Dated bridge"),
    ]:
        if prior.get(field) != r.get(field):
            result.append(label + " changed.")
    if r.get("comparison") != prior.get("comparison") and "comparison" in r:
        result.append("Market context refreshed.")
    delta = r["paths"]["base"]["value"] - prior["paths"]["base"]["value"]
    result.append(f"Fiscal base change {delta:+.2f} USD per share.")
    return result


def rows(r):
    return r.get("bridge", {}).get("rows", r.get("paths", {}))


def price(r):
    if "comparison" not in r:
        return "No matched price. The forward estimate stands alone."
    c = r["comparison"]
    d = c["discount"]
    return (
        f"{c['quote']['session']} close {money(float(c['quote']['close']))} · {c['relation']} relative to range. "
        f"Discount to base {d['value']:+.2%} (base minus close, divided by base). "
        f"Joint stress {d['low']:+.2%} to {d['high']:+.2%}."
    )


def details(label, content):
    return f"<details><summary>{h(label)}</summary>{content}</details>"


def business(r):
    past = r["history"]
    b = r["paths"]["base"]
    v = past["rows"][-1]["values"]
    s = "<section><h2>Business evidence</h2><p>USD millions. Original annual periods, ending shares in millions.</p>"
    s += table(
        ["Year", "Revenue", "Op margin", "Cash capex", "Depreciation", "Book", "Shares"],
        [
            [
                x["source"]["end"],
                money(y["sales"] / 1e6),
                f"{y['operating'] / y['sales']:.1%}",
                *[f"{y[k] / 1e6:,.0f}" for k in ("cash_capex", "depreciation", "book", "shares")],
            ]
            for x in past["rows"]
            for y in [x["values"]]
        ],
    )
    if past["cloud"]:
        c = past["cloud"]
        s += f"<p>Cloud sales grew {c['growth']:.0%}. Cloud gross margin fell to {c['gross_margin']:.0%}. Capital needs challenge growth at recent returns.</p>"
    first = b["operating"][0]
    s += f"<p>Filed income {money(v['income'] / 1e6)} · normalized year one {money(first['net'] / 1e6)} · after share replacement {money(first['owner'] / 1e6)}. Existing return {first['roe']:.1%} · incremental {first['incremental_return']:.1%}.</p>"
    s += table(
        [
            "Base year",
            "Revenue",
            "Investment",
            "Legacy earnings",
            "New earnings",
            "Plant additions",
            "Sales growth next",
        ],
        [
            [
                x["year"],
                *[
                    f"{x[k] / 1e6:,.0f}"
                    for k in ("sales", "reinvestment", "legacy", "new_income", "gross_plant")
                ],
                f"{x['growth']:.2%}",
            ]
            for x in b["operating"]
        ],
    )
    s += f"<p>Residuals after year five supply {b['terminal_fraction']:.1%} of the fiscal base. Policy choice can dominate the result.</p>"
    s += details(
        "Base operations under alternative capital charges and tails",
        table(
            ["Hurdle", "Continuation", "Years", "Fiscal value", "Distributions"],
            [
                [
                    f"{x['rate']:.1%}",
                    x["policy"],
                    x["duration"],
                    money(x["value"]),
                    money(x["distribution_check"]),
                ]
                for x in b["grid"]
            ],
        ),
    )
    return s + "</section>"


def challenge(r):
    result = ""
    if "expectations" in r:
        result = "<section><h2>What the close requires</h2>"
        cases = r["expectations"]
        result += table(
            ["Case", "Residual growth", "Repriced close"],
            [
                [key, f"{c['growth']:.2%}", money(c["repriced"])]
                if "growth" in c
                else [key, c["reason"], "Unavailable"]
                for key, c in cases.items()
            ],
        )
        c = cases["base"]
        if "growth" in c:
            result += f"<p>{h(c['assumption'])} This is a price implication, separate from the forecast.</p>"
            if "challenge" in c:
                result += f"<p>Required year-six earnings per share {money(c['required_year_six'])} vs modeled {money(c['modeled_year_six'])}. {h(c['challenge'])}</p>"
            if "investment_equivalent" in c:
                result += f"<p>Year-five funding equivalent {money(c['investment_equivalent'])} per share vs {money(c['funded_investment'])} modeled. At unchanged incremental return, the eventual retention requirement approaches {c['limiting_retention']:.1%}.</p>"
        result += "</section>"
    if "attribution" in r:
        a = r["attribution"]
        result += f"<section><h2>Base change since {h(a['from_date'])}</h2><p>{h(a['method'])}</p>"
        result += table(
            ["Component", "USD / share"], [[k, f"{a['effects'][k]:+.2f}"] for k in a["order"]]
        )
        result += f"<p>Base change {a['base_change']:+.2f} · unexplained {abs(a['unexplained']):.4f} absolute.</p>"
        if "price_change" in a:
            result += f"<p>Price change {a['price_change']:+.2f} · change in value less price {a['value_less_price_change']:+.2f}.</p>"
        result += "</section>"
    return result


def body(r):
    if "paths" not in r:
        return "<section><h2>Range withheld</h2><p>See evidence gaps below.</p></section>"
    bridge = r.get("bridge")
    basis = r["cutoff"] if bridge else r["economic_date"]
    s = f'<p>Indicative value · USD per common share · {basis}</p><div class="grid">'
    for key in ("bear", "base", "bull"):
        p = rows(r)[key]
        b = p if bridge else r["uncertainty"]["bounds"][key]
        s += f'<section class="{key}"><small>{key.upper()}</small><strong>{money(p["value"])}</strong><div>Stress {money(b["low"])} to {money(b["high"])}</div></section>'
    s += f"</div><section><h2>Market context</h2><p>{h(price(r))}</p>"
    if bridge:
        s += f"<p>{h(bridge['basis'])}</p>"
    s += "</section>"
    s += challenge(r)
    if "history" in r:
        s += business(r)
    profile = r["profile"]
    drivers = r["drivers"]
    key = max(drivers, key=lambda k: abs(drivers[k]))
    s += f"<section><h2>What moves the estimate</h2><p>Largest isolated fiscal effect from bear to bull settings at otherwise base assumptions · {h(key)} {drivers[key]:+.2f} USD/share.</p>"
    s += f"<p>{h(profile.get('revision', profile)['rationale'])}</p><p>{h(profile['assistance'])}</p>"
    s += table(["Assumption", "Effect / share"], [(k, f"{v:+.2f}") for k, v in drivers.items()])
    s += "<p>Compare the close with the stressed bear floor and bull ceiling. Crossing a stressed endpoint can change the classification.</p></section>"
    s += f"<section><h2>Claim uncertainty</h2><p>{h(r['uncertainty']['assumption'])}</p><p>Joint cash stress USD {r['uncertainty']['combined_cash']:.5f} per share. Extra shares {r['uncertainty']['additional_shares']:,}.</p></section>"
    for key in ("bear", "base", "bull"):
        p = r["paths"][key]
        yearly = table(
            ["Year", "Opening", "Charge", "Earnings", "Net payout", "Closing", "Residual", "PV"],
            [
                [y["t"]]
                + [
                    f"{y[k] / 1e6:,.1f}"
                    for k in (
                        "opening",
                        "charge",
                        "earnings",
                        "payout",
                        "closing",
                        "residual",
                        "pv",
                    )
                ]
                for y in p["years"]
            ],
        )
        s += details(
            f"{key.title()} · fiscal {money(p['value'])} · hurdle {p['rate']:.1%}",
            f"<p>USD millions · {h(p['continuation'])} · discounted continuation {p['pv_tail'] / 1e6:,.1f}</p>"
            + yearly,
        )
    a = r["statement"]
    e = r["earnings"]
    s += f"<section><h2>Evidence</h2><p>Fiscal close {e['end']} · filed {a['filed']} · usable {e['available']} · observed {h(e['observed'])}</p><p>{h(r['proxy']['rationale'])}</p><p>{h(r['proxy']['adjustment'])}</p>"
    for name, url in [
        ("Annual filing", a["url"]),
        *((k, v["url"]) for k, v in r["proxy"]["terms"]["references"].items()),
    ]:
        if url.startswith("https://www.sec.gov/Archives/"):
            s += f'<a href="{h(url)}" rel="noreferrer">{h(name)}</a> &nbsp; '
    return s + "</section>"


def render(r):
    s = f"""<!doctype html><html lang="en"><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>{h(r["symbol"])} · {h(r["cutoff"])}</title><style>{STYLE}</style>
<main><header><small>LOCAL RESEARCH / COMMON EQUITY</small>
<h1>{h(r["symbol"])} · {h(r["cutoff"])}</h1>
Requested {h(r["requested"])} · achieved {h(r["achieved"])} · {h(r["status"])}
<p>Private research only. No purchase decision or personal margin.</p></header>"""
    s += body(r)
    for title, lines in [
        ("Limits and next evidence", r["warnings"]),
        ("Since previous assessment", r.get("changes", [])),
    ]:
        s += (
            f'<section class="warn"><h2>{title}</h2>'
            + "".join(f"<p>{h(line)}</p>" for line in lines)
            + "</section>"
        )
    return (
        s
        + details(
            "Full assessment and fact references",
            "<pre>" + h(json.dumps(r, indent=2, ensure_ascii=False)) + "</pre>",
        )
        + "</main></html>"
    )
