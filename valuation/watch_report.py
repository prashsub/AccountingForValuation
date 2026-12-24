"""Offline HTML and JSON. All amounts, classifications and reasons come from pinned views."""

from collections import Counter
from decimal import Decimal

from .assessment import decode
from .history import digest, encode
from .report import h, table
from .review import atomic

STYLE = """
*{box-sizing:border-box}
body{margin:0;background:#f4f5ef;color:#152f2b;font:16px/1.5 system-ui,sans-serif;font-variant-numeric:tabular-nums}
main,header>div{max-width:1160px;margin:auto;padding:28px}
header{background:#113b34;color:white;border-top:6px solid #b5d578}
header small{color:#d5ebc6}h1{font:normal clamp(32px,4vw,50px)/1.15 Georgia,serif;margin:.4em 0}
h2{font-size:20px}h3{margin:18px 0 6px;font-size:16px}
p{margin:6px 0 10px}small{color:#48615d}code{font-size:12px;overflow-wrap:anywhere}
.controls,.tags{display:flex;gap:14px;flex-wrap:wrap;align-items:center}
.controls{margin-bottom:20px}.controls span{margin-left:auto}
.tags span{padding:5px 12px;border:1px solid #62847f;border-radius:6px}
select{padding:8px;border-radius:6px;border:1px solid #64807b;font:inherit;color:inherit;background:white}
details{margin:10px 0;border:1px solid #cedbd3;border-radius:12px;background:white}
summary{cursor:pointer;display:grid;grid-template-columns:1.1fr 1.25fr 1.3fr 1fr 1.4fr 18px;gap:12px;padding:20px;align-items:center}
summary:hover{background:#edf6ec;border-radius:12px}summary::after{content:"+";font-size:22px}
details[open] summary::after{content:"−"}summary::-webkit-details-marker{display:none}
summary small,summary b{display:block}summary b{font-size:18px}
.recovery{grid-column:1/-1;background:#fff6e6;padding:7px 10px;border-radius:5px;color:#67400b}
@media(min-width:841px){summary::after{grid-column:6;grid-row:1}}
.badge{color:#824307;background:#fff2db;border-radius:4px;padding:2px 6px;font-size:13px}
[data-status=priced] .badge{color:#155245;background:#d8efe7}
[data-status=failed] .badge{color:#8f2733;background:#fce5e5}
.inside{border-top:1px solid #dae3de;margin:0 20px;padding:6px 0 18px}
.grid{display:grid;grid-template-columns:1fr 1fr;gap:24px}.grid>*{min-width:0}
table{width:100%;border-collapse:collapse;font-size:14px}td,th{text-align:right;padding:8px 4px;border-bottom:1px solid #dbe5df}
th:first-child,td:first-child{text-align:left}th{color:#34544d}
:focus-visible{outline:3px solid #1462bd;outline-offset:3px}
[hidden]{display:none}footer{font-size:14px;padding:20px 0}
@media(max-width:840px){
header>div,main{padding:18px 14px}.controls{gap:8px}.controls span{width:100%}
summary{grid-template-columns:1fr 1fr;position:relative;padding:16px;gap:10px}
summary::after{position:absolute;right:12px;top:10px}summary span:first-child{grid-column:1/-1}
summary span:first-child b{display:inline;margin-right:10px}summary span{min-width:0}
.grid{display:block}.inside{margin:0 15px}td,th{font-size:13px}.tags{gap:6px}
}
body{overflow-wrap:anywhere}summary{list-style:none}
"""
SCRIPT = """
const list=document.querySelector('#rows'), statusFilter=document.querySelector('#filter'),
order=document.querySelector('#sort'), rows=Array.from(list.querySelectorAll('details'));
function update(){
 const key=order.value;
 rows.sort((a,b)=>a.dataset[key].localeCompare(b.dataset[key])||a.dataset.symbol.localeCompare(b.dataset.symbol));
 for(const row of rows){
 row.hidden=statusFilter.value!=='all' && row.dataset.status!==statusFilter.value;
 list.append(row);
 }
 document.querySelector('#visible').textContent=rows.filter(r=>!r.hidden).length+' of '+rows.length+' shown';
}
statusFilter.onchange=update;order.onchange=update;update();
"""


def money(x, signed=False):
    if x is None:
        return "—"
    return format(Decimal(x), "+,.2f" if signed else ",.2f")


def detail(row):
    v = row["view"]
    prior = row["previous"]
    delta = v["change"]
    status = v["status"]
    values = v["grid"]
    estimates = [Decimal(x["value"]) for x in values]
    low_high = f"{money(min(estimates))} – {money(max(estimates))}" if estimates else "—"
    driver = delta["driver"] or ("First assessment" if values else v["reason"])
    recovery = f'<span class="recovery">{h(v["recovery"])}</span>' if v["recovery"] else ""
    parts = [
        f"""<details data-symbol="{h(v["symbol"])}" data-status="{h(status)}">
    <summary><span><b>{h(v["symbol"])}</b><span class="badge">{h(status)}</span></span>
    <span><small>Value change</small><b>{money(delta["value"], True)}</b><small>{h(driver)}</small></span>
    <span><small>Raw close · {h(v["price_date"] or "unavailable")}</small><b>{money(v["price"])}</b><small>Move {money(delta["price"], True)}</small></span>
    <span><small>Value · USD</small><b>{money(v["value"])}</b><small>Premium {money(v["premium"], True)}</small></span>
    <span><small>Rate scenarios</small><b>{low_high}</b><small>Filed period {h(v["period"] or "unknown")}</small></span>{recovery}</summary>
    <div class="inside"><h3>What changed</h3>"""
    ]
    if prior:
        parts.append(
            f"<p>Last successful comparison base · {h(prior['cutoff'])} · value {money(prior['value'])} · close {money(prior['price'])}</p>"
        )
        if values and v.get("attribution"):
            bridge = v["attribution"]
            parts.append("<p>Changes · " + h(", ".join(bridge["drivers"]) or "unchanged") + "</p>")
            parts.append(
                table(
                    ["Ordered effect", "USD per share"],
                    [
                        [label, money(bridge["effects"][label], True)]
                        for label in bridge["drivers"]
                        if label in bridge["effects"]
                    ]
                    + [
                        ["Remainder", money(bridge["remainder"], True)],
                        ["Total value change", money(delta["value"], True)],
                        ["Separate close move", money(delta["price"], True)],
                    ],
                )
            )
            parts.append(
                "<p>Effects use the current model. Later steps include interactions. Remainder includes model differences and rounding. Technical changes include new receipts.</p>"
            )
        if values:
            changes = [
                [label, prior["assumptions"][k], v["assumptions"][k]]
                for k, label in (
                    ("profit", "Operating profit"),
                    ("tax", "Tax fraction"),
                    ("rate", "Required return fraction"),
                    ("adjustment", "Judgment"),
                    ("capital", "Invested capital"),
                    ("debt", "Borrowings"),
                    ("cash", "Liquid assets"),
                    ("shares", "Ending shares"),
                    ("days", "Days to close"),
                )
                if prior["assumptions"][k] != v["assumptions"][k]
            ]
            parts.append(
                table(["Input", "Previous", "Current"], changes)
                if changes
                else "<p>Forward inputs unchanged.</p>"
            )
    else:
        parts.append("<p>No prior successful assessment at this cutoff.</p>")
    if v["reason"]:
        parts.append(f"<p>Reason code · <code>{h(v['reason'])}</code></p>")
    if values:
        a = v["assumptions"]
        parts.append(
            '<div class="grid"><section><h3>Reconciled methods · USD per ending share</h3>'
        )
        parts.append(
            table(
                ["Rate", "Residual", "FCFF"],
                [
                    [f"{Decimal(x['rate']):.1%}", money(x["value"]), money(x["cash_value"])]
                    for x in values
                ],
            )
        )
        parts.append(f"<p>Central value before display rounding · {h(v['value'])}</p>")
        parts.append(
            "<p>Positive premium means the close exceeds the reference. The range varies only the rate. Both methods share one forecast.</p></section>"
        )
        implied = money(v["implied_nopat"])
        parts.append(f"""<section><h3>What the price implies</h3>
        <p>Constant annual after-tax operating income · {implied} USD millions.</p>
        <p>Operating profit {money(a["profit"])} · tax {Decimal(a["tax"]):.1%} · hurdle {Decimal(a["rate"]):.1%}. Two flat years, zero growth and no new investment thereafter. All liquid assets count toward common equity.</p>
        <p>Judgment entries {v["judgment_count"]} · pretax effect {money(a["adjustment"], True)} USD millions. {"Assisted" if v["judgment_count"] else "Unaided"}.</p>
        <p>Shares in millions · ending {money(a["shares"])}, basic {money(a["basic"])}, diluted {money(a["diluted"])}.</p>
        </section></div>""")
        if v.get("judgments"):
            parts.append("<h3>Judgment history · pretax USD millions</h3>")
            parts.append(
                table(
                    ["Entry", "Effective", "Recorded", "Replaces", "Effect"],
                    [
                        [
                            i,
                            x["effective"],
                            x["recorded"],
                            x["replaces"] or "—",
                            money(x["effect"], True),
                        ]
                        for i, x in enumerate(v["judgments"], 1)
                    ],
                )
            )
    parts.append(f"""<h3>Evidence and replay</h3>
      <p>Accession {h(v["filing"] or "unavailable")} · eligible {h(v["available"] or "unknown")} · cutoff {h(v["as_of"])}</p>
      <small>Policy {h(v["policy"])} · assessment</small> <code>{h(v["id"])}</code></div></details>""")
    return "".join(parts)


def render(batch):
    rows = batch["rows"]
    for item in rows:
        decode(encode(item["view"]))
        if item["previous"]:
            decode(encode(item["previous"]))
    label = "Synthetic demonstration" if batch["synthetic"] else "Historical research · private"
    badges = "".join(f"<span>{n} {h(k)}</span>" for k, n in sorted(batch["counts"].items()))
    options = "".join(
        f'<option value="{h(k)}">{h(k.title())}</option>' for k in sorted(batch["counts"])
    )
    return f"""<!doctype html><html lang="en"><head><meta charset="utf-8">
    <meta name="viewport" content="width=device-width, initial-scale=1">
    <title>Annual watchlist · {h(batch["cutoff"])}</title><style>{STYLE}</style></head>
    <body><header><div><small>ACCOUNTING FOR VALUATION &nbsp; / &nbsp; {label}</small>
    <h1>What changed since the last filing?</h1>
    <p>Through {h(batch["cutoff"])} · Historical closes · USD per ending share</p>
    <div class="tags">{badges}</div></div></header>
    <main><nav aria-label="Watchlist controls" class="controls">
    <label for="filter">Status</label><select id="filter"><option value="all">All</option>{options}</select>
    <label for="sort">Sort by</label><select id="sort"><option value="symbol">Ticker</option><option value="status">Status</option></select>
    <span id="visible" aria-live="polite"></span></nav>
    <h2>Annual assessments · {batch["counts"].get("priced", 0)} of {len(rows)} priced</h2><p>Open a company for its assumptions and evidence. A dash means unavailable.</p>
    <div id="rows">{"".join(detail(x) for x in rows)}</div>
    <footer>Local scenario analysis only. No recommendation. Changes compare the previous successful run, including quote-only refreshes. No dividends in price moves.<br>
    <code>{h(batch["id"])}</code></footer></main><script>{SCRIPT}</script></body></html>"""


def publish(folder, rows):
    counts = dict(Counter(x["view"]["status"] for x in rows))
    data = dict(
        schema="annual-report-1",
        rows=rows,
        counts=counts,
        cutoff=rows[0]["view"]["cutoff"],
        synthetic=rows[0]["view"]["synthetic"],
    )
    # A retry may use fewer stages, while the displayed assessment IDs remain unchanged.
    data["id"] = digest([data["schema"], [x["view"]["id"] for x in rows]])
    page = render(data)
    atomic(folder / "annual.json", encode(data))
    atomic(folder / "annual.html", page)
    print((folder / "annual.html").resolve())
    print(", ".join(f"{n} {s}" for s, n in sorted(counts.items())))
    for row in rows:
        v = row["view"]
        if v["reason"]:
            print(v["symbol"], v["reason"], v["recovery"])
