"""Static, local report. All user text is escaped before interpolation."""

from html import escape

from .evidence import evidence
from .history import encode


def h(x):
    return escape(str(x))


def money(x):
    return "—" if x is None else ("−" if x < 0 else "") + f"${abs(x):,.2f}"


def pct(x):
    return "—" if x is None else f"{x:.2%}".replace("-", "−")


def table(headings, rows):
    head = "".join(f'<th scope="col">{h(k)}</th>' for k in headings)
    body = "".join("<tr>" + "".join(f"<td>{h(c)}</td>" for c in row) + "</tr>" for row in rows)
    return f'<div class="scroll" tabindex="0"><table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table></div>'


def change_table(r):
    """One table. Show the ordered bridge separately from the non-additive diagnostics."""
    inputs = r["reported"]
    lines = []

    def pp(value):
        if value is None:
            return "—"
        return f"{value * 100:+.2f} pp" if abs(value) >= 0.00005 else "0.00 pp"

    def dollars(value):
        if value is None:
            return "—"
        return money(value if abs(value) >= 0.005 else 0)

    def display(value):
        if isinstance(value, (float, int)):
            return money(value)
        return "—" if value is None else value

    for key, label in [
        ("previous", "Since previous run"),
        ("since_start", "From initial reported case"),
    ]:
        bridge = r["attribution"].get(key)
        if not bridge or (key == "since_start" and bridge == r["attribution"].get("previous")):
            continue
        for step in [
            *bridge["steps"],
            *[bridge[k] for k in ("interaction", "rounding", "residual", "total") if k in bridge],
        ]:
            field = {"quote": "Price", "e1": "Year 1 EPS", "e2": "Year 2 EPS"}.get(
                step["input"], step["input"]
            )
            lines.append(
                [
                    label,
                    field,
                    step["reason"],
                    display(step["before"]),
                    display(step["after"]),
                    dollars(step["premium_change"]),
                    pp(step["growth_change"]),
                ]
            )
    parts = [
        f"""<h3>What changed?</h3>
<p>Common equity · {h(inputs["source_id"])} · available {h(inputs["available"])}.
Other claims · {h(r["claim_state"])}. Ending shares {h(inputs["ending_shares"])} for book.
Diluted average {h(inputs["diluted_shares"])} for EPS checks only.</p>
<p>Current price less flat residual value <b>{money(r.get("premium"))}</b> · implied growth <b>{pct(r.get("growth"))}</b>.</p>
<p>Premium means price less flat residual value. Apply the quote first, then year 1 and year 2 earnings.
Each block is a separate comparison. Interaction is included in the steps and measures the difference from changing each input alone.
Growth changes use percentage points. A dash means no comparable inference.</p>"""
    ]
    parts.append(
        '<div class="bridge">'
        + table(
            ["Comparison", "Input", "Reason", "Before", "After", "Δ premium", "Δ growth"], lines
        )
        + "</div>"
    )
    if r["decisions"]:
        parts.append(
            "<p>Reviewed history · "
            + " → ".join(
                h(d["id"])
                + " ("
                + h(d["field"])
                + ", "
                + h(d["author_role"])
                + ", "
                + h(d["recorded"])
                + ")"
                for d in r["decisions"]
            )
            + "</p>"
        )
    return "".join(parts)


def detail(r):
    q = r.get("quote", {})
    parts = [
        f"<p>Close · {money(q.get('close'))} · {h(q.get('date', 'unavailable'))} · {h(q.get('provider', ''))} {h(q.get('basis', ''))}</p>"
    ]
    if "prior" in r and r["changes"] != ["No change"]:
        prior = r["prior"]
        parts.append(
            f"<p>Previous · {h(prior['status'])} · close {money((prior['quote'] or {}).get('close'))} · reference {money(prior['reference'])}</p>"
        )
    if "attribution" in r:
        parts.append(change_table(r))
    parts.append(evidence(r, money, pct, table))
    if "projection" in r:
        p = r["projection"]
        parts.append(f"""<h3>What the price assumes</h3>
<p>At {pct(p["rate"])} required return, book {money(p["book"])} + explicit residuals
{money(sum(y["pv"] for y in p["years"]))} + flat tail today {money(p["pv_tail"])} =
<strong>{money(p["value"])}</strong>. Price less this reference is {money(r.get("premium"))}.</p>
<p>Implied annual residual growth from year 3 is <strong>{pct(r.get("growth"))}</strong>.
The two earnings forecasts and hurdle stay fixed. Search interval −50% to 20%, strictly below the hurdle.</p>
<p>In a separate calculation, setting growth to zero implies a return of <strong>{pct(r.get("flat_return"))}</strong> at the observed price. The return search spans 1% to 40%.</p>
<p>Flat residual reference {money(p["value"])} · margin of safety {pct(r.get("comparison", {}).get("margin"))} · upside {pct(r.get("comparison", {}).get("upside"))}.
<br>Low scenario {money(r["low"])} · margin of safety {pct(r.get("comparison", {}).get("low_margin"))}.<br>Review threshold {money(r["review"])} uses {pct(r["policy"]["cushion"])} below the lowest scenario.
A close above {money(r["high"])} exceeds all scenarios.</p>
<h3>Forecast · USD per constant share</h3>""")
        parts.append(
            table(
                ["Year", "Open", "EPS", "Net paid", "Close", "Residual", "PV"],
                [
                    [y["t"]]
                    + [
                        money(y[k])
                        for k in ("opening", "earnings", "payout", "closing", "residual", "pv")
                    ]
                    for y in p["years"]
                ],
            )
        )
        parts.append(f"""<p>Residual = EPS − hurdle × opening book. At year 2 the residual premium is {money(p["cv"])}.
Discounted distributions plus terminal equity give {money(p["dividend_value"])}.</p>
<h3>Stress test</h3><p>Both earnings and distributions move with the shock. From year 3 residual earnings stay flat or fall to zero. Expiry has no growth parameter. With base forecasts and hurdle its value is {money(r["expiry_projection"]["value"])}. Both cases are conditional.</p>""")
        parts.append(
            table(
                ["Hurdle", "Shock", "EPS 1", "EPS 2", "Flat", "Expires"],
                [
                    [
                        pct(c["rate"]),
                        pct(c["shock"]),
                        *map(money, c["earnings"]),
                        money(c["flat"]),
                        money(c["expire"]),
                    ]
                    for c in r["grid"]
                ],
            )
        )
    if "annual" in r:
        parts.append("<h3>Filing inputs · USD totals · verify common scope</h3>")
        parts.append(
            table(
                ["Period end", "Equity", "Common income", "End shares", "ROE"],
                [
                    [
                        a["end"],
                        money(a.get("book")),
                        money(a.get("income")),
                        a.get("shares", "—"),
                        pct(a.get("roe")),
                    ]
                    for a in r["annual"]
                ],
            )
        )
        for a in r["annual"]:
            if a.get("url", "").startswith("https://www.sec.gov/Archives/"):
                parts.append(f'<a href="{h(a["url"])}">{h(a["end"])} filing</a> ')
        if "ttm" in r:
            parts.append(
                f"<p>Trailing common income to {h(r['ttm']['end'])} · {money(r['ttm']['income'])}. Prior annual plus current YTD less comparable prior YTD.</p>"
            )
        if "scenario" in r:
            s = r["scenario"]
            parts.append(
                f"<p>Historical scenario only · median ROE {pct(s['roe'])} × latest book = {money(s['earnings'])} next year. Margins or capital intensity could change. No rolling forecast.</p>"
            )
    parts.append(
        f"<details><summary>Inputs and audit trail</summary><pre>{h(encode(r))}</pre></details>"
    )
    return "".join(parts)


def card(r):
    price = r.get("quote", {}).get("close")
    name = h(r["security"])
    band = money(r["low"]) + " – " + money(r["high"]) if "low" in r else "—"
    warn = "".join(f'<p class="warn">{h(x)}</p>' for x in r["warnings"])
    scale = ""
    if "growth" in r:
        limit = max(r["high"], price) * 1.05
        lo, hi, spot, ref = [
            100 * x / limit for x in (r["low"], r["high"], price, r["projection"]["value"])
        ]
        scale = f"""<div class="plot" aria-hidden="true"><span style="left:{lo}%;width:{hi - lo}%"></span><b style="left:{ref}%"></b><i style="left:{spot}%"></i></div>
<small>Shaded range · <b>◆ Close {money(price)}</b> · │ Flat residual reference {money(r["projection"]["value"])}</small>"""
    return f"""<article data-name="{name}" data-price="{price or 0}" data-status="{h(r["status"])}" data-growth="{r.get("growth", -1)}">
<div class="row"><div><h2>{name}</h2><small>{h(" · ".join(r["changes"]))}</small></div>
<div><small>Close · {h(r.get("quote", {}).get("date", "—"))}</small>{money(price)}</div><div><small>Conditional range</small>{band}</div>
<div><small>Implied growth</small>{pct(r.get("growth"))}</div><strong>{h(r["status"])}</strong></div>
{scale}{warn}<details><summary>Inspect {name}</summary>{detail(r)}</details></article>"""


STYLE = """
*{box-sizing:border-box}body{background:#f2f4f1;color:#16373a;margin:0;font:16px/1.55 system-ui;font-variant-numeric:tabular-nums}
main{max-width:1100px;margin:auto;padding:clamp(14px,4vw,48px)}
h1{font:normal clamp(32px,5vw,56px) Georgia;margin:10px 0}h2,h3{margin:0}
header{border-top:5px solid #16665c;padding-top:16px}small{display:block;color:#486361;font-size:14px}
nav{display:flex;gap:12px;flex-wrap:wrap;margin:24px 0}select,input{font:inherit;color:inherit;background:white;padding:7px;border:1px solid #849794;border-radius:5px;max-width:100%}
label{max-width:100%}article{background:white;border:1px solid #d3ded9;margin:14px 0;padding:20px;border-radius:10px;overflow-wrap:anywhere}
.plot{height:9px;position:relative;background:#e7eeec;margin:20px 6px 10px;border-radius:6px}
.plot span,.plot b,.plot i{position:absolute;display:block}.plot span{background:#87c3b5;height:100%;border-radius:5px}
.plot b{height:21px;top:-6px;border-left:3px solid #14544f}.plot i{background:#92431f;border:2px solid white;width:15px;height:15px;top:-3px;transform:translateX(-50%) rotate(45deg)}
small b{color:#883917}.row{display:grid;grid-template-columns:1.25fr .8fr 1.5fr 1fr 1fr;gap:14px;align-items:center}
strong,summary,a{color:#075d52}summary{cursor:pointer;font-weight:600;padding:10px 0}
.warn{color:#793911;background:#fff4de;padding:8px 12px;border-left:3px solid #bf7724}
table{border-collapse:collapse;width:100%;white-space:nowrap}td,th{text-align:right;padding:9px;border-bottom:1px solid #d7dddd}th{background:#eaf3ef}
.bridge td:nth-child(-n+3){white-space:normal;text-align:left;min-width:110px}.bridge td:nth-child(3){min-width:190px}
.bridge td{vertical-align:top}.bridge th{white-space:normal;min-width:92px}
.scroll{overflow:auto;margin:12px 0}pre{white-space:pre-wrap;overflow-wrap:anywhere;font-size:14px}
@media(max-width:780px){.row{grid-template-columns:1fr 1fr}.row>div:first-child,.row>strong{grid-column:1/-1}article{padding:14px}nav,label,select,input{width:100%}}
"""
SCRIPT = """
const list=document.querySelector('section'), query=document.querySelector('input'),
filter=document.querySelector('#filter'), order=document.querySelector('#order');
function refresh(){
 const items=Array.from(list.children), k=order.value;
 items.sort((a,b)=>k==='name'?a.dataset.name.localeCompare(b.dataset.name):Number(b.dataset[k])-Number(a.dataset[k]));
 let n=0;
 for(const item of items){
   const d=item.dataset;
   item.hidden=!d.name.toLowerCase().includes(query.value.toLowerCase()) ||
    (filter.value && filter.value!==d.status);
   if(!item.hidden)n++;
   list.append(item);
 }
 document.querySelector('output').textContent=n+' shown';
}
document.addEventListener('input',refresh);refresh();
"""


def render(rows, title):
    options = "".join(f"<option>{h(s)}</option>" for s in sorted({r["status"] for r in rows}))
    return f"""<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Accounting for Value · {h(title)}</title><style>{STYLE}</style>
<main><header><small>ACCOUNTING FOR VALUE &nbsp; / &nbsp; {h(title)} · {h(" / ".join(sorted({r["cutoff"] for r in rows})))}</small>
<h1>What’s priced in?</h1>
<p>{len(rows)} securities · USD per share unless marked. Conditional research only. Review flags use project assumptions.</p></header>
<nav aria-label="Watchlist controls"><label>Find <input type="search" placeholder="Ticker"></label>
<label>Show <select id="filter"><option value="">All statuses</option>{options}</select></label>
<label>Sort <select id="order"><option value="name">Ticker</option><option value="price">Highest price</option><option value="growth">Highest growth</option></select></label></nav>
<output aria-live="polite"></output><section>{"".join(map(card, rows))}</section>
</main><script>{SCRIPT}</script></html>"""
