"""Private local dashboard. Native disclosures work with scripts disabled."""

import json

from .growth_report import anchors, market, requirements
from .history import encode
from .local_study import metrics
from .report import h, table

STYLE = """
*{box-sizing:border-box}body{margin:0;background:#f2f5f3;color:#163f37;font:16px/1.5 system-ui}
main{max-width:1080px;margin:auto;padding:3vw}h1,h2,h3,p{margin:0 0 .65rem}
h1{font:clamp(1.7rem,4vw,2.8rem)/1.15 Georgia,serif;letter-spacing:-.025em}
header{background:#103a37;color:white;padding:2rem;border-radius:18px}
header p{color:#c2e4dd}small,label,b{font-size:.86rem;font-weight:600}
header small{color:#a0edcc;letter-spacing:.14em}header section{margin-top:.7rem}
nav,summary,.grid{display:flex;gap:.8rem;align-items:center;flex-wrap:wrap}
nav{margin:1.25rem 0;align-items:end}label{display:grid;gap:.25rem;flex:1;min-width:135px}
input,select{background:white;color:inherit;padding:.7rem;font:inherit;min-width:0;width:100%;border:1px solid #afbebc;border-radius:8px}
details{background:white;border-radius:12px;margin-bottom:.65rem;border:1px solid #d8e0de}
summary{cursor:pointer;padding:1rem;list-style:none}summary:before{content:"+";color:#276659;font-size:20px}
details[open]>summary:before{content:"−"}summary::-webkit-details-marker{display:none}
summary strong{flex:1;min-width:90px}span,td{font-variant-numeric:tabular-nums}
.tag{padding:.2rem .6rem;background:#e1f4ed;color:#115246;border-radius:8px;font-size:.85rem}
.muted{background:#f9f0e1;color:#785413}article{padding:1rem;border-top:1px solid #d8e0de}
article,summary{overflow-wrap:anywhere}.grid section{flex:1;background:#edf5f2;padding:.8rem;border-radius:8px}
.grid strong{display:block;font-size:1.3rem}.grid .base{background:#173e37;color:white}
h2,h3{margin-top:1rem}pre{white-space:pre-wrap;overflow-wrap:anywhere;max-height:50vh;overflow:auto;padding:1rem;font-size:13px}
footer{font-size:.9rem;color:#49605b}.scroll{overflow:auto;margin:1rem 0}table{border-collapse:collapse;width:100%;font-size:.9rem}
th,td{text-align:right;padding:.6rem;min-width:90px;border-bottom:1px solid #d8e0de}th{background:#edf5f2}td:first-child{text-align:left}
:focus-visible{outline:3px solid #237bab;outline-offset:3px}[hidden]{display:none!important}
@media(max-width:600px){header{padding:1.2rem}summary{gap:.55rem}summary .date{width:100%;padding-left:1.4rem}
article{padding:.8rem}nav{gap:.6rem}.grid{gap:.4rem}.grid section{min-width:125px}}
"""
SCRIPT = """
const get=id=>document.getElementById(id),items=Array.from(get("results").children);
function update(){
 const sort=get("sort").value;
 const matches=(k,v)=>!get(k).value || get(k).value===v;
 let visible=0;
 const results=get("results");
 items.sort((a,b)=>sort==="name"?a.dataset.name.localeCompare(b.dataset.name):
   Number(b.dataset[sort])-Number(a.dataset[sort]) || Number(b.dataset.order)-Number(a.dataset.order));
 for(const [index,item] of items.entries()){
   const d=item.dataset;
   item.hidden=!(matches("status",d.status)&&matches("date",d.date)&&
     d.name.toLowerCase().includes(get("filter").value.trim().toLowerCase()));
   if(!item.hidden) visible++;
   // A filter change also fires on blur, between pointer down and click.
   // Reparenting a summary during that event cancels the click.
   if(results.children[index]!==item) results.insertBefore(item,results.children[index]);
 }
 get("count").textContent=visible+" assessments shown";
}
document.querySelector("nav").addEventListener("input",update);
document.querySelector("nav").addEventListener("change",update);
update();
"""


def economics(row):
    result = row.get("assessment", {})
    if "anchors" not in result:
        return ""
    s = anchors(result)
    if metrics(row)["full"]:
        s += market(result) + requirements(result)
    for label, value in result.get("reading", {}).items():
        s += f"<p><b>{h(label)}</b> · {h(value)}</p>"
    delta = row.get("change", {})
    bridge = delta.get("bridge", {}).get("rows", [])
    if bridge:
        v = bridge[1]
        s += f"<h3>Change since previous date</h3><p>Anchor {v['anchor']:+.2f} USD per share"
        if v.get("price") is not None and v.get("gap") is not None:
            s += f" · price {v['price']:+.2f} · gap {v['gap']:+.2f}"
        s += (
            "</p><ul>"
            + "".join(f"<li>{h(k)} {val:+.3f}</li>" for k, val in v["parts"].items())
            + "</ul>"
        )
    elif delta:
        s += "<p>" + h(delta.get("limit", "See comparable changes in the evidence.")) + "</p>"
    return s


def filing_notes(row):
    if "catalog_gap" in row:
        return "<p>" + h(row["catalog_gap"]) + "</p>"
    data = row.get("catalog")
    if not data:
        return ""
    s = "<h3>Filing leads · discovery only</h3>"
    if data.get("venue_conflict"):
        s += "<p>Venue conflict at the directory snapshot. Verify the dated exchange and corporate actions before reuse.</p>"
    if data["incomplete"]:
        s += "<p>Outside the archive window. More recent filings and amendments may be missing.</p>"
    s += f"<p>From {h(data['since'])} through the day before the earlier of the decision and {h(data['snapshot'])}. {data['amendments']} amendments to check. {data['unconfirmed']} unconfirmed clocks.</p>"
    for name, doc in sorted(data["reports"].items()):
        clock = doc["available"] or "unconfirmed"
        s += f"<p><b>{h(name)} · {h(doc['end'])}</b> · filed {h(doc['filed'])} · availability {h(clock)} · {h(doc['acc'])}</p>"
    return (
        s
        + "<p>"
        + h(data["credit"])
        + " See the trace for source and timestamp provenance. No statement amounts or claim verification from this index.</p>"
    )


def screen_notes(row):
    if "screen_gap" in row:
        return "<p>" + h(row["screen_gap"]) + "</p>"
    data = row.get("screen")
    if not data:
        return ""
    s = "<h3>Issuer screen · separate from valuation</h3>"
    s += f"<p>{h(data['attribution'])} Available from {h(data['available'])}.</p>"
    if data.get("conflict"):
        return (
            s + "<p>Conflicting observations across listings. Review the original statements.</p>"
        )
    if len(data["lines"]) > 1:
        s += "<p>Repeated issuer facts across listings. Verify each claim separately.</p>"
    s += "<p>Assets less liabilities and equity · " + h(data["balance"])
    if "difference" in data:
        s += f" · USD {h(data['difference'])}"
    s += ". Check minority interests, temporary equity and scope before using common book.</p>"
    if data.get("nonpositive"):
        s += "<p>Nonpositive annual income. Review loss persistence and taxes before forecasting.</p>"
    s += "<p>Period ends alone cannot establish identical durations. Annual cash differences exclude other investment needs. No trailing sum, common allocation or share conversion inferred.</p>"
    for key, value in data["diagnostics"].items():
        fmt = f"{float(value):.2%}" if key.endswith("/ sales") else "USD " + h(value)
        s += f"<p>{h(key)} · {fmt}</p>"
    rows = [
        [k, v["period"], v["end"], v["unit"], v["value"]] for k, v in data["observations"].items()
    ]
    s += table(["Field", "Span", "End", "Unit", "Reported by screen"], rows)
    return s


def capital_notes(row):
    if "capital_gap" in row:
        return "<p>" + h(row["capital_gap"]) + "</p>"
    data = row.get("capital_review")
    if not data:
        return ""
    actual, stress, required = data["reported"], data["projected"], data["required_pct"]
    return f"""<h3>Bank capital · assisted review</h3>
    <p>Federal Reserve · {h(data["legal_name"])} · requirements table 1, p. {data["page"]}</p>
    <p>Reported {actual["as_of"]} · common equity tier 1 (CET1) {actual["cet1_pct"]}% ·
    standardized risk-weighted assets USD {actual["standardized_rwa_usd_bn"]} billion.</p>
    <p>Required CET1 at the review date · {required["minimum"]}% minimum +
    {required["stress_buffer"]}% stress buffer + {required["surcharge"]}% surcharge =
    <b>{required["total"]}%</b>.</p>
    <p>Hypothetical severe stress · CET1 low {stress["minimum_pct"]}% ·
    starting ratio less low {stress["decline_pp"]} percentage points · end {stress["ending_pct"]}%.
    Projected net interest income across the stress horizon USD {stress["net_interest_usd_bn"]} billion.</p>
    <p>The starting balance predates the decision. The stress path measures a scenario.
    Neither establishes current surplus, common book or distributable earnings.</p>"""


def card(i, row):
    name = h(row["input"])
    date = row["cutoff"]
    m = metrics(row)
    result = row.get("assessment", {})
    state = "conditional" if m["conditional"] else row["status"]
    if m["anchors"] and not m["full"] and not m["conditional"]:
        state = "anchor only"
    status = h(state)
    grade = m["tier"]
    growth = result["market"]["rows"][1]["growth"] if m["growth"] else None
    label = f"{growth:.2%} implied" if growth is not None else "Growth withheld"
    s = f"""<details data-name="{name}" data-date="{date}" data-status="{status}"
        data-order="{-i}" data-growth="{growth if growth is not None else -2}">
        <summary><strong>{name}</strong><span class="date">{date}</span>
        <span class="tag {"" if m["growth"] else "muted"}">{status} · {grade}</span>
        <span>{label}</span></summary><article>"""
    note = row["onboarding"]
    s += f"<h2>{name} · {date}</h2><p>{h(row.get('review', {}).get('issuer', ''))} · {h(note['route'])}</p>"
    timing = row.get("timing", {})
    if timing:
        s += (
            "<p>"
            + " · ".join(
                f"{k} {h(timing[k])}"
                for k in ("period", "available", "acquired", "decision", "session")
                if timing.get(k)
            )
            + "</p>"
        )
    s += economics(row)
    s += capital_notes(row)
    s += screen_notes(row)
    s += filing_notes(row)
    listing = row.get("listing_review")
    if listing:
        s += "<h3>Listing leads · unverified</h3>"
        for field, label in (
            ("claim_lead", "Claim"),
            ("ratio_lead", "Ordinary shares per receipt"),
            ("basis_lead", "Reporting basis"),
            ("quote_lead", "Quote currency"),
        ):
            if listing[field] is not None:
                s += f"<p>{label} · {h(str(listing[field]))}</p>"
        s += (
            "<ul>"
            + "".join(f"<li>{h(question)}</li>" for question in listing["questions"].values())
            + "</ul>"
        )
    for msg in result.get("warnings", []):
        s += "<p>" + h(msg) + "</p>"
    if row.get("related"):
        s += (
            "<p>Possible exposure overlap with "
            + h(", ".join(row["related"]))
            + ". Confirm dated ownership and eliminations before aggregation.</p>"
        )
    elif row.get("overlap_check"):
        s += "<p>Check for overlapping claims before aggregation.</p>"
    s += "<h3>What to check next</h3>"
    for msg in dict.fromkeys(
        [row.get("gap"), row.get("listing_gap"), note["next"], note["risk"], *note.get("tests", [])]
    ):
        if msg:
            s += f"<p>{h(msg)}</p>"
    s += f'<details><summary>Evidence and calculation trace</summary><pre tabindex="0">{h(json.dumps(row, indent=2, ensure_ascii=False))}</pre></details>'
    return s + "</article></details>", state


def render(report):
    # Cached snapshots read in canonical key order. Use the same order on first display.
    report = json.loads(encode(report))
    cards, states = zip(*(card(i, row) for i, row in enumerate(report["rows"])), strict=True)

    def options(values):
        return "".join(f"<option>{h(x)}</option>" for x in values)

    stats = "".join(
        f"<section><b>{d}</b> · {c['requested']} requested · {c['identified']} identified · {c['anchors']} anchors · {c['full']} compared · {c['growth']} growth results</section>"
        for d, c in report["coverage"].items()
    )
    raw = encode(report).replace("<", r"\u003c")
    return f"""<!doctype html><html lang="en"><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; connect-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; base-uri 'none'; form-action 'none'">
<title>Growth requirements · Local research</title><style>{STYLE}</style>
<main><header><small>PRIVATE RESEARCH / OFFLINE</small>
<h1>What growth does the price require?</h1>
<p>Compare residual earnings with the business history at a 10% hurdle. Indicative only.</p>{stats}</header>
<nav aria-label="Review controls"><label>Find a ticker<input id="filter" type="search"></label>
<label>Decision date<select id="date"><option value="">All dates</option>{options(report["dates"])}</select></label>
<label>Evidence status<select id="status"><option value="">All statuses</option>{options(sorted(set(states)))}</select></label>
<label>Order<select id="sort"><option value="order">Saved order</option><option value="name">Ticker</option><option value="growth">Highest growth</option></select></label></nav>
<p id="count" aria-live="polite"></p><p>A · corroborated &nbsp; B · single source &nbsp; C · scenario &nbsp; D · unavailable</p>
<div id="results">{"".join(cards)}</div>
<footer>Review the latest eligible filing and distribution rights before interpreting a price. No investment verdict.</footer></main>
<script type="application/json" id="study">{raw}</script><script>{SCRIPT}</script></html>"""
