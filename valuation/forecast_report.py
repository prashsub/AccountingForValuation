"""Shared narrative and statement-style schedules for the opt-in equity thesis."""

from decimal import Decimal as D

from .purchase import VALUES
from .report import h, table


def lines(result):
    s = result["snapshot"]
    f = result["forward"]
    stop = s["identity"]["cutoff"]
    if result.get("status") == "experiment":
        yield f"Arithmetic experiment only at {stop} · USD per share. No supported estimate."
        yield result["recovery"]
    elif result["model"]:
        yield f"Conditional common value at {stop} · estimated bridge of {s['distribution']['days']} days from {s['period']}. USD per share."
        yield f"Cover at {s['stock']['date']} · {s['stock']['shares']:,} shares. The opening book at the decision date is an estimate."
    else:
        yield f"Retrospective at {s['period']} only · post-declaration claim, USD per share. Unavailable at that date. Comparison at {stop} withheld."
    yield " · ".join(f"{name.capitalize()} ${D(f['paths'][name]['value']):,.2f}" for name in VALUES)
    yield "Analyst experiment pending review. The range is conditional and is not a confidence interval."
    if result.get("effects"):
        terms = result["effects"]["plan"]
        yield f"Plan approved {terms['approved']} and effective {terms['effective']}. New grant capacity {terms['capacity']:,} shares plus eligible carryovers. No issuance on approval. Withheld shares cannot be recycled."
    d = s["distribution"]
    yield f"Declared, record, scheduled payment · {' / '.join(d['dates'])}. USD {d['per_share']} per share. Note {d['note']:,}, equity {s['declared']:,}, cash paid {s['paid']:,} USD. No second deduction."
    yield f"Reinvestment · retained {D(f['retention']):.2%} of economic earnings. Observed return proxy {D(f['observed_return']):.2%}, comparable adjusted growth {D(f['recent_growth']):.2%}. Additional downside loss USD {D(f['stress']):,.0f}."
    for k in (
        "class_scope",
        "persistence",
        "events",
        "distributions",
        "awards",
        "financing",
        "reinvestment",
        "uncertainty",
    ):
        yield result["review"][k]
    yield from scenario_lines(f)


def scenario_lines(f):
    for name in VALUES:
        p = f["paths"][name]
        yield f"{name.capitalize()} · {D(p['rate']):.2%} equity hurdle, {D(p['increment']):.2%} incremental return. Book ${D(p['opening_per_share']):.2f} plus explicit residuals ${D(p['explicit_pv']):.2f} plus {p['terminal']} premium ({D(p['terminal_fraction']):.2%} of value). Distribution check ${D(p['distribution_value']):.2f}."
        yield (
            f"Expiry ${D(p['expiry']):.2f} vs flat residual ${D(p['persistent']):.2f}. Fixed path · "
            + ", ".join(
                f"{D(rate):.2%} gives ${D(value):.2f}" for rate, value in p["sensitivity"].items()
            )
        )


def schedules(result):
    fields = {
        "opening": "Opening book",
        "earnings": "Net income",
        "issues": "Issue proceeds",
        "compensation": "Compensation credit",
        "other": "Other capital",
        "repurchases": "Repurchases (deduct)",
        "dividends": "Dividends (deduct)",
        "closing": "Closing book",
        "owner_earnings": "Economic earnings",
        "reinvested": "Retained",
        "charge": "Capital charge",
        "residual": "Residual earnings",
        "shares_in": "Opening shares",
        "issued": "Issued shares",
        "retired": "Retired shares",
        "shares_out": "Closing shares",
    }
    for name in VALUES:
        p = result["forward"]["paths"][name]
        periods = ([p["stub"]] if p["stub"] else []) + p["years"]
        headings = [name.capitalize()] + [
            f"Year {r['year']}" if "year" in r else "Stub" for r in periods
        ]
        yield (
            headings,
            [
                [label] + [f"{D(r[k]) / 1000000:,.2f}" for r in periods]
                for k, label in fields.items()
            ],
        )


def render(result):
    paragraphs = list(lines(result))
    return (
        "<h3>Residual earnings · scenario range</h3>"
        + "".join(f"<p>{h(x)}</p>" for x in paragraphs[:3])
        + "<details><summary>Assumptions, uncertainty and annual rolls</summary>"
        + "".join(f"<p>{h(x)}</p>" for x in paragraphs[3:])
        + "<p>USD and shares in millions. Repurchases include the cost of offsetting issuance. Each stub starts after the recorded declaration. No directional OCI forecast.</p>"
        + "".join(table(headings, rows) for headings, rows in schedules(result))
        + "</details>"
    )
