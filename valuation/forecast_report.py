"""Shared narrative and statement-style schedules for the opt-in equity thesis."""

from decimal import Decimal as D

from .purchase import VALUES
from .report import h, table


def lines(result):
    s = result["snapshot"]
    f = result["forward"]
    stop = s["identity"]["cutoff"]
    if "legacy_arithmetic" in f and f["legacy_arithmetic"] is None:
        yield "Legacy experiment unavailable. Review its separate award and terminal assumptions."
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
    if f.get("economics"):
        yield from economics(result)
    yield from scenario_lines(f)


def economics(result):
    f = result["forward"]
    z = f["awards"]
    c = f["counterfactuals"]
    yield f"Annual awards · {z['grants']:,} grants, {z['vested']:,} vested, {z['forfeited']:,} forfeited, {z['espp']:,} employee purchases. Hold net issuance at {f['inputs']['issued']:,} shares annually. No assumed exact count of tax shares."
    yield f"Retirement debit USD {z['debit']:,}, program USD {z['program']:,}, withholding about USD {D(z['withholding']):,.0f}. Signed difference USD {D(z['difference']):,.0f}. Using the blended cost instead gives ${D(c['blended']):.2f} per share."
    yield f"Base sensitivity to incremental returns · hurdle ${D(c['hurdle']):.2f}, growth cap ${D(c['cap']):.2f}. Linear fade over {f['economics']['fade_years']} years after explicit growth. Rate comparisons hold explicit years fixed and reset terminal charges."
    if f["financing"]:
        funds = f["financing"]
        debt = result["effects"]["financing"]
        stub = funds["schedule"][0]
        yield f"Senior unsecured USD debt issued {debt['settled']}. Face {debt['face']:,}, before other costs {debt['before']:,}, estimated net {D(debt['net']):,.0f}. Pro forma debt {debt['debt'][0]:,} to {debt['debt'][1]:,}. Common book unchanged at issuance."
        yield f"Annual fixed coupons {D(debt['fixed_coupon']):,.0f}. Floating observation begins {debt['observation_start']}. Assume a flat {D(funds['reset']):.3%} compounded benchmark before spreads. No observed SOFR fixing used."
        yield f"Accrual through the decision boundary (end excluded) · {funds['accrual_days'][0]} fixed 30/360 and {funds['accrual_days'][1]} floating actual/360 days. Stub USD, fixed {D(stub['fixed']):,.0f}, floating {D(stub['floating']):,.0f}, amortization {D(stub['amortization']):,.0f}, proceeds income {D(stub['income']):,.0f}. Net {D(stub['net']):,.0f} after tax at {D(funds['tax']):.2%}."
        yield f"Idle proceeds ${D(c['idle']):.2f} vs higher reset ${D(c['higher_reset']):.2f} per share. Both reset and deployment are scenarios. No refinancing assumed."
    for key, src in result["effects"]["sources"].items():
        yield f"{key.capitalize()} · {src['acc']} · available {src['day']} · {src['name']}"


def scenario_lines(f):
    for name in VALUES:
        p = f["paths"][name]
        if "fade" in p:
            yield f"{name.capitalize()} · finite fade ${D(p['fade']):.2f} per share."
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
    if result["forward"].get("economics"):
        fields.update(
            withholding="Withholding (deduct)", vested="Vested awards", espp="Employee purchases"
        )
        if result["forward"]["financing"]:
            fields["financing_net"] = "Financing in net income"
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
