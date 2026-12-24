"""Retrospective gross cost exclusion and fixed-order two-filing bridge."""

from dataclasses import asdict
from decimal import ROUND_HALF_EVEN, Context, Decimal, localcontext
from math import fsum

from .history import digest
from .judgments import Event, apply
from .model import numbers
from .report import h, table


def decision(frozen, count):
    with localcontext(Context(prec=28, rounding=ROUND_HALF_EVEN)):
        return _decision(frozen, count)


def _decision(frozen, count):
    cfg = frozen["config"]
    s = cfg["statement"]
    numbers(cfg["exclusion"])
    if cfg["exclusion"] <= 0 or not cfg["evidence"] or not cfg["rationale"]:
        raise ValueError("verify the gross operating recovery")
    target = digest(frozen)
    shares = Decimal(str(frozen["statement"]["shares"]))
    rate = Decimal(str(cfg["tax"]))
    gross = Decimal(str(cfg["exclusion"]))
    events = []
    current = Decimal(0)
    for key, sign in [("exclude", -1), ("undo", 1), ("restore", -1)][:count]:
        delta = sign * gross * (1 - rate) * 1000000 / shares
        event = Event(
            key,
            target,
            s["security"],
            "common",
            s["acc"],
            "nopat_adjustment_per_share",
            s["end"],
            cfg["cutoff"],
            None,
            "operating recovery",
            events[-1].id if events else None,
            "USD millions",
            sign * gross,
            current,
            current + delta,
            "pre-tax",
            rate,
            cfg["rationale"],
            cfg["evidence"],
            (),
            True,
        )
        events.append(event)
        current = event.after
    per_share = apply(
        events, opening=Decimal(0), shares=shares, target=target, cutoff=cfg["cutoff"]
    )
    adjustment = sum(e.amount for e in events)
    if per_share != adjustment * (1 - rate) * 1000000 / shares:
        raise ValueError("exclusion does not reconcile")
    return float(adjustment), [
        {k: str(v) if isinstance(v, Decimal) else v for k, v in asdict(e).items() if k != "links"}
        for e in events
    ]


def bridge(first, second, calculate):
    frozen = second["inputs"]
    if frozen["base"]["id"] != first["id"]:
        raise ValueError("wrong frozen baseline")
    for result in (first, second):
        if digest({k: v for k, v in result.items() if k != "id"}) != result["id"]:
            raise ValueError("assessment changed")
    if first["lease"] | {"proxy": True} != second["lease"]:
        raise ValueError("incompatible lease assumptions")
    undo, _ = decision(frozen, 2)
    restore, ledger = decision(frozen, 3)
    if undo != 0 or ledger[:1] != second["ledger"]:
        raise ValueError("failed judgment replay")

    def effects(a, b):
        return scenario_changes(a, b, frozen["config"]["statement"], calculate, undo, restore)

    bounds = {
        name: effects(first["sensitivities"][name], second["sensitivities"][name])
        for name in ("none", "full")
    }
    point = effects(first, second) if first["lease"]["outside"] is not None else dict(change=None)
    prices = [x["inputs"]["config"]["quote"]["close"] for x in (first, second)]
    data = dict(
        schema="operating-comparison-2",
        first=first,
        second=second,
        quote_change=prices[1] - prices[0],
        reversals=ledger,
        sensitivities=bounds,
        **point,
    )
    return dict(data, id=digest(data))


def scenario_changes(first, second, s, calculate, undo, restore):
    def value(e):
        return calculate(e, s["security"], s["end"], e["rate"])[0]["value"]

    start, end = first["economics"], second["economics"]
    current = start
    ordered = {}
    isolated = {}
    for key, fields in [
        (
            "evidence",
            ("operating_assets", "operating_liabilities", "capital", "cash", "debt", "profit"),
        ),
        ("shares", ("shares", "basic", "diluted")),
        ("time", ("days",)),
        ("forecast", ("rate", "tax")),
        ("judgment", ("adjustment",)),
    ]:
        changes = {k: end[k] for k in fields}
        ordered[key] = value(current | changes) - value(current)
        isolated[key] = value(start | changes) - first["value"]
        current = current | changes
    change = second["value"] - first["value"]
    undone = value(dict(end, adjustment=undo))
    restored = value(dict(end, adjustment=restore))
    if current != end or restored != second["value"]:
        raise ValueError("failed economic replay")
    return dict(
        change=change,
        ordered=ordered,
        isolated=isolated,
        unexplained=change - fsum(ordered.values()),
        interaction=change - fsum(isolated.values()),
        undone=undone,
        restored=restored,
    )


def render(report):
    if report["id"] != digest({k: v for k, v in report.items() if k != "id"}):
        raise ValueError("changed comparison")
    parts = [
        '<!doctype html><html lang="en"><meta charset="utf-8"><title>Operating comparison</title>',
        "<style>body{font:16px system-ui;margin:3rem;max-width:72rem}td,th{padding:.5rem;text-align:right;border-bottom:1px solid #ccc}small{overflow-wrap:anywhere}</style>",
        "<h1>Two filing dates</h1><p>Private retrospective scenario · USD per ending share unless indicated. No recommendation.</p>",
        f"<small>{h(report['id'])}</small>",
    ]
    lease = report["first"]["lease"]
    parts.append(
        f"<p>Annual finance lease interest {lease['total']:.6f} USD millions. The trailing period uses the annual proxy. Only interest outside operating profit is deducted.</p>"
    )
    if lease["outside"] is None:
        parts.append(
            "<strong>Lease allocation unresolved. No point estimate. Both endpoints are conditional sensitivities.</strong>"
        )
    else:
        parts.append(
            f"<h2>Reviewed annual allocation · {lease['outside']:.6f} USD millions outside operations</h2>"
        )
        parts.extend(scenario_html(report, None))
    parts.append(
        "<h2>Conditional lease bounds</h2><p>Operating profit in USD millions after judgment and central values per ending share. Flat annual profit, zero net investment, constant terminal return, ACT/365 carry.</p>"
    )
    rows = []
    for date_key in ("first", "second"):
        item = report[date_key]
        rows.append(
            [
                item["inputs"]["config"]["cutoff"],
                *[
                    f"{item['bounds'][key]:.6f}"
                    for key in ("profit_low", "profit_high", "value_low", "value_high", "spread")
                ],
            ]
        )
    parts.append(
        table(
            ["Close date", "Low profit", "High profit", "Low value", "High value", "Spread"], rows
        )
    )
    for label, title in (
        ("none", "No additional deduction"),
        ("full", "Full deduction · prior treatment"),
    ):
        parts.append(f"<h2>Sensitivity · {title}</h2>")
        parts.extend(scenario_html(report, label))
    parts.append(f"<p>{h(report['reversals'][0]['rationale'])}</p></html>")
    return "".join(parts)


def scenario_html(comparison, label):
    report = comparison if label is None else comparison["sensitivities"][label]
    parts = []
    for name in ("first", "second"):
        source = comparison[name]
        item = source if label is None else source["sensitivities"][label]
        cfg = source["inputs"]["config"]
        s = cfg["statement"]
        e = item["economics"]
        parts.extend(
            [
                f"<h2>{h(s['security'])} · {h(cfg['cutoff'])}</h2>",
                f"<p>{h(s['acc'])} through {h(s['end'])} · {e['days']} days to close · assembled {h(cfg['assembled'])}</p>",
                f"<small>{h(source['id'])}</small>",
                f"<p>Reclassified {item['reclassified']:.6f} · operating profit after judgment {item['normalized_profit']:.6f} in USD millions</p>",
                f"<p>Raw close {cfg['quote']['close']:.6f} · {h(cfg['quote']['provider'])} · price less value {item['premium']:.6f}</p>",
                f"<p>Constant after-tax operating income implied by price at {e['rate']:.2%} in USD millions {item['implied_nopat']:.6f}</p>",
                f"<p>Tax {e['tax']:.2%} · operating profit before judgment {e['profit']:.6f} · signed pretax change {e['adjustment']:.6f} in USD millions</p>",
                table(
                    ["Rate", "Residual", "FCFF", "Perpetuity control"],
                    [
                        [f"{r[k]:.6f}" for k in ("rate", "value", "cash_value", "control")]
                        for r in item["grid"]
                    ],
                ),
            ]
        )
    parts.append("<h2>Change per share</h2>")
    parts.append(
        table(
            ["Driver", "Ordered", "Isolated"],
            [
                [k, f"{report['ordered'][k]:.6f}", f"{report['isolated'][k]:.6f}"]
                for k in ("evidence", "shares", "time", "forecast", "judgment")
            ],
        )
    )
    parts.append(
        "<p>Interaction belongs to the isolated view only. Time measures the change in reporting lag. Forecasts assume no net investment or growth.</p>"
    )
    parts.append(
        table(
            ["Check", "USD"],
            [
                [label, f"{(comparison if k == 'quote_change' else report)[k]:.6f}"]
                for k, label in [
                    ("change", "Intrinsic change"),
                    ("quote_change", "Quote change"),
                    ("interaction", "Interaction"),
                    ("unexplained", "Unexplained"),
                    ("undone", "Without exclusion"),
                    ("restored", "Restored"),
                ]
            ],
        )
    )
    return parts
