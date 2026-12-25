"""One opt-in local screen. Never constructs an entry-policy operand."""

import argparse
import json
import os
import re
from dataclasses import asdict
from pathlib import Path

from . import expectations, history, ticker_report
from . import screen_context as context
from .annual_screen import annual, read
from .bundles import check
from .decisions import day
from .model import numbers, project

NAMES = ("bear", "base", "bull")
ERRORS = (
    ValueError,
    TypeError,
    AttributeError,
    ArithmeticError,
    OSError,
    KeyError,
    IndexError,
    ImportError,
    SyntaxError,
)


def select(profiles, symbol, cutoff):
    at = day(cutoff)
    (chosen,) = [
        p for p in profiles if p["symbol"] == symbol and day(p["since"]) <= at <= day(p["through"])
    ]
    return chosen


def scenario(book, income, shares, rate, retention, incremental):
    numbers(book, income, shares, rate, retention, incremental)
    check(0 <= retention < 1 and incremental >= 0 and income > 0 and shares > 0, "economics")
    flows = []
    for _ in range(5):
        investment = income * retention
        flows.append((income, income - investment))
        income += investment * incremental
    p = project(book, flows, rate)
    return dict(
        years=[dict(asdict(y), charge=y.opening * rate, shares=shares) for y in p.years],
        opening=book,
        rate=rate,
        pv_tail=p.pv_tail,
        cv=p.cv,
        continuation="Constant year-five residual, stationary book, full economic payout after year five",
        distribution_check=p.dividend_value / shares,
        value=p.value / shares,
    )


def forward(values, profile):
    cases = profile["cases"]
    check(
        set(cases) == set(NAMES)
        and profile["version"] == "annual-screen-1"
        and profile["basis"] == "reported"
        and profile["rationale"].strip()
        and profile["assistance"].strip(),
        "assumptions",
    )
    paths = {
        name: scenario(values["book"], values["income"], values["shares"], **cases[name])
        for name in NAMES
    }
    check(0 < paths["bear"]["value"] < paths["base"]["value"] < paths["bull"]["value"], "range")
    return paths


def drivers(values, profile):
    cases = profile["cases"]

    def effect(k, case):
        settings = dict(cases["base"], **{k: cases[case][k]})
        return scenario(values["book"], values["income"], values["shares"], **settings)["value"]

    return {k: effect(k, "bull") - effect(k, "bear") for k in cases["base"]}


def assumptions(p):
    check(
        set(p)
        <= set(
            "symbol issuer security year_end accession source mapping since through version basis assistance rationale cases revision quarter distribution_scope export_hashes".split()
        ),
        "unknown profile field",
    )
    edit = p.get("revision")
    if "revision" not in p:
        return p
    original = {k: v for k, v in p.items() if k != "revision"}
    check(
        set(edit) == {"replaces", "accession", "through", "rationale", "cases"}
        and edit["replaces"] == history.digest(original)
        and edit["accession"] == p["accession"]
        and edit["through"] == p["through"]
        and edit["rationale"].strip(),
        "stale exception",
    )
    return dict(p, cases=edit["cases"])


def compute(report, profile, values, db):
    # Even on a hit, evidence was reopened, restaged and scoped above.
    selected = assumptions(profile)
    uid = history.digest(
        [
            history.revision(),
            profile,
            values,
            report["proxy"],
            report["statement"]["identity"],
            report.get("history"),
        ]
    )
    if db is not None:
        hit = db.execute("SELECT body FROM forecasts WHERE id=?", [uid]).fetchone()
        if hit:
            cached = json.loads(hit[0])
            check(
                history.digest([uid, cached["paths"], cached["drivers"]]) == cached["proof"],
                "corrupt forecast",
            )
            return uid, cached["paths"], cached["drivers"]
    if profile["version"] == "business-1":
        from .business import run

        paths, effects = run(report, selected)
    else:
        paths = forward(values, selected)
        effects = drivers(values, selected)
    if db is not None:
        body = history.encode(
            dict(paths=paths, drivers=effects, proof=history.digest([uid, paths, effects]))
        )
        db.execute("INSERT INTO forecasts VALUES (?,?)", [uid, body])
    return uid, paths, effects


def assess(cfg, symbol, cutoff, db=None, level="screening"):
    report = dict(
        schema="indicative-2",
        requested=level,
        achieved="none",
        symbol=symbol,
        cutoff=cutoff,
        claim="common",
        purchase_eligible=False,
        status="withheld",
        warnings=[],
    )
    reason = "Provide one active, dated security profile."
    try:
        profile = select(cfg["profiles"], symbol, cutoff)
        reason = "Verify metric permission, annual evidence, dated security and claim. The filed proxy requires reconciled balances, instruments and share movements."
        values = annual(cfg, profile, cutoff, report)
        report["achieved"] = "statement"
        reason = "Review profile scope, equity differences, dilution and scenario order."
        if profile["version"] == "business-1":
            from .operating_history import evidence

            reason = (
                "Check export fingerprints, eligible original annual history and interim receipt."
            )
            report["history"] = evidence(cfg, profile, report)
            reason = "Check reinvestment funding, settlement, scenario order and cash parity."
        uid, paths, effects = compute(report, profile, values, db)
        uncertainty = context.uncertainty(report, values, paths)
        report.update(
            profile=profile,
            drivers=effects,
            paths=paths,
            valuation_id=uid,
            uncertainty=uncertainty,
            achieved="screening",
            status="indicative",
            economic_date=report["statement"]["identity"]["closing"],
        )
        report["warnings"].extend(
            [
                "Annual screening only. Legal continuity, intervening events and full economic allocation remain unverified.",
                "Static shares. Reported income includes compensation. Assume awards replaced at expense and payouts net of offsetting issuance.",
                "Future OCI and other direct changes assumed nonrecurring. Payment and declaration differences retained in the statement.",
            ]
        )
        if "history" in report:
            report["warnings"][1] = (
                "Neutralize net issuance at observed program cost. Compensation expense remains in margins, capital credit, proceeds and settlement enter once."
            )
            report["warnings"].append(
                "Constant net financing contribution and gross debt. No separate surplus assets added. Plant needs, replacement costs and existing franchise persistence are estimates."
            )
        if level != "screening":
            report["warnings"].append(
                "Higher level withheld. Verify instruments, event continuity, economics and operating classifications."
            )
        try:
            report["bridge"] = context.bridge(cfg, report)
        except ERRORS:
            report["warnings"].append(
                "No dated bridge. Check interim filing, dividend coverage and share basis."
            )
        else:
            try:
                report["comparison"] = context.market(cfg, report)
                report["expectations"] = expectations.matched(report)
            except ERRORS:
                report["warnings"].append(
                    "No compatible permitted close. Check permissions, session, issuer, currency and split history."
                )
    except ERRORS as exc:
        if isinstance(exc, ImportError):
            reason = "Install the optional lxml filing reader."
        elif isinstance(exc, ValueError) and str(exc) == "participation":
            reason = "Participating securities require separate claim allocation."
        report["warnings"].append(reason)
    return report


def compare_dates(cfg, report, db):
    prior = cfg.get("compare_with", {}).get(report["cutoff"])
    if not prior or "history" not in report or "bridge" not in report:
        return
    try:
        check(day(prior) < day(report["cutoff"]), "chronology")
        before = assess(cfg, report["symbol"], prior, db)
        report["attribution"] = expectations.attribute(before, report)
    except ERRORS:
        report["warnings"].append(
            "Earlier attribution unavailable. Verify both original profiles, evidence and comparable shares."
        )


def publish(out, report):
    out.mkdir(parents=True, exist_ok=True)
    key = "indicative:" + report["symbol"] + ":" + report["cutoff"]
    with history.connect(out) as db:
        report["changes"] = ticker_report.changes(db, key, report)
        body = history.encode(report)
        # Cold calculations and cached projections can have different insertion order.
        report = json.loads(body)
        page = ticker_report.render(report)
        uid = history.digest(report)
        db.begin()
        db.execute("INSERT OR IGNORE INTO runs VALUES (?,?)", [uid, body])
        if report["status"] == "indicative":
            db.execute("INSERT OR REPLACE INTO latest VALUES (?,?)", [key, uid])
        db.commit()
    path = out / (report["symbol"] + "-" + report["cutoff"] + ".json")
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(report, indent=2, allow_nan=False), encoding="utf8")
    html = path.with_suffix(".html")
    draft = html.with_suffix(".html.tmp")
    draft.write_text(page, encoding="utf8")
    tmp.replace(path)
    draft.replace(html)
    return path


def main():
    parser = argparse.ArgumentParser(
        prog="valuation evaluate", description="Offline indicative common equity screen"
    )
    parser.add_argument("symbol", type=str.upper)
    parser.add_argument(
        "--growth", action="store_true", help="Opt in to the separate interim earnings-power study"
    )
    parser.add_argument("--as-of", type=day, required=True)
    parser.add_argument(
        "--level", choices=["screening", "fundamental", "deep"], default="screening"
    )
    parser.add_argument("--config", type=Path, default=os.getenv("AFV_PROFILE"))
    import sys

    args = parser.parse_args(sys.argv[2:])
    if not args.config or not re.fullmatch(r"[A-Z][A-Z0-9.-]*", args.symbol):
        parser.error("Supply a ticker and --config or AFV_PROFILE")
    try:
        cfg = read(args.config)
        if args.growth and "company_files" in cfg:
            from .transfer import run

            return run(cfg, args.symbol, args.as_of.isoformat())
        if args.growth:
            from .earnings_power import run

            return run(cfg, args.symbol, args.as_of.isoformat(), args.level)
        with history.connect(Path(cfg["output"])) as db:
            report = assess(cfg, args.symbol, args.as_of.isoformat(), db, args.level)
            compare_dates(cfg, report, db)
        path = publish(Path(cfg["output"]), report)
    except ERRORS:
        parser.error("Check private configuration and output directory")
    print(report["symbol"], report["status"], path)
    if not report.get("paths"):
        print(*report["warnings"])
        return 2
    print(
        report["achieved"],
        "USD/share",
        report.get("bridge", {}).get("date", report["economic_date"]),
    )
    for name in NAMES:
        print(name, format(ticker_report.rows(report)[name]["value"], ".2f"))
    print(ticker_report.price(report))
    print(path.with_suffix(".html"))
    return 0
