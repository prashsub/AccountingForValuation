"""One opt-in local screen. Never constructs an entry-policy operand."""

import argparse
import json
import os
import re
from dataclasses import asdict
from pathlib import Path

from . import history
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


def assess(cfg, symbol, cutoff):
    report = dict(
        schema="indicative-1",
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
        reason = "Review the scoped assumptions and scenario order."
        paths = forward(values, profile)
        report.update(
            profile=profile,
            paths=paths,
            valuation_id=history.digest([report, profile, paths]),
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
    except ERRORS as exc:
        if isinstance(exc, ImportError):
            reason = "Install the optional lxml filing reader."
        elif isinstance(exc, ValueError) and str(exc) == "participation":
            reason = "Participating securities require separate claim allocation."
        report["warnings"].append(reason)
    return report


def publish(out, report):
    out.mkdir(parents=True, exist_ok=True)
    key = "indicative:" + report["symbol"] + ":" + report["cutoff"]
    with history.connect(out) as db:
        body = history.encode(report)
        uid = history.digest(report)
        db.begin()
        db.execute("INSERT OR IGNORE INTO runs VALUES (?,?)", [uid, body])
        if report["status"] == "indicative":
            db.execute("INSERT OR REPLACE INTO latest VALUES (?,?)", [key, uid])
        db.commit()
    path = out / (report["symbol"] + "-" + report["cutoff"] + ".json")
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(report, indent=2, allow_nan=False), encoding="utf8")
    tmp.replace(path)
    return path


def main():
    parser = argparse.ArgumentParser(
        prog="valuation evaluate", description="Offline indicative common equity screen"
    )
    parser.add_argument("symbol", type=str.upper)
    parser.add_argument("--as-of", type=day, required=True)
    parser.add_argument("--config", type=Path, default=os.getenv("AFV_PROFILE"))
    import sys

    args = parser.parse_args(sys.argv[2:])
    if not args.config or not re.fullmatch(r"[A-Z][A-Z0-9.-]*", args.symbol):
        parser.error("Supply a ticker and --config or AFV_PROFILE")
    try:
        cfg = read(args.config)
        report = assess(cfg, args.symbol, args.as_of.isoformat())
        path = publish(Path(cfg["output"]), report)
    except ERRORS:
        parser.error("Check private configuration and output directory")
    print(report["symbol"], report["status"], path)
    if not report.get("paths"):
        print(*report["warnings"])
        return 2
    for name in NAMES:
        print(name, format(report["paths"][name]["value"], ".2f"))
    return 0
