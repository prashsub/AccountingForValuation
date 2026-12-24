"""Private development-panel measurement. Reserve the excluded identities before reading evidence."""

import csv
from collections import Counter, defaultdict
from datetime import date
from pathlib import Path

from .bundles import check
from .coverage import index, pinned
from .history import digest
from .report import h, table


def roster(panel, reserve, first, second):
    with Path(panel).open(encoding="utf-8-sig", newline="") as src:
        issuers = list(csv.DictReader(src))
    ids = {r["symbol"]: r["cik"] for r in issuers}
    check(
        len(issuers) == len(ids) == len(set(ids.values()))
        and reserve in ids
        and date.fromisoformat(first) < date.fromisoformat(second),
        "Check unique identities, holdout and cutoffs",
    )
    all_rows = {(s, d): i for s, i in ids.items() for d in (first, second)}
    held = {(reserve, d): all_rows.pop((reserve, d)) for d in (first, second)}
    return all_rows, held


def guard(args, feed):
    expected, held = roster(*args.development)
    sources = index(pinned(args.manifest))
    check(
        {k: r["cik"] for k, r in sources.items()} == expected,
        "Supply the segregated development manifest.",
    )
    check(
        len(feed["filings"]) == len(expected)
        and {(d["symbol"], d["valid_from"]): d["issuer"] for d in feed["filings"]} == expected,
        "Supply the matching staged feed.",
    )
    check(feed.get("metrics_allowed") is True, "Research permission is required.")
    if args.market and feed.get("price_allowed") is True:
        check(set(index(pinned(args.market))) <= set(expected), "Require segregated price inputs.")
    if args.baseline:
        check(
            args.market and feed.get("price_allowed") is True,
            "Require matching permission before loading the priced baseline.",
        )
    if args.statements:
        from .statement_comparison import verified_export

        verified_export(args.statements, args.manifest, sources)
    return expected, held


def stages(row, record):
    assisted = record["reviewed"] or bool((row.get("claim") or {}).get("review"))
    trial = record.get("trial", {})
    alternative = row.get("additional_common") or {}
    screen = row["screen"]
    checks = any(f["verified"] and f["use"] == "statement" for f in record["fields"])
    stages = dict(
        statements=checks,
        common=bool(row.get("history") or alternative.get("common")),
        reference=bool(row.get("reference")),
        forecast="forward" in screen,
        price="close" in screen,
        decision=screen["outcome"] in ("GO", "NO-GO"),
        operating=row["operating"] == "supported",
    )
    state = "assisted" if assisted else "unassisted"
    flags = {k: state if v else "withheld" for k, v in stages.items()}
    flags["provider"] = "failed" if trial.get("gap") else state if trial else "unattempted"
    highest = next(
        (
            k
            for k in ("decision", "price", "forecast", "reference", "common", "statements")
            if stages[k]
        ),
        "withheld",
    )
    if stages["forecast"]:
        need = "Review forecast assumptions and distribution economics independently."
    elif row.get("forecast_gap"):
        need = row["forecast_gap"]
    elif alternative.get("common"):
        need = (
            "Verify closing and opening common rights, gross share movements and interim changes."
        )
    elif row.get("history"):
        need = row.get("reason") or "Check subsequent claim and earnings evidence."
    else:
        need = alternative.get("gap") or row["reason"]
    return dict(
        symbol=row["symbol"],
        cutoff=row["cutoff"],
        stages=flags,
        highest=highest,
        assisted=assisted,
        reason=need,
        method=screen.get("method"),
        outcome=screen["outcome"],
    )


def compare(report, population, baseline=None):
    expected, held = population
    measurement = report["measurement"]
    source = measurement["population"]
    records = index(measurement["records"])
    points = index(report["rows"])
    check(points.keys() == expected.keys() == records.keys(), "Unbalanced results")
    old = None
    if baseline is not None:
        old = pinned(baseline)["measurement"]
        previous = index(old["records"])
        check(
            old["population"] == source
            and previous.keys() == records.keys()
            and all(previous[k]["binding"] == records[k]["binding"] for k in records),
            "Compare the identical original input population",
        )
        check(old["totals"] == measurement["totals"], "Original measurement changed")
    details = [stages(points[k], records[k]) for k in sorted(records)]
    labels = list(details[0]["stages"])
    for symbol, cutoff in held:
        details.append(
            dict(
                symbol=symbol,
                cutoff=cutoff,
                stages=dict.fromkeys(labels, "unattempted"),
                highest="reserved",
                assisted=None,
                reason="Reserved until the transfer gate.",
                method=None,
                outcome=None,
            )
        )
    outcomes = {}
    for name in labels:
        count = Counter(row["stages"][name] for row in details)
        outcomes[name] = {
            k: count[k] for k in ("unassisted", "assisted", "withheld", "failed", "unattempted")
        }
    reuse = defaultdict(Counter)
    totals = {
        k: dict(required=v["required"], original=v["verified"], current=v["verified"])
        for k, v in measurement["totals"].items()
    }
    conflicts = Counter()
    for k, record in records.items():
        trial = record.get("trial", {})
        if trial.get("arms"):
            for field, cell in trial["arms"]["C"]["cells"].items():
                reuse[field][cell["status"]] += 1
            if "after_investing" in trial["arms"]["C"]["metrics"]:
                totals["cash flows"]["current"] += sum(
                    1 for f in record["fields"] if f["use"] == "cash flows" and not f["verified"]
                )
        if (points[k].get("additional_common") or {}).get("common"):
            totals["basic EPS"]["current"] += sum(
                1
                for f in record["fields"]
                if f["use"] == "basic EPS" and f["field"] != "allocation" and not f["verified"]
            )
        for field in record["fields"]:
            if field["status"] == "conflict":
                conflicts[field["field"]] += 1
    return dict(
        version="development-transfer-1",
        source=source,
        baseline=baseline.stem if old else None,
        attempted=len(expected),
        total=len(details),
        dates=details,
        stages=outcomes,
        fields=totals,
        reuse=dict(reuse),
        conflicts=conflicts,
        active_minutes=None,
        median_minutes=None,
        interventions=None,
        reviewed_dates=sum(r["assisted"] is True for r in details),
        id=digest([source, details, measurement]),
    )


def lines(result):
    yield (
        f"{result['attempted']} of {result['total']} dates attempted · "
        f"{result['attempted'] // 2} of {result['total'] // 2} company pairs. "
        f"{result['reviewed_dates']} assisted dates. Active minutes and prior interventions unknown."
    )
    yield "Results measure these filings only. A tied statement or annual EPS does not authorize a forecast."
    for name, counts in result["stages"].items():
        yield name + " · " + ", ".join(f"{n} {label}" for label, n in counts.items() if n)


def render(result):
    return (
        "<section><h2>Development coverage</h2>"
        + "".join("<p>" + h(line) + "</p>" for line in lines(result))
        + table(
            ["Company", "Date", "Highest result", "Review", "Next evidence"],
            [
                [
                    r["symbol"],
                    r["cutoff"],
                    r["highest"],
                    "Reserved"
                    if r["assisted"] is None
                    else "Assisted"
                    if r["assisted"]
                    else "Unassisted",
                    r["reason"],
                ]
                for r in result["dates"]
            ],
        )
        + "<details><summary>Comparable field checks</summary>"
        + table(
            ["Use", "Original", "Now", "Required"],
            [[k, v["original"], v["current"], v["required"]] for k, v in result["fields"].items()],
        )
        + "</details></section>"
    )
