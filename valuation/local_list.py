"""Private offline entry point. A ticker is a lookup key, never a financial claim."""

import argparse
import re
import sys
from pathlib import Path

from .bundles import check
from .decisions import day
from .history import encode
from .review import atomic, parse


def symbol(value):
    check(
        isinstance(value, str)
        and re.fullmatch(r"[A-Za-z][A-Za-z0-9]*(?:[./-][A-Za-z0-9]+)*", value),
        "use one ticker per line",
    )
    return value.upper()


def entries(text):
    text = text.lstrip("\ufeff")
    if text.lstrip().startswith("{"):
        data = parse(text)
        check(set(data) == {"batches"}, "expected batches only")
        groups = data["batches"]
    else:
        groups = [text.splitlines()]
    check(isinstance(groups, list) and groups, "empty queue")
    seen = set()
    result = []
    for number, group in enumerate(groups, 1):
        check(isinstance(group, list) and group, "empty batch")
        for raw in group:
            key = symbol(raw)
            check(key not in seen, "duplicate ticker")
            seen.add(key)
            result.append((number, raw))
    return result


def resolve(queue, listings, at):
    index = {}
    fields = "issuer venue instrument claim".split()
    day(at)
    for item in listings:
        if item.get("reviewed") is not True:
            continue
        check(
            all(isinstance(item[k], str) and item[k].strip() for k in [*fields, "source"]),
            "incomplete identity",
        )
        check(day(item["since"]) <= day(item["through"]), "invalid identity dates")
        check(isinstance(item["aliases"], list) and item["aliases"], "missing aliases")
        if item["since"] <= at <= item["through"]:
            for alias in {symbol(s) for s in item["aliases"]}:
                index.setdefault(alias, []).append(item)
    seen = set()
    rows = []
    for batch, spelling in queue:
        matches = index.get(symbol(spelling), [])
        row = dict(batch=batch, input=spelling, cutoff=at)
        if len(matches) == 1:
            item = matches[0]
            key = tuple(item[k].strip().casefold() for k in fields)
            check(key not in seen, "duplicate security alias")
            seen.add(key)
            row.update(identity=item, status="identified")
        elif matches:
            row.update(status="ambiguous", gap="Disambiguate dated listing, venue and class.")
        else:
            row.update(
                status="unresolved",
                gap="Supply a reviewed dated alias, issuer, instrument, class and venue.",
            )
        rows.append(row)
    return rows


def main():
    parser = argparse.ArgumentParser(prog="valuation local", description=__doc__)
    parser.add_argument("--offline", required=True, action="store_true")
    parser.add_argument("--tickers", type=Path, required=True)
    parser.add_argument("--as-of", action="append", required=True)
    parser.add_argument("--config", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(sys.argv[2:])
    try:
        dates = args.as_of
        check(sorted(set(dates)) == dates, "use unique dates in order")
        queue = entries(args.tickers.read_text(encoding="utf8"))
        config = parse(args.config.read_text(encoding="utf8")) if args.config else {}
        rows = [row for at in dates for row in resolve(queue, config.get("listings", []), at)]
        args.out.mkdir(parents=True, exist_ok=True)
        atomic(args.out / "identities.json", encode(rows))
        from .local_study import save, study

        report, _ = study(rows, config, dates)
        from .local_page import render

        save(args.out, report, render(report))
    except (ValueError, KeyError, TypeError, OSError, AttributeError):
        parser.error(
            "Check dates, unique aliases, ticker spelling, local configuration and output directory."
        )
