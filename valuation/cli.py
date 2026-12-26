import argparse
import csv
import json
import sys
import tomllib
from contextlib import ExitStack
from datetime import date
from importlib.resources import as_file, files
from pathlib import Path

from .history import (
    connect,
    digest,
    encode,
    last_failure,
    preflight,
    previous,
    record_batch,
    revision,
)
from .report import render
from .screen import DEFAULT, screen


def read(path):
    with Path(path).open(encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))


def run(args):
    folder = Path(args.out)
    if args.command == "replay" or args.decisions:
        from .review import review

        return review(args, folder)
    cfg = tomllib.loads(Path(args.config).read_text(encoding="utf8")) if args.config else {}
    policy = DEFAULT | cfg.get("policy", {})
    rev = revision()
    with connect(folder) as db:
        if args.command == "explain":
            row = last_failure(db, args.security) or previous(db, args.security)
            if not row:
                raise ValueError("no stored result for this security")
            print(json.dumps(row, indent=2, ensure_ascii=True))
            return
        if args.command == "refresh":
            from .sec import refresh

            if not cfg.get("issuers"):
                raise ValueError("provide --config private/settings.toml")
            rows = refresh(db, cfg, args, policy, rev)
            title = (
                "SEC · Historical studies" if cfg.get("statements") else "SEC · Dated references"
            )
        else:
            watch = read(args.watchlist)
            quotes = read(args.prices) if Path(args.prices).is_file() else []
            if len({r["security"] for r in watch}) != len(watch):
                raise ValueError("duplicate watchlist security")
            cutoff = date.fromisoformat(args.as_of or cfg.get("cutoff", "2025-12-31"))
            if not args.as_of:
                preflight(db, [((item["security"],), cutoff.isoformat()) for item in watch])
            batch = []
            for item in watch:
                key = digest([item, policy["rates"], policy["shocks"], rev])
                cache = db.execute("SELECT body FROM forecasts WHERE id=?", [key]).fetchone()
                row = screen(item, quotes, cutoff, policy, json.loads(cache[0]) if cache else None)
                if "projection" in row and not cache:
                    data = {
                        k: row[k]
                        for k in (
                            "grid",
                            "projection",
                            "expiry_projection",
                            "low",
                            "high",
                        )
                    }
                    db.execute("INSERT INTO forecasts VALUES (?,?)", [key, encode(data)])
                batch.append(((item["security"],), row))
            rows = record_batch(db, batch, rev, bool(args.as_of))
            title = "Synthetic · Fiscal anchor"
        if not rows:
            raise ValueError("empty watchlist")
        stem = "replay" if args.as_of else "watchlist"
        if not args.as_of and any(r.get("failed") for r in rows):
            stem = "failed"
            title += " · Failed attempt · current assessment unchanged"
        html = folder / (stem + ".html")
        html.write_text(render(rows, title), encoding="utf8")
        (folder / (stem + ".json")).write_text(encode(rows), encoding="utf8")
        if cfg.get("statements"):
            diffs = [
                dict(
                    security=r["security"],
                    cutoff=r["cutoff"],
                    acc=c["acc"],
                    end=c["end"],
                    statement=c["statement"]["source"],
                    api=f"https://data.sec.gov/api/xbrl/companyfacts/CIK{c['statement']['cik']}.json",
                    **x,
                )
                for r in rows
                for c in r.get("checks", [])
                for x in c["differences"]
            ]
            (folder / (stem + "-diff.json")).write_text(encode(diffs), encoding="utf8")
        print(html.resolve())
        for row in rows:
            print(row["security"], row["status"], *row["changes"])
            if row.get("failed"):
                print(ascii(row["warnings"][-1]))
        if any(r.get("failed") for r in rows):
            return 2


def watch(args, parser):
    """Reject unused inputs before opening a watch store. Keep private paths out of errors."""
    from .assessment import POLICY
    from .batch import csv_symbols, read_feed, refresh, symbols
    from .decisions import day
    from .watch_report import publish

    if args.security is not None:
        parser.error("watch takes symbols via --tickers A,B or --watchlist FILE")
    if args.prices is not None:
        parser.error(
            "watch cannot use --prices. Supply quotes.csv in --inputs or quotes in feed.json."
        )
    if args.decisions is not None:
        parser.error("watch cannot use --decisions. Supply reviewed annual decisions in feed.json.")
    if args.config is not None:
        parser.error(f"watch cannot use --config. The annual workflow uses {POLICY}.")
    if not args.inputs:
        parser.error("watch requires --inputs DIRECTORY containing feed.json or paired SEC exports")
    if bool(args.tickers) == bool(args.watchlist):
        parser.error("choose exactly one of --tickers A,B or --watchlist FILE")
    try:
        day(args.as_of or "")
    except ValueError:
        parser.error("supply --as-of with a valid calendar date in YYYY-MM-DD format")
    try:
        names = args.tickers or csv_symbols(Path(args.watchlist))
    except (OSError, ValueError, csv.Error):
        parser.error(
            "check --watchlist for a readable UTF-8 CSV with one ticker column headed ticker"
        )
    try:
        symbols(names)
    except ValueError:
        parser.error(
            "check ticker spelling and remove empty or duplicate entries (case insensitive)"
        )
    try:
        feed = read_feed(Path(args.inputs))
    except (OSError, ValueError, TypeError, KeyError, csv.Error, AttributeError):
        parser.error(
            "check --inputs for readable feed.json or paired SEC exports. Use one quote source, either quotes.csv or feed.json. See docs/WATCH.md."
        )
    root = Path(args.out or "private/watch")
    try:
        publish(root, refresh(names, args.as_of, feed, root))
    except OSError:
        parser.error("check that --out is a writable directory and prior records are readable")
    except (ValueError, TypeError, KeyError, AttributeError):
        parser.error(
            "verify annual-feed-1 fields and stored assessment integrity. Retry with a fresh --out directory. See docs/WATCH.md."
        )


def main():
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(errors="backslashreplace")
    if sys.argv[1:2] == ["research"]:
        from .ticker_review import main as research

        return research(sys.argv[2:])
    if sys.argv[1:2] == ["local"]:
        from .local_list import main as local

        return local()
    if sys.argv[1:2] == ["evaluate"]:
        from .evaluate import main as evaluate

        return evaluate()
    parser = argparse.ArgumentParser(description="Local annual residual income research")
    parser.add_argument(
        "command",
        choices=["demo", "scan", "refresh", "explain", "replay", "compare", "show", "watch"],
    )
    parser.add_argument("security", nargs="?")
    parser.add_argument("--watchlist")
    parser.add_argument("--prices")
    parser.add_argument("--tickers")
    parser.add_argument("--inputs")
    parser.add_argument("--out")
    parser.add_argument("--config")
    parser.add_argument("--decisions", help="Reviewed synthetic decisions JSON (scan only)")
    parser.add_argument("--as-of")
    parser.add_argument("--offline", action="store_true")
    parser.add_argument("--growth", action="store_true", help="Two-date opt-in research watchlist")
    args = parser.parse_args()
    if args.growth:
        if (
            args.command not in ("watch", "refresh")
            or not args.offline
            or not args.config
            or any(
                (
                    args.security,
                    args.inputs,
                    args.tickers,
                    args.watchlist,
                    args.as_of,
                    args.out,
                    args.prices,
                    args.decisions,
                )
            )
        ):
            parser.error("use watch or refresh --offline --growth --config FILE")
        from .annual_screen import read as read_profile
        from .research_watch import publish as publish_research

        try:
            if args.command == "refresh":
                from .refresh_watch import refresh as refresh_research

                return refresh_research(read_profile(args.config))
            return publish_research(read_profile(args.config))
        except (ValueError, KeyError, TypeError, OSError, AttributeError):
            parser.error("Check issuer registry, dates and private output folder.")
    if args.command == "watch":
        return watch(args, parser)
    if args.inputs or args.tickers:
        parser.error("--inputs and --tickers require watch")
    if args.command == "show":
        from .assessment import read as read_view

        try:
            print(encode(read_view(Path(args.out or "private/watch"), args.security)))
            return
        except (OSError, ValueError, TypeError):
            parser.error("supply a valid local assessment ID and its --out directory")
    if args.command == "compare":
        if (
            not args.offline
            or not args.config
            or any((args.security, args.watchlist, args.prices, args.as_of, args.decisions))
        ):
            parser.error("compare requires --offline --config INPUT and optional --out DIRECTORY")
        from .periodic import publish

        try:
            return publish(Path(args.config), Path(args.out or "private/comparison"))
        except (OSError, KeyError, TypeError, ValueError) as exc:
            parser.error(str(exc))
    if args.command not in ("demo", "replay"):
        args.watchlist = args.watchlist or "examples/watchlist.csv"
        args.prices = args.prices or "examples/prices.csv"
    if args.decisions and args.command != "scan":
        parser.error("--decisions requires scan")
    if args.command == "replay" or args.decisions:
        args.out = args.out or "private/reviewed"
    args.out = args.out or ("private/live" if args.command == "refresh" else "private/demo")
    try:
        with ExitStack() as stack:
            if args.command == "demo":
                if not any((args.watchlist, args.prices, args.as_of, args.config)):
                    from .watch_demo import example

                    example(Path(args.out))
                examples = files("valuation").joinpath("examples")
                for option in ("watchlist", "prices"):
                    if getattr(args, option) is None:
                        path = stack.enter_context(as_file(examples.joinpath(option + ".csv")))
                        setattr(args, option, path)
            return run(args)
    except (OSError, ValueError, KeyError, TypeError, csv.Error, OverflowError, IndexError) as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    raise SystemExit(main())
