"""Offline installed reader for pinned statement and ticker-review records."""

import argparse
import json
from pathlib import Path

from .financial_inventory import inventory
from .financial_platform import statements
from .financial_store import Archive, day, require
from .platform_report import export


def single(db, key, at):
    view = statements(db, key, at)
    require(view["cutoff"] == at, "use snapshot cutoff")
    identity = view["identity"]
    req = dict(symbol=identity["symbol"], alias=identity["symbol"], cutoff=at, excluded=[])
    gap = next(iter(view["issues"]), None)
    row = dict(
        request=req,
        financial=key,
        statements=view,
        identity=identity["listing"],
        issuer=identity["issuer"],
        attempted=True,
        methods={},
        levels=dict(view["levels"], L3=False, L4=False),
        stop=gap["stage"] if gap else None,
        detail=gap["scope"] if gap else None,
        next=gap["next"] if gap else "Select a pinned run to review method eligibility.",
    )
    return dict(schema="financial-review-1", rows=[row], counts={"financials": 1})


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--financial")
    source.add_argument("--run")
    parser.add_argument("--as-of", type=day)
    parser.add_argument("--ticker")
    parser.add_argument("--inventory", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument(
        "--method",
        action="append",
        help="penman or capitalization, optionally @1. Repeat to compare.",
    )
    parser.add_argument("--required-return", help="Annual decimal hurdle for capitalization")
    parser.add_argument("--earnings-basis", choices=["repeat-trailing-common"])
    parser.add_argument(
        "--audit", action="store_true", help="Explain two selected methods on the same snapshot"
    )
    args = parser.parse_args(argv)
    if args.audit and (
        not args.run
        or {x.partition("@")[0] for x in args.method or []} != {"penman", "capitalization"}
    ):
        parser.error("Audit requires a run and both methods")
    evaluate = None
    if args.method:
        if args.financial:
            parser.error("Select methods on a pinned --run with an optional --ticker and --as-of")
        from .platform_methods import select

        try:
            evaluate = select(args.method, args.required_return, args.earnings_basis)
        except ValueError as exc:
            parser.error(str(exc))
    if (args.required_return or args.earnings_basis) and not any(
        m.partition("@")[0] == "capitalization" for m in args.method or []
    ):
        parser.error("Reference assumptions require --method capitalization")
    config = json.loads(args.config.read_bytes())
    db = Archive(config["store"], config["rights"])
    if args.financial:
        if not args.as_of or args.inventory or args.ticker:
            parser.error("Use --financial with --as-of only")
        report = single(db, args.financial, args.as_of)
    else:
        original = json.loads(args.inventory.read_bytes()) if args.inventory else None
        report = inventory(
            db, args.run, original, ticker=args.ticker, cutoff=args.as_of, evaluate=evaluate
        )
    if args.audit:
        from .method_audit import audit

        for row in report["rows"]:
            row["audit"] = audit(db, row)
    key = export(args.output, report)
    print(json.dumps(dict(report=key, counts=report["counts"], html=key + "/review.html")))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
