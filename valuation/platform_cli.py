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
    args = parser.parse_args(argv)
    config = json.loads(args.config.read_bytes())
    db = Archive(config["store"], config["rights"])
    if args.financial:
        if not args.as_of or args.inventory or args.ticker:
            parser.error("Use --financial with --as-of only")
        report = single(db, args.financial, args.as_of)
    else:
        original = json.loads(args.inventory.read_bytes()) if args.inventory else None
        report = inventory(db, args.run, original, ticker=args.ticker, cutoff=args.as_of)
    key = export(args.output, report)
    print(json.dumps(dict(report=key, counts=report["counts"], html=key + "/review.html")))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
