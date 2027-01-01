"""Offline batch reader for pinned public filings and reviewed field interpretations."""
import argparse
import json
from pathlib import Path

from .bulk_methods import ENGINES
from .filing_statements import VERSION, read_period, window
from .financial_store import day, require
from .history import digest
from .index_sources import atomic, encoded


def assess(periods, cutoff):
    """Trace data gaps for the trailing-income route, before common-claim review."""
    report = window(periods, cutoff)
    gaps = {}
    for slot, period in periods.items():
        for group in period["statements"].values():
            for line in group:
                if line["standardized"] is None:
                    gaps[f"{slot}.{line['measure']}"] = line["state"]
    dependencies = {
        "eps": ("annual.income", "current.income", "prior.income",
                "annual.basic", "current.basic", "prior.basic"),
        "book_per_share": ("current.book", "current.shares"),
    }
    report["statement_gaps"] = gaps
    report["methods"] = {
        name: dict(required=engine.method.required, missing_evidence={
            field: {key: gaps[key] for key in dependencies[field] if key in gaps}
            for field in engine.method.required
            if any(key in gaps for key in dependencies[field])
        }, hold="common claim and denominator review required")
        for name, engine in ENGINES.items()
    }
    return report


def build(config, load):
    """Select named packages explicitly. A later filing cannot supply an earlier number."""
    packages = config["packages"]
    periods, reports = {}, {}
    for name, item in packages.items():
        spec = item["spec"]
        blobs = {key: load(path) for key, path in item["files"].items()}
        periods[name] = read_period(spec, blobs, config["as_of"], item.get("review"))
    require(periods, "empty batch")
    for name, request in config.get("windows", {}).items():
        require(day(request["cutoff"]) <= day(config["as_of"]), "window after batch")
        selected = {role: periods[key] for role, key in request["slots"].items()}
        reports[name] = assess(selected, request["cutoff"])
    return dict(version=VERSION, as_of=day(config["as_of"]), periods=periods, windows=reports)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)
    config = json.loads(args.config.read_bytes())
    result = build(config, lambda p: (args.config.parent / p).read_bytes())
    dest = args.out / (digest(result) + ".json")
    data = encoded(result)
    if dest.exists():
        require(dest.read_bytes() == data, "changed prior result")
    else:
        atomic(dest, data)
    print(dest)


if __name__ == "__main__":
    main()
