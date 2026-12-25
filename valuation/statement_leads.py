"""Issuer-level screening evidence. Never used to supply or adjust a valuation."""

import argparse
import csv
import hashlib
from collections import defaultdict
from decimal import Decimal, localcontext
from pathlib import Path

from .annual_screen import read
from .assessment import load, store
from .bundles import check
from .decisions import day
from .history import encode
from .review import atomic

INSTANT = ("Assets", "Liabilities", "Equity", "Goodwill", "RetainedEarnings", "SharesOutstanding")
ANNUAL = (
    "Revenue",
    "OperatingIncome",
    "NetIncome",
    "SBC",
    "RnD",
    "OCF",
    "CapEx",
    "Buybacks",
    "Dividends",
    "DilutedShares",
)
QUARTER = ("QRevenue", "QNetIncome")


def fields(line, as_of):
    data = {}
    for k in INSTANT + ANNUAL + QUARTER:
        end = line[k + (" As Of" if k in INSTANT else " Period End")]
        value = line[k]
        if not value.strip() or not end.strip():
            continue
        check(
            day(end) <= day(as_of) and Decimal(value).is_finite(),
            "future or non-finite observation",
        )
        data[k] = dict(
            value=value,
            end=end,
            unit="shares" if k.endswith(("Shares", "Outstanding")) else "USD",
            period="instant" if k in INSTANT else "annual" if k in ANNUAL else "quarter",
        )
    return data


def import_screen(path, intake, grant, root):
    """Reduce repeated listing rows to identical issuer observations. Never infer a class."""
    check(
        grant["private_screening"] is True
        and grant["source"].startswith("https://")
        and grant["attribution"].strip(),
        "review source and local use",
    )
    day(grant["available"])
    wanted = {r["issuer_id"] for r in intake["rows"] if r.get("issuer_id")}
    groups = defaultdict(list)
    with path.open("rb") as f:
        check(hashlib.file_digest(f, "sha256").hexdigest() == grant["sha256"], "screen digest")
    with path.open(encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f, strict=True)
        names = reader.fieldnames
        check(names and len(set(names)) == len(names), "duplicate columns")
        for row in reader:
            check(None not in row and None not in row.values(), "invalid CSV width")
            key = row["CIK"].zfill(10)
            if key in wanted:
                groups[key].append((reader.line_num, fields(row, grant["available"])))
    issuers = {}
    for key, group in groups.items():
        first = group[0][1]
        same = all(data == first for _, data in group)
        issuers[key] = dict(
            issuer_id=key,
            lines=[line for line, _ in group],
            conflict=not same,
            observations=first if same else {},
        )
    return store(root, "screens", dict(grant=grant, issuers=issuers))


def investigate(item, as_of, cutoff):
    if day(as_of) > day(cutoff):
        return None
    obs = item["observations"]

    def matched(*keys):
        return all(k in obs for k in keys) and len({obs[k]["end"] for k in keys}) == 1

    def amount(k):
        return Decimal(obs[k]["value"])

    result = dict(item, available=as_of, balance="incomplete", diagnostics={})
    with localcontext() as ctx:
        ctx.prec = 50
        trio = ("Assets", "Liabilities", "Equity")
        if matched(*trio):
            gap = amount("Assets") - amount("Liabilities") - amount("Equity")
            result.update(balance="difference" if gap else "exact", difference=str(gap))
        elif all(k in obs for k in trio):
            result["balance"] = "different dates"
        info = result["diagnostics"]
        for k in ("SBC", "RnD", "CapEx"):
            if matched(k, "Revenue") and amount("Revenue") > 0:
                info[k + " / sales"] = str(amount(k) / amount("Revenue"))
        if matched("OCF", "CapEx"):
            info["Operating cash less capital spending"] = str(amount("OCF") - amount("CapEx"))
        if "NetIncome" in obs:
            result["nonpositive"] = amount("NetIncome") <= 0
    return result


def attach(options, cache, row):
    if not cache:
        cache.update(load(Path(options["root"]), "screens", options["index"]))
    record = cache["issuers"].get(row.get("review", {}).get("issuer_id"))
    grant = cache["grant"]
    if record and grant["private_screening"] is True:
        note = investigate(record, grant["available"], row["cutoff"])
        if note:
            row["screen"] = dict(
                note,
                source=grant["source"],
                attribution=grant["attribution"],
                sha256=grant["sha256"],
                index=options["index"],
            )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("csv", type=Path)
    parser.add_argument("intake", type=Path)
    parser.add_argument("grant", type=Path)
    parser.add_argument("store", type=Path)
    args = parser.parse_args()
    try:
        uid = import_screen(args.csv, read(args.intake), read(args.grant), args.store)
        atomic(args.store / "screen.json", encode(dict(root=str(args.store.resolve()), index=uid)))
    except (OSError, ValueError, KeyError, AttributeError, TypeError, csv.Error, ArithmeticError):
        parser.error("Check the local CSV columns, reviewed rights, evidence date and checksum.")


if __name__ == "__main__":
    main()
