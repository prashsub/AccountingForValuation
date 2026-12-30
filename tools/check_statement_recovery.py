"""Inspect one retained financial snapshot offline. Output stays private."""

import argparse
import json
from pathlib import Path

from valuation.equity_diagnostic import bridge
from valuation.financial_reader import reopen
from valuation.financial_store import Archive, require
from valuation.operating_history import FLOW
from valuation.physical_units import identity
from valuation.statement_audit import review_period


def cash_scope(captions):
    broad = "PaymentsToAcquireProductiveAssets"
    narrow = FLOW["cash_capex"]
    if any("amount" not in captions[tag] for tag in (broad, narrow) if tag in captions):
        return "unresolved"
    if broad in captions:
        return "coexisting captions" if narrow in captions else "broader caption only"
    return "property and equipment only" if narrow in captions else "absent"


def share_state(values):
    residual = identity(values)
    if residual is None:
        return "incomplete"
    if residual == 0:
        return "arithmetic tie"
    if values["issued"] == values["outstanding"]:
        return "outstanding matches issued"
    return "disagreement"


def inspect(db, financial, cutoff, *, face=False):
    """Join independently rebuilt periods to class-level checks, without changing the ledger."""
    snapshot = reopen(db, financial, cutoff)
    require(snapshot["identity"]["cutoff"] == cutoff, "different snapshot date")
    issuer = snapshot["identity"]["issuer"]
    periods = {}
    for slot, period in snapshot["accounts"]["periods"].items():
        key = period["mapping"]
        result = review_period(db, key, issuer, cutoff, face=face)
        oid = result["observation"]
        require(snapshot["observations"][slot] == oid, "different observation")
        mapped = db.get(key, cutoff)["data"]["value"]
        inventory = db.get(oid, cutoff)["data"]["value"]
        equity = bridge(mapped, inventory)
        units = equity["physical_units"]
        periods[slot] = dict(
            review=result,
            cash_scope=cash_scope(result["presentation"]["captions"]),
            closing_counts=share_state(units["closing"]["values"]["total"]),
            equity=equity,
        )
    return dict(
        financial=financial,
        cutoff=cutoff,
        periods=periods,
        scope="Diagnostic only. No substitutions, claim clearance or valuation approval.",
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("store", type=Path)
    parser.add_argument("rights", type=Path)
    parser.add_argument("financial")
    parser.add_argument("cutoff")
    parser.add_argument(
        "--face", action="store_true",
        help="Trace statement rows and test provisional cash and income amounts",
    )
    args = parser.parse_args()
    result = inspect(Archive(args.store, args.rights), args.financial, args.cutoff, face=args.face)
    print(json.dumps(result, indent=2, allow_nan=False))
