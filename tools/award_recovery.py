"""Read-only award activity and tax settlement checks on a dated retained filing."""
import argparse
from collections import defaultdict
from datetime import date, timedelta
import json
from pathlib import Path

from valuation.annual_notes import SHARES, USD, X
from valuation.component_bridge import RSU, precise
from valuation.financial_reader import reopen
from valuation.financial_store import Archive, require
from valuation.statement_audit import review_period
from valuation.statement_views import gaap, same_units

PREFIX = RSU.removesuffix("VestedInPeriod")
MOVES = {"GrantsInPeriod": "granted", "VestedInPeriod": "vested",
         "ForfeitedInPeriod": "forfeited", "AdjustmentForPerformanceAchievement": "performance"}
TAX = {"PaymentsRelatedToTaxWithholdingForShareBasedCompensation": "cash",
       "AdjustmentsRelatedToTaxWithholdingForShareBasedCompensation": "equity"}


def resolve(rows):
    amount = None
    if rows and all(not row.get("reason") and row["value"] is not None for row in rows):
        try:
            amount = precise(rows)
        except ValueError:
            pass
    return dict(amount=amount, evidence=[{k: row[k] for k in
                ("key", "context", "ordinal", "concept", "value", "decimals")} for row in rows])


def analyze(inventory, issuer, start, end):
    opening = (date.fromisoformat(start) - timedelta(days=1)).isoformat()
    groups = defaultdict(lambda: defaultdict(list))
    tax = defaultdict(list)
    for row in inventory["rows"]:
        ctx = inventory["contexts"].get(row["context"])
        if not ctx or ctx["entity"] != issuer or ctx["scheme"] != "http://www.sec.gov/CIK":
            continue
        tag = gaap(row["concept"])
        units = inventory["units"].get(row["unit"])
        flow = (ctx["start"], ctx["end"]) == (start, end) and ctx["instant"] is None
        if ctx["scope"] == "undimensioned" and not ctx["axes"]:
            if flow and tag in TAX and same_units(units, [[X + "unit", USD]]):
                tax[TAX[tag]].append(row)
            continue
        if (ctx["scope"] != "dimensional" or len(ctx["axes"]) != 1
                or not same_units(units, [[X + "unit", SHARES]])):
            continue
        location, axis, member = ctx["axes"][0]
        if location != X + "segment" or gaap(axis) != "AwardTypeAxis":
            continue
        # Candidate only. Never combine an issuer extension with a standard movement.
        local = row["concept"].partition("}")[2]
        if not tag and flow and local in {PREFIX + "PerformanceAdjustment",
                                         PREFIX + "AdjustmentForPerformanceAchievement",
                                         PREFIX + "IncreaseDueToAcquisition"}:
            groups[axis, member]["extension"].append(row)
            continue
        if not tag or not tag.startswith(PREFIX):
            continue
        suffix = tag[len(PREFIX):]
        if suffix == "NonvestedNumber" and ctx["instant"] in (opening, end):
            field = "opening" if ctx["instant"] == opening else "closing"
        elif flow and suffix in MOVES:
            field = MOVES[suffix]
        else:
            continue
        groups[axis, member][field].append(row)

    output = []
    for (axis, member), observations in sorted(groups.items()):
        names = ["opening", "granted", "vested", "forfeited", "closing"]
        if "performance" in observations:
            names.append("performance")
        evidence = {name: resolve(observations.get(name, [])) for name in names}
        v = {name: item["amount"] for name, item in evidence.items()}
        residual = None
        if all(x is not None and (x >= 0 or name == "performance") for name, x in v.items()):
            residual = v["opening"] + v["granted"] - v["vested"] - v["forfeited"] - v["closing"]
            if "performance" in v:
                residual += v["performance"]
        extension = resolve(observations.get("extension", []))
        alternative = None
        if residual is not None and "performance" not in v and extension["amount"] is not None:
            alternative = residual + extension["amount"]
        # A grant-only line may be shown inside a combined printed table. Show the
        # arithmetic separately and require original table review before any use.
        separate = None
        if (gaap(member) == "RestrictedStockMember" and residual is not None
                and "extension" not in observations and "performance" not in v):
            for (other_axis, other), lines in groups.items():
                if (other_axis == axis and gaap(other) == "PerformanceSharesMember"
                        and set(lines) == {"granted"}):
                    proof = resolve(lines["granted"])
                    if proof["amount"] is not None and proof["amount"] > 0:
                        separate = dict(member=other, grant=proof,
                                        difference_if_combined=residual + proof["amount"])
        output.append(dict(axis=axis, member=member, fields=evidence, difference_shares=residual,
                           separate_grant_candidate=separate,
                           extension_candidate=extension, difference_if_included=alternative))
    taxes = {name: resolve(tax[name]) for name in TAX.values()}
    cash, equity = taxes["cash"]["amount"], taxes["equity"]["amount"]
    delta = cash - equity if cash is not None and equity is not None else None
    return dict(awards=output, withholding=taxes, cash_less_equity_usd=delta,
                scope="Review candidates against the original table. Vesting does not establish settlement, share issuance "
                      "or a change in tax payable. No ownership or valuation approval.")


def check(db, financial, cutoff, slot):
    snapshot = reopen(db, financial, cutoff)
    issuer = snapshot["identity"]["issuer"]
    period = snapshot["accounts"]["periods"][slot]
    proof = review_period(db, period["mapping"], issuer, cutoff)
    oid = proof["observation"]
    require(oid == snapshot["observations"][slot], "changed observation")
    mapped = db.get(proof["mapping"], cutoff)["data"]["value"]
    require(mapped["start"] == period["start"] and mapped["source"] == period["source"],
            "different period")
    inventory = db.get(oid, cutoff)["data"]["value"]
    start, end = mapped["start"], mapped["source"]["end"]
    return dict(financial=financial, cutoff=cutoff, slot=slot, observation=oid,
                primary=proof["primary"], start=start, end=end,
                **analyze(inventory, issuer, start, end))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("store", type=Path)
    parser.add_argument("rights", type=Path)
    parser.add_argument("financial")
    parser.add_argument("cutoff")
    parser.add_argument("slot", choices=["annual", "previous", "oldest", "current", "prior"])
    args = parser.parse_args()
    print(json.dumps(check(Archive(args.store, args.rights), args.financial, args.cutoff,
                           args.slot), allow_nan=False))
