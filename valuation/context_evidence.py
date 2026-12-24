"""Replay opt-in context evidence against the pinned filing chain, offline."""

import hashlib
import json
import re
from datetime import date
from decimal import Decimal

from .bundles import Capture, capture, check
from .edgar import available, duration
from .inline_inventory import READER, address, inventory, key
from .observations import exact_amounts, instant

USD = [["{http://www.xbrl.org/2003/instance}unit", "{http://www.xbrl.org/2003/iso4217}USD"]]


def validate_chain(entry):
    reports = entry["chain"]
    check(entry["status"] == "captured" and reports, "no complete capture")
    accessions = [r["acc"] for r in reports]
    check(accessions == entry["accessions"] and len(set(accessions)) == len(reports), "chain")
    form = reports[0]["form"]
    check(form in ("10-K", "10-Q"), "missing base")
    last = ""
    for i, r in enumerate(reports):
        accepted = instant(r["accepted"])
        check(
            r["form"] == (form + "/A" if i else form)
            and r["end"] == reports[0]["end"]
            and date.fromisoformat(r["end"]) <= date.fromisoformat(r["filed"])
            and r["available"] == available(r["filed"], r["accepted"])
            and date.fromisoformat(r["available"]) <= date.fromisoformat(entry["cutoff"])
            and last < accepted,
            "ineligible revision",
        )
        last = accepted


ATTRIBUTION = (
    "ProfitLoss",
    "NetIncomeLossAttributableToNoncontrollingInterest",
    "NetIncomeLossAvailableToCommonStockholdersBasic",
)


def attributed_income(observed):
    """Cross-check the signed attribution against an independent common numerator."""
    if not all(k in observed for k in ATTRIBUTION):
        return False
    if len({observed[k][:2] for k in ATTRIBUTION}) != 1:
        return False
    total, outside, common = (observed[k][2] for k in ATTRIBUTION)
    with exact_amounts():
        return total - outside == common


def controls(data, cik, report):
    """Test a narrow extraction scope. Claim and consolidation remain separate gates."""
    annual = report["form"].startswith("10-K")
    required = ["Assets", "Liabilities", "NetIncomeLoss" if annual else "ProfitLoss"]
    result = {}
    observed = {}
    while required:
        name = required.pop(0)
        hits = []
        for row in data["rows"]:
            if not re.fullmatch(r"\{https?://fasb.org/us-gaap/\d{4}\}" + name, row["concept"]):
                continue
            c = data["contexts"][row["context"]]
            if c["scope"] != "undimensioned" or c["axes"]:
                continue
            if name in ("Assets", "Liabilities"):
                if c["instant"] != report["end"] or c["start"] or c["end"]:
                    continue
            elif (
                c["instant"]
                or c["end"] != report["end"]
                or duration(c["start"], c["end"]) != ("annual" if annual else "quarter")
            ):
                continue
            check(c["entity"] == cik and c["scheme"] == "http://www.sec.gov/CIK", "identity")
            if (
                row["reason"]
                or row["nil"]
                or data["units"].get(row["unit"]) != USD
                or not Decimal(row["value"]).is_finite()
            ):
                return None, name
            hits.append((row, c))
        if not hits and name == "NetIncomeLoss":
            # Only an absent direct control permits this route. Never mask nil or conflicts.
            required.extend(ATTRIBUTION)
            continue
        if len({(r["concept"], c["start"], Decimal(r["value"])) for r, c in hits}) != 1:
            return None, name
        row, ctx = hits[0]
        observed[name] = row["concept"].split("}")[0], ctx["start"], Decimal(row["value"])
        result[name] = [
            dict(concept=r["concept"], context=r["context"], ordinal=r["ordinal"], unit=r["unit"])
            for r, _ in hits
        ]
    if annual and "NetIncomeLoss" not in result and not attributed_income(observed):
        return None, "parent attribution"
    return result, None


def verify(root, folder, entry):
    """Only complete, identical inventories can demonstrate extraction."""
    source = key(entry)
    path = folder / address(entry)
    if not path.is_file():
        return (
            "unattempted",
            "No inventory for this issuer and cutoff. Run offline extraction.",
            None,
        )
    evidence = dict(source=source, reader=READER, reports=[])
    try:
        validate_chain(entry)
        record = json.loads(path.read_bytes())
        check(record["source"] == source and record["reader"] == READER, "binding")
        check(list(record["accessions"]) == entry["accessions"], "order")
        store = Capture(root)
        missing = []
        for report, uid in zip(entry["chain"], record["inventories"], strict=True):
            acc = report["acc"]
            check(re.fullmatch("[0-9a-f]{64}", uid), "invalid inventory ID")
            item = dict(accession=acc, inventory=uid, end=report["end"])
            evidence["reports"].append(item)
            data = (folder / (uid + ".json")).read_bytes()
            check(hashlib.sha256(data).hexdigest() == uid, "inventory changed")
            original = {k: v for k, v in report.items() if k not in ("files", "index", "scope")}
            check(capture(store, entry["cik"], original) == report, "changed capture")
            obj = json.loads(data)
            check(obj["accession"] == acc and obj["schema"] == "inventory-1", "wrong inventory")
            rebuilt = inventory(root, report)
            check(json.dumps(rebuilt, sort_keys=True).encode() == data, "extraction differs")
            matches, field = controls(obj, entry["cik"], report)
            if field:
                missing.append(f"{acc} {field}")
            item["controls"] = matches
        if missing:
            return (
                "withheld",
                "Review period, USD unit, scope or conflicts for " + ", ".join(missing),
                evidence,
            )
    except ImportError:
        return (
            "failed",
            "Install the optional pinned inventory reader to verify the sources.",
            evidence,
        )
    except (ValueError, KeyError, OSError, TypeError, IndexError, ArithmeticError, SyntaxError):
        return (
            "failed",
            "Inventory, filing chain or receipt mismatch. Recheck the pinned sources.",
            evidence,
        )
    return "passed", None, evidence
