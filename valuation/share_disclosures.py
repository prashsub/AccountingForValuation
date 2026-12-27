"""Supplementary proof of an explicit negative. Never substitute a missing cash amount."""

from .annual_notes import SHARES, X, primary_xml
from .financial_store import require
from .inline_inventory import IX, NIL
from .ledger_facts import numeric, supported
from .statement_views import gaap, same_units

PROOF = "employee-plan-share-proof"
PREFERRED = "PreferredStockSharesOutstanding"
BOUGHT = "StockRepurchasedDuringPeriodShares"
VERSION = "explicit-no-shares-2"


def literal(text, fmt, namespace, sign, scale):
    if text.lower() != "no" or sign is not None or fmt != "fixed-zero":
        return False
    if not supported(namespace, fmt, True):
        return False
    try:
        numeric("0", None, sign, scale)
    except (TypeError, ValueError):
        return False
    return True


def select(inv, tag, start, end):
    """Reject competing evidence, including program and shorter overlapping periods."""
    require(tag in (PREFERRED, BOUGHT) and (start is None) == (tag == PREFERRED), "share basis")
    selected = []
    for row in inv["rows"]:
        c = inv["contexts"].get(row["context"], {})
        name = row["concept"].partition("}")[2]
        if tag == BOUGHT:
            if not any(
                word in name
                for word in (
                    "Repurchas",
                    "TreasuryStockSharesAcquired",
                    "TreasuryStockValueAcquired",
                    "StockRetir",
                )
            ):
                continue
            if not c.get("start") or c["start"] > end or c["end"] < start:
                continue
        elif name != tag or c.get("instant") != end:
            continue
        if not (
            gaap(row["concept"]) == tag
            and c["scope"] == "undimensioned"
            and c.get("start") == start
            and (c.get("instant") or c.get("end")) == end
            and same_units(inv["units"].get(row["unit"]), [[X + "unit", SHARES]])
            and not row["nil"]
            and row["raw"].lower() == "no"
        ):
            return []
        selected.append(row)
    return selected


def word(node):
    """One printed word may label several periods, each independently transformed."""
    for part in node.iter():
        prefix, _, fmt = (part.get("format") or "").partition(":")
        if not (
            part.tag == IX + "nonFraction"
            and len(part) <= 1
            and part.get(NIL) in (None, "false", "0")
            and not part.get("continuedAt")
            and literal(
                "".join(part.itertext()).strip(),
                fmt,
                part.nsmap.get(prefix),
                part.get("sign"),
                part.get("scale", "0"),
            )
        ):
            return False
    return True


def evidence(db, observation, at, tag, start, end):
    """Bind the legacy rejected observation to its exact transform in original bytes."""

    def build(parents):
        (obs,) = parents
        inv = obs["data"]["value"]
        selected = select(inv, tag, start, end)
        if not selected:
            return {}
        sources = [db.get(key, at)["data"] for key in obs["parents"]]
        (source,) = [s for s in sources if s["identity"]["role"] == "primary"]
        raw = db._read("raw", source["sha256"])
        try:
            nodes = list(primary_xml(raw).iter(IX + "nonFraction"))
        except (ImportError, SyntaxError) as exc:
            raise ValueError("original inline reader required") from exc
        refs = []
        for row in selected:
            n = nodes[row["ordinal"]]
            prefix, _, fmt = (n.get("format") or "").partition(":")
            ctx = inv["contexts"][row["context"]]
            if not (
                row["sha256"] == source["sha256"]
                and ctx["entity"] == source["identity"]["issuer"]
                and ctx["scheme"] in ("http://www.sec.gov/CIK", "https://www.sec.gov/CIK")
                and word(n)
                and not n.get("continuedAt")
                and literal(row["raw"], fmt, n.nsmap.get(prefix), row["sign"], row["scale"])
            ):
                return {}
            refs.append(dict(key=row["key"], ordinal=row["ordinal"], namespace=n.nsmap[prefix]))
        return dict(concept=tag, start=start, end=end, shares=0, refs=refs, version=VERSION)

    return db.derive("mapping", at, [observation], VERSION, [tag, start, end], build)
