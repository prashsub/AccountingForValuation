"""Reviewed end-of-session export. Store the evidence once, check live grants at use."""

import argparse
import re
from decimal import Decimal
from pathlib import Path
from urllib.parse import urlsplit

from .assessment import load, parse, store
from .bundles import check
from .decisions import day
from .observations import instant
from .sessions import last_session


def https(url):
    return isinstance(url, str) and urlsplit(url).scheme == "https" and urlsplit(url).hostname


def rights(grant):
    check(
        grant["local"] is True and grant["derived"] is True and https(grant["terms"]),
        "verify local and derived use rights",
    )


def eligible_session(at, session, known):
    check(
        day(known) <= day(session) == day(at) == last_session(day(at)),
        "incompatible trading session",
    )


def independent(receipts):
    check(len(receipts) >= 2, "missing independent corroboration")
    for name in ("source", "origin", "locator"):
        ids = {r[name].strip().casefold().split("#")[0].split("?")[0] for r in receipts}
        check("" not in ids and len(ids) == len(receipts), "duplicate source or underlying origin")


def resolve(item, grants):
    inst = item["instrument"]
    at = item["date"]
    security = item["security"]
    cik, exchange, claim = security.split(":")
    check(
        re.fullmatch("[0-9]{10}", cik)
        and exchange in ("Nasdaq", "NYSE")
        and claim == "common"
        and inst["security"] == security
        and inst["symbol"] == item["symbol"]
        and inst["currency"] == "USD"
        and inst["basis"] == "raw"
        and https(inst["identity_source"]),
        "security or basis",
    )
    check(
        https(inst["split_source"]) and day(inst["last_split"]) <= day(at) <= day(inst["through"]),
        "verify split history",
    )
    check(
        inst["entitlement"] in {"unchanged", "detached", "settled-ex"}
        and https(inst["distribution_source"])
        and inst["session"] == at,
        "verify distribution rights",
    )
    reviewed = instant(inst["reviewed"])
    receipts = item["receipts"]
    independent(receipts)
    closes = set()
    for p in receipts:
        origin = p["origin"]
        check(origin in grants, "origin permission revoked")
        rights(p["rights"])
        check(p["rights"] == grants[origin], "rights changed")
        check(
            https(p["locator"])
            and p["session"] == at
            and p["basis"] == "raw"
            and p["currency"] == "USD"
            and p["security"] == security
            and p["symbol"] == inst["symbol"]
            and p["kind"] == "session close",
            "conflicting receipt identity, basis or session",
        )
        eligible_session(at, p["session"], at)
        received = instant(p["observed"])
        check(at < received[:10] and received <= reviewed, "receipt timing")
        check(
            re.fullmatch(r"[0-9]+[.][0-9]{2}", p["close"]) and Decimal(p["close"]) > 0,
            "invalid close",
        )
        closes.add(Decimal(p["close"]))
    check(len(closes) == 1, "conflicting raw closes")
    return dict(
        session=at,
        security_id=security,
        currency="USD",
        basis="raw",
        last_split=inst["last_split"],
        observed=reviewed,
        close=str(closes.pop()),
        entitlement=inst["entitlement"],
        origins=sorted(p["origin"] for p in receipts),
    )


def import_export(export, root):
    """Require explicit attempts, even for a date with no usable receipts."""
    check(export["schema"] == "close-export-1", "unknown export")
    expected = {
        (symbol, sec, d) for symbol, sec in export["universe"].items() for d in export["dates"]
    }
    check(len(expected) == len(export["universe"]) * len(export["dates"]) > 0, "duplicate request")
    index = {}
    for row in export["attempts"]:
        key = row["symbol"], row["security"], row["date"]
        check(key in expected, "duplicate or unexpected attempt")
        expected.remove(key)
        if row["receipts"]:
            for receipt in row["receipts"]:
                rights(receipt["rights"])
        else:
            check(row["reason"].strip(), "explain missing quote")
        uid = store(root, "receipts", row)
        slots = index.setdefault(row["security"], {})
        check(row["date"] not in slots, "ambiguous alias")
        slots[row["date"]] = uid
    check(not expected, "missing attempts")
    return store(root, "imports", index)


def lookup(cfg, r):
    """No fallback to an old export after revocation or evidence withdrawal."""
    from .annual_screen import read
    from .history import digest

    check(
        digest({k: v for k, v in r.items() if k != "snapshot"}) == r["snapshot"], "changed freeze"
    )
    src = cfg["issuers"][r["issuer"]]
    check(
        src.get("price_allowed") is True and src.get("metrics_allowed") is True,
        "issuer permission withheld",
    )
    feed = read(cfg["annual"])
    check(
        feed.get("metrics_allowed") is True and feed.get("price_allowed") is True,
        "feed permission withheld",
    )
    options = cfg["bulk_close"]
    root = Path(options["root"])
    inst = r["knowledge"]["company"]["security"]
    at = r["cutoff"]
    index = load(root, "imports", options["index"])
    uid = index.get(inst, {}).get(at)
    check(uid, "no export for this session")
    item = load(root, "receipts", uid)
    check(
        item["symbol"] == r["symbol"] and item["security"] == inst and item["date"] == at,
        "different security or date",
    )
    check(item["receipts"], "no permitted raw close pair")
    return dict(resolve(item, options["grants"]), source=uid)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("export", type=Path)
    parser.add_argument("store", type=Path)
    args = parser.parse_args()
    print(import_export(parse(args.export.read_text(encoding="utf8")), args.store))


if __name__ == "__main__":
    main()
