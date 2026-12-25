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


POLICY = "tiers-1"


def tier(receipts, grants):
    """Only user-reviewed origins can supply a market observation."""
    check(receipts, "missing source")
    for p in receipts:
        for field in ("source", "origin"):
            value = p.get(field)
            check(
                isinstance(value, str) and value.split("#")[0].split("?")[0].strip(),
                "missing source or origin ID",
            )
        grant = grants.get(p["origin"], {})
        for name in ("automation", "reputable"):
            flag = grant.get(name)
            check(
                type(flag) is bool and p.get("rights", {}).get(name) is flag,
                "review pinned and current price permissions",
            )
        mode = p.get("mode")
        check(mode in ("manual", "export", "automatic"), "unknown acquisition method")
        check(mode != "automatic" or grant["automation"], "automation not permitted")
        if mode == "manual":
            check(len(receipts) == 1, "keep manual scenarios separate")
            return "C"
        check(grant.get("reputable") is True, "review source quality")
    if len(receipts) > 1:
        independent(receipts)
        return "A"
    return "B"


def resolve(item, grants, *, policy=None):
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
    check(policy in (None, POLICY), "unknown price policy")
    if policy:
        grade = tier(receipts, grants)
    else:
        independent(receipts)
    closes = set()
    for p in receipts:
        origin = p["origin"]
        check(origin in grants, "origin permission revoked")
        rights(p["rights"])
        if policy:
            rights(grants[origin])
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
    result = dict(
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
    if policy:
        result.update(policy=policy, tier=grade)
    return result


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
    policy = options.get("policy")
    check(item["receipts"], "no permitted raw close" if policy else "no permitted raw close pair")
    if policy:
        k = r["knowledge"]
        doc = k.get("filing", {})
        periods = r.get("recovery", {}).get("periods", {})
        known = [p["source"]["available"] for p in periods.values()] or [doc["available"]]
        eligible_session(at, item["date"], max(known))
    return dict(resolve(item, options["grants"], policy=policy), source=uid)


def csv_export(text):
    """One record per source. Empty slots stay explicit in the rectangular panel."""
    import csv
    from io import StringIO

    reader = csv.DictReader(StringIO(text, newline=""), strict=True)
    check(
        reader.fieldnames == "symbol security date close instrument receipt reason".split(),
        "CSV header",
    )
    universe, dates, attempts = {}, {}, {}
    for row in reader:
        check(None not in row and None not in row.values(), "CSV field count")
        s, sec, d, close, inst, p, reason = row.values()
        day(d)
        check(
            s.strip()
            and sec.strip()
            and universe.setdefault(s, sec) == sec
            and len(set(universe.values())) == len(universe),
            "ambiguous instrument",
        )
        dates[d] = None
        key = s, d
        if reason.strip():
            check(key not in attempts and not (inst or close or p), "conflicting empty slot")
            attempts[key] = dict(symbol=s, security=sec, date=d, receipts=[], reason=reason)
            continue
        check(inst and close and p, "incomplete CSV observation")
        instrument, receipt = parse(inst), parse(p)
        check(
            isinstance(instrument, dict) and isinstance(receipt, dict) and "close" not in receipt,
            "invalid receipt metadata",
        )
        attempt = attempts.setdefault(
            key, dict(symbol=s, security=sec, date=d, instrument=instrument, receipts=[])
        )
        check(attempt.get("instrument") == instrument, "conflicting instrument evidence")
        attempt["receipts"].append(dict(receipt, close=close))
    check(attempts and len(attempts) == len(universe) * len(dates), "missing CSV slots")
    return dict(
        schema="close-export-1",
        universe=universe,
        dates=list(dates),
        attempts=list(attempts.values()),
    )


def audit(root, index, settings):
    """Receipt eligibility only. No price display or financial match."""
    policy = settings.get("policy")
    check(policy in (None, POLICY), "unknown price policy")
    rows = []
    for security, slots in load(root, "imports", index).items():
        for at, uid in slots.items():
            row = dict(session=at, security=security, tier="D")
            rows.append(row)
            try:
                item = load(root, "receipts", uid)
                check(item["security"] == security and item["date"] == at, "slot mismatch")
                if not item["receipts"]:
                    row.update(reason="No receipts. Review availability and rights.")
                    continue
                q = resolve(item, settings.get("grants", {}), policy=policy)
                row.update(tier=q.get("tier", "A"), origins=q["origins"], receipt=uid)
            except (KeyError, TypeError, ValueError, OSError, AttributeError):
                row.update(reason="Check grant, session, raw basis, claim and source agreement.")
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("export", type=Path)
    parser.add_argument("store", type=Path)
    parser.add_argument("--review", type=Path, help="Private current policy and grants JSON")
    parser.add_argument("--report", type=Path, help="Private receipt eligibility JSON")
    args = parser.parse_args()
    if bool(args.review) != bool(args.report):
        parser.error("supply both --review and --report")
    text = args.export.read_text(encoding="utf-8-sig")
    data = csv_export(text) if args.export.suffix.lower() == ".csv" else parse(text)
    index = import_export(data, args.store)
    if args.review:
        from .history import encode
        from .review import atomic

        settings = parse(args.review.read_text(encoding="utf8"))
        atomic(args.report, encode(dict(index=index, checks=audit(args.store, index, settings))))
    print(index)


if __name__ == "__main__":
    main()
