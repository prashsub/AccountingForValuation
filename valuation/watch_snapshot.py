"""Local dependency checks before reusing price-free assessment snapshots."""

import hashlib
import re
from pathlib import Path

from .annual_screen import read
from .assessment import load
from .bundles import check
from .company import bind
from .coverage import index, pinned
from .earnings import address
from .edgar import filings
from .evaluate import select
from .history import digest
from .inline_inventory import member
from .transfer import forward


def file_id(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def dependencies(cfg, issuer, at, rev):
    src = cfg["issuers"][issuer]
    check(src["metrics_allowed"] is True, "metrics disabled")
    d = bind(cfg, issuer, at)
    sym = src["symbol"]
    check(sym == d["alias"]["symbol"] and d["review"] == "assisted", "check alias and review")
    key = [rev, d]
    if d["mapping"] == "annual-ledger-1" and "selection" in d:
        from .refresh_facts import inputs

        try:
            _, _, uid = inputs(cfg, d)
            key.extend([src["facts_receipt"], uid])
        except (KeyError, OSError, ValueError, TypeError):
            key.append("unavailable")
    if d["mapping"] != "annual-ledger-1":
        ids = [file_id(src[k]) for k in ("facts", "submissions")]
        check(ids == src["hashes"], "revalidate exports")
        key.append(ids)
    if d["mapping"] != "fiscal-quarter-1":
        feed = read(cfg["annual"])
        check(
            feed["metrics_allowed"] is True and not feed["quotes"] and feed["synthetic"] is False,
            "restricted feed",
        )
        from .transfer_annual import source_date

        stamp = source_date(feed, d)
        (doc,) = [x for x in feed["filings"] if x["symbol"] == sym and x["valid_from"] == stamp]
        path = Path(cfg["manifest"])
        entry = index(pinned(path))[sym, stamp]
        (current,) = entry["chain"]
        member(path.parent, current["files"][current["primary"]])
        if d["mapping"] == "annual-ledger-1":
            member(path.parent, entry["submissions"])
        folder = Path(cfg["inventory"])
        link = read(folder / address(entry))
        (uid,) = link["inventories"]
        check(
            re.fullmatch("[0-9a-f]{64}", uid) and file_id(folder / (uid + ".json")) == uid,
            "changed inventory",
        )
        key.extend([entry, doc, link, read(cfg["reviews"]).get(link["source"])])
    if d["mapping"] == "business-1":
        p = select(cfg["profiles"], sym, at)
        check(all(src[k] == cfg[k] for k in ("facts", "submissions")), "issuer exports")
        key.extend([p, cfg.get("persistence", {}).get(at)])
        path = Path(cfg["terms"])
        (terms,) = [
            x
            for x in pinned(path).values()
            if x["security"] == d["security"] and x["through"] == current["end"]
        ]
        for receipt in terms["documents"].values():
            member(path.parent, receipt)
        key.append(terms)
        path = Path(cfg["interim"])
        meta = filings(read(src["submissions"]), issuer)
        for item in pinned(path):
            if item["submissions"] == ids[1] and meta[item["accession"]]["available"] <= at:
                member(path.parent, item["receipt"])
                key.append(item)
        directory = Path(cfg["quarter_store"])
        check(directory.name == "quarters", "inventory scope")
        load(directory.parent, "quarters", p["inventory_id"])
    return digest(key)


def snapshot(cfg, issuer, at, rev):
    root = Path(cfg["output"])
    uid = dependencies(cfg, issuer, at, rev)
    ref = root / "reuse" / (uid + ".json")
    if ref.is_file():
        pointer = read(ref)
        check(pointer["proof"] == digest([uid, pointer["snapshot"]]), "changed index")
        r = load(root, "snapshots", pointer["snapshot"])
        check(r["issuer"] == issuer and r["cutoff"] == at and "market" not in r, "stale snapshot")
        return dict(r, snapshot=pointer["snapshot"]), True
    r = forward(cfg, issuer, at)
    if r["status"] in ("indicative", "earnings only", "reconciled"):
        check(uid == dependencies(cfg, issuer, at, rev), "source changed during run")
        ref.parent.mkdir(parents=True, exist_ok=True)
        from .history import encode

        out = dict(snapshot=r["snapshot"], proof=digest([uid, r["snapshot"]]))
        tmp = ref.with_suffix(".tmp")
        tmp.write_text(encode(out), encoding="utf8")
        tmp.replace(ref)
    return r, False
