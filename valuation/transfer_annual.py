"""Project reconciled annual evidence without requiring a valuation or class inference."""

import json
from pathlib import Path

from . import earnings
from .annual_screen import read
from .assessment import store
from .bundles import check
from .company import confirm
from .coverage import index, pinned
from .edgar import filings
from .inline_inventory import member


def parent(assets, liabilities, reported, total, outside):
    check(assets is not None and liabilities is not None, "missing balance sides")
    net = assets - liabilities
    if total is not None:
        check(total == net, "consolidated mismatch")
    if outside is not None:
        check(total is not None or reported is not None, "unconfirmed total")
        check(reported is None or net == reported + outside, "parent mismatch")
        return net - outside
    check(reported is not None and reported == net, "unresolved parent presentation")
    return reported


def balances(assets, liabilities, reported, total, outside):
    if reported is None and outside is None:
        check(
            total is not None
            and assets is not None
            and liabilities is not None
            and assets == liabilities + total,
            "unverified consolidated balance",
        )
        return total, None
    return total, parent(assets, liabilities, reported, total, outside)


def source_date(feed, d):
    t = d["scope"]["cutoff"]
    if "selection" not in d or d["mapping"] != "annual-ledger-1":
        return t
    # The inventory is reusable only for the identical filed annual. A different
    # decision date gets no inherited dated interpretation or market rights.
    options = [
        v["valid_from"]
        for v in feed["filings"]
        if v["issuer"] == d["issuer"]
        and v["accession"] == d["scope"]["annual"]
        and v["symbol"] == d["alias"]["symbol"]
    ]
    if t in options:
        return t
    (stamp,) = options
    return stamp


def bind_annual(cfg, d):
    issuer = d["issuer"]
    at = d["scope"]["cutoff"]
    sym = d["alias"]["symbol"]
    feed = read(cfg["annual"])
    check(
        feed["metrics_allowed"] is True and feed["synthetic"] is False and not feed["quotes"],
        "restricted feed",
    )
    manifest = Path(cfg["manifest"])
    stamp = source_date(feed, d)
    entry = index(pinned(manifest))[sym, stamp]
    check(entry["cik"] == issuer, "manifest issuer")
    sub = json.loads(member(manifest.parent, entry["submissions"]))
    check(sym in sub["tickers"] and d["security"].split(":")[1] in sub["exchanges"], "listing")
    sequence = sorted(
        [
            z
            for z in filings(sub, issuer).values()
            if z["available"] <= at and z["form"].startswith("10-")
        ],
        key=lambda z: z["end"],
    )
    annual = [z for z in sequence if z["form"].startswith("10-K")][-1]
    confirm(d, annual, None)
    check(
        [x["form"] for x in sequence if x["end"] == annual["end"]] == ["10-K"], "review amendments"
    )
    (doc,) = [x for x in feed["filings"] if x["symbol"] == sym and x["valid_from"] == stamp]
    check(
        doc["accession"] == annual["acc"]
        and doc["end"] == annual["end"]
        and doc["accepted"] == annual["accepted"],
        "filing mismatch",
    )
    from .decisions import day

    days = (day(doc["end"]) - day(doc["start"])).days + 1
    check(
        days in ((364, 371) if d["calendar"] == "weeks" else (365, 366)),
        "revalidate fiscal calendar",
    )
    ledger, _ = earnings.restore(
        doc,
        entry,
        manifest.parent,
        Path(cfg["inventory"]),
        read(cfg["reviews"]),
        statements_only=True,
    )
    if stamp != at:
        from .annual_adapter import adapt
        from .earnings import address

        folder = Path(cfg["inventory"])
        (uid,) = read(folder / address(entry))["inventories"]
        row = entry["chain"][0]
        doc, ledger = adapt(
            dict(entry, cutoff=at),
            doc["normalization"]["proof"],
            read(folder / (uid + ".json")),
            None,
            primary=member(manifest.parent, row["files"][row["primary"]]),
            with_ledger=True,
        )
        check(
            doc["accession"] == d["scope"]["annual"] and annual["available"] <= at,
            "reused annual scope",
        )
    return ledger, doc, annual, sequence[-1]


def native(ledger, doc):
    observations = []
    for role in (
        "assets",
        "liabilities",
        "book",
        "total_equity",
        "minority",
        "net",
        "income",
        "basic",
        "diluted",
    ):
        f = ledger.fields.get(role)
        if not f:
            continue
        for i in set(f.ids):
            ref = ledger.refs[i]
            cell = ref["row"]
            context = ref["context"]
            observations.append(
                [
                    doc,
                    dict(
                        role=role,
                        concept=cell["concept"],
                        start=context["start"],
                        end=context["end"] or context["instant"],
                        context=cell["context"],
                        axis=context["axes"],
                        unit=cell["unit"],
                        scale=cell["scale"],
                        decimals=cell["decimals"],
                        locator=cell["locator"] or str(i),
                        value=cell["value"],
                    ),
                ]
            )
    return observations


def build(cfg, d, r):
    ledger, doc, annual, last = bind_annual(cfg, d)
    proof = doc["normalization"]
    k = dict(
        company=d,
        source=proof["proof"]["source"],
        filing=annual,
        latest=last,
        observed=doc["observed"],
    )
    r["knowledge"] = dict(k, vintage=store(Path(cfg["output"]), "knowledge", k))
    r["observations"] = native(ledger, annual)

    def get(name):
        cell = ledger.fields.get(name)
        if cell is None:
            return None
        check(cell.value == int(cell.value), "fractional dollars")
        return int(cell.value)

    total, b = balances(
        *[get(name) for name in ("assets", "liabilities", "book", "total_equity", "minority")]
    )
    r["annual"] = dict(
        book=b,
        income=get("net"),
        start=doc["start"],
        end=doc["end"],
        assets=get("assets"),
        liabilities=get("liabilities"),
        outside=get("minority"),
        book_rule="reported and tied"
        if get("book") is not None
        else "consolidated less disclosed minority",
        income_rule=ledger.fields["net"].rule if ledger.fields.get("net") else None,
        issues=proof["issues"],
        missing=proof["missing"],
    )
    if b is None:
        r["annual"].update(consolidated=total, book_rule="Parent allocation withheld")
        r["warnings"].append(
            "Obtain a parent-only balance or explicit noncontrolling interest. Consolidated equity alone cannot establish parent book."
        )
    r["status"] = "reconciled"
    try:
        hist = earnings.history(doc, ledger)
    except (KeyError, ValueError, TypeError, ArithmeticError):
        r["warnings"].append(
            "Verify class allocation and weighted EPS in the primary statements before using parent income as common."
        )
    else:
        r["annual"]["common"] = hist
        if hist["allocation"]:
            r["warnings"].append(
                "Participation reduces common earnings. Confirm award economics and common book allocation."
            )
    if "selection" in d:
        check(
            (d["selection"]["interim"] or d["selection"]["annual"])["acc"] == last["acc"],
            "changed filings",
        )
        return
    if last["end"] > annual["end"]:
        r["warnings"].append(
            f"Reconcile the later {last['form']} ending {last['end']} ({last['acc']}) and comparable interim cash, shares and payouts."
        )
    r["warnings"].append(
        "Annual context only. Confirm current class rights, ending shares, distributions, investment and operating history before estimating owner earnings."
    )
    r["warnings"].append("Verify permitted raw session price and split history separately.")
