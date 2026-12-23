"""Conservative annual screen. Never turn a filing-date lag into a current verdict."""

import json
import os
from datetime import date
from pathlib import Path
from statistics import median

from .accounting import roll_forward
from .edgar import available, ingest, link
from .history import preflight, record_batch
from .interim import trailing_common
from .model import numbers
from .research import conditional
from .screen import quotes_for
from .sessions import last_session


def reconcile(a, unit):
    numbers(unit)
    if unit <= 0:
        raise ValueError("state reporting increment in USD")
    for field in ("assets", "liabilities", "book", "shares", "income"):
        if field not in a:
            raise ValueError(f"missing {field} – inspect filing tags, common claim and units")
        numbers(a[field])
    if min(a["book"], a["income"], a["shares"]) <= 0:
        raise ValueError("nonpositive book, income or shares – separate treatment required")
    if ("preferred" in a and a["preferred"] != 0) or (
        "total_equity" in a and a["total_equity"] != a["book"]
    ):
        raise ValueError("preferred or noncontrolling interest – reconcile other claims")
    if abs(a["assets"] - a["liabilities"] - a["book"]) > 1.5 * unit:
        raise ValueError("balance sheet fails rounding tolerance – review scope and other claims")


def annual(doc, issuer, *, interval="annual", period_start=None):
    m = doc["metadata"]
    a = dict(
        m,
        cik=doc.get("cik"),
        retrieved=doc["retrieved"],
        sources=doc["sources"],
        mapping=doc["mapping"],
        scope=doc["scope"],
        taxonomy=doc["taxonomy"],
        provenance={},
    )
    for f in doc["facts"]:
        k = f["field"]
        duration = (
            interval
            if k
            in (
                "income",
                "net",
                "basic",
                "eps",
                "basic_eps",
                "diluted",
                "revenue",
                "ordinary_dps",
                "comprehensive",
            )
            else "instant"
        )
        if period_start and f["start"] and f["start"] != period_start:
            continue
        if f["end"] != m["end"] or f["duration"] != duration:
            continue
        if k in a and a["provenance"][k] != f:
            raise ValueError(f"conflicting {k} – resolve duplicate contexts")
        a[k] = f["val"]
        a["provenance"][k] = f
    if "income" not in a and issuer.get("net_is_common") is True and "net" in a:
        a["income"] = a["net"]
        a["provenance"]["income"] = a["provenance"]["net"]
    if "income" in a:
        a["start"] = a["provenance"]["income"]["start"]
    return a


def scenario(years, issuer):
    if len(years) < 4:
        raise ValueError("need four comparable annual balance sheets – import earlier filings")
    years = years[-4:]
    for a in years:
        reconcile(a, issuer["unit"])
    if not issuer.get("reviewed_through") == years[-1]["acc"] or issuer.get("stable") is not True:
        raise ValueError(
            "verify share class, splits, cyclicality, distress, restructurings and one-offs for latest accession"
        )
    for prev, cur in zip(years, years[1:]):
        if (date.fromisoformat(cur["start"]) - date.fromisoformat(prev["end"])).days != 1:
            raise ValueError("nonconsecutive fiscal years – reconcile calendar")
        if abs(cur["shares"] / prev["shares"] - 1) > 0.05:
            raise ValueError("material share change – reconcile splits, classes and issuance")
        bridge = issuer.get("bridges", {}).get(cur["acc"])
        if not bridge:
            raise ValueError("supply reviewed equity movements for " + cur["acc"])
        roll_forward(
            prev["book"],
            cur["income"],
            bridge["oci"],
            bridge["dividends"],
            bridge["issues"],
            bridge["buybacks"],
            bridge["direct"],
            cur["book"],
            4 * issuer["unit"],
        )
        cur["roe"] = cur["income"] / prev["book"]
    ratios = [a["roe"] for a in years[1:]]
    if max(ratios) - min(ratios) > 0.1 or max(ratios) > 0.5:
        raise ValueError("volatile or unusually high ROE – normalize capital and income")
    return dict(
        roe=median(ratios),
        earnings=median(ratios) * years[-1]["book"],
        method="illustrative median of three beginning common ROEs",
    )


def reviewed_statement(data, cik, cutoff):
    if available(data["filed"], data["accepted"]) > cutoff:
        return []
    a = dict(
        data,
        available=available(data["filed"], data["accepted"]),
        url=link(cik, data["acc"]),
        scope="consolidated",
        mapping="manual statement",
        form="10-K",
    )
    reconcile(a, a["unit"])
    if a.get("bridge"):
        b = a["bridge"]
        a["book_difference"] = roll_forward(
            b["opening"],
            a["income"],
            b["oci"],
            b["dividends"],
            b["issues"],
            b["buybacks"],
            b["direct"],
            a["book"],
            4 * a["unit"],
        )
        if b["opening_shares"] + b["issued_shares"] - b["retired_shares"] != a["shares"]:
            raise ValueError("share roll-forward failed")
    if abs(a["income"] / a["basic"] - a["eps"]) > 0.005:
        raise ValueError("check weighted average share units")
    return [a]


def analyze(row, docs, issuer, cutoff):
    known = sorted(
        (d for d in docs.values() if d["metadata"]["available"] <= cutoff),
        key=lambda d: (d["metadata"]["available"], d["metadata"]["acc"]),
    )
    row["inputs"]["accessions"] = [d["metadata"] for d in known]
    row["inputs"]["selections"] = {
        d["metadata"]["acc"]: {
            k: d[k]
            for k in (
                "payload_id",
                "selection_seq",
                "retrieved",
                "legacy_order_unknown",
                "amendment_state",
                "amendment_checks",
            )
            if k in d
        }
        for d in known
    }
    if any(d.get("legacy_order_unknown") for d in known):
        row["warnings"].append("Legacy filing selection order unknown. Reimport reviewed inputs.")
    for d in known:
        if "amendment_state" in d:
            row["warnings"].append(
                f"{d['metadata']['acc']} amendment facts {d['amendment_state']} "
                f"after {d['amendment_checks']} network checks. Review or force refresh."
            )
    row["inputs"]["bridges"] = {
        m["acc"]: issuer["bridges"][m["acc"]]
        for m in row["inputs"]["accessions"]
        if m["acc"] in issuer.get("bridges", {})
    }
    if not known:
        raise ValueError("no filings available by cutoff – check earlier history")
    row["available"] = known[-1]["metadata"]["available"]
    financial = {}
    for d in known:
        m = d["metadata"]
        if m["form"].startswith("10-K"):
            financial[m["end"]] = d
    years = row["annual"] = []
    for end in sorted(financial)[-4:]:
        a = annual(financial[end], issuer)
        years.append(a)
    if not years:
        raise ValueError("no annual anchor – inspect recent submissions")
    latest = years[-1]
    events = [
        d["metadata"]
        for d in known
        if d["metadata"]["available"] >= latest["available"]
        and d["metadata"]["form"].startswith(("8-K", "10-Q"))
    ]
    interim = [
        d
        for d in known
        if d["metadata"]["form"].startswith("10-Q") and d["metadata"]["end"] > latest["end"]
    ]
    if interim:
        try:
            doc = max(
                interim,
                key=lambda d: (
                    d["metadata"]["end"],
                    d["metadata"]["available"],
                    d["metadata"]["acc"],
                ),
            )
            row["ttm"] = trailing_common(latest, doc)
            flow = row["ttm"]["current_ytd"]
            row["quarter"] = annual(
                doc, issuer, interval=flow["duration"], period_start=flow["start"]
            )
            prior = row["ttm"]["prior_ytd"]
            revs = [
                x
                for x in doc["facts"]
                if x["field"] == "revenue"
                and x["start"] == prior["start"]
                and x["end"] == prior["end"]
            ]
            if len(revs) == 1:
                row["ttm"]["prior_revenue"] = revs[0]
        except ValueError as exc:
            row["warnings"].append(f"Trailing income unavailable: {exc}")
    if events and not issuer.get("study"):
        row["warnings"].append(
            "Subsequent or concurrent interim/event filing – inspect 10-Q and 8-K materiality."
        )
    if any(
        m["form"].endswith("/A")
        and m["end"] >= (latest["end"] if issuer.get("study") else years[0]["end"])
        for m in row["inputs"]["accessions"]
    ):
        row["warnings"].append("Amendment present – check revised periods before forecasting.")
    if (
        issuer["industry"] != "operating"
        or issuer["class"] != "common"
        or known[-1]["sic"].startswith("6")
    ):
        raise ValueError("separate claim or financial sector model required")
    if issuer.get("unit") is None:
        raise ValueError(
            "confirm statement rounding increment, net income scope and common share class"
        )
    reconcile(latest, issuer["unit"])
    if not row["warnings"] and not issuer.get("study"):
        row["scenario"] = scenario(years, issuer)


def refresh(db, cfg, args, policy, rev):
    from .cli import read

    cutoff = date.fromisoformat(args.as_of or cfg.get("cutoff") or date.today().isoformat())
    if cutoff > date.today():
        raise ValueError("future cutoff")
    pricefile = Path(cfg.get("prices", "private/prices.csv"))
    quotes = read(pricefile) if pricefile.is_file() else []
    batch = []
    identities = [(i["cik"], i["class"]) for i in cfg["issuers"]]
    if len(set(identities)) != len(identities) or len(
        set(i["security"] for i in cfg["issuers"])
    ) != len(identities):
        raise ValueError("duplicate security or CIK/class")
    requested = cutoff
    plans = []
    for issuer in cfg["issuers"]:
        cutoff = (
            requested
            if args.as_of
            else min(requested, date.fromisoformat(issuer.get("study_date", requested.isoformat())))
        )
        keys = (issuer["cik"] + "/" + issuer["class"], issuer["security"])
        plans.append((keys, cutoff.isoformat()))
    if not args.as_of:
        preflight(db, plans)
    for issuer, (keys, day) in zip(cfg["issuers"], plans, strict=True):
        cutoff = date.fromisoformat(day)
        sym, cik = issuer["security"], issuer["cik"]
        row = dict(
            security=sym,
            inputs=dict(
                issuer={
                    k: v for k, v in issuer.items() if k not in ("statement", "bridges", "study")
                }
            ),
            policy=policy,
            cutoff=cutoff.isoformat(),
            status="Insufficient evidence",
            warnings=[],
        )
        try:
            if issuer.get("exclusion") and issuer["industry"] != "operating":
                row["warnings"].append(issuer["exclusion"])
                row["status"] = "Separate method required"
            elif "statement" in issuer:
                if not args.offline:
                    raise ValueError("use --offline for manual statement pilot")
                row["annual"] = reviewed_statement(issuer["statement"], cik, row["cutoff"])
                if row["annual"]:
                    row["inputs"]["statement"] = issuer["statement"]
                    row["available"] = row["annual"][0]["available"]
                row["warnings"].append(
                    "Manual statement check only – import four annual filings and review later events."
                )
            else:
                docs, state = ingest(
                    db,
                    cik,
                    cfg.get("imports", "private/imports"),
                    args.offline,
                    os.getenv("SEC_USER_AGENT", ""),
                    cfg.get("force", False),
                )
                print(sym, state)
                try:
                    analyze(row, docs, issuer, row["cutoff"])
                except (ValueError, KeyError, TypeError) as exc:
                    row["warnings"].append(str(exc))
                    if issuer.get("study") and row["cutoff"] == issuer["study_date"]:
                        row["failed"] = True
            if issuer["industry"] != "operating" and not issuer.get("exclusion"):
                row["warnings"].append("Excluded industry – use a separate model.")
        except (OSError, KeyError, TypeError, ValueError, IndexError, AttributeError) as exc:
            row["failed"] = True
            row["warnings"].append(
                f"Filing check failed ({type(exc).__name__}): {exc}. Retry or import local JSON."
            )
        try:
            quote = quotes_for(quotes, sym, cutoff)
            row["quote"] = quote
            if quote["date"] != last_session(cutoff).isoformat() or quote["date"] < row.get(
                "available", "0001-01-01" if issuer.get("exclusion") else "9999-12-31"
            ):
                raise ValueError(
                    "stale or predates filing availability – supply later session close"
                )
        except (ValueError, KeyError, TypeError) as exc:
            row["price_error"] = str(exc)
        if issuer.get("study") and row["cutoff"] == issuer["study_date"] and not row.get("failed"):
            try:
                refs = json.loads(Path(cfg["statements"]).read_text(encoding="utf8"))
                row["revision_key"] = rev
                # Publish a scenario only after every counterfactual reconciles.
                candidate = dict(row, warnings=list(row["warnings"]))
                try:
                    conditional(candidate, refs, issuer["study"], db)
                except (KeyError, IndexError, TypeError, ValueError, OSError, ZeroDivisionError):
                    if "checks" in candidate:
                        row["checks"] = candidate["checks"]
                    raise
                row = candidate
            except (KeyError, IndexError, TypeError, ValueError, OSError, ZeroDivisionError) as exc:
                row["warnings"].append(f"Study withheld – check evidence: {exc}")
                row["failed"] = True
        elif not issuer.get("exclusion"):
            row["warnings"].append(
                "Fiscal anchor only – current price comparison requires dated rolling forecasts."
            )
        if "price_error" in row:
            row["warnings"].append(row["price_error"])
        batch.append((keys, row))
    return record_batch(db, batch, rev, bool(args.as_of))
