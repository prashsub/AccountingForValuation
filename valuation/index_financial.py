"""Private, opt-in financial-sector extension to one historical recovery run."""

import argparse
import json
from collections import Counter
from pathlib import Path
from zipfile import ZipFile

from . import index_recovery as rec
from . import index_settlement as prices
from .anchor import RATES
from .index_annual import annual
from .index_screen import csv_bytes, digest
from .index_sources import atomic, day, encoded

VERSION = "financial-screen-1"
CAPITAL = {"PreferredStockIncludingAdditionalPaidInCapital",
           "PreferredStockIncludingAdditionalPaidInCapitalNetOfDiscount"}
VALUE = {"PreferredStockValue", "PreferredStockValueOutstanding"}
FIELDS = {"parent_equity", "preferred", "preferred_shares", "preferred_issued_shares",
          "preferred_dividends", "closing_shares", "basic_shares", "common_income"}


def eligible(x):
    return (x["sector"] == "Financials" and x["reason"] == "specialist"
            and "REIT" not in x["industry"].upper())


def carrying(a, supplement=None):
    """Prefer inclusive carrying amounts. A rounded zero par line proves nothing here."""
    values = {a[k] for k in CAPITAL | VALUE if k in a and a[k] != 0}
    if supplement is not None:
        values.add(supplement)
    if (supplement is not None and (type(supplement) is not int or supplement <= 0)):
        raise ValueError("invalid preferred amount")
    if len(values) > 1 or any(type(n) is not int or n <= 0 for n in values):
        raise ValueError("conflicting preferred amounts")
    return next(iter(values), None)


def validate(review, grant, approval, run, session, symbols):
    if not grant:
        return False
    if (grant != dict(scope=VERSION, session=session, review_sha256=digest(encoded(review)),
                      approval_sha256=digest(encoded(approval)))
            or review.get("run") != run or review.get("session") != session
            or set(review.get("entries", {})) != symbols):
        raise ValueError("sector permission mismatch")
    return True


def check_note(note, x, y, session):
    if not note:
        return
    prefix = f"https://www.sec.gov/Archives/edgar/data/{int(x['cik'])}/"
    if (note.get("end") != y["end"] or note.get("eps") != y["values"].get("basic_eps")
            or any(k in note and note[k] is not True for k in ("eps_reviewed", "issued_label"))
            or not isinstance(note.get("sources"), list) or not note["sources"] or not note.get("reason")
            or not all(url.startswith(prefix) and ".." not in url for url in note["sources"])
            or not day(y["end"]) < day(y["filed"]) <= day(note["available_by"]) < day(session)):
        raise ValueError("unverified sector note")


def amendment_ok(doc, y, note, session):
    if y["flags"] != ["amendment"] or note.get("correction") not in ("format", "control date"):
        return False
    seen = set()
    original, amended = set(), set()
    for name, data in doc["facts"].get("us-gaap", {}).items():
        for unit, facts in data["units"].items():
            for p in facts:
                if p["end"] != y["end"]:
                    continue
                instant = name in rec.DOLLARS | rec.SHARES | CAPITAL and not p.get("start")
                if instant and p["form"] == "10-K" and p["accn"] == y["accession"]:
                    original.add((name, unit, p["val"]))
                if (p["form"] == "10-K/A"
                        and y["filed"] <= p["filed"] < session):
                    if p["filed"] > note["available_by"]:
                        return False
                    seen.add(p["accn"])
                    if instant:
                        amended.add((name, unit, p["val"]))
                    for field in FIELDS | {"basic_eps", "net_income", "minority"}:
                        for old in y["evidence"][field]:
                            if (name == old["tag"] and p.get("start") == old["start"]
                                    and (unit != old["unit"] or p["val"] != old["value"])):
                                return False
    return seen == {note.get("amendment")} and original == amended


def allocation(x, y, doc, note):
    v = y["values"]
    gaap = doc["facts"].get("us-gaap", {})
    a = rec.instant_facts(gaap, y, rec.SHARES | CAPITAL | VALUE | {rec.TOTAL, "MinorityInterest"})
    pref = carrying(a, note.get("preferred"))
    if not pref and not note.get("classes") and not note.get("issued_label"):
        return rec.recover(x, y, doc)
    amount = v.get("parent_equity")
    origin = "parent"
    if amount is None and rec.TOTAL in a and "MinorityInterest" in a:
        amount = a[rec.TOTAL] - a["MinorityInterest"]
        origin = "total less minority"
    if not amount or amount <= 0 or (rec.TOTAL in a and "MinorityInterest" in a
                                     and a[rec.TOTAL] - a["MinorityInterest"] != amount):
        return {"hold": "parent equity unresolved"}
    avg = v.get("basic_shares")
    observed = rec.cover_observation(doc, x)
    fallback = rec.prior.cover(doc, x, avg)
    pair = rec.denominator(a, observed, fallback)
    proof = "preferred carrying amount"
    check = "no arithmetic comparison"
    if note.get("classes"):
        counts = note["classes"]
        if (not isinstance(counts, list) or len(counts) < 2 or any(
                type(c) is not int or c <= 0 for c in counts) or "closing_shares" in v
                or note.get("rights") not in ("equal common", "equal participation")
                or (y["senior_evidence"] != (note["rights"] == "equal participation"))
                or pref or not avg or abs(sum(counts) - avg) > .05 * avg):
            return {"hold": "class economics unresolved"}
        pair = sum(counts), "reviewed equivalent units"
        proof = note["rights"]
    elif note.get("issued_label") is True:
        issued = a.get("CommonStockSharesIssued")
        treasury = a.get("TreasuryStockCommonShares")
        if (not issued or not treasury or issued <= treasury or v.get("closing_shares") != issued
                or not observed or abs(issued - treasury - observed[1]) * 100 > issued - treasury
                or y["senior_evidence"] or v.get("preferred_shares") != 0 or pref):
            return {"hold": "unresolved share discrepancy"}
        pair = issued - treasury, "reviewed issued less treasury"
        proof = "preferred_shares"
        check = "issued label and cover corroborated"
    if not pair:
        return {"hold": "closing shares unresolved"}
    n, source = pair
    if (not avg or not .5 < avg / n < 2 or (observed and abs(observed[1] - n) * 20 > n)):
        return {"hold": "conflicting share basis"}
    if source in ("reported", "cover"):
        check = rec.share_check(a, n, observed if source == "reported" else None)
        if check == "unresolved share discrepancy":
            return {"hold": check}
    method = "cover" if source == "cover" else "annual"
    result = dict(method=method, denominator=source, shares=n, equity=origin, proof=proof,
                  share_date=fallback[0] if method == "cover" else y["end"], share_check=check)
    if observed:
        result.update(cover_date=observed[0], cover_count=observed[1])
    if pref:
        income = v.get("common_income")
        if (pref >= amount or not income or income <= 0 or v.get("preferred_shares") == 0
                or v.get("preferred_issued_shares") == 0):
            return {"hold": "unresolved preferred allocation"}
        delta = income / avg - x["eps"]
        if abs(delta) > .005 and note.get("eps_reviewed") is not True:
            return {"hold": "common EPS needs review"}
        result.update(parent_amount=amount, preferred_amount=pref, eps_difference=delta,
                      proof="reviewed preferred" if note.get("preferred") else
                      ", ".join(sorted(k for k in CAPITAL | VALUE if a.get(k) == pref)))
        amount -= pref
    return dict(result, equity_amount=amount, book=amount / n)


def analyze(stock, doc, session, point, entry):
    if (str(doc["cik"]).zfill(10) != stock["cik"] or any(
            stock[k] != entry.get(k) for k in ("company", "cik", "accession"))):
        raise ValueError("sector identity mismatch")
    years = annual(doc, day(session))
    if not years:
        return rec.result(stock, dict(stock, hold="no eligible annual"), {"hold": "no eligible annual"})
    y = years[0]
    if y["accession"] != entry.get("annual") or y["filed"] >= session:
        raise ValueError("stale financial filing")
    note = entry.get("note", {})
    check_note(note, stock, y, session)
    x = stock | {k: y[k] for k in ("end", "filed", "accession")}
    v = y["values"]
    eps = v.get("basic_eps")
    issue = None
    if y["flags"] and not amendment_ok(doc, y, note, session):
        issue = ", ".join(y["flags"])
    elif eps is None or eps <= 0:
        issue = "missing or nonpositive basic EPS"
    elif (any(y["missing"].get(k) not in (None, "absent") for k in FIELDS)
          or ("common_income" in v and v["common_income"] <= 0)):
        issue = "conflicting financial inputs"
    if issue:
        return rec.result(x, dict(x, hold=issue), {"hold": issue})
    x.update(eps=eps, benchmarks=[dict(rate=r, capitalization=eps / r) for r in RATES])
    points = [p for p in prices.share_points(doc) if p[1] < session]
    updated = dict(entry, accession=y["accession"], points=points)
    source = prices.compare_row(x, v, point, updated)
    try:
        info = allocation(x, y, doc, note) if source.get("close") else {"hold": source["hold"]}
    except ValueError as exc:
        info = {"hold": str(exc)}
    row = rec.result(x, source, info)
    if "book" in row:
        row.update(price_to_book=float(row["close"]) / row["book"],
                   eps_to_closing_book=eps / row["book"])
    if y["accession"] != stock["accession"]:
        row["superseding"] = stock["accession"]
    return dict(row, note=note.get("reason"), sources=" ".join(note.get("sources", [])))


def next_step(row):
    status = rec.category(row)
    if status == "point":
        return "validate claims and events"
    if status == "range":
        return "resolve common allocation"
    reason = row["hold_10"]
    if "REIT" in row.get("industry", "").upper():
        return "REIT policy paused"
    if reason in ("no convergent solution", "price overlaps book range", "residual sign uncertain"):
        return "report model limitation"
    if "nonpositive" in reason and "missing" not in reason:
        return "review nonpositive economics"
    if reason in ("no eligible close", "identity unclear"):
        return "resolve price identity"
    if any(t in reason for t in ("share", "split", "spin-off", "classes")):
        return "resolve classes and events"
    if "senior" in reason or "preferred" in reason:
        return "resolve common allocation"
    return "review annual evidence"


def summarize(rows):
    summary = rec.summarize(rows)
    issuers = {}
    for row in rows:
        key = row["cik"]
        if key in issuers and (row["next_step"] != issuers[key]["next_step"]
                               or row["after"] != issuers[key]["after"]):
            raise ValueError("competing issuer outcomes")
        issuers[key] = row
    items = list(issuers.values())
    financials = [r for r in items if r["segment"] == "financial"]
    summary.update(roadmap=dict(Counter(r["next_step"] for r in items)),
                   financials=dict(Counter(r["after"] for r in financials)),
                   financial_priced=sum(bool(r.get("close")) for r in financials),
                   insights=sum(r["after"] != "held" for r in items))
    return summary, items


def compute(folder, facts, paths, session, review, grant, consent, approval, sector, permission):
    allowed, rows = rec.compute(folder, facts, paths, session, review, grant, consent,
                                approval if permission else {})
    if not allowed:
        for row in rows:
            row.update(segment="", next_step="permission required", after="held")
        return False, rows
    _, stocks, _, _, groups = prices.intake(folder, paths)
    symbols = {x["symbol"] for x in stocks if eligible(x)}
    validate(sector, permission, approval, folder.name, session, symbols)
    points = {s: p for s, group in groups.items() for p in group if p["session"] == session}
    with ZipFile(facts) as z:
        for i, (x, baseline) in enumerate(zip(stocks, rows, strict=True)):
            s = x["symbol"]
            if s != baseline["symbol"]:
                raise ValueError("roster order changed")
            before = rec.category(baseline)
            if s in symbols:
                if before != "held" or baseline.get("close"):
                    raise ValueError("overlapping methods")
                doc = json.loads(z.read("CIK" + x["cik"] + ".json"))
                rows[i] = analyze(x, doc, session, points.get(s), sector["entries"][s])
                rows[i].update(route="financial", segment="financial")
            else:
                rows[i]["segment"] = "prior"
            rows[i].update(before=before, after=rec.category(rows[i]), next_step=next_step(rows[i]))
    return True, rows


def run(folder, facts, paths, session, review, grant, consent, approval, sector, permission, out):
    if (out.resolve().is_relative_to(folder.parent.parent.resolve())
            or (out.exists() and any(out.iterdir()) and not (out / VERSION).is_file())):
        raise ValueError("use a separate financial directory")
    allowed, rows = compute(folder, facts, paths, session, review, grant, consent, approval,
                            sector, permission)
    summary, items = summarize(rows)
    meta = dict(version=VERSION, session=session, annual=folder.name, authorized=allowed,
                review=digest(encoded(review)), grant=digest(encoded(grant)),
                consent=digest(encoded(consent)), approval=digest(encoded(approval)),
                sector=digest(encoded(sector)), permission=digest(encoded(permission)),
                warning="Private historical sensitivities. Conditional allocations and event assumptions.")
    return export(rows, items, summary, meta, out, VERSION)


def export(rows, items, summary, meta, out, version, extra_columns=()):
    for row in rows:
        if "parent_per_share" in row:
            row["ceiling_per_share"] = row.pop("parent_per_share")
    columns = ["symbol", "company", "before", "after", "segment", "next_step", "session",
               "close", "eps", "book", "ceiling_per_share", "route", "equity", "proof", "denominator"]
    columns += [f"{k}_{n}" for n in (10, 8, 12) for k in ("growth", "low", "high", "residual", "hold")]
    columns += ["price_to_book", "eps_to_closing_book", "shares", "share_date", "equity_amount",
                "parent_amount", "preferred_amount", "eps_difference", "share_check", "cover_count",
                "cover_date", "method", "annual_issue", "price_hold", "industry", "cik", "end",
                "filed", "accession", "superseding", "file", "line", "settlement", "note", "sources"]
    columns.extend(extra_columns)
    files = {"coverage.json": encoded(summary), "manifest.json": encoded(meta),
             "companies.csv": csv_bytes(columns, rows), "issuers.csv": csv_bytes(columns, items),
             "financials.csv": csv_bytes(columns, [r for r in items if r["segment"] == "financial"])}
    for status, name in (("point", "growth"), ("range", "bounds")):
        files[name + ".csv"] = csv_bytes(columns, [r for r in items if r["after"] == status])
    key = digest(encoded({k: digest(v) for k, v in files.items()}))
    atomic(out / version, b"private\n")
    for name, data in files.items():
        dest = out / "runs" / key / name
        if dest.exists():
            if dest.read_bytes() != data:
                raise ValueError("changed historical output")
        else:
            atomic(dest, data)
    atomic(out / "latest", (key + "\n").encode())
    return dict(id=key, coverage=summary)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("run", "facts", "review", "grant", "consent", "approval", "sector-review",
                "sector-grant", "out"):
        parser.add_argument("--" + key, type=Path, required=key in ("run", "facts", "review", "out"))
    parser.add_argument("--archives", type=Path, nargs="+", required=True)
    parser.add_argument("--session", required=True)
    a = parser.parse_args()

    def load(path):
        return json.loads(path.read_bytes()) if path else {}

    print(json.dumps(run(a.run, a.facts, a.archives, a.session, load(a.review), load(a.grant),
                         load(a.consent), load(a.approval), load(a.sector_review),
                         load(a.sector_grant), a.out), indent=2))


if __name__ == "__main__":
    main()
