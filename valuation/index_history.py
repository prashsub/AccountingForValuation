"""Private optional historical EPS sensitivity and additional common-claim evidence."""

import argparse
import json
from collections import Counter
from pathlib import Path
from zipfile import ZipFile

from . import index_expansion as ex
from . import index_events as ev
from . import index_financial as sector
from . import index_recovery as rec
from . import index_refresh as refresh
from . import index_settlement as prices
from .index_claims import positive, require
from .index_screen import digest
from .index_sources import day, encoded, sha

VERSION = "statement-sensitivity-1"
EXTRA = ex.EXTRA + ("extension", "history_eps", "original_eps", "original_book", "original_hold_10")
ECONOMIC = ("review nonpositive economics", "report model limitation")


def tie(note, y):
    """Signed fiscal common components transcribed in dollars, never a plug."""
    parts = note["components"]
    require({"common", "retained", "oci"} <= set(parts) <= {
        "common", "paid_in", "retained", "oci", "treasury", "predecessor"}
        and all(type(n) is int for n in parts.values())
        and parts["common"] > 0 and parts.get("treasury", 0) <= 0
        and sum(parts.values()) == y["values"]["parent_equity"], "component mismatch")


def annual_count(doc, y, note, row):
    shares, stamp, kind = note["shares"], note["stamp"], note["count"]
    require(positive(shares) and type(shares) is int, "invalid shares")
    if kind == "printed cover":
        require(y["end"] <= stamp <= y["filed"] and (day(stamp) - day(y["end"])).days <= 60
                and note["equal_eps"] is True and len(note["classes"]) == 2
                and all(positive(x) and type(x) is int for x in note["classes"])
                and sum(note["classes"]) == shares and not y["values"].get("closing_shares")
                and .95 < y["values"]["basic_shares"] / shares < 1.05, "unconfirmed cover")
        return "cover"
    require(stamp == y["end"], "not fiscal")
    if kind == "existing":
        require(row["shares"] == shares and row["share_date"] == stamp
                and row["equity_amount"] == note["parent"] and row["method"] in ("annual", "parent bound")
                and not row.get("interim"), "prior count mismatch")
    else:
        a = rec.instant_facts(doc["facts"]["us-gaap"], y, rec.SHARES)
        direct = y["values"].get("closing_shares")
        issued, treasury = a.get("CommonStockSharesIssued"), a.get("TreasuryStockCommonShares")
        if kind == "printed outstanding":
            covers = doc["facts"]["dei"]["EntityCommonStockSharesOutstanding"]["units"]["shares"]
            require(direct == issued == shares == note["printed"] and positive(treasury)
                    and any(p["accn"] == y["accession"] and y["end"] <= p["end"] <= y["filed"]
                            and .99 < p["val"] / shares < 1.01 for p in covers), "net shares unconfirmed")
        else:
            require(kind == "fiscal" and direct in (None, shares), "share mismatch")
            if issued is not None and treasury is not None:
                require(issued - treasury == shares and treasury >= 0, "treasury mismatch")
            else:
                require(direct == shares, "no fiscal count")
    return "annual"


def sensitivity(row, stock, doc, point, note, record):
    y = record["annual"]
    v = y["values"]
    require(not y["flags"] and not y["senior_evidence"] and not v.get("preferred_dividends")
            and positive(note["parent"]) and note["parent"] == v["parent_equity"]
            and all(y[k] == row[k] for k in ("accession", "end", "filed")), "fiscal claim mismatch")
    ex.check_url(note["annual_url"], row["cik"], y["accession"])
    if "components" in note:
        tie(note, y)
    else:
        require(note["zero_preferred"] is True and any(v.get(k) == 0 for k in
                ("preferred_issued_shares", "preferred_shares", "preferred")), "common evidence required")
    method = annual_count(doc, y, note, row)
    if note["route"] == "components":
        require(row["after"] == "range" and row["method"] == "parent bound"
                and note["count"] == "existing" and row["eps"] == v["basic_eps"]
                and "components" in note, "wrong range")
        eps = row["eps"]
    else:
        require(note["route"] == "median" and row["after"] == "held" and row["next_step"] in ECONOMIC
                and (record["median_eps"] or 0) > 0 and len(record["history"]) == 5
                and note["history"] == record["history"], "ineligible history")
        eps = record["median_eps"]
    shares = note["shares"]
    info = dict(method=method, shares=shares, share_date=note["stamp"], denominator=note["count"],
                equity="parent", equity_amount=note["parent"], book=note["parent"] / shares,
                proof="common components" if "components" in note else "no issued preferred")
    receipt = {k: point[k] for k in ("session", "close", "settlement", "file", "line")}
    receipt.update({k: row[k] for k in ("symbol", "company", "industry", "cik", "end", "filed", "accession")})
    result = rec.result(dict(stock, eps=eps), receipt, info)
    if note["route"] == "components":
        require(row["low_10"] <= result["growth_10"] <= row["high_10"], "outside earlier interval")
    else:
        result["history_eps"] = json.dumps(note["history"], sort_keys=True)
    result.update(segment=row["segment"], route="five-year median basic EPS" if note["route"] == "median"
                  else "annual", reported_eps=v["basic_eps"], sources=note["annual_url"],
                  superseding=row.get("superseding"), note=note["reason"])
    return result


def grant_for(review, upstream, session):
    return dict(scope=VERSION, session=session, review_sha256=digest(encoded(review)),
                upstream_sha256=digest(encoded(upstream)))


def compute(folder, facts, paths, session, review_base, grant, consent, approval, financial,
            permission, prior, prior_grant, notes, authorization, events, access, decisions, permit,
            snapshot, review, authorization_history):
    allowed, rows = ex.compute(folder, facts, paths, session, review_base, grant, consent, approval,
                               financial, permission, prior, prior_grant, notes, authorization,
                               events, access, decisions, permit if authorization_history else {})
    if not allowed:
        return False, rows
    require(authorization_history == grant_for(review, permit, session)
            and review["session"] == session and review["snapshot"] == snapshot.name,
            "stale authorization")
    frozen = refresh.read_snapshot(snapshot)
    require(frozen["as_of"] == session and frozen["cohort"] == folder.name
            and frozen["facts"] == sha(facts), "wrong statement cut or source")
    entries = review["entries"]
    require(set(entries) == {r["symbol"] for r in ev.primary(rows) if ex.target(r)}, "changed cohort")
    _, stocks, _, _, groups = prices.intake(folder, paths)
    points = {s: p for s, group in groups.items() for p in group if p["session"] == session}
    with ZipFile(facts) as archive:
        for i, (row, x) in enumerate(zip(rows, stocks, strict=True)):
            row["before"] = row["after"]
            s = row["symbol"]
            if s not in entries:
                continue
            note = entries[s]
            require(note["cik"] == row["cik"] == x["cik"] and x["symbol"] == s
                    and note["prior"] == row["next_step"] and note["reason"].strip(), "review mismatch")
            if note["route"] == "retain":
                row.update(extension="retained", review_reason=note["reason"])
                continue
            point = points.get(s)
            require(x["classes"] == 1 and note["claim_reviewed"] is True and point and point["close"]
                    and point["symbol"] == s and all(note[k] == point[k] for k in ("description", "cusip"))
                    and (not row.get("close") or all(row[k] == point[k] for k in ("close", "line", "file"))),
                    "identity mismatch")
            raw = archive.read("CIK" + row["cik"] + ".json")
            doc = json.loads(raw)
            rec0 = frozen["records"][row["cik"]]
            require(str(doc["cik"]).zfill(10) == row["cik"] and digest(raw) == rec0["member"]
                    and rec0["symbols"] == s and rec0["annual"]["accession"] == note["annual"]
                    and all(rec0[k] == v for k, v in refresh.extract(doc, day(session)).items()),
                    "statement mismatch")
            if note["route"] == "rolling":
                require(rec0["quarter"]["accession"] == note["interim"], "different interim")
                result = ex.review(row, x, doc, archive, point, note, session)
            else:
                result = sensitivity(row, x, doc, point, note, rec0)
            result.update(before=row["after"], after=rec.category(result), extension=note["route"],
                          original_eps=row.get("eps"), original_book=row.get("book"),
                          original_hold_10=row.get("hold_10"), review_reason=note["reason"],
                          prior_method=row.get("method"), prior_route=row.get("route"),
                          prior_accession=row.get("accession"))
            result["next_step"] = sector.next_step(result)
            rows[i] = result
    return True, rows


def run(folder, facts, paths, session, review, grant, consent, approval, financial,
        permission, prior, prior_grant, notes, authorization, events, access, decisions, permit, snapshot, history, license_history, out):
    if (out.resolve().is_relative_to(folder.parent.parent.resolve())
            or (out.exists() and any(out.iterdir()) and not (out / VERSION).is_file())):
        raise ValueError("use a separate sensitivity directory")
    allowed, rows = compute(folder, facts, paths, session, review, grant, consent, approval,
                            financial, permission, prior, prior_grant, notes, authorization, events, access,
                            decisions, permit, snapshot, history, license_history)
    items = ev.primary(rows)
    summary, _ = sector.summarize(items)
    summary.update(rec.summarize([r for r in rows if r not in items] + items))
    summary["extension"] = dict(Counter(r["extension"] for r in items if r.get("extension")))
    meta = dict(version=VERSION, session=session, annual=folder.name, authorized=allowed,
                review=digest(encoded(review)), grant=digest(encoded(grant)),
                consent=digest(encoded(consent)), approval=digest(encoded(approval)),
                financial=digest(encoded(financial)), permission=digest(encoded(permission)),
                claims=digest(encoded(prior)), prior_grant=digest(encoded(prior_grant)),
                notes=digest(encoded(notes)), authorization=digest(encoded(authorization)),
                events=digest(encoded(events)), access=digest(encoded(access)),
                decisions=digest(encoded(decisions)), permit=digest(encoded(permit)),
                snapshot=snapshot.name if allowed else None, history=digest(encoded(history)),
                approval_history=digest(encoded(license_history)),
                warning="Indicative only. Includes distinct five-year median EPS sensitivities.")
    return sector.export(rows, items, summary, meta, out, VERSION, EXTRA)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("run", "facts", "review", "grant", "consent", "approval", "sector-review",
                "sector-grant", "claims-review", "claims-grant", "eps-review", "eps-grant",
                "events-review", "events-grant", "expansion-review", "expansion-grant",
                "snapshot", "history-review", "history-grant", "out"):
        parser.add_argument("--" + key, type=Path, required=key in ("run", "facts", "review", "out"))
    parser.add_argument("--archives", type=Path, nargs="+", required=True)
    parser.add_argument("--session", required=True)
    a = parser.parse_args()

    def load(path):
        return json.loads(path.read_bytes()) if path else {}

    print(json.dumps(run(a.run, a.facts, a.archives, a.session, load(a.review), load(a.grant),
                         load(a.consent), load(a.approval), load(a.sector_review),
                         load(a.sector_grant), load(a.claims_review), load(a.claims_grant), load(a.eps_review), load(a.eps_grant),
                         load(a.events_review), load(a.events_grant),
                         load(a.expansion_review), load(a.expansion_grant), a.snapshot,
                         load(a.history_review), load(a.history_grant), a.out), indent=2))


if __name__ == "__main__":
    main()
