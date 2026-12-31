"""Optional reviewed share and equity recoveries for already-priced holds."""

import argparse
import json
from collections import Counter
from pathlib import Path
from posixpath import normpath
from urllib.parse import unquote, urlsplit
from zipfile import ZipFile

from . import index_financial as sector
from . import index_recovery as rec
from .index_annual import annual
from .index_screen import digest
from .index_sources import day, encoded

VERSION = "priced-claims-1"
REASONS = {"closing shares unresolved", "fiscal and cover counts diverge",
           "cover and derived counts diverge", "unresolved share discrepancy",
           "senior claims without corroborated common EPS"}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def positive(value):
    return type(value) is int and value > 0


def near(n, reference):
    return positive(n) and positive(reference) and abs(n - reference) * 20 <= reference


def document_count(note):
    return len({normpath(unquote(urlsplit(url).path)) for url in note["sources"]})


def shares(note, a, x, observed, average):
    """Reconcile a single route. Never substitute the weighted mean for fiscal shares."""
    route = note["route"]
    issued = a.get("CommonStockSharesIssued")
    treasury = a.get("TreasuryStockCommonShares")
    direct = a.get("CommonStockSharesOutstanding")
    cover = observed[1] if observed else None
    stamp = x["end"]
    require(positive(average), "missing average shares")
    if route == "classes":
        counts = note["counts"]
        require(note.get("equal") is True and isinstance(counts, list) and len(counts) >= 2
                and all(positive(c) for c in counts), "invalid class rights or counts")
        n = sum(counts)
        if "treasury" in note:
            require(positive(treasury) and note["treasury"] == treasury, "treasury mismatch")
            n -= treasury
        if direct is not None or issued is not None:
            other = note.get("other_issued")
            require(direct == counts[0] and len(counts) == 2 and positive(other)
                    and positive(issued) and positive(treasury) and "treasury" not in note,
                    "combined class evidence missing")
            # Independently rounded reported lines. Retain the direct class sum.
            gap = issued + other - treasury - n
            if gap:
                require(note.get("reported_thousands") is True and abs(gap) == 1000
                        and all(v % 1000 == 0 for v in (issued, other, treasury, *counts)),
                        "combined class reconciliation failed")
        if "unified" in note:
            require(note["unified"] is True and positive(cover) and len(counts) == 2
                    and document_count(note) >= 2 and counts[0] <= cover < n
                    and abs(cover - counts[0]) <= counts[1]
                    and abs(n - average) * 100 <= average,
                    "unification evidence missing")
            # A separately listed company's cover excludes its paired issuer.
            cover = None
    elif route == "reported":
        n = direct
        require(positive(cover), "cover needed")
    elif route == "fiscal":
        require(direct is None and issued is None and not treasury, "competing counts")
        n = note["count"]
    elif route == "arithmetic":
        require(positive(issued) and positive(treasury) and positive(cover)
                and direct in (None, issued), "unconfirmed issuance")
        n = issued - treasury
    elif route == "issued net":
        require(positive(issued) and positive(treasury) and positive(cover)
                and direct is None, "net issuance needs corroboration")
        n = issued
    elif route == "rounded cover":
        quantum = note.get("quantum")
        require(quantum == 100_000_000 and positive(issued) and issued % quantum == 0
                and positive(treasury) and positive(cover) and direct in (None, issued)
                and abs(issued - treasury - cover) * 2 <= quantum,
                "cover outside reported rounding interval")
        stamp, n = observed
    elif route in ("trust", "cross holding"):
        excluded = note.get("excluded")
        require(positive(excluded) and positive(cover), "missing exclusion")
        if route == "trust":
            require(positive(issued) and not treasury and direct is None, "trust conflict")
            n = issued - excluded
        else:
            n = direct
        cover -= excluded
    else:
        raise ValueError("unreviewed share route")
    require(near(n, average) and (cover is None or near(cover, n)), "uncorroborated shares")
    return n, stamp


def preferred_roll(note, y, doc):
    """Check reviewed preferred paid-in capital movements against dated issuer facts."""
    gaap = doc["facts"]["us-gaap"]
    records = gaap["ProceedsFromIssuanceOfPreferredStockAndPreferenceStock"]["units"]["USD"]
    additions = note["issuance"]
    require(isinstance(additions, list) and len(additions) >= 1 and all(
        positive(x) for x in additions) and positive(note["redemption"])
        and note.get("complete_history") is True and document_count(note) >= 3,
        "incomplete preferred history")
    first = note["first_year"]
    require(type(first) is int and 1900 <= first <= int(y["end"][:4]) - len(additions),
            "invalid issuance period")
    for year, amount in enumerate(additions, first):
        values = {p["val"] for p in records if p["form"] == "10-K" and p["filed"] <= y["filed"]
                  and p.get("start") == f"{year}-01-01" and p["end"] == f"{year}-12-31"}
        require(values == {amount}, "preferred issuance mismatch")
    require(not any(p["val"] for p in records if p["form"] == "10-K"
                    and p["filed"] <= y["filed"] and f"{first+len(additions)}-01-01" <= p["end"] <= y["end"]),
            "subsequent preferred issuance")
    require(positive(note["cash"]) and positive(note["gain"])
            and note["cash"] + note["gain"] == note["redemption"], "redemption mismatch")
    redemption = gaap["ProceedsFromRepurchaseOfRedeemablePreferredStock"]["units"]["USD"]
    require({p["val"] for p in redemption if p["accn"] == y["accession"] and p["form"] == "10-K"
             and p.get("start") == y["start"] and p["end"] == y["end"]
             and p["filed"] == y["filed"]} == {-note["cash"]}, "redemption cash mismatch")
    amount = sum(additions) - note["redemption"]
    require(amount > 0, "nonpositive preferred balance")
    return amount


def allocation(note, a, y, doc):
    amount = a.get("StockholdersEquity")
    origin = "parent"
    if rec.TOTAL in a and "MinorityInterest" in a:
        net = a[rec.TOTAL] - a["MinorityInterest"]
        if amount is None:
            amount, origin = net, "total less minority"
        require(amount == net, "contradictory equity")
    if amount is None and rec.TOTAL in a and rec.components(a, a[rec.TOTAL]):
        amount, origin = a[rec.TOTAL], "components tie to consolidated"
    require(positive(amount), "no positive parent equity")
    proof = note["proof"]
    supplement = note.get("preferred")
    if proof == "roll-forward":
        require(supplement is None, "competing carrying inputs")
        supplement = preferred_roll(note, y, doc)
    pref = sector.carrying(a, supplement)
    require(y["senior_evidence"] == (proof != "common"), "senior review mismatch")
    info = dict(equity=origin, proof="reviewed " + proof, equity_amount=amount)
    if proof in ("preferred", "roll-forward"):
        require(a.get("PreferredStockSharesOutstanding") != 0 and a.get("PreferredStockSharesIssued") != 0,
                "positive preferred balance with no preferred shares")
        require(pref and pref < amount and y["values"].get("common_income", 0) > 0,
                "unresolved preferred deduction")
        info.update(parent_amount=amount, preferred_amount=pref, equity_amount=amount - pref)
    else:
        require(pref is None and proof in ("common", "unissued", "outside", "ceiling"),
                "unresolved preferred amount")
        if proof in ("common", "unissued"):
            require(not a.get("PreferredStockSharesOutstanding")
                    and not a.get("PreferredStockSharesIssued"), "outstanding preferred claim")
        if proof == "ceiling":
            require(note.get("common_eps_verified") is True, "filed EPS review required")
    return info


def eligible(row):
    return bool(row.get("close") and row["after"] == "held" and row["hold_10"] in REASONS
                and "REIT" not in row["industry"].upper())


def review_row(row, note, doc, session):
    require(eligible(row) and row["session"] == session and row["filed"] < session
            and row["cik"] == note["cik"] == str(doc["cik"]).zfill(10)
            and row["accession"] == note["annual"], "stale claim or price")
    y = annual(doc, day(session))[0]
    require(not y["flags"] and all(y[k] == row[k] for k in ("accession", "filed", "end"))
            and y["values"]["basic_eps"] == row["eps"] > 0, "annual evidence mismatch")
    sector.check_note(note, row, y, session)
    result = dict(row, original_hold=row["hold_10"], note=note["reason"],
                  sources=" ".join(note["sources"]), claim=note["route"])
    if note["route"] == "hold":
        return result
    require(note.get("basis_reviewed") is True, "annual claim review required")
    require(all(k not in note or note[k] is True for k in (
        "equal", "unified", "reported_thousands", "complete_history", "common_eps_verified")),
        "invalid evidence flags")
    a = rec.instant_facts(doc["facts"]["us-gaap"], y, rec.SHARES | sector.CAPITAL | rec.DOLLARS)
    observed = rec.cover_observation(doc, row)
    n, stamp = shares(note, a, row, observed, y["values"]["basic_shares"])
    info = allocation(note, a, y, doc)
    bounded = note["proof"] == "ceiling"
    later = note["route"] == "rounded cover"
    method = ("cover bound" if later else "parent bound") if bounded else ("cover" if later else "annual")
    info.update(method=method, shares=n, share_date=stamp, denominator=note["route"],
                share_check="reviewed fiscal basis and average")
    if note.get("reported_thousands"):
        info["share_check"] = "class sum, rounded treasury difference of one thousand"
    if observed:
        info.update(cover_date=observed[0], cover_count=observed[1])
    info["parent_per_share" if bounded else "book"] = info["equity_amount"] / n
    stock = dict(row, reason=row["annual_issue"])
    result.pop("hold_10", None)
    result.update(rec.result(stock, dict(row, hold=""), info))
    if "book" in info:
        result.update(price_to_book=float(row["close"]) / info["book"],
                      eps_to_closing_book=row["eps"] / info["book"])
    result["after"] = rec.category(result)
    if result["after"] == "held":
        result["next_step"] = "report model limitation"
    else:
        result["next_step"] = sector.next_step(result)
    return result


def grant_for(review, upstream, session):
    return dict(scope=VERSION, session=session, review_sha256=digest(encoded(review)),
                upstream_sha256=digest(encoded(upstream)))


def compute(folder, facts, paths, session, review, grant, consent, approval, financial,
            permission, claims, authorization):
    allowed, rows = sector.compute(folder, facts, paths, session, review, grant, consent,
                                   approval, financial, permission if authorization else {})
    if not allowed:
        return False, rows
    entries = claims["entries"]
    require(authorization == grant_for(claims, permission, session)
            and claims["run"] == folder.name and claims["session"] == session
            and set(entries) == {r["symbol"] for r in rows if eligible(r)}, "claims scope changed")
    with ZipFile(facts) as archive:
        for i, row in enumerate(rows):
            row["before"] = row["after"]
            if row["symbol"] in entries:
                doc = json.loads(archive.read("CIK" + row["cik"] + ".json"))
                rows[i] = review_row(row, entries[row["symbol"]], doc, session)
    return True, rows


def run(folder, facts, paths, session, review, grant, consent, approval, financial,
        permission, claims, authorization, out):
    if (out.resolve().is_relative_to(folder.parent.parent.resolve())
            or (out.exists() and any(out.iterdir()) and not (out / VERSION).is_file())):
        raise ValueError("use a separate claims directory")
    allowed, rows = compute(folder, facts, paths, session, review, grant, consent, approval,
                            financial, permission, claims, authorization)
    summary, items = sector.summarize(rows)
    summary["candidates"] = dict(Counter(r["after"] for r in items if "claim" in r))
    meta = dict(version=VERSION, session=session, annual=folder.name, authorized=allowed,
                review=digest(encoded(review)), grant=digest(encoded(grant)),
                consent=digest(encoded(consent)), approval=digest(encoded(approval)),
                financial=digest(encoded(financial)), permission=digest(encoded(permission)),
                claims=digest(encoded(claims)), authorization=digest(encoded(authorization)),
                warning="Private historical sensitivities with manual evidence and event assumptions.")
    return sector.export(rows, items, summary, meta, out, VERSION, ("original_hold", "claim"))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("run", "facts", "review", "grant", "consent", "approval", "sector-review",
                "sector-grant", "claims-review", "claims-grant", "out"):
        parser.add_argument("--" + key, type=Path, required=key in ("run", "facts", "review", "out"))
    parser.add_argument("--archives", type=Path, nargs="+", required=True)
    parser.add_argument("--session", required=True)
    a = parser.parse_args()

    def load(path):
        return json.loads(path.read_bytes()) if path else {}

    print(json.dumps(run(a.run, a.facts, a.archives, a.session, load(a.review), load(a.grant),
                         load(a.consent), load(a.approval), load(a.sector_review),
                         load(a.sector_grant), load(a.claims_review), load(a.claims_grant),
                         a.out), indent=2))


if __name__ == "__main__":
    main()
