"""Optional dated claim and financial interim review of the private event screen."""

import argparse
import json
import re
from collections import Counter
from datetime import timedelta
from pathlib import Path
from zipfile import ZipFile

from . import index_events as ev
from . import index_financial as sector
from . import index_recovery as rec
from . import index_settlement as prices
from .index_annual import annual
from .index_claims import positive, require
from .index_screen import digest
from .index_sources import day, encoded

VERSION = "filing-expansion-1"
EXTRA = ev.EXTRA + ("expansion", "review_reason", "previous_hold", "prior_method",
                    "prior_accession", "predecessor", "supplement", "prior_route")


def target(row):
    return row["after"] != "point" and "REIT" not in row["industry"].upper()


def check_url(url, cik, accession):
    prefix = ev.SEC + str(int(cik)) + "/" + accession.replace("-", "") + "/"
    require(re.fullmatch(r"\d{10}-\d{2}-\d{6}", accession) and url.startswith(prefix)
            and re.fullmatch(r"[A-Za-z0-9_-]+\.htm", url[len(prefix):]), "incorrect source")


def units(parts):
    require(parts and all(positive(n) and positive(f) for n, f in parts), "invalid conversion")
    return sum(n * f for n, f in parts)


def promote(row, doc, session):
    """An exact tie using aggregate additional paid-in capital without senior evidence."""
    if (row["method"] not in ("parent bound", "cover bound") or row.get("interim")
            or row["equity"] not in ("parent", "total less minority")):
        return
    y = annual(doc, day(session))[0]
    if (y["flags"] or y["senior_evidence"] or y["accession"] != row["accession"]
            or y["values"].get("basic_eps") != row["eps"] or y["values"].get("preferred_dividends")):
        return
    tag = "AdditionalPaidInCapital"
    a = rec.instant_facts(doc["facts"]["us-gaap"], y,
                          rec.DOLLARS | rec.SHARES | sector.CAPITAL | {tag})
    amount = row["equity_amount"]
    if not positive(a.get(tag)) or a.get(rec.APIC, a[tag]) != a[tag]:
        return
    a[rec.APIC] = a[tag]
    if not rec.components(a, amount):
        return
    method = "cover" if row["method"] == "cover bound" else "annual"
    book = amount / row["shares"]
    result = dict(row, method=method, book=book, proof="exact components with aggregate paid-in capital",
                  expansion="common components")
    result.pop("parent_per_share", None)
    for n in (8, 10, 12):
        new = rec.prior.solve(book, row["eps"], float(row["close"]), n, method)
        for k in ("growth", "residual", "low", "high", "hold"):
            result.pop(f"{k}_{n}", None)
        result.update({f"{k}_{n}": v for k, v in new.items()})
    require(rec.category(result) == "point"
            and row["low_10"] <= result["growth_10"] <= row["high_10"], "outside prior range")
    return result


def field(group, tag, end, start=None, unit="USD"):
    observed = {(u, p["val"]) for k, u, p in group if k == tag and p["end"] == end
                and p.get("start") == start}
    if not observed:
        return None
    u, value = ev.one(observed)
    require(u == unit and type(value) is int, "conflicting units or amount")
    return value


def quarter(doc, y, session, note):
    buckets = {}
    for tag, concept in doc["facts"]["us-gaap"].items():
        for unit, facts in concept["units"].items():
            for p in facts:
                if (p["form"] in ("10-Q", "10-Q/A") and y["filed"] < p["filed"] < session
                        and p["end"] <= p["filed"]):
                    key = p["filed"], p["accn"], p["form"]
                    buckets.setdefault(key, []).append((tag, unit, p))
    filed = max(k[0] for k in buckets)
    key = ev.one({k for k in buckets if k[0] == filed})
    group = buckets[key]
    end = max(p["end"] for _, _, p in group)
    require(key == (note["filed"], note["interim"], "10-Q") and end == note["end"]
            and 70 <= (day(end) - day(y["end"])).days <= 295, "wrong quarterly period")
    check_url(note["url"], str(doc["cik"]), key[1])
    return group


def capital(group, end, note):
    parent = field(group, "StockholdersEquity", end)
    total = field(group, rec.TOTAL, end)
    minority = field(group, "MinorityInterest", end)
    if total is not None and minority is not None:
        require(parent is None or parent == total - minority, "parent conflict")
        parent = total - minority
    require(positive(parent) and parent == note["parent"], "parent mismatch")
    facts = {k: field(group, k, end) for k in sector.VALUE | sector.CAPITAL}
    preferred = sector.carrying({k: v for k, v in facts.items() if v is not None},
                                note.get("preferred"))
    senior = any(p["val"] for k, _, p in group if p["end"] == end
                 and k.startswith(("PreferredStock", "RedeemablePreferredStock"))
                 and "Authorized" not in k and "ParOrStated" not in k)
    if note.get("subsidiary_preferred") is True:
        require(positive(minority) and total == parent + minority and not preferred
                and not any(p["val"] for k, _, p in group if p["end"] == end
                            and k.startswith(("PreferredStock", "RedeemablePreferredStock"))
                            and k != "PreferredStockDividendRatePercentage"),
                "unverified subsidiary claim")
        senior = False
    basis = note["basis"]
    require(basis in ("common", "deduct", "ceiling") and ((basis == "deduct") == bool(preferred))
            and (not senior or basis != "common") and (not preferred or 0 < preferred < parent),
            "senior claim unresolved")
    info = dict(parent_amount=parent, equity_amount=parent, equity="parent")
    if preferred:
        require(note["preferred"] == preferred, "unconfirmed carrying amount")
        info.update(preferred_amount=preferred, equity_amount=parent - preferred,
                    equity="parent less preferred")
    return info


def count(group, doc, note):
    end = note["end"]
    direct, issued, treasury = (field(group, k, end, unit="shares") for k in
                                ("CommonStockSharesOutstanding", "CommonStockSharesIssued",
                                 "TreasuryStockCommonShares"))
    shares, stamp = note["shares"], note["stamp"]
    require(positive(shares), "invalid shares")
    covers = doc["facts"].get("dei", {}).get("EntityCommonStockSharesOutstanding", {})
    observations = {(p["end"], p["val"]) for p in covers.get("units", {}).get("shares", [])
                    if p["accn"] == note["interim"] and p["filed"] == note["filed"]}
    kind = note["count"]
    if kind == "cover":
        require(direct is None and observations == {(stamp, shares)}
                and end <= stamp <= note["filed"] and (day(stamp) - day(end)).days <= 60,
                "cover mismatch")
    else:
        require(stamp == end, "wrong closing date")
        if kind == "printed correction":
            require(direct == note["rejected"] != shares and observations == {(end, shares)}
                    and note["printed"] == shares, "correction unconfirmed")
        elif kind == "printed net":
            require(direct == issued == shares == note["printed"] and positive(treasury)
                    and observations and all(end < at <= note["filed"] and .99 < n / shares < 1.01
                                             for at, n in observations), "unverified net count")
        elif kind == "printed class":
            require(direct is None and units(note["parts"]) == shares, "class mismatch")
        else:
            require(kind == "direct" and direct in (None, shares), "direct count mismatch")
            if positive(issued) and type(treasury) is int:
                require(treasury >= 0 and issued - treasury == shares, "treasury conflict")
            else:
                require(direct == shares, "no closing count")
    return shares


def rolling(doc, y, session, note):
    group = quarter(doc, y, session, note)
    end, old = note["end"], note["prior_end"]
    require(ev.comparable(end, old) and y["start"] < old < y["end"], "noncomparable period")
    info = capital(group, end, note)
    shares = count(group, doc, note)
    if "predecessor" in note:
        require(note["one_for_one"] is True and y["values"]["parent_equity"]
                == field(group, "StockholdersEquity", y["end"])
                and y["values"]["closing_shares"]
                == field(group, "CommonStockSharesOutstanding", y["end"], unit="shares"),
                "predecessor mismatch")
        info["predecessor"] = note["predecessor"]
    if y["flags"]:
        require(y["flags"] == ["subsequent split"] and positive(note["factor"])
                and y["end"] < note["effective"] < end
                and .90 < y["values"]["basic_shares"] * note["factor"] / shares < 1.10,
                "split basis unconfirmed")
        info["factor"] = note["factor"]
    start = str(day(y["end"]) + timedelta(days=1))
    common = "NetIncomeLossAvailableToCommonStockholdersBasic"
    tag = note["income_tag"]
    require(tag == common or (tag == "NetIncomeLoss" and note["basis"] == "common"
            and "common_income" not in y["values"] and not y["senior_evidence"]
            and not y["values"].get("preferred_dividends")
            and field(group, common, end, start) is None and field(group, common, old, y["start"]) is None),
            "common earnings required")
    amount = y["values"].get("common_income" if tag == common else "net_income")
    if amount is None:
        require(tag == common and type(note.get("printed_income")) is int
                and "common_income" not in y["values"]
                and y["missing"].get("common_income") == "absent", "missing annual numerator")
        amount = note["printed_income"]
        if "net_income" in y["values"]:
            require(positive(note["allocation"]) and amount + note["allocation"]
                    == y["values"]["net_income"], "participation mismatch")
        info["supplement"] = note["annual_url"]
    current = field(group, tag, end, start)
    previous = field(group, tag, old, y["start"])
    require([amount, current, previous] == note["amounts"] and all(
            type(n) is int for n in (amount, current, previous)), "income mismatch")
    mean = field(group, "WeightedAverageNumberOfSharesOutstandingBasic", end, start, "shares")
    require((positive(mean) and .90 < mean / shares < 1.10)
            or (mean is None and note.get("class_reviewed") is True), "share basis unresolved")
    info.update(interim=note["interim"], interim_end=end, interim_filed=note["filed"], prior_end=old,
                income_tag=tag, annual_income=amount, current_ytd=current, prior_ytd=previous,
                shares=shares, share_date=note["stamp"], denominator=note["count"])
    return info, amount + current - previous


def fiscal(doc, y, note, session):
    v = y["values"]
    require(not y["flags"] and note["basis"] == "common", "fiscal exception")
    if note["route"] == "conversion":
        shares = units(note["parts"])
        require(shares == note["shares"] == v.get("closing_shares", shares)
                and note["as_converted"] is True and positive(v.get("net_income")),
                "unverified equivalent shares")
        equity = v.get("parent_equity")
        if equity is None:
            a = rec.instant_facts(doc["facts"]["us-gaap"], y, {rec.TOTAL})
            require(note.get("all_claims") is True and not v.get("minority"), "unresolved total")
            equity = a[rec.TOTAL]
        require(equity == note["parent"] and positive(equity) and v["net_income"] == note["income"]
                and (not y["senior_evidence"] or note.get("all_claims") is True),
                "conversion basis mismatch")
        return dict(equity_amount=equity, equity="if converted", shares=shares, share_date=y["end"],
                    annual_income=v["net_income"], denominator="converted units"), v["net_income"]
    require(note["route"] == "printed annual" and y["end"] < note["end"] < note["filed"] < session
            and 350 <= (day(note["end"]) - day(y["end"])).days <= 378,
            "unsupported annual replacement")
    check_url(note["url"], str(doc["cik"]), note["replacement"])
    check_url(note["confirmation"], str(doc["cik"]), note["confirm_accession"])
    obs = doc["facts"]["us-gaap"]["StockholdersEquity"]["units"]["USD"]
    corroborated = {p["val"] for p in obs if p["end"] == note["end"] and p["form"] == "10-Q"
                    and p["accn"] == note["confirm_accession"] and note["filed"] < p["filed"] < session}
    require(corroborated == {note["parent"]} and positive(note["parent"])
            and positive(note["income"]) and positive(note["mean"]) and positive(note["shares"])
            and abs(note["income"] / note["mean"] - note["eps"]) <= .005
            and .95 < note["shares"] / note["mean"] < 1.05, "printed annual mismatch")
    return dict(equity_amount=note["parent"], equity="printed parent", shares=note["shares"],
                share_date=note["end"], annual_income=note["income"], denominator="printed fiscal",
                average_shares=note["mean"], supplement=note["confirmation"]), note["income"]


def review(row, x, doc, archive, point, note, session):
    require(row["after"] == "held" and x["classes"] == 1 and point and point["close"]
            and point["session"] == session and point["symbol"] == row["symbol"] == x["symbol"]
            and all(note[k] == point[k] for k in ("description", "cusip"))
            and (not row.get("close") or all(row[k] == point[k] for k in ("close", "file", "line", "session")))
            and note["claim_reviewed"] is True and note["reason"].strip(), "identity mismatch")
    source_doc = doc
    if "predecessor" in note:
        source_doc = json.loads(archive.read("CIK" + note["predecessor"] + ".json"))
        require(not row.get("accession") and str(source_doc["cik"]).zfill(10) == note["predecessor"],
                "predecessor scope")
    y = annual(source_doc, day(session))[0]
    require(y["accession"] == note["annual"] and y["filed"] < session
            and ("predecessor" in note or all(y[k] == row[k] for k in ("accession", "filed", "end"))),
            "different annual basis")
    if note.get("annual_url"):
        check_url(note["annual_url"], str(source_doc["cik"]), y["accession"])
    if note["route"] == "rolling":
        info, income = rolling(doc, y, session, note)
        cover = note["count"] == "cover"
    else:
        require(note.get("annual_url") and "predecessor" not in note, "annual source required")
        info, income = fiscal(doc, y, note, session)
        cover = False
    require(positive(income), "nonpositive observed earnings")
    bounded = note["basis"] == "ceiling"
    method = ("cover bound" if cover else "parent bound") if bounded else ("cover" if cover else "annual")
    info.update(method=method, proof=note["basis"], share_check="reviewed historical units")
    info["parent_per_share" if bounded else "book"] = info["equity_amount"] / info["shares"]
    eps = income / info["shares"]
    receipt = {k: point[k] for k in ("session", "close", "settlement", "file", "line")}
    receipt.update({k: row[k] for k in ("symbol", "company", "industry", "cik")})
    receipt.update({k: y[k] for k in ("end", "filed", "accession")})
    if note["route"] == "printed annual":
        receipt.update(accession=note["replacement"], end=note["end"], filed=note["filed"])
    result = rec.result(dict(x, eps=eps), receipt, info)
    ev.stress(result, info, eps, point["close"])
    result.update(segment=row["segment"], expansion=note["route"], route="income per closing unit",
                  reported_eps=note["eps"] if note["route"] == "printed annual" else y["values"].get("basic_eps"),
                  sources=" ".join(note[k] for k in ("annual_url", "url") if note.get(k)),
                  superseding=row.get("superseding"), event_review=row.get("event_review"),
                  note="Historical earnings per closing unit. See review reason.")
    return result


def grant_for(review, upstream, session):
    return dict(scope=VERSION, session=session, review_sha256=digest(encoded(review)),
                upstream_sha256=digest(encoded(upstream)))


def compute(folder, facts, paths, session, review_base, grant, consent, approval, financial,
            permission, prior, prior_grant, notes, authorization, events, access, decisions, permit):
    allowed, rows = ev.compute(folder, facts, paths, session, review_base, grant, consent, approval,
                               financial, permission, prior, prior_grant, notes, authorization,
                               events, access if permit else {})
    if not allowed:
        return False, rows
    entries = decisions["entries"]
    require(permit == grant_for(decisions, access, session)
            and decisions["run"] == folder.name and decisions["session"] == session
            and set(entries) == {r["symbol"] for r in ev.primary(rows) if target(r)},
            "permission or cohort mismatch")
    _, stocks, _, _, groups = prices.intake(folder, paths)
    points = {s: p for s, group in groups.items() for p in group if p["session"] == session}
    with ZipFile(facts) as archive:
        for i, (row, x) in enumerate(zip(rows, stocks, strict=True)):
            row["before"] = row["after"]
            s = row["symbol"]
            if s not in entries:
                continue
            note = entries[s]
            require(target(row) and s == x["symbol"] and note["reason"].strip()
                    and note["prior"] == row["next_step"]
                    and all(note[k] == row[k] == x[k] for k in ("cik", "company")), "stale review")
            if note["route"] == "retain":
                row.update(review_reason=note["reason"], expansion="retained")
                continue
            doc = json.loads(archive.read("CIK" + row["cik"] + ".json"))
            require(str(doc["cik"]).zfill(10) == row["cik"], "wrong filing")
            if row["after"] == "range":
                require(note["route"] == "components", "range scope")
                result = promote(row, doc, session)
                if result is None:
                    row.update(expansion="range retained", review_reason="no exact common component tie")
                    continue
            else:
                result = review(row, x, doc, archive, points.get(s), note, session)
            result.update(before=row["after"], after=rec.category(result), prior_method=row.get("method"),
                          previous_hold=row.get("hold_10"), prior_accession=row.get("accession"),
                          prior_route=row.get("route"), review_reason=note["reason"])
            result["next_step"] = ("report model limitation" if result["after"] == "held"
                                   else sector.next_step(result))
            rows[i] = result
    return True, rows


def run(folder, facts, paths, session, review, grant, consent, approval, financial,
        permission, prior, prior_grant, notes, authorization, events, access, decisions, permit, out):
    if (out.resolve().is_relative_to(folder.parent.parent.resolve())
            or (out.exists() and any(out.iterdir()) and not (out / VERSION).is_file())):
        raise ValueError("use a separate expansion directory")
    allowed, rows = compute(folder, facts, paths, session, review, grant, consent, approval,
                            financial, permission, prior, prior_grant, notes, authorization, events, access,
                            decisions, permit)
    items = ev.primary(rows)
    summary, _ = sector.summarize(items)
    summary.update(rec.summarize([r for r in rows if r not in items] + items))
    summary["expansion"] = dict(Counter(r["expansion"] for r in items if r.get("expansion")))
    meta = dict(version=VERSION, session=session, annual=folder.name, authorized=allowed,
                review=digest(encoded(review)), grant=digest(encoded(grant)),
                consent=digest(encoded(consent)), approval=digest(encoded(approval)),
                financial=digest(encoded(financial)), permission=digest(encoded(permission)),
                claims=digest(encoded(prior)), prior_grant=digest(encoded(prior_grant)),
                notes=digest(encoded(notes)), authorization=digest(encoded(authorization)),
                events=digest(encoded(events)), access=digest(encoded(access)),
                decisions=digest(encoded(decisions)), permit=digest(encoded(permit)),
                warning="Private historical sensitivity with mixed periods and reviewed claims.")
    return sector.export(rows, items, summary, meta, out, VERSION, EXTRA)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("run", "facts", "review", "grant", "consent", "approval", "sector-review",
                "sector-grant", "claims-review", "claims-grant", "eps-review", "eps-grant",
                "events-review", "events-grant", "expansion-review", "expansion-grant", "out"):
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
                         load(a.expansion_review), load(a.expansion_grant), a.out), indent=2))


if __name__ == "__main__":
    main()
