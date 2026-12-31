"""Opt-in private event review and separate trailing historical sensitivity."""

import argparse
import json
import re
from collections import Counter
from datetime import timedelta
from pathlib import Path
from zipfile import ZipFile

from . import index_eps as ep
from . import index_financial as sector
from . import index_recovery as rec
from . import index_settlement as prices
from .anchor import RATES
from .index_annual import annual
from .index_claims import positive, require
from .index_screen import digest
from .index_sources import day, encoded

VERSION = "event-and-trailing-1"
SEC = "https://www.sec.gov/Archives/edgar/data/"
PRIORITY = ("review annual evidence", "resolve classes and events", "resolve price identity")
EXTRA = ("original_hold", "claim", "average_shares", "selection", "event_review", "factor",
         "reported_eps", "trailing_review", "interim", "interim_end", "interim_filed",
         "prior_end", "annual_income", "current_ytd", "prior_ytd", "income_tag")


def primary(rows):
    selected = {}
    for row in rows:
        other = selected.get(row["cik"])
        if other:
            require(not (row.get("close") and other.get("close")), "duplicate priced issuer")
            if other.get("close"):
                require(other.get("selection") == "class A", "unreviewed class")
                continue
            if row.get("close"):
                require(row.get("selection") == "class A", "unreviewed class")
        selected[row["cik"]] = row
    return list(selected.values())


def adjust(points, shares, effective):
    before = [p for p in points if day(p[0]) < day(effective)]
    after = [p for p in points if day(p[0]) >= day(effective)]
    require(before and after and all(.95 < n / shares < 1.05 for _, _, n in before)
            and all(.95 < n / (2 * shares) < 1.05 for _, _, n in after),
            "unconfirmed distribution")
    return [[end, filed, n * 2] for end, filed, n in before] + after


def adjusted_basis(doc, y, note, session):
    gaap = doc["facts"]["us-gaap"]
    v = y["values"]
    a = rec.instant_facts(gaap, y, rec.SHARES | sector.CAPITAL | sector.VALUE)
    require(not any(n for k, n in a.items() if k.startswith("PreferredStock"))
            and not v.get("preferred_dividends") and positive(v.get("parent_equity")),
            "unresolved equity")
    if y["senior_evidence"]:
        require(v.get("preferred") == v.get("preferred_shares") == 0
                and positive(v.get("common_income")), "senior allocation unresolved")
    shares = note["shares"]
    require(positive(shares) and shares == v.get("closing_shares", shares), "closing mismatch")
    if "closing_shares" not in v and {"CommonStockSharesIssued", "TreasuryStockCommonShares"} <= a.keys():
        require(shares == a["CommonStockSharesIssued"] - a["TreasuryStockCommonShares"],
                "treasury arithmetic mismatch")
    if "classes" in note:
        parts = note["classes"]
        require(len(parts) > 1 and all(positive(n) for n in parts) and sum(parts) == shares
                and note["equivalent"] is True, "unverified allocation")
    eps = v.get("basic_eps")
    if eps is None:
        ep.check_earnings(y, note)
        eps = note["eps"]
    mean = v.get("basic_shares", note.get("average"))
    income = v.get("common_income", v.get("net_income"))
    require(positive(mean) and positive(income) and .95 < shares / mean < 1.05 and eps > 0
            and abs(income / mean - eps) <= .005 + .005 * eps, "annual earnings basis")
    points = [p for p in prices.share_points(doc) if y["end"] < p[0] <= p[1] < session]
    cover = note.get("cover")
    require(not note.get("scale_correction") or cover, "missing printed cover")
    if cover:
        stamp, n = cover
        require(positive(n) and .95 < n / shares < 1.05 and y["end"] < stamp <= y["filed"]
                and (day(stamp) - day(y["end"])).days <= 90, "unverified cover")
        if note.get("scale_correction"):
            bad = [stamp, y["filed"], n * 1000]
            require(n == shares and "closing_shares" not in v and bad in points and any(p[0] > stamp and .95 < p[2] / n < 1.05 for p in points),
                    "missing scale corroboration")
            points.remove(bad)
        points.append([stamp, y["filed"], n])
    factor = 1
    if y["flags"] == ["subsequent split"]:
        effective = note["effective"]
        ratios = {(p["end"], p["val"]) for k, c in gaap.items()
                  if k.startswith("StockholdersEquityNoteStockSplit")
                  for group in c["units"].values() for p in group
                  if y["end"] < p["end"] <= p["filed"] < session and p["val"] != 1}
        require(ratios == {(note["split_tag_date"], 2)}
                and y["end"] < note["split_tag_date"] <= effective < session,
                "unsupported split")
        points = adjust(points, shares, effective)
        factor = 2
    else:
        require(not y["flags"] and "effective" not in note, "annual exception")
    return shares * factor, eps / factor, mean, factor, points


def recover(row, stock, doc, point, note, session):
    y = annual(doc, day(session))[0]
    prefix = SEC + str(int(row["cik"])) + "/" + y["accession"].replace("-", "") + "/"
    require(stock["sector"] != "Financials" and row["after"] == "held" and not row.get("close")
            and note["decision"] == "match" and note["common_reviewed"] is True
            and all(y[k] == row[k] == stock[k] for k in ("accession", "end", "filed"))
            and y["filed"] < session and all(y["missing"].get(k) in (None, "absent") for k in sector.FIELDS)
            and note["source"].startswith(prefix)
            and re.fullmatch(r"[A-Za-z0-9_-]+\.htm", note["source"][len(prefix):]),
            "invalid annual review")
    if stock["classes"] != 1:
        require(stock["classes"] == 2 and "classes" in note and "CL A" in point["description"],
                "class A review required")
    if row["hold_10"] == "identity unclear" or y["flags"] or y["senior_evidence"]:
        require(note["corroboration"].startswith(SEC) and y["end"] < note["confirmed"] < session
                and day(note["confirmed"]), "dated corroboration required")
    units, eps, mean, factor, points = adjusted_basis(doc, y, note, session)
    x = dict(stock, eps=eps, classes=1,
             benchmarks=[dict(rate=r, capitalization=eps / r) for r in RATES])
    source = prices.compare_row(x, {"closing_shares": units}, point, dict(note, points=points))
    require(source.get("close") and source["session"] == session, "price or share basis unresolved")
    parent = y["values"]["parent_equity"]
    proxy = bool(note.get("scale_correction"))
    info = dict(method="cover" if proxy else "annual", book=parent / units, shares=units,
                equity="parent", denominator="corrected cover" if proxy else "reviewed fiscal",
                share_date=note["cover"][0] if proxy else y["end"], equity_amount=parent,
                proof="reviewed common equity", share_check="annual and subsequent evidence")
    if note.get("cover"):
        info.update(cover_date=note["cover"][0], cover_count=note["cover"][1])
    result = rec.result(x, source, info)
    result.update(before="held", after=rec.category(result), segment=row["segment"],
                  selection="class A" if stock["classes"] == 2 else "single listing",
                  event_review=note["reason"], route="reviewed annual event", factor=factor,
                  reported_eps=eps * factor, average_shares=mean, original_hold=row["hold_10"],
                  sources=" ".join(note[k] for k in ("source", "corroboration") if k in note))
    result["next_step"] = sector.next_step(result)
    return result


def secondary(row):
    return (row["after"] == "held" and row["next_step"] == "report model limitation"
            and row["segment"] == "prior" and "REIT" not in row["industry"].upper()
            and row.get("method") in ("annual", "cover", "parent bound") and bool(row.get("close")))


def one(values):
    require(len(values) == 1, "missing or conflicting interim observation")
    return next(iter(values))


def comparable(end, prior):
    return 358 <= (day(end) - day(prior)).days <= 372


def interim(doc, y, session):
    """Use the latest pre-session 10-Q. No fallback to an easier quarter."""
    gaap = doc["facts"]["us-gaap"]
    observed = {}
    for tag, concept in gaap.items():
        for unit, facts in concept["units"].items():
            for p in facts:
                if p["form"] not in ("10-Q", "10-Q/A") or not y["filed"] < p["filed"] < session:
                    continue
                key = (p["filed"], p["accn"], p["form"])
                if p["end"] <= p["filed"]:
                    observed.setdefault(key, []).append((tag, unit, p))
    require(observed, "no later quarterly filing")
    filed = max(k[0] for k in observed)
    key = one({k for k in observed if k[0] == filed})
    require(key[2] == "10-Q", "quarterly amendment")
    group = observed[key]
    end = max(p["end"] for k, _, p in group)
    require(70 <= (day(end) - day(y["end"])).days <= 295, "interim end unavailable")
    start = str(day(y["end"]) + timedelta(days=1))
    old = one({p["end"] for k, _, p in group if k == "EarningsPerShareBasic"
               and p.get("start") == y["start"] and comparable(end, p["end"])})
    require(not any(p["val"] for k, _, p in group if p["end"] >= y["end"]
                    and k.startswith(("PreferredStock", "RedeemablePreferredStock"))
                    and "Authorized" not in k and "ParOrStated" not in k), "interim senior evidence")

    def field(tag, unit="USD", begin=None, stop=end):
        values = {(u, p["val"]) for k, u, p in group if k == tag and p.get("start") == begin
                  and p["end"] == stop}
        if not values:
            return None
        u, value = one(values)
        require(u == unit and type(value) in (float, int), "invalid interim unit or value")
        return value

    def series(tag, unit, name):
        return (y["values"].get(name), field(tag, unit, start), field(tag, unit, y["start"], old))

    tag = "NetIncomeLossAvailableToCommonStockholdersBasic"
    income = series(tag, "USD", "common_income")
    if all(v is None for v in income):
        tag = "NetIncomeLoss"
        income = series(tag, "USD", "net_income")
    means = series("WeightedAverageNumberOfSharesOutstandingBasic", "shares", "basic_shares")
    reported = series("EarningsPerShareBasic", "USD/shares", "basic_eps")
    for amount, mean, eps in zip(income, means, reported, strict=True):
        require(type(amount) is int and positive(mean) and eps is not None
                and abs(amount / mean - eps) <= .005 + .005 * abs(eps), "earnings basis unresolved")
    book = field("StockholdersEquity")
    require(positive(book), "interim parent equity unavailable")
    shares = field("CommonStockSharesOutstanding", "shares")
    issued = field("CommonStockSharesIssued", "shares")
    treasury = field("TreasuryStockCommonShares", "shares")
    if positive(issued) and type(treasury) is int and treasury >= 0:
        require(shares is None or shares == issued - treasury, "conflicting interim counts")
        shares = issued - treasury
    stamp = end
    if shares is None:
        covers = doc["facts"].get("dei", {}).get("EntityCommonStockSharesOutstanding", {})
        stamp, shares = one({(p["end"], p["val"]) for p in covers.get("units", {}).get("shares", [])
                             if p["accn"] == key[1] and p["filed"] == filed and end < p["end"] <= filed
                             and (day(p["end"]) - day(end)).days <= 60})
    require(positive(shares) and .95 < means[1] / shares < 1.05
            and all(.85 < n / shares < 1.15 for n in means), "interim share change")
    return dict(interim=key[1], interim_end=end, interim_filed=filed, prior_end=old,
                annual_income=income[0], current_ytd=income[1], prior_ytd=income[2],
                income_tag=tag, shares=shares, share_date=stamp, equity_amount=book)


def trailing(row, stock, doc, session):
    y = annual(doc, day(session))[0]
    require(not y["flags"] and not y["senior_evidence"] and not y["values"].get("preferred_dividends")
            and stock["classes"] == 1 and stock["sector"] != "Financials"
            and row["session"] == session and row["accession"] == y["accession"]
            and not row.get("superseding"), "annual exception")
    info = interim(doc, y, session)
    shares = info["shares"]
    income = info["annual_income"] + info["current_ytd"] - info["prior_ytd"]
    require(positive(income), "nonpositive trailing earnings")
    eps = income / shares
    cover = info["share_date"] != info["interim_end"]
    bounded = row["method"] == "parent bound"
    method = ("cover bound" if cover else "parent bound") if bounded else ("cover" if cover else "annual")
    info.update(method=method, equity="parent", denominator="interim cover" if cover else "interim fiscal",
                proof="parent ceiling" if bounded else "annual common basis carried to interim",
                share_check="interim average and prior reported means")
    info["parent_per_share" if bounded else "book"] = info["equity_amount"] / shares
    source = dict(row, hold="")
    result = rec.result(dict(stock, eps=eps), source, info)
    stress(result, info, eps, row["close"])
    result.update(before="held", after=rec.category(result), segment=row["segment"],
                  original_hold=row["hold_10"], reported_eps=row["eps"], route="trailing income",
                  trailing_review="calculated", note="Historical income per latest share, not filed EPS")
    result["next_step"] = ("report model limitation" if result["after"] == "held"
                           else sector.next_step(result))
    return result


def stress(result, info, eps, close):
    """Include common-denominator uncertainty for income per closing share."""
    shares, method = info["shares"], info["method"]
    cover = method.startswith("cover")
    # Both the earnings and book denominators use the same closing share count.
    # Stress that count jointly, in addition to the existing book and cent shocks.
    book = info["equity_amount"] / shares
    width = .05 if cover else .01
    for n in (8, 10, 12):
        if result.get(f"hold_{n}"):
            continue
        limits = [rec.prior.solve(book / f, eps / f, float(close), n, method)
                  for f in (1 - width, 1 + width)]
        if any("hold" in z for z in limits):
            for k in ("growth", "residual", "low", "high"):
                result.pop(f"{k}_{n}", None)
            result[f"hold_{n}"] = "share sensitivity unresolved"
        else:
            result[f"low_{n}"] = min(result[f"low_{n}"], *(z["low"] for z in limits))
            result[f"high_{n}"] = max(result[f"high_{n}"], *(z["high"] for z in limits))


def grant_for(review, upstream, session):
    return dict(scope=VERSION, session=session, review_sha256=digest(encoded(review)),
                upstream_sha256=digest(encoded(upstream)))


def compute(folder, facts, paths, session, review, grant, consent, approval, financial,
            permission, prior, prior_grant, notes, authorization, events, access):
    allowed, rows = ep.compute(folder, facts, paths, session, review, grant, consent, approval,
                               financial, permission, prior, prior_grant, notes,
                               authorization if access else {})
    if not allowed:
        return False, rows
    entries = events["entries"]
    require(access == grant_for(events, authorization, session)
            and events["run"] == folder.name and events["session"] == session
            and events["trailing"] is True
            and set(entries) == {r["symbol"] for r in rows if r["next_step"] in PRIORITY},
            "event permission or cohort mismatch")
    _, stocks, _, _, groups = prices.intake(folder, paths)
    points = {s: p for s, group in groups.items() for p in group if p["session"] == session}
    with ZipFile(facts) as z:
        for i, (row, x) in enumerate(zip(rows, stocks, strict=True)):
            row["before"] = row["after"]
            symbol = row["symbol"]
            if symbol not in entries and not secondary(row):
                continue
            require(symbol == x["symbol"] and row["cik"] == x["cik"]
                    and "REIT" not in row["industry"].upper(), "scope mismatch")
            doc = json.loads(z.read("CIK" + row["cik"] + ".json"))
            require(str(doc["cik"]).zfill(10) == row["cik"], "filing mismatch")
            if symbol in entries:
                note = entries[symbol]
                require(note["reason"].strip() and note["company"] == row["company"]
                        and note["cik"] == row["cik"] and note["hold"] == row["hold_10"],
                        "stale review")
                if note["decision"] == "hold":
                    row["event_review"] = note["reason"]
                else:
                    rows[i] = recover(row, x, doc, points.get(symbol), note, session)
            else:
                try:
                    rows[i] = trailing(row, x, doc, session)
                except ValueError as exc:
                    row["trailing_review"] = str(exc)
    return True, rows


def run(folder, facts, paths, session, review, grant, consent, approval, financial,
        permission, prior, prior_grant, notes, authorization, events, access, out):
    if (out.resolve().is_relative_to(folder.parent.parent.resolve())
            or (out.exists() and any(out.iterdir()) and not (out / VERSION).is_file())):
        raise ValueError("use a separate events directory")
    allowed, rows = compute(folder, facts, paths, session, review, grant, consent, approval,
                            financial, permission, prior, prior_grant, notes, authorization, events, access)
    items = primary(rows)
    summary, _ = sector.summarize(items)
    summary.update(rec.summarize([r for r in rows if r not in items] + items))
    for key in ("event_review", "trailing_review"):
        summary[key] = dict(Counter(r["after"] for r in items if r.get(key)))
    summary["interim_calculated"] = sum(r.get("trailing_review") == "calculated" for r in items)
    meta = dict(version=VERSION, session=session, annual=folder.name, authorized=allowed,
                review=digest(encoded(review)), grant=digest(encoded(grant)),
                consent=digest(encoded(consent)), approval=digest(encoded(approval)),
                financial=digest(encoded(financial)), permission=digest(encoded(permission)),
                claims=digest(encoded(prior)), prior_grant=digest(encoded(prior_grant)),
                notes=digest(encoded(notes)), authorization=digest(encoded(authorization)),
                events=digest(encoded(events)), access=digest(encoded(access)),
                warning="Private historical sensitivity. Includes trailing income per latest share.")
    return sector.export(rows, items, summary, meta, out, VERSION, EXTRA)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("run", "facts", "review", "grant", "consent", "approval", "sector-review",
                "sector-grant", "claims-review", "claims-grant", "eps-review", "eps-grant",
                "events-review", "events-grant", "out"):
        parser.add_argument("--" + key, type=Path, required=key in ("run", "facts", "review", "out"))
    parser.add_argument("--archives", type=Path, nargs="+", required=True)
    parser.add_argument("--session", required=True)
    a = parser.parse_args()

    def load(path):
        return json.loads(path.read_bytes()) if path else {}

    print(json.dumps(run(a.run, a.facts, a.archives, a.session, load(a.review), load(a.grant),
                         load(a.consent), load(a.approval), load(a.sector_review),
                         load(a.sector_grant), load(a.claims_review), load(a.claims_grant), load(a.eps_review), load(a.eps_grant),
                         load(a.events_review), load(a.events_grant), a.out), indent=2))


if __name__ == "__main__":
    main()
