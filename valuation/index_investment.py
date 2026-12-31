"""Refresh the financial and historical market views independently on a frozen roster."""
import argparse
import json
import os
import re
from collections import Counter
from pathlib import Path
from datetime import timedelta
from zipfile import ZipFile

from . import index_prices as prices
from . import index_refresh as refresh
from . import index_scenarios as scenarios
from . import index_settlement as sec
from . import index_valuation as iv
from .index_claims import require
from .index_market import frozen
from .index_screen import cached, digest
from .index_sources import day, encoded, members, sha

VERSION = "investment-facts-2"


def profile_keys(roots, cik):
    return [sha(path) for root in roots if (path := iv.issuer_profiles.path(root, cik)).is_file()]



def expiry(stamp, years, record, row, doc):
    """An unchanged unprofiled member can roll forward until a filing or age gate."""
    limit = "9999-12-31"
    for taxonomy in doc["facts"].values():
        for concept in taxonomy.values():
            for points in concept["units"].values():
                for point in points:
                    if stamp <= point["filed"] < limit:
                        limit = point["filed"]
    for end, days in [(y["end"], 550) for y in years] + [
            ((record.get("quarter") or {}).get("end"), 200), (row.get("selected_quarter_end"), 200)]:
        if end:
            last = str(day(end) + timedelta(days=days))
            if stamp <= last < limit:
                limit = last
    return limit


def snapshot(roster, facts, out, cutoff, profiles, quotes, earlier=None):
    """Reuse financial inputs by raw issuer digest, policy, profile and exclusive cutoff."""
    manifest, listings, records = frozen(roster)
    archive_id = sha(facts)
    original = manifest["companyfacts_sha256"] == archive_id
    stocks = {}
    for item in listings:
        stocks.setdefault(item["cik"], {k: item[k] for k in iv.assessment.IDENTITY})
    require(quotes.keys() <= stocks.keys(), "foreign issuer")
    result, reused = {}, 0
    with ZipFile(facts) as archive:
        index = members(archive, stocks)
        for cik, stock in sorted(stocks.items()):
            entry = index.get(f"CIK{cik}.json")
            raw = None if original or entry is None else archive.read(entry)
            fingerprint = (records[cik]["sources"]["facts"] if original else
                           digest(raw) if raw else None)
            require(bool(entry) == bool(fingerprint), "incomplete archive index")
            keys = profile_keys(profiles, cik)
            doc = None

            def build():
                nonlocal doc
                if doc is None and entry:
                    content = raw if raw is not None else archive.read(entry)
                    require(digest(content) == fingerprint, "member changed")
                    doc = json.loads(content)
                    require(str(doc["cik"]).zfill(10) == cik, "wrong issuer")
                years = refresh.annual(doc, day(stamp)) if doc else []
                record = dict(annual=years[0] if years else None,
                              quarter=refresh.quarterly(doc, day(stamp)) if doc else None)
                row = iv.financials(stock, record, doc, profiles, stamp)
                series = [{k: v for k, v in y.items() if k != "evidence"} for y in years]
                counts = [x for x in sec.share_points(doc) if x[1] < stamp] if doc else []
                through = expiry(stamp, years, record, row, doc) if doc and not keys else stamp
                return dict(row=row, years=series, counts=counts, through=through)

            pair = {}
            for stamp in sorted({cutoff, quotes.get(cik, {}).get("session", cutoff)}):
                require(day(stamp) <= day(cutoff), "future market observation")
                identity = dict(version=VERSION, facts=fingerprint, stock=stock,
                                profiles=keys, cutoff=stamp)
                previous = (earlier or {}).get(cik, {})
                old = previous.get("views", {})
                usable = [k for k in old if k < stamp <= old[k].get("through", k)
                          and previous["source"] == fingerprint and not keys and not previous["profiles"]
                          and all(stock[name] == old[k]["row"][name] for name in stock)]
                if usable:
                    prior = old[max(usable)]
                    view, hit = cached(out, identity, lambda: dict(prior, row=dict(prior["row"], as_of=stamp)))
                    hit = True
                else:
                    view, hit = cached(out, identity, build)
                reused += int(hit)
                pair[stamp] = view
            require(keys == profile_keys(profiles, cik), "issuer profile changed")
            result[cik] = dict(views=pair, profiles=keys, source=fingerprint)
    require(sha(facts) == archive_id, "archive changed")
    return json.loads(encoded(result)), archive_id, reused


def evaluate(inputs, cutoff, quotes):
    latest, market = [], []
    for cik, item in inputs.items():
        views = item["views"]
        latest.append(iv.assess(views[cutoff]["row"]))
        quote = quotes.get(cik)
        data = views[quote["session"] if quote else cutoff]
        row = data["row"]
        hold = prices.compatibility(row, quote, data["years"], data["counts"])
        market.append(prices.compare(row, quote, hold))
    return latest, market

def historical(packet, original, roster, facts, source, session, out):
    """Replay the original permission chain once per complete evidence revision."""
    if not packet or not packet.is_file():
        return {}, None
    config = json.loads(packet.read_bytes())
    require(original and (snap := refresh.read_snapshot(original))["as_of"] == session
            and snap["cohort"] == roster.name and snap["facts"] == source
            and source == frozen(roster)[0]["companyfacts_sha256"], "historical snapshot mismatch")
    pins = iv.assessment.PINS
    if not all(config.get(k) for k in pins):
        return {}, None
    paths = [packet.parent / config[k] for k in pins] + [packet.parent / p for p in config["archives"]]
    if not all(f.is_file() for f in paths):
        return {}, None
    identity = dict(version=VERSION, original=original.name, packet=sha(packet), session=session,
                    roster=roster.name, source=source, receipts=[sha(f) for f in paths])

    def build():
        rows, key = iv.assessment.replay(packet, roster, facts, session, original)
        return dict(rows=rows, key=key)

    result, _ = cached(out, identity, build)
    require(sha(packet) == identity["packet"] and identity["receipts"] == [sha(f) for f in paths]
            and result["key"] in (None, config["expected"]), "evidence changed")
    return result["rows"], result["key"]

def changes(before, after, market):
    prior = {r["cik"]: r for r in before}
    result = []
    for row in after:
        old = prior.get(row["cik"])
        if not old or old["symbol"] != row["symbol"]:
            continue
        diff = dict(cik=row["cik"], symbol=row["symbol"], start=old["as_of"], end=row["as_of"],
                    filing_changed=any(row.get(k) != old.get(k) for k in ("annual_accession", "quarter_accession")))
        for key in ("eps", "anchor_10") + (("close", "growth_10") if market else ()):
            a, b = old.get(key), row.get(key)
            name = "price" if key == "close" else key
            diff[name + "_change"] = b - a if a is not None and b is not None else None
        if market:
            diff.update(previous_price_session=old.get("price_session"), price_session=row.get("price_session"),
                        basis_changed=row.get("comparison_basis") != old.get("comparison_basis"),
                        gained=bool(row.get("close") and not old.get("close")),
                        lost=bool(old.get("close") and not row.get("close")))
        result.append(diff)
    return result


def previous(out, key, cohort):
    if key is None:
        return None
    require(re.fullmatch("[0-9a-f]{64}", key), "invalid previous ID")
    folder = out / "runs" / key
    hashes = {p.name: sha(p) for p in folder.iterdir()}
    require(digest(encoded(hashes)) == key, "modified previous run")
    state = json.loads((folder / "state.json").read_bytes())
    require(state["cohort"] == cohort and state["version"] == VERSION, "different roster or policy")
    return state


# Stable scalar projections for downstream consumers. Extra evidence stays in state.json.
IDENTITY = "cik symbol company sector industry as_of"
FINANCIAL = IDENTITY + (" annual_accession annual_end annual_filed quarter_accession quarter_end quarter_filed"
                        " earnings_accession earnings_end earnings_filed earnings_basis eps book_per_share"
                        " roe_end_proxy quality earnings_hold book_hold ttm_hold equity_basis share_basis"
                        " profile_status profile_id aliases_used")
MARKET = (" observed_close observed_session price_age_days price_file price_line settlement cusip"
          " close price_session price_basis comparison_basis price_hold refresh_hold interval_basis book_ceiling")
RATES = " ".join(f"{k}_{n}" for n in iv.assessment.RATES for k in
                 "capitalization anchor residual premium premium_fraction growth low high hold".split())
CASE = ("cik symbol as_of hurdle price_session close earnings_basis eps book implied_growth growth_hold"
        " premium_fraction confidence fade flat bounded range_low range_high fade_margin flat_margin"
        " bounded_margin scenario_hold bounded_hold years cap margin latest_roe median_roe incremental_return_proxy"
        " observed_retention five_year_dividends five_year_income five_year_capex cash_status cash_conversion"
        " cash_after_capex historical_growth median_growth increases bounded_rate history_test")
LIST = "rank mixed_dates tier reason company sector flat_margin_8 flat_margin_12 fade_margin_12 " + CASE
HISTORY = ("cik as_of start end accession filed roe parent_equity net_income basic_eps retention cash_conversion"
           " residual_per_share_8 residual_per_share_10 residual_per_share_12 filing_flags senior")
CHANGE = ("cik symbol start end filing_changed eps_change anchor_10_change price_change growth_10_change"
          " previous_price_session price_session basis_changed gained lost")


def table(schema, rows):
    return iv.assessment.csv_bytes(schema.split(), rows)


def coverage(latest, rows, shortlist):
    def count(field):
        return sum(r.get(field) is not None for r in rows)

    return dict(issuers=len(rows), latest_eps=sum(bool(x["capitalization_10"]) for x in latest),
                latest_book=sum(bool(x["anchor_10"]) for x in latest), prices=count("observed_close"),
                comparisons=count("close"), priced_books=sum(bool(x.get("close") and x["anchor_10"])
                                                             for x in rows),
                prior_ceilings=sum(bool(x.get("close") and x.get("book_ceiling")) for x in rows),
                conditional_priced_books=sum(bool(x.get("close") and x.get("interval_basis")) for x in rows),
                prior_exceptions=sum(x["quality"] == "historical exception" for x in rows),
                basis=Counter(x["comparison_basis"] for x in rows if x.get("close")),
                holds=Counter(x["price_hold"] for x in rows if x["price_hold"]),
                points={str(n): count(f"growth_{n}") for n in iv.assessment.RATES},
                intervals_10=count("low_10") - count("growth_10"), shortlist=len(shortlist),
                tiers=Counter(str(x["tier"]) for x in shortlist))


def flat_only(inputs, rows, policy):
    return [], [], []


METHODS = {"flat-1": flat_only, "penman-sensitivity-1": scenarios.analyze}


def check_profiles(profiles):
    require(all((p / "issuers").is_dir() for p in profiles), "missing issuer registry")


def run(roster, facts, out, cutoff, *, profiles=(), files=(), permission=None, session=None,
        exact=True, packet=None, original=None, method="flat-1", policy=None, prior=None):
    check_profiles(profiles)
    require(method in METHODS and day(cutoff), "unknown method or cutoff")
    require(not any(out.resolve().is_relative_to(p.resolve()) for p in (roster, *profiles))
            and (not out.exists() or not any(out.iterdir()) or (out / VERSION).is_file()),
            "use a dedicated investment directory")
    refresh.persist(out / VERSION, VERSION.encode())
    policy = policy or scenarios.Policy()
    previous_id = prior
    if prior is None and (out / "latest").exists():
        previous_id = (out / "latest").read_text().strip()
    before = previous(out, previous_id, roster.name)
    require(not before or before["cutoff"] <= cutoff, "use another output for earlier dates")
    require(not session or day(session) <= day(cutoff), "future quote request")
    quotes, meta = prices.window(roster, files, permission, session, exact) if session else ({}, None)
    inputs, source, hits = snapshot(roster, facts, out, cutoff, profiles, quotes,
                                    before and before["inputs"])
    latest, direct = evaluate(inputs, cutoff, quotes)
    old, proof = {}, None
    if packet and quotes:
        require(exact, "historical exceptions require an exact session")
        old, proof = historical(packet, original, roster, facts, source, session, out)
    rows = [prices.supplement(r, old.get(r["cik"]), quotes.get(r["cik"])) for r in direct]
    cases, shortlist, history = METHODS[method](inputs, rows, policy)
    state = dict(cohort=roster.name, version=VERSION, source=source, cutoff=cutoff, market=meta,
                 roster_date=frozen(roster)[0]["roster_as_of"], historical=proof, method=method,
                 assumptions=vars(policy), inputs=inputs, latest=latest, market_rows=rows)
    summary = coverage(latest, rows, shortlist)
    artifacts = {"state.json": encoded(state), "coverage.json": encoded(summary),
                 "latest.csv": table(FINANCIAL + " " + RATES, latest),
                 "assessments.csv": table(FINANCIAL + MARKET + " " + RATES, rows),
                 "direct.csv": table(FINANCIAL + MARKET + " " + RATES, direct),
                 "scenarios.csv": table(CASE, cases), "shortlist.csv": table(LIST, shortlist),
                 "history.csv": table(HISTORY, history), "quotes.json": encoded(quotes)}
    if session:
        require(prices.window(roster, files, permission, session, exact) == (quotes, meta),
                "price inputs or permission changed")
    if proof:
        require(historical(packet, original, roster, facts, source, session, out)[1] == proof,
                "historical approval changed")
    require(all(profile_keys(profiles, c) == x["profiles"] for c, x in inputs.items()),
            "profile changed during run")
    run_id = digest(encoded({name: digest(data) for name, data in artifacts.items()}))
    for name, data in artifacts.items():
        refresh.persist(out / "runs" / run_id / name, data)
    delta = None
    if before and previous_id != run_id:
        can_compare = bool(meta and before["market"] and meta["approval"] == before["market"]["approval"]
                           and before["historical"] == proof)
        if can_compare:
            require(before["market"]["target"] <= session, "use another output for earlier prices")
        financial = changes(before["latest"], latest, False)
        market = changes(before["market_rows"], rows, True) if can_compare else []
        delta = iv.assessment.commit(out / "changes", {
            "runs.json": encoded(dict(previous=previous_id, current=run_id)),
            "financial.csv": table(CHANGE, financial), "market.csv": table(CHANGE, market)})
    # Publish the main pointer only after the referenced comparison has been persisted.
    iv.assessment.atomic(out / "latest", (run_id + "\n").encode())
    return dict(id=run_id, reused=hits, changes=delta, coverage=summary)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("roster", "out"):
        parser.add_argument("--" + key, required=True, type=Path)
    for key in ("facts", "permission", "original", "packet", "download"):
        parser.add_argument("--" + key, type=Path)
    for key in ("profiles", "files"):
        parser.add_argument("--" + key, nargs="+", type=Path, default=[])
    parser.add_argument("--cutoff", required=True)
    parser.add_argument("--session")
    parser.add_argument("--prior")
    parser.add_argument("--window", action="store_true", help="latest approved per issuer within month")
    parser.add_argument("--method", choices=METHODS, default="flat-1")
    parser.add_argument("--years", type=int, default=5)
    parser.add_argument("--cap", type=float, default=.05)
    parser.add_argument("--margin", type=float, default=.20)
    args = vars(parser.parse_args(argv))
    args["policy"] = scenarios.Policy(*(args.pop(k) for k in ("years", "cap", "margin")))
    args["exact"] = not args.pop("window")
    download = args.pop("download")
    if download:
        from .index_acquire import fetch
        require(not args["facts"] and not args["files"] and not args["packet"],
                "supply a new batch or existing archives")
        check_profiles(args["profiles"])
        frozen(args["roster"])
        cutoff = day(args["cutoff"])
        if args["session"]:
            stamp = day(args["session"])
            require(prices.last_session(stamp) == stamp <= cutoff, "invalid close date")
            require(args["permission"] and args["permission"].is_file(), "missing price grant")
            grant = json.loads(args["permission"].read_bytes())
            require(args["exact"] or not grant.get("session"), "exact session required")
        args["facts"], args["files"] = fetch(download, os.getenv("AFV_SEC_AGENT"),
                                              args["roster"].name, args["session"], args["permission"])
    require(args["facts"] is not None, "missing financial archive")
    print(json.dumps(run(**args), indent=2))


if __name__ == "__main__":
    main()
