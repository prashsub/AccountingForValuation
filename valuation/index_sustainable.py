"""Opt-in income sensitivities against one checked session on a frozen investment run."""
import argparse
import json
import math
import re
from datetime import timedelta
from decimal import Decimal
from pathlib import Path

from . import index_followup as follow
from .index_claims import require
from .index_followup import bulk, investment, prices, scenarios
from .index_screen import digest
from .index_sources import day, encoded

VERSION = "investment-sustainability-1"


def verify(q, session):
    """Check raw OHLC against an absolute USD move from the next trading session."""
    stamp, check = day(session), day(q["check_session"])
    require(q["session"] == session and q["currency"] == "USD" and q["basis"] == "raw"
            and prices.last_session(stamp) == stamp and prices.last_session(check) == check
            and prices.last_session(check - timedelta(days=1)) == stamp, "session mismatch")
    instant = bulk.instant(q["check_session"] + "T" + q["time"] + "+00:00")
    require(re.fullmatch(r"\d\d:\d\d:\d\d", q["time"]) and instant <= bulk.instant(q["observed"])
            and "13:30:00" <= q["time"] <= "21:00:00",
            "impossible verification time")

    def amount(k):
        require(re.fullmatch(r"-?[0-9]{1,10}(?:\.[0-9]{1,10})?", q[k]), "invalid quote")
        return Decimal(q[k])

    low, high, close = amount("low"), amount("high"), amount("close")
    require(0 < low <= close <= high and low <= amount("open") <= high and amount("last") > 0
            and amount("last") - amount("change") == close, "unconfirmed close")
    if q["entitlement"] == "unchanged":
        require(not q.get("ex") and not q.get("paid"), "unexpected dividend")
    else:
        ex, paid = day(q["ex"]), day(q["paid"])
        require(ex <= stamp and ex <= paid and q["entitlement"] ==
                ("settled-ex" if paid <= stamp else "detached"), "dividend status")


def bridge(row, item):
    """One non-overlapping deduction per issuer. Never adjust book or stored facts."""
    require(set(item) == {"cik", "accession", "end", "kind", "usd", "description", "source"}
            and item["cik"] == row["cik"] and item["accession"] == row["earnings_accession"]
            and item["end"] == row["earnings_end"] and item["description"].strip()
            and item["kind"] in ("net", "gross stress", "risk stress")
            and type(item["usd"]) is int and item["usd"] > 0, "unsupported sensitivity")
    prefix = f"https://www.sec.gov/Archives/edgar/data/{int(row['cik'])}/"
    require(bulk.https(item["source"]) and item["source"].startswith(prefix)
            and ".." not in item["source"], "missing issuer evidence")
    count = row["rolling_average"]
    require(row["earnings_basis"] == "TTM" and not row["earnings_hold"] and count > 0
            and math.isclose(row["ttm_income"] / count, row["eps"], rel_tol=1e-12),
            "unreconciled earnings basis")
    eps = (row["ttm_income"] - item["usd"]) / count
    return dict(row, eps=eps, earnings_hold="" if eps > 0 else "nonpositive sensitivity earnings")


def cases(view, quote, prior, policy, item):
    row = view["row"]
    verify(quote, row["as_of"])
    require(row["earnings_accession"] == quote["accession"], "wrong filing")
    base, reported = follow.analyze(view, quote, prior, row["as_of"], policy)
    if not item:
        return base, reported, []
    test = bridge(row, item)
    point = follow.measure(test, None if test["earnings_hold"] else base["price"], base["split"])
    # With no quote, measure returns statement units. Preserve split units for a loss.
    if test["earnings_hold"] and base["split"] != 1:
        point.update(eps=test["eps"] / base["split"], book_per_share=base["book"])
    alternative = [scenarios.scenario(point, [], {}, n, policy) for n in follow.RATES]
    return base, reported, alternative


def access(state, original, permission, original_permission):
    quotes, key = follow.permit(permission, original.name, state["cutoff"])
    if not key or not follow.approved(state, original_permission):
        return {}, {}, None
    grant = bulk.parse(permission.read_text(encoding="utf-8"))
    raw = (permission.parent / "adjustments.json").read_bytes()
    require(digest(raw) == grant["adjustments_sha256"] and digest(encoded(grant)) == key
            and grant["sensitivity"] == VERSION, "changed sensitivity permission or evidence")
    items = bulk.parse(raw.decode("utf-8"))
    require(isinstance(items, dict) and items.keys() <= quotes.keys() and all(items.values()),
            "unknown or empty sensitivity")
    return quotes, items, key


def run(original, roster, out, permission, original_permission):
    """Use only the exact financial cutoff and inputs of an immutable investment run."""
    state = investment.previous(original.parent.parent, original.name, roster.name)
    require(state["method"] == "penman-sensitivity-1" and
            not any(out.resolve().is_relative_to(p.resolve()) for p in (original.parent.parent, roster))
            and (not out.exists() or not any(out.iterdir()) or (out / VERSION).is_file()),
            "use a dedicated sensitivity directory and frozen scenario cohort")
    policy = scenarios.Policy(**state["assumptions"])
    auth = state, original, permission, original_permission
    quotes, items, key = access(*auth)
    results, tests = [], []
    if key:
        direct = {x["cik"]: x for x in state["market_rows"] if x["quality"] != "historical exception"}
        _, cohort, _ = scenarios.analyze(state["inputs"], direct.values(), policy)
        require(quotes.keys() == {x["cik"] for x in cohort}, "incomplete synchronized cohort")
        for member in cohort:
            c = member["cik"]
            view = state["inputs"][c]["views"][state["cutoff"]]
            base, reported, alternative = cases(view, quotes[c], direct[c], policy, items.get(c))
            results.append(base)
            tests.extend(dict(case, treatment="reported") for case in reported)
            tests.extend(dict(case, treatment=items[c]["kind"]) for case in alternative)
    manifest = dict(version=VERSION, original=original.name, cutoff=state["cutoff"], facts=state["source"],
                    permission=key, assumptions=vars(policy), observations=len(results), tests=len(items),
                    priced=sum(bool(x["price"]) for x in results))
    table = investment.iv.assessment.table
    files = {"manifest.json": encoded(manifest), "candidates.csv": table(results),
             "cases.csv": table(tests), "observations.json": encoded(quotes),
             "adjustments.json": encoded(items)}
    require(access(*auth) == (quotes, items, key), "permission changed")
    investment.refresh.persist(out / VERSION, VERSION.encode())
    return dict(id=investment.iv.assessment.commit(out, files), **manifest)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("original", "roster", "out", "permission", "original-permission"):
        parser.add_argument("--" + name, type=Path, required="permission" not in name)
    print(json.dumps(run(**vars(parser.parse_args())), indent=2))


if __name__ == "__main__":
    main()
