"""Revalue an immutable research cohort with private, dated USD close evidence."""
import argparse
import json
import math
import re
from pathlib import Path
from urllib.parse import urlsplit

from . import bulk_close as bulk
from . import index_investment as investment
from . import index_prices as prices
from . import index_scenarios as scenarios
from .index_claims import require
from .index_screen import digest
from .index_sources import day, encoded, sha

VERSION = "investment-followup-1"
RATES = investment.iv.assessment.RATES


def permit(path, cohort, cutoff):
    """No authority is inferred from an old report or an earlier successful refresh."""
    if not path or not path.is_file():
        return {}, None
    grant = bulk.parse(path.read_text(encoding="utf-8"))
    if not grant or not grant.get("enabled"):
        return {}, None
    require(grant["private"] is True and grant["enabled"] is True and grant["policy"] == VERSION
            and grant["study"] == cohort and grant["cutoff"] == cutoff, "different study or cutoff")
    archive = path.parent / grant["file"]
    raw = archive.read_bytes()
    require(digest(raw) == grant["digest"], "changed evidence")
    receipts = bulk.parse(raw.decode("utf-8"))
    for p in receipts.values():
        origin = p["origin"]
        rights = grant["origins"].get(origin)
        require(rights and rights == p["rights"], "revoked or changed rights")
        bulk.rights(rights)
        require(bulk.tier([p], grant["origins"]) == "B" and p["mode"] == "export",
                "only approved indicative exports")
        url = urlsplit(p["locator"])
        require(bulk.https(p["locator"]) and url.hostname in grant["hosts"][origin]
                and url.username is None and url.path.startswith(grant["paths"][origin]),
                "different source")
    return receipts, digest(encoded(grant))


def validate(stock, item, cutoff, baseline):
    """Validate the session, issuer, evidence of events and unit basis before pricing."""
    session = item["session"]
    require(all(stock[k] == item[k] for k in ("symbol", "cik", "company"))
            and item["security"].split(":") in ([stock["cik"], venue, "common"]
                                                for venue in ("NYSE", "Nasdaq"))
            and item["basis"] == "raw" and item["currency"] == "USD"
            and item["kind"] == "session close" and item["same_claim"] is True,
            "incompatible common share")
    require(day(baseline) < day(session) <= day(cutoff) and
            prices.last_session(day(session)) == day(session) and
            session < bulk.instant(item["observed"])[:10], "invalid observation date")
    require(re.fullmatch(r"[0-9]+\.[0-9]{2}", item["close"]) and float(item["close"]) > 0
            and math.isfinite(float(item["close"])), "invalid close")
    require(item["events_checked"] is True and item["through"] == session
            and item["entitlement"] in ("unchanged", "settled-ex", "detached")
            and all(bulk.https(item[k]) for k in ("identity_source", "event_source", "split_source"))
            and item["locator_detail"].strip(), "unresolved events or evidence")
    factor = item["split"]
    require(type(factor) is int and factor >= 1, "invalid split")
    if factor == 1:
        require(not item.get("ex_date") and not item.get("old_unit_accession"), "undeclared split")
    else:
        require(prices.last_session(day(item["ex_date"])) == day(item["ex_date"])
                and day(baseline) < day(item["ex_date"]) <= day(session)
                and item["old_unit_accession"] == item["accession"], "uncertain split basis")


def measure(row, price, factor):
    """Translate only the valuation inputs. Preserve original statement facts separately."""
    require(type(factor) is int and factor > 0, "invalid split")
    if price is None:
        return investment.iv.assess(row)
    require(price > 0 and math.isfinite(price) and not row["earnings_hold"], "unsupported price")
    unit = dict(row, eps=row["eps"] / factor)
    if row.get("book_per_share"):
        unit["book_per_share"] = row["book_per_share"] / factor
    if row.get("shares"):
        unit["shares"] = row["shares"] * factor
    quote = dict(close=price, cik=row["cik"], company=row["company"], symbol=row["symbol"],
                 session=row["as_of"], age_days=0, file="", line="", settlement="", cusip="", ceiling=False)
    result = prices.compare(unit, quote, "")
    result["price_basis"] = "indicative dated export"
    return result


def check_point(row, view, item, prior, cutoff):
    validate(row, item, cutoff, prior["price_session"])
    if row["earnings_hold"]:
        return row["earnings_hold"]
    if item["entitlement"] == "detached":
        return "detached dividend at close"
    if item["split"] != 1 and row["earnings_filed"] >= item["ex_date"]:
        return "post-event filing needs review"
    require(row["as_of"] == item["session"] and row["earnings_accession"] == item["accession"]
            and row["earnings_filed"] < row["as_of"], "wrong statement vintage")
    quote = dict(item, restriction="")
    return prices.compatibility(row, quote, view["years"], view["counts"])


def analyze(view, item, prior, cutoff, policy):
    row = view["row"]
    hold = check_point(row, view, item, prior, cutoff) if item else "no newer eligible close"
    factor = item["split"] if item and not hold else 1
    price = float(item["close"]) if item and not hold else None
    case = measure(row, price, factor)
    history, metrics = scenarios.annual_history(view["years"], row["sector"] == "Financials")
    if factor != 1:
        history = []  # History is in pre-event units. No extrapolation over the change.
    tests = [scenarios.scenario(case, history, metrics, n, policy) for n in RATES]
    primary = next(x for x in tests if x["hurdle"] == 10)
    tier = scenarios.research(primary)
    report = dict(cik=row["cik"], symbol=row["symbol"], company=row["company"],
                  comparison_date=case.get("price_session"), price=price, split=factor,
                  observed_session=item and item["session"], observed_close=item and item["close"],
                  price_hold=hold, filing=row.get("earnings_accession"), filed=row.get("earnings_filed"),
                  period=row.get("earnings_end"), basis=row["earnings_basis"], eps=case.get("eps"),
                  book=case.get("book_per_share"), share_basis=row.get("share_basis"),
                  equity_basis=row.get("equity_basis"), tier=tier and tier[0], reason=tier and tier[1],
                  growth=case["growth_10"], growth_hold=case["hold_10"],
                  source=item and item["locator"], prior_session=prior["price_session"],
                  prior_price=prior["close"], old_eps=prior["eps"], old_book=prior.get("book_per_share"))
    if price:
        old_price = prior["close"] / factor
        report.update(price_return=price / old_price - 1, break_even_eps=price * .10,
                      eps_cushion=1 - price * .10 / case["eps"],
                      price_effect=old_price - price,
                      earnings_effect=case["capitalization_10"] - prior["capitalization_10"] / factor)
        prior_gap = (prior["capitalization_10"] - prior["close"]) / factor
        require(math.isclose(prior_gap + report["price_effect"] + report["earnings_effect"],
                             case["capitalization_10"] - price, abs_tol=1e-7), "unexplained gap")
    return report, tests


def approved(state, path):
    if not path:
        return False
    meta = state["market"]
    signed = prices.read_policy(path, state["cohort"], meta["files"], meta["target"][:7])
    if not signed:
        return False
    require(digest(encoded(signed[0])) == meta["approval"], "changed original permission")
    return True


def run(original, roster, facts, out, cutoff, profiles, permission, original_permission):
    state = investment.previous(original.parent.parent, original.name, roster.name)
    require(state["method"] == "penman-sensitivity-1" and day(cutoff) >= day(state["cutoff"]),
            "expected original sensitivity cohort")
    investment.check_profiles(profiles)
    require(not any(out.resolve().is_relative_to(p.resolve())
                    for p in (original.parent.parent, roster, *profiles)) and
            (not out.exists() or not any(out.iterdir()) or (out / VERSION).is_file()),
            "use a dedicated follow-up directory")
    investment.refresh.persist(out / VERSION, VERSION.encode())
    policy = scenarios.Policy(**state["assumptions"])
    receipts, key = permit(permission, original.name, cutoff)
    enabled = bool(key and approved(state, original_permission))
    ids, original_rows = [], {}
    if enabled:
        # Only direct rows are eligible. Historical exceptions never enter this cohort.
        original_rows = {x["cik"]: x for x in state["market_rows"]
                         if x["quality"] != "historical exception"}
        _, original_list, _ = scenarios.analyze(state["inputs"], original_rows.values(), policy)
        ids = [x["cik"] for x in original_list]
    else:
        receipts = {}
    require(receipts.keys() <= set(ids), "unexpected issuer")
    inputs, source, reused = investment.snapshot(roster, facts, out, cutoff, profiles, receipts, state["inputs"])
    latest, _ = investment.evaluate(inputs, cutoff, {})
    reports, tests = [], []
    for cik in ids:
        prior = original_rows[cik]
        item = receipts.get(cik)
        view = inputs[cik]["views"][item["session"] if item else cutoff]
        report, cases = analyze(view, item, prior, cutoff, policy)
        now = inputs[cik]["views"][cutoff]["row"]
        report.update(latest_filed=now.get("earnings_filed"), latest_period=now.get("earnings_end"),
                      latest_reported_basis_eps=now.get("eps"), later_filing=bool(
                          item and now.get("earnings_accession") != report["filing"]))
        reports.append(report)
        tests.extend(cases)
    check, checked_key = permit(permission, original.name, cutoff)
    require(checked_key == key and (not enabled or (check == receipts and approved(state, original_permission))),
            "permission changed")
    investment.check_profiles(profiles)
    require(all(investment.profile_keys(profiles, c) == data["profiles"] for c, data in inputs.items()),
            "profiles changed")
    manifest = dict(version=VERSION, cutoff=cutoff, original=original.name, cohort=roster.name,
                    permission=key, facts=source, assumptions=vars(policy), issuers=len(latest),
                    tracked=len(ids), observations=len(receipts), priced=sum(bool(x["price"]) for x in reports))
    table = investment.iv.assessment.table
    artifacts = {"manifest.json": encoded(manifest), "candidates.csv": table(reports),
                 "scenarios.csv": investment.table(investment.CASE, tests),
                 "latest.csv": investment.table(investment.FINANCIAL + " " + investment.RATES, latest),
                 "receipts.json": encoded(receipts)}
    run_id = investment.iv.assessment.commit(out, artifacts)
    return dict(id=run_id, reused=reused, **manifest)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("original", "roster", "facts", "out", "permission"):
        parser.add_argument("--" + name, type=Path, required=name != "permission")
    parser.add_argument("--original-permission", type=Path)
    parser.add_argument("--cutoff", required=True)
    parser.add_argument("--profiles", type=Path, nargs="+", default=[])
    print(json.dumps(run(**vars(parser.parse_args())), indent=2))


if __name__ == "__main__":
    main()
