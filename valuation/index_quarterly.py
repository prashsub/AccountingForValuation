"""Repeatable, private full-roster Penman snapshots and like-for-like research changes."""
import argparse
import json
from collections import Counter
from pathlib import Path

from . import index_income_checks as checks
from . import index_sustainable as sensitivity
from .index_claims import require
from .index_followup import RATES, bulk, investment, prices, scenarios
from .index_screen import digest
from .index_sources import day, encoded, sha

VERSION = "quarterly-review-1"
assessment = investment.iv.assessment
follow = sensitivity.follow


def signal_table(flags):
    """Match the sorted keys of cached JSON on first extraction as well."""
    return assessment.table([dict(sorted(row.items())) for group in flags.values() for row in group])


def movement(old, new, comparable, tested=False):
    tier = "tested_tier" if tested else "tier"
    hold = "tested_hold" if tested else "scenario_hold"
    before = bool(old["close"] and not old[hold])
    after = bool(new["close"] and not new[hold])
    if not before or not after:
        return "lost comparison" if before else "gained comparison" if after else "unavailable"
    if not comparable:
        return "unit review"
    if tested and (old["treatment"] != new["treatment"] or old["treatment"] != "reported"):
        return "treatment changed" if old["treatment"] != new["treatment"] else "review assumptions"
    a, b = old[tier], new[tier]
    if a == b:
        return "retained" if a else "outside"
    if not a or not b:
        return "entered" if b else "exited"
    return "improved" if b < a else "weakened"


def change(old, new):
    """Always keep coverage changes distinct from an economic entry or exit."""
    require(old["cik"] == new["cik"] and old["symbol"] == new["symbol"]
            and day(old["as_of"]) < day(new["as_of"]), "different issuer or unordered cutoffs")
    factor = new["split"] if new.get("ex_date") and old["as_of"] < new["ex_date"] else 1
    comparable = bool(old["shares"] and new["shares"]
                      and .75 < new["shares"] / (old["shares"] * factor) < 1.25)
    result = dict(cik=new["cik"], symbol=new["symbol"], start=old["as_of"], end=new["as_of"],
                  filing_changed=any(old[k] != new[k] for k in ("annual_accession", "quarter_accession")),
                  earnings_period_changed=old["earnings_end"] != new["earnings_end"],
                  basis_changed=old["earnings_basis"] != new["earnings_basis"],
                  old_period=old["earnings_end"], new_period=new["earnings_end"],
                  old_tier=old["tier"], new_tier=new["tier"], old_hold=old["price_hold"] or old["scenario_hold"],
                  new_hold=new["price_hold"] or new["scenario_hold"], unit_factor=factor if comparable else None,
                  movement=movement(old, new, comparable), tested_movement=movement(old, new, comparable, True))

    def delta(key, divisor=1):
        if comparable and old[key] is not None and new[key] is not None:
            return new[key] - old[key] / divisor

    for k in ("eps", "book", "flat_limit", "fade_limit", "flat", "fade", "close"):
        result[k + "_change"] = delta(k, factor)
    for k in ("growth_10", "fade_margin"):
        result[k + "_change"] = delta(k)
    price = result["close_change"]
    result["price_effect"] = -price if price is not None else None
    result["earnings_effect"] = result["flat_change"] if price is not None else None
    for kind in ("flat", "fade"):
        value = result[kind + "_change"]
        result[kind + "_gap_change"] = value - price if price is not None and value is not None else None
    return result


def inputs_for(folder, spec):
    """Resolve explicit, dated local evidence only. No implicit reuse of last quarter's prices."""
    allowed = {"cutoff", "facts", "facts_sha256", "profile_digest", "profiles", "permission",
               "files", "review", "original", "original_permission", "adjustments", "adjustments_sha256"}
    require(set(spec) <= allowed, "unknown period option")
    def option(key):
        return folder / spec[key] if spec.get(key) else None

    return dict(cutoff=spec["cutoff"], facts=folder / spec["facts"],
                files=[folder / f for f in spec.get("files", [])],
                **{k: option(k) for k in ("permission", "review", "original", "original_permission",
                                           "adjustments")}, adjustments_sha256=spec.get("adjustments_sha256"))


def evidence(roster, spec, inputs, source):
    stamp, grant, original = spec["cutoff"], spec["review"], spec["original"]
    require(not (grant and (spec["permission"] or spec["files"])), "choose one pricing path")
    quotes, items, approval = {}, {}, None
    if original:
        require(grant and not spec["adjustments"], "expected original review")
        state = investment.previous(original.parent.parent, original.name, roster.name)
        require(state["cutoff"] == stamp and state["source"] == source
                and state["method"] == "penman-sensitivity-1"
                and state["assumptions"] == vars(scenarios.Policy()), "different historical review")
        quotes, items, approval = sensitivity.access(state, original, grant, spec["original_permission"])
        if approval:
            direct = [x for x in state["market_rows"] if x["quality"] != "historical exception"]
            _, cohort, _ = scenarios.analyze(state["inputs"], direct, scenarios.Policy())
            require(quotes.keys() == {x["cik"] for x in cohort}
                    and all(inputs[c]["views"][stamp] == state["inputs"][c]["views"][stamp]
                            for c in quotes), "different review cohort or filing basis")
    elif grant:
        quotes, approval = follow.permit(grant, roster.name, stamp)
    elif spec["permission"]:
        quotes, approval = prices.window(roster, spec["files"], spec["permission"], stamp, exact=True)
    if spec["adjustments"]:
        raw = spec["adjustments"].read_bytes()
        require(digest(raw) == spec["adjustments_sha256"], "changed income evidence")
        items = bulk.parse(raw.decode("utf8"))
    require(isinstance(items, dict) and items.keys() <= inputs.keys() and all(items.values())
            and quotes.keys() <= inputs.keys(), "foreign or empty evidence")
    return quotes, items, approval


def measure(view, quote, export, previous_date, item, policy):
    row = view["row"]
    factor = 1
    if export and quote:
        sensitivity.verify(quote, row["as_of"])
        require(previous_date and quote["accession"] == row.get("earnings_accession"),
                "export needs an earlier cutoff and matching filing")
        hold = follow.check_point(row, view, quote, {"price_session": previous_date}, row["as_of"])
        if not hold:
            factor = quote["split"]
    else:
        hold = prices.compatibility(row, quote, view["years"], view["counts"])

    def assess(data):
        if export and quote:
            point = follow.measure(data, None if hold or data["earnings_hold"] else float(quote["close"]), factor)
            if data["earnings_hold"] and factor != 1:
                point.update(eps=data["eps"] / factor, book_per_share=base.get("book_per_share"))
            return point
        return prices.compare(data, quote, hold or data["earnings_hold"])

    base = assess(row)
    history, metrics = scenarios.annual_history(view["years"], row["sector"] == "Financials")
    if factor != 1:
        history = []
    reported = [scenarios.scenario(base, history, metrics, n, policy) for n in RATES]
    alternate = []
    if item:
        point = assess(sensitivity.bridge(row, item))
        alternate = [scenarios.scenario(point, [], {}, n, policy) for n in RATES]
    main = next(z for z in reported if z["hurdle"] == 10)
    test = next(z for z in alternate or reported if z["hurdle"] == 10)
    tier, tested = scenarios.research(main), scenarios.research(test)
    result = {k: base.get(k) for k in (investment.IDENTITY + " annual_accession quarter_accession"
              " earnings_accession earnings_end earnings_filed earnings_basis earnings_hold ttm_hold"
              " book_hold shares share_basis equity_basis price_session close eps growth_10 low_10 high_10"
              " hold_10 quality").split()}
    paused = "REIT" in row["industry"].upper()
    result.update(annual_filed=row.get("annual_filed"), quarter_filed=row.get("quarter_filed"),
                  annual_end=row.get("annual_end"), quarter_end=row.get("quarter_end"),
                  ttm_income=row.get("ttm_income"), rolling_average=row.get("rolling_average"),
                  category=assessment.category(paused, base, bool(row["annual_accession"] or row["quarter_accession"])),
                  split=factor, ex_date=quote.get("ex_date") if factor != 1 else None,
                  observed_close=quote and quote["close"], price_hold=hold,
                  book=main["book"], scenario_hold=main["scenario_hold"],
                  tier=tier and tier[0], reason=tier and tier[1],
                  treatment=item["kind"] if item else "reported", tested_eps=test["eps"],
                  tested_tier=tested and tested[0], tested_hold=test["scenario_hold"])
    for prefix, case in (("", main), ("tested_", test)):
        for kind in ("flat", "fade"):
            value = case.get(kind)
            result[prefix + kind] = value
            result[prefix + kind + "_limit"] = value * (1 - policy.margin) if value is not None else None
            result[prefix + kind + "_margin"] = case.get(kind + "_margin")
    cases = [dict(x, treatment="reported") for x in reported]
    cases.extend(dict(x, treatment=item["kind"]) for x in alternate)
    return result, cases

def score(rows):
    return dict(issuers=len(rows), categories=Counter(x["category"] for x in rows),
                benchmarks=sum(x["flat"] is not None for x in rows),
                books=sum(x["flat"] is not None and bool(x["book"]) for x in rows),
                observations=sum(bool(x["observed_close"]) for x in rows),
                compared=sum(bool(x["close"]) for x in rows),
                signals=sum(bool(x["flags"]) for x in rows), review_due=sum(x["review_due"] for x in rows),
                tests=sum(x["treatment"] != "reported" for x in rows),
                tiers=Counter(str(x["tier"]) for x in rows if x["tier"]),
                tested_tiers=Counter(str(x["tested_tier"]) for x in rows if x["tested_tier"]))


def run(config, out, *, collect=None, stage=None):
    raw = config.read_bytes()
    plan = bulk.parse(raw.decode("utf8"))
    folder = config.parent
    roster = folder / plan["roster"]
    require(set(plan) <= {"roster", "profiles", "periods"}, "unknown plan option")
    periods = [inputs_for(folder, x) for x in plan["periods"]]
    require(periods and all(day(a["cutoff"]) < day(b["cutoff"]) for a, b in zip(periods, periods[1:])),
            "expected chronological cutoffs")
    require(not any(out.resolve().is_relative_to(p.resolve()) for p in (roster, *(folder / path for spec in plan["periods"]
                                          for path in spec.get("profiles", plan.get("profiles", [])))))
            and (not out.exists() or not any(out.iterdir()) or (out / VERSION).is_file()),
            "use a dedicated quarterly output directory")
    investment.refresh.persist(out / VERSION, VERSION.encode())
    policy = scenarios.Policy()
    artifacts, summaries, guards = {}, {}, []
    first, prior, previous = None, None, None
    pending, history, changes = set(), [], []
    table = assessment.table
    for options, spec in zip(plan["periods"], periods):
        profiles = [folder / p for p in options.get("profiles", plan.get("profiles", []))]
        investment.check_profiles(profiles)
        stamp, facts = spec["cutoff"], spec["facts"]
        inputs, source, _ = investment.snapshot(roster, facts, out, stamp, profiles, {})
        profile_id = digest(encoded({c: x["profiles"] for c, x in inputs.items()}))
        require(options.get("facts_sha256", source) == source and
                options.get("profile_digest", profile_id) == profile_id, "changed period inputs")
        require(not prior or inputs.keys() == prior.keys(), "different roster")
        quotes, items, approval = evidence(roster, spec, inputs, source)
        flags = checks.screen(inputs, stamp, facts, out)
        rows, cases = {}, []
        for c, data in inputs.items():
            view = data["views"][stamp]
            result, tests = measure(view, quotes.get(c), bool(spec["review"]), periods[0]["cutoff"] if previous else None,
                                    items.get(c), policy)
            if c in items:
                pending.add(c)
            result.update(flags=len(flags[c]), review_due=c in pending and c not in items)
            rows[c] = result
            cases.extend(tests)
        if collect:
            collect(spec, inputs, source, quotes, items, approval, flags, rows)
        listings = list(rows.values())
        if prior:
            changes.extend(change(prior[c], row) for c, row in rows.items())
        if first is None:
            first = rows
        history.extend(listings)
        artifacts[stamp + "-cases.csv"] = table(cases)
        artifacts[stamp + "-signals.csv"] = signal_table(flags)
        artifacts[stamp + "-evidence.json"] = encoded(dict(quotes=quotes, adjustments=items))
        summaries[stamp] = dict(score(listings), source=source, approval=approval,
                                profiles=profile_id)
        guards.append((spec, inputs, source, (quotes, items, approval), profiles))
        prior, previous = rows, stamp

    span = [change(first[c], row) for c, row in prior.items()] if len(periods) > 1 else []

    def ranked(key):
        return sorted((x for x in prior.values() if x[key + "tier"]),
                      key=lambda r: (r[key + "tier"], -r[key + "fade_margin"], -r[key + "flat_margin"], r["cik"]))

    manifest = dict(version=VERSION, roster=roster.name, assumptions=vars(policy), periods=summaries,
                    overall=Counter(x["movement"] for x in span),
                    transitions={s: Counter(x["movement"] for x in changes if x["end"] == s)
                                 for s in list(summaries)[1:]})
    artifacts.update({"manifest.json": encoded(manifest), "history.csv": table(history),
                      "latest.csv": table(list(prior.values())), "shortlist.csv": table(ranked("")),
                      "tested.csv": table(ranked("tested_")), "changes.csv": table(changes),
                      "first-to-last.csv": table(span)})
    if stage:
        stage()
    for path, source in {(s["facts"], key) for s, _, key, _, _ in guards}:
        require(sha(path) == source, "archive changed")
    for _, inputs, _, _, profiles in guards:
        investment.check_profiles(profiles)
        require(all(investment.profile_keys(profiles, c) == x["profiles"]
                    for c, x in inputs.items()), "profiles changed")
    require(config.read_bytes() == raw, "changed refresh configuration")
    for spec, inputs, source, pinned, _ in guards:
        require(evidence(roster, spec, inputs, source) == pinned, "changed price or income permission")
    return dict(id=assessment.commit(out, artifacts), **manifest)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    print(json.dumps(run(**vars(parser.parse_args())), indent=2))


if __name__ == "__main__":
    main()
