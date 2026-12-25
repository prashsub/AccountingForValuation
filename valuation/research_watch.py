"""Two decision dates over the installed growth workflow. Private output only."""

from pathlib import Path

from .assessment import store
from .batch import symbols
from .bundles import check
from .decisions import day
from .growth_changes import changes, decompose
from .history import encode, revision
from .metric_view import project
from .transfer import blank, price
from .watch_snapshot import snapshot


def summary(entries, distinct=False):
    seen = set()
    groups = {
        k: set()
        for k in (
            "attempts",
            "fundamentals",
            "anchors",
            "priced",
            "growth",
            "refusals",
            "errors",
            "assisted",
        )
    }
    if any("raw_quote" in r or "price_gap" in r or "alternatives" in r for r in entries):
        groups.update(raw=set(), conditional=set())
    grades = {}
    if any("pricing" in r for r in entries):
        groups.update(raw=set(), conditional=set(), conditional_growth=set())
    for r in entries:
        key = r["issuer"], r["cutoff"]
        check(key not in seen, "duplicate issuer date")
        seen.add(key)
        ident = r["issuer"] if distinct else key
        groups["attempts"].add(ident)
        if "conditional_growth" in groups:
            grade = r.get("pricing", {}).get("tier", "D")
            check(grade in ("A", "B", "C", "D"), "unknown evidence tier")
            grades[ident] = min(grade, grades.get(ident, "D"))
            cases = r.get("alternatives", [])
            if cases and all(
                len(x.get("comparison", [])) == 3 and x["comparison"][1].get("growth") is not None
                for x in cases
            ):
                groups["conditional_growth"].add(ident)
        if "raw_quote" in r:
            groups["raw"].add(ident)
        if any(x.get("comparison") for x in r.get("alternatives", [])):
            groups["conditional"].add(ident)
        if r["status"] == "error":
            groups["errors"].add(ident)
        elif "anchors" not in r:
            groups["refusals"].add(ident)
        if r["status"] in ("reconciled", "earnings only", "indicative"):
            groups["fundamentals"].add(ident)
        if "knowledge" in r:
            groups["assisted"].add(ident)
        if "anchors" in r:
            groups["anchors"].add(ident)
        if "market" in r:
            groups["priced"].add(ident)
            if "growth" in r["market"]["rows"][1]:
                groups["growth"].add(ident)
    if "conditional" in groups:
        groups["conditional"] -= groups["priced"]
    if grades:
        groups["conditional_growth"] &= groups["conditional"]
        groups["comparison_refusals"] = (
            groups["attempts"] - groups["priced"] - groups["conditional"] - groups["errors"]
        )
    result = {k: len(v) for k, v in groups.items()}
    if grades:
        result["tiers"] = {grade: list(grades.values()).count(grade) for grade in "ABCD"}
    return result


def evaluate(cfg, issuer, at, rev):
    src = cfg["issuers"][issuer]
    r = blank(src["symbol"], issuer, at)
    if cfg.get("bulk_close", {}).get("policy"):
        r["pricing"] = dict(policy=cfg["bulk_close"]["policy"], tier="D")
    if src.get("intake_error"):
        r.update(status="error", error="Inventory")
        r["warnings"].append(
            "Restore the staged receipts and original filing index. Check for conflicting accessions."
        )
        return r, False
    if src.get("metrics_allowed") is not True:
        r["warnings"].append("Metric access withheld. Recheck local use permission.")
        return r, False
    try:
        result, hit = snapshot(cfg, issuer, at, rev)
        price(cfg, result)
        if "bulk_close" in cfg and "history" in result and "anchors" in result:
            from .evaluate import ERRORS
            from .sustainability import assess, interpret

            try:
                result["challenge"] = assess(cfg, result)
                result["reading"] = interpret(result)
            except ERRORS:
                result["warnings"].append(
                    "Historical test unavailable. Check comparable prior equity and investment flows."
                )
        result["view"] = project(result, metrics=True, prices=src.get("price_allowed"))
        return result, hit
    except ValueError:
        r["warnings"].append(
            "Evidence withheld. Revalidate the dated company file, amendments, claim, original source digests and balance tie."
        )
    except Exception as exc:
        # A single malformed or inaccessible issuer cannot stop its peers. Do not export private paths.
        r.update(status="error", error=type(exc).__name__)
        r["warnings"].append(
            "Processing failed. Restore the company file, local reader, inventory and original captures before retrying."
        )
    return r, False


def values(r):
    view = r.get("view", {})
    return {
        m["metric"]: m["value"]
        for m in view.get("measures", {}).values()
        if m["scenario"] in (None, 0.10)
    }


def support(entries):
    """Decision coverage, distinct from processing activity or valuation success."""
    counts = dict(
        parent_balances=0, trailing=0, reviewed_slots=0, derived=0, confirmed=0, rejected=0
    )
    issuers = set()
    for r in entries:
        for key, metric in [("parent_balances", "book"), ("trailing", "trailing")]:
            counts[key] += int(values(r).get(metric) is not None)
        if "recovery" in r:
            issuers.add(r["issuer"])
            periods = r["recovery"]["periods"]
            counts["reviewed_slots"] += 1
            counts[(periods.get("current") or periods["annual"])["outside_check"]["state"]] += 1
    return dict(counts, distinct_issuers=len(issuers))


def shift(a, b):
    old, new = values(a), values(b)
    out = dict(
        amounts={
            k: new[k] - old[k]
            for k in sorted(old.keys() & new.keys())
            if new[k] is not None and old[k] is not None
        }
    )
    if not ("knowledge" in a and "knowledge" in b):
        return dict(out, profile="Comparison withheld. Check both dates.")
    first, last = (r["knowledge"]["company"] for r in (a, b))
    check(first["issuer"] == last["issuer"] and day(a["cutoff"]) < day(b["cutoff"]), "date order")
    out["profile"] = (
        f"v{first['version']} to v{last['version']} · {first['mapping']} to {last['mapping']}"
    )
    out["rule_change"] = [
        x["rule"]["name"] if x["rule"] and x["rule"]["enabled"] else "No exception"
        for x in (first, last)
    ]
    if first["security"] != last["security"] or first["mapping"] != last["mapping"]:
        return dict(out, amounts={}, limit="Confirm comparable security and interpretation.")
    if "anchor" in out["amounts"]:
        if "statement" in a and "statement" in b:
            if a["statement"]["identity"]["split"] != b["statement"]["identity"]["split"]:
                return dict(out, amounts={}, limit="Rebase for changed splits.")
            out["bridge"] = changes(a, b)
        else:
            out["bridge"] = decompose(a, b, out["amounts"]["trailing"])
        out["assumptions"] = (
            "Same 10% hurdle and level continuation. Refresh carry, tax and share replacement. Payout affects retention but cancels from the level anchor. Assume unchanged class basis."
        )
    return out


def focus(a, b):
    if "error" in (a["status"], b["status"]):
        return "Repair", "Processing incomplete. Inspect the failed date and restore its inputs."
    if "withheld" in (a["status"], b["status"]):
        return "Repair", "Review the missing decision scope before comparing periods."
    if b["status"] == "earnings only":
        return "Earnings", "Check persistence and first payout before capitalizing the forecast."
    x, y = values(a), values(b)
    if y.get("growth") is not None:
        return (
            "Growth test",
            f"Can returns on the enlarged book support {y['growth']:.2%} residual growth? Compare the required return with spending and operating cash.",
        )
    if b.get("claim_review", {}).get("sensitivity"):
        return (
            "Distribution",
            "The special dividend settled. Test lower interest income before relying on historical carry.",
        )
    if y.get("anchor") is not None:
        if b["knowledge"].get("distribution", {}).get("applied"):
            return (
                "Distribution",
                "Check special dividend entitlement and financing before comparing the ex-declaration anchor with a price.",
            )
        if b.get("entitlement"):
            return (
                "Price evidence",
                "Recheck standalone ownership, distributions and transaction financing before pricing.",
            )
        return "Price evidence", "Verify the close and split basis to measure the premium."
    if y.get("book") is None:
        return (
            "Ownership",
            "Separate parent equity from consolidated claims before charging common capital.",
        )
    if b.get("annual", {}).get("common", {}).get("allocation"):
        return "Ownership", "Resolve participating rights before projecting the common numerator."
    if b.get("recovery") and x.get("trailing") is not None and y.get("trailing") is not None:
        change = y["trailing"] - x["trailing"]
        fy = (
            y["income"] - x["income"]
            if x.get("income") is not None and y.get("income") is not None
            else None
        )
        if fy is not None and fy * change < 0:
            return (
                "Turning point",
                "Annual and trailing profit moved in opposite directions. Check what changed in the latest interim.",
            )
        if change < 0 and x.get("book") is not None and y["book"] > x["book"]:
            return (
                "Productivity",
                "Trailing profit fell as book grew. Review margins, investment and nonrecurring items.",
            )
        if change < 0:
            return (
                "Earnings",
                "Trailing profit fell. Separate operating effects, financing and changes in shares.",
            )
        return (
            "Earnings",
            "Check whether trailing growth is recurring and allocable to common shareholders.",
        )
    if all(z.get(k) is not None for z in (x, y) for k in ("income", "book")):
        movement = y["income"] - x["income"]
        investment = y["book"] - x["book"]
        if movement < 0 and investment > 0:
            return (
                "Productivity",
                "Annual parent profit fell as book expanded. Check acquisition effects and incremental returns.",
            )
        if movement > 0 and investment < 0:
            return (
                "Capital return",
                "Profit rose on a smaller book. Separate buybacks and distributions from operating improvement.",
            )
        if movement < 0:
            return "Earnings", "Trace the profit decline to margins, financing and share changes."
    return (
        "Earnings",
        "Reconcile growth with capital employed and validate current common earnings.",
    )


def collect(cfg):
    (later,) = cfg["compare_with"]
    dates = [cfg["compare_with"][later], later]
    check(day(dates[0]) < day(dates[1]), "two ordered dates")
    ids = {v["symbol"]: k for k, v in cfg["issuers"].items()}
    check(len(ids) == len(cfg["issuers"]) and all("," not in k for k in ids), "duplicate aliases")
    rev = revision()
    hits = 0
    rows = []
    entries = []
    for s in symbols(",".join(ids)):
        pair = []
        for at in dates:
            r, hit = evaluate(cfg, ids[s], at, rev)
            hits += int(hit)
            pair.append(r)
        entries.extend(pair)
        category, question = focus(*pair)
        rows.append(
            dict(
                symbol=s,
                issuer=ids[s],
                category=category,
                question=question,
                dates=pair,
                values=[values(r) for r in pair],
                change=shift(*pair),
            )
        )
    counts = {d: summary([r for r in entries if r["cutoff"] == d]) for d in dates}
    report = dict(
        schema="research-watch-1",
        revision=rev,
        dates=dates,
        counts=counts,
        total=summary(entries),
        issuers=summary(entries, True),
        rows=rows,
        scenario=0.10,
        purchase_eligible=False,
    )
    if any("recovery" in r for r in entries):
        report["support"] = dict(
            total=support(entries),
            dates={d: support([r for r in entries if r["cutoff"] == d]) for d in dates},
        )
    return report, hits


def publish(cfg):
    from .watch_page import render

    root = Path(cfg["output"]) / "watch"
    report, hits = collect(cfg)
    body = encode(report)
    page = render(report)
    uid = store(root, "runs", report)
    for name, data in [("watchlist.json", body), ("watchlist.html", page), ("current", uid)]:
        dest = root / name
        temp = dest.with_suffix(dest.suffix + ".tmp")
        temp.write_text(data, encoding="utf8")
        temp.replace(dest)
    print(root / "watchlist.html", uid)
    print("Reused accounting snapshots", hits, "of", report["total"]["attempts"])
    print(encode(report["total"]))
    return 2 if report["total"]["errors"] else 0
