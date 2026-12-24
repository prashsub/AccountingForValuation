"""Explain missing evidence on an already authorized comparison, never admit an estimate."""

from collections import Counter, defaultdict
from decimal import Decimal

from .bundles import check
from .coverage import index
from .field_audit import ANNUAL
from .statement_comparison import BROAD, EQUATIONS, FIELDS, LABELS, TAGS, calculate, spec

CANDIDATES = set(FIELDS) & TAGS.keys() & LABELS.keys() - BROAD
LAYOUTS = ({"exchange", "exchange_continuing"}, {"sales", "revenue"}, {"cost", "cost_goods"})
TESTS = {
    "net_assets": ("balance",),
    "after_investing": ("cash_activities", "cash_activity_bridge"),
    "gross_profit": ("gross_margin", "gross_goods", "total_margin", "total_goods"),
    "parent_change": ("equity",),
}


def minimal(routes):
    """Antichain. A shorter but disjoint path must not erase a valid alternative."""
    unique = {frozenset(r) for r in routes}
    return sorted(
        (sorted(r) for r in unique if not any(s < r for s in unique)), key=lambda r: (len(r), r)
    )


def diagnose(ledger, arms):
    """Explain the direct tag search without inferring economic absence."""
    observed = {row["concept"].split("}")[-1] for row in ledger.data["rows"]}
    result = {}
    for field, cell in arms["C"]["cells"].items():
        if cell["status"] == "corroborated":
            continue
        if field not in CANDIDATES:
            state = "broad label" if field in BROAD else "no direct mapping"
        elif cell["status"] == "filing":
            state = "provider scope or label"
        elif TAGS[field] not in observed:
            state = "direct tag absent"
        elif (TAGS[field], "", spec(field, ledger.start, ledger.end)[:2]) not in ledger.buckets:
            state = "other context"
        else:
            state = "unresolved direct tag"
        result[field] = state
    return result


def statement_gaps(cells):
    current = calculate(cells)
    have = {k for k, c in cells.items() if "value" in c}
    result = {}
    for metric, equations in TESTS.items():
        paths = []
        for eq in equations:
            needed = {t.lstrip("-") for t in EQUATIONS[eq]}
            if metric == "net_assets":
                needed.add("liabilities")
            if metric == "after_investing":
                needed.update(t.lstrip("-") for t in EQUATIONS["cash"])
            gaps = needed - have
            if not gaps and metric not in current["metrics"]:
                gaps.add("resolve conflicting " + metric + " tie")
            paths.append(gaps)
        result[metric] = minimal(paths)
    return result


def requirements(rec, row):
    """Minimum missing evidence bundles for each route, conditional on passing all ties."""
    cells = rec["trial"]["arms"]["C"]["cells"]
    have = {k for k, c in cells.items() if "value" in c}
    result = statement_gaps(cells)
    uses = defaultdict(set)
    for f in rec["fields"]:
        if not f["verified"] and f["status"] != "inapplicable":
            uses[f["use"]].add(f["field"])
    hist = row.get("history")
    common = hist or (row.get("additional_common") or {}).get("common")
    weights = {"basic", "diluted"} - have
    result["basic EPS"] = (
        [[]]
        if common
        else minimal(
            [
                weights
                | ({"net", "gross", "outside"} - have)
                | {"basic note and signed parent attribution"},
                weights
                | ({"net", "income"} - have)
                | {"reviewed basic role and applicable allocations"},
            ]
        )
    )
    rights = uses["common rights"]
    result["common rights"] = minimal([rights])
    cap = {"split", "shares", "opening_shares", "net", "income"} - have
    if not hist:
        cap.add("reviewed annual allocation")
    if hist and hist.get("allocation") is not None:
        cap.add("participating claim outside method")
    if not row.get("reference"):
        cap.add("reference admission and equity rolls")
    result["capitalization"] = minimal([cap])
    result["quarter bridge"] = minimal([uses["quarter bridge"]])
    price = {"price " + k for k in uses["required EPS"]}
    result["required EPS"] = minimal([price])
    forward = set()
    if "forward" not in row["screen"]:
        forward = (
            rights
            | cap
            | uses["quarter bridge"]
            | {"dated claim events and economic elections", "verified forward inputs"}
        )
    result["equity forecast"] = minimal([forward])
    entry = forward | price
    if "policy" in uses["entry"]:
        entry.add("policy")
    if row["screen"]["outcome"] == "INSUFFICIENT EVIDENCE" and not entry:
        entry.add("entry eligibility")
    result["entry"] = minimal([entry])
    op = set(ANNUAL) - have
    for field in ("preferred", "minority", "payable"):
        if field in have and Decimal(cells[field]["value"]) != 0:
            op.add("unresolved " + field)
    if hist and hist.get("allocation") is not None:
        op.add("participating claim outside method")
    if "lease" not in have or Decimal(cells["lease"]["value"]) != 0:
        op.add("verify lease expense locations or evidenced zero")
    if row["operating"] != "supported":
        op.add("operating admission and classification")
        if not rec["reviewed"]:
            op.add("scope_review")
    result["annual operating"] = minimal([op])
    return result


def rank(groups):
    """Union improvements within one output. Count newly completed pairs once."""
    candidates = {
        tuple(path)
        for paths in groups.values()
        for path in paths
        if path
        and "participating claim outside method" not in path
        and not any(p.startswith("unresolved ") for p in path)
    }
    covered = {key for key, paths in groups.items() if [] in paths}
    pairs = defaultdict(set)
    for key in groups:
        pairs[key[0]].add(key)
    check(all(len(keys) == 2 for keys in pairs.values()), "Require paired cutoffs")
    ranking = []
    for fix in candidates:
        gain = {
            k
            for k, paths in groups.items()
            if k not in covered and any(set(p) <= set(fix) for p in paths)
        }
        complete = sum(keys <= covered | gain and not keys <= covered for keys in pairs.values())
        ranking.append(dict(needs=list(fix), dates=len(gain), pairs=complete))
    return sorted(ranking, key=lambda r: (-r["pairs"], -r["dates"], len(r["needs"]), r["needs"]))


def analyze(report):
    records = index(report["measurement"]["records"])
    rows = index(report["rows"])
    check(rows and rows.keys() == records.keys(), "Missing evidence rows")
    counts = {"candidate": Counter(), "excluded": Counter()}
    reasons = Counter()
    scope = defaultdict(Counter)
    inapplicable = Counter()
    routes = defaultdict(dict)
    details = []
    for key, rec in sorted(records.items()):
        check(rec["binding"] and rec.get("trial", {}).get("arms"), "Recheck permissions and source")
        arm = rec["trial"]["arms"]["C"]
        cells = arm["cells"]
        check(
            set(cells) == set(FIELDS) and arm == calculate(cells),
            "Rebuild the statement comparison",
        )
        native = {f["field"]: f["status"] for f in rec["fields"] if f["use"] == "statement"}
        gaps = {}
        inapplicable.update(
            f["use"] + "/" + f["field"] for f in rec["fields"] if f["status"] == "inapplicable"
        )
        for field, cell in cells.items():
            status = cell["status"]
            counts["candidate" if field in CANDIDATES else "excluded"][status] += 1
            if status != "corroborated":
                scope[status][rec["diagnosis"][field]] += 1
            if status == "missing":
                alternate = any(field in g and any("value" in cells[k] for k in g) for g in LAYOUTS)
                label = (
                    "other layout present"
                    if alternate
                    else native.get(field, "no accepted disclosure")
                )
                gaps[field] = label
                reasons[label] += 1
        needs = requirements(rec, rows[key])
        details.append(dict(symbol=key[0], cutoff=key[1], missing=gaps, needs=needs))
        for use, paths in needs.items():
            routes[use][key] = paths
    return dict(
        version="blocking-inputs-1",
        counts=counts,
        reasons=reasons,
        scope=dict(scope),
        inapplicable=inapplicable,
        dates=details,
        ranking={use: rank(group) for use, group in routes.items()},
    )


def explain(info):
    yield "Conditional repair opportunities only. All ties and evidence gates still apply."
    for name, group in info["ranking"].items():
        if group:
            best = group[0]
            yield (
                f"{name} · up to {best['dates']} additional dates and {best['pairs']} pairs with "
                + ", ".join(best["needs"])
            )
