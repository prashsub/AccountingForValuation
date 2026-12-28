"""Persist original and normalized periods before the first forecast."""

from .financial_store import issue, require
from .history import digest
from .ledger_transform import prepare, reconcile_periods, share_checks
from .share_disclosures import PROOF

VERSIONS = dict(reader="primary-1", mapping="gaap-primary-1", reconciliation="period-1")


def snapshot(db, row, rules=(), versions=None):
    versions = versions or (
        dict(reader="primary-2", mapping="gaap-primary-4", reconciliation="period-5")
        if "selection" in row
        else VERSIONS
    )
    p = prepare(db, row, versions)
    at = p["at"]
    identity = p["identity"]
    maps = p["maps"]
    refs = {role: v[0] for role, v in maps.items()}
    links = sorted(set(refs.values()) | set(p["observations"].values()))
    if not links:
        return None, dict(status="withheld", issues=p["gaps"], identity=identity)
    from .component_bridge import COLUMNS, METHOD, bridge
    from .deferred_units import MODE
    from .ledger_profiles import checks

    special = [
        r
        for r in rules
        if r.get("treatment") in (METHOD, PROOF, COLUMNS, MODE, "separate-retirement-1")
    ]
    rules = [r for r in rules if r not in special]
    active = [
        r for r in special if r.get("active") and r.get("since", "") <= at <= r.get("through", "")
    ]
    if active:
        try:
            require(len(active) == 1 and not rules, "competing rules")
            return bridge(db, row, p, active[0])
        except (ValueError, KeyError, ArithmeticError, TypeError, IndexError) as exc:
            detail = str(exc) if isinstance(exc, (KeyError, ValueError)) else "invalid components"
            p["gaps"].append(issue("judgment", "component review: " + detail, links))
    for gap in p.get("event_gaps", []):
        if gap not in p["gaps"]:
            p["gaps"].append(gap)
    rules, confirmations, confirmed, review_gaps = checks(db, p, rules)
    review_ids = []
    for rule in rules:
        require(
            rule["id"] == digest({k: v for k, v in rule.items() if k != "id"}), "changed decision"
        )
        if rule["security"] != identity["security"]:
            continue
        evidence = p["observations"].get("current")
        if evidence:
            parents = (
                sorted(p["observations"].values())
                if rule.get("treatment") == "combined-capital"
                else [evidence]
            )
            review_ids.append(db.put("decision", at, parents, rule, "decision-1"))

    def build(_):
        scoped = [db.get(k, at)["data"] for k in review_ids]
        accounts = reconcile_periods(maps, identity, at, scoped)
        gaps = p["gaps"] + accounts["issues"] + review_gaps
        if confirmed:
            accounts["confirmations"] = confirmed
            # A verified point is usable in the reader. It cannot clear a statement or claim gap.
            for info in confirmed:
                for line in info.get("lines", []):
                    from .statement_election import restore

                    restore(accounts["periods"][line["slot"]], line)
                for point in info.get("points", []):
                    period = accounts["periods"][point["slot"]]
                    field = point["field"]
                    require(
                        field in period["conflicts"] and field not in period["values"],
                        "conflicting resolution",
                    )
                    period["values"][field] = point["value"]
                    period.setdefault("precision_reviews", {})[field] = info["decision"]
        shares = {}
        if not gaps:
            try:
                shares = accounts.get("verified_shares")
                if shares is None:
                    shares = share_checks(db, p, accounts)
                require(
                    all(v["counts"]["state"] == "confirmed" for v in shares.values()),
                    "share conflict",
                )
            except (KeyError, ValueError, TypeError, ArithmeticError):
                gaps.append(issue("judgment", "share columns", links))
        for period in accounts["periods"].values():
            period["eligibility"] = {
                field: (
                    "reported"
                    if field in period["reported"]
                    and period.get("adjustment", {}).get("role") != field
                    else "normalized"
                )
                for field in period["values"]
            }
        return dict(
            schema="statements-1",
            identity=identity,
            accounts=accounts,
            shares=shares,
            status="partial" if gaps else "reconciled",
            issues=gaps,
            decisions=scoped + [db.get(k, at)["data"] for k in confirmations],
            mapping_ids=refs,
            observations=p["observations"],
            units="USD, shares, USD/share in base units",
            conditional="Reconciled components alone do not establish distributable earnings or future returns.",
        )

    return db.derive(
        "financial",
        at,
        links + review_ids + confirmations,
        versions["reconciliation"],
        [identity, refs, p["gaps"] + review_gaps, row["manifest"]["discovery"]],
        build,
    )


def materialize(db, plan, options):
    from .onboarding import operating_gap

    require(plan["schema"] == "intake-1", "unknown plan")
    rows = []
    for row in plan["rows"]:
        result = dict(input=row["input"], cutoff=row["cutoff"])
        rows.append(result)
        if "manifest" not in row:
            result.update(
                status="withheld",
                issues=[
                    row["gap"]
                    if isinstance(row.get("gap"), dict)
                    else issue("alias", "listing", [])
                ],
            )
            continue
        try:
            identity = row["lead"]["identity"]
            require(
                identity["cutoff"] == result["cutoff"] and identity["symbol"] == result["input"],
                "wrong request",
            )
            scope = options.get("profiles", {}).get(identity["issuer"], {})
            key, value = snapshot(db, row, scope.get("decisions", []))
            result.update(financial=key, status=value["status"], issues=value["issues"])
            if value["status"] == "reconciled":
                gap = operating_gap(identity["listing"], scope.get("classification"))
                if gap:
                    result.update(status="withheld", issues=[issue("unsupported", gap, [key])])
        except (ValueError, IndexError, KeyError, TypeError, OSError) as exc:
            result.update(
                status="withheld",
                issues=[issue("rights" if str(exc) == "rights" else "integrity", "statement", [])],
            )
    return dict(schema="accounts-1", rows=rows)
