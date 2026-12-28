"""Reconcile selected first-party statements without calling a valuation engine."""

from datetime import date, timedelta

from .financial_store import issue, require
from .history import digest
from .ledger_facts import extract, mapping
from .refresh_facts import assemble, reconcile


def choose(docs):
    """Match interim periods to actual fiscal boundaries. Never annualize a quarter."""
    annual = sorted((d for d in docs if d["form"] == "10-K"), key=lambda d: d["end"])
    if not annual:
        return {}
    years = {v["end"] for v in annual}
    require(len(annual) == len(years), "duplicate fiscal end")

    def after(d):
        return (date.fromisoformat(d["end"]) + timedelta(days=1)).isoformat()

    slots = {}
    for slot, prev, current in zip(("annual", "previous", "oldest"), annual[-2::-1], annual[::-1]):
        slots[slot] = (current, after(prev))
    q = max(
        (d for d in docs if d["form"] == "10-Q" and d["end"] > annual[-1]["end"]),
        key=lambda d: d["end"],
        default=None,
    )
    if q and len(annual) >= 2:
        slots["current"] = (q, after(annual[-1]))
        days = (date.fromisoformat(q["end"]) - date.fromisoformat(annual[-1]["end"])).days
        # Only exact calendar anniversaries or the matching week count.
        prior = [
            d
            for d in docs
            if d["form"] == "10-Q"
            and annual[-2]["end"] < d["end"] < annual[-1]["end"]
            and (
                d["end"][5:] == q["end"][5:]
                or days % 7 == 0
                and (date.fromisoformat(d["end"]) - date.fromisoformat(annual[-2]["end"])).days
                == days
            )
        ]
        if len(prior) == 1:
            slots["prior"] = (prior[0], after(annual[-2]))
    return slots


def transition_start(inv, issuer, expected, end):
    """Corroborate an actual full year after a separate transition quarter."""
    from .annual_notes import SHARES, USD, X
    from .edgar import duration
    from .statement_views import gaap, same_units

    roles = {
        "ProfitLoss": USD,
        "NetCashProvidedByUsedInOperatingActivities": USD,
        "WeightedAverageNumberOfSharesOutstandingBasic": SHARES,
    }
    starts = {}
    for r in inv["rows"]:
        tag = gaap(r["concept"])
        if tag not in roles:
            continue
        ctx = inv["contexts"].get(r["context"], {})
        start = ctx.get("start")
        if (
            ctx.get("scope") != "undimensioned"
            or ctx.get("end") != end
            or duration(start, end) != "annual"
        ):
            continue
        if (
            ctx.get("entity") != issuer
            or r["reason"]
            or r["nil"]
            or not same_units(inv["units"].get(r["unit"]), [[X + "unit", roles[tag]]])
        ):
            return None
        starts.setdefault(start, set()).add(tag)
    if len(starts) != 1:
        return None
    start, fields = next(iter(starts.items()))
    prior_end = (date.fromisoformat(start) - timedelta(days=1)).isoformat()
    if fields == set(roles) and duration(expected, prior_end) == "quarter":
        return start
    return None


def event_gaps(documents, required, *, scoped):
    """A primary body without a scoped event decision is not economic review."""
    issues = []
    for item in documents:
        r = item["report"]
        if r["form"] not in ("8-K", "8-K/A") or r["acc"] not in required:
            continue
        evidence = [*item["sources"].values(), *r.get("original_candidates", [])]
        if r["form"] == "8-K/A":
            issues.append(issue("judgment", "event amendment " + r["acc"], evidence))
        elif not item["requested"] or item["state"] != "verified":
            issues.append(issue("missing_original", "event " + r["acc"], evidence))
        elif not scoped:
            issues.append(issue("judgment", "review event " + r["acc"], evidence))
    return issues


def prepare(db, row, versions):
    from .ledger_intake import Intake

    standard = versions["reader"] == "primary-2"
    lead = row["lead"]
    manifest = row["manifest"]
    identity = lead["identity"]
    at = identity["cutoff"]
    require(manifest["discovery"] == digest(lead) and manifest["identity"] == identity, "lead")
    # Revalidate requested members too. An index and primary alone must not
    # promote a package whose explicitly required components failed admission.
    required = {
        item["report"]["acc"]: sorted(set(item["required"]) - {"index", item["report"]["primary"]})
        for item in manifest["documents"]
        if item["requested"]
    }
    requested = [d["report"]["acc"] for d in manifest["documents"] if d["requested"]]
    check = Intake(db).collect(lead, requested, required, manifest.get("components", False))
    docs = [r["report"] for r in check["documents"]]
    slots = choose(docs)
    accepted = {r["report"]["acc"]: r for r in check["documents"] if r["state"] == "verified"}
    outputs = {}
    observations = {}
    gaps = []
    for slot, (doc, start) in slots.items():
        acc = doc["acc"]
        if acc not in accepted:
            item = next(r for r in check["documents"] if r["report"]["acc"] == acc)
            gaps.append(item["gap"])
            continue
        files = accepted[acc]["sources"]
        key = files[doc["primary"]]
        when = doc["available"]

        def parse(inputs, key=key, when=when):
            source = inputs[0]["data"]
            return extract(db.raw(key, when), source, standard=standard)

        try:
            uid, inventory = db.derive(
                "observation",
                when,
                [
                    key,
                    files["index"],
                    *sorted(files[k] for k in files if k not in (doc["primary"], "index")),
                ],
                versions.get("readers", {}).get(acc, versions["reader"]),
                {},
                parse,
            )
        except (
            ArithmeticError,
            ImportError,
            ValueError,
            SyntaxError,
            KeyError,
            TypeError,
            AttributeError,
        ):
            gaps.append(issue("extraction", slot, [key]))
            continue
        observations[slot] = uid
        for label in [slot, "comparative"] if slot == "current" and "prior" in slots else [slot]:
            target, begin = slots["prior" if label == "comparative" else label]
            try:
                if label == "oldest" and standard:
                    from .edgar import duration

                    if duration(begin, target["end"]) != "annual":
                        gaps.append(issue("judgment", "review fiscal transition", [uid]))
                        begin = transition_start(
                            inventory, identity["issuer"], begin, target["end"]
                        )
                        require(begin is not None, "unsupported transition")
                outputs[label] = db.derive(
                    "mapping",
                    when,
                    [uid],
                    versions.get("mappings", {}).get(acc, versions["mapping"]),
                    [target, begin],
                    lambda rows, d=target, b=begin: mapping(
                        rows[0]["data"]["value"], d, b, standard=standard
                    ),
                )
            except (ArithmeticError, ValueError, KeyError, TypeError):
                gaps.append(issue("context", label, [uid]))
    for report in docs:
        if report["form"] in ("10-K/A", "10-Q/A"):
            gaps.append(
                issue("judgment", "amendment " + report["acc"], report["original_candidates"])
            )
    if not slots:
        gaps.append(issue("missing_original", "annual history", []))
    prepared = dict(identity=identity, at=at, gaps=gaps, observations=observations, maps=outputs)
    if "selection" in row:
        from .filing_selection import select

        plan = select(docs, at)
        require(plan == row["selection"], "selection changed")
        prepared["event_gaps"] = event_gaps(check["documents"], plan["required"], scoped=False)
        gaps.extend(event_gaps(check["documents"], plan["required"], scoped=True))
    return prepared


def review(rule, identity, at):
    from .financial_store import day

    return bool(
        rule
        and rule.get("review") == "assisted"
        and rule.get("active") is True
        and rule["security"] == identity["security"]
        and day(rule["since"]) <= at <= day(rule["through"])
        and all(rule.get(k) for k in ("reason", "evidence", "exclusions", "invalidate", "rollback"))
        and rule["id"] == digest({k: v for k, v in rule.items() if k != "id"})
    )


def apply_comparative(periods, current, rule, identity, at):
    """A later filed comparator may only supply a missing, separately evidenced fact."""
    from .refresh_facts import FLOWS

    field = rule["field"]
    prior = periods["prior"]
    same = current["source"] == prior["source"] and current["start"] == prior["start"]
    require(
        review(rule, identity, at)
        and rule["treatment"] == "filed-comparative"
        and same
        and field in FLOWS
        and field not in prior["values"]
        and field not in prior["reported"]
        and field not in prior["conflicts"]
        and field in current["reported"]
        and not current["conflicts"]
        and rule["evidence"] == [r["key"] for r in current["alternatives"][field]]
        and all(
            prior["reported"][k] == current["reported"][k]
            for k in prior["reported"].keys() & current["reported"].keys()
        ),
        "inapplicable comparative",
    )
    prior["values"][field] = current["reported"][field]
    prior["adjustment"] = dict(
        role=field,
        decision=rule["id"],
        source=periods["current"]["source"]["acc"],
        evidence=rule["evidence"],
        after=current["reported"][field],
    )


def isolated_lines(reported):
    """Keep independently supported fields when a statement identity fails."""
    from .interventions import signed_parent
    from .transfer_annual import balances

    values = dict(reported)
    gaps = []
    if "book" in values or "total" in values:
        absent = [name for name in ("assets", "liabilities") if name not in values]
        if absent:
            gaps.extend("missing " + name for name in absent)
        else:
            try:
                balances(
                    values["assets"],
                    values["liabilities"],
                    values.get("book"),
                    values.get("total"),
                    values.get("minority"),
                )
            except (ArithmeticError, ValueError):
                gaps.append("balance or ownership conflict")
                for name in ("assets", "liabilities", "book", "total", "minority"):
                    values.pop(name, None)
    try:
        signed_parent(values)
    except (ArithmeticError, ValueError):
        gaps.append("conflicting parent income")
        for name in ("income", "profit", "outside", "allocated", "eps", "diluted_eps"):
            values.pop(name, None)
    # No derived claims, participation or denominator on the partial path.
    return values, gaps


def reconcile_periods(maps, identity, at, rules):
    periods = {}
    gaps = []
    for slot, (key, m) in maps.items():
        if slot == "comparative":
            continue
        p = periods[slot] = dict(
            source=m["source"],
            start=m["start"],
            span=m["span"],
            mapping=key,
            reported=m["reported"],
            conflicts=m["conflicts"],
            values={},
        )
        if "groups" in m:
            for field in (
                "groups",
                "missing_groups",
                "unmapped_namespace",
                "equity_columns",
                "program_facts",
                "quarter",
            ):
                if field in m:
                    p[field] = m[field]
            for group in m["missing_groups"]:
                gaps.append(issue("context", slot + " missing " + group, [key]))
            if "withheld_cash" in m["reported"]:
                p["withholding_evidence"] = m["alternatives"]["withheld_cash"]
        if m["conflicts"]:
            gaps.append(issue("context", slot, [key]))
        try:
            p["values"] = reconcile(m["reported"])
        except (ValueError, KeyError, ArithmeticError):
            values, failures = isolated_lines(m["reported"])
            if failures:
                p["values"] = values
            for failure in failures or ["unresolved period identity"]:
                gaps.append(issue("judgment", slot + " " + failure, [key]))
    required = {"oldest", "previous", "annual", "prior", "current"}
    result = dict(periods=periods, issues=gaps, applied=[], rejected=[])
    if not required <= periods.keys():
        gaps.append(issue("missing_original", sorted(required - periods.keys()), []))
        return result
    direct = [
        rule for rule in rules if rule.get("treatment") == "combined-capital" and rule.get("active")
    ]
    if direct:
        from copy import deepcopy

        from .claim_roll import apply

        candidate = deepcopy(result)
        try:
            require(
                len(rules) == len(direct) == 1 and not gaps and "groups" in periods["annual"],
                "conflicting decisions",
            )
            candidate["verified_shares"] = apply(candidate, maps, identity, at, direct[0])
            return candidate
        except (ValueError, TypeError, KeyError, ArithmeticError):
            gaps.append(issue("judgment", "common column roll", [v[0] for v in maps.values()]))
            if "common_rolls" in candidate:
                result["common_rolls"] = candidate["common_rolls"]
            result["rejected"].append(direct[0]["id"])
        return result
    if "comparative" in maps:
        comp = maps["comparative"][1]
        for rule in rules:
            try:
                apply_comparative(periods, comp, rule, identity, at)
                result["applied"].append(rule["id"])
            except (ValueError, KeyError, TypeError):
                result["rejected"].append(rule.get("id"))
                if rule.get("active"):
                    gaps.append(
                        issue("judgment", "changed applicability", [maps["comparative"][0]])
                    )
    if gaps:
        return result
    result.update(assemble(periods))
    if result["missing"] or result["conflicts"]:
        gaps.append(issue("context", "trailing flows", [k for k, m in maps.values()]))
    for label in ("annual", "current", "prior"):
        p = periods[label]
        if result["movements"][label].get("unallocated") != 0:
            gaps.append(issue("judgment", label + " equity movement", [p["mapping"]]))
    return result


def share_checks(db, prepared, accounts):
    from .filed_bridge import Filed
    from .share_review import precision

    result = {}
    issuer = prepared["identity"]["issuer"]
    for slot in ("annual", "prior", "current"):
        from_slot = "current" if slot == "prior" else slot
        ref = prepared["observations"][from_slot]
        record = db.get(ref, prepared["at"])["data"]["value"]
        receipt = dict(sha256=record["rows"][0]["sha256"], inventory=ref)
        f = Filed(dict(issuer=issuer, recovery=accounts), slot, {slot: (record, receipt)})
        result[slot] = dict(counts=precision(f), facts=f.trace, receipt=receipt)
    return result
