"""Recheck scoped statement judgments without transferring a company's evidence to another."""

import json
from decimal import Decimal

from .financial_store import issue, publish, require, scope
from .history import digest, encode
from .ledger_transform import review
from .statement_views import gaap

PATTERN = "retained-income-1"


def signature(mapping):
    """Independent confirmation of the parent income entering retained earnings."""
    matches = [
        r
        for r in mapping["equity_columns"]
        if gaap(r["member"]) == "RetainedEarningsMember" and r["concept"] == "NetIncomeLoss"
    ]
    require(len(matches) == 1 and not mapping["conflicts"], "missing or competing retained credit")
    c = matches[0]
    m = mapping["reported"]
    require(
        mapping["span"] == "annual"
        and c["start"] == mapping["start"]
        and Decimal(c["value"]) == m["income"]
        and not any(
            m.get(k)
            for k in (
                "preferred",
                "preferred_outstanding",
                "preferred_dividends",
                "outside",
                "minority",
            )
        )
        and ("allocated" not in m or m["allocated"] == m["income"]),
        "verify common allocation",
    )
    return dict(
        credit=c["key"],
        member=c["member"].split("}")[-1],
        earnings=[x["key"] for x in mapping["alternatives"]["income"]],
    )


def confirm(db, rule, identity, current):
    """Recheck both original decision and new evidence under live local permissions."""
    at = identity["cutoff"]
    require(
        rule["treatment"] == PATTERN
        and review(rule, identity, at)
        and scope(identity["listing"], identity["symbol"], at) == identity
        and rule["id"] == digest({k: v for k, v in rule.items() if k != "id"})
        and identity["listing"]["claim"] == "common"
        and identity["listing"]["instrument"] == "share",
        "profile scope",
    )
    (old,) = rule["evidence"]
    observations = []
    facts = []
    for uid in (old, current):
        mapping = db.get(uid, at)
        require(mapping["kind"] == "mapping", "mapping required")
        (observation,) = mapping["parents"]
        record = db.get(observation, at)
        require(record["kind"] == "observation", "source observation")
        doc = mapping["data"]["value"]["source"]
        require(
            any(
                (d := db.get(key, at)["data"]["identity"])["issuer"] == identity["issuer"]
                and d["accession"] == doc["acc"]
                and d["role"] == "primary"
                for key in record["parents"]
            ),
            "foreign evidence",
        )
        observations.append(observation)
        facts.append(signature(mapping["data"]["value"]))
    require(facts[0]["member"] == facts[1]["member"], "changed component")
    key = db.put("decision", at, observations, rule, "confirmation-1")
    return key, dict(decision=rule["id"], baseline=old, current=current, facts=facts)


def actions(root, ids):
    """Count newly supplied IDs. No promotion of an unreviewed or rejected decision."""
    path = root / "profile-activity.json"
    known = set(json.loads(path.read_bytes())) if path.exists() else set()
    supplied = set(ids)
    result = dict(first=sorted(supplied - known), reused=sorted(supplied & known))
    publish(path, encode(sorted(known | supplied)).encode())
    return result


def study(db, cfg):
    from .ledger_cli import acquire
    from .ledger_penman import batch
    from .ledger_report import write
    from .ledger_repository import materialize

    plan = acquire(cfg, db.root, False)
    accounts = materialize(db, plan, cfg)
    frozen = batch(db, accounts, dict(assumptions=cfg.get("assumptions", {})))
    for folder, data in (("accounts", accounts), ("frozen", frozen)):
        publish(db.root / folder / (digest(data) + ".json"), encode(data).encode())
    result = write(db, dict(frozen=[digest(frozen)], quotes=cfg.get("quotes", {})))
    submissions = {
        r["id"] for p in cfg.get("profiles", {}).values() for r in p.get("decisions", [])
    }
    submissions.update(a["decision"]["id"] for a in cfg.get("assumptions", {}).values())
    supplied = []
    gaps = []
    for item in frozen["rows"]:
        if item.get("financial"):
            s = db.get(item["financial"], item["cutoff"])["data"]["value"]
            supplied.extend(r["id"] for r in s["decisions"])
            if item.get("estimate"):
                supplied.append(cfg["assumptions"][item["financial"]]["decision"]["id"])
    report = json.loads((db.root / "reviews" / result / "review.json").read_bytes())
    for row in report["rows"]:
        if row["issues"]:
            gaps.append(dict(symbol=row["symbol"], cutoff=row["cutoff"], issues=row["issues"]))
    audit = dict(
        plan=digest(plan),
        accounts=digest(accounts),
        frozen=digest(frozen),
        report=result,
        submissions=actions(db.root, submissions),
        recorded_ids=sorted(set(supplied)),
        unrecorded_ids=sorted(submissions - set(supplied)),
        gaps=gaps,
    )
    publish(db.root / "studies" / (digest(audit) + ".json"), encode(audit).encode())
    return audit


PRECISION = "reported-precision-1"


def consistent(rows):
    """Only identical economic bases. Never average contested points or change units."""
    from .component_bridge import precise

    require(
        len(rows) > 1 and len({(r["concept"], r["start"], r["end"], r["unit"]) for r in rows}) == 1,
        "different basis",
    )
    require(
        len({r["value"] for r in rows}) > 1
        and not (min(r["value"] for r in rows) < 0 < max(r["value"] for r in rows)),
        "check signs",
    )
    return precise(rows)


def duplicate_points(db, identity, ids):
    from .assistance import SLOTS

    require(len(ids) == len(set(ids)) == len(SLOTS), "mapping set")
    points = []
    observations = []
    for slot, uid in zip(SLOTS, ids, strict=True):
        m = db.get(uid, identity["cutoff"])
        require(m["kind"] == "mapping" and m["version"] == "gaap-primary-4", "recheck mapping")
        (oid,) = m["parents"]
        ob = db.get(oid, identity["cutoff"])
        data = m["data"]["value"]
        require(
            ob["kind"] == "observation"
            and any(
                (doc := db.get(key, identity["cutoff"])["data"]["identity"])["issuer"]
                == identity["issuer"]
                and doc["role"] == "primary"
                and doc["accession"] == data["source"]["acc"]
                for key in ob["parents"]
            ),
            "different filing",
        )
        observations.append(oid)
        for field in data["conflicts"]:
            require(
                field
                in {
                    "pretax",
                    "tax",
                    "cash_flow",
                    "compensation",
                    "purchases",
                    "paid",
                    "retirement_value",
                    "basic",
                    "diluted",
                },
                "review other fields",
            )
            rows = data["alternatives"][field]
            value = consistent(rows)
            require(
                rows[0]["start"] == data["start"] and rows[0]["end"] == data["source"]["end"],
                "period",
            )
            inv = ob["data"]["value"]
            same_period = [
                n
                for n in inv["rows"]
                if gaap(n["concept"]) == rows[0]["concept"]
                and (ctx := inv["contexts"].get(n["context"], {})).get("scope") == "undimensioned"
                and ctx["start"] == data["start"]
                and ctx["end"] == data["source"]["end"]
            ]
            require(
                len({n["concept"] for n in same_period}) == 1
                and {n["key"] for n in same_period} == {r["key"] for r in rows},
                "unreviewed point",
            )
            for r in rows:
                fact = inv["rows"][r["ordinal"]]
                ctx = inv["contexts"][fact["context"]]
                require(
                    fact["key"] == r["key"]
                    and fact["decimals"] == r["decimals"]
                    and not fact["nil"]
                    and gaap(fact["concept"]) == r["concept"]
                    and fact["unit"] == r["unit"]
                    and Decimal(fact["value"]) == r["value"]
                    and ctx["entity"] == identity["issuer"]
                    and ctx["scope"] == "undimensioned"
                    and ctx["start"] == r["start"]
                    and ctx["end"] == r["end"],
                    "recheck fact",
                )
            points.append(
                dict(
                    slot=slot,
                    field=field,
                    concept=rows[0]["concept"],
                    value=value,
                    keys=[x["key"] for x in rows],
                )
            )
    require(points, "no duplicate points")
    return points, observations


def precision_decision(db, rule, prepared):
    from .assistance import SLOTS

    identity = prepared["identity"]
    at = identity["cutoff"]
    require(
        review(rule, identity, at)
        and scope(identity["listing"], identity["symbol"], at) == identity,
        "precision scope",
    )
    old = rule["evidence"]
    now = [prepared["maps"][s][0] for s in SLOTS]
    before, original = duplicate_points(db, dict(identity, cutoff=rule["since"]), old)
    current, observations = (
        duplicate_points(db, identity, now) if old != now else (before, original)
    )
    require(
        (at != rule["since"] or old == now)
        and {(x["field"], x["concept"]) for x in current}
        <= {(x["field"], x["concept"]) for x in before},
        "changed duplicate basis",
    )
    uid = db.put("decision", at, sorted(set(original + observations)), rule, "precision-review-1")
    return uid, dict(decision=rule["id"], baseline=old, current=now, points=current)


def checks(db, prepared, rules):
    evidence = []
    confirmed = []
    gaps = []
    financial = []
    for rule in rules:
        if rule.get("treatment") == "statement-lines-1":
            from .statement_election import confirm as confirm_lines

            if rule.get("active"):
                try:
                    uid, info = confirm_lines(db, rule, prepared)
                    evidence.append(uid)
                    confirmed.append(info)
                    gaps.append(issue("judgment", "historical lines only", [uid]))
                except (ValueError, KeyError, TypeError, IndexError, OSError, ArithmeticError):
                    gaps.append(issue("judgment", "reopen statement lines", [rule.get("id")]))
            continue
        if rule.get("treatment") == PRECISION:
            if rule.get("active"):
                try:
                    uid, info = precision_decision(db, rule, prepared)
                    evidence.append(uid)
                    confirmed.append(info)
                except (ValueError, KeyError, TypeError, IndexError, OSError, ArithmeticError):
                    gaps.append(issue("judgment", "reopen reported precision", [rule.get("id")]))
            continue
        if rule.get("treatment") != PATTERN:
            financial.append(rule)
            continue
        if not rule.get("active"):
            continue
        try:
            uid, info = confirm(db, rule, prepared["identity"], prepared["maps"]["annual"][0])
            confirmed.append(info)
            evidence.append(uid)
        except (ValueError, KeyError, TypeError, OSError, ArithmeticError):
            gaps.append(
                issue("judgment", "reopen retained earnings confirmation", [rule.get("id")])
            )
    return financial, evidence, confirmed, gaps
